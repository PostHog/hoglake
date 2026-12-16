package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.api.installAlterRoutes
import com.posthog.hoglake.api.installApiRoutes
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installScanRoutes
import com.posthog.hoglake.auth.ReadSessionProfile
import com.posthog.hoglake.auth.ReadSessionProfile.Companion.LOCAL_ONLY_MARKER
import com.posthog.hoglake.auth.ReadSessionProfile.Companion.LOCAL_ONLY_PREFIX
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.OpenApiResponseAssertions.bodyMatchingSpec
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.wireObjectMapper
import io.ktor.client.HttpClient
import io.ktor.client.request.bearerAuth
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertAll
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Instant
import java.util.UUID
import kotlin.io.path.writeText

/** Real route responses over both stores, plus the local-only route over live Hoglite. */
@Tag("integration")
class ReadWireParityIntegrationTest {
    private val json = wireObjectMapper()

    @Test
    fun `ordinary read routes agree across PostgreSQL and Hoglite`() {
        HogliteConformanceEngine().use { engine ->
            PgTestSupport.freshDatabase().use { db ->
                val postgres =
                    PostgresCatalogStore(
                        CatalogService(db.jdbi),
                        CommitService(db.jdbi),
                        ScanService(db.jdbi),
                    )
                val pg = readFixture(postgres, AlterService(db.jdbi))
                val lite = readFixture(engine.store, engine.store.altersBackend())
                assertAll(
                    pg.map { (route, expected) ->
                        { assertThat(lite.getValue(route)).describedAs(route).isEqualTo(expected) }
                    },
                )
            }
        }
    }

    private fun readFixture(
        store: CatalogStore,
        alter: AlterBackend,
    ): Map<String, JsonNode> {
        val catalog = "wireparity"
        val path = "s3://hoglake-it/$catalog"
        val base = "/v1/catalogs/$catalog"
        val table = "$base/namespaces/ns/tables/t"
        val bodies = mutableMapOf<String, JsonNode>()
        store.createCatalog(catalog, path)
        testApplication {
            application {
                val selector = CatalogStoreSelector(store)
                install(StatusPages) { installErrorMapping() }
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                installApiRoutes(selector)
                installScanRoutes(selector)
                installAlterRoutes(alter, selector)
            }

            client.postJson("$base/namespaces", """{"name":"ns"}""", status = HttpStatusCode.Created)
            val created =
                client.postJson(
                    "$base/namespaces/ns/tables",
                    """{"name":"t","columns":[{"name":"id","type":"long"},{"name":"value","type":"long"}]}""",
                    status = HttpStatusCode.Created,
                )
            val tableUuid = created["table_uuid"].asText()
            val columns = created["columns"]
            val firstField = columns[0]["field_id"].asLong()
            val secondField = columns[1]["field_id"].asLong()

            suspend fun append(file: String): Long =
                client.postJson(
                    "$base/commit",
                    """{"appends":[{"namespace":"ns","table":"t","files":[$file]}]}""",
                )["snapshot_id"].asLong()

            // Ship stats in field order (hoglake#824 covers out-of-order input).
            val firstAppend =
                append(
                    """
                    {"path":"$path/provided.parquet","record_count":4,"file_size_bytes":1024,
                     "split_offsets":[4,512],"column_stats":[
                       {"field_id":$firstField,"value_count":4,"null_count":0},
                       {"field_id":$secondField,"value_count":4,"null_count":1}]}
                    """.trimIndent(),
                )
            val secondAppend = append("""{"path":"$path/pending.parquet","record_count":3,"file_size_bytes":256}""")
            val firstFile = client.get("$table/scan?snapshot=$firstAppend").jsonBody().single()["data_file"]
            val dataFileId = firstFile["data_file_id"].asLong()

            suspend fun delete(
                snapshot: Long,
                dv: String,
                count: Int,
            ): Long =
                client.postJson(
                    "$base/commit",
                    """
                    {"read_snapshot":$snapshot,"deletes":[{"namespace":"ns","table":"t","files":[
                      {"data_file_id":$dataFileId,"path":"$path/$dv.puffin","delete_count":$count,"file_size_bytes":64}]}]}
                    """.trimIndent(),
                )["snapshot_id"].asLong()

            val partial = delete(secondAppend, "partial", 1)
            val superseding = delete(partial, "superseding", 2)
            val head =
                client.postJson(
                    "$table/alter",
                    """{"ops":[{"op":"add_column","column":{"name":"label","type":"string","nullable":true}}]}""",
                )["snapshot_id"].asLong()

            val scan = client.get("$table/scan").jsonBody("planScan")
            val historical = client.get("$table/scan?snapshot=$partial").jsonBody("planScan")
            val withStats = client.get("$table/scan?include=column_stats").jsonBody("planScan")
            val withOffsets = client.get("$table/scan?include=split_offsets").jsonBody("planScan")
            bodies["scan"] = scan
            bodies["scan at the partial DV snapshot"] = historical
            bodies["scan with column stats"] = withStats
            bodies["scan with split offsets"] = withOffsets

            assertThat(scan.map { it["data_file"]["path"].asText() })
                .containsExactly("$path/provided.parquet", "$path/pending.parquet")
            assertDv(scan[0]["delete_file"], "$path/superseding.puffin", 2)
            assertDv(historical[0]["delete_file"], "$path/partial.puffin", 1)
            assertThat(withStats.map { it["data_file"]["stats_state"].asText() }).containsExactly("provided", "pending")
            assertThat(withStats[0]["data_file"]["column_stats"].map { it["field_id"].asLong() })
                .containsExactly(firstField, secondField)
            assertThat(withOffsets[0]["data_file"]["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)

            val pages = json.createArrayNode()
            val pageUrl = "$table/scan/pages"
            val first = client.get(pageUrl) { parameter("page_size", 1) }.jsonBody("planScanPages")
            val token = first["next_page_token"].textValue()
            assertThat(token).isNotBlank()
            val last =
                client.get(pageUrl) {
                    parameter("page_size", 1)
                    parameter("page_token", token)
                }.jsonBody("planScanPages")
            assertThat(last["next_page_token"].isNull).isTrue()
            for (page in listOf(first, last)) {
                assertThat(page["table_uuid"].asText()).isEqualTo(tableUuid)
                assertThat(page["snapshot_id"].asLong()).isEqualTo(head)
                assertThat(page["files"]).hasSize(1)
                pages.add(page["files"].single())
            }
            bodies["concatenated scan pages"] = pages
            assertThat(pages).isEqualTo(scan)

            suspend fun changes(
                label: String,
                from: Long,
                to: Long? = null,
                files: Int,
                vararg dvs: String,
            ) {
                val body =
                    client.get("$table/changes") {
                        parameter("from_snapshot", from)
                        if (to != null) parameter("to_snapshot", to)
                    }.jsonBody("getChanges")
                assertThat(body["files"]).hasSize(files)
                assertThat(body["delete_files"].map { it["path"].asText() }).containsExactly(*dvs)
                assertThat(body["delete_files"].map { it["file_format"].asText() }).isEqualTo(dvs.map { "puffin-dv" })
                bodies["changes $label"] = body.withFixtureTableUuid(tableUuid)
            }

            val partialPath = "$path/partial.puffin"
            val supersedingPath = "$path/superseding.puffin"
            changes("full", 0, null, 2, partialPath, supersedingPath)
            changes("appends only", 0, secondAppend, 2)
            changes("DVs only", secondAppend, superseding, 0, partialPath, supersedingPath)
            changes("empty", head, null, 0)
            changes("historical", 0, partial, 2, partialPath)
            val currentTable = client.get("$table?totals=false").jsonBody("getTable")
            assertThat(currentTable["columns"].map { it["name"].asText() }).containsExactly("id", "value", "label")
            bodies["table GET with totals off"] = currentTable.withFixtureTableUuid(tableUuid)
        }
        return bodies
    }

    @Test
    fun `changes 409 reconciliation_required carries barrier_snapshot across PostgreSQL and Hoglite`() {
        HogliteConformanceEngine().use { engine ->
            PgTestSupport.freshDatabase().use { db ->
                val postgres =
                    PostgresCatalogStore(
                        CatalogService(db.jdbi),
                        CommitService(db.jdbi),
                        ScanService(db.jdbi),
                    )
                val pg = barrierFixture(postgres, AlterService(db.jdbi))
                val lite = barrierFixture(engine.store, engine.store.altersBackend())
                assertAll(
                    pg.map { (step, expected) ->
                        { assertThat(lite.getValue(step)).describedAs(step).isEqualTo(expected) }
                    },
                )
            }
        }
    }

    private fun barrierFixture(
        store: CatalogStore,
        alter: AlterBackend,
    ): Map<String, JsonNode> {
        val catalog = "barrierparity"
        val path = "s3://hoglake-it/$catalog"
        val base = "/v1/catalogs/$catalog"
        val table = "$base/namespaces/ns/tables/t"
        val bodies = mutableMapOf<String, JsonNode>()
        store.createCatalog(catalog, path)
        testApplication {
            application {
                val selector = CatalogStoreSelector(store)
                install(StatusPages) { installErrorMapping() }
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                installApiRoutes(selector)
                installScanRoutes(selector)
                installAlterRoutes(alter, selector)
            }

            client.postJson("$base/namespaces", """{"name":"ns"}""", status = HttpStatusCode.Created)
            val created =
                client.postJson(
                    "$base/namespaces/ns/tables",
                    """{"name":"t","columns":[{"name":"part","type":"long"},{"name":"v","type":"long"}]}""",
                    status = HttpStatusCode.Created,
                )
            val tableUuid = created["table_uuid"].asText()
            val partFieldId = created["columns"][0]["field_id"].asInt()
            val afterSpec =
                client.postJson(
                    "$table/alter",
                    """{"ops":[{"op":"set_partition_spec","fields":[""" +
                        """{"source_field_id":$partFieldId,"transform":"identity"}]}]}""",
                )["snapshot_id"].asLong()

            suspend fun append(
                name: String,
                part: String,
                readSnap: Long,
            ): Long =
                client.postJson(
                    "$base/commit",
                    """{"read_snapshot":$readSnap,"appends":[{"namespace":"ns","table":"t","files":[""" +
                        """{"path":"$path/$name.parquet","record_count":5,"file_size_bytes":100,""" +
                        """"partition_values":["$part"]}]}]}""",
                )["snapshot_id"].asLong()

            val s1 = append("f1", "10", afterSpec)
            val s2 = append("f2", "20", s1)

            // Whole-partition drop (table_replaced barrier B1, zero appends).
            val barrier1 =
                client.postJson(
                    "$base/commit/replacements/prepared",
                    """{"idempotency_key":"${UUID.randomUUID()}","read_snapshot":$s2,"author":"test",""" +
                        """"message":"drop partition 10","appends":[],"file_ends":[{"namespace":"ns","table":"t",""" +
                        """"expected_table_uuid":"$tableUuid","partitions":[["10"]]}]}""",
                ).also { assertThat(it["ended_files"].asLong()).isEqualTo(1L) }["snapshot_id"].asLong()

            val s4 = append("f3", "20", barrier1)

            // Second barrier via truncate (barrier B2), followed by another append.
            val barrier2 =
                client.postJson(
                    "$table/truncate?expected_table_uuid=$tableUuid",
                    """{"author":"test","message":"truncate fixture"}""",
                )["snapshot_id"].asLong()

            val s6 = append("f4", "20", barrier2)

            // Full window crosses both B1 and B2: reports the earliest barrier B1.
            val crossBoth =
                client.get("$table/changes") {
                    parameter("from_snapshot", afterSpec)
                    parameter("to_snapshot", s6)
                }.jsonBody("getChanges", status = HttpStatusCode.Conflict)
            assertThat(crossBoth["error"].asText()).isEqualTo("reconciliation_required")
            assertThat(crossBoth["barrier_snapshot"].asLong()).isEqualTo(barrier1)
            bodies["cross both barriers"] = crossBoth

            // Split around B1: (from, B1 - 1] succeeds with f1 and f2.
            val beforeB1 =
                client.get("$table/changes") {
                    parameter("from_snapshot", afterSpec)
                    parameter("to_snapshot", barrier1 - 1)
                }.jsonBody("getChanges")
            assertThat(beforeB1["files"].map { it["path"].asText() })
                .containsExactly("$path/f1.parquet", "$path/f2.parquet")
            bodies["split before B1"] = beforeB1.withFixtureTableUuid(tableUuid)

            // Tail (B1, s6] crosses B2: reports barrier_snapshot == B2.
            val crossSecond =
                client.get("$table/changes") {
                    parameter("from_snapshot", barrier1)
                    parameter("to_snapshot", s6)
                }.jsonBody("getChanges", status = HttpStatusCode.Conflict)
            assertThat(crossSecond["error"].asText()).isEqualTo("reconciliation_required")
            assertThat(crossSecond["barrier_snapshot"].asLong()).isEqualTo(barrier2)
            bodies["cross second barrier"] = crossSecond

            // Split around B2: (B1, B2 - 1] returns f3, and (B2, s6] returns f4.
            val between =
                client.get("$table/changes") {
                    parameter("from_snapshot", barrier1)
                    parameter("to_snapshot", barrier2 - 1)
                }.jsonBody("getChanges")
            assertThat(between["files"].map { it["path"].asText() }).containsExactly("$path/f3.parquet")
            bodies["split between B1 and B2"] = between.withFixtureTableUuid(tableUuid)

            val afterB2 =
                client.get("$table/changes") {
                    parameter("from_snapshot", barrier2)
                    parameter("to_snapshot", s6)
                }.jsonBody("getChanges")
            assertThat(afterB2["files"].map { it["path"].asText() }).containsExactly("$path/f4.parquet")
            bodies["split after B2"] = afterB2.withFixtureTableUuid(tableUuid)

            // Unrelated error responses must omit barrier_snapshot.
            val invalid =
                client.get("$table/changes") {
                    parameter("from_snapshot", -1)
                }.jsonBody(status = HttpStatusCode.UnprocessableEntity)
            assertThat(invalid["error"].asText()).isEqualTo("validation")
            assertThat(invalid.has("barrier_snapshot")).isFalse()
            bodies["unrelated validation error"] = invalid
        }
        return bodies
    }

    @Test
    fun `local-only DV commit is visible on both Hoglite scan routes`(
        @TempDir dir: Path,
    ) {
        val pair = TestTokens.keyPair()
        val backend = "11111111-1111-4111-8111-111111111111"
        val catalog = "lake"
        val path = "s3://example-customer/$catalog"
        val dbToken = UUID.randomUUID().toString()
        val tokenFile = dir.resolve("hoglite.token").apply { writeText("$dbToken\n") }
        val jwksFile = dir.resolve("jwks.json").apply { writeText(TestTokens.jwks(pair)) }
        HogliteConformanceEngine(listOf("-auth-mode", "token", "-auth-token", dbToken)).use { engine ->
            val backends =
                dir.resolve("backends.json").apply {
                    writeText(
                        """{"backends":[{"id":"$backend","kind":"hoglite","url":"${engine.url()}","auth":"token",""" +
                            """"bearer_token_file":"$tokenFile"}]}""",
                    )
                }
            val cfg =
                Config(
                    defaultBackend = "none",
                    backendsFile = backends.toString(),
                    authMode = "enforce",
                    authIssuer = TestTokens.ISSUER,
                    authJwksFile = jwksFile.toString(),
                    authPredicateFields = "team_id",
                    authSessionProfile = "on",
                    readSessionProfile = "example.aws-session",
                    readSessionRemoteTargets = "remote:events,remote:imports",
                    hogliteDataPathTemplate = "s3://example-customer/{catalog}",
                    jdbcUrl = "jdbc:no-driver:must-not-open",
                )
            // Both caller tokens route to the same tenant. The manifest shard for fixture_3 is 2c.
            val routing = """{"b":"hoglite","be":"$backend","t":"fixture_3"}"""
            val now = Instant.now().epochSecond
            val operator =
                TestTokens.mint(
                    pair,
                    TestTokens.operatorClaims().dropLast(1) + ""","cat":{"$catalog":["admin"]},"rtg":$routing}""",
                )
            val tenantClaims = TestTokens.tenantClaims(catalogs = mapOf(catalog to listOf("read")))
            val tenant = TestTokens.mint(pair, tenantClaims.dropLast(1) + ""","rtg":$routing}""")
            val session =
                TestTokens.mint(
                    pair,
                    """
                    {"iss":"${TestTokens.ISSUER}","aud":["trino-session","hoglake-session","hoglite-session"],
                     "sub":"fixture-user","usr":"fixture-user","jti":"session-token","sid":"scan-session","generation":1,
                     "profile":"example.aws-session","version":1,"purpose":"user-session","ten":"scoped","org":"example-org",
                     "primary_catalog":"$catalog","cat":{"$catalog":["read","write"]},"prd":{"team_id":{"42":"write"}},
                     "rtg":$routing,"remote_schemas":{"team":["read"]},
                     "iat":$now,"nbf":$now,"exp":${now + 600},"session_deadline":${now + 900},
                     "aws":{"access_key_id":"fictional-key","secret_access_key":"fictional-secret",
                            "session_token":"fictional-session","region":"us-east-1","expires_at":${now + 600}},
                     "grants":[
                       {"catalog":"$catalog","target":"$catalog","bucket":"example-customer","prefix":"$catalog/",
                        "region":"us-east-1","actions":${json.writeValueAsString(ReadSessionProfile.WRITE_ACTIONS)}},
                       {"catalog":"$catalog","target":"$backend","bucket":"example-owner",
                        "object_key":"root/2c/t/fixture_3/manifest","region":"us-east-1","actions":["s3:GetObject"]},
                       {"catalog":"$catalog","target":"remote:events","bucket":"example-remote",
                        "prefix":"events/team_id=42/","region":"us-east-1","actions":["s3:GetObject"]},
                       {"catalog":"$catalog","target":"remote:imports","bucket":"example-remote",
                        "prefix":"imports/team_id=42/","region":"us-east-1","actions":["s3:GetObject"]}]}
                    """.trimIndent(),
                )

            App.build(cfg).use { app ->
                testApplication {
                    application { app.module(this) }
                    val local = "$LOCAL_ONLY_PREFIX/catalogs/$catalog"
                    val table = "/catalogs/$catalog/namespaces/reports/tables/t"
                    val file = "$path/data/reports/file.parquet"
                    val dv = "$path/data/reports/delete.puffin"
                    client.postJson(
                        "/v1/catalogs",
                        """{"name":"$catalog","data_path":"$path"}""",
                        operator,
                        HttpStatusCode.Created,
                    )
                    client.postJson("$local/namespaces", """{"name":"reports"}""", session, HttpStatusCode.Created)
                    val created =
                        client.postJson(
                            "$local/namespaces/reports/tables",
                            """
                            {"name":"t","columns":[{"name":"id","type":"long"}],"add_files":[
                              {"path":"$file","record_count":3,"file_size_bytes":256}]}
                            """.trimIndent(),
                            session,
                            HttpStatusCode.Created,
                        )
                    val uuid = created["table_uuid"].asText()
                    val base = created["read_snapshot_id"].asLong()
                    val before = client.get("/v1$table/scan?snapshot=$base") { bearerAuth(tenant) }.jsonBody("planScan")
                    val fileId = before.single()["data_file"]["data_file_id"].asLong()
                    val commit =
                        client.postJson(
                            "$LOCAL_ONLY_PREFIX$table/commit",
                            """
                            {"table_uuid":"$uuid","base_snapshot_id":$base,"add_delete_files":[
                              {"data_file_id":$fileId,"path":"$dv","delete_count":1,"file_size_bytes":64}]}
                            """.trimIndent(),
                            session,
                        )
                    val snapshot = commit["snapshot_id"].asLong()
                    assertThat(snapshot).isGreaterThan(base)
                    assertThat(commit["deletes_added"].asInt()).isEqualTo(1)

                    val scan = "$table/scan?snapshot=$snapshot"
                    val ordinaryResponse = client.get("/v1$scan") { bearerAuth(tenant) }
                    assertThat(ordinaryResponse.headers[LOCAL_ONLY_MARKER]).isNull()
                    val localResponse = client.get("$LOCAL_ONLY_PREFIX$scan&table_uuid=$uuid") { bearerAuth(session) }
                    assertThat(localResponse.headers[LOCAL_ONLY_MARKER]).isEqualTo("true")
                    val localBody = localResponse.jsonBody("planLocalOnlyScan")
                    assertThat(localBody).isEqualTo(ordinaryResponse.jsonBody("planScan"))
                    assertDv(localBody.single()["delete_file"], dv, 1)
                }
            }
        }
    }

    /** Map the single table identity allocated independently by each store. Keep all other fields as sent. */
    private fun JsonNode.withFixtureTableUuid(uuid: String): JsonNode {
        assertThat(path("table_uuid").textValue()).isEqualTo(uuid)
        return (this as ObjectNode).deepCopy().put("table_uuid", "fixture-table")
    }

    private fun assertDv(
        dv: JsonNode,
        path: String,
        count: Int,
    ) {
        assertThat(dv["file_format"].asText()).isEqualTo("puffin-dv")
        assertThat(dv["path"].asText()).isEqualTo(path)
        assertThat(dv["delete_count"].asInt()).isEqualTo(count)
    }

    private suspend fun HttpResponse.jsonBody(
        operationId: String? = null,
        status: HttpStatusCode = HttpStatusCode.OK,
    ): JsonNode {
        val body = if (operationId != null) bodyMatchingSpec(operationId) else bodyAsText()
        assertThat(this.status).describedAs("%s: %s", call.request.url, body).isEqualTo(status)
        return json.readTree(body)
    }

    private suspend fun HttpClient.postJson(
        url: String,
        body: String,
        token: String? = null,
        status: HttpStatusCode = HttpStatusCode.OK,
    ): JsonNode =
        post(url) {
            contentType(ContentType.Application.Json)
            if (token != null) bearerAuth(token)
            setBody(body)
        }.jsonBody(status = status)
}
