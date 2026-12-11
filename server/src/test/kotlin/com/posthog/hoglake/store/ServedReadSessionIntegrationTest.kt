package com.posthog.hoglake.store

import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installScanRoutes
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.ReadSessionConfig
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.auth.installAuth
import com.posthog.hoglake.auth.installNamespaceGate
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.configureApiListener
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.wireObjectMapper
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.engine.connector
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.testing.testApplication
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.lang.reflect.Proxy
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.util.UUID

/**
 * A dedicated read session on the Host (docs/auth.md, "Read sessions on a
 * remote schema"): the real application over PostgreSQL, serving the `team`
 * family from `imports`, with the read session profile on and no Hoglite
 * backend. Both listeners are started; the public one is where a Client
 * relays to. The callers' catalog, `cust`, does not exist on this server.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ServedReadSessionIntegrationTest : ServedReadSessionCases("enforce")

/** The same Host with a warning API listener: only its public listener, which always enforces, admits a read session. */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ServedReadSessionWarnIntegrationTest : ServedReadSessionCases("warn") {
    @Test
    fun `the warning API listener does not admit a read session`() {
        for (path in listOf(ns, "$ns/tables", "$ns/tables/events", scanPath())) {
            val response = send(apiPort, path, session())
            assertThat(response.statusCode()).describedAs("%s: %s", path, response.body()).isEqualTo(404)
            assertThat(response.body()).doesNotContain("a.parquet", "team_id=42")
        }
    }
}

abstract class ServedReadSessionCases(authMode: String) {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val commits = CommitService(db.jdbi)
    private val pair = TestTokens.keyPair()
    private val keyFile =
        Files.createTempFile("hoglake-served-read-", ".json").also { Files.writeString(it, TestTokens.jwks(pair)) }
    private val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
    private val mapper = wireObjectMapper()
    private val orgA = "01a1e5de-1ac5-0000-e53e-d2f9a77deae4"
    private val orgB = "02b2f6ef-2bd6-0000-f64f-e3a0b88efbf5"
    private val source = "imports"
    private val cust = "cust"

    // The customer's own Hoglite backend: this server has no backends file.
    private val hogliteId = "5b0c6d0e-1f2a-4b3c-9d4e-5f6a7b8c9d0e"
    protected val ns = "/v1/catalogs/$cust/namespaces/team_42"
    private val importsPrefix = "$source/org_id=$orgA/team_id=42/"
    private val filePath = "s3://bucket/${importsPrefix}events/a.parquet"

    // The stream half: one table shared by every team, laid out on `team_id`, published as `pageviews`.
    private val streamSource = "stream"
    private val streamFile = "s3://bucket/$streamSource/team_id=42/pageviews/s42.parquet"
    private val servedFile: java.nio.file.Path
    private val api: io.ktor.server.engine.EmbeddedServer<*, *>
    private val public: io.ktor.server.engine.EmbeddedServer<*, *>
    private val app: App
    protected val apiPort: Int
    private val publicPort: Int

    /** The listeners that admit a read session. */
    private val ports: List<Int>

    init {
        catalogs.createCatalog(source, "s3://bucket/$source")
        for (name in listOf("team_42", "team_43", "team_46")) catalogs.createNamespace(source, name)
        catalogs.setNamespaceContainment(source, "team_42", NamespaceContainment("team_id", 42, orgA))
        catalogs.setNamespaceContainment(source, "team_43", NamespaceContainment("team_id", 43, orgA))
        catalogs.setNamespaceContainment(source, "team_46", NamespaceContainment("team_id", 46, orgB))
        for (name in listOf("team_42", "team_43", "team_46")) {
            catalogs.createTable(
                source,
                name,
                "events",
                listOf(ColumnDef("v", ColType.LONG), ColumnDef("w", ColType.LONG)),
            )
        }
        val eventStats =
            listOf(
                ColumnStats(1L, 10, 0, null, null, le8(100), le8(200)),
                ColumnStats(2L, 10, 1, null, null, le8(10), le8(50)),
            )
        commits.commit(
            source,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "team_42",
                            "events",
                            listOf(
                                FileRegistration(
                                    filePath,
                                    10,
                                    1_000,
                                    20,
                                    eventStats,
                                    null,
                                    splitOffsets = listOf(4L, 512L),
                                ),
                            ),
                        ),
                    ),
            ),
        )
        // A deletion vector on that file, under the team's prefix but outside its `events/` folder.
        val dataFileId =
            db.jdbi.withHandle<Long, Exception> { h ->
                h.createQuery("SELECT data_file_id FROM hog_data_file").mapTo(Long::class.java).one()
            }
        commits.commit(
            source,
            CommitRequest(
                readSnapshot = catalogs.getCatalog(source).headSnapshotId,
                deletes =
                    listOf(
                        TableDeletes(
                            "team_42",
                            "events",
                            listOf(DeleteFileRegistration(dataFileId, "s3://bucket/${importsPrefix}dv/a.dv", 2, 16)),
                        ),
                    ),
            ),
        )
        catalogs.createCatalog(streamSource, "s3://bucket/$streamSource")
        catalogs.createNamespace(streamSource, "ingest")
        val pageviews =
            catalogs.createTable(
                streamSource,
                "ingest",
                "pageviews",
                listOf(ColumnDef("team_id", ColType.LONG), ColumnDef("v", ColType.LONG)),
            )
        db.jdbi.useHandle<Exception> { h ->
            val catId =
                h.createQuery("SELECT catalog_id FROM hog_catalog WHERE name = :n")
                    .bind("n", streamSource).mapTo(Long::class.java).one()
            val teamField = pageviews.columns.single { it.def.name == "team_id" }.fieldId
            h.execute(
                "INSERT INTO hog_partition_spec (catalog_id, table_id, spec_id, begin_snapshot) VALUES (?, ?, 1, 0)",
                catId,
                pageviews.tableId,
            )
            h.execute(
                "INSERT INTO hog_partition_field (catalog_id, table_id, spec_id, key_index, source_field_id, " +
                    "transform) VALUES (?, ?, 1, 0, ?, 'identity')",
                catId,
                pageviews.tableId,
                teamField,
            )
            h.execute(
                "INSERT INTO hog_table_layout (catalog_id, table_id, begin_snapshot, object_prefix_field_id) " +
                    "VALUES (?, ?, 1, ?)",
                catId,
                pageviews.tableId,
                teamField,
            )
            // One file of the session's team, and one of another team in the same table.
            for ((id, team, path) in listOf(
                Triple(1L, "42", streamFile),
                Triple(2L, "43", "s3://bucket/$streamSource/team_id=43/pageviews/s43.parquet"),
            )) {
                h.execute(
                    "INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, " +
                        "end_snapshot, path, record_count, file_size_bytes, row_id_start, spec_id, " +
                        "stats_state, prefix_quarantined, split_offsets) VALUES (?, ?, ?, 1, NULL, " +
                        "?, 10, 1000, ?, 1, 'provided', false, ARRAY[4, 512]::bigint[])",
                    catId,
                    id,
                    pageviews.tableId,
                    path,
                    id * 1000,
                )
                h.execute(
                    "INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value) " +
                        "VALUES (?, ?, 0, ?)",
                    catId,
                    id,
                    team,
                )
                for ((fieldId, lo, hi) in listOf(
                    Triple(teamField, team.toLong(), team.toLong()),
                    Triple(pageviews.columns.single { it.def.name == "v" }.fieldId, id * 10, id * 20),
                )) {
                    h.execute(
                        "INSERT INTO hog_file_column_stats (catalog_id, data_file_id, field_id, " +
                            "value_count, null_count, lower_bound, upper_bound) VALUES (?, ?, ?, 10, 0, ?, ?)",
                        catId,
                        id,
                        fieldId,
                        le8(lo),
                        le8(hi),
                    )
                }
            }
        }
        val stream = """"stream":{"catalog":"$streamSource","namespace":"ingest","tables":["pageviews"]}"""
        servedFile =
            Files.createTempFile("hoglake-served-read-ns-", ".json").also {
                it.toFile().deleteOnExit()
                Files.writeString(
                    it,
                    """{"families":[{"family":"team","source_catalog":"$source",""" +
                        """"predicate_field":"team_id",$stream}]}""",
                )
            }
        val cfg =
            Config(port = 0, hydratorIntervalMs = 0).copy(
                authMode = authMode,
                publicPort = 8443,
                authIssuer = TestTokens.ISSUER,
                authJwksFile = keyFile.toString(),
                authPredicateFields = "team_id",
                authSessionProfile = "on",
                servedNamespacesFile = servedFile.toString(),
                readSessionProfile = "example.aws-session",
                readSessionRemoteTargets = "remote:events,remote:imports",
                // One file per unpaged plan: team 42's events table holds one, team 47's (one test) two.
                scanUnpagedMaxFiles = 1,
            )
        app = App.build(cfg, db.jdbi)
        api = embeddedServer(Netty, configure = { configureApiListener(cfg) }) { app.module(this) }
        api.start(wait = false)
        apiPort = runBlocking { api.engine.resolvedConnectors().first().port }
        public =
            embeddedServer(Netty, configure = { connector { port = 0 } }) {
                app.module(this, app.auth.forPublicListener())
            }
        public.start(wait = false)
        publicPort = runBlocking { public.engine.resolvedConnectors().first().port }
        ports = if (authMode == "enforce") listOf(apiPort, publicPort) else listOf(publicPort)
    }

    @AfterAll
    fun close() {
        public.stop(0, 1000)
        api.stop(0, 1000)
        app.close()
        http.close()
        db.close()
        Files.deleteIfExists(keyFile)
    }

    /** A dedicated read session as the issuer shapes it, valid now. The customer's backend is unknown here. */
    protected fun session(
        org: String = orgA,
        team: Int = 42,
        catalog: String = cust,
        imports: String = importsPrefix,
        events: String = "$streamSource/team_id=$team/",
        audiences: String = """["trino-session","hoglake-session","hoglite-session"]""",
    ): String {
        val iat = System.currentTimeMillis() / 1000 - 5
        val exp = iat + 120
        val grant = """"catalog":"$catalog","region":"us-east-1","actions":["s3:GetObject"]"""
        return TestTokens.mint(
            pair,
            """{"iss":"${TestTokens.ISSUER}","aud":$audiences,"sub":"alice","usr":"alice","jti":"jti-r",""" +
                """"profile":"example.aws-session","version":1,"purpose":"user-session","ten":"scoped",""" +
                """"org":"$org","primary_catalog":"$catalog","sid":"sid-1","generation":1,""" +
                """"session_deadline":${exp + 60},"iat":$iat,"nbf":$iat,"exp":$exp,""" +
                """"cat":{"$catalog":["read"]},"prd":{"team_id":{"$team":"read"}},""" +
                """"rtg":{"b":"hoglite","be":"$hogliteId","t":"fixture_3"},"remote_schemas":{"team":["read"]},""" +
                """"aws":{"access_key_id":"FICTIONAL_KEY","secret_access_key":"FICTIONAL_SECRET",""" +
                """"session_token":"FICTIONAL_TOKEN","region":"us-east-1","expires_at":$exp},"grants":[""" +
                """{"target":"remote:imports","bucket":"bucket","prefix":"$imports",$grant},""" +
                """{"target":"remote:events","bucket":"bucket","prefix":"$events",$grant},""" +
                """{"target":"$catalog","bucket":"bucket-cust","prefix":"tables/",$grant},""" +
                """{"target":"$hogliteId","bucket":"bucket-owner",""" +
                """"object_key":"root/2c/t/fixture_3/manifest",$grant}""" +
                "]}",
        )
    }

    protected fun send(
        port: Int,
        path: String,
        token: String,
        method: String = "GET",
    ): HttpResponse<String> =
        http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port$path"))
                .header("Authorization", "Bearer $token")
                .method(method, HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString(),
        )

    private fun head(): Long = catalogs.getCatalog(source).headSnapshotId

    private fun tableUuid(): String = catalogs.getTable(source, "team_42", "events").tableUuid.toString()

    private fun le8(value: Long): ByteArray =
        ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array()

    protected fun scanPath(
        snapshot: Long = head(),
        uuid: String = tableUuid(),
    ) = "$ns/tables/events/scan?snapshot=$snapshot&table_uuid=$uuid"

    private fun assertMissing(
        response: HttpResponse<String>,
        what: String,
    ) {
        assertThat(response.statusCode()).describedAs("%s: %s", what, response.body()).isEqualTo(404)
        assertThat(response.body()).describedAs(what).doesNotContain("a.parquet", orgA, source)
    }

    @Test
    fun `both listeners serve the four routes to the session's own team, without totals`() {
        for (port in ports) {
            val namespace = send(port, ns, session())
            assertThat(namespace.statusCode()).describedAs(namespace.body()).isEqualTo(200)
            assertThat(mapper.readTree(namespace.body())["name"].asText()).isEqualTo("team_42")
            assertThat(namespace.headers().firstValue("Cache-Control")).hasValue("no-store")

            val tables = send(port, "$ns/tables", session())
            assertThat(tables.statusCode()).describedAs(tables.body()).isEqualTo(200)
            val listed = mapper.readTree(tables.body())
            assertThat(listed.map { it["name"].asText() }).containsExactlyInAnyOrder("events", "pageviews")
            assertThat(listed.single { it["name"].asText() == "events" }["table_uuid"].asText())
                .isEqualTo(tableUuid())
            for (entry in listed) {
                assertThat(entry.fieldNames().asSequence().toList())
                    .doesNotContain("record_count", "file_count", "file_size_bytes", "snapshot_count")
            }
            assertThat(tables.headers().firstValue("Cache-Control")).hasValue("no-store")

            for (query in listOf("", "?totals=false")) {
                val table = send(port, "$ns/tables/events$query", session())
                assertThat(table.statusCode()).describedAs(table.body()).isEqualTo(200)
                val described = mapper.readTree(table.body())
                assertThat(described["table_uuid"].asText()).isEqualTo(tableUuid())
                assertThat(described["remote"].asBoolean()).isTrue()
                assertThat(described.fieldNames().asSequence().toList())
                    .doesNotContain(
                        "record_count",
                        "file_count",
                        "file_size_bytes",
                        "totals_snapshot_id",
                        "totals_as_of",
                    )
                assertThat(table.headers().firstValue("Cache-Control")).hasValue("no-store")
            }

            val scan = send(port, scanPath(), session())
            assertThat(scan.statusCode()).describedAs(scan.body()).isEqualTo(200)
            val files = mapper.readTree(scan.body())
            assertThat(files.map { it["data_file"]["path"].asText() }).containsExactly(filePath)
            assertThat(files[0]["delete_file"]["path"].asText()).endsWith("/dv/a.dv")
            // Backwards compatibility: without `include`, neither stats nor split_offsets are returned.
            assertThat(files[0]["data_file"].has("column_stats")).isFalse()
            assertThat(files[0]["data_file"].has("split_offsets")).isFalse()
            assertThat(scan.headers().firstValue("Cache-Control")).hasValue("no-store")
        }
    }

    @Test
    fun `served read-session scan returns requested column_stats and split_offsets while enforcing grants`() {
        for (port in ports) {
            val statsOnly = send(port, "${scanPath()}&include=column_stats", session())
            assertThat(statsOnly.statusCode()).describedAs(statsOnly.body()).isEqualTo(200)
            assertThat(statsOnly.headers().firstValue("Cache-Control")).hasValue("no-store")
            val statsFile = mapper.readTree(statsOnly.body())[0]["data_file"]
            assertThat(statsFile["column_stats"].map { it["field_id"].asLong() }).containsExactly(1L, 2L)
            assertThat(statsFile.has("split_offsets")).isFalse()

            val offsetsOnly = send(port, "${scanPath()}&include=split_offsets", session())
            assertThat(offsetsOnly.statusCode()).describedAs(offsetsOnly.body()).isEqualTo(200)
            assertThat(offsetsOnly.headers().firstValue("Cache-Control")).hasValue("no-store")
            val offsetsFile = mapper.readTree(offsetsOnly.body())[0]["data_file"]
            assertThat(offsetsFile.has("column_stats")).isFalse()
            assertThat(offsetsFile["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)

            for (inc in listOf("column_stats,split_offsets", "split_offsets,column_stats")) {
                val both = send(port, "${scanPath()}&include=$inc", session())
                assertThat(both.statusCode()).describedAs("$inc: ${both.body()}").isEqualTo(200)
                assertThat(both.headers().firstValue("Cache-Control")).hasValue("no-store")
                val bothFile = mapper.readTree(both.body())[0]["data_file"]
                assertThat(bothFile["column_stats"].map { it["field_id"].asLong() }).containsExactly(1L, 2L)
                assertThat(bothFile["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)
            }

            val narrowed = send(port, "${scanPath()}&include=column_stats,split_offsets&stats_fields=1", session())
            assertThat(narrowed.statusCode()).describedAs(narrowed.body()).isEqualTo(200)
            assertThat(narrowed.headers().firstValue("Cache-Control")).hasValue("no-store")
            val narrowedFile = mapper.readTree(narrowed.body())[0]["data_file"]
            assertThat(narrowedFile["column_stats"].map { it["field_id"].asLong() }).containsExactly(1L)
            assertThat(narrowedFile["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)

            val bothFields = send(port, "${scanPath()}&include=column_stats,split_offsets&stats_fields=1,2", session())
            assertThat(bothFields.statusCode()).describedAs(bothFields.body()).isEqualTo(200)
            val bothFieldsFile = mapper.readTree(bothFields.body())[0]["data_file"]
            assertThat(bothFieldsFile["column_stats"].map { it["field_id"].asLong() }).containsExactly(1L, 2L)
            assertThat(bothFieldsFile["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)

            // Repeated include and stats_fields union and collapse duplicates (style: form, explode: true).
            val repeated =
                send(
                    port,
                    "${scanPath()}&include=column_stats&include=split_offsets&include=column_stats" +
                        "&stats_fields=1&stats_fields=2&stats_fields=1",
                    session(),
                )
            assertThat(repeated.statusCode()).describedAs(repeated.body()).isEqualTo(200)
            assertThat(repeated.headers().firstValue("Cache-Control")).hasValue("no-store")
            val repeatedFile = mapper.readTree(repeated.body())[0]["data_file"]
            assertThat(repeatedFile["column_stats"].map { it["field_id"].asLong() }).containsExactly(1L, 2L)
            assertThat(repeatedFile["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)

            // Grant enforcement still runs on every data file and DV before returning stats or split_offsets.
            for (imports in listOf(
                "$source/org_id=$orgA/team_id=420/",
                "${importsPrefix}events/",
            )) {
                val refused =
                    send(
                        port,
                        "${scanPath()}&include=column_stats,split_offsets&stats_fields=1,2",
                        session(imports = imports),
                    )
                assertThat(refused.statusCode()).describedAs(refused.body()).isEqualTo(403)
                assertThat(refused.headers().firstValue("Cache-Control")).hasValue("no-store")
                assertThat(refused.body())
                    .doesNotContain("a.parquet", "a.dv", "column_stats", "split_offsets", source, orgA)
            }

            // Stream tables also return requested stats and split_offsets while enforcing team scope and grants.
            val streamTable = mapper.readTree(send(port, "$ns/tables/pageviews?totals=false", session()).body())
            val streamScan =
                "$ns/tables/pageviews/scan?snapshot=${streamTable["read_snapshot_id"].asLong()}" +
                    "&table_uuid=${streamTable["table_uuid"].asText()}"
            val streamWithStats =
                send(port, "$streamScan&include=column_stats,split_offsets&stats_fields=2", session())
            assertThat(streamWithStats.statusCode()).describedAs(streamWithStats.body()).isEqualTo(200)
            assertThat(streamWithStats.headers().firstValue("Cache-Control")).hasValue("no-store")
            val streamFileNode = mapper.readTree(streamWithStats.body()).single()["data_file"]
            assertThat(streamFileNode["path"].asText()).isEqualTo(streamFile)
            assertThat(streamFileNode["column_stats"].map { it["field_id"].asLong() }).containsExactly(2L)
            assertThat(streamFileNode["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)
            assertThat(streamWithStats.body()).doesNotContain("s43.parquet")

            val streamRefused =
                send(
                    port,
                    "$streamScan&include=column_stats,split_offsets&stats_fields=2",
                    session(events = "$streamSource/team_id=420/"),
                )
            assertThat(streamRefused.statusCode()).describedAs(streamRefused.body()).isEqualTo(403)
            assertThat(streamRefused.body()).doesNotContain("s42.parquet", "column_stats", "split_offsets")
        }
    }

    @Test
    fun `over-cap served read-session scan checks grants before stats cap and returns column_stats_cap_exceeded`() {
        val columns = 100
        val overCapFiles = (ScanService.SCAN_COLUMN_STATS_MAX_ENTRIES / columns).toInt() + 1
        val prefix = "$source/org_id=$orgA/team_id=48/"
        val inGrantPrefix = "${prefix}overcap/in_grant/"
        catalogs.createNamespace(source, "team_48")
        catalogs.setNamespaceContainment(source, "team_48", NamespaceContainment("team_id", 48, orgA))
        val created =
            catalogs.createTable(
                source,
                "team_48",
                "overcap",
                (1..columns).map { ColumnDef("c$it", ColType.LONG) },
            )
        val firstFieldId = created.columns.minOf { it.fieldId }
        db.jdbi.useHandleUnchecked { h ->
            val catId =
                h.createQuery("SELECT catalog_id FROM hog_catalog WHERE name = :n")
                    .bind("n", source).mapTo(Long::class.java).one()
            val base = 100_000L
            // 10,000 files under in_grant/, plus 1 file under outside_grant/ (still under team_48/).
            // For an authorized team_48 session all 10,001 are inside the grant (1,000,100 entries > cap).
            // For a narrower grant covering only in_grant/, file #10,001 is out of grant and MUST fail
            // with redacted 403 BEFORE the 422 stats cap runs.
            h.createUpdate(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                                           path, record_count, file_size_bytes, row_id_start,
                                           stats_state, split_offsets)
                SELECT :c, :base + g, :t, :snap,
                       CASE WHEN g < :n
                            THEN 's3://bucket/$inGrantPrefix' || g || '.parquet'
                            ELSE 's3://bucket/${prefix}overcap/outside_grant/' || g || '.parquet'
                       END,
                       1, 1024, (:base + g) * 10, 'provided', ARRAY[4, 512]::bigint[]
                FROM generate_series(1, :n) g
                """,
            ).bind("c", catId)
                .bind("base", base)
                .bind("t", created.tableId)
                .bind("snap", head())
                .bind("n", overCapFiles)
                .execute()
        }
        val uncappedCfg =
            Config(port = 0, hydratorIntervalMs = 0).copy(
                authMode = "enforce",
                publicPort = 8443,
                authIssuer = TestTokens.ISSUER,
                authJwksFile = keyFile.toString(),
                authPredicateFields = "team_id",
                authSessionProfile = "on",
                servedNamespacesFile = servedFile.toString(),
                readSessionProfile = "example.aws-session",
                readSessionRemoteTargets = "remote:events,remote:imports",
                scanUnpagedMaxFiles = 0,
            )
        val scanBase =
            "/v1/catalogs/$cust/namespaces/team_48/tables/overcap/scan" +
                "?snapshot=${head()}&table_uuid=${created.tableUuid}"
        App.build(uncappedCfg, db.jdbi).use { uncappedApp ->
            testApplication {
                application { uncappedApp.module(this) }

                // Authorized control: split_offsets alone succeeds on all 10,001 files.
                val authorizedToken = session(team = 48, imports = prefix)
                val offsetsOk =
                    client.get("$scanBase&include=split_offsets") {
                        header(HttpHeaders.Authorization, "Bearer $authorizedToken")
                    }
                assertThat(offsetsOk.status).isEqualTo(HttpStatusCode.OK)
                assertThat(offsetsOk.headers[HttpHeaders.CacheControl]).isEqualTo("no-store")
                assertThat(mapper.readTree(offsetsOk.bodyAsText())).hasSize(overCapFiles)

                // Authorized over-cap: 422 column_stats_cap_exceeded, advising stats_fields / no bounds (NOT paging).
                val overCap =
                    client.get("$scanBase&include=column_stats,split_offsets") {
                        header(HttpHeaders.Authorization, "Bearer $authorizedToken")
                    }
                assertThat(overCap.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
                assertThat(overCap.headers[HttpHeaders.CacheControl]).isEqualTo("no-store")
                val overCapBody = overCap.bodyAsText()
                assertThat(mapper.readTree(overCapBody)["error"].asText()).isEqualTo("column_stats_cap_exceeded")
                assertThat(overCapBody)
                    .contains("stats_fields")
                    .contains("planned without bounds")
                    .doesNotContain("scan/pages")

                // Narrowing with stats_fields brings the authorized request under the cap.
                val narrowedOk =
                    client.get("$scanBase&include=column_stats,split_offsets&stats_fields=$firstFieldId") {
                        header(HttpHeaders.Authorization, "Bearer $authorizedToken")
                    }
                assertThat(narrowedOk.status).isEqualTo(HttpStatusCode.OK)

                // Out-of-grant on the SAME over-cap table: redacted 403 BEFORE stats cap evaluation or DB read.
                val partialGrantToken = session(team = 48, imports = inGrantPrefix)
                val denied =
                    client.get("$scanBase&include=column_stats,split_offsets") {
                        header(HttpHeaders.Authorization, "Bearer $partialGrantToken")
                    }
                assertThat(denied.status).isEqualTo(HttpStatusCode.Forbidden)
                assertThat(denied.headers[HttpHeaders.CacheControl]).isEqualTo("no-store")
                val deniedBody = denied.bodyAsText()
                assertThat(mapper.readTree(deniedBody)["error"].asText()).isEqualTo("forbidden")
                assertThat(deniedBody)
                    .doesNotContain("column_stats_cap_exceeded", "10001", "1000100", "overcap", "outside_grant")
            }
        }
    }

    @Test
    fun `relayed read-session scan preserves valid queries and rejects non-canonical or smuggled queries`() {
        val hostsFile =
            Files.createTempFile("hoglake-relay-hosts-", ".json").also {
                it.toFile().deleteOnExit()
                Files.writeString(
                    it,
                    """{"hosts":[{"id":"${UUID.randomUUID()}","match":{"type":"namespace_family","family":"team"},""" +
                        """"kind":"hoglake","url":"http://127.0.0.1:$publicPort","auth":"forward",""" +
                        """"allow_insecure_http":true}]}""",
                )
            }
        val backendsFile =
            Files.createTempFile("hoglake-relay-backends-", ".json").also {
                it.toFile().deleteOnExit()
                Files.writeString(
                    it,
                    """{"backends":[{"id":"$hogliteId","kind":"hoglite","url":"http://127.0.0.1:1"}]}""",
                )
            }
        // A stub local store holding `cust` so the real Client auth + namespace gate + scan route relays `team_42`.
        val localCatalog =
            Proxy.newProxyInstance(CatalogStore::class.java.classLoader, arrayOf(CatalogStore::class.java)) { _, m, _ ->
                when (m.name) {
                    "getCatalog" -> CatalogInfo(1L, cust, "s3://bucket-cust/tables/", 1L, 0L)
                    else -> error("unexpected local store call: ${m.name}")
                }
            } as CatalogStore
        val relayCfg =
            Config(port = 0, hydratorIntervalMs = 0).copy(
                authMode = "enforce",
                authIssuer = TestTokens.ISSUER,
                authJwksFile = keyFile.toString(),
                authPredicateFields = "team_id",
                authSessionProfile = "on",
                backendsFile = backendsFile.toString(),
                mountHostsFile = hostsFile.toString(),
                readSessionProfile = "example.aws-session",
                readSessionRelay = "on",
                readSessionRemoteTargets = "remote:events,remote:imports",
            )
        StaticMountHosts(relayCfg.mountHosts).use { mounts ->
            val selector = CatalogStoreSelector(localCatalog, relayCfg, mountHosts = mounts)
            testApplication {
                application {
                    installAuth(
                        AuthService.fromConfig(relayCfg),
                        relayCfg.readSession?.let {
                            ReadSessionConfig(
                                it,
                                relayCfg.reservedNamespaces,
                                relays = selector::relaysReadSession,
                            )
                        },
                    )
                    installNamespaceGate(selector)
                    install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                    install(StatusPages) { installErrorMapping() }
                    installScanRoutes(selector)
                }
                for (good in listOf(
                    "${scanPath()}&include=column_stats,split_offsets&stats_fields=1,2",
                    "${scanPath()}&include=column_stats&include=split_offsets&stats_fields=1&stats_fields=2",
                )) {
                    val ok =
                        client.get(good) {
                            header(HttpHeaders.Authorization, "Bearer ${session()}")
                        }
                    assertThat(ok.status).describedAs(good).isEqualTo(HttpStatusCode.OK)
                    assertThat(ok.headers[HttpHeaders.CacheControl]).describedAs(good).isEqualTo("no-store")
                    val file = mapper.readTree(ok.bodyAsText()).single()["data_file"]
                    assertThat(file["column_stats"].map { it["field_id"].asLong() }).containsExactly(1L, 2L)
                    assertThat(file["split_offsets"].map { it.asLong() }).containsExactly(4L, 512L)
                }

                // Non-canonical %2C and route-named keys that MountHostClient.query would otherwise normalize or strip
                // are rejected with 400 on the Client relay path, matching direct Host behavior.
                for (bad in listOf(
                    "${scanPath()}&include=column_stats%2Csplit_offsets",
                    "${scanPath()}&table=x",
                    "${scanPath()}&catalog=other",
                    "${scanPath()}&namespace=other",
                    "${scanPath()}&include=",
                    "${scanPath()}&include=column_stats&stats_fields=0",
                    "${scanPath()}&extra=1",
                )) {
                    val refused =
                        client.get(bad) {
                            header(HttpHeaders.Authorization, "Bearer ${session()}")
                        }
                    assertThat(refused.status).describedAs(bad).isEqualTo(HttpStatusCode.BadRequest)
                    assertThat(refused.headers[HttpHeaders.CacheControl]).describedAs(bad).isEqualTo("no-store")
                }

                for (invalid in listOf(
                    "${scanPath()}&include=foo",
                    "${scanPath()}&stats_fields=1",
                    "${scanPath()}&include=split_offsets&stats_fields=1",
                )) {
                    val refused =
                        client.get(invalid) {
                            header(HttpHeaders.Authorization, "Bearer ${session()}")
                        }
                    assertThat(refused.status).describedAs(invalid).isEqualTo(HttpStatusCode.UnprocessableEntity)
                    assertThat(refused.headers[HttpHeaders.CacheControl]).describedAs(invalid).isEqualTo("no-store")
                }
            }
        }
    }

    @Test
    fun `a read session's plan is counted as its own mode and refused past the unpaged cap`() {
        val prefix = "$source/org_id=$orgA/team_id=47/"
        catalogs.createNamespace(source, "team_47")
        catalogs.setNamespaceContainment(source, "team_47", NamespaceContainment("team_id", 47, orgA))
        catalogs.createTable(source, "team_47", "events", listOf(ColumnDef("v", ColType.LONG)))
        val files =
            (1..2).map {
                FileRegistration(
                    "s3://bucket/${prefix}events/b$it.parquet",
                    10,
                    1_000,
                    20,
                    null,
                    null,
                )
            }
        commits.commit(source, CommitRequest(appends = listOf(TableAppend("team_47", "events", files))))
        val registry = SimpleMeterRegistry().also { Metrics.bind(it) }

        fun served() =
            registry.find("hoglake_scan_requests_total").tag("mode", "read_session").counter()?.count() ?: 0.0

        fun planned() = registry.find("hoglake_scan_files").tag("mode", "read_session").summary()?.totalAmount() ?: 0.0
        try {
            val port = ports.first()
            val ok = send(port, scanPath(), session())
            assertThat(ok.statusCode()).describedAs(ok.body()).isEqualTo(200)
            assertThat(served() to planned()).isEqualTo(1.0 to 1.0)
            val uuid = catalogs.getTable(source, "team_47", "events").tableUuid
            val refused =
                send(
                    port,
                    "/v1/catalogs/$cust/namespaces/team_47/tables/events/scan?snapshot=${head()}&table_uuid=$uuid",
                    session(team = 47, imports = prefix),
                )
            assertThat(refused.statusCode()).describedAs(refused.body()).isEqualTo(422)
            assertThat(refused.body())
                .contains("exceeds maximum 1 files")
                .contains("HOGLAKE_SCAN_UNPAGED_MAX_FILES")
                .contains("raise the cap")
            assertThat(served()).isEqualTo(1.0)
        } finally {
            Metrics.clear()
        }
    }

    @Test
    fun `a stream table is served to the session's own team under the events grant`() {
        for (port in ports) {
            val table = send(port, "$ns/tables/pageviews?totals=false", session())
            assertThat(table.statusCode()).describedAs(table.body()).isEqualTo(200)
            val described = mapper.readTree(table.body())
            assertThat(described["namespace"].asText()).isEqualTo("team_42")
            assertThat(described.fieldNames().asSequence().toList())
                .doesNotContain("record_count", "file_count", "file_size_bytes", "totals_snapshot_id", "totals_as_of")
            // The scan as an engine sends it: the snapshot and UUID of the table answer.
            val scan =
                "$ns/tables/pageviews/scan?snapshot=${described["read_snapshot_id"].asLong()}" +
                    "&table_uuid=${described["table_uuid"].asText()}"

            val files = send(port, scan, session())
            assertThat(files.statusCode()).describedAs(files.body()).isEqualTo(200)
            // The team's file alone: the other team's file in the same table is not in the answer.
            assertThat(mapper.readTree(files.body()).map { it["data_file"]["path"].asText() })
                .containsExactly(streamFile)
            assertThat(files.body()).doesNotContain("s43.parquet")
            assertThat(files.headers().firstValue("Cache-Control")).hasValue("no-store")

            // The events grant bounds it: another team's prefix, or another root.
            for (events in listOf("$streamSource/team_id=420/", "other/team_id=42/")) {
                val refused = send(port, scan, session(events = events))
                assertThat(refused.statusCode()).describedAs(refused.body()).isEqualTo(403)
                assertThat(refused.body()).doesNotContain("s42.parquet", "bucket", streamSource)
            }
            // The import half does not need the events grant.
            assertThat(send(port, scanPath(), session(events = "other/team_id=42/")).statusCode()).isEqualTo(200)
        }
    }

    @Test
    fun `the namespace and the table list take no query`() {
        for (port in ports) {
            for (route in listOf(ns, "$ns/tables")) {
                for (query in listOf(
                    "?snapshot=${head()}",
                    "?at_timestamp=2026-01-01T00:00:00Z",
                    "?snapshot=1&at_timestamp=2026-01-01T00:00:00Z",
                    "?totals=false",
                )) {
                    val refused = send(port, "$route$query", session())
                    assertThat(refused.statusCode()).describedAs("$route$query").isEqualTo(400)
                    assertThat(refused.body()).describedAs("$route$query").doesNotContain("team_42", "events")
                    assertThat(refused.headers().firstValue("Cache-Control")).hasValue("no-store")
                }
            }
        }
    }

    @Test
    fun `the scan needs the pinned snapshot and the table's own uuid`() {
        for (port in ports) {
            for (bad in listOf(
                "$ns/tables/events/scan",
                "$ns/tables/events/scan?snapshot=${head()}",
                "$ns/tables/events/scan?table_uuid=${tableUuid()}",
                "$ns/tables/events/scan?snapshot=0${head()}&table_uuid=${tableUuid()}",
                "${scanPath()}&snapshot=${head()}",
                "${scanPath()}&table_uuid=${tableUuid()}",
                "${scanPath()}&include=",
                "${scanPath()}&include=column_stats,",
                "${scanPath()}&include=column_stats%2Csplit_offsets",
                "${scanPath()}&include=column_stats&stats_fields=",
                "${scanPath()}&include=column_stats&stats_fields=0",
                "${scanPath()}&include=column_stats&stats_fields=-1",
                "${scanPath()}&include=column_stats&stats_fields=01",
                "${scanPath()}&include=column_stats&stats_fields=abc",
                "${scanPath()}&include=column_stats&extra=1",
                "${scanPath()}&table=x",
            )) {
                val refused = send(port, bad, session())
                assertThat(refused.statusCode()).describedAs(bad).isEqualTo(400)
                assertThat(refused.headers().firstValue("Cache-Control")).describedAs(bad).hasValue("no-store")
            }
            for (invalid in listOf(
                "${scanPath()}&include=foo",
                "${scanPath()}&include=COLUMN_STATS",
                "${scanPath()}&stats_fields=1",
                "${scanPath()}&include=split_offsets&stats_fields=1",
            )) {
                val refused = send(port, invalid, session())
                assertThat(refused.statusCode()).describedAs(invalid).isEqualTo(422)
                assertThat(mapper.readTree(refused.body())["error"].asText())
                    .describedAs(invalid)
                    .isEqualTo("validation")
                assertThat(refused.headers().firstValue("Cache-Control")).describedAs(invalid).hasValue("no-store")
            }
            // Another table's UUID, of the same organization.
            val other = catalogs.getTable(source, "team_43", "events").tableUuid.toString()
            assertMissing(send(port, scanPath(uuid = other), session()), "another table's uuid")
            assertMissing(
                send(port, scanPath(uuid = "00000000-0000-4000-8000-000000000000"), session()),
                "an unknown uuid",
            )
            // Valid totals=true returns exact grant-checked counts; malformed values are rejected.
            val totalsResp = send(port, "$ns/tables/events?totals=true", session())
            assertThat(totalsResp.statusCode()).describedAs(totalsResp.body()).isEqualTo(200)
            val totalsJson = mapper.readTree(totalsResp.body())
            assertThat(totalsJson["record_count"].asLong()).isGreaterThan(0L)
            assertThat(totalsJson["file_count"].asLong()).isGreaterThan(0L)
            assertThat(totalsJson["file_size_bytes"].asLong()).isGreaterThan(0L)
            assertThat(totalsJson["delete_count"].asLong()).isGreaterThan(0L)
            assertThat(totalsJson.has("totals_snapshot_id")).isFalse()
            assertThat(send(port, "$ns/tables/events?totals=TRUE", session()).statusCode()).isEqualTo(400)
            assertThat(send(port, "$ns/tables/events?snapshot=${head()}", session()).statusCode()).isEqualTo(400)
        }
    }

    @Test
    fun `a file outside the two remote grants refuses the whole scan without its path`() {
        for (port in ports) {
            for (imports in listOf(
                "$source/org_id=$orgA/team_id=420/",
                "$source/org_id=$orgB/team_id=42/",
                // The data file is inside this grant; its deletion vector is not.
                "${importsPrefix}events/",
            )) {
                val scan = send(port, scanPath(), session(imports = imports))
                assertThat(scan.statusCode()).describedAs(scan.body()).isEqualTo(403)
                assertThat(scan.body()).doesNotContain("a.parquet", "a.dv", "bucket", source, orgA)
                val totals = send(port, "$ns/tables/events?totals=true", session(imports = imports))
                assertThat(totals.statusCode()).describedAs(totals.body()).isEqualTo(403)
                assertThat(totals.body())
                    .doesNotContain("a.parquet", "a.dv", "bucket", source, orgA, "record_count", "delete_count")
            }
        }
    }

    @Test
    fun `the served caller rule is unchanged for a read session`() {
        for (port in ports) {
            for (suffix in listOf(
                "",
                "/tables",
                "/tables/events",
                "/tables/events/scan?snapshot=1&table_uuid=${tableUuid()}",
            )) {
                // Another team of the same organization, and a team of another organization.
                assertMissing(send(port, "/v1/catalogs/$cust/namespaces/team_43$suffix", session()), "team_43$suffix")
                assertMissing(send(port, "/v1/catalogs/$cust/namespaces/team_46$suffix", session()), "team_46$suffix")
                // The mark's organization is not the caller's, whatever team the caller holds.
                assertMissing(send(port, "$ns$suffix", session(org = orgB)), "another org$suffix")
                assertMissing(send(port, "$ns$suffix", session(team = 43)), "another prd$suffix")
                // The session names another catalog than the path.
                assertMissing(send(port, "$ns$suffix", session(catalog = "other")), "another catalog$suffix")
                // The source catalog itself is never a read session's.
                assertMissing(
                    send(port, "/v1/catalogs/$source/namespaces/team_42$suffix", session(catalog = source)),
                    "the source catalog$suffix",
                )
            }
        }
    }

    @Test
    fun `no other route selects the read verifier`() {
        for (port in ports) {
            for ((method, path) in listOf(
                "GET" to "/v1/catalogs/$cust/namespaces",
                "GET" to "/v1/catalogs/$cust",
                "GET" to "$ns/tables/events/files",
                "DELETE" to "$ns/tables/events",
                "POST" to "$ns/tables",
                "GET" to "/v1/catalogs/$cust/namespaces/team_042",
                "GET" to "/v1/catalogs/$cust/namespaces/TEAM_42",
            )) {
                val response = send(port, path, session(), method)
                assertThat(response.statusCode()).describedAs("%s %s: %s", method, path, response.body()).isIn(401, 404)
                assertThat(response.body()).doesNotContain("a.parquet")
            }
            // A token that mixes the ordinary audience in is no read session and no ordinary token.
            val mixed = session(audiences = """["trino-session","hoglake-session","hoglite-session","hoglake"]""")
            assertThat(send(port, ns, mixed).statusCode()).isEqualTo(401)
        }
        // The public listener has no local-only route, with or without the profile.
        val localOnly = send(publicPort, "/v1/local-only/catalogs/$cust/namespaces/team_42", session())
        assertThat(localOnly.statusCode()).describedAs(localOnly.body()).isEqualTo(501)
    }
}
