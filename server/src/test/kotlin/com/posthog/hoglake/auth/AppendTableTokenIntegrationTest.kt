package com.posthog.hoglake.auth

import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.configureApiListener
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.wireObjectMapper
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.util.UUID

/**
 * Real PostgreSQL-backed integration tests for append-only table tokens.
 *
 * Exercises CommitService path ownership (unmarked and org-marked contained
 * namespaces), recorded `hog_data_file` and `hog_delete_file` refusal,
 * prepared-commit receipt replay, redacted `table_recreated` vs ungranted 404,
 * and partition read authorization ahead of table-dependent validation.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AppendTableTokenIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val pair = TestTokens.keyPair()
    private val keyFile =
        Files.createTempFile("hoglake-append-table-", ".json").also {
            Files.writeString(it, TestTokens.jwks(pair))
        }
    private val json = wireObjectMapper()
    private val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
    private val cat = "appendint"
    private val dataPath = "s3://bucket/$cat"
    private val org = "01a1e5de-1ac5-0000-e53e-d2f9a77deae4"
    private val otherOrg = "02b2f6ef-2bd6-0000-f64f-e3a0b88efbf5"
    private val columns = listOf(ColumnDef("v", ColType.LONG))

    private val eventsUuid: UUID
    private val otherUuid: UUID
    private val orgTableUuid: UUID
    private val partitionedOtherUuid: UUID
    private val droppedOnlyUuid: UUID
    private val recreatedOldUuid: UUID
    private val recreatedNewUuid: UUID

    init {
        catalogs.createCatalog(cat, dataPath)
        catalogs.createNamespace(cat, "main")
        eventsUuid = catalogs.createTable(cat, "main", "events", columns).tableUuid
        otherUuid = catalogs.createTable(cat, "main", "other", columns).tableUuid
        partitionedOtherUuid = catalogs.createTable(cat, "main", "part_other", columns).tableUuid

        // Dropped table (never recreated).
        droppedOnlyUuid = catalogs.createTable(cat, "main", "dropped_only", columns).tableUuid
        catalogs.dropTable(cat, "main", "dropped_only", author = "test", message = "setup")

        // Dropped-then-recreated table: old UUID is dropped, new UUID is live.
        recreatedOldUuid = catalogs.createTable(cat, "main", "recreated", columns).tableUuid
        catalogs.dropTable(cat, "main", "recreated", author = "test", message = "setup")
        recreatedNewUuid = catalogs.createTable(cat, "main", "recreated", columns).tableUuid

        // Org-marked contained namespace: layout is org_id=<org>/team_id=9400/<table>/.
        catalogs.createNamespace(cat, "team_9400")
        catalogs.setNamespaceContainment(cat, "team_9400", NamespaceContainment("team_id", 9400, org))
        orgTableUuid = catalogs.createTable(cat, "team_9400", "org_events", columns).tableUuid
    }

    @AfterAll
    fun close() {
        http.close()
        db.close()
        Files.deleteIfExists(keyFile)
    }

    private fun appendToken(vararg uuids: UUID): String {
        val now = System.currentTimeMillis() / 1000
        val list = uuids.joinToString(",") { "\"$it\"" }
        val claims =
            """
            {
                "iss":"${TestTokens.ISSUER}",
                "aud":"${TestTokens.AUDIENCE}",
                "sub":"hlc_stream",
                "jti":"jti-${UUID.randomUUID()}",
                "ten":"tenant",
                "org":"$org",
                "cat":{"$cat":["append"]},
                "tab":{"$cat":[$list]},
                "cli":"stream-writer",
                "iat":$now,
                "exp":${now + 900}
            }
            """.trimIndent()
        return TestTokens.mint(pair, claims)
    }

    private fun writeToken(): String =
        TestTokens.mint(pair, TestTokens.tenantClaims(catalogs = mapOf(cat to listOf("write"))))

    private fun withServer(block: (port: Int) -> Unit) {
        val cfg =
            Config(port = 0, hydratorIntervalMs = 0).copy(
                authMode = AuthMode.ENFORCE.wire,
                authIssuer = TestTokens.ISSUER,
                authJwksFile = keyFile.toString(),
            )
        val app = App.build(cfg, db.jdbi)
        val server = embeddedServer(Netty, configure = { configureApiListener(cfg) }) { app.module(this) }
        try {
            server.start(wait = false)
            block(runBlocking { server.engine.resolvedConnectors().first().port })
        } finally {
            server.stop(0, 1000)
            app.close()
        }
    }

    private fun call(
        port: Int,
        token: String,
        method: String,
        path: String,
        body: String? = null,
    ): HttpResponse<String> =
        http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port/v1/catalogs/$cat$path"))
                .header("Authorization", "Bearer $token")
                .header("Content-Type", "application/json")
                .method(
                    method,
                    body?.let { HttpRequest.BodyPublishers.ofString(it) } ?: HttpRequest.BodyPublishers.noBody(),
                )
                .build(),
            HttpResponse.BodyHandlers.ofString(),
        )

    private fun headSnapshot(): Long = catalogs.getCatalog(cat).headSnapshotId

    private fun appendBody(
        namespace: String,
        table: String,
        expectedUuid: UUID,
        path: String,
        idempotencyKey: UUID? = null,
    ): String {
        val keyField = if (idempotencyKey != null) ""","idempotency_key":"$idempotencyKey"""" else ""
        return """
            {
                "appends": [
                    {
                        "namespace": "$namespace",
                        "table": "$table",
                        "expected_table_uuid": "$expectedUuid",
                        "files": [{"path": "$path", "file_size_bytes": 128, "record_count": 4}]
                    }
                ]$keyField
            }
            """.trimIndent()
    }

    @Test
    fun `commit enforces ownership, recorded data and delete paths, receipt replay, and redacted conflicts`() =
        withServer { port ->
            val token = appendToken(eventsUuid, orgTableUuid, recreatedOldUuid, droppedOnlyUuid)

            // 1. Prepared append succeeds and lost-response retry replays 200 without advancing snapshot.
            val opKey = UUID.randomUUID()
            val dataFilePath = "$dataPath/data/main/events/part-1.parquet"
            val preparedBody = appendBody("main", "events", eventsUuid, dataFilePath, idempotencyKey = opKey)
            val first = call(port, token, "POST", "/commit/prepared", preparedBody)
            assertThat(first.statusCode()).describedAs(first.body()).isEqualTo(200)
            val snapAfterFirst = headSnapshot()

            val replay = call(port, token, "POST", "/commit/prepared", preparedBody)
            assertThat(replay.statusCode()).describedAs(replay.body()).isEqualTo(200)
            assertThat(replay.body()).isEqualTo(first.body())
            assertThat(headSnapshot()).isEqualTo(snapAfterFirst)

            // 1b. Unknown receipt fingerprint version fails closed with retryable 503 for append-only table tokens.
            val unknownVerKey = UUID.randomUUID()
            val unknownVerBody =
                appendBody("main", "events", eventsUuid, "$dataPath/data/main/events/part-ver.parquet", unknownVerKey)
            val seeded = call(port, token, "POST", "/commit/prepared", unknownVerBody)
            assertThat(seeded.statusCode()).describedAs(seeded.body()).isEqualTo(200)
            val snapAfterSeeded = headSnapshot()
            db.jdbi.useHandle<RuntimeException> { h ->
                h.createUpdate(
                    "UPDATE hog_commit_receipt SET fingerprint = set_byte(fingerprint, 0, 127) " +
                        "WHERE idempotency_key = :key",
                ).bind("key", unknownVerKey).execute()
            }
            val unverifiedReplay = call(port, token, "POST", "/commit/prepared", unknownVerBody)
            assertThat(unverifiedReplay.statusCode()).describedAs(unverifiedReplay.body()).isEqualTo(503)
            assertThat(unverifiedReplay.body()).contains("commit_outcome_unknown")
            assertThat(headSnapshot()).isEqualTo(snapAfterSeeded)

            // 2. Re-registering an already-recorded hog_data_file path (raw or percent-encoded)
            //    returns 422 and leaves snapshot unchanged.
            val dupData = call(port, token, "POST", "/commit", appendBody("main", "events", eventsUuid, dataFilePath))
            assertThat(dupData.statusCode()).describedAs(dupData.body()).isEqualTo(422)
            val pctAlias =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody("main", "events", eventsUuid, "$dataPath/data/main/events/part-%31.parquet"),
                )
            assertThat(pctAlias.statusCode()).describedAs(pctAlias.body()).isEqualTo(422)
            assertThat(headSnapshot()).isEqualTo(snapAfterSeeded)

            // 2b. Duplicate path within the same append request returns 422 and leaves snapshot unchanged.
            val freshDupPath = "$dataPath/data/main/events/dup-same-req.parquet"
            val sameReqDup =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    """
                    {
                        "appends": [{
                            "namespace": "main",
                            "table": "events",
                            "expected_table_uuid": "$eventsUuid",
                            "files": [
                                {"path": "$freshDupPath", "file_size_bytes": 128, "record_count": 4},
                                {"path": "$freshDupPath", "file_size_bytes": 128, "record_count": 4}
                            ]
                        }]
                    }
                    """.trimIndent(),
                )
            assertThat(sameReqDup.statusCode()).describedAs(sameReqDup.body()).isEqualTo(422)
            assertThat(headSnapshot()).isEqualTo(snapAfterSeeded)

            // 3. Seed a deletion vector in hog_delete_file using a write token, then try to append that path -> 422.
            val filesResp = call(port, writeToken(), "GET", "/namespaces/main/tables/events/files")
            assertThat(filesResp.statusCode()).isEqualTo(200)
            val dataFileId = json.readTree(filesResp.body()).first()["data_file_id"].asLong()
            val dvPath = "$dataPath/data/main/events/dv-1.puffin"
            val dvCommit =
                call(
                    port,
                    writeToken(),
                    "POST",
                    "/commit",
                    """
                    {
                        "read_snapshot": $snapAfterSeeded,
                        "deletes": [{
                            "namespace": "main",
                            "table": "events",
                            "files": [{
                                "data_file_id": $dataFileId,
                                "path": "$dvPath",
                                "delete_count": 1,
                                "file_size_bytes": 64
                            }]
                        }]
                    }
                    """.trimIndent(),
                )
            assertThat(dvCommit.statusCode()).describedAs(dvCommit.body()).isEqualTo(200)
            val snapAfterDv = headSnapshot()

            val dupDv = call(port, token, "POST", "/commit", appendBody("main", "events", eventsUuid, dvPath))
            assertThat(dupDv.statusCode()).describedAs(dupDv.body()).isEqualTo(422)
            assertThat(headSnapshot()).isEqualTo(snapAfterDv)

            // 4. Per-table prefix refusal on unmarked namespace -> 422, snapshot unchanged.
            //    A path pointing at another contained namespace must fail with the append-prefix
            //    422 instead of a namespace-containment error naming that other namespace.
            val wrongPrefix =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody("main", "events", eventsUuid, "$dataPath/data/main/other/hijack.parquet"),
                )
            assertThat(wrongPrefix.statusCode()).describedAs(wrongPrefix.body()).isEqualTo(422)
            assertThat(wrongPrefix.body()).contains("outside table prefix")
            val otherContained =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody(
                        "main",
                        "events",
                        eventsUuid,
                        "$dataPath/org_id=$org/team_id=9400/org_events/hijack.parquet",
                    ),
                )
            assertThat(otherContained.statusCode()).describedAs(otherContained.body()).isEqualTo(422)
            assertThat(otherContained.body()).contains("outside table prefix")
            assertThat(otherContained.body()).doesNotContain("team_9400")
            assertThat(headSnapshot()).isEqualTo(snapAfterDv)

            // 5. Org-marked contained namespace: containment-aware table root succeeds; wrong org or table -> 422.
            val orgOk =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody(
                        "team_9400",
                        "org_events",
                        orgTableUuid,
                        "$dataPath/org_id=$org/team_id=9400/org_events/part-1.parquet",
                    ),
                )
            assertThat(orgOk.statusCode()).describedAs(orgOk.body()).isEqualTo(200)
            val snapAfterOrg = headSnapshot()

            for (badPath in listOf(
                "$dataPath/org_id=$org/team_id=9400/other/part.parquet",
                "$dataPath/org_id=$otherOrg/team_id=9400/org_events/part.parquet",
                "$dataPath/data/team_9400/org_events/part.parquet",
            )) {
                val res =
                    call(
                        port,
                        token,
                        "POST",
                        "/commit",
                        appendBody("team_9400", "org_events", orgTableUuid, badPath),
                    )
                assertThat(res.statusCode()).describedAs("%s: %s", badPath, res.body()).isEqualTo(422)
            }
            assertThat(headSnapshot()).isEqualTo(snapAfterOrg)

            // 6. Probing an ungranted live table with a granted expected_table_uuid -> 404 (not 409) and no UUID leak.
            val probeUngranted =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody("main", "other", eventsUuid, "$dataPath/data/main/other/probe.parquet"),
                )
            assertThat(probeUngranted.statusCode()).describedAs(probeUngranted.body()).isEqualTo(404)
            assertThat(probeUngranted.body()).doesNotContain(otherUuid.toString())
            assertThat(headSnapshot()).isEqualTo(snapAfterOrg)

            // 7. Recreated table where expected_table_uuid WAS the prior incarnation -> redacted 409 table_recreated.
            val recreated =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody("main", "recreated", recreatedOldUuid, "$dataPath/data/main/recreated/p.parquet"),
                )
            assertThat(recreated.statusCode()).describedAs(recreated.body()).isEqualTo(409)
            assertThat(recreated.body()).contains("table_recreated")
            assertThat(recreated.body()).doesNotContain(recreatedNewUuid.toString())
            assertThat(headSnapshot()).isEqualTo(snapAfterOrg)

            // 8. Dropped (not recreated) table -> 404 (not 409 table_dropped).
            val dropped =
                call(
                    port,
                    token,
                    "POST",
                    "/commit",
                    appendBody("main", "dropped_only", droppedOnlyUuid, "$dataPath/data/main/dropped_only/p.parquet"),
                )
            assertThat(dropped.statusCode()).describedAs(dropped.body()).isEqualTo(404)
            assertThat(dropped.body()).doesNotContain("table_dropped")
            assertThat(headSnapshot()).isEqualTo(snapAfterOrg)
        }

    @Test
    fun `partition listing and lookup authorize ungranted tables before table-dependent 422 validation`() =
        withServer { port ->
            val token = appendToken(eventsUuid)

            // Out-of-range filter key_index on an ungranted table returns 404, not 422.
            val listRes =
                call(port, token, "GET", "/namespaces/main/tables/part_other/partitions?filter=99:abc")
            assertThat(listRes.statusCode()).describedAs(listRes.body()).isEqualTo(404)
            assertThat(listRes.body()).doesNotContain("partition key_index")

            // Wrong spec_id / arity on an ungranted partitioned table returns 404, not 422.
            val lookupRes =
                call(
                    port,
                    token,
                    "POST",
                    "/namespaces/main/tables/part_other/partitions/lookup?spec_id=999",
                    """["a","b","c"]""",
                )
            assertThat(lookupRes.statusCode()).describedAs(lookupRes.body()).isEqualTo(404)
            assertThat(lookupRes.body()).doesNotContain("spec")
        }
}
