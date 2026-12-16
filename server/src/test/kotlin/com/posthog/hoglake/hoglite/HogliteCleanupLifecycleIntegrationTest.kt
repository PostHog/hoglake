package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.App
import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.PartialResult
import com.posthog.hoglake.service.PatchField
import com.posthog.hoglake.service.RemovalStore
import com.sun.net.httpserver.HttpServer
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.testing.testApplication
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.security.interfaces.ECPublicKey
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean

/** Real purge SQL, foreign-key refusals and response-loss schedules on the published pinned engine. */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteCleanupLifecycleIntegrationTest {
    private val engine by lazy { HogliteConformanceEngine() }
    private var started = false
    private val json = jacksonObjectMapper()

    private data class Attempt(val txid: String, val tenant: String)

    private val attempts = CopyOnWriteArrayList<Attempt>()
    private val tenantTraffic = CopyOnWriteArrayList<String>()

    @AfterAll
    fun close() {
        if (started) engine.close()
    }

    private fun fixture(
        rule: (String) -> Pair<Int, String>? = { null },
        sleeper: (Long) -> Unit = {},
        afterApply: (String) -> Unit = {},
        beforeApply: (String) -> Unit = {},
        observe: (String, SimpleMeterRegistry) -> Unit = { _, _ -> },
        /** Bind the store to one request ([HogliteClient.forRequest]), which tracks the request's applied txs. */
        requestBound: Boolean = false,
        body: (HogliteCatalogStore, String, String) -> Unit,
    ) {
        val running = engine
        started = true
        val upstream = HttpClient.newHttpClient()
        val relay = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        relay.createContext("/") { ex ->
            val raw = ex.requestBody.readBytes()
            if (ex.requestURI.path.startsWith("/v1/t/")) tenantTraffic += ex.requestURI.path.split('/')[3]
            val txid = if (raw.isEmpty()) "" else json.readTree(raw)["txid"]?.asText().orEmpty()
            if (txid.isNotEmpty()) attempts += Attempt(txid, ex.requestURI.path.split('/')[3])
            val decision = rule(txid)
            beforeApply(txid)
            // Ambiguity is injected AFTER successful apply. Other schedules refuse before forwarding.
            val answer =
                if (decision == null || decision.first == 422) {
                    upstream.send(
                        HttpRequest.newBuilder(URI.create(running.url() + ex.requestURI))
                            .header("Content-Type", "application/json")
                            .method(ex.requestMethod, HttpRequest.BodyPublishers.ofByteArray(raw)).build(),
                        HttpResponse.BodyHandlers.ofByteArray(),
                    )
                } else {
                    null
                }
            if (decision?.first == 422) check(answer!!.statusCode() == 200)
            if (answer?.statusCode() == 200) afterApply(txid)
            val bytes = decision?.second?.toByteArray() ?: answer!!.body()
            // The tenant's trusted data_path rides on a header (#668): a relay
            // that dropped it would make every catalog behind it a legacy one.
            answer?.headers()?.allValues(HogliteClient.DATA_PATH_HEADER)?.forEach {
                ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, it)
            }
            ex.sendResponseHeaders(
                decision?.first ?: answer!!.statusCode(),
                if (bytes.isEmpty()) -1 else bytes.size.toLong(),
            )
            ex.responseBody.use { it.write(bytes) }
        }
        relay.start()
        val client = HogliteClient("http://127.0.0.1:${relay.address.port}", sleeper = sleeper)
        val store =
            HogliteCatalogStore(
                if (requestBound) client.forRequest("synthetic-lapsing") else client,
                HogliteConformanceEngine.TENANTS,
                dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
            )
        val meters = SimpleMeterRegistry()
        Metrics.bind(meters)
        try {
            val cat = "hygiene" + UUID.randomUUID().toString().replace("-", "")
            store.createCatalog(cat, "s3://hoglake-it/$cat")
            val tenant = store.catalogOperation(cat) { store.boundTenant(cat) }
            attempts.clear()
            body(store, cat, tenant)
            observe(cat, meters)
        } finally {
            Metrics.clear()
            meters.close()
            client.close()
            relay.stop(0)
        }
    }

    private fun write(
        store: HogliteCatalogStore,
        cat: String,
        sql: String,
        vararg args: Any?,
    ) = store.catalogOperation(cat) {
        store.runTx(cat, HogliteCatalogStore.freshTxid("fixture"), null, HogliteTx().apply { add(sql, *args) })
    }

    private fun rows(
        store: HogliteCatalogStore,
        cat: String,
        sql: String,
        vararg args: Any?,
    ): List<List<Any?>> =
        store.catalogOperation(cat) {
            store.queryCatalog(cat, sql, *args).rows
        }

    /** A table for a raw file row to reference (files.table_id REFERENCES tables); its id. */
    private fun fileTable(
        store: HogliteCatalogStore,
        cat: String,
    ): Long {
        store.createNamespace(cat, "ns")
        return store.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG))).tableId
    }

    private fun seed(
        store: HogliteCatalogStore,
        cat: String,
    ) {
        val old = HogliteSchema.fmt(Instant.now().minusSeconds(40 * 86400))
        val now = HogliteSchema.now()
        write(
            store,
            cat,
            "INSERT INTO maintenance_runs(task, run_trigger, started_at, finished_at, status) " +
                "VALUES ('cleanup','manual',?,?, 'ok')",
            old,
            old,
        )
        for ((key, time) in listOf("old" to old, "keep" to now)) {
            write(store, cat, "INSERT INTO receipts VALUES (?, 'fp', 0, 0, ?)", key, time)
            // The receipt's ended count goes with it (receipt_ended REFERENCES receipts ON DELETE CASCADE).
            write(store, cat, "INSERT INTO receipt_ended VALUES (?, 1)", key)
            write(
                store,
                cat,
                "INSERT INTO removals(path,file_kind,reason,queued_snapshot,queued_at,drained_at,drained_outcome) " +
                    "VALUES (?, 'data','snapshot_expiry',0,?,?, 'absent')",
                key,
                time,
                time,
            )
        }
    }

    private fun cleanup(
        store: HogliteCatalogStore,
        cat: String,
    ) = RemovalStore(engine.config()).use { objects ->
        HogliteCleanup(engine.config().copy(receiptRetentionSeconds = 3600), store, objects)
            .runOnce(cat, 10, MaintenanceTrigger.MANUAL)
    }

    private fun receiptFailures(cat: String): Double =
        Metrics.boundRegistry!!
            .find("hoglake_commit_receipt_purge_failures_total").tag("catalog", cat).counter()?.count() ?: 0.0

    private fun phaseNames(): List<String> =
        attempts.map {
            it.txid.substringBefore(':')
        }.filter { it.startsWith("cleanup-") }

    private fun queue(
        store: HogliteCatalogStore,
        cat: String,
        path: String,
        reason: String = "snapshot_expiry",
    ) {
        write(
            store,
            cat,
            "INSERT INTO removals(path,file_kind,reason,queued_snapshot,queued_at,scheduled_at) " +
                "VALUES (?, 'data', ?, 0, ?, ?)",
            path,
            reason,
            HogliteSchema.now(),
            HogliteSchema.fmt(Instant.now().minusSeconds(86400)),
        )
    }

    @Test
    fun `manual cleanup route uses placement and server S3 configuration without PostgreSQL`() =
        fixture { store, cat, tenant ->
            val id = UUID.randomUUID()
            val file = Files.createTempFile("cleanup-backends", ".json")
            Files.writeString(file, """{"backends":[{"id":"$id","kind":"hoglite","url":"${engine.url()}"}]}""")
            val cfg =
                engine.config().copy(
                    defaultBackend = "none",
                    backendsFile = file.toString(),
                    authMode = "enforce",
                    hogliteDataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                    jdbcUrl = "jdbc:no-such-driver:must-not-open",
                )
            val pair = TestTokens.keyPair()
            val auth =
                AuthService(
                    AuthMode.ENFORCE,
                    JwtVerifier(
                        TestTokens.ISSUER,
                        TestTokens.AUDIENCE,
                        StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                        backends = cfg.backendKinds,
                    ),
                )
            val token =
                TestTokens.mint(
                    pair,
                    TestTokens.operatorClaims().dropLast(1) +
                        """, "cat":{"$cat":["admin"]}, "rtg":{"b":"hoglite","be":"$id","t":"$tenant"}}""",
                )
            val path = "s3://hoglake-it/$cat/manual"
            queue(store, cat, path)
            engine.s3Client().use { s3 ->
                s3.putObject(
                    { it.bucket("hoglake-it").key("$cat/manual") },
                    software.amazon.awssdk.core.sync.RequestBody.fromString("delete"),
                )
            }
            try {
                App.build(cfg).use { app ->
                    testApplication {
                        application { app.module(this, auth) }
                        val response =
                            client.post("/v1/catalogs/$cat/maintenance/cleanup?batch=1") {
                                header(HttpHeaders.Authorization, "Bearer $token")
                            }
                        assertThat(response.status).isEqualTo(HttpStatusCode.OK)
                        assertThat(json.readTree(response.bodyAsText())["removed"].asLong()).isEqualTo(1)
                        val replay =
                            client.post("/v1/catalogs/$cat/maintenance/cleanup") {
                                header(HttpHeaders.Authorization, "Bearer $token")
                            }
                        assertThat(replay.status).isEqualTo(HttpStatusCode.OK)
                        assertThat(json.readTree(replay.bodyAsText())["removed"].asLong()).isZero()
                    }
                }
                val runRows =
                    engine.client.query(
                        HogliteConformanceEngine.TENANTS.tenantFor(cat),
                        "SELECT task, run_trigger, status FROM hog_maintenance_run ORDER BY run_id",
                    ).rows
                assertThat(runRows.map { it.take(3) })
                    .containsExactly(listOf("cleanup", "manual", "ok"), listOf("cleanup", "manual", "ok"))
                engine.s3Client().use { s3 ->
                    assertThat(s3.listObjectsV2 { it.bucket("hoglake-it").prefix("$cat/") }.contents()).isEmpty()
                }
            } finally {
                Files.delete(file)
            }
        }

    @Test
    fun `bulk and staging have separate budgets and staging distinguishes absent objects`() =
        fixture(observe = { cat, meters ->
            assertThat(
                meters.find("hoglake_files_removed_total").tags("catalog", cat).counter()?.count(),
            ).isEqualTo(3.0)
        }) { store, cat, _ ->
            val paths = (0..3).map { "s3://hoglake-it/$cat/object$it" }
            engine.s3Client().use { s3 ->
                for (path in paths.take(3)) {
                    s3.putObject(
                        { it.bucket("hoglake-it").key(path.substringAfter("s3://hoglake-it/")) },
                        software.amazon.awssdk.core.sync.RequestBody.fromString("delete"),
                    )
                }
            }
            paths.forEachIndexed { i, path ->
                queue(
                    store,
                    cat,
                    path,
                    if (i < 2) "snapshot_expiry" else "compaction_staging",
                )
            }
            RemovalStore(engine.config()).use { objects ->
                val cleanup = HogliteCleanup(engine.config(), store, objects)
                val first = cleanup.runOnce(cat, 1)
                assertThat(first.removed).isEqualTo(2)
                assertThat(first.objectsRemoved).isEqualTo(2)
                assertThat(
                    rows(store, cat, "SELECT COUNT(*) FROM removals WHERE drained_at IS NULL").single()[0].asLong(),
                )
                    .isEqualTo(2)
                val second = cleanup.runOnce(cat, 10)
                assertThat(second.removed).isEqualTo(1)
                assertThat(second.missing).isEqualTo(1)
                assertThat(second.objectsRemoved).isEqualTo(1)
                assertThat(cleanup.runOnce(cat, 10).objectsRemoved).isZero()
            }
            engine.s3Client().use { s3 ->
                assertThat(s3.listObjectsV2 { it.bucket("hoglake-it").prefix("$cat/") }.contents()).isEmpty()
            }
            assertThat(rows(store, cat, "SELECT drained_outcome FROM removals ORDER BY id").flatten())
                .containsExactly("deleted", "deleted", "deleted", "absent")
        }

    @Test
    fun `cleanup only deletes objects for removal rows it actually acquired`() {
        var steal: () -> Unit = {}
        fixture(beforeApply = { if (it.startsWith("cleanup-claim:")) steal() }) { store, cat, _ ->
            val path = "s3://hoglake-it/$cat/unclaimed"
            engine.s3Client().use { s3 ->
                s3.putObject(
                    { it.bucket("hoglake-it").key("$cat/unclaimed") },
                    software.amazon.awssdk.core.sync.RequestBody.fromString("keep"),
                )
            }
            queue(store, cat, path)
            var stolen = false
            steal = {
                if (!stolen) {
                    stolen = true
                    write(
                        engine.store, cat,
                        "UPDATE removals SET claimed_at = ?, claimed_by = 'other-worker' WHERE path = ?",
                        HogliteSchema.now(), path,
                    )
                }
            }
            val result = cleanup(store, cat)
            assertThat(stolen).isTrue()
            assertThat(result.objectsRemoved).isZero()
            assertThat(result.removed + result.missing).isZero()
            assertThat(rows(store, cat, "SELECT claimed_by, drained_at FROM removals").single())
                .containsExactly("other-worker", null)
            engine.s3Client().use { s3 ->
                assertThat(s3.headObject { it.bucket("hoglake-it").key("$cat/unclaimed") }.contentLength()).isEqualTo(4)
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["upload", "live-file", "ended-file", "live-dv", "ended-dv"])
    fun `live and historical references keep objects and retry only once per run`(kind: String) =
        fixture { store, cat, _ ->
            val path = "s3://hoglake-it/$cat/active"
            engine.s3Client().use { s3 ->
                s3.putObject(
                    { it.bucket("hoglake-it").key("$cat/active") },
                    software.amazon.awssdk.core.sync.RequestBody.fromString("keep"),
                )
            }
            when (kind) {
                "upload" ->
                    write(
                        store,
                        cat,
                        "INSERT INTO uploads(upload_id,owner,prefix,file_kind,path,state,claimed_at,expires_at) " +
                            "VALUES ('upload','owner','prefix','data',?,'active',?,?)",
                        path,
                        HogliteSchema.now(),
                        HogliteSchema.now(),
                    )
                "live-file", "ended-file" -> {
                    val table = fileTable(store, cat)
                    write(
                        store,
                        cat,
                        "INSERT INTO files(table_id,begin_snapshot,end_snapshot,record_count,file_size_bytes," +
                            "row_id_start,stats_state,path) VALUES (?,0,?,1,4,0,'pending',?)",
                        table,
                        if (kind == "ended-file") 1 else null,
                        path,
                    )
                }
                else -> {
                    // A vector rides a data file (dvs.data_file_id REFERENCES files), so one goes in first.
                    val table = fileTable(store, cat)
                    write(
                        store,
                        cat,
                        "INSERT INTO files(id,table_id,begin_snapshot,record_count,file_size_bytes," +
                            "row_id_start,stats_state,path) VALUES (1,?,0,1,4,0,'pending',?)",
                        table,
                        "s3://hoglake-it/$cat/data-under-vector",
                    )
                    write(
                        store,
                        cat,
                        "INSERT INTO dvs(data_file_id,table_id,delete_file_id,path,delete_count,file_size_bytes," +
                            "begin_snapshot,end_snapshot,epoch) VALUES (1,?,2,?,1,4,0,?,1)",
                        table,
                        path,
                        if (kind == "ended-dv") 1 else null,
                    )
                }
            }
            queue(store, cat, path)
            val result = cleanup(store, cat)
            assertThat(result.stillReferenced).isEqualTo(1)
            assertThat(result.objectsRemoved).isZero()
            assertThat(rows(store, cat, "SELECT attempts, claimed_by, drained_at FROM removals").single())
                .containsExactly(1, null, null)
            engine.s3Client().use { s3 ->
                assertThat(s3.headObject { it.bucket("hoglake-it").key("$cat/active") }.contentLength()).isEqualTo(4)
            }
        }

    @Test
    fun `referenced first sub-batch does not starve later removal rows`() =
        fixture { store, cat, _ ->
            for (i in 0..3) {
                val path = "s3://hoglake-it/$cat/row$i"
                queue(store, cat, path)
                if (i < 2) {
                    write(
                        store,
                        cat,
                        "INSERT INTO uploads(upload_id,owner,prefix,file_kind,path,state,claimed_at,expires_at) " +
                            "VALUES (?,'owner','prefix','data',?,'active',?,?)",
                        "upload$i",
                        path,
                        HogliteSchema.now(),
                        HogliteSchema.now(),
                    )
                }
            }
            RemovalStore(engine.config()).use { objects ->
                val cleanup = HogliteCleanup(engine.config().copy(cleanupSubBatchSize = 2), store, objects)
                val result = cleanup.runOnce(cat, 10)
                assertThat(result.stillReferenced).isEqualTo(2)
                assertThat(result.removed).isEqualTo(2)
                assertThat(
                    rows(store, cat, "SELECT COUNT(*) FROM removals WHERE drained_at IS NULL").single()[0].asLong(),
                )
                    .isEqualTo(2)
                assertThat(rows(store, cat, "SELECT attempts FROM removals WHERE drained_at IS NULL").flatten())
                    .containsExactly(1, 1)
            }
        }

    @Test
    fun `per-key deletion failures release claims and count attempts without counting objects`() =
        fixture { store, cat, _ ->
            val good = "s3://hoglake-it/$cat/good"
            val failed = "s3://hoglake-it/$cat/failed"
            queue(store, cat, good)
            queue(store, cat, failed)
            val objects =
                object : RemovalStore(engine.config()) {
                    override fun deleteBatch(paths: Collection<String>): Map<String, String> = mapOf(failed to "denied")
                }
            objects.use {
                val result = HogliteCleanup(engine.config(), store, objects).runOnce(cat, 10)
                assertThat(result.removed).isEqualTo(1)
                assertThat(result.objectsRemoved).isEqualTo(1)
                assertThat(
                    rows(store, cat, "SELECT attempts,claimed_by,drained_at FROM removals WHERE path = '$failed'")
                        .single(),
                ).containsExactly(1, null, null)
            }
        }

    @ParameterizedTest
    @ValueSource(strings = ["claim", "registered"])
    fun `settlement cannot overwrite another claimant or a drained row after object deletion`(race: String) {
        var steal: () -> Unit = {}
        fixture(beforeApply = { if (it.startsWith("cleanup-settle:")) steal() }) { store, cat, _ ->
            val path = "s3://hoglake-it/$cat/settlement"
            queue(store, cat, path)
            steal = {
                if (race == "claim") {
                    write(engine.store, cat, "UPDATE removals SET claimed_by = 'other-worker' WHERE path = ?", path)
                } else {
                    write(
                        engine.store, cat,
                        "UPDATE removals SET drained_at = ?, drained_outcome = 'registered' WHERE path = ?",
                        HogliteSchema.now(), path,
                    )
                }
            }
            val result = cleanup(store, cat)
            assertThat(result.removed).isZero()
            assertThat(result.objectsRemoved).isEqualTo(1)
            assertThat(result.settledElsewhere).isEqualTo(1)
            if (race == "claim") {
                assertThat(rows(store, cat, "SELECT claimed_by,drained_at FROM removals").single())
                    .containsExactly("other-worker", null)
                assertThat(result.stillReferenced).isZero()
            } else {
                assertThat(
                    rows(store, cat, "SELECT drained_outcome FROM removals").flatten(),
                ).containsExactly("registered")
                assertThat(result.stillReferenced).isEqualTo(1)
            }
        }
    }

    @Test
    fun `untyped hygiene failure records completed drain as a partial result`() {
        val original = IllegalStateException("ledger unavailable")
        fixture(
            rule = {
                if (it.startsWith(
                        "cleanup-ledger:",
                    )
                ) {
                    503 to """{"code":"not_applied","error":"injected"}"""
                } else {
                    null
                }
            },
            sleeper = { throw original },
        ) { store, cat, _ ->
            queue(store, cat, "s3://hoglake-it/$cat/absent")
            val failure = catchThrowable { cleanup(store, cat) }
            assertThat(failure).isInstanceOf(com.posthog.hoglake.persistence.PartialResult::class.java)
            assertThat(failure.cause).isSameAs(original)
            val partial =
                (failure as com.posthog.hoglake.persistence.PartialResult).partial as
                    com.posthog.hoglake.model.CleanupResult
            assertThat(partial.removed).isEqualTo(1)
            assertThat(phaseNames()).endsWith("cleanup-ledger", "cleanup-receipts", "cleanup-drained")
            val run =
                rows(
                    store,
                    cat,
                    "SELECT status,result_json FROM maintenance_runs ORDER BY id DESC LIMIT 1",
                ).single()
            assertThat(run[0]).isEqualTo("failed")
            assertThat(json.readTree(run[1].asString())["removed"].asLong()).isEqualTo(1)
        }
    }

    /** The 200-row production purge must not scan or sort a 100,000-receipt ledger. */
    @Test
    fun `receipt retention uses a covering range without sorting at one hundred thousand rows`() =
        fixture { store, cat, _ ->
            write(
                store,
                cat,
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000) " +
                    "INSERT INTO receipts(idempotency_key,fingerprint,snapshot_id,schema_version,created_at) " +
                    "SELECT printf('key-%06d',100001-i),'fp',i,0, " +
                    "CASE WHEN i%100=0 THEN '2000-01-01T00:00:00.000Z' " +
                    "ELSE '2030-01-01T00:00:00.000Z' END FROM n",
            )
            assertThat(rows(store, cat, "SELECT COUNT(*) FROM receipts").single()[0].asLong()).isEqualTo(100_000)
            val purge =
                "DELETE FROM receipts WHERE idempotency_key IN (" +
                    "SELECT idempotency_key FROM receipts WHERE created_at < ? ORDER BY created_at LIMIT ?)"
            // Both a populated range and an empty range must avoid walking the retained ledger.
            for (cutoff in listOf("2020-01-01T00:00:00.000Z", "1990-01-01T00:00:00.000Z")) {
                val plan = write(store, cat, "EXPLAIN QUERY PLAN $purge", cutoff, 200).single()
                val detail = plan.rows.joinToString(" ") { it[3].asString() }
                assertThat(detail).contains("SEARCH receipts USING COVERING INDEX receipts_created_at (created_at<?)")
                    .doesNotContain("SCAN receipts", "USE TEMP B-TREE")
            }
        }

    @ParameterizedTest
    @ValueSource(strings = ["removals", "maintenance_runs"])
    fun `ledger retention pages use a covering cutoff range at one hundred thousand rows`(table: String) =
        fixture { store, cat, _ ->
            val (columns, values, purge, index) =
                if (table == "removals") {
                    listOf(
                        "path,file_kind,reason,queued_snapshot,queued_at,drained_at,drained_outcome",
                        "'s3://b/key-'||i,'data','snapshot_expiry',0,'2000-01-01T00:00:00.000Z'," +
                            "CASE WHEN i%100=0 THEN '2000-01-01T00:00:00.000Z' ELSE '2030-01-01T00:00:00.000Z' END," +
                            "'absent'",
                        HogliteCleanup.PURGE_DRAINED_SQL,
                        "removals_drained_at",
                    )
                } else {
                    listOf(
                        "task,run_trigger,finished_at,status,started_at",
                        "'cleanup','manual','2030-01-01T00:00:00.000Z','ok'," +
                            "CASE WHEN i%100=0 THEN '2000-01-01T00:00:00.000Z' ELSE '2030-01-01T00:00:00.000Z' END",
                        HogliteCleanup.PURGE_MAINTENANCE_SQL,
                        "maintenance_runs_started_at",
                    )
                }
            write(
                store,
                cat,
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000) " +
                    "INSERT INTO $table($columns) SELECT $values FROM n",
            )
            assertThat(rows(store, cat, "SELECT COUNT(*) FROM $table").single()[0].asLong()).isEqualTo(100_000)
            // Recently drained / run rows must not be rescanned when no row qualifies.
            for (cutoff in listOf("2020-01-01T00:00:00.000Z", "1990-01-01T00:00:00.000Z")) {
                val plan = write(store, cat, "EXPLAIN QUERY PLAN $purge", cutoff, 1000).single()
                val detail = plan.rows.joinToString(" ") { it[3].asString() }
                assertThat(detail).contains("SEARCH $table USING COVERING INDEX $index")
                    .doesNotContain("SCAN $table", "USE TEMP B-TREE")
            }
        }

    @ParameterizedTest
    @CsvSource("true,false", "true,true", "false,false", "false,true")
    fun `queue arm selection skips one hundred thousand opposite arm rows`(
        staging: Boolean,
        withCandidates: Boolean,
    ) = fixture { store, cat, _ ->
        val oppositeReason = if (staging) "'snapshot_expiry'" else "'compaction_staging'"
        write(
            store,
            cat,
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000) " +
                "INSERT INTO removals(path,file_kind,queued_snapshot,queued_at,scheduled_at,reason) " +
                "SELECT 's3://b/key-'||i,'data',0,'2000-01-01T00:00:00.000Z'," +
                "'2000-01-01T00:00:00.000Z',$oppositeReason FROM n",
        )
        assertThat(rows(store, cat, "SELECT COUNT(*) FROM removals").single()[0].asLong()).isEqualTo(100_000)
        val expected = mutableListOf<Long>()
        if (withCandidates) {
            queue(store, cat, "s3://b/wanted", if (staging) "compaction_staging" else "snapshot_expiry")
            expected += 100_001L
            if (!staging) {
                queue(store, cat, "s3://b/expiry", "snapshot_expiry")
                expected += 100_002L
            }
        }
        val sql = HogliteCleanup.candidateSql(staging)
        val parameters = mutableListOf<Any?>()
        if (staging) parameters += HogliteSchema.now()
        parameters.addAll(listOf(HogliteSchema.now(), 0L, 25))
        val plan = rows(store, cat, "EXPLAIN QUERY PLAN $sql", *parameters.toTypedArray())
        val detail = plan.joinToString(" ") { it[3].asString() }
        val index = if (staging) "removals_staging_queue" else "removals_bulk_queue"
        assertThat(detail).contains("SEARCH removals USING INDEX $index (id>?)")
            .doesNotContain("SCAN removals", "INTEGER PRIMARY KEY", "USE TEMP B-TREE")
        val selected = rows(store, cat, sql, *parameters.toTypedArray()).map { it[0].asLong() }
        assertThat(selected).containsExactlyElementsOf(expected)
    }

    @Test
    fun `hygiene walks multiple bounded pages and counts actual receipt deletions`() =
        fixture { store, cat, _ ->
            val old = "2000-01-01T00:00:00.000Z"
            val numbers = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1001) "
            write(
                store,
                cat,
                numbers +
                    "INSERT INTO maintenance_runs(task,run_trigger,started_at,finished_at,status) " +
                    "SELECT 'cleanup','manual',?,?,'ok' FROM n",
                old,
                old,
            )
            write(store, cat, numbers + "INSERT INTO receipts SELECT 'old-'||i,'fp',0,0,? FROM n", old)
            write(
                store,
                cat,
                numbers +
                    "INSERT INTO removals(path,file_kind,reason,queued_snapshot,queued_at,drained_at," +
                    "drained_outcome) SELECT 'old-'||i,'data','snapshot_expiry',0,?,?,'absent' FROM n",
                old,
                old,
            )
            attempts.clear()
            val result = cleanup(store, cat)
            assertThat(result.receiptsPurged).isEqualTo(1001)
            assertThat(phaseNames().count { it == "cleanup-ledger" }).isEqualTo(2)
            assertThat(phaseNames().count { it == "cleanup-receipts" }).isEqualTo(6)
            assertThat(phaseNames().count { it == "cleanup-drained" }).isEqualTo(2)
            assertThat(rows(store, cat, "SELECT COUNT(*) FROM maintenance_runs").single()[0].asLong()).isEqualTo(1)
            assertThat(rows(store, cat, "SELECT COUNT(*) FROM receipts").single()[0].asLong()).isZero()
            assertThat(rows(store, cat, "SELECT COUNT(*) FROM removals").single()[0].asLong()).isZero()
        }

    @Test
    fun `configured staging grace and claim leases protect ineligible tickets`() =
        fixture { store, cat, _ ->
            queue(store, cat, "s3://hoglake-it/$cat/staging", "compaction_staging")
            queue(store, cat, "s3://hoglake-it/$cat/claimed")
            write(
                store,
                cat,
                "UPDATE removals SET claimed_by = 'other-worker', claimed_at = ? WHERE reason = 'snapshot_expiry'",
                HogliteSchema.now(),
            )
            RemovalStore(engine.config()).use { objects ->
                val cleanup =
                    HogliteCleanup(
                        engine.config().copy(cleanupStagingGraceSeconds = 172800, cleanupClaimLeaseSeconds = 60),
                        store,
                        objects,
                    )
                assertThat(cleanup.runOnce(cat, 10).objectsRemoved).isZero()
                write(
                    store,
                    cat,
                    "UPDATE removals SET claimed_at = '2000-01-01T00:00:00.000Z' WHERE reason = 'snapshot_expiry'",
                )
                val expiredLease = cleanup.runOnce(cat, 10)
                assertThat(expiredLease.removed).isEqualTo(1)
                assertThat(expiredLease.missing).isZero()
                write(store, cat, "UPDATE removals SET scheduled_at = '2000-01-01T00:00:00.000Z'")
                assertThat(cleanup.runOnce(cat, 10).missing).isEqualTo(1)
            }
        }

    @Test
    fun `ordinary maintenance purge failure still attempts receipts and drained ledger then fails original`() =
        fixture { store, cat, _ ->
            seed(store, cat)
            holdLedger(store, cat)
            attempts.clear()
            val failure = catchThrowable { cleanup(store, cat) }
            // The hold is a FOREIGN KEY, which the store reads as a store bug (HogliteIntegrityViolation),
            // so the ledger failure comes back wrapped with the run's partial result.
            assertThat(failure)
                .isInstanceOf(PartialResult::class.java)
                .hasMessageContaining("FOREIGN KEY constraint failed")
                .hasCauseInstanceOf(HogliteIntegrityViolation::class.java)
            assertThat(phaseNames()).containsExactly("cleanup-ledger", "cleanup-receipts", "cleanup-drained")
            assertThat(
                rows(store, cat, "SELECT idempotency_key FROM receipts ORDER BY idempotency_key").flatten(),
            ).containsExactly("keep")
            assertThat(rows(store, cat, "SELECT idempotency_key FROM receipt_ended").flatten()).containsExactly("keep")
            assertThat(rows(store, cat, "SELECT path FROM removals ORDER BY path").flatten()).containsExactly("keep")
            assertThat(
                rows(store, cat, "SELECT status, error FROM maintenance_runs ORDER BY id DESC LIMIT 1").single(),
            ).containsExactly("failed", failure.message)
        }

    @Test
    fun `ordinary receipt refusal counts once while all independent phases retain their contracts`() =
        fixture { store, cat, _ ->
            seed(store, cat)
            write(
                store,
                cat,
                "CREATE TABLE hold_receipt(key TEXT REFERENCES receipts(idempotency_key) ON DELETE RESTRICT)",
            )
            write(store, cat, "INSERT INTO hold_receipt VALUES ('old')")
            attempts.clear()
            val result = cleanup(store, cat)
            assertThat(result.receiptsPurged).isZero()
            assertThat(result.receiptsPurgeFailures).isEqualTo(1)
            assertThat(receiptFailures(cat)).isEqualTo(1.0)
            assertThat(phaseNames()).containsExactly("cleanup-ledger", "cleanup-receipts", "cleanup-drained")
            assertThat(rows(store, cat, "SELECT path FROM removals").flatten()).containsExactly("keep")
            assertThat(
                rows(store, cat, "SELECT status FROM maintenance_runs ORDER BY id DESC LIMIT 1").flatten(),
            ).containsExactly("ok")
        }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `drained ordinary refusal stays best effort alone and secondary to ledger failure`(failLedger: Boolean) =
        fixture { store, cat, _ ->
            seed(store, cat)
            write(
                store,
                cat,
                "CREATE TABLE hold_drained(removal_id INTEGER REFERENCES removals(id) ON DELETE RESTRICT)",
            )
            write(store, cat, "INSERT INTO hold_drained SELECT id FROM removals WHERE path = 'old'")
            if (failLedger) {
                holdLedger(store, cat)
            }
            attempts.clear()
            val failure =
                catchThrowable {
                    val result = cleanup(store, cat)
                    assertThat(result.receiptsPurged).isEqualTo(1)
                    assertThat(result.receiptsPurgeFailures).isZero()
                }
            if (failLedger) {
                assertThat(failure)
                    .hasMessageContaining("FOREIGN KEY constraint failed")
                    .hasCauseInstanceOf(HogliteIntegrityViolation::class.java)
                // The drained failure rides the ledger failure (the wrapper's cause), not the wrapper.
                val ledgerFailure = failure.cause!!
                assertThat(ledgerFailure.suppressed).hasSize(1)
                assertThat(
                    ledgerFailure.suppressed.single(),
                ).isNotSameAs(ledgerFailure).isInstanceOf(HogliteIntegrityViolation::class.java)
            } else {
                assertThat(failure).isNull()
            }
            assertThat(phaseNames()).containsExactly("cleanup-ledger", "cleanup-receipts", "cleanup-drained")
            assertThat(rows(store, cat, "SELECT idempotency_key FROM receipts").flatten()).containsExactly("keep")
            assertThat(
                rows(store, cat, "SELECT path FROM removals ORDER BY path").flatten(),
            ).containsExactly("keep", "old")
        }

    /**
     * An unlabelled 422 is the page's own unknown outcome (HogliteClient's
     * `tx`), on a request whose earlier txs applied, but no 401 ended it.
     */
    @ParameterizedTest
    @ValueSource(strings = ["cleanup-receipts", "cleanup-drained"])
    fun `a purge page's own unknown outcome stays a best-effort miss`(phase: String) =
        fixture(
            rule = { txid -> if (txid.startsWith("$phase:")) 422 to "{\"error\":\"lost applied response\"}" else null },
            requestBound = true,
        ) { store, cat, _ ->
            seed(store, cat)
            attempts.clear()
            val result = cleanup(store, cat)
            // Not a token that lapsed mid-request (#680): PostgreSQL counts it too.
            assertThat(result.receiptsPurgeFailures).isEqualTo(if (phase == "cleanup-receipts") 1 else 0)
            assertThat(receiptFailures(cat)).isEqualTo(if (phase == "cleanup-receipts") 1.0 else 0.0)
            assertThat(phaseNames()).containsExactly("cleanup-ledger", "cleanup-receipts", "cleanup-drained")
            assertThat(
                rows(store, cat, "SELECT status FROM maintenance_runs ORDER BY id DESC LIMIT 1").flatten(),
            ).containsExactly("ok")
        }

    /**
     * A token that lapses at hoglite after the receipt purge applied fails
     * the drained-ledger purge with 401: the run partly applied, so it fails
     * with that unknown outcome, never a best-effort miss, and ahead of an
     * ordinary ledger failure (#680).
     */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `a token that lapses before the drained-ledger purge fails the run with the applied receipt purge`(
        failLedger: Boolean,
    ) {
        val lapsed = AtomicBoolean(false)
        fixture(
            rule = { if (lapsed.get()) 401 to "{\"code\":\"refused\",\"error\":\"request not authorized\"}" else null },
            afterApply = { if (it.startsWith("cleanup-receipts:")) lapsed.set(true) },
            requestBound = true,
        ) { store, cat, _ ->
            seed(store, cat)
            if (failLedger) {
                holdLedger(store, cat)
            }
            attempts.clear()
            val failure = catchThrowable { cleanup(store, cat) }
            assertThat(lapsed.get()).isTrue()
            lapsed.set(false)
            val receipts = attempts.single { it.txid.startsWith("cleanup-receipts:") }
            assertThat(failure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            failure as HoglakeException.CommitOutcomeUnknown
            assertThat(failure.txid).isEqualTo(receipts.txid)
            assertThat(failure.applied).isTrue()
            assertThat(failure.tokenLapsed).isTrue()
            if (failLedger) {
                assertThat(failure.suppressed).hasSize(1)
                assertThat(failure.suppressed.single()).isInstanceOf(HogliteIntegrityViolation::class.java)
            } else {
                assertThat(failure.suppressed).isEmpty()
            }
            assertThat(phaseNames()).containsExactly("cleanup-ledger", "cleanup-receipts", "cleanup-drained")
            assertThat(receiptFailures(cat)).isZero()
            assertThat(rows(store, cat, "SELECT idempotency_key FROM receipts").flatten()).containsExactly("keep")
            assertThat(
                rows(store, cat, "SELECT path FROM removals ORDER BY path").flatten(),
            ).containsExactly("keep", "old")
        }
    }

    /**
     * The last drained-ledger page answers 504 and its retry 401: the page's
     * own outcome is unknown, but the token lapsed after the receipt purge
     * applied, so the run fails rather than answer 200 with a failure count,
     * naming the receipt purge that certainly applied (#680).
     */
    @Test
    fun `a token that lapses on an ambiguous drained-ledger page fails the run`() {
        val lapsed = AtomicBoolean(false)
        fixture(
            rule = { txid ->
                when {
                    lapsed.get() -> 401 to "{\"code\":\"refused\",\"error\":\"request not authorized\"}"
                    txid.startsWith("cleanup-drained:") -> {
                        lapsed.set(true)
                        504 to "{\"error\":\"gateway timeout\"}"
                    }
                    else -> null
                }
            },
            requestBound = true,
        ) { store, cat, _ ->
            seed(store, cat)
            attempts.clear()
            val failure = catchThrowable { cleanup(store, cat) }
            assertThat(lapsed.get()).isTrue()
            lapsed.set(false)
            val receipts = attempts.single { it.txid.startsWith("cleanup-receipts:") }
            val drained = attempts.filter { it.txid.startsWith("cleanup-drained:") }.map { it.txid }.distinct()
            assertThat(failure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            failure as HoglakeException.CommitOutcomeUnknown
            assertThat(failure.txid).isEqualTo(receipts.txid)
            assertThat(failure.applied).isTrue()
            assertThat(failure.tokenLapsed).isTrue()
            assertThat(failure.message).contains("'${drained.single()}'")
            assertThat(receiptFailures(cat)).isZero()
            assertThat(rows(store, cat, "SELECT idempotency_key FROM receipts").flatten()).containsExactly("keep")
            // The 504 was answered before forwarding: the drained rows are still there.
            assertThat(
                rows(store, cat, "SELECT path FROM removals ORDER BY path").flatten(),
            ).containsExactly("keep", "old")
        }
    }

    /**
     * A token that lapses at hoglite after the maintenance-ledger purge
     * applied fails the receipt page with 401, or its retry after a 504:
     * the run fails with the ledger purge's outcome, never a receipt-purge
     * failure, and the drained-ledger purge does not run (#680).
     */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `a token that lapses on a receipt purge page fails the run with the applied ledger purge`(ambiguous: Boolean) {
        val lapsed = AtomicBoolean(false)
        val refused = 401 to "{\"code\":\"refused\",\"error\":\"request not authorized\"}"
        fixture(
            rule = { txid ->
                when {
                    lapsed.get() -> refused
                    ambiguous && txid.startsWith("cleanup-receipts:") -> {
                        lapsed.set(true)
                        504 to "{\"error\":\"gateway timeout\"}"
                    }
                    else -> null
                }
            },
            afterApply = { if (!ambiguous && it.startsWith("cleanup-ledger:")) lapsed.set(true) },
            requestBound = true,
        ) { store, cat, _ ->
            seed(store, cat)
            attempts.clear()
            val failure = catchThrowable { cleanup(store, cat) }
            assertThat(lapsed.get()).isTrue()
            lapsed.set(false)
            assertThat(failure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            failure as HoglakeException.CommitOutcomeUnknown
            assertThat(failure.txid).startsWith("cleanup-ledger:")
            assertThat(failure.applied).isTrue()
            assertThat(failure.tokenLapsed).isTrue()
            if (ambiguous) {
                val receipts = attempts.first { it.txid.startsWith("cleanup-receipts:") }
                assertThat(failure.message).contains("'${receipts.txid}'")
            }
            assertThat(phaseNames().distinct()).containsExactly("cleanup-ledger", "cleanup-receipts")
            assertThat(receiptFailures(cat)).isZero()
            assertThat(
                rows(store, cat, "SELECT idempotency_key FROM receipts ORDER BY idempotency_key").flatten(),
            ).containsExactly("keep", "old")
            assertThat(
                rows(store, cat, "SELECT path FROM removals ORDER BY path").flatten(),
            ).containsExactly("keep", "old")
        }
    }

    /**
     * The purges applied, then the token lapses at the run's own ledger row:
     * the request partly ran, so the run answers 503 `commit_outcome_unknown`
     * (#680), whether it succeeded or failed in hygiene (the ledger purge's
     * foreign-key refusal), whose failure the lapse carries.
     */
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `a token that lapses at the run's ledger row answers commit_outcome_unknown`(failLedger: Boolean) =
        fixture(
            rule = { txid ->
                val refused = "{\"code\":\"refused\",\"error\":\"request not authorized\"}"
                if (txid.startsWith("ledger:")) 401 to refused else null
            },
            requestBound = true,
        ) { store, cat, _ ->
            seed(store, cat)
            if (failLedger) {
                holdLedger(store, cat)
            }
            attempts.clear()
            val failure = catchThrowable { cleanup(store, cat) }
            assertThat(attempts.map { it.txid.substringBefore(':') }).contains("ledger")
            // MUTATION: rethrow the hygiene failure with the lapse suppressed, as before, and the route
            // answers that failure's 500.
            assertThat(failure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            failure as HoglakeException.CommitOutcomeUnknown
            assertThat(failure.tokenLapsed).isTrue()
            assertThat(failure.applied).isTrue()
            assertThat(failure.txid).startsWith("cleanup-")
            assertThat(com.posthog.hoglake.api.errorBody(failure).let { (status, body) -> status to body.error })
                .isEqualTo(HttpStatusCode.ServiceUnavailable to "commit_outcome_unknown")
            if (failLedger) {
                assertThat(failure.suppressed).singleElement().satisfies({
                    assertThat(it).hasMessageContaining("FOREIGN KEY constraint failed")
                })
            } else {
                assertThat(failure.suppressed).isEmpty()
            }
            assertThat(rows(store, cat, "SELECT idempotency_key FROM receipts").flatten()).containsExactly("keep")
        }

    @Test
    fun `independent receipt purge retains snapshot retention floor and reports actual count`() =
        fixture { store, cat, _ ->
            seed(store, cat)
            HogliteOptions(store).patch(cat, PatchField.Set(7200L), null, "test", "receipt floor")
            write(
                store,
                cat,
                "INSERT INTO receipts VALUES ('floor-held','fp',0,0,?)",
                HogliteSchema.fmt(Instant.now().minusSeconds(7200)),
            )
            val result = cleanup(store, cat)
            assertThat(result.receiptsPurged).isEqualTo(1)
            assertThat(result.receiptsPurgeFailures).isZero()
            assertThat(
                rows(store, cat, "SELECT idempotency_key FROM receipts ORDER BY idempotency_key").flatten(),
            ).containsExactly("floor-held", "keep")
        }

    @Test
    fun `unknown ledger outcome keeps original txid plus finalizer poison and never reaches next incarnation`() {
        var replace: () -> Unit = {}
        var replacementTenant = ""
        fixture(rule = { txid ->
            when {
                txid.startsWith("cleanup-ledger:") -> 422 to "{\"error\":\"lost applied response\"}"
                else -> null
            }
        }, afterApply = { if (it.startsWith("cleanup-ledger:")) replace() }) { store, cat, tenant ->
            seed(store, cat)
            replace = {
                engine.store.dropCatalog(cat, "test", "replace during hygiene")
                replacementTenant = "replacement-$cat"
                val replacement =
                    HogliteCatalogStore(
                        engine.client,
                        HogliteTenantResolver { replacementTenant },
                        dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                    )
                replacement.createCatalog(cat, "s3://hoglake-it/$cat")
                write(
                    replacement, cat,
                    "INSERT INTO receipts VALUES ('replacement-keep','fp',0,0,'2000-01-01T00:00:00.000Z')",
                )
            }
            attempts.clear()
            val failure = catchThrowable { cleanup(store, cat) }
            val ledger = attempts.single { it.txid.startsWith("cleanup-ledger:") }
            assertThat(failure).isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            assertThat((failure as HoglakeException.CommitOutcomeUnknown).txid).isEqualTo(ledger.txid)
            assertThat(failure.suppressed).hasSize(1)
            assertThat(failure.suppressed.single()).isInstanceOf(HoglakeException.NotFound::class.java)
            assertThat(phaseNames()).containsExactly("cleanup-ledger", "cleanup-receipts")
            assertThat(receiptFailures(cat)).isZero()
            assertThat(attempts.map { it.tenant }.distinct()).containsExactly(tenant)
            assertThat(replacementTenant).isNotEqualTo(tenant)
            // Explicit captured-tenant diagnostic: never bind old work to the replacement.
            assertThat(
                engine.client.query(replacementTenant, "SELECT idempotency_key FROM receipts").rows.flatten(),
            ).containsExactly("replacement-keep")
            assertThat(catchThrowable { store.boundTenant(cat) }).isInstanceOf(IllegalStateException::class.java)
            assertThat(catchThrowable { store.getCatalog(cat) }).isInstanceOf(HoglakeException.NotFound::class.java)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["cancel", "raw-interrupt", "restored-interrupt", "fatal", "ordinary", "poison"])
    fun `manual drain failures preserve terminal signals and stop hygiene`(kind: String) =
        fixture { store, cat, tenant ->
            val path = "s3://hoglake-it/$cat/drain-ticket"
            write(
                store,
                cat,
                "INSERT INTO removals(path,file_kind,reason,queued_snapshot,queued_at) " +
                    "VALUES (?, 'data','snapshot_expiry',0,?)",
                path,
                HogliteSchema.now(),
            )
            val original: Throwable =
                when (kind) {
                    "cancel" -> CancellationException("drain cancelled")
                    "raw-interrupt" -> InterruptedException("raw drain interruption")
                    "restored-interrupt" -> HoglakeException.BackendUnavailable("interrupted work")
                    "fatal" -> AssertionError("fatal drain")
                    else -> IllegalStateException("ordinary drain failure")
                }
            val removals =
                object : RemovalStore(engine.config()) {
                    override fun deleteBatch(paths: Collection<String>): Map<String, String> {
                        if (kind == "poison") {
                            engine.client.release(tenant)
                            engine.client.deleteTenant(tenant)
                            store.queryCatalog(cat, "SELECT 1")
                            error("missing tenant answered successfully")
                        }
                        if (kind == "restored-interrupt") Thread.currentThread().interrupt()
                        throw original
                    }
                }
            try {
                attempts.clear()
                val failure = catchThrowable { HogliteCleanup(engine.config(), store, removals).runOnce(cat, 10) }
                if (kind == "poison") {
                    assertThat(failure).isInstanceOf(HoglakeException.NotFound::class.java)
                } else {
                    assertThat(failure).isSameAs(original)
                }
                assertThat(phaseNames()).containsExactly("cleanup-claim")
                assertThat(Thread.currentThread().isInterrupted).isEqualTo(kind == "restored-interrupt")
                assertThat(catchThrowable { store.boundTenant(cat) }).isInstanceOf(IllegalStateException::class.java)
            } finally {
                Thread.interrupted()
                removals.close()
            }
        }

    @ParameterizedTest
    @CsvSource(
        "cleanup-ledger,cancel",
        "cleanup-ledger,fatal",
        "cleanup-receipts,cancel",
        "cleanup-receipts,fatal",
        "cleanup-drained,cancel",
        "cleanup-drained,fatal",
    )
    fun `terminal cancellation and Error in each purge stop siblings without swallowing`(
        phase: String,
        kind: String,
    ) {
        val original = if (kind == "cancel") CancellationException("cancel $phase") else AssertionError("fatal $phase")
        run {
            run {
                fixture(rule = {
                    if (it.startsWith("$phase:")) 503 to "{\"code\":\"not_applied\",\"error\":\"injected\"}" else null
                }, sleeper = { throw original }) { store, cat, _ ->
                    attempts.clear()
                    assertThat(catchThrowable { cleanup(store, cat) }).isSameAs(original)
                    assertThat(receiptFailures(cat)).isZero()
                    assertThat(
                        phaseNames(),
                    ).isEqualTo(
                        listOf("cleanup-ledger", "cleanup-receipts", "cleanup-drained").takeWhile {
                            it != phase
                        } + phase,
                    )
                    assertThat(
                        catchThrowable { store.boundTenant(cat) },
                    ).isInstanceOf(IllegalStateException::class.java)
                    assertThat(store.getCatalog(cat).name).isEqualTo(cat)
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["cleanup-ledger", "cleanup-receipts", "cleanup-drained"])
    fun `interrupt during each purge preserves interrupt and stops siblings`(phase: String) {
        run {
            fixture(rule = {
                if (it.startsWith("$phase:")) 503 to "{\"code\":\"not_applied\",\"error\":\"injected\"}" else null
            }, sleeper = { throw InterruptedException("shutdown") }) { store, cat, _ ->
                try {
                    attempts.clear()
                    assertThat(
                        catchThrowable { cleanup(store, cat) },
                    ).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                    assertThat(Thread.currentThread().isInterrupted).isTrue()
                    assertThat(receiptFailures(cat)).isZero()
                    assertThat(
                        phaseNames(),
                    ).isEqualTo(
                        listOf("cleanup-ledger", "cleanup-receipts", "cleanup-drained").takeWhile {
                            it != phase
                        } + phase,
                    )
                    assertThat(
                        catchThrowable { store.boundTenant(cat) },
                    ).isInstanceOf(IllegalStateException::class.java)
                } finally {
                    Thread.interrupted()
                }
                assertThat(store.getCatalog(cat).name).isEqualTo(cat)
            }
        }
    }

    /** Holds every ledger row with a RESTRICT edge, so the ledger purge's DELETE is refused. */
    private fun holdLedger(
        store: HogliteCatalogStore,
        cat: String,
    ) {
        write(
            store,
            cat,
            "CREATE TABLE hold_ledger(run_id INTEGER REFERENCES maintenance_runs(id) ON DELETE RESTRICT)",
        )
        write(store, cat, "INSERT INTO hold_ledger SELECT id FROM maintenance_runs")
    }
}
