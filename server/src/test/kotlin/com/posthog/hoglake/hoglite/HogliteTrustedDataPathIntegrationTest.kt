package com.posthog.hoglake.hoglite

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.RemovalStore
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import net.logstash.logback.encoder.LogstashEncoder
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.slf4j.LoggerFactory
import software.amazon.awssdk.core.sync.RequestBody
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

/**
 * The trusted data_path on the live engine (#668): the tenant create
 * carries it, every tenant answer repeats it, and hoglake acts on THAT
 * copy — a `meta.data_path` row rewritten with raw SQL steers nothing,
 * a removal row naming another prefix deletes nothing, and a tenant
 * created without one (a legacy tenant) is readable but refuses every
 * storage-acting path.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteTrustedDataPathIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine
    private val json = jacksonObjectMapper()
    private val http = HttpClient.newHttpClient()
    private val meters = SimpleMeterRegistry()

    private val store get() = engine.store
    private val client get() = engine.client

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    @BeforeEach
    fun bind() = Metrics.bind(meters)

    @AfterEach
    fun unbind() = Metrics.clear()

    private fun tenantOf(cat: String) = HogliteConformanceEngine.TENANTS.tenantFor(cat)

    private fun dataPathOf(cat: String) = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$cat"

    /** A raw tenant write, as a tenant writer with raw SQL would make it. */
    private fun rawWrite(
        cat: String,
        sql: String,
        vararg args: Any?,
    ) = client.tx(tenantOf(cat), "raw:${UUID.randomUUID()}", null, listOf(HogliteStatement(sql, args.toList())))

    private fun rawRead(
        cat: String,
        sql: String,
    ) = client.query(tenantOf(cat), sql)

    private fun status(cat: String): HttpResponse<String> =
        http.send(
            HttpRequest.newBuilder(URI.create("${engine.url()}/v1/t/${tenantOf(cat)}/status")).GET().build(),
            HttpResponse.BodyHandlers.ofString(),
        )

    private fun counter(
        name: String,
        vararg tags: String,
    ): Double = meters.find(name).tags(*tags).counter()?.count() ?: 0.0

    private class Capture(private val encoder: LogstashEncoder) : AppenderBase<ILoggingEvent>() {
        val lines = CopyOnWriteArrayList<String>()

        override fun append(event: ILoggingEvent) {
            lines += String(encoder.encode(event))
        }
    }

    /** Run [body] with the audit stream captured; returns the events it emitted. */
    private fun audited(body: () -> Unit): List<JsonNode> {
        val context = LoggerFactory.getILoggerFactory() as LoggerContext
        val encoder =
            LogstashEncoder().apply {
                this.context = context
                start()
            }
        val capture =
            Capture(encoder).apply {
                this.context = context
                start()
            }
        val logger = LoggerFactory.getLogger(Audit.LOGGER_NAME) as Logger
        logger.addAppender(capture)
        try {
            body()
        } finally {
            logger.detachAppender(capture)
            capture.stop()
            encoder.stop()
        }
        return capture.lines.map { json.readTree(it) }
    }

    @Test
    fun `a create naming another data_path for an existing tenant is AlreadyExists and changes nothing`() {
        val untemplated = HogliteCatalogStore(client, HogliteConformanceEngine.TENANTS)
        val cat = HogliteConformanceEngine.uniqueName("immutable")
        store.createCatalog(cat, dataPathOf(cat), null, null)

        store.createNamespace(cat, "kept", null, null)

        assertThatThrownBy { untemplated.createCatalog(cat, "${dataPathOf(cat)}-moved", null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessageContaining("set at create")
        assertThatThrownBy { untemplated.createCatalog(cat, dataPathOf(cat), null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("catalog '$cat' already exists")
        assertThat(store.getCatalog(cat).dataPath).isEqualTo(dataPathOf(cat))
        assertThat(store.listNamespaces(cat, null, null).map { it.name }).containsExactly("kept")
        store.dropNamespace(cat, "kept", author = "test", message = "drop")

        // Dropped, the name and its prefix are free again, with a new path under a moved template.
        store.dropCatalog(cat, null, null)
        val movedTemplate =
            HogliteCatalogStore(
                client,
                HogliteConformanceEngine.TENANTS,
                dataPathTemplate = "s3://${HogliteConformanceEngine.DATA_BUCKET}/{catalog}-moved",
            )
        assertThat(movedTemplate.createCatalog(cat, "${dataPathOf(cat)}-moved", null, null).dataPath)
            .isEqualTo("${dataPathOf(cat)}-moved")
    }

    @Test
    fun `same-backend catalog creates refuse overlapping prefixes across templates`() {
        val first = HogliteConformanceEngine.uniqueName("overlap-a")
        val second = HogliteConformanceEngine.uniqueName("overlap-b")
        val base = dataPathOf(first)
        store.createCatalog(first, base, null, null)

        val nestedStore =
            HogliteCatalogStore(
                client,
                HogliteConformanceEngine.TENANTS,
                dataPathTemplate = "$base/{catalog}",
            )
        assertThatThrownBy { nestedStore.createCatalog(second, "$base/$second", null, null) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("overlaps")

        // After dropping first, the prefix is free again.
        store.dropCatalog(first, null, null)
        assertThat(nestedStore.createCatalog(second, "$base/$second", null, null).dataPath)
            .isEqualTo("$base/$second")
    }

    @Test
    fun `unverified tenant without placement template fails closed on create, uploads, and cleanup`() {
        val untemplated = HogliteCatalogStore(client, HogliteConformanceEngine.TENANTS)
        val fresh = HogliteConformanceEngine.uniqueName("no-template")
        // Pre-create an empty tenant with no manifest data_path so both legacy and dumb-DB engines return no
        // X-Hoglite-Data-Path header.
        val freshPut =
            http.send(
                HttpRequest.newBuilder(URI.create("${engine.url()}/v1/tenants/${tenantOf(fresh)}"))
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString("{}")).build(),
                HttpResponse.BodyHandlers.ofString(),
            )
        assertThat(freshPut.statusCode()).isEqualTo(200)
        assertThatThrownBy {
            untemplated.createCatalog(fresh, dataPathOf(fresh), null, null)
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")

        val cat = HogliteConformanceEngine.uniqueName("unverified")
        val catPut =
            http.send(
                HttpRequest.newBuilder(URI.create("${engine.url()}/v1/tenants/${tenantOf(cat)}"))
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString("{}")).build(),
                HttpResponse.BodyHandlers.ofString(),
            )
        assertThat(catPut.statusCode()).isEqualTo(200)
        store.createCatalog(cat, dataPathOf(cat), null, null)

        assertThatThrownBy {
            untemplated.uploads.claim(cat, UUID.randomUUID(), UUID.randomUUID(), "${dataPathOf(cat)}/up", "data")
        }.isInstanceOf(HoglakeException.DataPathUnverified::class.java)
        assertThatThrownBy {
            RemovalStore(engine.config()).use { objects ->
                HogliteCleanup(engine.config(), untemplated, objects).runOnce(cat, 10, MaintenanceTrigger.MANUAL)
            }
        }.isInstanceOf(HoglakeException.DataPathUnverified::class.java)
    }

    @Test
    fun `cleanup deletes only objects under the catalog prefix and leaves foreign removals queued`() {
        val cat = HogliteConformanceEngine.uniqueName("cleanup-prefix")
        val victim = HogliteConformanceEngine.uniqueName("victim")
        store.createCatalog(cat, dataPathOf(cat), null, null)
        val victimObject = "${dataPathOf(victim)}/data/keep.parquet"
        val ownObject = "${dataPathOf(cat)}/data/gone.parquet"
        engine.s3Client().use { s3 ->
            for (path in listOf(victimObject, ownObject)) {
                val loc = ObjectStore.parse(path)
                s3.putObject({ it.bucket(loc.bucket).key(loc.key) }, RequestBody.fromString("x"))
            }
        }
        for (path in listOf(victimObject, ownObject)) {
            rawWrite(
                cat,
                "INSERT INTO removals(path, file_kind, reason, queued_snapshot, queued_at, scheduled_at) " +
                    "VALUES (?, 'data', 'snapshot_expiry', 0, ?, ?)",
                path,
                HogliteSchema.now(),
                HogliteSchema.fmt(Instant.now().minusSeconds(86400)),
            )
        }

        lateinit var result: com.posthog.hoglake.model.CleanupResult
        val cleanupEvents =
            audited {
                result =
                    RemovalStore(engine.config()).use { objects ->
                        HogliteCleanup(engine.config(), store, objects).runOnce(cat, 10, MaintenanceTrigger.MANUAL)
                    }
            }
        assertThat(result.removed).isEqualTo(1)
        assertThat(result.objectsRemoved).isEqualTo(1)
        engine.s3Client().use { s3 ->
            assertThat(
                s3.listObjectsV2 { it.bucket(HogliteConformanceEngine.DATA_BUCKET).prefix("$victim/") }.contents(),
            ).hasSize(1)
            assertThat(s3.listObjectsV2 { it.bucket(HogliteConformanceEngine.DATA_BUCKET).prefix("$cat/") }.contents())
                .isEmpty()
        }
        assertThat(rawRead(cat, "SELECT path, attempts FROM removals WHERE drained_at IS NULL").rows)
            .containsExactly(listOf(victimObject, 1))
        assertThat(
            cleanupEvents.filter { it["action"].asText() == "cleanup_violation" }.map { it["object"].asText() },
        ).containsExactly(victimObject)

        rawWrite(cat, "DELETE FROM removals")
        assertThat(store.dropCatalog(cat, null, null).dataPath).isEqualTo(dataPathOf(cat))
    }

    /** A catalog with table ns.t and raw file rows at [paths] (row_id_start = index), all begun at snapshot 1. */
    private fun catalogWithFiles(
        prefix: String,
        paths: (cat: String) -> List<String>,
    ): Pair<String, List<String>> {
        val cat = HogliteConformanceEngine.uniqueName(prefix)
        store.createCatalog(cat, dataPathOf(cat), null, null)
        store.createNamespace(cat, "ns", null, null)
        store.createTable(
            cat,
            "ns",
            "t",
            listOf(com.posthog.hoglake.model.ColumnDef("id", com.posthog.hoglake.model.ColType.LONG)),
        )
        // The table landed at snapshot 1, the head; rows begun there are visible.
        val tableId = rawRead(cat, "SELECT id FROM tables").firstRow()!![0].asLong()
        val rows = paths(cat)
        for ((i, path) in rows.withIndex()) {
            rawWrite(
                cat,
                "INSERT INTO files(table_id, path, file_format, record_count, file_size_bytes, row_id_start, " +
                    "explicit_row_ids, stats_state, begin_snapshot) " +
                    "VALUES (?, ?, 'parquet', 1, 1, ?, 0, 'provided', 1)",
                tableId,
                path,
                i.toLong(),
            )
        }
        return cat to rows
    }

    private val outsidePath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/elsewhere/out.parquet"

    @Test
    fun `a file row outside the prefix is dropped from scan and listing answers and refuses the changefeed`() {
        val (cat, rows) =
            catalogWithFiles("scanfilter") { cat -> listOf("${dataPathOf(cat)}/data/ns/t/in.parquet", outsidePath) }
        val inside = rows[0]

        val plan = store.planScan(cat, "ns", "t", null, null, null, false)
        assertThat(plan.map { it.dataFile.path }).containsExactly(inside)
        assertThat(store.listFiles(cat, "ns", "t", null, null, null, false, null, 0, emptyMap()).map { it.path })
            .containsExactly(inside)
        // A window that withholds a row is refused, never served as complete:
        // a consumer would checkpoint past the row (an append, or a deletion
        // vector) it never saw. The refusal names no path.
        assertThatThrownBy { store.changes(cat, "ns", "t", 0, null) }
            .isInstanceOf(HoglakeException.ReconciliationRequired::class.java)
            .hasMessageContaining("outside the catalog's data_path")
            .hasMessageNotContaining(outsidePath)
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "scan")).isEqualTo(1.0)
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "files")).isEqualTo(1.0)
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "changes")).isEqualTo(1.0)
    }

    @Test
    fun `file listing pages count served files, so a withheld row never ends the paging early`() {
        val (cat, rows) =
            catalogWithFiles("filepages") { cat ->
                listOf(
                    "${dataPathOf(cat)}/data/ns/t/a.parquet",
                    outsidePath,
                    "${dataPathOf(cat)}/data/ns/t/b.parquet",
                    "${dataPathOf(cat)}/data/ns/t/c.parquet",
                )
            }

        fun page(offset: Int) =
            store.listFiles(cat, "ns", "t", null, null, null, false, 2, offset, emptyMap()).map { it.path }
        // Cut from the raw rows, the first page would be [a] alone: short, so
        // a client following the contract would stop there and never see c.
        assertThat(page(0)).containsExactly(rows[0], rows[2])
        assertThat(page(2)).containsExactly(rows[3])
        assertThat(page(1)).containsExactly(rows[2], rows[3])
        assertThat(page(3)).isEmpty()
    }

    @Test
    fun `a run of withheld rows widens the listing's fetches instead of one statement per row`() {
        val run = 600
        val (cat, rows) =
            catalogWithFiles("filerun") { cat ->
                listOf("${dataPathOf(cat)}/data/ns/t/a.parquet") +
                    (0 until run).map { "s3://${HogliteConformanceEngine.DATA_BUCKET}/elsewhere/out-$it.parquet" } +
                    listOf("${dataPathOf(cat)}/data/ns/t/b.parquet")
            }

        fun page(offset: Int) =
            store.listFiles(cat, "ns", "t", null, null, null, false, 1, offset, emptyMap()).map { it.path }
        assertThat(page(0)).containsExactly(rows.first())
        // Sized to what is still wanted, each fetch would take one row: a
        // statement per withheld row. Doubling after every withholding fetch
        // crosses the run in about log2(page) + run / page statements.
        val before = queryCount()
        assertThat(page(1)).containsExactly(rows.last())
        assertThat(queryCount() - before).isLessThan(30)
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "files"))
            .isEqualTo(run.toDouble())
    }

    private fun queryCount(): Long =
        HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(URI.create("${engine.url()}/metrics")).build(),
            HttpResponse.BodyHandlers.ofString(),
        ).body().lineSequence().first { it.startsWith("hoglite_queries_total ") }.substringAfter(' ').toLong()

    @Test
    fun `withheld scan rows are charged to a page's skip allowance and end it with a token`() {
        val (cat, rows) =
            catalogWithFiles("scanskip") { cat ->
                listOf(
                    "${dataPathOf(cat)}/data/ns/t/a.parquet",
                    outsidePath,
                    "s3://${HogliteConformanceEngine.DATA_BUCKET}/elsewhere/out2.parquet",
                    "${dataPathOf(cat)}/data/ns/t/d.parquet",
                )
            }
        val tight =
            HogliteCatalogStore(
                client,
                HogliteConformanceEngine.TENANTS,
                scanPageLimits = com.posthog.hoglake.service.ScanPageLimits(skipAllowance = 1),
                dataPathTemplate = template,
            )

        fun page(token: com.posthog.hoglake.service.ScanPageToken?) =
            tight.planScanPage(
                cat,
                "ns",
                "t",
                null,
                null,
                null,
                false,
                com.posthog.hoglake.service.ScanPaging(10, token),
            )
        // One withheld row fits the allowance of one; the second ends the page
        // short, its token after that row, rather than walking on.
        val first = page(null)
        assertThat(first.files.map { it.dataFile.path }).containsExactly(rows[0])
        assertThat(first.nextPageToken).isNotNull()
        val second = page(com.posthog.hoglake.service.ScanPageToken.parse(first.nextPageToken!!))
        assertThat(second.files.map { it.dataFile.path }).containsExactly(rows[3])
        assertThat(second.nextPageToken).isNull()
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "scan")).isEqualTo(2.0)
    }

    @Test
    fun `a retried upload claim never hands out a stored path rewritten outside its prefix`() {
        val cat = HogliteConformanceEngine.uniqueName("uploadpath")
        store.createCatalog(cat, dataPathOf(cat), null, null)
        val id = UUID.randomUUID()
        val owner = UUID.randomUUID()
        val prefix = "${dataPathOf(cat)}/data/ns/t"
        val first = store.uploads.claim(cat, id, owner, prefix, "data")
        assertThat(store.uploads.claim(cat, id, owner, prefix, "data").path).isEqualTo(first.path)

        // A tenant writer rewrites the stored row, keeping owner, prefix and
        // kind: outside the catalog's data_path, then inside it but outside
        // the claim's prefix. A retry must hand out neither.
        val rewrites =
            listOf(
                "s3://${HogliteConformanceEngine.DATA_BUCKET}/victim-$cat/x.parquet",
                "${dataPathOf(cat)}/data/other/x.parquet",
            )
        for (rewritten in rewrites) {
            rawWrite(cat, "UPDATE uploads SET path = ? WHERE upload_id = ?", rewritten, id.toString())
            assertThatThrownBy { store.uploads.claim(cat, id, owner, prefix, "data") }
                .describedAs(rewritten)
                .isInstanceOf(HoglakeException.CommitConflict::class.java)
                .hasMessageContaining("stored path outside")
                .hasMessageNotContaining(rewritten)
        }
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "upload"))
            .isEqualTo(1.0)
    }

    @Test
    fun `compaction planning skips a file outside the prefix instead of failing its group every run`() {
        val cat = HogliteConformanceEngine.uniqueName("compactfilter")
        store.createCatalog(cat, dataPathOf(cat), null, null)
        store.createNamespace(cat, "ns", null, null)
        store.createTable(
            cat,
            "ns",
            "t",
            listOf(com.posthog.hoglake.model.ColumnDef("id", com.posthog.hoglake.model.ColType.LONG)),
        )
        val tableId = rawRead(cat, "SELECT id FROM tables").firstRow()!![0].asLong()
        // One small file inside the prefix and one outside: with the outside
        // one skipped no group reaches the minimum of two, so the sweep
        // plans nothing and opens nothing. Without the skip the pair would
        // be a group whose open the bounded store refuses, a failed group
        // on every run. Neither object exists; nothing here reads one.
        val inside = "${dataPathOf(cat)}/data/ns/t/in.parquet"
        val outside = "s3://${HogliteConformanceEngine.DATA_BUCKET}/elsewhere/out.parquet"
        for ((i, path) in listOf(inside, outside).withIndex()) {
            rawWrite(
                cat,
                "INSERT INTO files(table_id, path, file_format, record_count, file_size_bytes, row_id_start, " +
                    "explicit_row_ids, stats_state, begin_snapshot) " +
                    "VALUES (?, ?, 'parquet', 1, 1, ?, 0, 'provided', 1)",
                tableId,
                path,
                i.toLong(),
            )
        }

        val result =
            ObjectStore(engine.config()).use { objects ->
                HogliteCompaction(
                    store,
                    objects,
                    com.posthog.hoglake.compaction.CompactionConfig(
                        targetBytes = 1L shl 30,
                        minInputFiles = 2,
                        maxInputFiles = 2,
                        maxFanIn = 2,
                        maxGroupsPerRun = 10,
                    ),
                ).runOnce(cat, null, MaintenanceTrigger.MANUAL)
            }
        assertThat(result.groupsCompacted).isZero()
        assertThat(result.failedGroups).describedAs("the outside file never formed a group").isZero()
        assertThat(counter("hoglake_path_outside_data_path_total", "catalog", cat, "surface", "compaction"))
            .isEqualTo(1.0)
    }

    @Test
    fun `a half-created tenant is not dropped until bootstrapped or repaired`() {
        val half = HogliteConformanceEngine.uniqueName("half")
        val put =
            http.send(
                HttpRequest.newBuilder(URI.create("${engine.url()}/v1/tenants/${tenantOf(half)}"))
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString("{}")).build(),
                HttpResponse.BodyHandlers.ofString(),
            )
        assertThat(put.statusCode()).isEqualTo(200)
        assertThatThrownBy { store.getCatalog(half) }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { store.dropCatalog(half, null, null) }
            .isInstanceOf(HoglakeException.NotFound::class.java)
            .hasMessageContaining("holds no catalog")
        assertThat(store.createCatalog(half, dataPathOf(half), null, null).dataPath).isEqualTo(dataPathOf(half))

        // A `meta` table whose row was deleted is NOT an unbootstrapped tenant:
        // the drop refuses it and deletes nothing.
        rawWrite(half, "DELETE FROM meta")
        assertThatThrownBy { store.dropCatalog(half, null, null) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("no metadata row")
        // Repaired, it drops as any empty catalog does.
        rawWrite(half, "INSERT INTO meta(id, name, data_path) VALUES (1, ?, ?)", half, dataPathOf(half))
        assertThat(store.dropCatalog(half, null, null).dataPath).isEqualTo(dataPathOf(half))
        assertThat(status(half).body()).contains("\"manifest\":null")
    }

    /** HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE placing every catalog of the engine's bucket at its name. */
    private val template = "s3://${HogliteConformanceEngine.DATA_BUCKET}/{catalog}"

    /** The three storage-acting jobs the template also bounds, on [on] (a store carrying [template]). */
    private fun storageJobs(
        on: HogliteCatalogStore,
        cat: String,
    ): Map<String, () -> Any> =
        mapOf(
            "cleanup" to {
                RemovalStore(engine.config()).use { objects ->
                    HogliteCleanup(engine.config(), on, objects).runOnce(cat, 10, MaintenanceTrigger.MANUAL)
                }
            },
            "compaction" to {
                ObjectStore(engine.config()).use { objects ->
                    HogliteCompaction(
                        on,
                        objects,
                        com.posthog.hoglake.compaction.CompactionConfig(
                            targetBytes = 1L shl 30,
                            minInputFiles = 2,
                            maxInputFiles = 2,
                            maxFanIn = 2,
                            maxGroupsPerRun = 10,
                        ),
                    ).runOnce(cat, null, MaintenanceTrigger.MANUAL)
                }
            },
            "hydrator" to {
                ObjectStore(engine.config()).use { objects ->
                    HogliteHydrator(on, { objects }).hydratePending(cat, null)
                }
            },
        )

    @Test
    fun `under a data_path template storage jobs run when placed and refuse mismatched paths`() {
        val templated = HogliteCatalogStore(client, HogliteConformanceEngine.TENANTS, dataPathTemplate = template)

        // Placed catalog: all three storage jobs succeed.
        val placed = HogliteConformanceEngine.uniqueName("placed")
        templated.createCatalog(placed, dataPathOf(placed), null, null)
        val agreed = audited { storageJobs(templated, placed).values.forEach { it() } }
        assertThat(agreed.map { it["action"].asText() }).doesNotContain("data_path_placement_mismatch")
        assertThat(counter("hoglake_hoglite_data_path_placement_mismatch_total", "catalog", placed)).isZero()

        // Off-template catalog: every job and upload claim is refused, audited, and counted.
        val elsewhereTemplate =
            HogliteCatalogStore(
                client,
                HogliteConformanceEngine.TENANTS,
                dataPathTemplate = "s3://${HogliteConformanceEngine.DATA_BUCKET}/elsewhere-{catalog}",
            )
        val off = HogliteConformanceEngine.uniqueName("off")
        val elsewhere = dataPathOf("elsewhere-$off")
        elsewhereTemplate.createCatalog(off, elsewhere, null, null)
        assertThatThrownBy {
            templated.uploads.claim(off, UUID.randomUUID(), UUID.randomUUID(), "$elsewhere/up", "data")
        }.isInstanceOf(HoglakeException.DataPathUnverified::class.java)
            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
        val refused =
            audited {
                for ((name, run) in storageJobs(templated, off)) {
                    assertThat(catchThrowable { run() })
                        .describedAs(name)
                        .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
                        .hasMessageContaining(elsewhere)
                }
            }
        assertThat(
            refused.filter { it["action"].asText() == "data_path_placement_mismatch" }.map { it["detail"].asText() },
        )
            .hasSize(3)
            .allSatisfy { assertThat(it).contains(elsewhere).contains(dataPathOf(off)) }
        for (surface in listOf("cleanup", "compaction", "hydrator")) {
            assertThat(
                counter("hoglake_hoglite_data_path_placement_mismatch_total", "catalog", off, "surface", surface),
            )
                .describedAs(surface)
                .isEqualTo(1.0)
        }
        val lastHydratorRun =
            rawRead(off, "SELECT status, error FROM maintenance_runs WHERE task = 'hydrator' ORDER BY id DESC LIMIT 1")
                .firstRow()!!
        assertThat(lastHydratorRun[0]).isEqualTo("failed")
        assertThat(lastHydratorRun[1].asString()).contains(elsewhere)
    }
}
