package com.posthog.hoglake.hoglite

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.Config
import com.posthog.hoglake.compaction.CompactionCandidate
import com.posthog.hoglake.compaction.CompactionConfig
import com.posthog.hoglake.compaction.CompactionExecutor
import com.posthog.hoglake.compaction.CompactionGroup
import com.posthog.hoglake.compaction.CompactionService
import com.posthog.hoglake.compaction.CompactionStorage
import com.posthog.hoglake.compaction.CompactionWork
import com.posthog.hoglake.compaction.InvalidDataException
import com.posthog.hoglake.compaction.LiveDv
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CompactionResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.RemovalStore
import com.posthog.hoglake.storage.StorageAccess
import com.posthog.hoglake.storage.StorageCredentialProvider
import com.posthog.hoglake.storage.StorageCredentialProviders
import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider
import java.net.InetSocketAddress
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

/**
 * Verifies catalog data_path template placement and path containment enforcement
 * in HogliteCompaction, CompactionExecutor, and HogliteCleanup before any S3
 * credential request or object-store I/O.
 */
class HogliteBoundaryContainmentTest {
    private val json = jacksonObjectMapper()

    private class RecordingProvider(
        private val delegate: StorageCredentialProvider =
            StorageCredentialProviders.staticOrAmbient("test", "test"),
    ) : StorageCredentialProvider by delegate {
        override val scoped: Boolean = true
        val requests = CopyOnWriteArrayList<Triple<String, String, StorageAccess>>()

        override fun credentialsFor(
            catalog: String,
            prefix: String,
            access: StorageAccess,
        ): AwsCredentialsProvider {
            requests += Triple(catalog, prefix, access)
            return delegate.unscoped()
        }
    }

    private class RecordingObjectStore(
        provider: StorageCredentialProvider,
    ) : ObjectStore("http://127.0.0.1:9", "us-east-1", true, provider) {
        val reads = CopyOnWriteArrayList<String>()

        override fun get(pathUri: String): ByteArray {
            reads += pathUri
            error("S3 get must not be called for $pathUri")
        }

        override fun getRange(
            pathUri: String,
            startInclusive: Long,
            length: Int,
        ): ByteArray {
            reads += pathUri
            error("S3 getRange must not be called for $pathUri")
        }

        override fun getTail(
            pathUri: String,
            startInclusive: Long,
        ): ByteArray {
            reads += pathUri
            error("S3 getTail must not be called for $pathUri")
        }

        override fun getHead(
            pathUri: String,
            maxBytes: Int,
        ): ByteArray {
            reads += pathUri
            error("S3 getHead must not be called for $pathUri")
        }

        override fun put(
            pathUri: String,
            bytes: ByteArray,
        ) {
            reads += pathUri
            error("S3 put must not be called for $pathUri")
        }
    }

    private class RecordingRemovalStore(
        provider: StorageCredentialProvider,
    ) : RemovalStore("http://127.0.0.1:9", "us-east-1", true, provider) {
        val deletedSingle = CopyOnWriteArrayList<String>()
        val deletedBatch = CopyOnWriteArrayList<String>()

        override fun deleteIfExists(pathUri: String): Outcome {
            deletedSingle += pathUri
            return Outcome.REMOVED
        }

        override fun deleteBatch(paths: Collection<String>): Map<String, String> {
            deletedBatch += paths
            return emptyMap()
        }
    }

    /**
     * A hoglited stub whose `meta` row carries [dataPath] and whose tenant
     * manifest serves [servedDataPath] in `X-Hoglite-Data-Path` (the
     * trusted copy, #668); null serves none, a legacy tenant.
     */
    private fun stubHoglite(
        dataPath: String,
        removalRows: List<List<Any?>> = emptyList(),
        stagingRows: List<List<Any?>> = emptyList(),
        servedDataPath: String? = dataPath,
    ): Pair<HttpServer, MutableList<JsonNode>> {
        val statements = CopyOnWriteArrayList<JsonNode>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            val body = json.readTree(ex.requestBody.readBytes())

            fun result(
                rows: List<List<Any?>> = emptyList(),
                affected: Int = 0,
            ): Map<String, Any> =
                mapOf(
                    "cols" to List(rows.firstOrNull()?.size ?: 0) { "c$it" },
                    "rows" to rows,
                    "affected" to affected,
                )

            fun handleQuery(q: JsonNode): Map<String, Any> {
                val sql = q["sql"].asText()
                return when {
                    sql.startsWith("SELECT name, data_path,") ->
                        result(listOf(listOf("cat", dataPath, 7, 0, 0, null, null, 0)))
                    sql.startsWith("SELECT id, path, reason FROM removals") &&
                        "reason = 'compaction_staging'" in sql ->
                        result(stagingRows)
                    sql.startsWith("SELECT id, path, reason FROM removals") &&
                        "reason <> 'compaction_staging'" in sql ->
                        result(removalRows)
                    sql.startsWith("SELECT path, 0 FROM files WHERE path IN") ->
                        result()
                    else -> result()
                }
            }

            val answer =
                if (body.has("statements")) {
                    val txResults =
                        body["statements"].map { stmt ->
                            statements.add(stmt)
                            val sql = stmt["sql"].asText()
                            when {
                                sql == "SELECT last_insert_rowid()" -> result(listOf(listOf(1L)))
                                sql == "SELECT changes()" -> result(listOf(listOf(1L)))
                                sql.startsWith("SELECT id, path, reason FROM removals WHERE claimed_by = ?") -> {
                                    val ids = stmt["args"].drop(2).map { it.asLong() }.toSet()
                                    val all = (removalRows + stagingRows).filter { (it[0] as Number).toLong() in ids }
                                    result(all)
                                }
                                sql.startsWith("SELECT id FROM removals WHERE id IN") -> {
                                    val ids = stmt["args"].toList().dropLast(1).map { listOf(it.asLong()) }
                                    result(ids)
                                }
                                else -> result(affected = 1)
                            }
                        }
                    mapOf("results" to txResults)
                } else {
                    handleQuery(body)
                }
            val bytes = json.writeValueAsBytes(answer)
            servedDataPath?.let { ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, it) }
            ex.sendResponseHeaders(200, bytes.size.toLong())
            ex.responseBody.use { it.write(bytes) }
        }
        server.start()
        return server to statements
    }

    @Test
    fun `HogliteCompaction refuses a rewritten data_path outside HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE before S3`() {
        val (server, _) = stubHoglite(dataPath = "s3://warehouse/victim")
        val provider = RecordingProvider()
        val client = HogliteClient("http://127.0.0.1:${server.address.port}")
        val store = HogliteCatalogStore(client, { "t1" }, dataPathTemplate = "s3://warehouse/{catalog}")
        try {
            RecordingObjectStore(provider).use { objects ->
                val cfg = CompactionConfig(targetBytes = 1_000, maxGroupsPerRun = 1)
                val compaction = HogliteCompaction(store, objects, cfg)
                assertThatThrownBy { compaction.runOnce("cat", null, MaintenanceTrigger.MANUAL) }
                    .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
                    .hasMessageContaining("s3://warehouse/victim")
                    .hasMessageContaining("s3://warehouse/cat")
                assertThat(provider.requests).isEmpty()
                assertThat(objects.reads).isEmpty()
            }
        } finally {
            client.close()
            server.stop(0)
        }
    }

    @Test
    fun `CompactionExecutor rejects input files and DVs outside data_path before requesting credentials`() {
        val provider = RecordingProvider()
        val ctx =
            CompactionWork.TableContext(
                catalogId = 1,
                catalog = "cat",
                dataPath = "s3://warehouse/cat",
                namespace = "ns",
                table = "t",
                tableId = 1,
                columns = listOf(Column(1, 0, ColumnDef("id", ColType.LONG))),
                sortFields = emptyList(),
            )
        var staged = false
        val storage =
            object : CompactionStorage {
                override fun <T> withPlanningSession(body: (CompactionStorage.PlanningSession) -> T): T =
                    error("unused")

                override fun liveTables(catalog: String) = emptyList<Pair<String, String>>()

                override fun purgeExpired(catalog: String) {}

                override fun refreshClaim(
                    ctx: CompactionWork.TableContext,
                    claimKey: String,
                    bucketKeys: List<String>,
                    claimant: UUID,
                    cfg: CompactionConfig,
                ) = true

                override fun releaseClaim(
                    ctx: CompactionWork.TableContext,
                    claimKey: String,
                    claimant: UUID,
                ) {}

                override fun settleClaim(
                    ctx: CompactionWork.TableContext,
                    claimKey: String,
                    claimant: UUID,
                    cfg: CompactionConfig,
                    committed: Boolean,
                    inputFileIds: List<Long>?,
                ) {}

                override fun stageOutputPath(
                    catalogId: Long,
                    outputPath: String,
                ): Long {
                    staged = true
                    return 1L
                }

                override fun publish(
                    ctx: CompactionWork.TableContext,
                    group: CompactionGroup,
                    outputPath: String,
                    outputBytes: Long,
                    footerSize: Long,
                    stats: List<ColumnStats>?,
                    splitOffsets: List<Long>?,
                    survivors: Long,
                    rowIdStart: Long,
                    stagingId: Long,
                ): CompactionService.GroupOutcome = error("unused")

                override fun recorded(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    body: () -> CompactionResult,
                ) = body()

                override fun isStatementLockTimeout(error: Throwable) = false
            }

        val badPaths =
            listOf(
                "s3://warehouse/victim/data/ns/t/a.parquet",
                "s3://warehouse/cat/../victim/a.parquet",
                "s3://warehouse/cat/%2e%2e/victim/a.parquet",
                "s3://warehouse/cat/%2E%2E/victim/a.parquet",
                "s3://warehouse/cat/a%2fb.parquet",
                "s3://warehouse/cat/a\\b.parquet",
            )
        RecordingObjectStore(provider).use { objects ->
            val executor = CompactionExecutor(storage, objects)
            for (badPath in badPaths) {
                val badDataGroup =
                    CompactionGroup(
                        specId = null,
                        partitionValues = null,
                        files =
                            listOf(
                                CompactionCandidate(1, badPath, 1, 100, null, 0, false, null, 1),
                                CompactionCandidate(
                                    2,
                                    "s3://warehouse/cat/data/ns/t/good.parquet",
                                    1,
                                    100,
                                    null,
                                    1,
                                    false,
                                    null,
                                    1,
                                ),
                            ),
                    )
                assertThatThrownBy { executor.compactGroup(ctx, badDataGroup) }
                    .describedAs("bad data path $badPath")
                    .isInstanceOf(InvalidDataException::class.java)

                val badDvGroup =
                    CompactionGroup(
                        specId = null,
                        partitionValues = null,
                        files =
                            listOf(
                                CompactionCandidate(
                                    1,
                                    "s3://warehouse/cat/data/ns/t/good1.parquet",
                                    2,
                                    100,
                                    null,
                                    0,
                                    false,
                                    LiveDv(9, badPath, 1),
                                    1,
                                ),
                                CompactionCandidate(
                                    2,
                                    "s3://warehouse/cat/data/ns/t/good2.parquet",
                                    2,
                                    100,
                                    null,
                                    2,
                                    false,
                                    null,
                                    1,
                                ),
                            ),
                    )
                assertThatThrownBy { executor.compactGroup(ctx, badDvGroup) }
                    .describedAs("bad DV path $badPath")
                    .isInstanceOf(InvalidDataException::class.java)
            }
            assertThat(provider.requests).isEmpty()
            assertThat(objects.reads).isEmpty()
            assertThat(staged).isFalse()
        }
    }

    @Test
    fun `CompactionExecutor probeLayouts rejects files outside data_path before requesting credentials`() {
        val provider = RecordingProvider()
        val variantCtx =
            CompactionWork.TableContext(
                catalogId = 1,
                catalog = "cat",
                dataPath = "s3://warehouse/cat",
                namespace = "ns",
                table = "t",
                tableId = 1,
                columns = listOf(Column(1, 0, ColumnDef("v", ColType.VARIANT))),
                sortFields = emptyList(),
                variantCompaction = true,
            )
        val storage =
            object : CompactionStorage {
                override fun <T> withPlanningSession(body: (CompactionStorage.PlanningSession) -> T): T =
                    body(
                        object : CompactionStorage.PlanningSession {
                            override fun fetch(
                                catalog: String,
                                namespace: String,
                                table: String,
                                cfg: CompactionConfig,
                            ): CompactionWork.CandidateFetch {
                                val files =
                                    listOf(
                                        CompactionCandidate(
                                            1,
                                            "s3://warehouse/victim/data/ns/t/a.parquet",
                                            1,
                                            100,
                                            null,
                                            0,
                                            false,
                                            null,
                                            1,
                                        ),
                                        CompactionCandidate(
                                            2,
                                            "s3://warehouse/cat/data/ns/t/b.parquet",
                                            1,
                                            100,
                                            null,
                                            1,
                                            false,
                                            null,
                                            1,
                                        ),
                                    )
                                return CompactionWork.CandidateFetch(
                                    variantCtx,
                                    cfg.targetBytes,
                                    mapOf(CompactionWork.Bucket(null, null) to files),
                                    2,
                                    1,
                                    1,
                                    false,
                                )
                            }

                            override fun liveClaimedFileIds(ctx: CompactionWork.TableContext) = emptySet<Long>()

                            override fun reserve(
                                planned: CompactionWork.PlanWithContext,
                                cfg: CompactionConfig,
                                room: Int,
                                claimant: UUID,
                            ) = CompactionWork.PlannedWork(
                                planned.plan,
                                planned.plan.groups.take(room).map { CompactionWork.WorkItem(planned.ctx, it) },
                            )
                        },
                    )

                override fun liveTables(catalog: String) = listOf("ns" to "t")

                override fun purgeExpired(catalog: String) {}

                override fun refreshClaim(
                    ctx: CompactionWork.TableContext,
                    claimKey: String,
                    bucketKeys: List<String>,
                    claimant: UUID,
                    cfg: CompactionConfig,
                ) = true

                override fun releaseClaim(
                    ctx: CompactionWork.TableContext,
                    claimKey: String,
                    claimant: UUID,
                ) {}

                override fun settleClaim(
                    ctx: CompactionWork.TableContext,
                    claimKey: String,
                    claimant: UUID,
                    cfg: CompactionConfig,
                    committed: Boolean,
                    inputFileIds: List<Long>?,
                ) {}

                override fun stageOutputPath(
                    catalogId: Long,
                    outputPath: String,
                ): Long = error("stageOutputPath must not be called")

                override fun publish(
                    ctx: CompactionWork.TableContext,
                    group: CompactionGroup,
                    outputPath: String,
                    outputBytes: Long,
                    footerSize: Long,
                    stats: List<ColumnStats>?,
                    splitOffsets: List<Long>?,
                    survivors: Long,
                    rowIdStart: Long,
                    stagingId: Long,
                ): CompactionService.GroupOutcome = error("publish must not be called")

                override fun recorded(
                    catalog: String,
                    trigger: MaintenanceTrigger,
                    body: () -> CompactionResult,
                ) = body()

                override fun isStatementLockTimeout(error: Throwable) = false
            }

        RecordingObjectStore(provider).use { objects ->
            val cfg =
                CompactionConfig(
                    targetBytes = 1_000,
                    minInputFiles = 2,
                    maxInputFiles = 2,
                    maxFanIn = 2,
                    maxGroupsPerRun = 1,
                    variantCompaction = true,
                )
            val result = CompactionExecutor(storage, objects).runOnce("cat", cfg, MaintenanceTrigger.MANUAL)
            assertThat(result.invalidData).isEqualTo(1L)
            assertThat(provider.requests).isEmpty()
            assertThat(objects.reads).isEmpty()
        }
    }

    @Test
    fun `HogliteCleanup refuses a rewritten data_path outside HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE before S3`() {
        val (server, _) =
            stubHoglite(
                dataPath = "s3://warehouse/victim",
                removalRows = listOf(listOf(1L, "s3://warehouse/victim/data/ns/t/a.parquet", "expired")),
            )
        val provider = RecordingProvider()
        val client = HogliteClient("http://127.0.0.1:${server.address.port}")
        val store = HogliteCatalogStore(client, { "t1" }, dataPathTemplate = "s3://warehouse/{catalog}")
        val cfg = Config(hogliteDataPathTemplate = "s3://warehouse/{catalog}")
        try {
            RecordingRemovalStore(provider).use { removals ->
                val cleanup = HogliteCleanup(cfg, store, removals)
                assertThatThrownBy { cleanup.runOnce("cat", 10, MaintenanceTrigger.MANUAL) }
                    .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
                    .hasMessageContaining("s3://warehouse/victim")
                    .hasMessageContaining("s3://warehouse/cat")
                assertThat(provider.requests).isEmpty()
                assertThat(removals.deletedSingle).isEmpty()
                assertThat(removals.deletedBatch).isEmpty()
            }
        } finally {
            client.close()
            server.stop(0)
        }
    }

    @Test
    fun `HogliteCleanup refuses to delete removal queue paths outside the catalog data_path`() {
        val bulkBad =
            listOf(
                listOf(1L, "s3://warehouse/victim/data/ns/t/foreign.parquet", "expired"),
                listOf(2L, "s3://warehouse/cat/../victim/dotdot.parquet", "expired"),
                listOf(3L, "s3://warehouse/cat/%2e%2e/victim/enc.parquet", "expired"),
                listOf(4L, "s3://warehouse/cat/a\\b.parquet", "expired"),
                listOf(5L, "s3://warehouse/cat/data/ns/t/legit.parquet", "expired"),
            )
        val stagingBad =
            listOf(
                listOf(6L, "s3://warehouse/victim/staged.parquet", "compaction_staging"),
                listOf(7L, "s3://warehouse/cat/%2f/staged.parquet", "compaction_staging"),
                listOf(8L, "s3://warehouse/cat/data/ns/t/staged-legit.parquet", "compaction_staging"),
            )
        val (server, _) =
            stubHoglite(
                dataPath = "s3://warehouse/cat",
                removalRows = bulkBad,
                stagingRows = stagingBad,
            )
        val provider = StorageCredentialProviders.staticOrAmbient("test", "test")
        val client = HogliteClient("http://127.0.0.1:${server.address.port}")
        val store = HogliteCatalogStore(client, { "t1" }, dataPathTemplate = "s3://warehouse/{catalog}")
        val cfg = Config(hogliteDataPathTemplate = "s3://warehouse/{catalog}")
        try {
            RecordingRemovalStore(provider).use { removals ->
                val cleanup = HogliteCleanup(cfg, store, removals)
                val result = cleanup.runOnce("cat", 10, MaintenanceTrigger.MANUAL)
                assertThat(removals.deletedBatch).containsExactly("s3://warehouse/cat/data/ns/t/legit.parquet")
                assertThat(removals.deletedSingle).containsExactly("s3://warehouse/cat/data/ns/t/staged-legit.parquet")
                assertThat(result.objectsRemoved).isEqualTo(2L)
            }
        } finally {
            client.close()
            server.stop(0)
        }
    }

    /** The `hoglake.audit` events [block] emits, by action. */
    private fun audited(block: () -> Unit): List<ILoggingEvent> {
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(Audit.LOGGER_NAME) as Logger
        logger.addAppender(capture)
        try {
            block()
        } finally {
            logger.detachAppender(capture)
        }
        return capture.list.toList()
    }

    private fun ILoggingEvent.action(): String = formattedMessage.substringBefore(' ')

    private fun compaction(
        store: HogliteCatalogStore,
        objects: ObjectStore,
    ) = HogliteCompaction(store, objects, CompactionConfig(targetBytes = 1_000, maxGroupsPerRun = 1))

    @Test
    fun `template set, served path is the placement - runs, and a differing row is audited, never obeyed`() {
        // The row names another catalog's prefix; the manifest serves this one's placement.
        val (server, _) =
            stubHoglite(
                dataPath = "s3://warehouse/victim",
                servedDataPath = "s3://warehouse/cat",
                removalRows =
                    listOf(
                        listOf(1L, "s3://warehouse/victim/data/ns/t/foreign.parquet", "expired"),
                        listOf(2L, "s3://warehouse/cat/data/ns/t/legit.parquet", "expired"),
                    ),
            )
        val provider = StorageCredentialProviders.staticOrAmbient("test", "test")
        val client = HogliteClient("http://127.0.0.1:${server.address.port}")
        val store = HogliteCatalogStore(client, { "t1" }, dataPathTemplate = "s3://warehouse/{catalog}")
        val cfg = Config(hogliteDataPathTemplate = "s3://warehouse/{catalog}")
        val meters = SimpleMeterRegistry()
        Metrics.bind(meters)
        try {
            val events =
                audited {
                    RecordingRemovalStore(provider).use { removals ->
                        val result = HogliteCleanup(cfg, store, removals).runOnce("cat", 10, MaintenanceTrigger.MANUAL)
                        // The served (and placed) prefix bounds the deletes: the row's never does.
                        assertThat(removals.deletedBatch).containsExactly("s3://warehouse/cat/data/ns/t/legit.parquet")
                        assertThat(result.objectsRemoved).isEqualTo(1L)
                    }
                }
            assertThat(events.map { it.action() }).contains("data_path_mismatch")
            assertThat(events.map { it.action() }).doesNotContain("data_path_placement_mismatch")
            assertThat(
                meters.find("hoglake_hoglite_data_path_mismatch_total").tag("catalog", "cat").counter()?.count(),
            ).isGreaterThanOrEqualTo(1.0)
            assertThat(meters.find("hoglake_hoglite_data_path_placement_mismatch_total").counter()).isNull()
        } finally {
            Metrics.clear()
            meters.close()
            client.close()
            server.stop(0)
        }
    }

    @Test
    fun `template set, served path not the placement - refused, audited, counted, whatever the row says`() {
        // The row agrees with the template; the manifest does not. Both must agree.
        val (server, _) =
            stubHoglite(
                dataPath = "s3://warehouse/cat",
                servedDataPath = "s3://warehouse/elsewhere",
                removalRows = listOf(listOf(1L, "s3://warehouse/cat/data/ns/t/a.parquet", "expired")),
            )
        val provider = RecordingProvider()
        val client = HogliteClient("http://127.0.0.1:${server.address.port}")
        val store = HogliteCatalogStore(client, { "t1" }, dataPathTemplate = "s3://warehouse/{catalog}")
        val cfg = Config(hogliteDataPathTemplate = "s3://warehouse/{catalog}")
        val meters = SimpleMeterRegistry()
        Metrics.bind(meters)
        try {
            val events =
                audited {
                    RecordingRemovalStore(provider).use { removals ->
                        assertThatThrownBy {
                            HogliteCleanup(
                                cfg,
                                store,
                                removals,
                            ).runOnce("cat", 10, MaintenanceTrigger.MANUAL)
                        }
                            .isInstanceOf(IllegalStateException::class.java)
                            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
                            .hasMessageContaining("s3://warehouse/elsewhere")
                        assertThat(removals.deletedSingle).isEmpty()
                        assertThat(removals.deletedBatch).isEmpty()
                    }
                    RecordingObjectStore(provider).use { objects ->
                        assertThatThrownBy {
                            compaction(
                                store,
                                objects,
                            ).runOnce("cat", null, MaintenanceTrigger.MANUAL)
                        }
                            .hasMessageContaining("HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE")
                            .hasMessageContaining("s3://warehouse/elsewhere")
                        assertThat(objects.reads).isEmpty()
                    }
                }
            assertThat(provider.requests).isEmpty()
            assertThat(events.filter { it.action() == "data_path_placement_mismatch" }.map { it.formattedMessage })
                .hasSize(2)
            for (surface in listOf("cleanup", "compaction")) {
                assertThat(
                    meters.find("hoglake_hoglite_data_path_placement_mismatch_total")
                        .tags("catalog", "cat", "surface", surface).counter()?.count(),
                ).describedAs(surface).isEqualTo(1.0)
            }
        } finally {
            Metrics.clear()
            meters.close()
            client.close()
            server.stop(0)
        }
    }

    @Test
    fun `template set, legacy tenant - 409 data_path_unverified even when its row is the placement`() {
        val (server, _) =
            stubHoglite(
                dataPath = "s3://warehouse/cat",
                servedDataPath = null,
                removalRows = listOf(listOf(1L, "s3://warehouse/cat/data/ns/t/a.parquet", "expired")),
            )
        val provider = RecordingProvider()
        val client = HogliteClient("http://127.0.0.1:${server.address.port}")
        val store = HogliteCatalogStore(client, { "t1" }, dataPathTemplate = "s3://warehouse/{catalog}")
        val cfg = Config(hogliteDataPathTemplate = "s3://warehouse/{catalog}")
        val meters = SimpleMeterRegistry()
        Metrics.bind(meters)
        try {
            RecordingRemovalStore(provider).use { removals ->
                assertThatThrownBy {
                    HogliteCleanup(
                        cfg,
                        store,
                        removals,
                    ).runOnce("cat", 10, MaintenanceTrigger.MANUAL)
                }
                    .isInstanceOf(HoglakeException.DataPathUnverified::class.java)
                assertThat(removals.deletedBatch).isEmpty()
            }
            RecordingObjectStore(provider).use { objects ->
                assertThatThrownBy { compaction(store, objects).runOnce("cat", null, MaintenanceTrigger.MANUAL) }
                    .isInstanceOf(HoglakeException.DataPathUnverified::class.java)
                assertThat(objects.reads).isEmpty()
            }
            assertThat(provider.requests).isEmpty()
            // Unverified is not a placement mismatch: the template is never consulted.
            assertThat(meters.find("hoglake_hoglite_data_path_placement_mismatch_total").counter()).isNull()
        } finally {
            Metrics.clear()
            meters.close()
            client.close()
            server.stop(0)
        }
    }
}
