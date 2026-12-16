package com.posthog.hoglake.db

import com.posthog.hoglake.compaction.CompactionConfig
import com.posthog.hoglake.compaction.MetadataDbCompactionBackend
import com.posthog.hoglake.compaction.S3OutputFile
import com.posthog.hoglake.hydrator.MetadataDbHydratorBackend
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.service.MetadataDbScanService
import com.posthog.hoglake.service.ScanService
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * Shared end-to-end behavioral parity contract for Slice 4B
 * ([MetadataDbHydratorBackend] and [MetadataDbCompactionBackend]) using real
 * Parquet files over an in-memory [ObjectStore].
 *
 * Subclassed once against real PostgreSQL and once against real converged
 * Hoglite so both engines prove identical hydration & compaction semantics.
 */
abstract class MetadataDbHydratorCompactionContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private class InMemoryObjectStore :
        ObjectStore("http://127.0.0.1:1", "us-east-1", "k", "s", true) {
        val objects = ConcurrentHashMap<String, ByteArray>()
        private val uploads = ConcurrentHashMap<String, MutableMap<Int, ByteArray>>()

        override fun get(pathUri: String): ByteArray = objects[pathUri]?.copyOf() ?: error("missing object: $pathUri")

        override fun getHead(
            pathUri: String,
            maxBytes: Int,
        ): ByteArray {
            val all = get(pathUri)
            return all.copyOf(minOf(all.size, maxBytes))
        }

        override fun getTail(
            pathUri: String,
            startInclusive: Long,
        ): ByteArray {
            val all = get(pathUri)
            return all.copyOfRange(startInclusive.toInt(), all.size)
        }

        override fun getRange(
            pathUri: String,
            startInclusive: Long,
            length: Int,
        ): ByteArray {
            val all = get(pathUri)
            val from = startInclusive.toInt()
            val to = minOf(all.size, from + length)
            return all.copyOfRange(from, to)
        }

        override fun put(
            pathUri: String,
            bytes: ByteArray,
        ) {
            objects[pathUri] = bytes.copyOf()
        }

        override fun startMultipartUpload(pathUri: String): String {
            val id = UUID.randomUUID().toString()
            uploads[id] = mutableMapOf()
            return id
        }

        override fun uploadPart(
            pathUri: String,
            uploadId: String,
            partNumber: Int,
            bytes: ByteArray,
            length: Int,
        ): String {
            uploads.getValue(uploadId)[partNumber] = bytes.copyOf(length)
            return "etag-$partNumber"
        }

        override fun completeMultipartUpload(
            pathUri: String,
            uploadId: String,
            etags: List<String>,
        ) {
            val parts = uploads.remove(uploadId) ?: error("unknown upload $uploadId")
            val out = ByteArrayOutputStream()
            for (p in 1..etags.size) out.write(parts.getValue(p))
            objects[pathUri] = out.toByteArray()
        }

        override fun abortMultipartUpload(
            pathUri: String,
            uploadId: String,
        ) {
            uploads.remove(uploadId)
        }
    }

    private val parquetSchema =
        Types.buildMessage()
            .addField(Types.required(PrimitiveTypeName.INT64).id(1).named("id"))
            .addField(
                Types.optional(PrimitiveTypeName.BINARY)
                    .`as`(LogicalTypeAnnotation.stringType())
                    .id(2)
                    .named("tag"),
            )
            .named("row")

    private fun writeParquetObject(
        store: InMemoryObjectStore,
        path: String,
        ids: List<Long>,
    ): Long {
        val out = S3OutputFile(store, path, partSizeBytes = S3OutputFile.MIN_PART_SIZE_BYTES)
        val factory = SimpleGroupFactory(parquetSchema)
        ExampleParquetWriter.builder(out)
            .withType(parquetSchema)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .build()
            .use { writer ->
                for (id in ids) {
                    writer.write(factory.newGroup().append("id", id).append("tag", "v-$id"))
                }
            }
        return out.bytesWritten
    }

    private fun leLong(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    @Test
    fun `rehydrate + hydratePending populates column stats and compaction rewrites small files atomically`() {
        val (catalog, dataPath) = freshCatalog("hc")
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        val store = InMemoryObjectStore()
        val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        val tableUuid = UUID.randomUUID()

        val f1Path = "$dataPath/data/ns/events/f1.parquet"
        val f2Path = "$dataPath/data/ns/events/f2.parquet"
        val f1Bytes = writeParquetObject(store, f1Path, listOf(10L, 20L, 30L))
        val f2Bytes = writeParquetObject(store, f2Path, listOf(40L, 50L))

        db.writeBatch(catalog, "seed-hc") {
            execute(
                """
                UPDATE hog_catalog
                   SET last_snapshot_id = 1, schema_version = 1,
                       next_namespace_id = 2, next_table_id = 2, next_file_id = 3
                 WHERE catalog_id = :cid
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                ${d.insertIgnorePrefix()} hog_snapshot
                    (catalog_id, snapshot_id, snapshot_time, schema_version, author)
                VALUES (:cid, 1, :ts, 1, 'alice')
                ${d.insertIgnoreSuffix("catalog_id, snapshot_id")}
                """,
                mapOf("cid" to cid, "ts" to now),
            )
            execute(
                """
                INSERT INTO hog_namespace (catalog_id, namespace_id, name, dropped, created_at)
                VALUES (:cid, 1, 'ns', ${d.boolLit(false)}, :ts)
                """,
                mapOf("cid" to cid, "ts" to now),
            )
            execute(
                """
                INSERT INTO hog_table (catalog_id, table_id, table_uuid, created_snapshot, next_field_id)
                VALUES (:cid, 1, :uuid, 1, 3)
                """,
                mapOf("cid" to cid, "uuid" to d.bindUuid(tableUuid)),
            )
            execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, namespace_id, name)
                VALUES (:cid, 1, 1, 1, 'events')
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_column
                    (catalog_id, table_id, field_id, begin_snapshot, name, col_type, nullable, ordinal)
                VALUES (:cid, 1, 1, 1, 'id', :ct, ${d.boolLit(false)}, 0)
                """,
                mapOf("cid" to cid, "ct" to ColType.LONG.wire),
            )
            execute(
                """
                INSERT INTO hog_column
                    (catalog_id, table_id, field_id, begin_snapshot, name, col_type, nullable, ordinal)
                VALUES (:cid, 1, 2, 1, 'tag', :ct, ${d.boolLit(true)}, 1)
                """,
                mapOf("cid" to cid, "ct" to ColType.STRING.wire),
            )
            // File 1 starts `failed` (requeued by rehydrateFailed), file 2 starts `pending`.
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (:cid, 1, 1, 1, :p, 3, :bytes, 0, 'failed')
                """,
                mapOf("cid" to cid, "p" to f1Path, "bytes" to f1Bytes),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (:cid, 2, 1, 1, :p, 2, :bytes, 3, 'pending')
                """,
                mapOf("cid" to cid, "p" to f2Path, "bytes" to f2Bytes),
            )
        }

        // 1. Rehydrate failed file + hydrate both pending Parquet files.
        val hydrator =
            MetadataDbHydratorBackend(
                db = db,
                objects = { store },
                resolveExpectedDataPath = { _, cat, _ -> cat.dataPath },
            )
        val rehydrated = hydrator.rehydrateFailed(catalog, "ns", "events")
        assertThat(rehydrated.requeued).isEqualTo(1L)

        // Verify both files are now `provided` with accurate Iceberg bounds via MetadataDbScanService!
        val scan = MetadataDbScanService(db)
        val afterHydrate =
            scan.planScan(
                catalog = catalog,
                namespace = "ns",
                table = "events",
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L)),
                splitOffsets = true,
            )
        assertThat(afterHydrate).hasSize(2)
        assertThat(afterHydrate.map { it.dataFile.statsState }).containsOnly(StatsState.PROVIDED)
        assertThat(afterHydrate[0].dataFile.columnStats?.single()?.stats?.lowerBound).isEqualTo(leLong(10L))
        assertThat(afterHydrate[0].dataFile.columnStats?.single()?.stats?.upperBound).isEqualTo(leLong(30L))
        assertThat(afterHydrate[1].dataFile.columnStats?.single()?.stats?.lowerBound).isEqualTo(leLong(40L))
        assertThat(afterHydrate[1].dataFile.columnStats?.single()?.stats?.upperBound).isEqualTo(leLong(50L))
        assertThat(afterHydrate[0].dataFile.splitOffsets).isNotEmpty()

        // 2. Compact the 2 small files into 1 real Parquet file via MetadataDbCompactionBackend!
        val compaction =
            MetadataDbCompactionBackend(
                db = db,
                objectStore = store,
                defaults =
                    CompactionConfig(
                        targetBytes = 10L * 1024 * 1024,
                        minInputFiles = 2,
                        maxInputFiles = 10,
                        maxGroupsPerRun = 5,
                    ),
                resolveExpectedDataPath = { _, cat -> cat.dataPath },
            )
        val compRes = compaction.runOnce(catalog, batchOverride = null, trigger = MaintenanceTrigger.MANUAL)
        assertThat(compRes.groupsCompacted).isEqualTo(1L)
        assertThat(compRes.filesIn).isEqualTo(2L)
        assertThat(compRes.filesOut).isEqualTo(1L)
        assertThat(compRes.skippedConflicts).isEqualTo(0L)

        // Verify head scan now sees 1 compacted file with 5 rows and merged bounds [10, 50]!
        val afterCompact =
            scan.planScan(
                catalog = catalog,
                namespace = "ns",
                table = "events",
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L)),
                splitOffsets = true,
            )
        assertThat(afterCompact).hasSize(1)
        val compacted = afterCompact.single().dataFile
        assertThat(compacted.recordCount).isEqualTo(5L)
        assertThat(compacted.explicitRowIds).isTrue()
        assertThat(compacted.statsState).isEqualTo(StatsState.PROVIDED)
        assertThat(compacted.columnStats?.single()?.stats?.lowerBound).isEqualTo(leLong(10L))
        assertThat(compacted.columnStats?.single()?.stats?.upperBound).isEqualTo(leLong(50L))

        // Verify staging ticket settled as `registered` and claims were released.
        val registeredTickets =
            db.query(
                catalog,
                """
                SELECT COUNT(*) FROM hog_file_removal
                 WHERE catalog_id = :cid AND path = :p AND drained_outcome = 'registered'
                """,
                mapOf("cid" to cid, "p" to compacted.path),
            ).firstRow()!!.long(0)
        assertThat(registeredTickets).isEqualTo(1L)

        val liveClaims =
            db.query(
                catalog,
                "SELECT COUNT(*) FROM hog_compaction_claim WHERE catalog_id = :cid",
                mapOf("cid" to cid),
            ).firstRow()!!.long(0)
        assertThat(liveClaims).isEqualTo(0L)

        // Verify both HYDRATOR and COMPACTION runs recorded in hog_maintenance_run.
        val runStore = MetadataDbMaintenanceRunStore(db)
        val runs = runStore.history(catalog, task = null, before = null, limit = 10)
        assertThat(runs.map { it.task }).contains(MaintenanceTask.HYDRATOR, MaintenanceTask.COMPACTION)
    }
}
