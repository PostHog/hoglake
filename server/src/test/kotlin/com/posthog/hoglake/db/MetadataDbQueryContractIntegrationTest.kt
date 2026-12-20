package com.posthog.hoglake.db

import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.service.MetadataDbPartitionLookupBackend
import com.posthog.hoglake.service.MetadataDbPartitionsBackend
import com.posthog.hoglake.service.MetadataDbScanService
import com.posthog.hoglake.service.PartitionListingService
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanPageToken
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.NamespaceFence
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * Shared behavioral parity contract for Slice 3A [MetadataDb]-backed read/query
 * services ([MetadataDbCatalogReader], [MetadataDbPartitionLookupBackend],
 * [MetadataDbPartitionsBackend], and [MetadataDbScanService]).
 *
 * Subclassed once against real PostgreSQL and once against real converged
 * Hoglite so both engines are proved identical under the exact same SQL.
 */
abstract class MetadataDbQueryContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private fun leLong(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    private data class SeededFixture(
        val catalog: String,
        val dataPath: String,
        val catalogId: Long,
        val namespaceId: Long,
        val tableId: Long,
        val tableUuid: UUID,
        val containment: NamespaceContainment,
        val snap2Time: Instant,
        val snap3Time: Instant,
    )

    /**
     * Seeds a rich catalog with:
     *  - Snapshots 1, 2, 3
     *  - Namespace `analytics` (containment team_id=42)
     *  - Table `Events` with nested struct column + partition spec 1 `(team_id identity, day day)`
     *    + sort spec 1 `(id asc nulls_first)` + layout on `team_id`
     *  - 4 data files:
     *      - file 1: begin=1, end=2 (ended!), spec=1, ('42', '20713'), provided
     *      - file 2: begin=2, live, spec=1, ('42', '20713'), provided + stats + split_offsets + DV1(begin=2,end=3) + DV2(begin=3,live)
     *      - file 3: begin=2, live, spec=1, ('42', '20713'), pending (small, triggers compaction debt with file 2)
     *      - file 4: begin=3, live, spec=1, ('42', null), provided (tests explicit NULL partition value!)
     */
    private fun seedFixture(prefix: String): SeededFixture {
        val (catalog, dataPath) = freshCatalog(prefix)
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        val tableUuid = UUID.randomUUID()
        val containment = NamespaceContainment("team_id", 42L)
        val snap1Time = Instant.now().minusSeconds(300).truncatedTo(ChronoUnit.MILLIS)
        val snap2Time = snap1Time.plusSeconds(60)
        val snap3Time = snap2Time.plusSeconds(60)

        db.writeBatch(catalog, "seed-query-fixture") {
            execute(
                """
                UPDATE hog_catalog
                   SET last_snapshot_id = 3, schema_version = 3,
                       next_namespace_id = 2, next_table_id = 2, next_file_id = 10
                 WHERE catalog_id = :cid
                """,
                mapOf("cid" to cid),
            )
            for ((sid, ts, msg) in listOf(
                Triple(1L, snap1Time, "create table"),
                Triple(2L, snap2Time, "append batch 2"),
                Triple(3L, snap3Time, "append batch 3"),
            )) {
                execute(
                    """
                    ${d.insertIgnorePrefix()} hog_snapshot
                        (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                    VALUES (:cid, :sid, :ts, :sid, 'alice', :msg)
                    ${d.insertIgnoreSuffix("catalog_id, snapshot_id")}
                    """,
                    mapOf("cid" to cid, "sid" to sid, "ts" to ts, "msg" to msg),
                )
            }
            execute(
                """
                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                VALUES (:cid, 1, 'table_created', 1)
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_namespace
                    (catalog_id, namespace_id, name, dropped, created_at, contained_field, contained_value)
                VALUES (:cid, 1, 'analytics', ${d.boolLit(false)}, :ts, 'team_id', 42)
                """,
                mapOf("cid" to cid, "ts" to snap1Time),
            )
            execute(
                """
                INSERT INTO hog_table
                    (catalog_id, table_id, table_uuid, created_snapshot, next_field_id)
                VALUES (:cid, 1, :uuid, 1, 6)
                """,
                mapOf("cid" to cid, "uuid" to d.bindUuid(tableUuid)),
            )
            execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, namespace_id, name, comment, properties)
                VALUES (:cid, 1, 1, 1, 'Events', 'events table', ${d.jsonParam("props")})
                """,
                mapOf("cid" to cid, "props" to """{"env":"test"}"""),
            )
            // Columns: 1=id(long), 2=team_id(long), 3=ts(timestamp), 4=meta(struct) -> 5=meta.tag(string)
            val cols =
                listOf(
                    arrayOf<Any?>(1L, null, "id", ColType.LONG.wire, false, 0),
                    arrayOf<Any?>(2L, null, "team_id", ColType.LONG.wire, false, 1),
                    arrayOf<Any?>(3L, null, "ts", ColType.TIMESTAMP.wire, true, 2),
                    arrayOf<Any?>(4L, null, "meta", ColType.STRUCT.wire, true, 3),
                    arrayOf<Any?>(5L, 4L, "tag", ColType.STRING.wire, true, 0),
                )
            for (c in cols) {
                execute(
                    """
                    INSERT INTO hog_column
                        (catalog_id, table_id, field_id, begin_snapshot, name, col_type, nullable, ordinal, parent_field_id)
                    VALUES (:cid, 1, :fid, 1, :name, :type, :nullable, :ord, :parent)
                    """,
                    mapOf(
                        "cid" to cid,
                        "fid" to c[0],
                        "parent" to (c[1] ?: TypedNull.BIGINT),
                        "name" to c[2],
                        "type" to c[3],
                        "nullable" to d.bindBool(c[4] as Boolean),
                        "ord" to c[5],
                    ),
                )
            }
            execute(
                """
                INSERT INTO hog_partition_spec (catalog_id, table_id, spec_id, begin_snapshot)
                VALUES (:cid, 1, 1, 1)
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_partition_field
                    (catalog_id, table_id, spec_id, key_index, source_field_id, transform, transform_param)
                VALUES (:cid, 1, 1, 0, 2, 'identity', NULL)
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_partition_field
                    (catalog_id, table_id, spec_id, key_index, source_field_id, transform, transform_param)
                VALUES (:cid, 1, 1, 1, 3, 'day', NULL)
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_sort_spec (catalog_id, table_id, sort_id, begin_snapshot)
                VALUES (:cid, 1, 1, 1)
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_sort_field
                    (catalog_id, table_id, sort_id, key_index, source_field_id, direction, null_order)
                VALUES (:cid, 1, 1, 0, 1, 'asc', 'nulls_first')
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_table_layout (catalog_id, table_id, begin_snapshot, object_prefix_field_id)
                VALUES (:cid, 1, 1, 2)
                """,
                mapOf("cid" to cid),
            )

            // Data files
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path, file_format,
                     record_count, file_size_bytes, footer_size, row_id_start, stats_state, spec_id, split_offsets)
                VALUES (:cid, 1, 1, 1, 2, :p, 'parquet', 50, 1000, 128, 0, 'provided', 1, :splits)
                """,
                mapOf("cid" to cid, "p" to "$dataPath/f1.parquet", "splits" to d.bindLongList(listOf(4L))),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path, file_format,
                     record_count, file_size_bytes, footer_size, row_id_start, stats_state, spec_id, split_offsets)
                VALUES (:cid, 2, 1, 2, NULL, :p, 'parquet', 100, 2000, 256, 50, 'provided', 1, :splits)
                """,
                mapOf("cid" to cid, "p" to "$dataPath/f2.parquet", "splits" to d.bindLongList(listOf(4L, 1024L))),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path, file_format,
                     record_count, file_size_bytes, footer_size, row_id_start, stats_state, spec_id, split_offsets)
                VALUES (:cid, 3, 1, 2, NULL, :p, 'parquet', 200, 3000, NULL, 150, 'pending', 1, :splits)
                """,
                mapOf("cid" to cid, "p" to "$dataPath/f3.parquet", "splits" to d.bindLongList(null)),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path, file_format,
                     record_count, file_size_bytes, footer_size, row_id_start, stats_state, spec_id, split_offsets)
                VALUES (:cid, 4, 1, 3, NULL, :p, 'parquet', 400, 50000, 512, 350, 'provided', 1, :splits)
                """,
                mapOf(
                    "cid" to cid,
                    "p" to "$dataPath/f4.parquet",
                    "splits" to d.bindLongList(listOf(4L, 2048L, 4096L)),
                ),
            )

            // Partition values
            val pvals =
                listOf(
                    Triple(1L, 0, "42"),
                    Triple(1L, 1, "20713"),
                    Triple(2L, 0, "42"),
                    Triple(2L, 1, "20713"),
                    Triple(3L, 0, "42"),
                    Triple(3L, 1, "20713"),
                    Triple(4L, 0, "42"),
                    Triple(4L, 1, null),
                )
            for ((fid, ki, v) in pvals) {
                execute(
                    """
                    INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value)
                    VALUES (:cid, :fid, :ki, :v)
                    """,
                    mapOf("cid" to cid, "fid" to fid, "ki" to ki, "v" to (v ?: TypedNull.VARCHAR)),
                )
            }

            // Column stats for file 2 (field 1 & field 5) and file 4 (field 1)
            execute(
                """
                INSERT INTO hog_file_column_stats
                    (catalog_id, data_file_id, field_id, value_count, null_count, size_bytes, lower_bound, upper_bound)
                VALUES (:cid, 2, 1, 100, 0, 800, :lo, :hi)
                """,
                mapOf("cid" to cid, "lo" to d.bindBytes(leLong(10L)), "hi" to d.bindBytes(leLong(109L))),
            )
            execute(
                """
                INSERT INTO hog_file_column_stats
                    (catalog_id, data_file_id, field_id, value_count, null_count, size_bytes, lower_bound, upper_bound)
                VALUES (:cid, 2, 5, 100, 5, 600, :lo, :hi)
                """,
                mapOf(
                    "cid" to cid,
                    "lo" to d.bindBytes("alpha".toByteArray()),
                    "hi" to d.bindBytes("omega".toByteArray()),
                ),
            )
            execute(
                """
                INSERT INTO hog_file_column_stats
                    (catalog_id, data_file_id, field_id, value_count, null_count, size_bytes, lower_bound, upper_bound)
                VALUES (:cid, 4, 1, 400, 0, 3200, :lo, :hi)
                """,
                mapOf("cid" to cid, "lo" to d.bindBytes(leLong(200L)), "hi" to d.bindBytes(leLong(599L))),
            )

            // Superseded DV chain on file 2: DV 100 live at snapshot 2, superseded by DV 101 at snapshot 3.
            execute(
                """
                INSERT INTO hog_delete_file
                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot, end_snapshot,
                     path, file_format, delete_count, file_size_bytes)
                VALUES (:cid, 100, 1, 2, 2, 3, :p, 'puffin-dv', 5, 128)
                """,
                mapOf("cid" to cid, "p" to "$dataPath/dv1.puffin"),
            )
            execute(
                """
                INSERT INTO hog_delete_file
                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot, end_snapshot,
                     path, file_format, delete_count, file_size_bytes)
                VALUES (:cid, 101, 1, 2, 3, NULL, :p, 'puffin-dv', 12, 256)
                """,
                mapOf("cid" to cid, "p" to "$dataPath/dv2.puffin"),
            )
        }

        return SeededFixture(
            catalog = catalog,
            dataPath = dataPath,
            catalogId = cid,
            namespaceId = 1L,
            tableId = 1L,
            tableUuid = tableUuid,
            containment = containment,
            snap2Time = snap2Time,
            snap3Time = snap3Time,
        )
    }

    @Test
    fun `CatalogReader resolves time travel, nested columns, specs, layout, and snapshot pagination`() {
        val fx = seedFixture("rdr")
        val reader = MetadataDbCatalogReader(db)

        // Resolve head, explicit snapshot, and atTimestamp.
        assertThat(reader.resolveAt(fx.catalog).second).isEqualTo(3L)
        assertThat(reader.resolveAt(fx.catalog, snapshot = 2L).second).isEqualTo(2L)
        assertThat(reader.resolveAt(fx.catalog, atTimestamp = fx.snap2Time.plusSeconds(10)).second).isEqualTo(2L)

        // Mutually exclusive & out-of-range refusals.
        assertThatThrownBy { reader.resolveAt(fx.catalog, snapshot = 1L, atTimestamp = fx.snap2Time) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { reader.resolveAt(fx.catalog, snapshot = 99L) }
            .isInstanceOf(HoglakeException.Validation::class.java)

        // Nested column tree reconstruction.
        val cols = reader.loadColumnsAt(fx.catalog, fx.catalogId, fx.tableId, 3L)
        assertThat(cols.map { it.def.name }).containsExactly("id", "team_id", "ts", "meta")
        assertThat(cols[3].children.map { it.def.name }).containsExactly("tag")
        assertThat(cols[3].children[0].fieldId).isEqualTo(5L)

        // Partition spec, sort spec, and layout.
        val partSpec = reader.loadPartitionSpecAt(fx.catalog, fx.catalogId, fx.tableId, 3L)
        assertThat(partSpec?.specId).isEqualTo(1L)
        assertThat(partSpec?.fields?.map { it.transform }).containsExactly(Transform.IDENTITY, Transform.DAY)

        val sortSpec = reader.loadSortSpecAt(fx.catalog, fx.catalogId, fx.tableId, 3L)
        assertThat(sortSpec?.sortId).isEqualTo(1L)
        assertThat(sortSpec?.fields?.single()?.direction).isEqualTo(SortDirection.ASC)
        assertThat(sortSpec?.fields?.single()?.nullOrder).isEqualTo(NullOrder.NULLS_FIRST)

        assertThat(reader.loadLayoutAt(fx.catalog, fx.catalogId, fx.tableId, 3L)).isEqualTo(2L)

        // Snapshot pagination (forward & reverse, including snapshot 0 from bootstrap).
        val (fwd, fwdMore) = reader.listSnapshots(fx.catalog, after = 0L, limit = 2)
        assertThat(fwd.map { it.snapshotId }).containsExactly(1L, 2L)
        assertThat(fwdMore).isTrue()
        assertThat(fwd[0].changes).hasSize(1)
        assertThat(fwd[0].changes[0].kind).isEqualTo(ChangeKind.TABLE_CREATED)
        assertThat(fwd[0].changes[0].objectId).isEqualTo(1L)

        val (rev, revMore) = reader.listSnapshots(fx.catalog, limit = 2, before = 3L)
        assertThat(rev.map { it.snapshotId }).containsExactly(2L, 1L)
        assertThat(revMore).isTrue()
        val (revTail, revTailMore) = reader.listSnapshots(fx.catalog, limit = 2, before = 1L)
        assertThat(revTail.map { it.snapshotId }).containsExactly(0L)
        assertThat(revTailMore).isFalse()

        // Cannot combine non-zero after and before.
        assertThatThrownBy { reader.listSnapshots(fx.catalog, after = 1L, before = 3L) }
            .isInstanceOf(HoglakeException.Validation::class.java)
    }

    @Test
    fun `ScanService plans unpaged, time-traveled, narrowed-stats, split-offsets, and paged scans identically`() {
        val fx = seedFixture("scn")
        val fence = NamespaceFence(fx.namespaceId, fx.containment)
        val scan = MetadataDbScanService(db, pageLimits = ScanPageLimits.DEFAULT)

        // Head scan (snapshot 3): files 2, 3, 4; file 2 paired with DV 101; file 4 has null day partition value.
        val headPlan =
            scan.planScan(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L, 5L)),
                splitOffsets = true,
                namespaceFence = fence,
            )
        assertThat(headPlan.map { it.dataFile.dataFileId }).containsExactly(2L, 3L, 4L)
        val f2 = headPlan[0]
        assertThat(f2.deleteFile?.deleteFileId).isEqualTo(101L)
        assertThat(f2.deleteFile?.deleteCount).isEqualTo(12L)
        assertThat(f2.dataFile.partitionValues).containsExactly("42", "20713")
        assertThat(f2.dataFile.splitOffsets).containsExactly(4L, 1024L)
        assertThat(f2.dataFile.columnStats?.map { it.path }).containsExactly("id", "meta.tag")
        assertThat(f2.dataFile.columnStats?.get(0)?.stats?.lowerBound).isEqualTo(leLong(10L))

        // Pending file 3 carries no column stats.
        assertThat(headPlan[1].dataFile.statsState).isEqualTo(StatsState.PENDING)
        assertThat(headPlan[1].dataFile.columnStats).isNull()

        // File 4 carries explicit NULL partition value and narrowed stats (only field 1).
        assertThat(headPlan[2].dataFile.partitionValues).containsExactly("42", null)
        assertThat(headPlan[2].dataFile.columnStats?.map { it.fieldId }).containsExactly(1L)

        // Historical scan at snapshot 2: files 2 & 3, and file 2 paired with superseded DV 100!
        val snap2Plan = scan.planScan(fx.catalog, "analytics", "events", snapshot = 2L, namespaceFence = fence)
        assertThat(snap2Plan.map { it.dataFile.dataFileId }).containsExactly(2L, 3L)
        assertThat(snap2Plan[0].deleteFile?.deleteFileId).isEqualTo(100L)
        assertThat(snap2Plan[0].deleteFile?.deleteCount).isEqualTo(5L)

        // Per-file column stats endpoint matches scan stats.
        val perFile = scan.getFileColumnStats(fx.catalog, "analytics", "events", 2L, namespaceFence = fence)
        assertThat(perFile.map { it.path }).containsExactly("id", "meta.tag")

        // maxFiles cap enforced.
        assertThatThrownBy { scan.planScan(fx.catalog, "analytics", "events", maxFiles = 2, namespaceFence = fence) }
            .isInstanceOf(HoglakeException.Validation::class.java)

        // Paged scan walks the same files with token continuation and skips ended file 1 cleanly.
        val page1 =
            scan.planScanPage(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                snapshot = 3L,
                atTimestamp = null,
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L)),
                splitOffsets = true,
                paging = ScanPaging(pageSize = 2, token = null),
                namespaceFence = fence,
            )
        assertThat(page1.files.map { it.dataFile.dataFileId }).containsExactly(2L, 3L)
        assertThat(page1.nextPageToken).isNotNull()

        val page2 =
            scan.planScanPage(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                snapshot = 3L,
                atTimestamp = null,
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L)),
                splitOffsets = true,
                paging = ScanPaging(pageSize = null, token = ScanPageToken.parse(page1.nextPageToken!!)),
                namespaceFence = fence,
            )
        // Paged scan with tight inlineSplitOffsets exercises deferred split_offsets loading.
        val deferredScan = MetadataDbScanService(db, pageLimits = ScanPageLimits(inlineSplitOffsets = 1))
        val deferredPage =
            deferredScan.planScanPage(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                snapshot = 3L,
                atTimestamp = null,
                columnStats = null,
                splitOffsets = true,
                paging = ScanPaging(pageSize = 10, token = null),
                namespaceFence = fence,
            )
        assertThat(deferredPage.files.map { it.dataFile.splitOffsets })
            .containsExactly(listOf(4L, 1024L), null, listOf(4L, 2048L, 4096L))
    }

    @Test
    fun `PartitionLookupBackend probes normalized inverse index, paginates, and handles nulls identically`() {
        val fx = seedFixture("plk")
        val fence = NamespaceFence(fx.namespaceId, fx.containment)
        val lookup = MetadataDbPartitionLookupBackend(db, candidateLimit = 100)

        // Exact lookup on ('42', '20713') at head: files 2 & 3 (ended file 1 excluded from live match).
        val page1 =
            lookup.lookup(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                specId = 1L,
                values = listOf("42", "20713"),
                limit = 1,
                namespaceFence = fence,
            )
        assertThat(page1.snapshotId).isEqualTo(3L)
        assertThat(page1.files.map { it.dataFileId }).containsExactly(2L)
        assertThat(page1.nextCursor).isNotNull()
        assertThat(page1.aggregates.status).isEqualTo("exact")
        assertThat(page1.aggregates.totals?.fileCount).isEqualTo(2L)
        assertThat(page1.aggregates.totals?.physicalRows).isEqualTo(300L)
        assertThat(page1.aggregates.totals?.totalBytes).isEqualTo(5000L)
        assertThat(page1.aggregates.totals?.dvCount).isEqualTo(1L)
        assertThat(page1.aggregates.totals?.statsState?.provided).isEqualTo(1L)
        assertThat(page1.aggregates.totals?.statsState?.pending).isEqualTo(1L)

        // Continuation page returns file 3 with aggregates unavailable ('continuation').
        val page2 =
            lookup.lookup(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                specId = 1L,
                values = listOf("42", "20713"),
                limit = 1,
                cursor = page1.nextCursor,
                namespaceFence = fence,
            )
        assertThat(page2.files.map { it.dataFileId }).containsExactly(3L)
        assertThat(page2.nextCursor).isNull()
        assertThat(page2.aggregates.status).isEqualTo("unavailable")
        assertThat(page2.aggregates.reason).isEqualTo("continuation")

        // Explicit NULL partition value lookup matches file 4!
        val nullRes =
            lookup.lookup(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                specId = 1L,
                values = listOf("42", null),
                namespaceFence = fence,
            )
        assertThat(nullRes.files.map { it.dataFileId }).containsExactly(4L)
        assertThat(nullRes.aggregates.totals?.fileCount).isEqualTo(1L)

        // Wrong tuple arity refused.
        assertThatThrownBy {
            lookup.lookup(fx.catalog, "analytics", "events", specId = 1L, values = listOf("42"), namespaceFence = fence)
        }.isInstanceOf(HoglakeException.Validation::class.java)
    }

    @Test
    fun `PartitionsBackend computes actionable compaction debt and decoded partition listings identically`() {
        val fx = seedFixture("prt")
        val fence = NamespaceFence(fx.namespaceId, fx.containment)
        val partitions =
            MetadataDbPartitionsBackend(
                db = db,
                smallFileThresholdBytes = 10_000L,
                minInputFiles = 2,
                maxInputFiles = 10,
            )

        // Partition stats: ('42', '20713') has 2 small files (2000 + 3000 < 10_000) => debtScore = 2, dvCount = 1.
        // ('42', null) has 1 large file (50_000 >= 10_000) => debtScore = 0.
        val stats = partitions.partitionStats(fx.catalog, "analytics", "events", limit = 10, namespaceFence = fence)
        assertThat(stats.partitions).hasSize(2)
        assertThat(stats.staleSpecGroups).isEqualTo(0L)
        assertThat(stats.partitions[0].debtScore).isEqualTo(2L)
        assertThat(stats.partitions[0].dvCount).isEqualTo(1L)
        assertThat(stats.partitions[0].partitionValues.map { it.field to it.value })
            .containsExactly("team_id" to "42", "ts_day" to "20713")
        assertThat(stats.partitions[1].debtScore).isEqualTo(0L)

        // Partition listing with null filter (`1:`) selects ONLY the null-day group!
        val nullOnly =
            partitions.listPartitions(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                sort = PartitionListingService.SortColumn.DEBT,
                filters = listOf(PartitionListingService.Filter(keyIndex = 1, text = "")),
                namespaceFence = fence,
            )
        assertThat(nullOnly.partitions).hasSize(1)
        assertThat(nullOnly.partitions[0].values[1].raw).isNull()
        assertThat(nullOnly.spec?.specId).isEqualTo(1L)
        assertThat(nullOnly.spec?.fields?.map { it.field }).containsExactly("team_id", "ts_day")

        // Prefix filter on decoded day (`2026-09-17` for epoch day 20713) selects ONLY ('42', '20713')!
        val dayFiltered =
            partitions.listPartitions(
                catalog = fx.catalog,
                namespace = "analytics",
                table = "events",
                filters = listOf(PartitionListingService.Filter(keyIndex = 1, text = "2026-09")),
                namespaceFence = fence,
            )
        assertThat(dayFiltered.partitions).hasSize(1)
        assertThat(dayFiltered.partitions[0].fileCount).isEqualTo(2L)
        assertThat(dayFiltered.partitions[0].debtScore).isEqualTo(2L)
    }
}
