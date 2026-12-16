package com.posthog.hoglake.service

import com.posthog.hoglake.compaction.CompactionGrouping
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionListing
import com.posthog.hoglake.model.PartitionStatsReport
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.store.NamespaceFence
import java.util.UUID

/**
 * Shared live-manifest [PartitionStatsBackend] and [PartitionListingBackend]
 * backed by [MetadataDb] on the converged `hog_*` schema for single-tenant
 * backends (such as converged Hoglite).
 *
 * Multi-tenant PostgreSQL deployments keep [PartitionStatsService] and
 * [PartitionListingService] (backed by [MaintenanceSummarySampler]) so
 * dashboard reads never scan large manifests.
 */
class MetadataDbPartitionsBackend(
    private val db: MetadataDb,
    internal val smallFileThresholdBytes: Long,
    internal val minInputFiles: Int = CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    internal val maxInputFiles: Int = CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
    private val maxHeldBytes: Long = DEFAULT_MAX_HELD_BYTES,
) : PartitionStatsBackend, PartitionListingBackend {
    private val reader = MetadataDbCatalogReader(db)

    private class Group(
        val tableId: Long,
        val namespace: String,
        val table: String,
        val tableUuid: UUID,
        val specId: Long?,
        val values: List<String?>,
        val headSpecId: Long?,
    ) {
        var fileCount = 0L
            private set
        var totalBytes = 0L
            private set
        var smallFileBytes = 0L
            private set
        var recordCount = 0L
            private set
        var newestBeginSnapshot: Long? = null
            private set
        var dvCount = 0L
            private set
        private var smallSizes = LongArray(4)
        var smallFileCount = 0
            private set

        fun add(
            sizeBytes: Long,
            records: Long,
            beginSnapshot: Long,
            hasDv: Boolean,
            threshold: Long,
        ): Boolean {
            fileCount++
            totalBytes += sizeBytes
            recordCount += records
            newestBeginSnapshot = maxOf(newestBeginSnapshot ?: beginSnapshot, beginSnapshot)
            if (hasDv) dvCount++
            if (sizeBytes >= threshold) return false
            if (smallFileCount == smallSizes.size) smallSizes = smallSizes.copyOf(smallFileCount * 2)
            smallSizes[smallFileCount++] = sizeBytes
            smallFileBytes += sizeBytes
            return true
        }

        fun debt(
            threshold: Long,
            minFiles: Int,
            maxFiles: Int,
        ): Long {
            if (smallFileCount < minFiles) return 0L
            val packed =
                CompactionGrouping.of(threshold).groups(
                    smallSizes.asList().subList(0, smallFileCount),
                    minFiles,
                    maxFiles,
                ) { it }
            return packed.sumOf { it.size }.toLong()
        }
    }

    private data class GroupKey(
        val tableId: Long,
        val specId: Long?,
        val values: List<String?>,
    )

    private data class TableEntry(
        val tableId: Long,
        val namespace: String,
        val name: String,
        val tableUuid: UUID,
        val headSpecId: Long?,
    )

    override fun partitionStats(
        catalog: String,
        namespace: String?,
        table: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
    ): PartitionStatsReport {
        val cappedLimit = PartitionListingCodec.validateStatsParams(namespace, table, limit)
        return db.inOperation(catalog, "partition stats") {
            withHeadRetry(catalog) { cat, at ->
                val ns =
                    namespace?.let {
                        val found =
                            reader.findLiveNamespace(catalog, cat.catalogId, it)
                                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                        namespaceFence?.checkRead(found) {
                            HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                        }
                        found
                    }
                val resolvedTable =
                    if (ns != null && table != null) {
                        reader.findTableAt(catalog, cat.catalogId, ns.namespaceId, ns.name, table, at)
                            ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                    } else {
                        null
                    }

                val scope =
                    when {
                        resolvedTable != null -> "table '${ns!!.name}.${resolvedTable.name}'"
                        ns != null -> "namespace '${ns.name}'"
                        else -> "catalog '$catalog'"
                    }
                val groups =
                    collectGroups(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        namespaceId = ns?.namespaceId,
                        tableId = resolvedTable?.tableId,
                        at = at,
                        scope = scope,
                        maxGroups = null,
                    )

                val staleSpecGroups = groups.count { it.specId != it.headSpecId }.toLong()
                val scored =
                    groups
                        .map { g -> g to g.debt(smallFileThresholdBytes, minInputFiles, maxInputFiles) }
                        .sortedWith(STATS_ORDER)
                val top = scored.take(cappedLimit)
                val labels =
                    reader.partitionFieldLabels(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        tableIds = top.map { it.first.tableId }.distinct(),
                    ).mapValues { (_, fields) -> fields.map { it.name } }

                PartitionStatsReport(
                    partitions =
                        top.map { (g, debt) ->
                            val fieldNames = g.specId?.let { labels[g.tableId to it] }.orEmpty()
                            PartitionListingCodec.buildDebt(
                                namespace = g.namespace,
                                table = g.table,
                                tableUuid = g.tableUuid,
                                specId = g.specId,
                                values = g.values,
                                fieldNames = fieldNames,
                                fileCount = g.fileCount,
                                smallFileCount = g.smallFileCount.toLong(),
                                totalBytes = g.totalBytes,
                                smallFileBytes = g.smallFileBytes,
                                dvCount = g.dvCount,
                                debtScore = debt,
                            )
                        },
                    truncated = scored.size > cappedLimit,
                    staleSpecGroups = staleSpecGroups,
                    smallFileThresholdBytes = smallFileThresholdBytes,
                    sampledAt = null,
                )
            }
        }
    }

    override fun listPartitions(
        catalog: String,
        namespace: String,
        table: String,
        sort: PartitionListingService.SortColumn,
        desc: Boolean?,
        limit: Int,
        offset: Int,
        filters: List<PartitionListingService.Filter>,
        allowedTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
    ): PartitionListing {
        val cappedLimit = PartitionListingCodec.validateListingParams(limit, offset)
        val descending = desc ?: sort.descendingByDefault
        return db.inOperation(catalog, "partition listing") {
            withHeadRetry(catalog) { cat, at ->
                val (ns, resolved) =
                    reader.resolveTableAt(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        namespace = namespace,
                        table = table,
                        snapshot = at,
                        headRead = true,
                        namespaceFence = namespaceFence,
                    )
                if (allowedTableUuids != null && resolved.tableUuid.toString() !in allowedTableUuids) {
                    throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                }
                val liveSpec = reader.loadPartitionSpecAt(catalog, cat.catalogId, resolved.tableId, at)
                if (filters.isNotEmpty()) {
                    PartitionListingCodec.validateFilterKeys(
                        filters = filters,
                        arity = liveSpec?.fields?.size ?: 0,
                        tableLabel = "${ns.name}.${resolved.name}",
                    )
                }
                val groups =
                    collectGroups(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        namespaceId = ns.namespaceId,
                        tableId = resolved.tableId,
                        at = at,
                        scope = "table '${ns.name}.${resolved.name}'",
                        maxGroups = PartitionListingService.MAX_GROUPS.toInt(),
                    )
                val labels = reader.partitionFieldLabels(catalog, cat.catalogId, listOf(resolved.tableId))
                val fieldsBySpec =
                    labels.entries
                        .filter { (key, _) -> key.first == resolved.tableId }
                        .associate { (key, value) -> key.second to value }
                val specSummary =
                    liveSpec?.let { spec ->
                        PartitionListingCodec.summarizeSpec(spec, fieldsBySpec[spec.specId].orEmpty())
                    }
                val rawRows =
                    groups.map { g ->
                        PartitionListingCodec.RawGroup(
                            specId = g.specId,
                            values = g.values,
                            fileCount = g.fileCount,
                            smallFileCount = g.smallFileCount.toLong(),
                            totalBytes = g.totalBytes,
                            smallFileBytes = g.smallFileBytes,
                            dvCount = g.dvCount,
                            debtScore = g.debt(smallFileThresholdBytes, minInputFiles, maxInputFiles),
                            recordCount = g.recordCount,
                            newestBeginSnapshot = g.newestBeginSnapshot,
                        )
                    }
                PartitionListingCodec.assembleListing(
                    rows = rawRows,
                    fieldsBySpec = fieldsBySpec,
                    measured = true,
                    spec = specSummary,
                    sampledAt = null,
                    sampleStarted = null,
                    sampledSnapshotId = null,
                    tableUuid = resolved.tableUuid,
                    filters = filters,
                    sort = sort,
                    descending = descending,
                    offset = offset,
                    cappedLimit = cappedLimit,
                )
            }
        }
    }

    /**
     * Execute a multi-statement head read and verify the chosen head snapshot did
     * not expire during the walk. If expiry overtook `at`, retry from a fresh head
     * up to [HEAD_RETRY_ATTEMPTS] times before surfacing [HoglakeException.Expired].
     */
    private fun <T> withHeadRetry(
        catalog: String,
        block: (cat: MetadataDbCatalogReader.CatalogRow, at: Long) -> T,
    ): T {
        var attempt = 0
        while (true) {
            attempt++
            val cat = reader.requireCatalog(catalog)
            val at = cat.headSnapshotId
            val result = block(cat, at)
            val floor = reader.expiryFloor(catalog, cat.catalogId)
            if (at >= floor.earliestSnapshotId) return result
            if (attempt >= HEAD_RETRY_ATTEMPTS) {
                throw HoglakeException.Expired(
                    "snapshot $at expired while computing partition report (earliest retained snapshot is " +
                        "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) for catalog '${cat.name}'",
                )
            }
        }
    }

    private fun collectGroups(
        catalog: String,
        catalogId: Long,
        namespaceId: Long?,
        tableId: Long?,
        at: Long,
        scope: String,
        maxGroups: Int?,
    ): List<Group> {
        val tables = loadLiveTables(catalog, catalogId, namespaceId, tableId, at)
        if (tables.isEmpty()) return emptyList()
        val d = db.dialect
        val groups = LinkedHashMap<GroupKey, Group>()
        var heldBytes = 0L

        for (t in tables) {
            var afterRow = -1L
            var afterFileId = -1L
            while (true) {
                val fileRows =
                    db.query(
                        catalog,
                        """
                        SELECT f.row_id_start, f.data_file_id, f.spec_id, f.record_count, f.file_size_bytes,
                               f.begin_snapshot,
                               CASE WHEN EXISTS (
                                   SELECT 1 FROM hog_delete_file dv
                                    WHERE dv.catalog_id = f.catalog_id
                                      AND dv.data_file_id = f.data_file_id
                                      AND dv.begin_snapshot <= :at
                                      AND (dv.end_snapshot IS NULL OR :at < dv.end_snapshot)
                               ) THEN ${d.boolLit(true)} ELSE ${d.boolLit(false)} END AS has_dv
                          FROM hog_data_file f
                         WHERE f.catalog_id = :catalogId
                           AND f.table_id = :tableId
                           AND f.begin_snapshot <= :at
                           AND (f.end_snapshot IS NULL OR :at < f.end_snapshot)
                           AND (f.row_id_start, f.data_file_id) > (:afterRow, :afterFileId)
                         ORDER BY f.row_id_start ASC, f.data_file_id ASC
                         LIMIT :pageSize
                        """,
                        mapOf(
                            "catalogId" to catalogId,
                            "tableId" to t.tableId,
                            "at" to at,
                            "afterRow" to afterRow,
                            "afterFileId" to afterFileId,
                            "pageSize" to FILE_PAGE_SIZE,
                        ),
                    ).rows
                if (fileRows.isEmpty()) break

                val partitionedIds =
                    fileRows.mapNotNull { r ->
                        if (r.longOrNull("spec_id") != null) r.long("data_file_id") else null
                    }
                val partValuesByFile = reader.loadPartitionValues(catalog, catalogId, partitionedIds)

                for (r in fileRows) {
                    val fileId = r.long("data_file_id")
                    afterRow = r.long("row_id_start")
                    afterFileId = fileId
                    val specId = r.longOrNull("spec_id")
                    val values = if (specId == null) emptyList() else partValuesByFile[fileId].orEmpty()
                    val key = GroupKey(t.tableId, specId, values)
                    val group =
                        groups.getOrPut(key) {
                            if (maxGroups != null && groups.size >= maxGroups) {
                                throw HoglakeException.Validation(
                                    "$scope exceeds the maximum $maxGroups partition groups for partition listing",
                                )
                            }
                            heldBytes += GROUP_BASE_BYTES + values.sumOf { (it?.length ?: 0).toLong() + 16L }
                            if (heldBytes > maxHeldBytes) {
                                throw HoglakeException.Validation(
                                    "partition report for $scope exceeds the in-memory budget ($maxHeldBytes bytes)",
                                )
                            }
                            Group(
                                tableId = t.tableId,
                                namespace = t.namespace,
                                table = t.name,
                                tableUuid = t.tableUuid,
                                specId = specId,
                                values = values,
                                headSpecId = t.headSpecId,
                            )
                        }
                    val small =
                        group.add(
                            sizeBytes = r.long("file_size_bytes"),
                            records = r.long("record_count"),
                            beginSnapshot = r.long("begin_snapshot"),
                            hasDv = r.bool("has_dv"),
                            threshold = smallFileThresholdBytes,
                        )
                    if (small) {
                        heldBytes += 8L
                        if (heldBytes > maxHeldBytes) {
                            throw HoglakeException.Validation(
                                "partition report for $scope exceeds the in-memory budget ($maxHeldBytes bytes)",
                            )
                        }
                    }
                }
                if (fileRows.size < FILE_PAGE_SIZE) break
            }
        }
        return groups.values.toList()
    }

    private fun loadLiveTables(
        catalog: String,
        catalogId: Long,
        namespaceId: Long?,
        tableId: Long?,
        at: Long,
    ): List<TableEntry> {
        val d = db.dialect
        val out = mutableListOf<TableEntry>()
        var afterTableId = -1L
        while (true) {
            val predicates =
                mutableListOf(
                    "t.catalog_id = :catalogId",
                    "t.created_snapshot <= :at",
                    "(t.dropped_snapshot IS NULL OR :at < t.dropped_snapshot)",
                    "t.table_id > :afterTableId",
                )
            val params =
                mutableMapOf<String, Any?>(
                    "catalogId" to catalogId,
                    "at" to at,
                    "snapshot" to at,
                    "afterTableId" to afterTableId,
                    "pageSize" to TABLE_PAGE_SIZE,
                )
            if (namespaceId != null) {
                predicates += "tv.namespace_id = :nsId"
                params["nsId"] = namespaceId
            }
            if (tableId != null) {
                predicates += "t.table_id = :tableId"
                params["tableId"] = tableId
            }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT t.table_id, ns.name AS namespace, tv.name, t.table_uuid,
                           (SELECT s.spec_id FROM hog_partition_spec s
                             WHERE s.catalog_id = t.catalog_id
                               AND s.table_id = t.table_id
                               AND s.begin_snapshot <= :at
                               AND (s.end_snapshot IS NULL OR :at < s.end_snapshot)
                             ORDER BY s.spec_id DESC LIMIT 1) AS head_spec_id
                      FROM hog_table t
                      JOIN hog_table_version tv
                        ON tv.catalog_id = t.catalog_id
                       AND tv.table_id = t.table_id
                       AND tv.begin_snapshot <= :at
                       AND (tv.end_snapshot IS NULL OR :at < tv.end_snapshot)
                      JOIN hog_namespace ns
                        ON ns.catalog_id = tv.catalog_id
                       AND ns.namespace_id = tv.namespace_id
                       AND ${MetadataDbCatalogReader.namespaceVisibleAtPredicate(d, "ns")}
                     WHERE ${predicates.joinToString(" AND ")}
                     ORDER BY t.table_id ASC
                     LIMIT :pageSize
                    """,
                    params,
                ).rows
            if (rows.isEmpty()) break
            for (r in rows) {
                val id = r.long("table_id")
                afterTableId = id
                out +=
                    TableEntry(
                        tableId = id,
                        namespace = r.string("namespace"),
                        name = r.string("name"),
                        tableUuid = r.uuid("table_uuid"),
                        headSpecId = r.longOrNull("head_spec_id"),
                    )
            }
            if (rows.size < TABLE_PAGE_SIZE || tableId != null) break
        }
        return out
    }

    private companion object {
        private const val TABLE_PAGE_SIZE: Int = 200
        private const val FILE_PAGE_SIZE: Int = 500
        private const val GROUP_BASE_BYTES: Long = 160L
        private const val DEFAULT_MAX_HELD_BYTES: Long = 32L * 1024L * 1024L
        private const val HEAD_RETRY_ATTEMPTS: Int = 3

        private val VALUE_TUPLE_ORDER: Comparator<List<String?>> =
            Comparator { a, b ->
                val minLen = minOf(a.size, b.size)
                for (i in 0 until minLen) {
                    val va = a[i]
                    val vb = b[i]
                    val cmp =
                        when {
                            va == null && vb == null -> 0
                            va == null -> 1 // nullsLast
                            vb == null -> -1
                            else -> va.compareTo(vb)
                        }
                    if (cmp != 0) return@Comparator cmp
                }
                a.size.compareTo(b.size)
            }

        private val STATS_ORDER: Comparator<Pair<Group, Long>> =
            compareByDescending<Pair<Group, Long>> { it.second }
                .thenByDescending { it.first.smallFileBytes }
                .thenBy { it.first.namespace }
                .thenBy { it.first.table }
                .thenBy(nullsLast()) { it.first.specId }
                .thenBy(VALUE_TUPLE_ORDER) { it.first.values }
    }
}
