package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.FileColumnStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.store.NamespaceFence
import java.time.Instant
import java.util.UUID

/**
 * Shared scan planner (`planScan`, `planScanPage`, and per-file stats reads)
 * backed by [MetadataDb] on the converged `hog_*` schema.
 *
 * Uses normalized `hog_file_column_stats` and `hog_file_partition_value` tables
 * directly so PostgreSQL and converged SQLite execute identical SQL with zero
 * JSON-blob extraction workarounds.
 */
class MetadataDbScanService(
    private val db: MetadataDb,
    private val pageLimits: ScanPageLimits = ScanPageLimits.DEFAULT,
    private val unpagedMaxFiles: Long = 0,
    private val scopeKey: (catalog: String, catalogId: Long) -> Long = { _, id -> id },
    private val filterTrustedPair: (catalog: String, dataPath: String, file: ScanFile) -> Boolean = { _, _, _ -> true },
) {
    private val reader = MetadataDbCatalogReader(db)

    fun planScan(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        columnStats: ScanService.ColumnStatsRequest? = null,
        splitOffsets: Boolean = false,
        validateFiles: ((List<ScanFile>) -> Unit)? = null,
        pageable: Boolean = true,
        expectedTableUuid: UUID? = null,
        maxFiles: Int? = null,
        maxBytes: Long? = null,
        namespaceFence: NamespaceFence? = null,
    ): List<ScanFile> =
        db.inOperation(catalog, "plan scan") {
            val (cat, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val pinned = snapshot != null || atTimestamp != null
            try {
                val (_, resolved) =
                    reader.resolveTableAt(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        namespace = namespace,
                        table = table,
                        snapshot = at,
                        headRead = !pinned,
                        namespaceFence = namespaceFence,
                    )
                if (expectedTableUuid != null && resolved.tableUuid != expectedTableUuid) {
                    throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                }
                val effectiveMaxFiles =
                    listOfNotNull(unpagedMaxFiles.takeIf { it > 0 }, maxFiles?.toLong()).minOrNull() ?: 0L

                val files = mutableListOf<ScanFile>()
                var estimatedBytes = 0L
                var afterRow = -1L
                var afterId = -1L
                while (true) {
                    val remaining =
                        if (effectiveMaxFiles > 0) {
                            minOf(FILE_PAGE_SIZE.toLong(), effectiveMaxFiles + 1L - files.size).toInt()
                        } else {
                            FILE_PAGE_SIZE
                        }
                    if (remaining <= 0) break
                    val page =
                        loadVisibleFilePage(
                            catalog = catalog,
                            catalogId = cat.catalogId,
                            tableId = resolved.tableId,
                            snapshot = at,
                            afterRow = afterRow,
                            afterId = afterId,
                            limit = remaining,
                            splitOffsets = splitOffsets,
                        )
                    if (page.isEmpty()) break
                    for (sf in page) {
                        if (!filterTrustedPair(catalog, cat.dataPath, sf)) continue
                        if (maxBytes != null) {
                            estimatedBytes += sf.dataFile.path.length.toLong() +
                                (sf.deleteFile?.path?.length?.toLong() ?: 0L) + 256L
                            if (estimatedBytes > maxBytes) {
                                throw HoglakeException.Validation("scan plan exceeds maximum $maxBytes bytes")
                            }
                        }
                        files += sf
                    }
                    val last = page.last().dataFile
                    afterRow = last.rowIdStart
                    afterId = last.dataFileId
                    if (page.size < remaining) break
                }

                validateFiles?.invoke(files)
                if (effectiveMaxFiles > 0 && files.size > effectiveMaxFiles) {
                    throw HoglakeException.Validation(
                        "scan plan exceeds maximum $effectiveMaxFiles files for an unpaged scan " +
                            "(HOGLAKE_SCAN_UNPAGED_MAX_FILES); plan it page by page with GET .../scan/pages, " +
                            "or, for a caller that cannot page (a read session), raise the cap",
                    )
                }
                if (columnStats == null) {
                    files
                } else {
                    attachColumnStats(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        tableId = resolved.tableId,
                        snapshot = at,
                        files = files,
                        request = columnStats,
                        pageable = pageable,
                    )
                }
            } finally {
                val floor = reader.expiryFloor(catalog, cat.catalogId)
                if (at < floor.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "snapshot $at expired while planning scan (earliest retained snapshot is " +
                            "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) for catalog '${cat.name}'",
                    )
                }
            }
        }

    fun planScanPage(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        partitionFilter: Map<Int, String> = emptyMap(),
        minBeginSnapshot: Long? = null,
        namespaceFence: NamespaceFence? = null,
    ): ScanPage =
        db.inOperation(catalog, "plan scan page") {
            val (cat, at) = paging.resolving { reader.resolveAt(catalog, snapshot, atTimestamp) }
            val pinned = snapshot != null || atTimestamp != null
            try {
                val (ns, resolved) =
                    reader.resolveTableAt(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        namespace = namespace,
                        table = table,
                        snapshot = at,
                        headRead = !pinned,
                        namespaceFence = namespaceFence,
                    )
                val pageSize = paging.requestedPageSize(pageLimits)
                val order = ScanPageToken.orderFor(partitionFilter, minBeginSnapshot)
                val scope =
                    ScanPageToken.scopeOf(
                        scopeKey(catalog, cat.catalogId),
                        resolved.tableId,
                        resolved.tableUuid,
                        at,
                        pageSize,
                        columnStats,
                        splitOffsets,
                        partitionFilter,
                        minBeginSnapshot,
                        order,
                    )
                paging.requireScope(scope, order)
                if (partitionFilter.isNotEmpty()) {
                    val arity =
                        reader.loadPartitionSpecAt(catalog, cat.catalogId, resolved.tableId, at)?.fields?.size ?: 0
                    val bad = partitionFilter.keys.firstOrNull { it < 0 || it >= arity }
                    if (bad != null) {
                        throw HoglakeException.Validation(
                            "partition key_index $bad is out of range for table " +
                                "'${ns.name}.${resolved.name}' ($arity partition keys)",
                        )
                    }
                }

                val byFieldId =
                    columnStats?.let {
                        columnsByFieldId(reader.loadColumnsAt(catalog, cat.catalogId, resolved.tableId, at))
                    }
                val leafIds = byFieldId?.filterValues { (_, col) -> col.children.isEmpty() }?.keys.orEmpty()
                val limit = pageLimits.effectivePageSize(pageSize, columnStats, leafIds)
                val wanted = columnStats?.let { it.fieldIds?.intersect(leafIds) ?: leafIds }
                val budget = ScanPageBudget(pageLimits.pageTargetBytes)

                val accepted = mutableListOf<ScanFile>()
                var lastPrimary =
                    when (order) {
                        ScanPageToken.Order.ROW_ID -> paging.token?.afterRow ?: -1L
                        ScanPageToken.Order.BEGIN_SNAPSHOT -> paging.token?.afterRow ?: (minBeginSnapshot!! - 1L)
                        ScanPageToken.Order.FILE_ID -> -1L
                    }
                var lastFileId = paging.token?.afterId ?: -1L
                var consumedAny = false
                var skipLeft = pageLimits.skipAllowance.toLong()
                var chunk = minOf(limit, pageLimits.readBackChunk)
                var more = true

                walk@ while (true) {
                    val chunkLimit = minOf(chunk, limit - accepted.size)
                    val examine = (chunkLimit + minOf(skipLeft, pageLimits.readBackChunk.toLong())).toInt()
                    val (keyRows, windowHasMore) =
                        when (order) {
                            ScanPageToken.Order.ROW_ID -> {
                                val rows =
                                    loadKeyWindow(
                                        catalog = catalog,
                                        catalogId = cat.catalogId,
                                        tableId = resolved.tableId,
                                        snapshot = at,
                                        afterRow = lastPrimary,
                                        afterId = lastFileId,
                                        examine = examine,
                                    )
                                rows to (rows.size >= examine)
                            }
                            ScanPageToken.Order.BEGIN_SNAPSHOT -> {
                                val rows =
                                    loadKeyWindowByBeginSnapshot(
                                        catalog = catalog,
                                        catalogId = cat.catalogId,
                                        tableId = resolved.tableId,
                                        snapshot = at,
                                        minBeginSnapshot = checkNotNull(minBeginSnapshot),
                                        afterSnap = lastPrimary,
                                        afterId = lastFileId,
                                        examine = examine,
                                    )
                                rows to (rows.size >= examine)
                            }
                            ScanPageToken.Order.FILE_ID ->
                                loadKeyWindowByPartition(
                                    catalog = catalog,
                                    catalogId = cat.catalogId,
                                    tableId = resolved.tableId,
                                    snapshot = at,
                                    partitionFilter = partitionFilter,
                                    minBeginSnapshot = minBeginSnapshot,
                                    afterId = lastFileId,
                                    examine = examine,
                                )
                        }
                    val visibleIds = keyRows.filter { it.visible }.take(chunkLimit).map { it.dataFileId }
                    val inlineSplitCap =
                        if (splitOffsets && visibleIds.isNotEmpty()) {
                            minOf(
                                pageLimits.inlineSplitOffsets.toLong(),
                                maxOf(1L, pageLimits.pageTargetBytes / 20L / visibleIds.size.toLong()),
                            ).toInt()
                        } else {
                            0
                        }
                    val hydratedById =
                        if (visibleIds.isEmpty()) {
                            emptyMap()
                        } else {
                            val base =
                                loadFilesByIds(
                                    catalog = catalog,
                                    catalogId = cat.catalogId,
                                    snapshot = at,
                                    fileIds = visibleIds,
                                    splitOffsets = splitOffsets,
                                    inlineSplitCap = inlineSplitCap,
                                )
                            val withStats =
                                if (byFieldId != null && wanted != null) {
                                    val statsAttached =
                                        attachResolvedStats(
                                            catalog,
                                            cat.catalogId,
                                            base.map { it.file },
                                            wanted,
                                            byFieldId,
                                        )
                                    base.zip(statsAttached) { entry, sf -> entry.copy(file = sf) }
                                } else {
                                    base
                                }
                            withStats.associateBy { it.file.dataFile.dataFileId }
                        }

                    var readOn = false
                    for (kr in keyRows) {
                        if (kr.visible) {
                            if (accepted.size == limit) break@walk
                            val entry = hydratedById[kr.dataFileId]
                            if (entry == null) {
                                readOn = true
                                break
                            }
                            if (filterTrustedPair(catalog, cat.dataPath, entry.file)) {
                                val deferredSplitBytes =
                                    if (entry.deferredSplitCount > 0) 20L * entry.deferredSplitCount else 0L
                                val estimated = ScanPageBudget.estimate(entry.file) + deferredSplitBytes
                                if (!budget.tryAdd(estimated)) break@walk
                                val finalized =
                                    if (entry.deferredSplitCount > 0) {
                                        val offsets = loadSplitOffsets(catalog, cat.catalogId, kr.dataFileId)
                                        entry.file.copy(dataFile = entry.file.dataFile.copy(splitOffsets = offsets))
                                    } else {
                                        entry.file
                                    }
                                accepted += finalized
                            } else {
                                skipLeft--
                            }
                        } else {
                            skipLeft--
                        }
                        lastPrimary = kr.cursorKey
                        lastFileId = kr.dataFileId
                        consumedAny = true
                    }
                    if (!readOn && !windowHasMore) {
                        more = false
                        break
                    }
                    if (skipLeft < 0 || accepted.size == limit) break
                    chunk = minOf(2L * chunk, limit.toLong()).toInt()
                }

                val nextToken =
                    if (more && consumedAny) {
                        ScanPageToken(
                            snapshot = at,
                            afterRow = if (order == ScanPageToken.Order.FILE_ID) -1L else lastPrimary,
                            afterId = lastFileId,
                            pageSize = pageSize,
                            scope = scope,
                            order = order,
                        ).encode()
                    } else {
                        null
                    }
                ScanPage(
                    snapshotId = at,
                    tableUuid = resolved.tableUuid,
                    files = accepted,
                    nextPageToken = nextToken,
                )
            } finally {
                val floor = reader.expiryFloor(catalog, cat.catalogId)
                if (at < floor.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "snapshot $at expired while the scan was paged (earliest retained snapshot is " +
                            "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) for catalog '${cat.name}'; " +
                            "plan again from the first page",
                    )
                }
            }
        }

    fun getFileColumnStats(
        catalog: String,
        namespace: String,
        table: String,
        dataFileId: Long,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): List<FileColumnStats> =
        db.inOperation(catalog, "file column stats") {
            val (cat, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val pinned = snapshot != null || atTimestamp != null
            try {
                val (_, resolved) =
                    reader.resolveTableAt(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        namespace = namespace,
                        table = table,
                        snapshot = at,
                        headRead = !pinned,
                        namespaceFence = namespaceFence,
                    )
                val fileRow =
                    db.query(
                        catalog,
                        """
                        SELECT stats_state
                          FROM hog_data_file
                         WHERE catalog_id = :catalogId
                           AND table_id = :tableId
                           AND data_file_id = :fileId
                           AND begin_snapshot <= :at
                           AND (end_snapshot IS NULL OR :at < end_snapshot)
                        """,
                        mapOf(
                            "catalogId" to cat.catalogId,
                            "tableId" to resolved.tableId,
                            "fileId" to dataFileId,
                            "at" to at,
                        ),
                    ).firstRow() ?: throw HoglakeException.NotFound("data file $dataFileId in '$namespace.$table'")
                if (StatsState.fromWire(fileRow.string("stats_state")) != StatsState.PROVIDED) {
                    return@inOperation emptyList()
                }
                val byFieldId = columnsByFieldId(reader.loadColumnsAt(catalog, cat.catalogId, resolved.tableId, at))
                val stats = loadStatsForFiles(catalog, cat.catalogId, listOf(dataFileId), fieldIds = null)
                resolveColumnStats(stats[dataFileId].orEmpty(), byFieldId)
            } finally {
                val floor = reader.expiryFloor(catalog, cat.catalogId)
                if (at < floor.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "snapshot $at expired while reading file column stats (earliest retained snapshot is " +
                            "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) for catalog '${cat.name}'",
                    )
                }
            }
        }

    private data class KeyRow(
        val cursorKey: Long,
        val dataFileId: Long,
        val visible: Boolean,
    )

    private fun loadKeyWindow(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        afterRow: Long,
        afterId: Long,
        examine: Int,
    ): List<KeyRow> {
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT row_id_start, data_file_id,
                   CASE WHEN begin_snapshot <= :snapshot
                             AND (end_snapshot IS NULL OR :snapshot < end_snapshot)
                        THEN ${d.boolLit(true)} ELSE ${d.boolLit(false)} END AS visible
              FROM hog_data_file
             WHERE catalog_id = :catalogId
               AND table_id = :tableId
               AND (row_id_start, data_file_id) > (:afterRow, :afterId)
             ORDER BY row_id_start ASC, data_file_id ASC
             LIMIT :examine
            """,
            mapOf(
                "catalogId" to catalogId,
                "tableId" to tableId,
                "snapshot" to snapshot,
                "afterRow" to afterRow,
                "afterId" to afterId,
                "examine" to examine,
            ),
        ).rows.map { r ->
            KeyRow(
                cursorKey = r.long("row_id_start"),
                dataFileId = r.long("data_file_id"),
                visible = r.bool("visible"),
            )
        }
    }

    private fun loadKeyWindowByBeginSnapshot(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        minBeginSnapshot: Long,
        afterSnap: Long,
        afterId: Long,
        examine: Int,
    ): List<KeyRow> {
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT begin_snapshot, data_file_id,
                   CASE WHEN begin_snapshot <= :snapshot
                             AND (end_snapshot IS NULL OR :snapshot < end_snapshot)
                        THEN ${d.boolLit(true)} ELSE ${d.boolLit(false)} END AS visible
              FROM hog_data_file
             WHERE catalog_id = :catalogId
               AND table_id = :tableId
               AND begin_snapshot >= :startSnapshot
               AND begin_snapshot <= :snapshot
               AND (begin_snapshot > :afterSnap
                    OR (begin_snapshot = :afterSnap AND data_file_id > :afterId))
             ORDER BY begin_snapshot ASC, data_file_id ASC
             LIMIT :examine
            """,
            mapOf(
                "catalogId" to catalogId,
                "tableId" to tableId,
                "snapshot" to snapshot,
                "startSnapshot" to maxOf(minBeginSnapshot, afterSnap),
                "afterSnap" to afterSnap,
                "afterId" to afterId,
                "examine" to examine,
            ),
        ).rows.map { r ->
            KeyRow(
                cursorKey = r.long("begin_snapshot"),
                dataFileId = r.long("data_file_id"),
                visible = r.bool("visible"),
            )
        }
    }

    private fun loadKeyWindowByPartition(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        partitionFilter: Map<Int, String>,
        minBeginSnapshot: Long?,
        afterId: Long,
        examine: Int,
    ): Pair<List<KeyRow>, Boolean> {
        val sortedEntries = partitionFilter.entries.sortedBy { it.key }
        val probeLimit = examine + 1
        val probeResults =
            db.readBatch(catalog) {
                for ((keyIdx, value) in sortedEntries) {
                    query(
                        """
                        SELECT data_file_id
                          FROM hog_file_partition_value
                         WHERE catalog_id = :catalogId
                           AND key_index = :keyIdx
                           AND value = :val
                           AND data_file_id > :afterId
                         ORDER BY value ASC, data_file_id ASC
                         LIMIT :probeLimit
                        """,
                        mapOf(
                            "catalogId" to catalogId,
                            "keyIdx" to keyIdx,
                            "val" to value,
                            "afterId" to afterId,
                            "probeLimit" to probeLimit,
                        ),
                    )
                }
            }
        val candidatesByKey =
            sortedEntries.indices.map { i ->
                sortedEntries[i].key to probeResults[i].rows.map { it.long("data_file_id") }
            }
        // Smallest candidate count, widest covered data_file_id tiebreak, lowest key_index tiebreak.
        val (_, pivotIds) =
            candidatesByKey.minWith(
                compareBy<Pair<Int, List<Long>>> { it.second.size }
                    .thenByDescending { it.second.lastOrNull() ?: -1L }
                    .thenBy { it.first },
            )
        val hasMore = pivotIds.size > examine
        val windowIds = pivotIds.take(examine)
        if (windowIds.isEmpty()) return emptyList<KeyRow>() to false

        val matchedIds = HashSet<Long>(windowIds.size)
        val minSnapClause = if (minBeginSnapshot != null) " AND df.begin_snapshot >= :minBeginSnapshot" else ""
        val extraPartitionClause =
            if (sortedEntries.size > 1) {
                sortedEntries.indices.joinToString("") { i ->
                    "\n AND EXISTS (" +
                        "SELECT 1 FROM hog_file_partition_value pv$i " +
                        "WHERE pv$i.catalog_id = df.catalog_id " +
                        "AND pv$i.data_file_id = df.data_file_id " +
                        "AND pv$i.key_index = :pk$i " +
                        "AND pv$i.value = :pv$i)"
                }
            } else {
                ""
            }
        for (chunk in windowIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val placeholders = chunk.indices.joinToString(", ") { ":id$it" }
            val params =
                buildMap<String, Any?> {
                    put("catalogId", catalogId)
                    put("tableId", tableId)
                    put("snapshot", snapshot)
                    if (minBeginSnapshot != null) put("minBeginSnapshot", minBeginSnapshot)
                    chunk.forEachIndexed { i, id -> put("id$i", id) }
                    if (sortedEntries.size > 1) {
                        sortedEntries.forEachIndexed { i, (k, v) ->
                            put("pk$i", k)
                            put("pv$i", v)
                        }
                    }
                }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT df.data_file_id
                      FROM hog_data_file df
                     WHERE df.catalog_id = :catalogId
                       AND df.table_id = :tableId
                       AND df.data_file_id IN ($placeholders)
                       AND df.begin_snapshot <= :snapshot
                       AND (df.end_snapshot IS NULL OR :snapshot < df.end_snapshot)$minSnapClause$extraPartitionClause
                    """,
                    params,
                ).rows
            for (r in rows) matchedIds += r.long("data_file_id")
        }
        return windowIds.map { id ->
            KeyRow(cursorKey = -1L, dataFileId = id, visible = id in matchedIds)
        } to hasMore
    }

    private fun loadVisibleFilePage(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        afterRow: Long,
        afterId: Long,
        limit: Int,
        splitOffsets: Boolean,
    ): List<ScanFile> {
        val splitCol = if (splitOffsets) "df.split_offsets" else "NULL AS split_offsets"
        val rows =
            db.query(
                catalog,
                """
                SELECT df.data_file_id, df.table_id, df.path, df.file_format,
                       df.record_count, df.file_size_bytes, df.footer_size,
                       df.row_id_start, df.stats_state, df.begin_snapshot, df.spec_id,
                       df.explicit_row_ids, $splitCol,
                       dv.delete_file_id AS dv_id, dv.path AS dv_path,
                       dv.file_format AS dv_format, dv.delete_count AS dv_delete_count,
                       dv.file_size_bytes AS dv_file_size_bytes,
                       dv.begin_snapshot AS dv_begin_snapshot
                  FROM hog_data_file df
                  LEFT JOIN hog_delete_file dv
                    ON dv.catalog_id = df.catalog_id
                   AND dv.data_file_id = df.data_file_id
                   AND dv.begin_snapshot <= :snapshot
                   AND (dv.end_snapshot IS NULL OR :snapshot < dv.end_snapshot)
                 WHERE df.catalog_id = :catalogId
                   AND df.table_id = :tableId
                   AND df.begin_snapshot <= :snapshot
                   AND (df.end_snapshot IS NULL OR :snapshot < df.end_snapshot)
                   AND (df.row_id_start, df.data_file_id) > (:afterRow, :afterId)
                 ORDER BY df.row_id_start ASC, df.data_file_id ASC
                 LIMIT :limit
                """,
                mapOf(
                    "catalogId" to catalogId,
                    "tableId" to tableId,
                    "snapshot" to snapshot,
                    "afterRow" to afterRow,
                    "afterId" to afterId,
                    "limit" to limit,
                ),
            ).rows
        return hydrateScanFiles(catalog, catalogId, rows, splitOffsets)
    }

    private data class HydratedPageFile(
        val file: ScanFile,
        val deferredSplitCount: Int,
    )

    private fun loadFilesByIds(
        catalog: String,
        catalogId: Long,
        snapshot: Long,
        fileIds: List<Long>,
        splitOffsets: Boolean,
        inlineSplitCap: Int,
    ): List<HydratedPageFile> {
        val d = db.dialect
        val splitSelect =
            if (splitOffsets) {
                val lenExpr = d.longListLength("df.split_offsets")
                "CASE WHEN $lenExpr <= :inlineSplitCap THEN df.split_offsets ELSE NULL END AS split_offsets, " +
                    "$lenExpr AS split_offsets_count"
            } else {
                "NULL AS split_offsets, 0 AS split_offsets_count"
            }
        val rawRows = mutableListOf<com.posthog.hoglake.db.MetadataRow>()
        for (chunk in fileIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 3) {
                    put("catalogId", catalogId)
                    put("snapshot", snapshot)
                    if (splitOffsets) put("inlineSplitCap", inlineSplitCap)
                    chunk.forEachIndexed { i, id -> put("id$i", id) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":id$it" }
            rawRows +=
                db.query(
                    catalog,
                    """
                    SELECT df.data_file_id, df.table_id, df.path, df.file_format,
                           df.record_count, df.file_size_bytes, df.footer_size,
                           df.row_id_start, df.stats_state, df.begin_snapshot, df.spec_id,
                           df.explicit_row_ids, $splitSelect,
                           dv.delete_file_id AS dv_id, dv.path AS dv_path,
                           dv.file_format AS dv_format, dv.delete_count AS dv_delete_count,
                           dv.file_size_bytes AS dv_file_size_bytes,
                           dv.begin_snapshot AS dv_begin_snapshot
                      FROM hog_data_file df
                      LEFT JOIN hog_delete_file dv
                        ON dv.catalog_id = df.catalog_id
                       AND dv.data_file_id = df.data_file_id
                       AND dv.begin_snapshot <= :snapshot
                       AND (dv.end_snapshot IS NULL OR :snapshot < dv.end_snapshot)
                     WHERE df.catalog_id = :catalogId
                       AND df.data_file_id IN ($placeholders)
                     ORDER BY df.row_id_start ASC, df.data_file_id ASC
                    """,
                    params,
                ).rows
        }
        val files = hydrateScanFiles(catalog, catalogId, rawRows, splitOffsets)
        return rawRows.zip(files) { row, sf ->
            val count = row.int("split_offsets_count")
            val deferred = if (splitOffsets && count > inlineSplitCap) count else 0
            HydratedPageFile(file = sf, deferredSplitCount = deferred)
        }
    }

    private fun loadSplitOffsets(
        catalog: String,
        catalogId: Long,
        dataFileId: Long,
    ): List<Long>? =
        db.query(
            catalog,
            """
            SELECT split_offsets
              FROM hog_data_file
             WHERE catalog_id = :catalogId AND data_file_id = :fileId
            """,
            mapOf("catalogId" to catalogId, "fileId" to dataFileId),
        ).firstRow()?.longListOrNull("split_offsets")

    private fun hydrateScanFiles(
        catalog: String,
        catalogId: Long,
        rows: List<com.posthog.hoglake.db.MetadataRow>,
        splitOffsets: Boolean,
    ): List<ScanFile> {
        if (rows.isEmpty()) return emptyList()
        val partitionedIds =
            rows.mapNotNull { r ->
                if (r.longOrNull("spec_id") != null) r.long("data_file_id") else null
            }
        val partValues = reader.loadPartitionValues(catalog, catalogId, partitionedIds)
        return rows.map { r ->
            val fileId = r.long("data_file_id")
            val specId = r.longOrNull("spec_id")
            val dataFile =
                DataFile(
                    dataFileId = fileId,
                    tableId = r.long("table_id"),
                    path = r.string("path"),
                    fileFormat = r.string("file_format"),
                    recordCount = r.long("record_count"),
                    fileSizeBytes = r.long("file_size_bytes"),
                    footerSize = r.longOrNull("footer_size"),
                    rowIdStart = r.long("row_id_start"),
                    statsState = StatsState.fromWire(r.string("stats_state")),
                    beginSnapshot = r.long("begin_snapshot"),
                    specId = specId,
                    partitionValues = if (specId == null) null else partValues[fileId].orEmpty(),
                    explicitRowIds = r.bool("explicit_row_ids"),
                    splitOffsets = if (splitOffsets) r.longListOrNull("split_offsets") else null,
                )
            val dvId = r.longOrNull("dv_id")
            val deleteFile =
                dvId?.let {
                    DeleteFile(
                        deleteFileId = it,
                        dataFileId = fileId,
                        path = r.string("dv_path"),
                        fileFormat = r.string("dv_format"),
                        deleteCount = r.long("dv_delete_count"),
                        fileSizeBytes = r.long("dv_file_size_bytes"),
                        beginSnapshot = r.long("dv_begin_snapshot"),
                    )
                }
            ScanFile(dataFile, deleteFile)
        }
    }

    private fun attachColumnStats(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        files: List<ScanFile>,
        request: ScanService.ColumnStatsRequest,
        pageable: Boolean,
    ): List<ScanFile> {
        val providedCount = files.count { it.dataFile.statsState == StatsState.PROVIDED }.toLong()
        if (providedCount == 0L) return files
        val byFieldId = columnsByFieldId(reader.loadColumnsAt(catalog, catalogId, tableId, snapshot))
        val leafFieldIds = byFieldId.filterValues { (_, col) -> col.children.isEmpty() }.keys
        enforceScanColumnStatsEntryCap(providedCount, leafFieldIds, request, pageable = pageable)
        val wanted = request.fieldIds?.intersect(leafFieldIds) ?: leafFieldIds
        return attachResolvedStats(catalog, catalogId, files, wanted, byFieldId)
    }

    private fun attachResolvedStats(
        catalog: String,
        catalogId: Long,
        files: List<ScanFile>,
        wantedFieldIds: Set<Long>,
        byFieldId: Map<Long, Pair<String, Column>>,
    ): List<ScanFile> {
        val providedIds =
            files.filter { it.dataFile.statsState == StatsState.PROVIDED }.map { it.dataFile.dataFileId }
        if (providedIds.isEmpty()) return files
        if (wantedFieldIds.isEmpty()) {
            return files.map { sf ->
                if (sf.dataFile.statsState != StatsState.PROVIDED) {
                    sf
                } else {
                    sf.copy(dataFile = sf.dataFile.copy(columnStats = emptyList()))
                }
            }
        }
        val statsByFile = loadStatsForFiles(catalog, catalogId, providedIds, wantedFieldIds)
        return files.map { sf ->
            if (sf.dataFile.statsState != StatsState.PROVIDED) return@map sf
            val resolved = resolveColumnStats(statsByFile[sf.dataFile.dataFileId].orEmpty(), byFieldId)
            sf.copy(dataFile = sf.dataFile.copy(columnStats = resolved))
        }
    }

    private fun loadStatsForFiles(
        catalog: String,
        catalogId: Long,
        fileIds: List<Long>,
        fieldIds: Set<Long>?,
    ): Map<Long, List<ColumnStats>> {
        if (fileIds.isEmpty()) return emptyMap()
        val out = mutableMapOf<Long, MutableList<ColumnStats>>()
        val fieldChunks = fieldIds?.toList()?.sorted()?.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE) ?: listOf(null)
        for (fChunk in fileIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            for (colChunk in fieldChunks) {
                val params =
                    buildMap<String, Any?> {
                        put("catalogId", catalogId)
                        fChunk.forEachIndexed { i, id -> put("f$i", id) }
                        colChunk?.forEachIndexed { i, cid -> put("c$i", cid) }
                    }
                val filePlaceholders = fChunk.indices.joinToString(", ") { ":f$it" }
                val fieldClause =
                    if (colChunk != null) {
                        " AND field_id IN (${colChunk.indices.joinToString(", ") { ":c$it" }})"
                    } else {
                        ""
                    }
                val rows =
                    db.query(
                        catalog,
                        """
                        SELECT data_file_id, field_id, value_count, null_count, nan_count,
                               size_bytes, lower_bound, upper_bound
                          FROM hog_file_column_stats
                         WHERE catalog_id = :catalogId
                           AND data_file_id IN ($filePlaceholders)$fieldClause
                         ORDER BY data_file_id ASC, field_id ASC
                        """,
                        params,
                    ).rows
                for (r in rows) {
                    out.getOrPut(r.long("data_file_id")) { mutableListOf() } +=
                        ColumnStats(
                            fieldId = r.long("field_id"),
                            valueCount = r.long("value_count"),
                            nullCount = r.long("null_count"),
                            nanCount = r.longOrNull("nan_count"),
                            sizeBytes = r.longOrNull("size_bytes"),
                            lowerBound = r.bytesOrNull("lower_bound"),
                            upperBound = r.bytesOrNull("upper_bound"),
                        )
                }
            }
        }
        return out
    }

    private companion object {
        private const val FILE_PAGE_SIZE: Int = 500
    }
}
