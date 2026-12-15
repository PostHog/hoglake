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
                    files += page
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
                if (maxBytes != null) {
                    var estimated = 0L
                    for (sf in files) {
                        estimated += sf.dataFile.path.length.toLong() +
                            (sf.deleteFile?.path?.length?.toLong() ?: 0L) + 256L
                        if (estimated > maxBytes) {
                            throw HoglakeException.Validation("scan plan exceeds maximum $maxBytes bytes")
                        }
                    }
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
        namespaceFence: NamespaceFence? = null,
    ): ScanPage =
        db.inOperation(catalog, "plan scan page") {
            val (cat, at) = paging.resolving { reader.resolveAt(catalog, snapshot, atTimestamp) }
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
                val pageSize = paging.requestedPageSize(pageLimits)
                val scope =
                    ScanPageToken.scopeOf(
                        scopeKey(catalog, cat.catalogId),
                        resolved.tableId,
                        resolved.tableUuid,
                        at,
                        pageSize,
                        columnStats,
                        splitOffsets,
                    )
                paging.requireScope(scope)

                val byFieldId =
                    columnStats?.let {
                        columnsByFieldId(reader.loadColumnsAt(catalog, cat.catalogId, resolved.tableId, at))
                    }
                val leafIds = byFieldId?.filterValues { (_, col) -> col.children.isEmpty() }?.keys.orEmpty()
                val limit = pageLimits.effectivePageSize(pageSize, columnStats, leafIds)
                val wanted = columnStats?.let { it.fieldIds?.intersect(leafIds) ?: leafIds }
                val budget = ScanPageBudget(pageLimits.pageTargetBytes)

                val accepted = mutableListOf<ScanFile>()
                var lastRowIdStart = paging.token?.afterRow ?: -1L
                var lastFileId = paging.token?.afterId ?: -1L
                var consumedAny = false
                var skipLeft = pageLimits.skipAllowance.toLong()
                var chunk = minOf(limit, pageLimits.readBackChunk)
                var more = true

                walk@ while (true) {
                    val chunkLimit = minOf(chunk, limit - accepted.size)
                    val examine = (chunkLimit + minOf(skipLeft, pageLimits.readBackChunk.toLong())).toInt()
                    val keyRows =
                        loadKeyWindow(
                            catalog = catalog,
                            catalogId = cat.catalogId,
                            tableId = resolved.tableId,
                            snapshot = at,
                            afterRow = lastRowIdStart,
                            afterId = lastFileId,
                            examine = examine,
                        )
                    val visibleIds = keyRows.filter { it.visible }.take(chunkLimit).map { it.dataFileId }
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
                                )
                            val withStats =
                                if (byFieldId != null && wanted != null) {
                                    attachResolvedStats(catalog, cat.catalogId, base, wanted, byFieldId)
                                } else {
                                    base
                                }
                            withStats.associateBy { it.dataFile.dataFileId }
                        }

                    var readOn = false
                    for (kr in keyRows) {
                        if (kr.visible) {
                            if (accepted.size == limit) break@walk
                            val sf = hydratedById[kr.dataFileId]
                            if (sf == null) {
                                readOn = true
                                break
                            }
                            if (!budget.tryAdd(ScanPageBudget.estimate(sf))) break@walk
                            accepted += sf
                        } else {
                            skipLeft--
                        }
                        lastRowIdStart = kr.rowIdStart
                        lastFileId = kr.dataFileId
                        consumedAny = true
                    }
                    if (!readOn && keyRows.size < examine) {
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
                            afterRow = lastRowIdStart,
                            afterId = lastFileId,
                            pageSize = pageSize,
                            scope = scope,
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
        }

    private data class KeyRow(
        val rowIdStart: Long,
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
               AND (row_id_start > :afterRow OR (row_id_start = :afterRow AND data_file_id > :afterId))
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
                rowIdStart = r.long("row_id_start"),
                dataFileId = r.long("data_file_id"),
                visible = r.bool("visible"),
            )
        }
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
                   AND (df.row_id_start > :afterRow OR (df.row_id_start = :afterRow AND df.data_file_id > :afterId))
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

    private fun loadFilesByIds(
        catalog: String,
        catalogId: Long,
        snapshot: Long,
        fileIds: List<Long>,
        splitOffsets: Boolean,
    ): List<ScanFile> {
        val splitCol = if (splitOffsets) "df.split_offsets" else "NULL AS split_offsets"
        val rawRows = mutableListOf<com.posthog.hoglake.db.MetadataRow>()
        for (chunk in fileIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 2) {
                    put("catalogId", catalogId)
                    put("snapshot", snapshot)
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
                       AND df.data_file_id IN ($placeholders)
                     ORDER BY df.row_id_start ASC, df.data_file_id ASC
                    """,
                    params,
                ).rows
        }
        return hydrateScanFiles(catalog, catalogId, rawRows, splitOffsets)
    }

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
        val partValues = loadPartitionValues(catalog, catalogId, partitionedIds)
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

    private fun loadPartitionValues(
        catalog: String,
        catalogId: Long,
        fileIds: List<Long>,
    ): Map<Long, List<String?>> {
        if (fileIds.isEmpty()) return emptyMap()
        val byFile = mutableMapOf<Long, MutableList<Pair<Int, String?>>>()
        for (chunk in fileIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("catalogId", catalogId)
                    chunk.forEachIndexed { i, id -> put("f$i", id) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":f$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT data_file_id, key_index, value
                      FROM hog_file_partition_value
                     WHERE catalog_id = :catalogId AND data_file_id IN ($placeholders)
                     ORDER BY data_file_id ASC, key_index ASC
                    """,
                    params,
                ).rows
            for (r in rows) {
                byFile.getOrPut(r.long("data_file_id")) { mutableListOf() } +=
                    r.int("key_index") to r.stringOrNull("value")
            }
        }
        return byFile.mapValues { (_, pairs) -> pairs.sortedBy { it.first }.map { it.second } }
    }

    private companion object {
        private const val FILE_PAGE_SIZE: Int = 500
    }
}
