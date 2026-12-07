package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.hoglite.HogliteCatalogStore.Companion.SCAN_ALONE_BATCH_BYTES
import com.posthog.hoglake.hoglite.HogliteCatalogStore.Companion.SCAN_MAX_ROW_JSON_BYTES
import com.posthog.hoglake.hoglite.HogliteCatalogStore.Companion.SCAN_PAGE_SIZE
import com.posthog.hoglake.hoglite.HogliteCatalogStore.FileRow
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.columnsByFieldId
import com.posthog.hoglake.service.enforceScanColumnStatsEntryCap

/**
 * One scan plan's reads of `files` on Hoglite, for one table at one
 * snapshot, shared by the unpaged plan and the paged one. A caller walks
 * the keyset `(row_id_start, id)` with [page] in internal pages of at
 * most [SCAN_PAGE_SIZE] rows, decides which rows it accepts from their
 * measured sizes BEFORE any payload is read alone, completes the
 * accepted ones with [toFiles], and attaches the requested statistics
 * and offsets with [attach].
 *
 * Every statement runs inside the caller's `retainedRead`, at [at], on the
 * operation's bound tenant.
 */
internal class HogliteScanReader(
    private val store: HogliteCatalogStore,
    private val catalog: String,
    private val tableId: Long,
    private val at: Long,
    private val columnStats: ScanService.ColumnStatsRequest?,
    private val splitOffsets: Boolean,
) {
    /**
     * One row of an internal page, with the sizes the page measured:
     * [statsLength] and [offsetsLength] are the stored lengths of the
     * requested payloads, inlined in [row] only when each is at most
     * [SCAN_MAX_ROW_JSON_BYTES] and read alone by [toFiles] otherwise.
     */
    class Row(
        val row: List<Any?>,
        val statsLength: Long,
        val offsetsLength: Long,
        /** Conservative UTF-8 + JSON envelope size of this file, read-alone payloads included. */
        val responseBytes: Long,
    ) {
        val fileId: Long get() = row[0].asLong()
        val rowIdStart: Long get() = row[7].asLong()
        val statsAlone: Boolean get() = statsLength > SCAN_MAX_ROW_JSON_BYTES
        val offsetsAlone: Boolean get() = offsetsLength > SCAN_MAX_ROW_JSON_BYTES

        /** The requested stats and offsets bytes this file carries, the unpaged plan's metadata budget. */
        val payloadBytes: Long get() = statsLength + offsetsLength
    }

    private val json = store.json

    /** The columns visible at [at], read once, on first use. */
    private val visible by lazy { store.columnsAt(catalog, tableId, at) }

    /** The field ids of [visible]'s leaves, childless VARIANTs included: the columns that can carry statistics. */
    val leafFieldIds: Set<Long> by lazy {
        visible.flatMap { it.selfAndDescendants() }.filter { it.children.isEmpty() }.map { it.fieldId }.toSet()
    }

    // Only requested payload travels over the wire. Keyset pages share
    // one logical snapshot AND the operation's immutable tenant binding.
    // `stats_fields` narrows the stored stats IN the engine, so a
    // one-field request over a wide table costs one entry per file,
    // not the whole stats_json, against every budget (#685).
    private val fieldIds = columnStats?.fieldIds
    private val wantedCte = if (fieldIds != null) "WITH wanted(id) AS (SELECT value FROM json_each(?)) " else ""
    private val wantedArgs: Array<Any?> = fieldIds?.let { arrayOf(json.writeValueAsString(it)) } ?: emptyArray()
    private val narrowFrom =
        "FROM json_each(f.stats_json) s " +
            "WHERE json_extract(s.value, '\$.fieldId') IN (SELECT id FROM wanted)"
    private val narrowedAgg = "json_group_array(json(s.value))"
    private val narrowed = if (fieldIds == null) "f.stats_json" else "(SELECT $narrowedAgg $narrowFrom)"

    // Narrowing walks the file's whole stats_json, so it runs ONCE
    // per row: the MATERIALIZED page keeps SQLite from copying it
    // into the length check, the CASE and the length column, and
    // its LIMITed keyset subquery from running it on rows past the
    // page. A page of 256 files of a 1,000-column table still costs
    // about 0.1 s of hoglited time, 10,000 columns about 1 s.
    // The page holds a narrowed payload only up to the per-row
    // share, and the length of a larger one in its place: never
    // 256 full payloads the CASE below then drops (128 of 2 MiB
    // took ~380 MiB of SQLite heap or temp files). SQLite computes
    // the three identical aggregate calls once.
    private val pageNarrowed =
        "(SELECT CASE WHEN length(CAST($narrowedAgg AS BLOB)) <= $SCAN_MAX_ROW_JSON_BYTES " +
            "THEN $narrowedAgg ELSE length(CAST($narrowedAgg AS BLOB)) END $narrowFrom)"
    private val statsColumn = if (fieldIds == null) "f.stats_json" else "p.ns"
    private val statsBytes =
        when {
            columnStats == null -> "0"
            fieldIds == null -> "length(CAST(f.stats_json AS BLOB))"
            else -> "CASE WHEN typeof(p.ns) = 'integer' THEN p.ns ELSE length(CAST(p.ns AS BLOB)) END"
        }
    private val offsetBytes = if (splitOffsets) "length(CAST(f.split_offsets_json AS BLOB))" else "0"

    private fun boundedJson(
        column: String,
        bytes: String,
    ): String =
        if (bytes == "0") {
            "NULL"
        } else {
            "CASE WHEN $bytes <= $SCAN_MAX_ROW_JSON_BYTES THEN $column ELSE NULL END"
        }

    private val projection =
        HogliteSql.FILE_COLUMNS
            .replace("f.stats_json", boundedJson(statsColumn, statsBytes))
            .replace("f.split_offsets_json", boundedJson("f.split_offsets_json", offsetBytes))

    /**
     * The next at most [limit] files visible at [at] after the key
     * `(afterRow, afterId)`, in key order, each with its visible DV (the
     * newest epoch visible at the pin: history-preserving supersession
     * means a pinned scan sees the vector that was live then). Fewer than
     * [limit] rows means the walk is complete.
     */
    fun page(
        afterRow: Long,
        afterId: Long,
        limit: Int = SCAN_PAGE_SIZE,
    ): List<Row> {
        require(limit in 1..SCAN_PAGE_SIZE) { "scan page limit $limit outside 1..$SCAN_PAGE_SIZE" }
        val result =
            store.queryCatalog(
                catalog,
                """${if (fieldIds != null) "$wantedCte," else "WITH"} page AS MATERIALIZED (
                   SELECT f.id AS id, ${if (fieldIds != null) pageNarrowed else "NULL"} AS ns
                     FROM (SELECT f.id FROM files f
                            WHERE f.table_id = ? AND f.begin_snapshot <= ?
                              AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)
                              AND (f.row_id_start, f.id) > (?, ?)
                            ORDER BY f.row_id_start, f.id LIMIT ?) k
                     JOIN files f ON f.id = k.id)
           SELECT $projection,
                  d.delete_file_id, d.path, d.delete_count, d.file_size_bytes, d.begin_snapshot,
                  $statsBytes, $offsetBytes
             FROM page p
             JOIN files f ON f.id = p.id
             LEFT JOIN dvs d ON d.data_file_id = f.id
               AND d.begin_snapshot <= ? AND (d.end_snapshot IS NULL OR d.end_snapshot > ?)
               AND d.epoch = (SELECT MAX(d2.epoch) FROM dvs d2
                               WHERE d2.data_file_id = f.id AND d2.begin_snapshot <= ?
                                 AND (d2.end_snapshot IS NULL OR d2.end_snapshot > ?))
            ORDER BY f.row_id_start, f.id""",
                *wantedArgs,
                tableId,
                at,
                at,
                afterRow,
                afterId,
                limit,
                at,
                at,
                at,
                at,
            )
        return result.rows.map { row ->
            val statsLength = row[20].asLongOrNull() ?: 0L
            val offsetsLength = row[21].asLongOrNull() ?: 0L
            val alone =
                (if (statsLength > SCAN_MAX_ROW_JSON_BYTES) statsLength else 0L) +
                    (if (offsetsLength > SCAN_MAX_ROW_JSON_BYTES) offsetsLength else 0L)
            Row(row, statsLength, offsetsLength, 512L + json.writeValueAsBytes(row).size + alone)
        }
    }

    /**
     * The accepted [rows] as files, each payload over the page's per-row
     * share read alone first. A payload rewritten in place since the page
     * measured it (a concurrent INT -> LONG promotion widens stats_json)
     * comes back longer: [onGrow] is charged the difference, so the
     * caller's budget stays a budget.
     */
    fun toFiles(
        rows: List<Row>,
        onGrow: (Long) -> Unit,
    ): List<Pair<ScanFile, FileRow>> {
        val statsAlone = LinkedHashMap<Long, Long>()
        val offsetsAlone = LinkedHashMap<Long, Long>()
        for (row in rows) {
            if (row.statsAlone) statsAlone[row.fileId] = row.statsLength
            if (row.offsetsAlone) offsetsAlone[row.fileId] = row.offsetsLength
        }
        val stats = oversized(narrowed, statsAlone)
        val offsets = oversized("f.split_offsets_json", offsetsAlone)
        for ((charged, fetched) in listOf(statsAlone to stats, offsetsAlone to offsets)) {
            for ((fileId, length) in charged) {
                val payload = fetched[fileId] as? String ?: continue
                val grown = payload.toByteArray(Charsets.UTF_8).size - length
                if (grown > 0) onGrow(grown)
            }
        }
        return rows.map { measured ->
            val fileId = measured.fileId
            val r =
                if (fileId !in statsAlone && fileId !in offsetsAlone) {
                    measured.row
                } else {
                    measured.row.toMutableList().apply {
                        if (fileId in statsAlone) this[12] = stats[fileId]
                        if (fileId in offsetsAlone) this[13] = offsets[fileId]
                    }
                }
            val fr = store.toFileRow(r)
            val dv =
                if (r[15] == null) {
                    null
                } else {
                    DeleteFile(
                        deleteFileId = r[15].asLong(),
                        dataFileId = fr.file.dataFileId,
                        path = r[16].asString(),
                        fileFormat = DeleteFile.FORMAT,
                        deleteCount = r[17].asLong(),
                        fileSizeBytes = r[18].asLong(),
                        beginSnapshot = r[19].asLong(),
                    )
                }
            ScanFile(fr.file, dv) to fr
        }
    }

    /**
     * [files] with the requested statistics and split offsets attached,
     * the unpaged plan's whole-scan statistics cap
     * ([enforceScanColumnStatsEntryCap]) checked first when [enforceCap]
     * (a page is bounded by its own clamp instead). The columns visible at
     * [at] are read only when a file has statistics to resolve; their
     * leaves match PostgreSQL's column-tree contract, childless VARIANTs
     * included.
     */
    fun attach(
        files: List<Pair<ScanFile, FileRow>>,
        enforceCap: Boolean = true,
    ): List<ScanFile> {
        var result = files
        val providedFiles =
            if (columnStats == null) {
                0L
            } else {
                files.count { it.first.dataFile.statsState == StatsState.PROVIDED }.toLong()
            }
        if (columnStats != null && providedFiles > 0) {
            // This does not generate rows for columns with no stored statistics.
            val leafIds = leafFieldIds
            if (enforceCap) enforceScanColumnStatsEntryCap(providedFiles, leafIds, columnStats, pageable = true)
            val wanted = columnStats.fieldIds?.intersect(leafIds) ?: leafIds
            val byId = columnsByFieldId(visible)
            result =
                result.map { (sf, fr) ->
                    // Eligibility is the state captured with the selected file,
                    // never a later hydration result. Payloads across queries
                    // are not a new frozen statistics snapshot.
                    if (sf.dataFile.statsState != StatsState.PROVIDED) {
                        sf to fr
                    } else {
                        val stats = store.resolveStoredStats(fr.statsJson, byId, wanted)
                        sf.copy(dataFile = sf.dataFile.copy(columnStats = stats)) to fr
                    }
                }
        }
        if (splitOffsets) {
            result =
                result.map { (sf, fr) ->
                    val offsets = fr.splitOffsetsJson?.let { json.readValue<List<Long>>(it) }
                    sf.copy(dataFile = sf.dataFile.copy(splitOffsets = offsets)) to fr
                }
        }
        return result.map { it.first }
    }

    // A payload over the page's per-row share is not refused: it is
    // read outside the page, so a page stays inside the engine's
    // response cap and a file PostgreSQL serves (100k split offsets,
    // stats of a wide table) is served here too (#685). The page's
    // oversized payloads of one column share a query while their
    // summed length stays under SCAN_ALONE_BATCH_BYTES: one round
    // trip per batch, not per file.
    private fun oversized(
        column: String,
        lengths: Map<Long, Long>,
    ): Map<Long, Any?> {
        val payloads = HashMap<Long, Any?>()
        val batch = mutableListOf<Long>()
        var batchBytes = 0L

        fun read() {
            if (batch.isEmpty()) return
            store.queryCatalog(
                catalog,
                "${wantedCte}SELECT f.id, $column FROM files f " +
                    "WHERE f.id IN (SELECT value FROM json_each(?))",
                *wantedArgs,
                json.writeValueAsString(batch),
            ).rows.forEach { payloads[it[0].asLong()] = it[1] }
            // A page's file is never missing here unless expiry purged
            // it, which retainedRead reports as Expired; never read
            // a missing payload as null.
            check(payloads.keys.containsAll(batch)) {
                "scan plan read-alone payloads missing for files ${batch - payloads.keys}"
            }
            batch.clear()
            batchBytes = 0L
        }
        for ((fileId, length) in lengths) {
            if (batchBytes + length > SCAN_ALONE_BATCH_BYTES) read()
            batch += fileId
            batchBytes += length
        }
        read()
        return payloads
    }
}
