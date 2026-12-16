package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionLookup
import com.posthog.hoglake.model.PartitionLookupAggregates
import com.posthog.hoglake.model.PartitionLookupStatsState
import com.posthog.hoglake.model.PartitionLookupTotals
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.store.NamespaceFence
import java.sql.SQLException
import java.util.concurrent.TimeUnit

/**
 * Shared [PartitionLookupBackend] backed by [MetadataDb] over the normalized
 * `hog_file_partition_value` inverse index (`hog_file_partition_value_lookup`).
 *
 * Runs identical SQL and pivot selection on PostgreSQL and converged SQLite
 * while reusing [PartitionLookupExecutor] for validation, admission control,
 * cursor scope verification, and response assembly.
 */
class MetadataDbPartitionLookupBackend internal constructor(
    private val db: MetadataDb,
    private val candidateLimit: Int = 10_000,
    private val timeoutMs: Int = 3_000,
    maxConcurrentRequests: Int = 2,
    private val admissionKey: (catalog: String) -> String = { it },
    private val scopeKey: (catalog: String, catalogId: Long) -> Long = { _, id -> id },
    internal val admission: PartitionLookupAdmission = PartitionLookupAdmission(maxConcurrentRequests),
) : PartitionLookupBackend {
    constructor(
        db: MetadataDb,
        candidateLimit: Int = 10_000,
        timeoutMs: Int = 3_000,
        maxConcurrentRequests: Int = 2,
        admissionKey: (catalog: String) -> String = { it },
        scopeKey: (catalog: String, catalogId: Long) -> Long = { _, id -> id },
    ) : this(
        db = db,
        candidateLimit = candidateLimit,
        timeoutMs = timeoutMs,
        maxConcurrentRequests = maxConcurrentRequests,
        admissionKey = admissionKey,
        scopeKey = scopeKey,
        admission = PartitionLookupAdmission(maxConcurrentRequests),
    )

    init {
        require(candidateLimit in 1 until Int.MAX_VALUE)
        require(timeoutMs > 0)
        require(maxConcurrentRequests > 0)
    }

    private val reader = MetadataDbCatalogReader(db)

    override fun lookup(
        catalog: String,
        namespace: String,
        table: String,
        specId: Long,
        values: List<String?>,
        snapshot: Long?,
        limit: Int?,
        cursor: String?,
        allowedTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
    ): PartitionLookup {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs.toLong())
        val (continuation, effectiveLimit) =
            PartitionLookupExecutor.validateRequest(specId, values, snapshot, limit, cursor)
        return db.inOperation(catalog, "partition lookup") {
            val key = admissionKey(catalog)
            PartitionLookupExecutor.withAdmission(
                acquire = { admission.acquire(key, it) },
                release = { admission.release(key) },
                deadline = deadline,
            ) {
                try {
                    db.withDeadline(deadline) {
                        executeLookup(
                            catalog = catalog,
                            namespace = namespace,
                            table = table,
                            specId = specId,
                            values = values,
                            snapshot = snapshot,
                            continuation = continuation,
                            effectiveLimit = effectiveLimit,
                            deadline = deadline,
                            allowedTableUuids = allowedTableUuids,
                            namespaceFence = namespaceFence,
                        )
                    }
                } catch (e: RuntimeException) {
                    val state =
                        generateSequence<Throwable>(e) { it.cause }
                            .filterIsInstance<SQLException>()
                            .firstOrNull()?.sqlState
                    if (state == Pg.QUERY_CANCELED || state == "25P04") {
                        PartitionLookupExecutor.timeout()
                    }
                    throw e
                }
            }
        }
    }

    private fun executeLookup(
        catalog: String,
        namespace: String,
        table: String,
        specId: Long,
        values: List<String?>,
        snapshot: Long?,
        continuation: PartitionLookupCursor?,
        effectiveLimit: Int,
        deadline: Long,
        allowedTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
    ): PartitionLookup {
        PartitionLookupExecutor.remainingMillis(deadline)
        val cat = reader.requireCatalog(catalog)
        val at =
            PartitionLookupExecutor.resolveSnapshot(
                snapshot,
                continuation,
                cat.headSnapshotId,
                cat.earliestSnapshotId,
            )
        try {
            val (_, resolved) =
                reader.resolveTableAt(
                    catalog = catalog,
                    catalogId = cat.catalogId,
                    namespace = namespace,
                    table = table,
                    snapshot = at,
                    headRead = false,
                    namespaceFence = namespaceFence,
                )
            PartitionLookupExecutor.checkAllowedTable(
                allowedTableUuids,
                resolved.tableUuid,
                catalog,
                namespace,
                table,
            )
            val upper = continuation?.upper ?: cat.nextFileId
            val scope =
                PartitionLookupExecutor.computeAndVerifyScope(
                    catalogKey = scopeKey(catalog, cat.catalogId),
                    tableId = resolved.tableId,
                    tableUuid = resolved.tableUuid,
                    specId = specId,
                    values = values,
                    upper = upper,
                    at = at,
                    effectiveLimit = effectiveLimit,
                    continuation = continuation,
                )
            val arity =
                db.query(
                    catalog,
                    """
                    SELECT (
                        SELECT COUNT(*) FROM hog_partition_field pf
                         WHERE pf.catalog_id = s.catalog_id
                           AND pf.table_id = s.table_id
                           AND pf.spec_id = s.spec_id
                    ) AS arity
                      FROM hog_partition_spec s
                     WHERE s.catalog_id = :catalogId
                       AND s.table_id = :tableId
                       AND s.spec_id = :specId
                       AND s.begin_snapshot <= :snapshot
                    """,
                    mapOf(
                        "catalogId" to cat.catalogId,
                        "tableId" to resolved.tableId,
                        "specId" to specId,
                        "snapshot" to at,
                    ),
                ).firstRow()?.int("arity")
            PartitionLookupExecutor.verifySpecArity(arity, specId, at, values.size)
            PartitionLookupExecutor.remainingMillis(deadline)

            val after = continuation?.after ?: -1L
            val probeLimit = candidateLimit + 1

            // Probe every tuple key in one consistent readBatch via hog_file_partition_value_lookup.
            val probeResults =
                db.readBatch(catalog) {
                    values.forEachIndexed { keyIdx, value ->
                        val valClause = if (value == null) "value IS NULL" else "value = :val"
                        val params =
                            buildMap<String, Any?> {
                                put("catalogId", cat.catalogId)
                                put("keyIdx", keyIdx)
                                if (value != null) put("val", value)
                                put("after", after)
                                put("upper", upper)
                                put("probeLimit", probeLimit)
                            }
                        query(
                            """
                            SELECT data_file_id
                              FROM hog_file_partition_value
                             WHERE catalog_id = :catalogId
                               AND key_index = :keyIdx
                               AND $valClause
                               AND data_file_id > :after
                               AND data_file_id < :upper
                             ORDER BY data_file_id ASC
                             LIMIT :probeLimit
                            """,
                            params,
                        )
                    }
                }

            // Pick the pivot with smallest candidate count, tiebreaking on widest id coverage then lowest key index.
            var pivotIds: List<Long> = emptyList()
            var pivotCount = Int.MAX_VALUE
            var pivotMaxId = Long.MIN_VALUE
            for (i in values.indices) {
                val ids = probeResults[i].rows.map { it.long("data_file_id") }
                val count = ids.size
                val maxId = ids.lastOrNull() ?: Long.MIN_VALUE
                val better =
                    count < pivotCount ||
                        (count == pivotCount && maxId > pivotMaxId)
                if (better) {
                    pivotIds = ids
                    pivotCount = count
                    pivotMaxId = maxId
                }
            }

            val candidateCount = pivotIds.size
            val scanWindow = pivotIds.take(candidateLimit)
            val lastExamined = scanWindow.lastOrNull()
            val includeAggregates = continuation == null

            val matched =
                if (scanWindow.isEmpty()) {
                    emptyList()
                } else {
                    loadMatchedFiles(
                        catalog = catalog,
                        catalogId = cat.catalogId,
                        tableId = resolved.tableId,
                        specId = specId,
                        values = values,
                        snapshot = at,
                        candidateIds = scanWindow,
                        deadline = deadline,
                    )
                }

            val aggregates =
                when {
                    !includeAggregates -> PartitionLookupAggregates("unavailable", "continuation", null)
                    candidateCount > candidateLimit ->
                        PartitionLookupAggregates("unavailable", "candidate_scan_limit", null)
                    else -> computeAggregates(matched)
                }

            val pageFiles = matched.take(effectiveLimit + 1).map { it.file }
            PartitionLookupExecutor.remainingMillis(deadline)
            return PartitionLookupExecutor.assembleResponse(
                at = at,
                tableUuid = resolved.tableUuid,
                specId = specId,
                values = values,
                upper = upper,
                scope = scope,
                aggregates = aggregates,
                pageFiles = pageFiles,
                candidateCount = candidateCount,
                candidateLimit = candidateLimit,
                lastExamined = lastExamined,
                effectiveLimit = effectiveLimit,
            )
        } finally {
            val floor = reader.expiryFloor(catalog, cat.catalogId)
            if (at < floor.earliestSnapshotId) {
                throw HoglakeException.Expired(
                    "snapshot $at expired during partition lookup (earliest retained snapshot is " +
                        "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) for catalog '${cat.name}'",
                )
            }
        }
    }

    private data class MatchedFile(
        val file: DataFile,
        val hasDv: Boolean,
    )

    private fun loadMatchedFiles(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        specId: Long,
        values: List<String?>,
        snapshot: Long,
        candidateIds: List<Long>,
        deadline: Long,
    ): List<MatchedFile> {
        val d = db.dialect
        val tuplePredicates =
            values.mapIndexed { i, value ->
                val valClause = if (value == null) "pv.value IS NULL" else "pv.value = :v$i"
                """
                EXISTS (
                    SELECT 1 FROM hog_file_partition_value pv
                     WHERE pv.catalog_id = f.catalog_id
                       AND pv.data_file_id = f.data_file_id
                       AND pv.key_index = $i
                       AND $valClause
                )
                """
            }.joinToString(" AND ")

        val out = mutableListOf<MatchedFile>()
        for (chunk in candidateIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            PartitionLookupExecutor.remainingMillis(deadline)
            val params =
                buildMap<String, Any?> {
                    put("catalogId", catalogId)
                    put("tableId", tableId)
                    put("specId", specId)
                    put("snapshot", snapshot)
                    put("arity", values.size)
                    values.forEachIndexed { i, v -> if (v != null) put("v$i", v) }
                    chunk.forEachIndexed { i, id -> put("id$i", id) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":id$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT f.data_file_id, f.table_id, f.path, f.file_format,
                           f.record_count, f.file_size_bytes, f.footer_size,
                           f.row_id_start, f.stats_state, f.begin_snapshot, f.explicit_row_ids,
                           CASE WHEN EXISTS (
                               SELECT 1 FROM hog_delete_file dv
                                WHERE dv.catalog_id = f.catalog_id
                                  AND dv.data_file_id = f.data_file_id
                                  AND dv.begin_snapshot <= :snapshot
                                  AND (dv.end_snapshot IS NULL OR :snapshot < dv.end_snapshot)
                           ) THEN ${d.boolLit(true)} ELSE ${d.boolLit(false)} END AS has_dv
                      FROM hog_data_file f
                     WHERE f.catalog_id = :catalogId
                       AND f.data_file_id IN ($placeholders)
                       AND f.table_id = :tableId
                       AND f.spec_id = :specId
                       AND f.begin_snapshot <= :snapshot
                       AND (f.end_snapshot IS NULL OR :snapshot < f.end_snapshot)
                       AND $tuplePredicates
                       AND (
                           SELECT COUNT(*) FROM hog_file_partition_value pv
                            WHERE pv.catalog_id = f.catalog_id
                              AND pv.data_file_id = f.data_file_id
                       ) = :arity
                     ORDER BY f.data_file_id ASC
                    """,
                    params,
                ).rows
            for (r in rows) {
                out +=
                    MatchedFile(
                        file =
                            DataFile(
                                dataFileId = r.long("data_file_id"),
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
                                partitionValues = values,
                                explicitRowIds = r.bool("explicit_row_ids"),
                            ),
                        hasDv = r.bool("has_dv"),
                    )
            }
        }
        return out
    }

    private fun computeAggregates(matched: List<MatchedFile>): PartitionLookupAggregates =
        try {
            var fileCount = 0L
            var physicalRows = 0L
            var totalBytes = 0L
            var dvCount = 0L
            var provided = 0L
            var pending = 0L
            var failed = 0L
            var lastWrite: Long? = null
            for (m in matched) {
                val f = m.file
                fileCount = Math.addExact(fileCount, 1L)
                physicalRows = Math.addExact(physicalRows, f.recordCount)
                totalBytes = Math.addExact(totalBytes, f.fileSizeBytes)
                if (m.hasDv) dvCount = Math.addExact(dvCount, 1L)
                when (f.statsState) {
                    StatsState.PROVIDED -> provided++
                    StatsState.PENDING -> pending++
                    StatsState.FAILED -> failed++
                }
                lastWrite = maxOf(lastWrite ?: f.beginSnapshot, f.beginSnapshot)
            }
            PartitionLookupAggregates(
                status = "exact",
                reason = null,
                totals =
                    PartitionLookupTotals(
                        fileCount = fileCount,
                        physicalRows = physicalRows,
                        totalBytes = totalBytes,
                        dvCount = dvCount,
                        statsState = PartitionLookupStatsState(provided, pending, failed),
                        lastFileWriteSnapshot = lastWrite,
                    ),
            )
        } catch (_: ArithmeticException) {
            PartitionLookupAggregates("unavailable", "overflow", null)
        }
}
