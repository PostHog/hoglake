package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.hoglite.HogliteRetirementCursors
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.RetirementResult
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore

/**
 * Shared [RetirementBackend] over [MetadataDb] on the converged `hog_*` schema.
 *
 * Retires live file and deletion-vector rows of tables whose drop reached the
 * retention floor, queueing unreferenced paths into `hog_file_removal` atomically
 * with row deletion. Runs identical SQL on PostgreSQL and converged SQLite.
 */
class MetadataDbRetirementBackend(
    private val db: MetadataDb,
    internal val batchSize: Int = DEFAULT_BATCH,
    internal val queueCeiling: Long = DEFAULT_QUEUE_CEILING,
    internal val runBudgetMs: Long = DEFAULT_RUN_BUDGET_MS,
    private val cursors: HogliteRetirementCursors = HogliteRetirementCursors(),
    private val cursorKey: (catalog: String) -> String = { it },
) : RetirementBackend {
    private val reader = MetadataDbCatalogReader(db)
    private val runs = MetadataDbMaintenanceRunStore(db)

    init {
        require(batchSize in 1..DEFAULT_BATCH) { "retirement batch must be between 1 and $DEFAULT_BATCH" }
        require(queueCeiling >= 0) { "retirement queue ceiling must not be negative" }
        require(runBudgetMs >= 0) { "retirement run budget must not be negative" }
    }

    override fun runOnce(
        catalog: String,
        trigger: MaintenanceTrigger,
    ): RetirementResult = runUntil(catalog, trigger, System.nanoTime() + runBudgetMs * 1_000_000, runBudgetMs > 0)

    internal fun runUntil(
        catalog: String,
        trigger: MaintenanceTrigger,
        deadline: Long,
        owed: Boolean,
        allowance: Long = 0,
    ): RetirementResult {
        require(allowance >= 0) { "retirement queue allowance must not be negative" }
        val ceiling = if (queueCeiling > Long.MAX_VALUE - allowance) Long.MAX_VALUE else queueCeiling + allowance
        val started = System.nanoTime()
        val late = if (deadline - started > 0) deadline else started
        val workEnd = late + OVERRUN_MS * 1_000_000
        val countEnd = workEnd + BOOKKEEPING_MS / 2 * 1_000_000
        return db.inOperation(catalog, "retirement") {
            db.withDeadline(workEnd + BOOKKEEPING_MS * 1_000_000) {
                val storage =
                    object : RetirementStorage {
                        override fun recorded(
                            catalog: String,
                            trigger: MaintenanceTrigger,
                            block: () -> RetirementResult,
                        ): RetirementResult = runs.recorded(catalog, MaintenanceTask.RETIREMENT, trigger, body = block)

                        override fun sweep(catalog: String): RetirementResult {
                            val tally = Tally()
                            val budget = Budget(deadline, late + OVERRUN_MS / 2 * 1_000_000, owed)
                            return try {
                                this@MetadataDbRetirementBackend.sweep(
                                    catalog = catalog,
                                    tally = tally,
                                    budget = budget,
                                    ceiling = ceiling,
                                    workEnd = workEnd,
                                    countEnd = countEnd,
                                )
                            } catch (e: Throwable) {
                                val cid = tally.catalogId
                                val floor = tally.floor
                                if (cid != null && floor != null) {
                                    runCatching {
                                        tally.remaining = remaining(catalog, cid, floor, countEnd)
                                    }.onFailure { secondary ->
                                        if (secondary !== e) e.addSuppressed(secondary)
                                    }
                                }
                                throw RetirementSweepFailure(e, tally.result())
                            }
                        }
                    }
                RetirementExecutor.runOnce(storage, catalog, trigger)
            }
        }
    }

    private fun remaining(
        catalog: String,
        catalogId: Long,
        floor: Long,
        countEnd: Long,
    ): Long =
        db.withDeadline(countEnd) {
            db.query(
                catalog,
                REMAINING_SQL,
                mapOf("cid" to catalogId, "floor" to floor),
            ).firstRow()!!.long(0)
        }

    private class Tally {
        val tables = mutableSetOf<Long>()
        var rows = 0L
        var dvs = 0L
        var paths = 0L
        var batches = 0L
        var skipped = 0L
        var full = 0L
        var remaining = 0L
        var catalogId: Long? = null
        var floor: Long? = null

        fun result() =
            RetirementResult(tables.size.toLong(), rows, dvs, paths, batches, 0, skipped, full, 0, 0, remaining)
    }

    private class Budget(private val deadline: Long, private val owedUntil: Long, var owed: Boolean) {
        var attempted = false

        fun over() = System.nanoTime() - (if (owed) owedUntil else deadline) >= 0 && (!owed || attempted)
    }

    private fun sweep(
        catalog: String,
        tally: Tally,
        budget: Budget,
        ceiling: Long,
        workEnd: Long,
        countEnd: Long,
    ): RetirementResult {
        db.withDeadline(workEnd) { work(catalog, tally, budget, ceiling) }
        tally.remaining = remaining(catalog, tally.catalogId!!, tally.floor!!, countEnd)
        return tally.result()
    }

    private fun work(
        catalog: String,
        tally: Tally,
        budget: Budget,
        ceiling: Long,
    ) {
        fun interrupted() {
            if (Thread.currentThread().isInterrupted) throw InterruptedException("retirement cancelled")
        }
        val cat = reader.requireCatalog(catalog)
        val cid = cat.catalogId
        val floor = cat.earliestSnapshotId
        tally.catalogId = cid
        tally.floor = floor
        val key = cursorKey(catalog)
        val start = cursors.get(key)
        var lower = start
        var upper = Long.MAX_VALUE
        var position = start
        try {
            while (true) {
                interrupted()
                if (budget.over()) break
                val queued =
                    db.query(
                        catalog,
                        """
                        SELECT COUNT(*) FROM (
                            SELECT 1 FROM hog_file_removal
                             WHERE catalog_id = :cid AND drained_at IS NULL
                             LIMIT :ceiling
                        ) sub
                        """,
                        mapOf("cid" to cid, "ceiling" to ceiling),
                    ).firstRow()!!.long(0)
                if (queued >= ceiling) {
                    tally.full = 1
                    break
                }
                val candidates =
                    db.query(
                        catalog,
                        """
                        SELECT t.table_id, t.dropped_snapshot
                          FROM hog_table t
                         WHERE t.catalog_id = :cid
                           AND $ELIGIBLE_PREDICATE
                           AND t.table_id >= :lower
                           AND t.table_id < :upper
                         ORDER BY t.table_id ASC
                         LIMIT $CANDIDATE_PAGE_SIZE
                        """,
                        mapOf("cid" to cid, "floor" to floor, "lower" to lower, "upper" to upper),
                    ).rows
                for (candidate in candidates) {
                    interrupted()
                    if (budget.over()) break
                    val tableId = candidate.long("table_id")
                    val droppedSnapshot = candidate.long("dropped_snapshot")
                    position = tableId
                    lower = tableId + 1
                    var after = FileCursor(-1L, -1L)
                    var done = false
                    while (!budget.over()) {
                        interrupted()
                        budget.attempted = true
                        val outcome = retireBatch(catalog, cid, tableId, droppedSnapshot, after, ceiling)
                        if (outcome.stuck) {
                            tally.skipped++
                            done = true
                            break
                        }
                        if (outcome.full) {
                            tally.full = 1
                            break
                        }
                        val next = outcome.next
                        if (next == null) {
                            done = true
                            break
                        }
                        after = next
                        if (outcome.rows == 0L) continue
                        budget.owed = false
                        tally.tables += tableId
                        tally.rows += outcome.rows
                        tally.dvs += outcome.dvs
                        tally.paths += outcome.paths
                        tally.batches++
                    }
                    if (done) position = tableId + 1
                    if (tally.full > 0) break
                }
                if (tally.full > 0 || budget.over()) break
                if (candidates.size < CANDIDATE_PAGE_SIZE) {
                    if (upper != Long.MAX_VALUE || start == 0L) {
                        position = 0L
                        break
                    }
                    lower = 0L
                    upper = start
                    position = 0L
                }
            }
        } finally {
            cursors.put(key, position)
        }
    }

    private data class FileCursor(val rowIdStart: Long, val fileId: Long)

    private data class Batch(
        val rows: Long = 0,
        val dvs: Long = 0,
        val paths: Long = 0,
        val stuck: Boolean = false,
        val full: Boolean = false,
        val next: FileCursor? = null,
    )

    private fun retireBatch(
        catalog: String,
        cid: Long,
        tableId: Long,
        droppedSnapshot: Long,
        after: FileCursor,
        ceiling: Long,
    ): Batch {
        val victimsAtRead =
            db.query(
                catalog,
                VICTIMS_SQL,
                mapOf(
                    "cid" to cid,
                    "tid" to tableId,
                    "afterRow" to after.rowIdStart,
                    "afterId" to after.fileId,
                    "batchSize" to batchSize,
                ),
            ).rows
        if (victimsAtRead.isEmpty()) return Batch()
        val ids = victimsAtRead.map { it.long("data_file_id") }
        val last = victimsAtRead.last()
        val next = FileCursor(last.long("row_id_start"), last.long("data_file_id"))
        // Only integer IDs enter this IN list; every victim is rechecked inside the write batch.
        val idList = ids.joinToString(",")
        val victims =
            "SELECT data_file_id FROM hog_data_file " +
                "WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL " +
                "AND data_file_id IN ($idList)"
        val unreferenced =
            "NOT EXISTS (SELECT 1 FROM hog_data_file o WHERE o.catalog_id = :cid AND o.path = r.path " +
                "AND o.data_file_id NOT IN ($victims)) " +
                "AND NOT EXISTS (SELECT 1 FROM hog_delete_file o WHERE o.catalog_id = :cid AND o.path = r.path " +
                "AND o.data_file_id NOT IN ($victims)) " +
                "AND NOT EXISTS (SELECT 1 FROM hog_upload u WHERE u.catalog_id = :cid AND u.path = r.path " +
                "AND u.state = 'active')"
        val d = db.dialect
        val nowSql = d.nowSql()

        var queuedDvsIdx = -1
        var deletedDvsIdx = -1
        var queuedFilesIdx = -1
        var deletedFilesIdx = -1
        val result =
            try {
                db.writeBatch(catalog, "retire-batch", commitLock = CommitLockPath.RETIREMENT) {
                    expectOne(
                        """
                        SELECT COUNT(*)
                          FROM hog_table t
                          JOIN hog_catalog c ON c.catalog_id = t.catalog_id
                         WHERE t.catalog_id = :cid
                           AND t.table_id = :tid
                           AND t.dropped_snapshot = :droppedSnap
                           AND t.dropped_snapshot <= c.earliest_snapshot_id
                        """,
                        mapOf("cid" to cid, "tid" to tableId, "droppedSnap" to droppedSnapshot),
                    ) { HoglakeException.CommitConflict("retirement table $tableId is no longer eligible") }

                    expectZero(
                        """
                        SELECT CASE WHEN COUNT(*) >= :ceiling THEN 1 ELSE 0 END
                          FROM (
                              SELECT 1 FROM hog_file_removal
                               WHERE catalog_id = :cid AND drained_at IS NULL
                               LIMIT :ceiling
                          ) sub
                        """,
                        mapOf("cid" to cid, "ceiling" to ceiling),
                    ) { QUEUE_FULL }

                    expectZero(
                        """
                        SELECT COUNT(*)
                          FROM hog_delete_file
                         WHERE catalog_id = :cid
                           AND data_file_id IN ($victims)
                           AND table_id != :tid
                        """,
                        mapOf("cid" to cid, "tid" to tableId),
                    ) { FOREIGN_VECTORS }

                    queuedDvsIdx =
                        execute(
                            """
                            INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                            SELECT DISTINCT :cid, r.path, 'delete', '$REASON', $nowSql
                              FROM hog_delete_file r
                             WHERE r.catalog_id = :cid
                               AND r.data_file_id IN ($victims)
                               AND $unreferenced
                            """,
                            mapOf("cid" to cid, "tid" to tableId),
                        )
                    deletedDvsIdx =
                        execute(
                            """
                            DELETE FROM hog_delete_file
                             WHERE catalog_id = :cid AND data_file_id IN ($victims)
                            """,
                            mapOf("cid" to cid, "tid" to tableId),
                        )
                    queuedFilesIdx =
                        execute(
                            """
                            INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                            SELECT DISTINCT :cid, r.path, 'data', '$REASON', $nowSql
                              FROM hog_data_file r
                             WHERE r.catalog_id = :cid
                               AND r.data_file_id IN ($victims)
                               AND $unreferenced
                            """,
                            mapOf("cid" to cid, "tid" to tableId),
                        )
                    deletedFilesIdx =
                        execute(
                            """
                            DELETE FROM hog_data_file
                             WHERE catalog_id = :cid AND data_file_id IN ($victims)
                            """,
                            mapOf("cid" to cid, "tid" to tableId),
                        )
                }
            } catch (e: HoglakeException.CommitConflict) {
                return when {
                    e === FOREIGN_VECTORS -> Batch(stuck = true)
                    e === QUEUE_FULL -> Batch(full = true)
                    else -> throw e
                }
            }

        return Batch(
            rows = result[deletedFilesIdx].affected,
            dvs = result[deletedDvsIdx].affected,
            paths = result[queuedDvsIdx].affected + result[queuedFilesIdx].affected,
            next = next,
        )
    }

    companion object {
        const val REASON: String = "table_drop_gc"
        const val DEFAULT_BATCH: Int = 1_000
        const val DEFAULT_QUEUE_CEILING: Long = 100_000L
        const val DEFAULT_RUN_BUDGET_MS: Long = 30_000L
        const val OVERRUN_MS: Long = 2_000L
        const val BOOKKEEPING_MS: Long = 1_000L
        const val CANDIDATE_PAGE_SIZE: Int = 1_000

        private val FOREIGN_VECTORS =
            HoglakeException.CommitConflict("retirement found deletion vectors from another table")
        private val QUEUE_FULL = HoglakeException.CommitConflict("retirement removal queue is full")

        private const val VICTIMS_SQL: String =
            """
            SELECT data_file_id, row_id_start
              FROM hog_data_file
             WHERE catalog_id = :cid
               AND table_id = :tid
               AND (row_id_start, data_file_id) > (:afterRow, :afterId)
               AND end_snapshot IS NULL
             ORDER BY row_id_start ASC, data_file_id ASC
             LIMIT :batchSize
            """

        private const val ELIGIBLE_PREDICATE: String =
            "t.dropped_snapshot IS NOT NULL AND t.dropped_snapshot <= :floor " +
                "AND EXISTS (SELECT 1 FROM hog_data_file f WHERE f.catalog_id = t.catalog_id " +
                "AND f.table_id = t.table_id AND f.end_snapshot IS NULL)"

        private const val REMAINING_SQL: String =
            "SELECT COUNT(*) FROM hog_table t WHERE t.catalog_id = :cid AND $ELIGIBLE_PREDICATE"
    }
}
