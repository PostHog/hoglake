package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceRun
import com.posthog.hoglake.model.MaintenanceRunStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.service.CatalogMaintenanceSnapshot
import com.posthog.hoglake.service.MaintenanceStatusBackend
import com.posthog.hoglake.service.MaintenanceStatusService
import com.posthog.hoglake.service.MaintenanceStatusStorage

/**
 * Thin SQLite persistence adapter for [MaintenanceStatusService]: reads one tenant's
 * maintenance ledger and indexed live backlogs in a single consistent snapshot.
 * Older schemas report unknown backlogs when the required indexes are absent.
 */
internal class HogliteMaintenanceStatusStorage(
    private val store: HogliteCatalogStore,
) : MaintenanceStatusStorage {
    override val looplessTasks: Set<MaintenanceTask> = LOOPLESS
    override val fractionalCleanupAge: Boolean = true

    override fun readCatalogStatus(
        catalog: String,
        smallFileThresholdBytes: Long,
    ): CatalogMaintenanceSnapshot =
        store.catalogOperation(catalog) {
            val indexes =
                store.queryCatalog(
                    catalog,
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND name IN " +
                        "('files_live_stats', 'files_live_size', 'removals_queued_at', 'maintenance_runs_loop')",
                ).rows.map { it[0].asString() }.toSet()
            val tasks = MaintenanceTask.entries.filter { it != MaintenanceTask.VERIFY }
            val loops =
                tasks.filter {
                    it.hasLoop && it !in LOOPLESS && "maintenance_runs_loop" in indexes
                }
            val statements = mutableListOf(HogliteStatement(store.metaSql))
            if ("files_live_stats" in indexes) {
                statements +=
                    HogliteStatement(
                        "SELECT " +
                            "(SELECT COUNT(*) FROM files INDEXED BY files_live_stats " +
                            "WHERE end_snapshot IS NULL AND stats_state = 'pending'), " +
                            "(SELECT COUNT(*) FROM files INDEXED BY files_live_stats " +
                            "WHERE end_snapshot IS NULL AND stats_state = 'failed')",
                    )
            }
            if ("removals_queued_at" in indexes) {
                statements +=
                    HogliteStatement(
                        "SELECT COUNT(*), MIN(queued_at) FROM removals INDEXED BY removals_queued_at " +
                            "WHERE drained_at IS NULL",
                    )
            }
            if ("files_live_size" in indexes) {
                statements +=
                    HogliteStatement(
                        "SELECT COUNT(*) FROM files INDEXED BY files_live_size " +
                            "WHERE end_snapshot IS NULL AND file_size_bytes < ?",
                        listOf(smallFileThresholdBytes),
                    )
            }
            tasks.forEach { task ->
                statements +=
                    HogliteStatement(
                        "$RUN_SELECT WHERE task = ? ORDER BY id DESC LIMIT 1",
                        listOf(task.wire),
                    )
            }
            loops.forEach { task ->
                statements +=
                    HogliteStatement(
                        "SELECT started_at FROM maintenance_runs INDEXED BY maintenance_runs_loop " +
                            "WHERE task = ? AND run_trigger = 'loop' ORDER BY id DESC LIMIT 32",
                        listOf(task.wire),
                    )
            }
            val results = store.readCatalog(catalog, statements).iterator()
            val meta = store.metaRow(catalog, results.next())
            if (meta.name != catalog) throw HoglakeException.NotFound("catalog '$catalog'")
            val hydration = if ("files_live_stats" in indexes) results.next().firstRow() else null
            val removals = if ("removals_queued_at" in indexes) results.next().firstRow() else null
            val small = if ("files_live_size" in indexes) results.next().firstRow()?.get(0).asLongOrNull() else null
            val lastRuns =
                tasks.mapNotNull { task -> results.next().firstRow()?.let { task to toRun(catalog, it) } }.toMap()
            val loopRuns =
                loops.associateWith {
                    results.next().rows.map { HogliteSchema.parse(it[0].asString()) }
                }
            CatalogMaintenanceSnapshot(
                catalog = catalog,
                retentionSeconds = meta.retentionSeconds,
                consumerFloor = meta.consumerFloor,
                earliestSnapshotId = meta.earliestSnapshotId,
                headSnapshotId = meta.head,
                pendingFiles = hydration?.get(0).asLongOrNull(),
                failedFiles = hydration?.get(1).asLongOrNull(),
                queuedRemovals = removals?.get(0).asLongOrNull(),
                oldestQueuedAt = (removals?.get(1) as? String)?.let { HogliteSchema.parse(it) },
                smallFiles = small,
                lastRuns = lastRuns,
                loopRuns = loopRuns,
            )
        }

    override fun readCatalogRuns(
        catalog: String,
        task: MaintenanceTask?,
        before: Long?,
        limitPlusOne: Int,
    ): List<MaintenanceRun> =
        store.catalogOperation(catalog) {
            val predicates = mutableListOf<String>()
            val args = mutableListOf<Any?>()
            if (task != null) {
                predicates += "task = ?"
                args += task.wire
            }
            if (before != null) {
                predicates += "id < ?"
                args += before
            }
            args += limitPlusOne.toLong()
            val where = if (predicates.isEmpty()) "" else " WHERE " + predicates.joinToString(" AND ")
            val results =
                store.readCatalog(
                    catalog,
                    listOf(
                        HogliteStatement(store.metaSql),
                        HogliteStatement("$RUN_SELECT$where ORDER BY id DESC LIMIT ?", args),
                    ),
                )
            store.metaRow(catalog, results[0])
            results[1].rows.map { toRun(catalog, it) }
        }

    private fun toRun(
        catalog: String,
        row: List<Any?>,
    ): MaintenanceRun =
        MaintenanceRun(
            runId = row[0].asLong(),
            catalog = catalog,
            taskName = row[1].asString(),
            trigger = MaintenanceTrigger.fromWire(row[2].asString()),
            startedAt = HogliteSchema.parse(row[3].asString()),
            finishedAt = HogliteSchema.parse(row[4].asString()),
            status =
                if (row[5].asString() == "ok") MaintenanceRunStatus.OK else MaintenanceRunStatus.FAILED,
            error = row[6] as? String,
            resultJson = row[7] as? String,
        )

    private companion object {
        /** Tasks no Hoglite loop runs: reindex is PostgreSQL-only, and hydration runs inside rehydrate. */
        private val LOOPLESS = setOf(MaintenanceTask.REINDEX, MaintenanceTask.HYDRATOR)

        private const val RUN_SELECT =
            "SELECT id, task, run_trigger, started_at, finished_at, status, error, result_json FROM maintenance_runs"
    }
}

internal class HogliteMaintenanceStatus(
    store: HogliteCatalogStore,
    expiryIntervalMs: Long,
    cleanupIntervalMs: Long,
    compactionIntervalMs: Long,
    retirementIntervalMs: Long,
    smallFileThresholdBytes: Long,
) : MaintenanceStatusBackend by MaintenanceStatusService.forStorage(
        storage = HogliteMaintenanceStatusStorage(store),
        expiryIntervalMs = expiryIntervalMs,
        cleanupIntervalMs = cleanupIntervalMs,
        compactionIntervalMs = compactionIntervalMs,
        retirementIntervalMs = retirementIntervalMs,
        smallFileThresholdBytes = smallFileThresholdBytes,
    )
