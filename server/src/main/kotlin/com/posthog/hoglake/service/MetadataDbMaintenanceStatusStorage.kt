package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceRun
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.persistence.MaintenanceRunStore
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore

/**
 * Shared [MaintenanceStatusStorage] backed by [MetadataDb] on the converged
 * `hog_*` schema for single-tenant backends (such as converged Hoglite).
 *
 * Reads catalog options/head, indexed live maintenance backlogs (`hog_data_file`
 * and `hog_file_removal`), latest runs per task, and recent loop timestamps in
 * one consistent [MetadataDb.readBatch] snapshot. Multi-tenant PostgreSQL
 * deployments keep [PostgresMaintenanceStatusStorage] (backed by
 * [MaintenanceSummarySampler]) so dashboard reads never scan large manifests.
 */
internal class MetadataDbMaintenanceStatusStorage(
    private val db: MetadataDb,
    override val looplessTasks: Set<MaintenanceTask> = emptySet(),
    override val fractionalCleanupAge: Boolean = false,
    private val loopSamples: Int = MaintenanceRunStore.LOOP_SAMPLES,
) : MaintenanceStatusStorage {
    private val runs = MetadataDbMaintenanceRunStore(db)

    override fun readCatalogStatus(
        catalog: String,
        smallFileThresholdBytes: Long,
    ): CatalogMaintenanceSnapshot {
        val catalogId = db.resolveCatalogId(catalog)
        val tasks = MaintenanceTask.entries.filter { it != MaintenanceTask.VERIFY }
        val loops = tasks.filter { it.hasLoop && it !in looplessTasks }
        var catIdx = -1
        var hydrationIdx = -1
        var removalIdx = -1
        var smallIdx = -1
        val lastRunIndices = mutableMapOf<MaintenanceTask, Int>()
        val loopIndices = mutableMapOf<MaintenanceTask, Int>()

        val results =
            db.readBatch(catalog) {
                catIdx =
                    query(
                        """
                        SELECT name, snapshot_retention_seconds, consumer_floor,
                               earliest_snapshot_id, last_snapshot_id
                          FROM hog_catalog
                         WHERE catalog_id = :catalogId AND name = :catalog
                        """,
                        mapOf("catalogId" to catalogId, "catalog" to catalog),
                    )
                hydrationIdx =
                    query(
                        """
                        SELECT
                            (SELECT COUNT(*) FROM hog_data_file
                              WHERE catalog_id = :catalogId
                                AND end_snapshot IS NULL
                                AND stats_state = 'pending') AS pending_files,
                            (SELECT COUNT(*) FROM hog_data_file
                              WHERE catalog_id = :catalogId
                                AND end_snapshot IS NULL
                                AND stats_state = 'failed') AS failed_files
                        """,
                        mapOf("catalogId" to catalogId),
                    )
                removalIdx =
                    query(
                        """
                        SELECT COUNT(*) AS queued_removals,
                               MIN(scheduled_at) AS oldest_queued_at
                          FROM hog_file_removal
                         WHERE catalog_id = :catalogId AND drained_at IS NULL
                        """,
                        mapOf("catalogId" to catalogId),
                    )
                smallIdx =
                    query(
                        """
                        SELECT COUNT(*) AS small_files
                          FROM hog_data_file
                         WHERE catalog_id = :catalogId
                           AND end_snapshot IS NULL
                           AND file_size_bytes < :threshold
                        """,
                        mapOf("catalogId" to catalogId, "threshold" to smallFileThresholdBytes),
                    )
                tasks.forEach { task ->
                    lastRunIndices[task] =
                        query(
                            """
                            ${MetadataDbMaintenanceRunStore.RUN_SELECT}
                             WHERE catalog_id = :catalogId AND task = :task
                             ORDER BY run_id DESC
                             LIMIT 1
                            """,
                            mapOf("catalogId" to catalogId, "task" to task.wire),
                        )
                }
                loops.forEach { task ->
                    loopIndices[task] =
                        query(
                            """
                            SELECT started_at
                              FROM hog_maintenance_run
                             WHERE catalog_id = :catalogId
                               AND task = :task
                               AND run_trigger = 'loop'
                             ORDER BY run_id DESC
                             LIMIT :samples
                            """,
                            mapOf("catalogId" to catalogId, "task" to task.wire, "samples" to loopSamples),
                        )
                }
            }

        val catRow =
            results[catIdx].firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
        val hydrationRow = results[hydrationIdx].singleRow()
        val removalRow = results[removalIdx].singleRow()
        val smallFiles = results[smallIdx].singleRow().long("small_files")
        val lastRuns =
            buildMap {
                for ((task, idx) in lastRunIndices) {
                    results[idx].firstRow()?.let { put(task, MetadataDbMaintenanceRunStore.mapRun(catalog, it)) }
                }
            }
        val loopRuns =
            buildMap {
                for ((task, idx) in loopIndices) {
                    val times = results[idx].rows.map { it.instant("started_at") }
                    if (times.isNotEmpty()) put(task, times)
                }
            }

        return CatalogMaintenanceSnapshot(
            catalog = catRow.string("name"),
            retentionSeconds = catRow.longOrNull("snapshot_retention_seconds"),
            consumerFloor = catRow.bool("consumer_floor"),
            earliestSnapshotId = catRow.long("earliest_snapshot_id"),
            headSnapshotId = catRow.long("last_snapshot_id"),
            pendingFiles = hydrationRow.long("pending_files"),
            failedFiles = hydrationRow.long("failed_files"),
            queuedRemovals = removalRow.long("queued_removals"),
            oldestQueuedAt = removalRow.instantOrNull("oldest_queued_at"),
            smallFiles = smallFiles,
            lastRuns = lastRuns,
            loopRuns = loopRuns,
        )
    }

    override fun readCatalogRuns(
        catalog: String,
        task: MaintenanceTask?,
        before: Long?,
        limitPlusOne: Int,
    ): List<MaintenanceRun> = runs.history(catalog, task, before, limitPlusOne)
}
