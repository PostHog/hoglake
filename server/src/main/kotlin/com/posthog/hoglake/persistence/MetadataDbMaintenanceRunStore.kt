package com.posthog.hoglake.persistence

import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceRun
import com.posthog.hoglake.model.MaintenanceRunStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.wireObjectMapper
import io.github.oshai.kotlinlogging.KotlinLogging
import java.time.Instant

/**
 * Shared per-catalog `hog_maintenance_run` ledger backed by [MetadataDb].
 *
 * Runs identical SQL on PostgreSQL and converged SQLite (`hog_maintenance_run`).
 * Recording never rides the task's own transaction and never fails the task:
 * ledger write errors are logged and swallowed.
 */
class MetadataDbMaintenanceRunStore(
    private val db: MetadataDb,
) {
    private val log = KotlinLogging.logger {}

    /**
     * Run [body], recording an `ok` row on return or a `failed` row (with
     * [PartialResult.partial] when implemented) on throw. The exception is
     * always rethrown.
     */
    fun <T> recorded(
        catalog: String,
        task: MaintenanceTask,
        trigger: MaintenanceTrigger,
        clock: () -> Instant = Instant::now,
        body: () -> T,
    ): T {
        val startedAt = clock()
        val result =
            try {
                body()
            } catch (e: Throwable) {
                try {
                    record(
                        catalog = catalog,
                        task = task,
                        trigger = trigger,
                        startedAt = startedAt,
                        finishedAt = clock(),
                        status = MaintenanceRunStatus.FAILED,
                        error = MaintenanceRunStore.errorText(e),
                        result = (e as? PartialResult)?.partial,
                    )
                } catch (lapsed: HoglakeException.CommitOutcomeUnknown) {
                    if (lapsed.tokenLapsed) {
                        lapsed.addSuppressed(e)
                        throw lapsed
                    }
                }
                throw e
            }
        record(
            catalog = catalog,
            task = task,
            trigger = trigger,
            startedAt = startedAt,
            finishedAt = clock(),
            status = MaintenanceRunStatus.OK,
            error = null,
            result = result,
        )
        return result
    }

    /** Insert one ledger row for [catalog] (a dropped catalog silently records nothing). */
    fun record(
        catalog: String,
        task: MaintenanceTask,
        trigger: MaintenanceTrigger,
        startedAt: Instant,
        finishedAt: Instant,
        status: MaintenanceRunStatus,
        error: String?,
        result: Any?,
    ) {
        runCatching {
            val catalogId = db.resolveCatalogId(catalog)
            val d = db.dialect
            val resultJson = result?.let { RESULT_JSON.writeValueAsString(it) }
            val safeFinishedAt = if (finishedAt.isBefore(startedAt)) startedAt else finishedAt
            db.writeBatch(catalog, "maint-run-record") {
                execute(
                    """
                    INSERT INTO hog_maintenance_run
                        (catalog_id, task, run_trigger, started_at, finished_at, status, error, result)
                    SELECT catalog_id, :task, :trigger, :startedAt, :finishedAt, :status, :error,
                           ${d.jsonParam("result")}
                      FROM hog_catalog
                     WHERE catalog_id = :catalogId AND name = :catalog
                    """,
                    mapOf(
                        "catalogId" to catalogId,
                        "catalog" to catalog,
                        "task" to task.wire,
                        "trigger" to trigger.wire,
                        "startedAt" to startedAt,
                        "finishedAt" to safeFinishedAt,
                        "status" to status.wire,
                        "error" to (error ?: TypedNull.VARCHAR),
                        "result" to (resultJson ?: TypedNull.VARCHAR),
                    ),
                )
            }
        }.onFailure { e ->
            if (e is HoglakeException.CommitOutcomeUnknown && e.tokenLapsed) {
                throw e
            }
            log.warn(e) { "maintenance ledger: failed to record $task run for catalog '$catalog'" }
        }
    }

    /** Most recent run per task for [catalog], read in one consistent snapshot. */
    fun lastByTask(
        catalog: String,
        tasks: List<MaintenanceTask> = MaintenanceTask.entries,
    ): Map<MaintenanceTask, MaintenanceRun> {
        if (tasks.isEmpty()) return emptyMap()
        val catalogId = db.resolveCatalogId(catalog)
        val results =
            db.readBatch(catalog) {
                query(
                    "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                )
                tasks.forEach { task ->
                    query(
                        """
                        $RUN_SELECT
                         WHERE catalog_id = :catalogId AND task = :task
                         ORDER BY run_id DESC
                         LIMIT 1
                        """,
                        mapOf("catalogId" to catalogId, "task" to task.wire),
                    )
                }
            }
        if (results[0].firstRow() == null) {
            throw HoglakeException.NotFound("catalog '$catalog'")
        }
        return buildMap {
            tasks.forEachIndexed { idx, task ->
                results[idx + 1].firstRow()?.let { row -> put(task, mapRun(catalog, row)) }
            }
        }
    }

    /** Start times of the most recent loop runs per looping task for [catalog], newest first. */
    fun recentLoopRuns(
        catalog: String,
        tasks: List<MaintenanceTask> = MaintenanceTask.entries.filter { it.hasLoop },
        samples: Int = MaintenanceRunStore.LOOP_SAMPLES,
    ): Map<MaintenanceTask, List<Instant>> {
        if (tasks.isEmpty()) return emptyMap()
        val catalogId = db.resolveCatalogId(catalog)
        val results =
            db.readBatch(catalog) {
                query(
                    "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                )
                tasks.forEach { task ->
                    query(
                        """
                        SELECT started_at
                          FROM hog_maintenance_run
                         WHERE catalog_id = :catalogId AND task = :task AND run_trigger = 'loop'
                         ORDER BY run_id DESC
                         LIMIT :samples
                        """,
                        mapOf("catalogId" to catalogId, "task" to task.wire, "samples" to samples),
                    )
                }
            }
        if (results[0].firstRow() == null) {
            throw HoglakeException.NotFound("catalog '$catalog'")
        }
        return buildMap {
            tasks.forEachIndexed { idx, task ->
                val times = results[idx + 1].rows.map { it.instant("started_at") }
                if (times.isNotEmpty()) put(task, times)
            }
        }
    }

    /** Newest-first history for [catalog], optionally filtered by [task] and `run_id < before`. */
    fun history(
        catalog: String,
        task: MaintenanceTask?,
        before: Long?,
        limit: Int,
    ): List<MaintenanceRun> {
        val catalogId = db.resolveCatalogId(catalog)
        val predicates = mutableListOf("catalog_id = :catalogId")
        val params = mutableMapOf<String, Any?>("catalogId" to catalogId, "limit" to limit)
        if (task != null) {
            predicates += "task = :task"
            params["task"] = task.wire
        }
        if (before != null) {
            predicates += "run_id < :before"
            params["before"] = before
        }
        val results =
            db.readBatch(catalog) {
                query(
                    "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                )
                query(
                    """
                    $RUN_SELECT
                     WHERE ${predicates.joinToString(" AND ")}
                     ORDER BY run_id DESC
                     LIMIT :limit
                    """,
                    params,
                )
            }
        if (results[0].firstRow() == null) {
            throw HoglakeException.NotFound("catalog '$catalog'")
        }
        return results[1].rows.map { mapRun(catalog, it) }
    }

    /** Delete ledger rows older than [retentionSeconds] for [catalog]. */
    fun purge(
        catalog: String,
        retentionSeconds: Long,
    ): Int {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        var deleteIdx = -1
        val results =
            db.writeBatch(catalog, "maint-run-purge") {
                deleteIdx =
                    execute(
                        """
                        DELETE FROM hog_maintenance_run
                         WHERE catalog_id = :catalogId
                           AND started_at < ${d.nowMinusSecondsSql("retention")}
                        """,
                        mapOf("catalogId" to catalogId, "retention" to retentionSeconds),
                    )
            }
        return results[deleteIdx].affected.toInt()
    }

    internal companion object {
        private val RESULT_JSON: ObjectMapper = wireObjectMapper()

        internal const val RUN_SELECT: String =
            """
            SELECT run_id, task, run_trigger, started_at, finished_at, status, error,
                   CAST(result AS text) AS result_json
              FROM hog_maintenance_run
            """

        internal fun mapRun(
            catalog: String,
            row: MetadataRow,
        ): MaintenanceRun =
            MaintenanceRun(
                runId = row.long("run_id"),
                catalog = catalog,
                taskName = row.string("task"),
                trigger = MaintenanceTrigger.fromWire(row.string("run_trigger")),
                startedAt = row.instant("started_at"),
                finishedAt = row.instant("finished_at"),
                status = MaintenanceRunStatus.fromWire(row.string("status")),
                error = row.stringOrNull("error"),
                resultJson = row.stringOrNull("result_json"),
            )
    }
}
