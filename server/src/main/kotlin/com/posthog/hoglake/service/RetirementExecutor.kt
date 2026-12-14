package com.posthog.hoglake.service

import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.RetirementResult
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.PartialResult
import io.github.oshai.kotlinlogging.KotlinLogging

/**
 * Failure thrown by a [RetirementStorage] sweep when at least some work had already been
 * tallied before the error occurred, so [RetirementExecutor] can emit metrics, audit the
 * partial counters, and surface a [PartialResult] to the maintenance ledger when batches committed.
 */
internal class RetirementSweepFailure(
    cause: Throwable,
    val partial: RetirementResult,
) : RuntimeException(cause.message, cause)

/**
 * Database-specific persistence adapter for [RetirementExecutor].
 *
 * Each adapter owns recording the run in the maintenance ledger and running its backend-specific
 * sweep (PostgreSQL single-flight lock + timeout-bounded batches vs Hoglite cursor-based OCC batches).
 */
internal interface RetirementStorage {
    fun recorded(
        catalog: String,
        trigger: MaintenanceTrigger,
        block: () -> RetirementResult,
    ): RetirementResult

    fun sweep(catalog: String): RetirementResult
}

/**
 * Shared retirement run orchestrator used by both PostgreSQL ([RetirementService])
 * and Hoglite ([com.posthog.hoglake.hoglite.HogliteRetirement]).
 *
 * Owns maintenance-ledger recording, retirement metrics, invariant-violation vs quiet-run
 * audit emission, and [PartialResult] propagation when a sweep fails after committing batches.
 */
internal object RetirementExecutor {
    private val log = KotlinLogging.logger {}

    fun runOnce(
        storage: RetirementStorage,
        catalog: String,
        trigger: MaintenanceTrigger,
    ): RetirementResult =
        storage.recorded(catalog, trigger) {
            runSweep(storage, catalog)
        }

    private fun runSweep(
        storage: RetirementStorage,
        catalog: String,
    ): RetirementResult {
        val result =
            try {
                storage.sweep(catalog)
            } catch (e: RetirementSweepFailure) {
                val cause = e.cause ?: e
                val partial = e.partial
                emitMetrics(catalog, partial)
                Audit.event("retirement", catalog, null, Audit.failureOutcome(cause), auditDetail(partial))
                if (partial.batches > 0) throw RetirementFailed(cause, partial)
                throw cause
            } catch (e: Throwable) {
                Audit.event("retirement", catalog, null, Audit.failureOutcome(e), e.message)
                throw e
            }
        emitMetrics(catalog, result)
        val quiet =
            result.rowsRetired == 0L && result.dvsRetired == 0L && result.timeouts == 0L &&
                result.skippedTables == 0L && result.skippedQueueFull == 0L &&
                result.skippedLocked == 0L && result.convoyed == 0L &&
                result.tablesRemaining == 0L
        if (quiet) {
            log.debug { "retirement sweep for catalog '$catalog': nothing eligible" }
        } else {
            Audit.event(
                "retirement",
                catalog,
                null,
                outcome = if (result.skippedTables > 0) "invariant_violation" else "ok",
                detail = auditDetail(result),
            )
        }
        return result
    }

    private fun emitMetrics(
        catalog: String,
        result: RetirementResult,
    ) {
        Metrics.rowsRetired(catalog, result.rowsRetired + result.dvsRetired)
        Metrics.retirementBatches(catalog, result.batches)
        Metrics.retirementTimeouts(catalog, result.timeouts)
        Metrics.retirementConvoyed(catalog, result.convoyed)
    }

    private fun auditDetail(result: RetirementResult): String =
        "tables=${result.tables} rows_retired=${result.rowsRetired} " +
            "dvs_retired=${result.dvsRetired} paths_queued=${result.pathsQueued} " +
            "batches=${result.batches} timeouts=${result.timeouts} " +
            "skipped_tables=${result.skippedTables} " +
            "skipped_queue_full=${result.skippedQueueFull} " +
            "convoyed=${result.convoyed} " +
            "skipped_locked=${result.skippedLocked} " +
            "tables_remaining=${result.tablesRemaining}"

    /** Preserve committed batches on a failed run's maintenance ledger row. */
    internal class RetirementFailed(
        cause: Throwable,
        override val partial: RetirementResult,
    ) : RuntimeException(cause.message, cause), PartialResult
}
