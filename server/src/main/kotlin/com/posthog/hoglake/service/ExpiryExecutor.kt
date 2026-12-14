package com.posthog.hoglake.service

import com.posthog.hoglake.RequestAdmission
import com.posthog.hoglake.model.ExpiryResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.PartialResult
import io.github.oshai.kotlinlogging.KotlinLogging

/**
 * Pure floor-advance arithmetic shared by PostgreSQL ([ExpiryService]) and Hoglite
 * ([com.posthog.hoglake.hoglite.HogliteExpiry]).
 *
 * Computes the next retention floor bounded by:
 *   min(firstFresh ?: +inf, headSnapshotId, earliestSnapshotId + batchSize, minConsumerOffset ?: +inf)
 * and identifies [flooredByConsumer] iff the consumer offset strictly bound the sweep below
 * what time/head/batch alone would have allowed.
 */
internal data class ExpiryFloorPlan(
    val newEarliest: Long,
    val flooredByConsumer: String?,
    val shouldAdvance: Boolean,
) {
    companion object {
        fun compute(
            earliestSnapshotId: Long,
            headSnapshotId: Long,
            batchSize: Int,
            firstFresh: Long?,
            minOffset: Pair<String, Long>?,
        ): ExpiryFloorPlan {
            val batchCeiling =
                if (earliestSnapshotId > Long.MAX_VALUE - batchSize) {
                    Long.MAX_VALUE
                } else {
                    earliestSnapshotId + batchSize
                }
            val unfloored =
                minOf(
                    firstFresh ?: Long.MAX_VALUE,
                    headSnapshotId,
                    batchCeiling,
                )
            val candidate = minOf(unfloored, minOffset?.second ?: Long.MAX_VALUE)
            val flooredBy =
                minOffset
                    ?.takeIf { it.second < unfloored && unfloored > earliestSnapshotId }
                    ?.first
            val shouldAdvance = candidate > earliestSnapshotId
            return ExpiryFloorPlan(
                newEarliest = if (shouldAdvance) candidate else earliestSnapshotId,
                flooredByConsumer = flooredBy,
                shouldAdvance = shouldAdvance,
            )
        }
    }
}

/** What phase A (floor advance) committed. */
internal data class ExpiryAdvanceOutcome(
    val snapshotsExpired: Long,
    val newEarliest: Long,
    val flooredBy: String?,
    val offsetsReleased: Long,
    val halvings: Long = 0,
) {
    fun toResult(purge: ExpiryPurgeOutcome) =
        ExpiryResult(
            snapshotsExpired = snapshotsExpired,
            dataFilesQueued = purge.dataRows,
            deleteFilesQueued = purge.deleteRows,
            newEarliestSnapshotId = newEarliest,
            flooredByConsumer = flooredBy,
            offsetsReleased = offsetsReleased,
            dataFilesPurged = purge.dataRows,
            purgePages = purge.pages,
            purgeFailures = purge.failures,
            purgeTruncated = purge.truncated,
            purgeRemaining = purge.remaining,
            advanceHalvings = halvings,
            purgeHalvings = purge.halvings,
        )
}

/** Result of phase A (either committed advance or failure with any halvings already attempted). */
internal sealed interface ExpiryAdvanceAttempt {
    data class Succeeded(val outcome: ExpiryAdvanceOutcome) : ExpiryAdvanceAttempt

    data class Failed(val error: Throwable, val halvings: Long = 0) : ExpiryAdvanceAttempt
}

/** What phase B (ended-file purge) removed across both file arms plus the floor it observed. */
internal data class ExpiryPurgeOutcome(
    val dataRows: Long = 0,
    val deleteRows: Long = 0,
    val pages: Long = 0,
    val failures: Long = 0,
    val halvings: Long = 0,
    val truncated: Boolean = false,
    val remaining: Long? = 0,
    val floor: Long = 0,
)

/**
 * Database-specific persistence adapter for [ExpiryExecutor].
 *
 * Each adapter owns only the database-specific mechanics of recording a maintenance run,
 * resolving catalog pre-state, running phase A (floor advance) and phase B (paged file purge),
 * and any backend-specific metrics or post-sweep hooks.
 */
internal interface ExpiryStorage<C> {
    fun recorded(
        catalog: String,
        trigger: MaintenanceTrigger,
        block: () -> ExpiryResult,
    ): ExpiryResult

    /** Resolve opaque catalog context and the pre-sweep earliest snapshot floor. */
    fun prepare(catalog: String): Pair<C, Long>

    /** Run phase A (floor advance). Implementations may return [ExpiryAdvanceAttempt.Failed] or throw. */
    fun advanceFloor(
        catalog: String,
        context: C,
        batchSize: Int,
    ): ExpiryAdvanceAttempt

    /** Run phase B (ended-file purge). Runs unconditionally even when phase A failed. */
    fun purge(
        catalog: String,
        context: C,
        knownFloor: Long,
    ): ExpiryPurgeOutcome

    /** Optional hook for backend-specific purge metrics/gauges. */
    fun onPurgeMetrics(
        catalog: String,
        purge: ExpiryPurgeOutcome,
    ) {}

    /** Optional hook invoked when phase A failed and phase B completed. */
    fun onAdvanceError(
        catalog: String,
        error: Throwable,
        advanceHalvings: Long,
        purge: ExpiryPurgeOutcome,
    ) {}

    /** Optional post-sweep hook invoked after the ledger run succeeds (e.g. inline retirement). */
    fun onAfterSweep(
        catalog: String,
        trigger: MaintenanceTrigger,
        arrivedNanos: Long,
        result: ExpiryResult,
    ) {}
}

/**
 * Shared two-phase expiry orchestrator used by both PostgreSQL ([ExpiryService])
 * and Hoglite ([com.posthog.hoglake.hoglite.HogliteExpiry]).
 *
 * Owns batch-size validation, unconditional phase-B execution even when phase A fails,
 * partial-result preservation on phase-A failure (while keeping typed [HoglakeException]
 * errors unwrapped), metrics, consumer-floor warnings, and non-zero-work audit emission.
 */
internal object ExpiryExecutor {
    private val log = KotlinLogging.logger {}

    fun <C> runOnce(
        storage: ExpiryStorage<C>,
        catalog: String,
        batchSize: Int,
        trigger: MaintenanceTrigger,
    ): ExpiryResult {
        val arrived = RequestAdmission.current()?.enqueuedNanos ?: System.nanoTime()
        return storage.recorded(catalog, trigger) {
            runSweep(storage, catalog, batchSize)
        }.also { result ->
            storage.onAfterSweep(catalog, trigger, arrived, result)
        }
    }

    private fun <C> runSweep(
        storage: ExpiryStorage<C>,
        catalog: String,
        batchSize: Int,
    ): ExpiryResult {
        val (context, knownFloor) =
            try {
                if (batchSize <= 0) {
                    throw HoglakeException.Validation("batch size must be positive (got $batchSize)")
                }
                storage.prepare(catalog)
            } catch (e: Throwable) {
                Audit.event("expiry", catalog, null, Audit.failureOutcome(e), e.message)
                throw e
            }

        val advanceAttempt =
            try {
                storage.advanceFloor(catalog, context, batchSize)
            } catch (e: Throwable) {
                ExpiryAdvanceAttempt.Failed(e)
            }

        // Phase B runs unconditionally even when phase A failed so an existing below-floor
        // backlog continues draining. If phase B itself throws (e.g. a lapsed credential),
        // preserve the advance error on metrics, audit, and suppressed exceptions.
        val purge =
            try {
                storage.purge(catalog, context, knownFloor)
            } catch (e: Throwable) {
                if (advanceAttempt is ExpiryAdvanceAttempt.Failed) {
                    val a = advanceAttempt.error
                    Metrics.expiryAdvanceFailures(catalog)
                    Audit.event("expiry", catalog, null, Audit.failureOutcome(a), a.message)
                    if (a !== e) e.addSuppressed(a)
                }
                Audit.event("expiry", catalog, null, Audit.failureOutcome(e), e.message)
                throw e
            }

        Metrics.expiryPurgeRows(catalog, purge.dataRows + purge.deleteRows)
        Metrics.expiryPurgeFailures(catalog, purge.failures)
        storage.onPurgeMetrics(catalog, purge)
        if (purge.truncated) Metrics.expiryPurgeTruncated(catalog)

        if (advanceAttempt is ExpiryAdvanceAttempt.Failed) {
            val e = advanceAttempt.error
            Metrics.expiryAdvanceFailures(catalog)
            Audit.event("expiry", catalog, null, Audit.failureOutcome(e), e.message)
            storage.onAdvanceError(catalog, e, advanceAttempt.halvings, purge)
            val partial =
                ExpiryAdvanceOutcome(
                    snapshotsExpired = 0,
                    newEarliest = purge.floor,
                    flooredBy = null,
                    offsetsReleased = 0,
                    halvings = advanceAttempt.halvings,
                ).toResult(purge)
            throw if (e is HoglakeException) e else AdvanceFailed(e, partial)
        }

        val result = (advanceAttempt as ExpiryAdvanceAttempt.Succeeded).outcome.toResult(purge)
        result.flooredByConsumer?.let { consumer ->
            log.warn {
                "expiry for catalog '$catalog' floored by consumer '$consumer' " +
                    "(earliest stays at ${result.newEarliestSnapshotId})"
            }
        }
        Metrics.snapshotsExpired(catalog, result.snapshotsExpired)
        val zeroWork =
            result.snapshotsExpired == 0L && result.dataFilesQueued == 0L &&
                result.deleteFilesQueued == 0L && result.flooredByConsumer == null &&
                result.offsetsReleased == 0L && result.purgeFailures == 0L &&
                !result.purgeTruncated && result.advanceHalvings == 0L &&
                result.purgeHalvings == 0L
        if (zeroWork) {
            log.debug { "expiry sweep for catalog '$catalog': nothing to do" }
        } else {
            Audit.event(
                "expiry",
                catalog,
                null,
                outcome = "ok",
                detail =
                    "snapshots_expired=${result.snapshotsExpired} " +
                        "data_files_queued=${result.dataFilesQueued} " +
                        "delete_files_queued=${result.deleteFilesQueued} " +
                        "new_earliest=${result.newEarliestSnapshotId} " +
                        "offsets_released=${result.offsetsReleased} " +
                        "purge_pages=${result.purgePages} " +
                        "purge_failures=${result.purgeFailures} " +
                        "purge_truncated=${result.purgeTruncated} " +
                        "purge_remaining=${result.purgeRemaining} " +
                        "advance_halvings=${result.advanceHalvings} " +
                        "purge_halvings=${result.purgeHalvings}" +
                        (result.flooredByConsumer?.let { " floored_by_consumer=$it" } ?: ""),
            )
        }
        return result
    }

    /** Preserve phase B's partial result on failed runs without altering typed HTTP errors. */
    internal class AdvanceFailed(
        cause: Throwable,
        override val partial: ExpiryResult,
    ) : RuntimeException(cause.message, cause), PartialResult
}
