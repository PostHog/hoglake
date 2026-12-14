package com.posthog.hoglake.service

import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.observability.Audit
import io.github.oshai.kotlinlogging.KotlinLogging

/** One claimed row from a catalog's removal queue. */
internal data class CleanupEntry(
    val removalId: Long,
    val path: String,
    val reason: String?,
)

/** A row a settle fence did not match, read back so the miss can be classified. */
internal data class CleanupMissedRow(
    val removalId: Long,
    val path: String,
    val drainedOutcome: String?,
    val claimedBy: String?,
    val attemptedOutcome: String,
)

/** Cumulative counters across sub-batches / workers of one cleanup drain. */
internal data class CleanupTally(
    val removed: Long = 0,
    val missing: Long = 0,
    val stillReferenced: Long = 0,
    val objectsRemoved: Long = 0,
    val settledElsewhere: Long = 0,
) {
    operator fun plus(o: CleanupTally) =
        CleanupTally(
            removed + o.removed,
            missing + o.missing,
            stillReferenced + o.stillReferenced,
            objectsRemoved + o.objectsRemoved,
            settledElsewhere + o.settledElsewhere,
        )
}

/** Database outcome of settling one sub-batch's deletes, violations, and failures. */
internal data class CleanupSettleOutcome(
    val removed: Long,
    val missing: Long,
    val missedSettleCount: Long,
    val trueViolationIds: Set<Long>,
    val bumpedFailedIds: Set<Long>,
)

/**
 * Database-specific persistence adapter for [CleanupDrainExecutor].
 *
 * Each adapter owns only claiming rows, checking live/historical references,
 * releasing duplicate claims, and settling/bumping ledger rows. No transaction
 * ever spans object-store I/O.
 */
internal interface CleanupStorage {
    fun claim(
        worker: String,
        want: Int,
        staging: Boolean,
        afterId: Long,
    ): List<CleanupEntry>

    fun releaseClaims(
        worker: String,
        ids: List<Long>,
    )

    fun referencedPaths(paths: List<String>): Set<String>

    fun settleSubBatch(
        worker: String,
        drainedByOutcome: Map<String, List<Long>>,
        violations: List<CleanupEntry>,
        failed: List<CleanupEntry>,
        onMissedRows: (List<CleanupMissedRow>) -> Unit,
    ): CleanupSettleOutcome

    /** Optional hook invoked when a single-path object delete throws (e.g. to escalate fatal/poison errors). */
    fun onObjectDeleteError(error: Exception) {}
}

/**
 * Shared two-arm cleanup drain executor used by both PostgreSQL ([CleanupService])
 * and Hoglite ([com.posthog.hoglake.hoglite.HogliteCleanup]).
 *
 * Owns per-arm budgets (`bulk` vs `compaction_staging`), duplicate-claim dedup,
 * prefix & reference checks, S3 `deleteIfExists` / `deleteBatch`, missed-settle
 * classification (`registered` after delete -> invariant violation), and post-settle
 * audit emission.
 */
internal object CleanupDrainExecutor {
    private val log = KotlinLogging.logger {}

    private data class PathEvent(
        val action: String,
        val path: String,
        val outcome: String,
        val detail: String?,
    )

    fun drainArms(
        catalog: String,
        storage: CleanupStorage,
        objects: RemovalStore,
        worker: String,
        batchSize: Int,
        subBatchSize: Int,
        stagingSubBatch: Int,
        handled: MutableSet<Long>,
        dataPathPrefix: String? = null,
        trackAfterIds: Boolean = false,
    ): CleanupTally {
        var tally = CleanupTally()
        // One budget per arm so a deep bulk queue can never starve staging tickets.
        val budgets = mutableMapOf(false to batchSize, true to batchSize)
        val afterIds = mutableMapOf(false to 0L, true to 0L)
        while (budgets.values.any { it > 0 }) {
            var progressed = false
            for (staging in listOf(false, true)) {
                val budget = budgets.getValue(staging)
                val want = minOf(budget, if (staging) stagingSubBatch else subBatchSize)
                if (want <= 0) continue
                val claimed = storage.claim(worker, want, staging, afterIds.getValue(staging))
                if (claimed.isEmpty()) {
                    budgets[staging] = 0
                    continue
                }
                if (trackAfterIds) {
                    // Released rows wait for the next run instead of hiding higher queue ids.
                    afterIds[staging] = claimed.maxOf { it.removalId }
                }
                budgets[staging] = budget - claimed.size
                if (claimed.size == want) progressed = true
                val (fresh, again) = claimed.partition { handled.add(it.removalId) }
                if (again.isNotEmpty()) {
                    storage.releaseClaims(worker, again.map { it.removalId })
                    log.debug {
                        "cleanup: ${again.size} rows this run already handled were claimed again " +
                            "(a still-referenced skip releases its claim); released without a " +
                            "second touch"
                    }
                }
                if (fresh.isNotEmpty()) {
                    tally +=
                        drainSubBatch(
                            catalog = catalog,
                            storage = storage,
                            objects = objects,
                            worker = worker,
                            sub = fresh,
                            probeEachPath = staging,
                            dataPathPrefix = dataPathPrefix,
                        )
                }
            }
            if (!progressed) return tally
        }
        return tally
    }

    private fun drainSubBatch(
        catalog: String,
        storage: CleanupStorage,
        objects: RemovalStore,
        worker: String,
        sub: List<CleanupEntry>,
        probeEachPath: Boolean,
        dataPathPrefix: String?,
    ): CleanupTally {
        val referenced = storage.referencedPaths(sub.map { it.path })
        val violations = mutableListOf<CleanupEntry>()
        val outsidePrefix = mutableListOf<CleanupEntry>()
        val survivors = mutableListOf<CleanupEntry>()
        for (entry in sub) {
            when {
                dataPathPrefix != null && !pathStaysUnder(entry.path, dataPathPrefix) -> outsidePrefix += entry
                entry.path in referenced -> violations += entry
                else -> survivors += entry
            }
        }

        val drainedByOutcome = mapOf("deleted" to mutableListOf<Long>(), "absent" to mutableListOf())
        val failed = mutableListOf<CleanupEntry>()
        failed += outsidePrefix
        val removedPaths = LinkedHashSet<String>()

        if (probeEachPath) {
            for (entry in survivors) {
                try {
                    when (objects.deleteIfExists(entry.path)) {
                        RemovalStore.Outcome.REMOVED -> {
                            removedPaths += entry.path
                            drainedByOutcome.getValue("deleted") += entry.removalId
                        }
                        RemovalStore.Outcome.MISSING -> {
                            log.info { "cleanup: '${entry.path}' already gone; draining queue row" }
                            drainedByOutcome.getValue("absent") += entry.removalId
                        }
                    }
                } catch (e: Exception) {
                    storage.onObjectDeleteError(e)
                    log.error(e) {
                        "cleanup: delete failed for '${entry.path}' " +
                            "(removal_id ${entry.removalId}); leaving queued"
                    }
                    failed += entry
                }
            }
        } else if (survivors.isNotEmpty()) {
            val rowsByPath = survivors.groupBy { it.path }
            val failures = objects.deleteBatch(rowsByPath.keys)
            for ((path, rows) in rowsByPath) {
                val failure = failures[path]
                if (failure == null) {
                    removedPaths += path
                    drainedByOutcome.getValue("deleted") += rows.map { it.removalId }
                } else {
                    log.error {
                        "cleanup: batched delete failed for '$path' (removal_id " +
                            rows.joinToString { it.removalId.toString() } +
                            "): $failure; leaving queued"
                    }
                    failed += rows
                }
            }
        }

        val events = mutableListOf<PathEvent>()
        val missedViolationEvents = mutableListOf<PathEvent>()
        var registeredAfterDelete = 0L

        fun classifyMissed(rows: List<CleanupMissedRow>) {
            for (row in rows) {
                if (row.drainedOutcome == "registered" && row.path in removedPaths) {
                    log.error {
                        "cleanup: removal_id ${row.removalId} path '${row.path}' was " +
                            "settled 'registered' by a compaction group AFTER this " +
                            "sub-batch deleted the object — invariant violation"
                    }
                    val ev =
                        PathEvent(
                            "cleanup_violation",
                            row.path,
                            "invariant_violation",
                            "removal_id=${row.removalId} registered after this drain deleted the object",
                        )
                    events += ev
                    missedViolationEvents += ev
                    registeredAfterDelete++
                } else if (row.claimedBy != null && row.claimedBy != worker) {
                    log.warn {
                        "cleanup: removal_id ${row.removalId} is now claimed by " +
                            "'${row.claimedBy}' rather than '$worker' — this worker's " +
                            "lease lapsed while it was working; the new claimant settles it"
                    }
                } else {
                    log.warn {
                        "cleanup: removal_id ${row.removalId} was settled by another " +
                            "writer ('${row.drainedOutcome}') before this sub-batch " +
                            "could; leaving it alone and not counting it as '${row.attemptedOutcome}'"
                    }
                }
            }
        }

        val settled =
            try {
                storage.settleSubBatch(worker, drainedByOutcome, violations, failed, ::classifyMissed)
            } catch (e: Throwable) {
                // Flush confirmed registered-after-delete audit events even if later attempt
                // bookkeeping fails, since the S3 delete and the competing registration already happened.
                for (ev in missedViolationEvents) {
                    runCatching { Audit.event(ev.action, catalog, ev.path, outcome = ev.outcome, detail = ev.detail) }
                }
                throw e
            }

        for (entry in violations) {
            if (entry.removalId in settled.trueViolationIds) {
                log.error {
                    "cleanup: path '${entry.path}' (removal_id ${entry.removalId}) is " +
                        "still referenced by the catalog — invariant violation; skipping"
                }
                events +=
                    PathEvent(
                        "cleanup_violation",
                        entry.path,
                        "invariant_violation",
                        "removal_id=${entry.removalId} still referenced; not deleted",
                    )
            }
        }

        if (dataPathPrefix != null) {
            for (entry in outsidePrefix) {
                if (entry.removalId in settled.bumpedFailedIds) {
                    log.error {
                        "cleanup: path '${entry.path}' (removal_id ${entry.removalId}) is outside catalog " +
                            "'$catalog' data_path '$dataPathPrefix' — refusing to delete"
                    }
                    events +=
                        PathEvent(
                            "cleanup_violation",
                            entry.path,
                            "invariant_violation",
                            "removal_id=${entry.removalId} outside catalog data_path; not deleted",
                        )
                }
            }
        }

        for (path in removedPaths) {
            events += PathEvent("file_deleted", path, "ok", null)
        }
        for (e in events) {
            Audit.event(e.action, catalog, e.path, outcome = e.outcome, detail = e.detail)
        }

        val settledElsewhere =
            settled.missedSettleCount +
                (violations.size - settled.trueViolationIds.size) +
                (failed.size - settled.bumpedFailedIds.size)

        return CleanupTally(
            removed = settled.removed,
            missing = settled.missing,
            stillReferenced = settled.trueViolationIds.size.toLong() + registeredAfterDelete,
            objectsRemoved = removedPaths.size.toLong(),
            settledElsewhere = settledElsewhere,
        )
    }
}
