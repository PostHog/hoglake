package com.posthog.hoglake.service

import com.posthog.hoglake.compaction.CompactionGrouping
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.InstanceMaintenanceStatus
import com.posthog.hoglake.model.LoopObservation
import com.posthog.hoglake.model.MaintenanceBacklog
import com.posthog.hoglake.model.MaintenanceRun
import com.posthog.hoglake.model.MaintenanceRunPage
import com.posthog.hoglake.model.MaintenanceStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTaskStatus
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.MaintenanceRunStore
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import java.time.Duration
import java.time.Instant

/** Raw catalog maintenance snapshot returned by a [MaintenanceStatusStorage] adapter. */
internal data class CatalogMaintenanceSnapshot(
    val catalog: String,
    val retentionSeconds: Long?,
    val consumerFloor: Boolean,
    val earliestSnapshotId: Long,
    val headSnapshotId: Long,
    val pendingFiles: Long?,
    val failedFiles: Long?,
    val queuedRemovals: Long?,
    val oldestQueuedAt: Instant?,
    val smallFiles: Long?,
    val lastRuns: Map<MaintenanceTask, MaintenanceRun>,
    val loopRuns: Map<MaintenanceTask, List<Instant>>,
    val sampledAt: Instant? = null,
    val sampleStartedAt: Instant? = null,
    val sampledSnapshotId: Long? = null,
    val sampleReanchored: Int? = null,
)

/**
 * Database-specific persistence adapter for per-catalog [MaintenanceStatusService] reads.
 *
 * [MaintenanceStatusService] owns cadence observation (`observe`), limit validation,
 * pagination, and response assembly; each adapter owns only its SQL reads.
 */
internal interface MaintenanceStatusStorage {
    /** Tasks with no background loop on this backend (report null `loopIntervalMs` and null `loop`). */
    val looplessTasks: Set<MaintenanceTask> get() = emptySet()

    /** True to format cleanup backlog age with millisecond fractions (Hoglite); false for whole seconds (PostgreSQL). */
    val fractionalCleanupAge: Boolean get() = false

    fun readCatalogStatus(
        catalog: String,
        smallFileThresholdBytes: Long,
    ): CatalogMaintenanceSnapshot

    fun readCatalogRuns(
        catalog: String,
        task: MaintenanceTask?,
        before: Long?,
        limitPlusOne: Int,
    ): List<MaintenanceRun>
}

internal class PostgresMaintenanceStatusStorage(
    private val jdbi: Jdbi,
    private val minInputFiles: Int,
    private val maxInputFiles: Int,
    private val runStore: MaintenanceRunStore,
) : MaintenanceStatusStorage {
    override fun readCatalogStatus(
        catalog: String,
        smallFileThresholdBytes: Long,
    ): CatalogMaintenanceSnapshot =
        jdbi.inTransactionUnchecked { h ->
            h.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            val cat = CatalogRepo.require(h, catalog)
            snapshotOf(
                cat = cat,
                published = MaintenanceSummarySampler.read(h, listOf(cat.catalogId))[cat.catalogId],
                runs = runStore.lastByTask(h, cat.catalogId),
                loopRuns = runStore.recentLoopRuns(h, cat.catalogId),
                smallFileThresholdBytes = smallFileThresholdBytes,
                minInputFiles = minInputFiles,
                maxInputFiles = maxInputFiles,
            )
        }

    override fun readCatalogRuns(
        catalog: String,
        task: MaintenanceTask?,
        before: Long?,
        limitPlusOne: Int,
    ): List<MaintenanceRun> =
        jdbi.inTransactionUnchecked { h ->
            val cat = CatalogRepo.require(h, catalog)
            runStore.history(h, cat.catalogId, task, before, limitPlusOne)
        }

    internal companion object {
        fun snapshotOf(
            cat: CatalogInfo,
            published: MaintenanceSummarySampler.Published?,
            runs: Map<MaintenanceTask, MaintenanceRun>,
            loopRuns: Map<MaintenanceTask, List<Instant>>,
            smallFileThresholdBytes: Long,
            minInputFiles: Int,
            maxInputFiles: Int,
        ): CatalogMaintenanceSnapshot {
            val valid =
                published?.takeIf {
                    it.sample.targetBytes == smallFileThresholdBytes &&
                        it.sample.minInputFiles == minInputFiles &&
                        it.sample.maxInputFiles == maxInputFiles
                }
            val sample = valid?.sample
            return CatalogMaintenanceSnapshot(
                catalog = cat.name,
                retentionSeconds = cat.snapshotRetentionSeconds,
                consumerFloor = cat.consumerFloor,
                earliestSnapshotId = cat.earliestSnapshotId,
                headSnapshotId = cat.headSnapshotId,
                pendingFiles = sample?.pendingFiles,
                failedFiles = sample?.failedFiles,
                queuedRemovals = sample?.queuedRemovals,
                oldestQueuedAt = sample?.oldestQueuedAt,
                smallFiles = sample?.smallFiles,
                lastRuns = runs,
                loopRuns = loopRuns,
                sampledAt = valid?.sampledAt,
                sampleStartedAt = sample?.startedAt,
                sampledSnapshotId = sample?.snapshotId,
                sampleReanchored = sample?.reanchors,
            )
        }
    }
}

/**
 * Dashboard reads touch only catalog identity, persisted summaries and
 * bounded latest-run index lookups. NEVER scan the manifest on this path.
 * Backlogs are the last completed sampling window; absent means warming
 * up, not zero. Catalog head/options and run history remain current.
 */
class MaintenanceStatusService private constructor(
    private val storage: MaintenanceStatusStorage,
    private val fleetJdbi: Jdbi?,
    private val fleetRunStore: MaintenanceRunStore?,
    private val hydratorIntervalMs: Long,
    private val expiryIntervalMs: Long,
    private val cleanupIntervalMs: Long,
    private val compactionIntervalMs: Long,
    /**
     * NOT defaulted, unlike everything else optional on this class.
     * The value is what `GET /maintenance/status` reports as
     * retirement's `loop_interval_ms`, and a default of 0 would let
     * App forget to wire it while the endpoint kept answering
     * "disabled" — which is a claim about the fleet that nothing
     * would contradict. Making it required means the compiler asks.
     */
    private val retirementIntervalMs: Long,
    /** Required for retirement's reason: a default would let App forget to wire it. */
    private val reindexIntervalMs: Long,
    private val smallFileThresholdBytes: Long,
    private val minInputFiles: Int = CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    private val maxInputFiles: Int = CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
) : MaintenanceStatusBackend {
    constructor(
        jdbi: Jdbi,
        hydratorIntervalMs: Long,
        expiryIntervalMs: Long,
        cleanupIntervalMs: Long,
        compactionIntervalMs: Long,
        retirementIntervalMs: Long,
        reindexIntervalMs: Long,
        smallFileThresholdBytes: Long,
        minInputFiles: Int = CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
        maxInputFiles: Int = CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
        runStore: MaintenanceRunStore = MaintenanceRunStore(jdbi),
    ) : this(
        storage = PostgresMaintenanceStatusStorage(jdbi, minInputFiles, maxInputFiles, runStore),
        fleetJdbi = jdbi,
        fleetRunStore = runStore,
        hydratorIntervalMs = hydratorIntervalMs,
        expiryIntervalMs = expiryIntervalMs,
        cleanupIntervalMs = cleanupIntervalMs,
        compactionIntervalMs = compactionIntervalMs,
        retirementIntervalMs = retirementIntervalMs,
        reindexIntervalMs = reindexIntervalMs,
        smallFileThresholdBytes = smallFileThresholdBytes,
        minInputFiles = minInputFiles,
        maxInputFiles = maxInputFiles,
    )

    override fun status(catalog: String): MaintenanceStatus =
        assembleSnapshot(
            storage.readCatalogStatus(catalog, smallFileThresholdBytes),
            storage.looplessTasks,
            storage.fractionalCleanupAge,
        )

    fun instanceStatus(
        after: String? = null,
        limit: Int = 50,
    ): InstanceMaintenanceStatus {
        val db = requireNotNull(fleetJdbi) { "instanceStatus requires PostgreSQL fleet storage" }
        val runs = requireNotNull(fleetRunStore)
        val cap = validateLimit(limit).coerceAtMost(100)
        return db.inTransactionUnchecked { h ->
            h.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            val rows = CatalogRepo.page(h, after, cap + 1)
            val page = rows.take(cap)
            val ids = page.map { it.catalogId }
            val summaries = MaintenanceSummarySampler.read(h, ids)
            val lastByTask = runs.lastByTaskAll(h, ids)
            val loopRuns = runs.recentLoopRunsAll(h, ids)
            InstanceMaintenanceStatus(
                catalogs =
                    page.map { cat ->
                        assembleSnapshot(
                            PostgresMaintenanceStatusStorage.snapshotOf(
                                cat = cat,
                                published = summaries[cat.catalogId],
                                runs =
                                    MaintenanceTask.entries.mapNotNull { task ->
                                        lastByTask[cat.name to task]?.let { task to it }
                                    }.toMap(),
                                loopRuns =
                                    MaintenanceTask.entries.mapNotNull { task ->
                                        loopRuns[cat.name to task]?.let { task to it }
                                    }.toMap(),
                                smallFileThresholdBytes = smallFileThresholdBytes,
                                minInputFiles = minInputFiles,
                                maxInputFiles = maxInputFiles,
                            ),
                            looplessTasks = emptySet(),
                            fractionalCleanupAge = false,
                        )
                    },
                hasMore = rows.size > cap,
                nextAfter = page.lastOrNull()?.name?.takeIf { rows.size > cap },
            )
        }
    }

    /**
     * What the ledger says about [task]'s loop, fleet-wide.
     *
     * The interval is the MEDIAN gap, not the mean: one slow sweep, one
     * pod restart or one row that landed late must not move the number
     * an operator reads as the rhythm.
     */
    private fun observe(
        task: MaintenanceTask,
        loopRuns: List<Instant>,
        now: Instant,
    ): LoopObservation? {
        if (!task.hasLoop) return null
        val lastRunAt = loopRuns.maxOrNull()
        val gaps =
            loopRuns.sortedDescending()
                .zipWithNext { newer, older -> Duration.between(older, newer).toMillis() }
                .filter { it > 0 }
                .sorted()
        val median = gaps.getOrNull(gaps.size / 2)?.takeIf { task.loopRecordsEverySweep }
        // A cadence describes what the loop is doing NOW, so it survives
        // only while runs keep arriving at it. Without this, a loop that
        // stopped an hour ago would still read "every 1m" — the same
        // class of confident wrong answer as reading it off local config.
        val live =
            median != null &&
                lastRunAt != null &&
                Duration.between(lastRunAt, now).toMillis() <=
                maxOf(median * STALE_GAP_MULTIPLE, MIN_STALE_WINDOW_MS)
        return LoopObservation(
            intervalMs = median.takeIf { live },
            lastRunAt = lastRunAt,
            recordsEverySweep = task.loopRecordsEverySweep,
        )
    }

    private fun assembleSnapshot(
        snap: CatalogMaintenanceSnapshot,
        looplessTasks: Set<MaintenanceTask>,
        fractionalCleanupAge: Boolean,
    ): MaintenanceStatus {
        val now = Instant.now()

        fun loop(task: MaintenanceTask): LoopObservation? =
            if (task in looplessTasks) null else observe(task, snap.loopRuns[task].orEmpty(), now)

        fun interval(
            task: MaintenanceTask,
            configuredMs: Long,
        ): Long? = if (task in looplessTasks) null else configuredMs

        val oldestQueuedAgeSeconds =
            snap.oldestQueuedAt?.let {
                val delta = Duration.between(it, now)
                if (fractionalCleanupAge) {
                    delta.toMillis().coerceAtLeast(0L) / 1000.0
                } else {
                    delta.seconds.coerceAtLeast(0L).toDouble()
                }
            }

        return MaintenanceStatus(
            catalog = snap.catalog,
            sampledAt = snap.sampledAt,
            sampleStartedAt = snap.sampleStartedAt,
            sampledSnapshotId = snap.sampledSnapshotId,
            sampleReanchored = snap.sampleReanchored,
            tasks =
                listOf(
                    MaintenanceTaskStatus(
                        MaintenanceTask.HYDRATOR,
                        interval(MaintenanceTask.HYDRATOR, hydratorIntervalMs),
                        snap.lastRuns[MaintenanceTask.HYDRATOR],
                        MaintenanceBacklog.HydratorBacklog(snap.pendingFiles, snap.failedFiles),
                        loop(MaintenanceTask.HYDRATOR),
                    ),
                    MaintenanceTaskStatus(
                        MaintenanceTask.EXPIRY,
                        interval(MaintenanceTask.EXPIRY, expiryIntervalMs),
                        snap.lastRuns[MaintenanceTask.EXPIRY],
                        MaintenanceBacklog.ExpiryBacklog(
                            snap.retentionSeconds,
                            snap.consumerFloor,
                            snap.earliestSnapshotId,
                            snap.headSnapshotId,
                        ),
                        loop(MaintenanceTask.EXPIRY),
                    ),
                    MaintenanceTaskStatus(
                        MaintenanceTask.CLEANUP,
                        interval(MaintenanceTask.CLEANUP, cleanupIntervalMs),
                        snap.lastRuns[MaintenanceTask.CLEANUP],
                        MaintenanceBacklog.CleanupBacklog(
                            snap.queuedRemovals,
                            oldestQueuedAgeSeconds,
                        ),
                        loop(MaintenanceTask.CLEANUP),
                    ),
                    MaintenanceTaskStatus(
                        MaintenanceTask.COMPACTION,
                        interval(MaintenanceTask.COMPACTION, compactionIntervalMs),
                        snap.lastRuns[MaintenanceTask.COMPACTION],
                        MaintenanceBacklog.CompactionBacklog(snap.smallFiles, smallFileThresholdBytes),
                        loop(MaintenanceTask.COMPACTION),
                    ),
                    // Appended, never inserted: the task list's ORDER is
                    // what the webui's matrix and every positional test
                    // read, and a new task in the middle silently
                    // renumbers both. #261 removing `verify` from in
                    // front of this entry is the same hazard in reverse
                    // — it moved retirement from index 5 to 4, and the
                    // positional assertions moved with it.
                    MaintenanceTaskStatus(
                        MaintenanceTask.RETIREMENT,
                        interval(MaintenanceTask.RETIREMENT, retirementIntervalMs),
                        snap.lastRuns[MaintenanceTask.RETIREMENT],
                        // No backlog number, and see
                        // MaintenanceBacklog.RetirementBacklog for why:
                        // the honest one is a manifest scan, which this
                        // path may never do.
                        MaintenanceBacklog.RetirementBacklog,
                        loop(MaintenanceTask.RETIREMENT),
                    ),
                    // Appended, for the reason above. The run is
                    // instance-wide and recorded against every catalog,
                    // so every catalog's panel shows the same last run.
                    // `loop_interval_ms` is the POLL, not the hourly
                    // cadence; `loop` (the ledger) reads ~1 h.
                    MaintenanceTaskStatus(
                        MaintenanceTask.REINDEX,
                        interval(MaintenanceTask.REINDEX, reindexIntervalMs),
                        snap.lastRuns[MaintenanceTask.REINDEX],
                        MaintenanceBacklog.ReindexBacklog,
                        loop(MaintenanceTask.REINDEX),
                    ),
                ),
        )
    }

    override fun runs(
        catalog: String,
        task: MaintenanceTask?,
        before: Long?,
        limit: Int,
    ): MaintenanceRunPage {
        val cap = validateLimit(limit)
        return page(storage.readCatalogRuns(catalog, task, before, cap + 1), cap)
    }

    fun instanceRuns(
        task: MaintenanceTask?,
        before: Long?,
        limit: Int,
    ): MaintenanceRunPage {
        val db = requireNotNull(fleetJdbi) { "instanceRuns requires PostgreSQL fleet storage" }
        val runs = requireNotNull(fleetRunStore)
        val cap = validateLimit(limit)
        return db.inTransactionUnchecked { h -> page(runs.historyAll(h, task, before, cap + 1), cap) }
    }

    private fun validateLimit(limit: Int): Int {
        if (limit <= 0) throw HoglakeException.Validation("limit must be positive (got $limit)")
        return limit.coerceAtMost(MAX_LIMIT)
    }

    private fun page(
        rows: List<MaintenanceRun>,
        limit: Int,
    ) = MaintenanceRunPage(rows.take(limit), rows.size > limit)

    companion object {
        const val MAX_LIMIT = 500

        /**
         * How many of its own gaps a loop may miss before its cadence
         * stops being reported. Loops sleep their interval AFTER the
         * body (BackgroundLoops), so the real gap is interval + run
         * duration and a slow sweep must not read as a stopped loop.
         */
        const val STALE_GAP_MULTIPLE = 3

        /** Floor on that window, so a sub-second loop cannot flap. */
        const val MIN_STALE_WINDOW_MS = 30_000L

        internal fun forStorage(
            storage: MaintenanceStatusStorage,
            hydratorIntervalMs: Long = 0,
            expiryIntervalMs: Long,
            cleanupIntervalMs: Long,
            compactionIntervalMs: Long,
            retirementIntervalMs: Long,
            reindexIntervalMs: Long = 0,
            smallFileThresholdBytes: Long,
        ): MaintenanceStatusBackend =
            MaintenanceStatusService(
                storage = storage,
                fleetJdbi = null,
                fleetRunStore = null,
                hydratorIntervalMs = hydratorIntervalMs,
                expiryIntervalMs = expiryIntervalMs,
                cleanupIntervalMs = cleanupIntervalMs,
                compactionIntervalMs = compactionIntervalMs,
                retirementIntervalMs = retirementIntervalMs,
                reindexIntervalMs = reindexIntervalMs,
                smallFileThresholdBytes = smallFileThresholdBytes,
            )
    }
}
