package com.posthog.hoglake.service

import com.posthog.hoglake.Config
import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.model.CleanupResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.persistence.PartialResult
import io.github.oshai.kotlinlogging.KotlinLogging
import java.time.Instant
import java.util.UUID

/**
 * Shared [CleanupBackend] over [MetadataDb] on the converged `hog_*` schema.
 *
 * Delegates two-arm removal draining to [CleanupDrainExecutor] and runs the
 * post-drain ledger/receipt retention purges using identical SQL across
 * PostgreSQL and converged SQLite. No transaction ever spans object-store I/O.
 */
class MetadataDbCleanupBackend(
    private val db: MetadataDb,
    private val removalStore: RemovalStore,
    private val removalLedgerRetentionSeconds: Long = DEFAULT_REMOVAL_LEDGER_RETENTION_SECONDS,
    private val maintenanceLedgerRetentionSeconds: Long = DEFAULT_MAINTENANCE_LEDGER_RETENTION_SECONDS,
    private val receiptRetentionSeconds: Long = DEFAULT_RECEIPT_RETENTION_SECONDS,
    private val receiptPurgePage: Int = CleanupService.RECEIPT_PURGE_PAGE,
    private val receiptPurgeBudgetMs: Long = CleanupService.RECEIPT_PURGE_BUDGET_MS,
    private val claimLeaseSeconds: Long = DEFAULT_CLAIM_LEASE_SECONDS,
    private val stagingGraceSeconds: Long = DEFAULT_STAGING_GRACE_SECONDS,
    private val subBatchSize: Int = DEFAULT_SUB_BATCH_SIZE,
    private val stagingSubBatch: Int = CleanupService.STAGING_SUB_BATCH,
    private val workerIdPrefix: String = CleanupService.defaultWorkerIdPrefix(),
    private val resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
    private val checkBindingHealthy: ((String) -> Unit)? = null,
) : CleanupBackend {
    constructor(
        cfg: Config,
        db: MetadataDb,
        removalStore: RemovalStore,
        resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
        checkBindingHealthy: ((String) -> Unit)? = null,
    ) : this(
        db = db,
        removalStore = removalStore,
        removalLedgerRetentionSeconds = cfg.removalLedgerRetentionSeconds,
        maintenanceLedgerRetentionSeconds = cfg.maintenanceLedgerRetentionSeconds,
        receiptRetentionSeconds = cfg.receiptRetentionSeconds,
        claimLeaseSeconds = cfg.cleanupClaimLeaseSeconds,
        stagingGraceSeconds = cfg.cleanupStagingGraceSeconds,
        subBatchSize = cfg.cleanupSubBatchSize,
        resolveExpectedDataPath = resolveExpectedDataPath,
        checkBindingHealthy = checkBindingHealthy,
    )

    private val reader = MetadataDbCatalogReader(db)
    private val runs = MetadataDbMaintenanceRunStore(db)
    private val log = KotlinLogging.logger {}

    override fun runOnce(
        catalog: String,
        batchSize: Int,
        trigger: MaintenanceTrigger,
    ): CleanupResult =
        db.inOperation(catalog, "cleanup") {
            runs.recorded(catalog, MaintenanceTask.CLEANUP, trigger) {
                doRunOnce(catalog, batchSize).also { Metrics.filesRemoved(catalog, it.objectsRemoved) }
            }
        }

    private fun doRunOnce(
        catalog: String,
        batchSize: Int,
    ): CleanupResult {
        if (batchSize <= 0) {
            throw HoglakeException.Validation("batch size must be positive (got $batchSize)")
        }
        val cat = reader.requireCatalog(catalog)
        val cid = cat.catalogId
        val expectedDataPath =
            if (resolveExpectedDataPath != null) {
                resolveExpectedDataPath.invoke(catalog, cat)
            } else if (db.dialect.engine == DbEngine.SQLITE) {
                throw HoglakeException.DataPathUnverified(
                    "cleanup requires a verified trusted data_path resolver on single-tenant SQLite",
                )
            } else {
                cat.dataPath
            }
        val dataPathPrefix = expectedDataPath.trimEnd('/') + "/"
        val worker = "$workerIdPrefix:${UUID.randomUUID()}"
        val objects = removalStore.forCatalog(catalog, expectedDataPath)
        val total =
            CleanupDrainExecutor.drainArms(
                catalog = catalog,
                storage = DbCleanupStorage(catalog, cid),
                objects = objects,
                worker = worker,
                batchSize = batchSize,
                subBatchSize = subBatchSize,
                stagingSubBatch = stagingSubBatch,
                handled = mutableSetOf(),
                dataPathPrefix = dataPathPrefix,
                trackAfterIds = true,
            )

        val ledgerFailure =
            try {
                purgeMaintenanceLedger(catalog, cid)
                null
            } catch (e: Exception) {
                requireOrdinaryPurgeFailure(catalog, e)
                e
            }
        val receipts =
            try {
                val receipts =
                    try {
                        purgeCommitReceipts(catalog, cid, cat.snapshotRetentionSeconds)
                    } catch (e: Exception) {
                        requireOrdinaryPurgeFailure(catalog, e)
                        if (partlyApplied(e)) throw e
                        log.warn(e) {
                            "cleanup: the commit-receipt retention purge failed for catalog '$catalog'; " +
                                "the drain itself is unaffected and the next run retries"
                        }
                        ReceiptPurge(failures = 1)
                    }
                Metrics.commitReceiptPurgeFailures(catalog, receipts.failures)
                val drainedFailure = purgeDrainedLedger(catalog, cid)
                if (partlyApplied(drainedFailure) && !partlyApplied(ledgerFailure)) throw drainedFailure!!
                if (ledgerFailure != null && drainedFailure != null) {
                    suppressOnce(ledgerFailure, drainedFailure)
                }
                receipts
            } catch (e: Throwable) {
                if (ledgerFailure == null) throw e
                if (e !is Exception || terminalPurgeFailure(e) || (partlyApplied(e) && !partlyApplied(ledgerFailure))) {
                    suppressOnce(e, ledgerFailure)
                    throw e
                }
                suppressOnce(ledgerFailure, e)
                throw ledgerFailure
            }
        if (ledgerFailure != null) {
            throw if (ledgerFailure is HoglakeException) {
                ledgerFailure
            } else {
                HygieneFailed(ledgerFailure, cleanupResult(total, receipts))
            }
        }
        return cleanupResult(total, receipts)
    }

    private fun cleanupResult(
        total: CleanupTally,
        receipts: ReceiptPurge,
    ): CleanupResult =
        CleanupResult(
            total.removed,
            total.missing,
            total.stillReferenced,
            total.objectsRemoved,
            total.settledElsewhere,
            deadlineSkipped = 0,
            receiptsPurged = receipts.purged,
            receiptsPurgeFailures = receipts.failures,
        )

    private class HygieneFailed(
        cause: Throwable,
        override val partial: CleanupResult,
    ) : RuntimeException(cause.message, cause), PartialResult

    private inner class DbCleanupStorage(
        private val catalog: String,
        private val cid: Long,
    ) : CleanupStorage {
        override fun claim(
            worker: String,
            want: Int,
            staging: Boolean,
            afterId: Long,
        ): List<CleanupEntry> = this@MetadataDbCleanupBackend.claim(catalog, cid, worker, want, staging, afterId)

        override fun releaseClaims(
            worker: String,
            ids: List<Long>,
        ) = this@MetadataDbCleanupBackend.releaseClaims(catalog, cid, worker, ids)

        override fun referencedPaths(paths: List<String>): Set<String> =
            this@MetadataDbCleanupBackend.referencedPaths(catalog, cid, paths)

        override fun onObjectDeleteError(error: Exception) = requireOrdinaryPurgeFailure(catalog, error)

        override fun settleSubBatch(
            worker: String,
            drainedByOutcome: Map<String, List<Long>>,
            violations: List<CleanupEntry>,
            failed: List<CleanupEntry>,
            onMissedRows: (List<CleanupMissedRow>) -> Unit,
        ): CleanupSettleOutcome {
            val now = Instant.now()
            var removed = 0L
            var missing = 0L
            var missedSettleCount = 0L
            val settleIdxByOutcome = LinkedHashMap<String, Pair<List<Long>, Int>>()
            val nonEmpty = drainedByOutcome.filterValues { it.isNotEmpty() }
            val results =
                if (nonEmpty.isEmpty()) {
                    emptyList()
                } else {
                    db.writeBatch(catalog, "cleanup-settle") {
                        for ((outcome, ids) in nonEmpty) {
                            val idList = ids.joinToString(",")
                            val idx =
                                execute(
                                    """
                                    UPDATE hog_file_removal
                                       SET drained_at = :now,
                                           drained_outcome = :outcome,
                                           last_attempt_at = :now,
                                           claimed_at = NULL,
                                           claimed_by = NULL
                                     WHERE catalog_id = :cid
                                       AND removal_id IN ($idList)
                                       AND drained_at IS NULL
                                       AND claimed_by = :worker
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "now" to now,
                                        "outcome" to outcome,
                                        "worker" to worker,
                                    ),
                                )
                            settleIdxByOutcome[outcome] = ids to idx
                        }
                    }
                }
            for ((outcome, pair) in settleIdxByOutcome) {
                val (ids, idx) = pair
                val settled = results[idx].affected
                val missedCount = ids.size - settled
                missedSettleCount += missedCount
                if (outcome == "deleted") removed = settled else missing = settled
                if (missedCount > 0) {
                    val idList = ids.joinToString(",")
                    val batchMissed =
                        db.query(
                            catalog,
                            """
                            SELECT removal_id, path, drained_outcome, claimed_by
                              FROM hog_file_removal
                             WHERE catalog_id = :cid AND removal_id IN ($idList)
                            """,
                            mapOf("cid" to cid),
                        ).rows
                            .filter { row ->
                                row.stringOrNull("drained_outcome") != null ||
                                    row.stringOrNull("claimed_by") != worker
                            }
                            .map { row ->
                                CleanupMissedRow(
                                    removalId = row.long("removal_id"),
                                    path = row.string("path"),
                                    drainedOutcome = row.stringOrNull("drained_outcome"),
                                    claimedBy = row.stringOrNull("claimed_by"),
                                    attemptedOutcome = outcome,
                                )
                            }
                    onMissedRows(batchMissed)
                }
            }
            val trueViolationIds = bumpAttempts(catalog, cid, worker, violations.map { it.removalId })
            val bumpedFailedIds = bumpAttempts(catalog, cid, worker, failed.map { it.removalId })
            return CleanupSettleOutcome(
                removed = removed,
                missing = missing,
                missedSettleCount = missedSettleCount,
                trueViolationIds = trueViolationIds,
                bumpedFailedIds = bumpedFailedIds,
            )
        }
    }

    // ---- claims & references --------------------------------------------

    private fun claim(
        catalog: String,
        cid: Long,
        worker: String,
        want: Int,
        staging: Boolean,
        afterId: Long,
    ): List<CleanupEntry> {
        val reasonClause =
            if (staging) {
                "reason = 'compaction_staging' AND scheduled_at < :stagingCutoff"
            } else {
                "reason <> 'compaction_staging'"
            }
        var cursorAfter = afterId
        for (attempt in 0 until MAX_CONTESTED_CLAIM_RETRIES) {
            val now = Instant.now()
            val leaseCutoff = now.minusSeconds(claimLeaseSeconds)
            val candParams =
                buildMap<String, Any?> {
                    put("cid", cid)
                    put("leaseCutoff", leaseCutoff)
                    put("afterId", cursorAfter)
                    put("want", want)
                    if (staging) put("stagingCutoff", now.minusSeconds(stagingGraceSeconds))
                }
            val candidates =
                db.query(
                    catalog,
                    """
                    SELECT removal_id
                      FROM hog_file_removal
                     WHERE catalog_id = :cid
                       AND drained_at IS NULL
                       AND $reasonClause
                       AND (claimed_at IS NULL OR claimed_at < :leaseCutoff)
                       AND removal_id > :afterId
                     ORDER BY removal_id ASC
                     LIMIT :want
                    """,
                    candParams,
                ).rows
            if (candidates.isEmpty()) return emptyList()
            val ids = candidates.map { it.long("removal_id") }
            val idList = ids.joinToString(",")
            var acquiredIdx = -1
            val results =
                db.writeBatch(catalog, "cleanup-claim") {
                    execute(
                        """
                        UPDATE hog_file_removal
                           SET claimed_at = :now, claimed_by = :worker
                         WHERE catalog_id = :cid
                           AND removal_id IN ($idList)
                           AND drained_at IS NULL
                           AND (claimed_at IS NULL OR claimed_at < :leaseCutoff)
                        """,
                        mapOf("cid" to cid, "now" to now, "worker" to worker, "leaseCutoff" to leaseCutoff),
                    )
                    acquiredIdx =
                        query(
                            """
                            SELECT removal_id, path, reason
                              FROM hog_file_removal
                             WHERE catalog_id = :cid
                               AND claimed_by = :worker
                               AND claimed_at = :now
                               AND drained_at IS NULL
                               AND removal_id IN ($idList)
                             ORDER BY removal_id ASC
                            """,
                            mapOf("cid" to cid, "worker" to worker, "now" to now),
                        )
                }
            val acquired =
                results[acquiredIdx].rows.map { r ->
                    CleanupEntry(
                        removalId = r.long("removal_id"),
                        path = r.string("path"),
                        reason = r.stringOrNull("reason"),
                    )
                }
            if (acquired.isNotEmpty() || candidates.size < want) return acquired
            // Contested batch taken by a sibling worker; advance cursor past those IDs and retry.
            cursorAfter = ids.max()
        }
        return emptyList()
    }

    private fun releaseClaims(
        catalog: String,
        cid: Long,
        worker: String,
        ids: List<Long>,
    ) {
        if (ids.isEmpty()) return
        val idList = ids.joinToString(",")
        db.writeBatch(catalog, "cleanup-release") {
            execute(
                """
                UPDATE hog_file_removal
                   SET claimed_at = NULL, claimed_by = NULL
                 WHERE catalog_id = :cid
                   AND removal_id IN ($idList)
                   AND drained_at IS NULL
                   AND claimed_by = :worker
                """,
                mapOf("cid" to cid, "worker" to worker),
            )
        }
    }

    private fun bumpAttempts(
        catalog: String,
        cid: Long,
        worker: String,
        ids: List<Long>,
    ): Set<Long> {
        if (ids.isEmpty()) return emptySet()
        val idList = ids.joinToString(",")
        val now = Instant.now()
        var acquiredIdx = -1
        val results =
            db.writeBatch(catalog, "cleanup-bump") {
                acquiredIdx =
                    query(
                        """
                        SELECT removal_id
                          FROM hog_file_removal
                         WHERE catalog_id = :cid
                           AND removal_id IN ($idList)
                           AND drained_at IS NULL
                           AND claimed_by = :worker
                        """,
                        mapOf("cid" to cid, "worker" to worker),
                    )
                execute(
                    """
                    UPDATE hog_file_removal
                       SET attempts = attempts + 1,
                           last_attempt_at = :now,
                           claimed_at = NULL,
                           claimed_by = NULL
                     WHERE catalog_id = :cid
                       AND removal_id IN ($idList)
                       AND drained_at IS NULL
                       AND claimed_by = :worker
                    """,
                    mapOf("cid" to cid, "now" to now, "worker" to worker),
                )
            }
        return results[acquiredIdx].rows.map { it.long("removal_id") }.toSet()
    }

    private fun referencedPaths(
        catalog: String,
        cid: Long,
        paths: List<String>,
    ): Set<String> {
        if (paths.isEmpty()) return emptySet()
        val out = mutableSetOf<String>()
        for (chunk in paths.distinct().chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("cid", cid)
                    chunk.forEachIndexed { i, p -> put("p$i", p) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":p$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT path FROM hog_data_file WHERE catalog_id = :cid AND path IN ($placeholders)
                    UNION
                    SELECT path FROM hog_delete_file WHERE catalog_id = :cid AND path IN ($placeholders)
                    UNION
                    SELECT path FROM hog_upload
                     WHERE catalog_id = :cid AND path IN ($placeholders) AND state = 'active'
                    """,
                    params,
                ).rows
            for (r in rows) out += r.string("path")
        }
        return out
    }

    // ---- post-drain purges ----------------------------------------------

    private fun terminalPurgeFailure(e: Exception): Boolean =
        e is InterruptedException || e is java.util.concurrent.CancellationException ||
            Thread.currentThread().isInterrupted

    private fun partlyApplied(e: Throwable?): Boolean = e is HoglakeException.CommitOutcomeUnknown && e.tokenLapsed

    private fun requireOrdinaryPurgeFailure(
        catalog: String,
        e: Exception,
    ) {
        if (terminalPurgeFailure(e)) throw e
        checkBindingHealthy?.invoke(catalog)
    }

    private fun suppressOnce(
        original: Throwable,
        secondary: Throwable,
    ) {
        if (original !== secondary && original.suppressed.none { it === secondary }) original.addSuppressed(secondary)
    }

    private fun purgeMaintenanceLedger(
        catalog: String,
        cid: Long,
    ) {
        val cutoff = Instant.now().minusSeconds(maintenanceLedgerRetentionSeconds)
        val deadline = System.nanoTime() + LEDGER_PURGE_BUDGET_MS * 1_000_000
        while (System.nanoTime() < deadline) {
            val res =
                db.writeBatch(catalog, "cleanup-ledger") {
                    execute(
                        """
                        DELETE FROM hog_maintenance_run
                         WHERE catalog_id = :cid
                           AND run_id IN (
                               SELECT run_id FROM hog_maintenance_run
                                WHERE catalog_id = :cid AND started_at < :cutoff
                                ORDER BY started_at ASC, run_id ASC
                                LIMIT :page
                           )
                        """,
                        mapOf("cid" to cid, "cutoff" to cutoff, "page" to LEDGER_PURGE_PAGE),
                    )
                }
            if (res[0].affected < LEDGER_PURGE_PAGE) break
        }
    }

    private data class ReceiptPurge(val purged: Long = 0, val failures: Long = 0)

    private fun purgeCommitReceipts(
        catalog: String,
        cid: Long,
        snapshotRetentionSeconds: Long?,
    ): ReceiptPurge {
        if (receiptRetentionSeconds <= 0) return ReceiptPurge()
        val floor =
            snapshotRetentionSeconds?.let { (it * 2).coerceAtMost(RECEIPT_FLOOR_CEILING_SECONDS) }
                ?: receiptRetentionSeconds
        val retention = maxOf(receiptRetentionSeconds, floor)
        val cutoff = Instant.now().minusSeconds(retention)
        val deadline = System.nanoTime() + receiptPurgeBudgetMs * 1_000_000
        var purged = 0L
        var failures = 0L
        while (System.nanoTime() < deadline) {
            val gone =
                try {
                    db.writeBatch(catalog, "cleanup-receipts") {
                        execute(
                            """
                            DELETE FROM hog_commit_receipt
                             WHERE catalog_id = :cid
                               AND idempotency_key IN (
                                   SELECT idempotency_key FROM hog_commit_receipt
                                    WHERE catalog_id = :cid AND created_at < :cutoff
                                    ORDER BY created_at ASC
                                    LIMIT :page
                               )
                            """,
                            mapOf("cid" to cid, "cutoff" to cutoff, "page" to receiptPurgePage),
                        )
                    }[0].affected
                } catch (e: Exception) {
                    requireOrdinaryPurgeFailure(catalog, e)
                    if (partlyApplied(e)) throw e
                    failures++
                    log.warn(e) { "cleanup: a commit-receipt purge page failed for catalog '$catalog'" }
                    break
                }
            purged += gone
            if (gone < receiptPurgePage) break
        }
        return ReceiptPurge(purged, failures)
    }

    private fun purgeDrainedLedger(
        catalog: String,
        cid: Long,
    ): Exception? =
        try {
            val cutoff = Instant.now().minusSeconds(removalLedgerRetentionSeconds)
            val deadline = System.nanoTime() + LEDGER_PURGE_BUDGET_MS * 1_000_000
            val orderClause =
                if (db.dialect.engine == DbEngine.POSTGRES) {
                    "ORDER BY removal_id ASC"
                } else {
                    "ORDER BY drained_at ASC, removal_id ASC"
                }
            while (System.nanoTime() < deadline) {
                val gone =
                    db.writeBatch(catalog, "cleanup-drained") {
                        execute(
                            """
                            DELETE FROM hog_file_removal
                             WHERE catalog_id = :cid
                               AND removal_id IN (
                                   SELECT removal_id FROM hog_file_removal
                                    WHERE catalog_id = :cid
                                      AND drained_at IS NOT NULL
                                      AND drained_at < :cutoff
                                    $orderClause
                                    LIMIT :page
                               )
                            """,
                            mapOf("cid" to cid, "cutoff" to cutoff, "page" to LEDGER_PURGE_PAGE),
                        )
                    }[0].affected
                if (gone < LEDGER_PURGE_PAGE.toLong()) break
            }
            null
        } catch (e: Exception) {
            requireOrdinaryPurgeFailure(catalog, e)
            log.warn(e) {
                "cleanup: the drained-ledger retention purge failed for catalog '$catalog'; " +
                    "the drain itself is unaffected and the next run retries from the bottom of the key"
            }
            e
        }

    companion object {
        private const val DEFAULT_REMOVAL_LEDGER_RETENTION_SECONDS: Long = 30L * 24 * 60 * 60
        private const val DEFAULT_MAINTENANCE_LEDGER_RETENTION_SECONDS: Long = 7L * 24 * 60 * 60
        private const val DEFAULT_RECEIPT_RETENTION_SECONDS: Long = 7L * 24 * 60 * 60
        private const val DEFAULT_CLAIM_LEASE_SECONDS: Long = 900L
        private const val DEFAULT_STAGING_GRACE_SECONDS: Long = 3_600L
        private const val DEFAULT_SUB_BATCH_SIZE: Int = 1_000
        private const val MAX_CONTESTED_CLAIM_RETRIES: Int = 3
        private const val LEDGER_PURGE_PAGE: Int = CleanupService.LEDGER_PURGE_PAGE
        private const val LEDGER_PURGE_BUDGET_MS: Long = CleanupService.LEDGER_PURGE_BUDGET_MS
        private const val RECEIPT_FLOOR_CEILING_SECONDS: Long = CleanupService.RECEIPT_FLOOR_CEILING_SECONDS
    }
}
