package com.posthog.hoglake.service

import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.hoglite.HogliteCatalogStore
import com.posthog.hoglake.model.ExpiryResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.persistence.MetadataDbOffsetStore
import io.github.oshai.kotlinlogging.KotlinLogging
import java.time.DateTimeException

/**
 * Shared two-phase [ExpiryBackend] over [MetadataDb] on the converged `hog_*`
 * schema.
 *
 * Phase A releases superseded consumer offsets, computes the retention floor on
 * the database clock via [ExpiryFloorPlan], and advances `earliest_snapshot_id`
 * + deletes expired snapshots and ended versioned rows (keeping
 * `hog_partition_spec` intact while files reference it). Phase B purges ended
 * deletion vectors and data files in bounded pages, queueing unreferenced paths
 * into `hog_file_removal` atomically with row deletion. Runs identical SQL on
 * PostgreSQL and converged SQLite.
 */
class MetadataDbExpiryBackend(
    private val db: MetadataDb,
    private val purgePage: Int = DEFAULT_PURGE_PAGE,
    private val purgeBudgetMs: Long = DEFAULT_PURGE_BUDGET_MS,
    internal val retirement: MetadataDbRetirementBackend? = null,
) : ExpiryBackend {
    private val reader = MetadataDbCatalogReader(db)
    private val runs = MetadataDbMaintenanceRunStore(db)
    private val offsets = MetadataDbOffsetStore(db)
    private val log = KotlinLogging.logger {}

    init {
        require(purgePage > 0) { "expiry purge page must be positive (got $purgePage)" }
        require(purgeBudgetMs >= 0) { "expiry purge budget must be >= 0 (got $purgeBudgetMs)" }
    }

    private val purgeWindowMs: Long = minOf(purgeBudgetMs, RETIREMENT_WINDOW_MAX_MS / 2)

    override fun runOnce(
        catalog: String,
        batchSize: Int,
        trigger: MaintenanceTrigger,
    ): ExpiryResult =
        db.inOperation(catalog, "expiry") {
            ExpiryExecutor.runOnce(storage, catalog, batchSize, trigger)
        }

    private val storage =
        object : ExpiryStorage<MetadataDbCatalogReader.CatalogRow> {
            override fun recorded(
                catalog: String,
                trigger: MaintenanceTrigger,
                block: () -> ExpiryResult,
            ): ExpiryResult = runs.recorded(catalog, MaintenanceTask.EXPIRY, trigger, body = block)

            override fun prepare(catalog: String): Pair<MetadataDbCatalogReader.CatalogRow, Long> {
                val pre = reader.requireCatalog(catalog)
                return pre to pre.earliestSnapshotId
            }

            override fun advanceFloor(
                catalog: String,
                context: MetadataDbCatalogReader.CatalogRow,
                batchSize: Int,
            ): ExpiryAdvanceAttempt =
                ExpiryAdvanceAttempt.Succeeded(this@MetadataDbExpiryBackend.advanceFloor(catalog, context, batchSize))

            override fun purge(
                catalog: String,
                context: MetadataDbCatalogReader.CatalogRow,
                knownFloor: Long,
            ): ExpiryPurgeOutcome = this@MetadataDbExpiryBackend.purge(catalog, context.catalogId, knownFloor)

            override fun onAfterSweep(
                catalog: String,
                trigger: MaintenanceTrigger,
                arrivedNanos: Long,
                result: ExpiryResult,
            ) {
                retire(catalog, trigger, arrivedNanos, result.dataFilesQueued + result.deleteFilesQueued)
            }
        }

    private fun retire(
        catalog: String,
        trigger: MaintenanceTrigger,
        arrived: Long,
        queued: Long,
    ) {
        val ret = retirement ?: return
        val latestStart =
            RETIREMENT_END_MS - MetadataDbRetirementBackend.OVERRUN_MS - MetadataDbRetirementBackend.BOOKKEEPING_MS
        val sinceArrivalMs = (System.nanoTime() - arrived) / 1_000_000
        if (sinceArrivalMs > latestStart) {
            log.warn {
                "expiry for catalog '$catalog' ended over $latestStart ms after its request arrived; " +
                    "retirement waits for the next expiry"
            }
            Audit.event(
                "retirement",
                catalog,
                null,
                outcome = "skipped_late",
                detail = "since_arrival_ms=$sinceArrivalMs latest_start_ms=$latestStart",
            )
            return
        }
        val window = 2 * purgeWindowMs
        try {
            ret.runUntil(catalog, trigger, arrived + window * 1_000_000, owed = true, allowance = queued)
        } catch (e: Exception) {
            if (e is InterruptedException) Thread.currentThread().interrupt()
            HogliteCatalogStore.tokenLapse(e)?.let { lapse ->
                if (lapse !== e) log.warn(e) { "retirement after expiry failed for catalog '$catalog'" }
                throw lapse
            }
            log.error(e) { "retirement after expiry failed for catalog '$catalog'" }
        }
    }

    // ---- Phase A: floor advancement -------------------------------------

    private fun advanceFloor(
        catalog: String,
        pre: MetadataDbCatalogReader.CatalogRow,
        batchSize: Int,
    ): ExpiryAdvanceOutcome {
        val cid = pre.catalogId
        val d = db.dialect

        // Release consumer offsets superseded by a replacement table lineage in bounded pages.
        val released = offsets.releaseSupersededOffsets(catalog).toLong()

        val retention =
            pre.snapshotRetentionSeconds
                ?: return ExpiryAdvanceOutcome(0, pre.earliestSnapshotId, null, released)

        val cutoffExpr = d.nowMinusSecondsSql("retention")
        val cutoffRow =
            db.query(
                catalog,
                """
                SELECT $cutoffExpr AS c,
                       (SELECT MIN(snapshot_id)
                          FROM hog_snapshot
                         WHERE catalog_id = :cid
                           AND snapshot_id >= :earliest
                           AND snapshot_time >= $cutoffExpr) AS first_fresh
                """,
                mapOf("cid" to cid, "earliest" to pre.earliestSnapshotId, "retention" to retention),
            ).firstRow()!!
        if (cutoffRow[0] == null) {
            throw DateTimeException(
                "snapshot_retention_seconds=$retention puts the retention cutoff outside the engine's " +
                    "calendar; the floor stays at ${pre.earliestSnapshotId}",
            )
        }
        val firstFresh = cutoffRow.longOrNull("first_fresh")

        val minOffset =
            if (pre.consumerFloor) {
                db.query(
                    catalog,
                    """
                    SELECT o.consumer_id, o.committed_snapshot
                      FROM hog_consumer_offset o
                      JOIN hog_table t
                        ON t.catalog_id = o.catalog_id AND t.table_uuid = o.table_uuid
                     WHERE o.catalog_id = :cid
                     ORDER BY o.committed_snapshot ASC, o.consumer_id ASC
                     LIMIT 1
                    """,
                    mapOf("cid" to cid),
                ).firstRow()?.let { it.string("consumer_id") to it.long("committed_snapshot") }
            } else {
                null
            }

        val plan =
            ExpiryFloorPlan.compute(
                earliestSnapshotId = pre.earliestSnapshotId,
                headSnapshotId = pre.headSnapshotId,
                batchSize = batchSize,
                firstFresh = firstFresh,
                minOffset = minOffset,
            )
        val newEarliest = plan.newEarliest
        val flooredBy = plan.flooredByConsumer
        if (!plan.shouldAdvance) {
            return ExpiryAdvanceOutcome(0, pre.earliestSnapshotId, flooredBy, released)
        }

        var snapshotsIdx = -1
        val results =
            db.writeBatch(catalog, "expiry-advance", commitLock = CommitLockPath.EXPIRY) {
                // Serialize with options PATCH / policy writers locking hog_catalog on PostgreSQL.
                if (d.forUpdate().isNotEmpty()) {
                    query(
                        "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :cid${d.forUpdate()}",
                        mapOf("cid" to cid),
                    )
                }
                expectScalarInt(
                    pre.earliestSnapshotId,
                    "SELECT earliest_snapshot_id FROM hog_catalog WHERE catalog_id = :cid",
                    mapOf("cid" to cid),
                ) { HoglakeException.CommitConflict("the expiry floor moved under this sweep; the next run re-plans") }

                expectScalarInt(
                    retention,
                    "SELECT COALESCE(snapshot_retention_seconds, -1) FROM hog_catalog WHERE catalog_id = :cid",
                    mapOf("cid" to cid),
                ) {
                    HoglakeException.CommitConflict(
                        "the retention policy changed under this sweep; the next run re-plans",
                    )
                }

                expectScalarInt(
                    if (pre.consumerFloor) 1L else 0L,
                    """
                    SELECT CASE WHEN consumer_floor = ${d.boolLit(true)} THEN 1 ELSE 0 END
                      FROM hog_catalog
                     WHERE catalog_id = :cid
                    """,
                    mapOf("cid" to cid),
                ) {
                    HoglakeException.CommitConflict(
                        "the consumer-floor policy changed under this sweep; the next run re-plans",
                    )
                }

                if (pre.consumerFloor) {
                    expectZero(
                        """
                        SELECT COUNT(*)
                          FROM hog_consumer_offset o
                          JOIN hog_table t
                            ON t.catalog_id = o.catalog_id AND t.table_uuid = o.table_uuid
                         WHERE o.catalog_id = :cid AND o.committed_snapshot < :newEarliest
                        """,
                        mapOf("cid" to cid, "newEarliest" to newEarliest),
                    ) {
                        HoglakeException.CommitConflict(
                            "a consumer registered below this sweep's planned floor; the next run re-plans",
                        )
                    }
                }

                execute(
                    """
                    DELETE FROM hog_snapshot_change
                     WHERE catalog_id = :cid
                       AND snapshot_id >= :oldEarliest
                       AND snapshot_id < :newEarliest
                    """,
                    mapOf("cid" to cid, "oldEarliest" to pre.earliestSnapshotId, "newEarliest" to newEarliest),
                )
                snapshotsIdx =
                    execute(
                        """
                        DELETE FROM hog_snapshot
                         WHERE catalog_id = :cid
                           AND snapshot_id >= :oldEarliest
                           AND snapshot_id < :newEarliest
                        """,
                        mapOf("cid" to cid, "oldEarliest" to pre.earliestSnapshotId, "newEarliest" to newEarliest),
                    )
                affectOne(
                    """
                    UPDATE hog_catalog
                       SET earliest_snapshot_id = :newEarliest,
                           earliest_snapshot_time = (
                               SELECT snapshot_time FROM hog_snapshot
                                WHERE catalog_id = :cid AND snapshot_id = :newEarliest
                           )
                     WHERE catalog_id = :cid
                    """,
                    mapOf("cid" to cid, "newEarliest" to newEarliest),
                ) { HoglakeException.NotFound("catalog '$catalog'") }

                for (table in VERSIONED_RETENTION_TABLES) {
                    execute(
                        """
                        DELETE FROM $table
                         WHERE catalog_id = :cid
                           AND end_snapshot IS NOT NULL
                           AND end_snapshot <= :newEarliest
                        """,
                        mapOf("cid" to cid, "newEarliest" to newEarliest),
                    )
                }
            }
        return ExpiryAdvanceOutcome(results[snapshotsIdx].affected, newEarliest, flooredBy, released)
    }

    // ---- Phase B: purge ended DVs & data files --------------------------

    private inline fun <T> recovering(block: () -> T): Result<T> =
        runCatching(block).onFailure { if (it is HoglakeException.CommitOutcomeUnknown && it.tokenLapsed) throw it }

    private fun purge(
        catalog: String,
        cid: Long,
        knownFloor: Long,
    ): ExpiryPurgeOutcome {
        val floor =
            recovering { reader.expiryFloor(catalog, cid).earliestSnapshotId }.getOrNull()
                ?: return ExpiryPurgeOutcome(
                    failures = 1,
                    truncated = true,
                    remaining = null,
                    floor = knownFloor,
                )
        if (floor <= 0) return ExpiryPurgeOutcome(floor = floor)

        val d = db.dialect
        val nowSql = d.nowSql()
        val started = System.nanoTime()
        var dataRows = 0L
        var deleteRows = 0L
        var pages = 0L
        var failures = 0L
        var truncated = false

        fun overBudget() = (System.nanoTime() - started) / 1_000_000 >= purgeWindowMs

        // On serial SQLite, deduplicate against remaining references atomically inside /tx.
        // On concurrent PostgreSQL, queue removed paths unconditionally so concurrent expiry
        // and retirement sweeps removing distinct references can never both skip queueing;
        // CleanupDrainExecutor rechecks live/historical references before any object delete.
        val dedupOnSqlite = d.engine == DbEngine.SQLITE

        // Arm 1: superseded DVs whose own end_snapshot <= floor.
        var arm1Failed = false
        while (true) {
            if (overBudget()) {
                truncated = true
                break
            }
            val page =
                recovering {
                    db.query(
                        catalog,
                        """
                        SELECT delete_file_id
                          FROM hog_delete_file
                         WHERE catalog_id = :cid
                           AND end_snapshot IS NOT NULL
                           AND end_snapshot <= :floor
                         ORDER BY delete_file_id ASC
                         LIMIT :page
                        """,
                        mapOf("cid" to cid, "floor" to floor, "page" to purgePage),
                    ).rows
                }.getOrElse {
                    failures++
                    arm1Failed = true
                    truncated = true
                    break
                }
            if (page.isEmpty()) break
            val ids = page.map { it.long("delete_file_id") }
            val victimIds = ids.joinToString(",")
            recovering {
                var deletedIdx = -1
                val dvDedupClause =
                    if (dedupOnSqlite) {
                        """
                         WHERE NOT EXISTS (
                             SELECT 1 FROM hog_data_file o WHERE o.catalog_id = :cid AND o.path = r.path
                         )
                           AND NOT EXISTS (
                               SELECT 1 FROM hog_delete_file o
                                WHERE o.catalog_id = :cid
                                  AND o.path = r.path
                                  AND NOT (
                                      o.delete_file_id IN ($victimIds)
                                      AND o.end_snapshot IS NOT NULL
                                      AND o.end_snapshot <= :floor
                                  )
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM hog_upload u
                                WHERE u.catalog_id = :cid AND u.path = r.path AND u.state = 'active'
                           )
                        """
                    } else {
                        ""
                    }
                val res =
                    db.writeBatch(catalog, "expiry-purge-dv") {
                        execute(
                            """
                            INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                            SELECT :cid, r.path, 'delete', 'snapshot_expiry', $nowSql
                              FROM (
                                  SELECT DISTINCT path FROM hog_delete_file
                                   WHERE catalog_id = :cid
                                     AND delete_file_id IN ($victimIds)
                                     AND end_snapshot IS NOT NULL
                                     AND end_snapshot <= :floor
                              ) r
                            $dvDedupClause
                            """,
                            mapOf("cid" to cid, "floor" to floor),
                        )
                        deletedIdx =
                            execute(
                                """
                                DELETE FROM hog_delete_file
                                 WHERE catalog_id = :cid
                                   AND delete_file_id IN ($victimIds)
                                   AND end_snapshot IS NOT NULL
                                   AND end_snapshot <= :floor
                                """,
                                mapOf("cid" to cid, "floor" to floor),
                            )
                    }
                deleteRows += res[deletedIdx].affected
            }.onFailure {
                failures++
                arm1Failed = true
                truncated = true
            }
            if (arm1Failed) break
            pages++
            if (ids.size < purgePage) break
        }

        // Arm 2: ended data files (and any riding DVs) whose end_snapshot <= floor.
        // Runs independently of an Arm 1 failure as long as purge budget remains.
        var arm2Failed = false
        while (true) {
            if (overBudget()) {
                truncated = true
                break
            }
            val page =
                recovering {
                    db.query(
                        catalog,
                        """
                        SELECT data_file_id
                          FROM hog_data_file
                         WHERE catalog_id = :cid
                           AND end_snapshot IS NOT NULL
                           AND end_snapshot <= :floor
                         ORDER BY data_file_id ASC
                         LIMIT :page
                        """,
                        mapOf("cid" to cid, "floor" to floor, "page" to purgePage),
                    ).rows
                }.getOrElse {
                    failures++
                    arm2Failed = true
                    truncated = true
                    break
                }
            if (page.isEmpty()) break
            val ids = page.map { it.long("data_file_id") }
            val victimIds = ids.joinToString(",")
            recovering {
                var deletedDvsIdx = -1
                var deletedDataIdx = -1
                val res =
                    db.writeBatch(catalog, "expiry-purge-data") {
                        val victimsPredicate =
                            "o.data_file_id IN ($victimIds) AND o.end_snapshot IS NOT NULL AND o.end_snapshot <= :floor"
                        val ridingDvDedupClause =
                            if (dedupOnSqlite) {
                                """
                                 WHERE NOT EXISTS (
                                     SELECT 1 FROM hog_data_file o
                                      WHERE o.catalog_id = :cid AND o.path = r.path AND NOT ($victimsPredicate)
                                 )
                                   AND NOT EXISTS (
                                       SELECT 1 FROM hog_delete_file o
                                        WHERE o.catalog_id = :cid
                                          AND o.path = r.path
                                          AND o.data_file_id NOT IN (
                                              SELECT data_file_id FROM hog_data_file
                                               WHERE catalog_id = :cid
                                                 AND data_file_id IN ($victimIds)
                                                 AND end_snapshot IS NOT NULL
                                                 AND end_snapshot <= :floor
                                          )
                                   )
                                   AND NOT EXISTS (
                                       SELECT 1 FROM hog_upload u
                                        WHERE u.catalog_id = :cid AND u.path = r.path AND u.state = 'active'
                                   )
                                """
                            } else {
                                ""
                            }
                        val dataDedupClause =
                            if (dedupOnSqlite) {
                                """
                                 WHERE NOT EXISTS (
                                     SELECT 1 FROM hog_data_file o
                                      WHERE o.catalog_id = :cid AND o.path = r.path AND NOT ($victimsPredicate)
                                 )
                                   AND NOT EXISTS (
                                       SELECT 1 FROM hog_delete_file o
                                        WHERE o.catalog_id = :cid AND o.path = r.path
                                   )
                                   AND NOT EXISTS (
                                       SELECT 1 FROM hog_upload u
                                        WHERE u.catalog_id = :cid AND u.path = r.path AND u.state = 'active'
                                   )
                                """
                            } else {
                                ""
                            }
                        execute(
                            """
                            INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                            SELECT :cid, r.path, 'delete', 'snapshot_expiry', $nowSql
                              FROM (
                                  SELECT DISTINCT dv.path
                                    FROM hog_delete_file dv
                                    JOIN hog_data_file df
                                      ON df.catalog_id = dv.catalog_id AND df.data_file_id = dv.data_file_id
                                   WHERE dv.catalog_id = :cid
                                     AND df.data_file_id IN ($victimIds)
                                     AND df.end_snapshot IS NOT NULL
                                     AND df.end_snapshot <= :floor
                              ) r
                            $ridingDvDedupClause
                            """,
                            mapOf("cid" to cid, "floor" to floor),
                        )
                        deletedDvsIdx =
                            execute(
                                """
                                DELETE FROM hog_delete_file
                                 WHERE catalog_id = :cid
                                   AND data_file_id IN (
                                       SELECT data_file_id FROM hog_data_file
                                        WHERE catalog_id = :cid
                                          AND data_file_id IN ($victimIds)
                                          AND end_snapshot IS NOT NULL
                                          AND end_snapshot <= :floor
                                   )
                                """,
                                mapOf("cid" to cid, "floor" to floor),
                            )
                        execute(
                            """
                            INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                            SELECT :cid, r.path, 'data', 'snapshot_expiry', $nowSql
                              FROM (
                                  SELECT DISTINCT path FROM hog_data_file
                                   WHERE catalog_id = :cid
                                     AND data_file_id IN ($victimIds)
                                     AND end_snapshot IS NOT NULL
                                     AND end_snapshot <= :floor
                              ) r
                            $dataDedupClause
                            """,
                            mapOf("cid" to cid, "floor" to floor),
                        )
                        deletedDataIdx =
                            execute(
                                """
                                DELETE FROM hog_data_file
                                 WHERE catalog_id = :cid
                                   AND data_file_id IN ($victimIds)
                                   AND end_snapshot IS NOT NULL
                                   AND end_snapshot <= :floor
                                """,
                                mapOf("cid" to cid, "floor" to floor),
                            )
                    }
                deleteRows += res[deletedDvsIdx].affected
                dataRows += res[deletedDataIdx].affected
            }.onFailure {
                failures++
                arm2Failed = true
                truncated = true
            }
            if (arm2Failed) break
            pages++
            if (ids.size < purgePage) break
        }

        val remaining =
            if (truncated) {
                recovering {
                    db.query(
                        catalog,
                        """
                        SELECT (
                            SELECT COUNT(*) FROM (
                                SELECT 1 FROM hog_data_file
                                 WHERE catalog_id = :cid AND end_snapshot IS NOT NULL AND end_snapshot <= :floor
                                 LIMIT :cap
                            ) sub1
                        ) + (
                            SELECT COUNT(*) FROM (
                                SELECT 1 FROM hog_delete_file
                                 WHERE catalog_id = :cid AND end_snapshot IS NOT NULL AND end_snapshot <= :floor
                                 LIMIT :cap
                            ) sub2
                        )
                        """,
                        mapOf("cid" to cid, "floor" to floor, "cap" to PURGE_REMAINING_CAP),
                    ).firstRow()!!.long(0)
                }.getOrNull()
            } else {
                0L
            }
        return ExpiryPurgeOutcome(
            dataRows = dataRows,
            deleteRows = deleteRows,
            pages = pages,
            failures = failures,
            truncated = truncated,
            remaining = remaining,
            floor = floor,
        )
    }

    internal companion object {
        const val DEFAULT_PURGE_PAGE: Int = 500
        const val DEFAULT_PURGE_BUDGET_MS: Long = 10_000L
        const val PURGE_REMAINING_CAP: Int = 100_000
        const val RETIREMENT_WINDOW_MAX_MS: Long = 20_000L
        const val RETIREMENT_END_MS: Long = 25_000L

        /**
         * Versioned metadata tables whose ended rows (`end_snapshot <= newEarliest`)
         * are cleared when advancing the floor. `hog_partition_spec` is deliberately
         * excluded because live data files may still reference retired spec IDs.
         */
        val VERSIONED_RETENTION_TABLES: List<String> =
            listOf("hog_table_version", "hog_column", "hog_sort_spec", "hog_table_layout", "hog_view")
    }
}
