package com.posthog.hoglake.hydrator

import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.hoglite.HogliteCatalogStore
import com.posthog.hoglake.hoglite.HogliteHydrator
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.HydratorSweepResult
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.RehydrateResult
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.persistence.PartialResult
import com.posthog.hoglake.service.ExpiryService
import com.posthog.hoglake.service.HydratorMaintenanceBackend
import com.posthog.hoglake.storage.StorageAccess
import com.posthog.hoglake.storage.StorageCredentialException
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.concurrent.ConcurrentHashMap

/**
 * Shared [HydratorMaintenanceBackend] over [MetadataDb] on the converged
 * `hog_*` schema.
 *
 * Requeues failed live files via [HydratorRehydrateExecutor] and, when
 * [objects] is supplied, runs a bounded pending-file hydration sweep via
 * [FooterFetch] + [FooterHydration] writing normalized `hog_file_column_stats`
 * and `hog_data_file` rows atomically under a per-table DDL fence.
 */
class MetadataDbHydratorBackend(
    private val db: MetadataDb,
    private val objects: (() -> ObjectStore)? = null,
    maxWholeObjectBytes: Long = Hydrator.DEFAULT_MAX_WHOLE_OBJECT_BYTES,
    maxFooterBytes: Long = DEFAULT_MAX_FOOTER_BYTES,
    private val minFileBytes: Long = 0,
    private val sweepLimit: Int = Hydrator.DEFAULT_SWEEP_LIMIT,
    private val sweepBudgetMs: Long = DEFAULT_SWEEP_BUDGET_MS,
    private val pageRows: Int = PAGE_ROWS,
    private val resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow, ObjectStore) -> String?)? = null,
) : HydratorMaintenanceBackend {
    init {
        require(minFileBytes >= 0) { "minFileBytes=$minFileBytes must not be negative" }
        require(sweepLimit > 0) { "hydration sweep limit must be positive (got $sweepLimit)" }
        require(sweepBudgetMs >= 0) { "hydration sweep budget must be >= 0 (got $sweepBudgetMs)" }
        require(pageRows > 0) { "pending page rows must be positive (got $pageRows)" }
    }

    private val reader = MetadataDbCatalogReader(db)
    private val runs = MetadataDbMaintenanceRunStore(db)
    private val log = KotlinLogging.logger {}
    private val footers = FooterFetch(maxWholeObjectBytes, maxFooterBytes)

    private data class RequeueScope(
        val tableId: Long?,
        val after: Long?,
    )

    override fun rehydrateFailed(
        catalog: String,
        namespace: String?,
        table: String?,
    ): RehydrateResult =
        db.inOperation(catalog, "rehydrate") {
            HydratorRehydrateExecutor.rehydrateFailed(rehydrateStorage, catalog, namespace, table)
        }

    private val rehydrateStorage =
        object : HydratorRehydrateStorage<RequeueScope> {
            override fun recorded(
                catalog: String,
                trigger: MaintenanceTrigger,
                block: () -> RehydrateResult,
            ): RehydrateResult = runs.recorded(catalog, MaintenanceTask.HYDRATOR, trigger, body = block)

            override fun requeueFailed(
                catalog: String,
                namespace: String?,
                table: String?,
            ): RequeueOutcome<RequeueScope> {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val tableId =
                    if (namespace != null && table != null) {
                        reader.resolveTableAt(
                            catalog = catalog,
                            catalogId = cid,
                            namespace = namespace,
                            table = table,
                            snapshot = cat.headSnapshotId,
                            headRead = true,
                        ).second.tableId
                    } else {
                        null
                    }
                val after =
                    if (objects != null) {
                        refusalCursors[catalog to tableId] ?: lastFailed(catalog, cid, tableId)
                    } else {
                        null
                    }
                val tableClause = if (tableId != null) "AND table_id = :tid " else ""
                val params =
                    buildMap<String, Any?> {
                        put("cid", cid)
                        if (tableId != null) put("tid", tableId)
                    }
                val requeued =
                    db.writeBatch(catalog, "rehydrate") {
                        execute(
                            """
                            UPDATE hog_data_file
                               SET stats_state = 'pending'
                             WHERE catalog_id = :cid
                               AND stats_state = 'failed'
                               AND end_snapshot IS NULL
                               $tableClause
                               AND EXISTS (
                                   SELECT 1 FROM hog_table t
                                    WHERE t.catalog_id = hog_data_file.catalog_id
                                      AND t.table_id = hog_data_file.table_id
                                      AND t.dropped_snapshot IS NULL
                               )
                            """,
                            params,
                        )
                    }[0].affected
                return RequeueOutcome(requeued, RequeueScope(tableId, after))
            }

            override fun onAfterRequeue(
                catalog: String,
                scope: RequeueScope,
            ) {
                if (objects == null) return
                try {
                    hydratePending(catalog, scope.tableId, MaintenanceTrigger.MANUAL, scope.after)
                } catch (e: Exception) {
                    if (e is InterruptedException) Thread.currentThread().interrupt()
                    HogliteCatalogStore.tokenLapse(e)?.let { lapse ->
                        if (lapse !== e) log.warn(e) { "hydration after rehydrate failed for catalog '$catalog'" }
                        throw lapse
                    }
                    if (e is SweepSkipped) {
                        log.warn { "rehydrate of catalog '$catalog' requeued only: ${e.message}" }
                    } else {
                        log.error(e) { "hydration after rehydrate failed for catalog '$catalog'" }
                    }
                }
            }
        }

    internal fun hydratePending(
        catalog: String,
        tableId: Long?,
        trigger: MaintenanceTrigger = MaintenanceTrigger.MANUAL,
        after: Long? = null,
    ): HydratorSweepResult =
        db.inOperation(catalog, "hydrate pending") {
            runs.recorded(catalog, MaintenanceTask.HYDRATOR, trigger) {
                val cat = reader.requireCatalog(catalog)
                val reach = reach(catalog, cat) ?: throw SweepSkipped()
                sweep(catalog, cat.catalogId, tableId, after, reach)
            }
        }

    internal class SweepSkipped(
        message: String =
            "hydration skipped: footer reads need HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE or the broker storage provider",
    ) : IllegalStateException(message)

    private class Reach(val dataPathPrefix: String, val view: ObjectStore)

    private fun reach(
        catalog: String,
        cat: MetadataDbCatalogReader.CatalogRow,
    ): Reach? {
        val base = checkNotNull(objects)()
        val dataPath =
            if (resolveExpectedDataPath != null) {
                resolveExpectedDataPath.invoke(catalog, cat, base) ?: return null
            } else if (db.dialect.engine == DbEngine.SQLITE) {
                return null
            } else {
                cat.dataPath
            }
        val view = base.forCatalog(catalog, dataPath, StorageAccess.READ)
        view.verifyCredentials()
        return Reach(dataPath.trimEnd('/') + "/", view)
    }

    private fun lastFailed(
        catalog: String,
        cid: Long,
        tableId: Long?,
    ): Long? {
        val tableClause = if (tableId != null) "AND f.table_id = :tid " else ""
        val params =
            buildMap<String, Any?> {
                put("cid", cid)
                if (tableId != null) put("tid", tableId)
            }
        return db.query(
            catalog,
            """
            SELECT MAX(f.data_file_id) AS max_id
              FROM hog_data_file f
             WHERE f.catalog_id = :cid
               AND f.stats_state = 'failed'
               AND f.end_snapshot IS NULL
               $tableClause
               AND EXISTS (
                   SELECT 1 FROM hog_table t
                    WHERE t.catalog_id = f.catalog_id
                      AND t.table_id = f.table_id
                      AND t.dropped_snapshot IS NULL
               )
            """,
            params,
        ).firstRow()?.longOrNull("max_id")
    }

    private data class PendingFile(
        val id: Long,
        val tableId: Long,
        val path: String,
        val recordCount: Long,
        val fileSizeBytes: Long,
        val footerSize: Long?,
        val beginSnapshot: Long,
        val specId: Long?,
    )

    private fun pendingPage(
        catalog: String,
        cid: Long,
        tableId: Long?,
        after: Long?,
        upTo: Long?,
        limit: Int,
    ): Pair<List<PendingFile>, Boolean> {
        var rows = minOf(limit, pageRows)
        while (true) {
            val predicates =
                mutableListOf(
                    "f.catalog_id = :cid",
                    "f.end_snapshot IS NULL",
                    "f.stats_state = 'pending'",
                    "t.dropped_snapshot IS NULL",
                )
            val params = mutableMapOf<String, Any?>("cid" to cid, "limit" to rows)
            if (tableId != null) {
                predicates += "f.table_id = :tid"
                params["tid"] = tableId
            }
            if (after != null) {
                predicates += "f.data_file_id > :after"
                params["after"] = after
            }
            if (upTo != null) {
                predicates += "f.data_file_id <= :upTo"
                params["upTo"] = upTo
            }
            val page =
                try {
                    db.query(
                        catalog,
                        """
                        SELECT f.data_file_id, f.table_id, f.path, f.record_count,
                               f.file_size_bytes, f.footer_size, f.begin_snapshot, f.spec_id
                          FROM hog_data_file f
                          JOIN hog_table t
                            ON t.catalog_id = f.catalog_id AND t.table_id = f.table_id
                         WHERE ${predicates.joinToString(" AND ")}
                         ORDER BY f.data_file_id ASC
                         LIMIT :limit
                        """,
                        params,
                    ).rows
                } catch (tooLarge: HoglakeException.BackendResultTooLarge) {
                    if (rows == 1) throw tooLarge
                    rows = maxOf(1, rows / 2)
                    continue
                }
            return page.map { r ->
                PendingFile(
                    id = r.long("data_file_id"),
                    tableId = r.long("table_id"),
                    path = r.string("path"),
                    recordCount = r.long("record_count"),
                    fileSizeBytes = r.long("file_size_bytes"),
                    footerSize = r.longOrNull("footer_size"),
                    beginSnapshot = r.long("begin_snapshot"),
                    specId = r.longOrNull("spec_id"),
                )
            } to (page.size < rows)
        }
    }

    private class Tally {
        var claimed = 0L
        var hydrated = 0L
        var failed = 0L
        var transient = 0L
        var belowFloor = 0L
        var quarantined = 0L

        fun result() =
            HydratorSweepResult(
                claimed = claimed,
                hydrated = hydrated,
                failed = failed,
                transient = transient,
                statsSkippedBelowFloor = belowFloor,
                quarantined = quarantined,
            )
    }

    private class SweepFailed(cause: Throwable, override val partial: HydratorSweepResult) :
        RuntimeException(cause.message, cause), PartialResult

    private class SweepContext(
        val catalog: String,
        val cid: Long,
        val reach: Reach,
        val tally: Tally,
        var lastUnresolved: Long? = null,
        var refused: Boolean = false,
        var head: Long = 0,
        var layouts: Map<Long, Long> = emptyMap(),
        val liveColumns: MutableMap<Pair<Long, Long>, List<CatalogColumn>> = HashMap(),
        val keyIndexes: MutableMap<Pair<Long, Long>, Int?> = HashMap(),
    )

    private fun sweep(
        catalog: String,
        cid: Long,
        tableId: Long?,
        after: Long?,
        reach: Reach,
    ): HydratorSweepResult {
        val deadline = System.nanoTime() + sweepBudgetMs * 1_000_000
        val ctx = SweepContext(catalog, cid, reach, Tally())
        val tally = ctx.tally
        val ranges = if (after == null) listOf(null to null) else listOf(after to null, null to after)
        try {
            ranges@ for ((from, upTo) in ranges) {
                var cursor = from
                while (true) {
                    if (tally.claimed >= sweepLimit) break@ranges
                    if (tally.claimed > 0 && System.nanoTime() >= deadline) break@ranges
                    val (page, last) =
                        pendingPage(catalog, cid, tableId, cursor, upTo, (sweepLimit - tally.claimed).toInt())
                    if (page.isEmpty()) break
                    val snapBatch =
                        db.readBatch(catalog) {
                            query(
                                "SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid",
                                mapOf("cid" to cid),
                            )
                            query(
                                """
                                SELECT table_id, object_prefix_field_id
                                  FROM hog_table_layout
                                 WHERE catalog_id = :cid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid),
                            )
                        }
                    ctx.head = snapBatch[0].firstRow()!!.long("last_snapshot_id")
                    ctx.layouts =
                        snapBatch[1].rows.associate { it.long("table_id") to it.long("object_prefix_field_id") }
                    for (file in page) {
                        if (tally.claimed > 0 && System.nanoTime() >= deadline) break@ranges
                        claim(ctx, file)
                    }
                    if (last) break
                    cursor = page.last().id
                }
            }
        } catch (e: Exception) {
            if (e is InterruptedException || tally.claimed == 0L) throw e
            throw SweepFailed(e, tally.result())
        } finally {
            val scope = catalog to tableId
            val cursor = ctx.lastUnresolved
            if (ctx.refused && cursor != null) refusalCursors[scope] = cursor else refusalCursors.remove(scope)
        }
        return tally.result()
    }

    private fun claim(
        ctx: SweepContext,
        file: PendingFile,
    ) {
        val catalog = ctx.catalog
        val tally = ctx.tally
        tally.claimed++
        try {
            hydrate(ctx, file)
        } catch (e: TransientFetchException) {
            if (generateSequence<Throwable>(e) { it.cause }.any { it is StorageCredentialException }) {
                tally.claimed--
                throw e
            }
            Metrics.hydratorTransientError("object_store")
            log.warn(e) {
                "transient object-store failure hydrating file ${file.id} (${file.path}) of catalog " +
                    "'$catalog'; leaving pending for the next run"
            }
            tally.transient++
        } catch (e: HoglakeException.BackendUnavailable) {
            throw e
        } catch (e: HoglakeException.BackendQueryTimeout) {
            throw e
        } catch (e: HoglakeException.BackendResultTooLarge) {
            Metrics.hydratorTransientError("backend_result_too_large")
            log.warn(e) {
                "a catalog read for file ${file.id} (${file.path}) of catalog '$catalog' is over the engine's " +
                    "result cap; leaving pending for the next run"
            }
            tally.transient++
            ctx.refused = true
            ctx.lastUnresolved = file.id
        } catch (e: Exception) {
            if (e is InterruptedException) throw e
            log.error(e) { "hydration failed for file ${file.id} (${file.path}) of catalog '$catalog'" }
            markFailed(ctx, file, null)
        }
    }

    private fun hydrate(
        ctx: SweepContext,
        file: PendingFile,
    ) {
        val catalog = ctx.catalog
        val cid = ctx.cid
        val tally = ctx.tally
        if (!pathStaysUnder(file.path, ctx.reach.dataPathPrefix)) {
            log.error {
                "file ${file.id} (${file.path}) of catalog '$catalog' is not under its data_path " +
                    "${ctx.reach.dataPathPrefix}; marking failed without reading it"
            }
            markFailed(ctx, file, null)
            return
        }
        val footer = footers.read(FooterFetch.Target(file.path, file.fileSizeBytes, file.footerSize), ctx.reach.view)
        val resolved =
            when (
                val resolution =
                    FooterHydration.resolve(
                        footer = footer,
                        path = file.path,
                        recordCount = file.recordCount,
                        fileSizeBytes = file.fileSizeBytes,
                        minFileBytes = minFileBytes,
                        prefixFieldId = ctx.layouts[file.tableId],
                        loadPrefixValue = { prefixValue(catalog, cid, file, it, ctx.keyIndexes) },
                        loadColumns = { usesFieldIds ->
                            if (usesFieldIds) {
                                ctx.liveColumns.getOrPut(file.tableId to ctx.head) {
                                    reader.loadColumnsAt(catalog, cid, file.tableId, ctx.head).asCatalogColumns()
                                }
                            } else {
                                loadColumnsWithLatestTypes(catalog, cid, file.tableId, file.beginSnapshot, ctx.head)
                                    .asCatalogColumns()
                            }
                        },
                    )
            ) {
                is FooterResolution.RegistrationMismatch -> {
                    log.error {
                        "REGISTRATION MISMATCH for file ${file.id} (${file.path}) of catalog '$catalog': parquet " +
                            "footer has ${resolution.footerRows} rows but hog_data_file.record_count is " +
                            "${resolution.expectedRows}; marking failed"
                    }
                    markFailed(ctx, file, resolution.missingFieldIds)
                    return
                }

                is FooterResolution.Resolved -> resolution
            }

        val stats =
            if (resolved.belowFloor) {
                emptyList()
            } else {
                resolved.aggs.map {
                    ColumnStats(
                        it.fieldId,
                        it.valueCount,
                        it.nullCount,
                        it.nanCount,
                        it.sizeBytes,
                        it.lowerBound,
                        it.upperBound,
                    )
                }
            }
        val d = db.dialect
        val flipped =
            try {
                // Hold the catalog commit lock across both guards and the stats write
                // so concurrent DDL (type promotions) or expiry cannot commit between
                // the floor/alter checks and the stats insert on PostgreSQL.
                db.writeBatch(catalog, "hydrate", commitLock = CommitLockPath.COMMIT) {
                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_catalog
                         WHERE catalog_id = :cid AND earliest_snapshot_id > :planHead
                        """,
                        mapOf("cid" to cid, "planHead" to ctx.head),
                    ) { HYDRATE_CHANGED }

                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_snapshot_change
                         WHERE catalog_id = :cid
                           AND object_id = :tid
                           AND snapshot_id > :planHead
                           AND kind IN ('table_altered', 'table_dropped')
                        """,
                        mapOf("cid" to cid, "tid" to file.tableId, "planHead" to ctx.head),
                    ) { HYDRATE_CHANGED }

                    affectOne(
                        """
                        UPDATE hog_data_file
                           SET stats_state = 'provided',
                               split_offsets = :splits,
                               missing_field_ids = :mfi,
                               prefix_quarantined = :pq
                         WHERE catalog_id = :cid
                           AND data_file_id = :fid
                           AND stats_state = 'pending'
                           AND end_snapshot IS NULL
                           AND EXISTS (
                               SELECT 1 FROM hog_table t
                                WHERE t.catalog_id = hog_data_file.catalog_id
                                  AND t.table_id = hog_data_file.table_id
                                  AND t.dropped_snapshot IS NULL
                           )
                        """,
                        mapOf(
                            "cid" to cid,
                            "fid" to file.id,
                            "splits" to d.bindLongList(resolved.splitOffsets),
                            "mfi" to d.bindBool(resolved.missingFieldIds),
                            "pq" to d.bindBool(resolved.mismatch != null),
                        ),
                    ) { HYDRATE_CHANGED }

                    for (st in stats) {
                        execute(
                            """
                            ${d.insertIgnorePrefix()} hog_file_column_stats
                                (catalog_id, data_file_id, field_id, value_count, null_count,
                                 nan_count, size_bytes, lower_bound, upper_bound)
                            VALUES (:cid, :fid, :fieldId, :vc, :nc, :nan, :sb, :lo, :hi)
                            ${d.insertIgnoreSuffix("catalog_id, data_file_id, field_id")}
                            """,
                            mapOf(
                                "cid" to cid,
                                "fid" to file.id,
                                "fieldId" to st.fieldId,
                                "vc" to st.valueCount,
                                "nc" to st.nullCount,
                                "nan" to (st.nanCount ?: TypedNull.BIGINT),
                                "sb" to (st.sizeBytes ?: TypedNull.BIGINT),
                                "lo" to (st.lowerBound?.let(d::bindBytes) ?: TypedNull.BINARY),
                                "hi" to (st.upperBound?.let(d::bindBytes) ?: TypedNull.BINARY),
                            ),
                        )
                    }
                }
                true
            } catch (e: HoglakeException.CommitConflict) {
                if (e === HYDRATE_CHANGED) false else throw e
            }

        if (!flipped) {
            log.info { "file ${file.id} of catalog '$catalog' changed under its hydration; not flipped" }
            return
        }
        tally.hydrated++
        if (resolved.belowFloor) tally.belowFloor++
        if (resolved.mismatch != null) {
            tally.quarantined++
            log.warn {
                "file ${file.id} (${file.path}) of catalog '$catalog' quarantined: its footer does not prove " +
                    "every row holds its object-prefix value (${resolved.mismatch})"
            }
        }
        Metrics.statsHydrated(if (resolved.mismatch != null) "quarantined" else "provided")
    }

    private fun loadColumnsWithLatestTypes(
        catalog: String,
        cid: Long,
        tableId: Long,
        beginSnapshot: Long,
        headSnapshot: Long,
    ): List<Column> {
        val historical = reader.loadColumnsAt(catalog, cid, tableId, beginSnapshot)
        // Resolve the newest version of every historical field as of headSnapshot,
        // including fields that were promoted and subsequently dropped, so retained
        // snapshots between the promotion and drop receive the promoted bound width.
        val latestTypeById =
            db.query(
                catalog,
                """
                SELECT field_id, col_type
                  FROM hog_column
                 WHERE catalog_id = :cid
                   AND table_id = :tid
                   AND begin_snapshot <= :head
                 ORDER BY field_id ASC, begin_snapshot DESC
                """,
                mapOf("cid" to cid, "tid" to tableId, "head" to headSnapshot),
            ).rows
                .groupBy { it.long("field_id") }
                .mapValues { (_, rows) -> ColType.fromWire(rows.first().string("col_type")) }

        fun patch(cols: List<Column>): List<Column> =
            cols.map { c ->
                val latestType = latestTypeById[c.fieldId]
                val patchedDef =
                    if (latestType != null && latestType != c.def.type) c.def.copy(type = latestType) else c.def
                c.copy(def = patchedDef, children = patch(c.children))
            }
        return patch(historical)
    }

    private fun prefixValue(
        catalog: String,
        cid: Long,
        file: PendingFile,
        fieldId: Long,
        keyIndexes: MutableMap<Pair<Long, Long>, Int?>,
    ): String? {
        val specId = file.specId ?: return null
        val key = file.tableId to specId
        val keyIndex =
            if (key in keyIndexes) {
                keyIndexes[key]
            } else {
                val fields =
                    db.query(
                        catalog,
                        """
                        SELECT source_field_id, transform, transform_param
                          FROM hog_partition_field
                         WHERE catalog_id = :cid AND table_id = :tid AND spec_id = :specId
                         ORDER BY key_index ASC
                        """,
                        mapOf("cid" to cid, "tid" to file.tableId, "specId" to specId),
                    ).rows.map { r ->
                        PartitionFieldDef(
                            sourceFieldId = r.long("source_field_id"),
                            transform = Transform.fromWire(r.string("transform")),
                            transformParam = r.intOrNull("transform_param"),
                        )
                    }
                ObjectPrefix.keyIndex(fields, fieldId).also { keyIndexes[key] = it }
            } ?: return null
        return db.query(
            catalog,
            """
            SELECT value
              FROM hog_file_partition_value
             WHERE catalog_id = :cid AND data_file_id = :fid AND key_index = :ki
            """,
            mapOf("cid" to cid, "fid" to file.id, "ki" to keyIndex),
        ).firstRow()?.stringOrNull("value")
    }

    private fun markFailed(
        ctx: SweepContext,
        file: PendingFile,
        missingFieldIds: Boolean?,
    ) {
        val cid = ctx.cid
        val d = db.dialect
        val mfiClause =
            if (missingFieldIds != null) {
                ", missing_field_ids = :mfi"
            } else {
                ""
            }
        val marked =
            try {
                db.writeBatch(ctx.catalog, "hydrate-failed") {
                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_catalog
                         WHERE catalog_id = :cid AND earliest_snapshot_id > :planHead
                        """,
                        mapOf("cid" to cid, "planHead" to ctx.head),
                    ) { HYDRATE_CHANGED }

                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_snapshot_change
                         WHERE catalog_id = :cid
                           AND object_id = :tid
                           AND snapshot_id > :planHead
                           AND kind IN ('table_altered', 'table_dropped')
                        """,
                        mapOf("cid" to cid, "tid" to file.tableId, "planHead" to ctx.head),
                    ) { HYDRATE_CHANGED }

                    affectOne(
                        """
                        UPDATE hog_data_file
                           SET stats_state = 'failed'$mfiClause
                         WHERE catalog_id = :cid
                           AND data_file_id = :fid
                           AND stats_state = 'pending'
                           AND end_snapshot IS NULL
                           AND EXISTS (
                               SELECT 1 FROM hog_table t
                                WHERE t.catalog_id = hog_data_file.catalog_id
                                  AND t.table_id = hog_data_file.table_id
                                  AND t.dropped_snapshot IS NULL
                           )
                        """,
                        buildMap<String, Any?> {
                            put("cid", cid)
                            put("fid", file.id)
                            if (missingFieldIds != null) put("mfi", d.bindBool(missingFieldIds))
                        },
                    ) { HYDRATE_CHANGED }
                }
                true
            } catch (e: HoglakeException.CommitConflict) {
                if (e === HYDRATE_CHANGED) false else throw e
            }
        if (!marked) {
            log.info { "file ${file.id} of catalog '${ctx.catalog}' changed under its hydration; not marked failed" }
            return
        }
        ctx.tally.failed++
        ctx.lastUnresolved = file.id
        Metrics.statsHydrated("failed")
    }

    companion object {
        const val DEFAULT_SWEEP_BUDGET_MS: Long = ExpiryService.PURGE_BUDGET_MS
        const val DEFAULT_MAX_FOOTER_BYTES: Long = HogliteHydrator.DEFAULT_MAX_FOOTER_BYTES
        private const val PAGE_ROWS: Int = 100
        private val HYDRATE_CHANGED = HoglakeException.CommitConflict("file or table changed under hydration")
        private val refusalCursors = ConcurrentHashMap<Pair<String, Long?>, Long>()
    }
}
