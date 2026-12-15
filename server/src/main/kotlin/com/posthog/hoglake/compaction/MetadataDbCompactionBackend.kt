package com.posthog.hoglake.compaction

import com.posthog.hoglake.compaction.CompactionService.GroupOutcome
import com.posthog.hoglake.compaction.CompactionWork.Bucket
import com.posthog.hoglake.compaction.CompactionWork.CandidateFetch
import com.posthog.hoglake.compaction.CompactionWork.PlanWithContext
import com.posthog.hoglake.compaction.CompactionWork.PlannedWork
import com.posthog.hoglake.compaction.CompactionWork.TableContext
import com.posthog.hoglake.compaction.CompactionWork.WorkItem
import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.hoglite.HogliteCompactionCursors
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CompactionResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.ObjectPrefixLayout
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.service.CompactionBackend
import io.github.oshai.kotlinlogging.KotlinLogging
import org.jdbi.v3.core.statement.UnableToExecuteStatementException
import java.lang.ref.ReferenceQueue
import java.lang.ref.WeakReference
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * Shared [CompactionBackend] over [MetadataDb] on the converged `hog_*` schema.
 *
 * Delegates rewriting, sorting, DV merging, and packing to [CompactionExecutor]
 * through a portable [CompactionStorage] implementation executing identical SQL
 * on PostgreSQL and converged SQLite. No database transaction ever spans
 * object-store I/O.
 */
class MetadataDbCompactionBackend internal constructor(
    private val db: MetadataDb,
    objectStore: ObjectStore,
    private val defaults: CompactionConfig,
    private val beforeCommit: (catalog: String, group: CompactionGroup) -> Unit = { _, _ -> },
    private val cursors: HogliteCompactionCursors = HogliteCompactionCursors(),
    private val resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
    private val filterTrustedCandidate: (catalog: String, dataPath: String, candidate: CompactionCandidate) -> Boolean =
        { _, _, _ -> true },
) : CompactionBackend {
    constructor(
        db: MetadataDb,
        objectStore: ObjectStore,
        defaults: CompactionConfig,
        beforeCommit: (catalog: String, group: CompactionGroup) -> Unit = { _, _ -> },
        resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
        filterTrustedCandidate: (catalog: String, dataPath: String, candidate: CompactionCandidate) -> Boolean =
            { _, _, _ -> true },
    ) : this(
        db = db,
        objectStore = objectStore,
        defaults = defaults,
        beforeCommit = beforeCommit,
        cursors = HogliteCompactionCursors(),
        resolveExpectedDataPath = resolveExpectedDataPath,
        filterTrustedCandidate = filterTrustedCandidate,
    )

    private val reader = MetadataDbCatalogReader(db)
    private val runs = MetadataDbMaintenanceRunStore(db)
    private val log = KotlinLogging.logger {}
    private val storage = DbCompactionStorage()
    private val executor = CompactionExecutor(storage, objectStore, cursors.variantLayouts, cursors.memoryRefusals)

    private class PlanningState(
        val head: Long,
        val sqlCatalogId: Long,
        val dataPath: String,
    ) {
        var candidates: List<Long> = emptyList()
    }

    private data class WindowCursor(
        val afterBytes: Long,
        val afterFileId: Long,
        val carried: List<Long>,
    )

    private class TableNoLongerLive(tableId: Long) : RuntimeException("table $tableId is no longer live")

    /**
     * Identity-keyed weak map for per-[TableContext] planning state so overlapping
     * sweeps never evict one another and finished sweeps are reclaimed by GC
     * regardless of mutable fields on [TableContext].
     */
    private class WeakIdentityStateMap {
        private val queue = ReferenceQueue<TableContext>()
        private val map = ConcurrentHashMap<WeakKey, PlanningState>()

        private class WeakKey(
            referent: TableContext,
            queue: ReferenceQueue<TableContext>?,
        ) : WeakReference<TableContext>(referent, queue) {
            private val hash = System.identityHashCode(referent)

            override fun hashCode(): Int = hash

            override fun equals(other: Any?): Boolean {
                if (this === other) return true
                if (other !is WeakKey) return false
                val a = get() ?: return false
                val b = other.get() ?: return false
                return a === b
            }
        }

        private fun expunge() {
            while (true) {
                val ref = queue.poll() ?: break
                map.remove(ref)
            }
        }

        operator fun set(
            ctx: TableContext,
            state: PlanningState,
        ) {
            expunge()
            map[WeakKey(ctx, queue)] = state
        }

        fun getValue(ctx: TableContext): PlanningState {
            expunge()
            return map[WeakKey(ctx, null)]
                ?: throw IllegalStateException("missing planning state for compaction table context")
        }
    }

    private val states = WeakIdentityStateMap()
    private val catalogNames = ConcurrentHashMap<Long, String>()
    private val sqlCatalogIds = ConcurrentHashMap<Long, Long>()
    private val tableIds = ConcurrentHashMap<Triple<String, String, String>, Long>()
    private val claims = ConcurrentHashMap<Triple<String, Long, String>, List<Long>>()
    private val windowCursors = ConcurrentHashMap<Pair<String, Long>, WindowCursor>()

    private fun executorCatalogId(
        catalog: String,
        sqlCid: Long,
    ): Long =
        cursors.catalogId(catalog).also {
            catalogNames[it] = catalog
            sqlCatalogIds[it] = sqlCid
        }

    override fun runOnce(
        catalog: String,
        batchOverride: Int?,
        trigger: MaintenanceTrigger,
    ): CompactionResult =
        runOnce(catalog, defaults.copy(maxGroupsPerRun = batchOverride ?: defaults.maxGroupsPerRun), trigger)

    fun runOnce(
        catalog: String,
        cfg: CompactionConfig,
        trigger: MaintenanceTrigger = MaintenanceTrigger.MANUAL,
    ): CompactionResult =
        db.inOperation(catalog, "compaction") {
            executor.runOnce(catalog, cfg, trigger)
        }

    private fun interrupted() {
        if (Thread.currentThread().isInterrupted) throw InterruptedException("compaction cancelled")
    }

    private fun claimKey(fileId: Long): String = "file:$fileId"

    private fun validatedDataPath(
        catalog: String,
        cat: MetadataDbCatalogReader.CatalogRow,
    ): String =
        if (resolveExpectedDataPath != null) {
            resolveExpectedDataPath.invoke(catalog, cat)
        } else if (db.dialect.engine == DbEngine.SQLITE) {
            throw HoglakeException.DataPathUnverified(
                "compaction requires a verified trusted data_path resolver on single-tenant SQLite",
            )
        } else {
            cat.dataPath
        }

    private fun context(
        catalog: String,
        tableId: Long,
        cfg: CompactionConfig,
    ): TableContext {
        val cat = reader.requireCatalog(catalog)
        val cid = cat.catalogId
        val execCid = executorCatalogId(catalog, cid)
        val head = cat.headSnapshotId
        val validatedDataPath = validatedDataPath(catalog, cat)

        val tableRow =
            db.query(
                catalog,
                """
                SELECT ns.name AS namespace,
                       ns.contained_field, ns.contained_value, ns.contained_org,
                       tv.name AS table_name
                  FROM hog_table t
                  JOIN hog_table_version tv
                    ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id AND tv.end_snapshot IS NULL
                  JOIN hog_namespace ns
                    ON ns.catalog_id = tv.catalog_id AND ns.namespace_id = tv.namespace_id
                 WHERE t.catalog_id = :cid
                   AND t.table_id = :tid
                   AND t.dropped_snapshot IS NULL
                """,
                mapOf("cid" to cid, "tid" to tableId),
            ).firstRow() ?: throw TableNoLongerLive(tableId)

        val containment =
            tableRow.stringOrNull("contained_field")?.let { field ->
                NamespaceContainment(
                    field = field,
                    value = tableRow.long("contained_value"),
                    org = tableRow.stringOrNull("contained_org"),
                )
            }
        val state = PlanningState(head = head, sqlCatalogId = cid, dataPath = validatedDataPath)
        val columns = reader.loadColumnsAt(catalog, cid, tableId, head)
        val sort = reader.loadSortSpecAt(catalog, cid, tableId, head)
        val prefixField = reader.loadLayoutAt(catalog, cid, tableId, head)
        val prefixColumn = prefixField?.let { id -> columns.singleOrNull { it.fieldId == id } }
        val prefix =
            prefixColumn?.takeIf { it.def.type in ObjectPrefix.ALLOWED_TYPES }
                ?.let { ObjectPrefixLayout(it.fieldId, it.def.name, it.def.type) }
        return TableContext(
            catalogId = execCid,
            catalog = catalog,
            namespace = tableRow.string("namespace"),
            table = tableRow.string("table_name"),
            tableId = tableId,
            dataPath = validatedDataPath,
            columns = columns,
            sortId = sort?.sortId,
            sortFields = sort?.fields ?: emptyList(),
            sortBeginSnapshot = sort?.beginSnapshot,
            sortSpill = if (sort?.fields?.isNotEmpty() == true) cfg.sortSpill(columns) else null,
            variantCompaction = cfg.variantCompactionFor(catalog),
            objectPrefixFieldId = prefixField,
            objectPrefix = prefix,
            prefixKeyIndex = mutableMapOf(),
            inputOpenParallelism = cfg.inputOpenParallelism,
            commitLockTimeoutMs = cfg.commitLockTimeoutMs,
            maxNodesPerRow = cfg.maxNodesPerRow,
            codec = cfg.codec,
            containment = containment,
        ).also { states[it] = state }
    }

    private fun emptyFetch(
        ctx: TableContext,
        cfg: CompactionConfig,
    ): CandidateFetch = CandidateFetch(ctx, cfg.targetBytes, emptyMap(), 0, 0, 0, false)

    private fun fetch(
        catalog: String,
        namespace: String,
        table: String,
        cfg: CompactionConfig,
    ): CandidateFetch {
        interrupted()
        val tableId =
            tableIds[Triple(catalog, namespace, table)]
                ?: throw HoglakeException.NotFound("table $namespace.$table")
        val ctx = context(catalog, tableId, cfg)
        if (!executor.canPlan(ctx)) return emptyFetch(ctx, cfg)
        val m = states.getValue(ctx)
        val cid = m.sqlCatalogId
        val d = db.dialect
        val verifiedOnly =
            if (ctx.objectPrefixFieldId != null) {
                "AND f.stats_state = 'provided' AND f.prefix_quarantined = ${d.boolLit(false)} "
            } else {
                ""
            }
        val budget = cfg.candidateBudget
        val cursorKey = catalog to tableId
        val start = windowCursors[cursorKey]
        val rawRows = mutableListOf<com.posthog.hoglake.db.MetadataRow>()
        val carriedIds = start?.carried.orEmpty().take(maxOf(0, budget - 1))
        if (carriedIds.isNotEmpty()) {
            for (chunk in carriedIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                interrupted()
                val params =
                    buildMap<String, Any?>(chunk.size + 4) {
                        put("cid", cid)
                        put("tid", tableId)
                        put("targetBytes", cfg.targetBytes)
                        put("head", m.head)
                        chunk.forEachIndexed { i, id -> put("f$i", id) }
                    }
                val placeholders = chunk.indices.joinToString(", ") { ":f$it" }
                rawRows +=
                    db.query(
                        catalog,
                        """
                        SELECT f.data_file_id, f.path, f.record_count, f.file_size_bytes, f.footer_size,
                               f.row_id_start, f.explicit_row_ids, f.begin_snapshot, f.spec_id,
                               dv.delete_file_id AS dv_id, dv.path AS dv_path, dv.delete_count AS dv_count
                          FROM hog_data_file f
                          LEFT JOIN hog_delete_file dv
                            ON dv.catalog_id = f.catalog_id
                           AND dv.data_file_id = f.data_file_id
                           AND dv.end_snapshot IS NULL
                         WHERE f.catalog_id = :cid
                           AND f.table_id = :tid
                           AND f.end_snapshot IS NULL
                           AND f.file_size_bytes < :targetBytes
                           AND f.begin_snapshot <= :head
                           $verifiedOnly
                           AND f.data_file_id IN ($placeholders)
                         ORDER BY f.file_size_bytes ASC, f.data_file_id ASC
                        """,
                        params,
                    ).rows
            }
        }
        var afterBytes = start?.afterBytes ?: -1L
        var afterFileId = start?.afterFileId ?: -1L
        var exhausted = false
        var lastPagedRow: com.posthog.hoglake.db.MetadataRow? = null
        while (rawRows.size < budget) {
            interrupted()
            val limit = minOf(PAGE_SIZE, budget - rawRows.size)
            val page =
                db.query(
                    catalog,
                    """
                    SELECT f.data_file_id, f.path, f.record_count, f.file_size_bytes, f.footer_size,
                           f.row_id_start, f.explicit_row_ids, f.begin_snapshot, f.spec_id,
                           dv.delete_file_id AS dv_id, dv.path AS dv_path, dv.delete_count AS dv_count
                      FROM hog_data_file f
                      LEFT JOIN hog_delete_file dv
                        ON dv.catalog_id = f.catalog_id
                       AND dv.data_file_id = f.data_file_id
                       AND dv.end_snapshot IS NULL
                     WHERE f.catalog_id = :cid
                       AND f.table_id = :tid
                       AND f.end_snapshot IS NULL
                       AND f.file_size_bytes < :targetBytes
                       AND f.begin_snapshot <= :head
                       $verifiedOnly
                       AND (f.file_size_bytes, f.data_file_id) > (:afterBytes, :afterFileId)
                     ORDER BY f.file_size_bytes ASC, f.data_file_id ASC
                     LIMIT :limit
                    """,
                    mapOf(
                        "cid" to cid,
                        "tid" to tableId,
                        "targetBytes" to cfg.targetBytes,
                        "head" to m.head,
                        "afterBytes" to afterBytes,
                        "afterFileId" to afterFileId,
                        "limit" to limit,
                    ),
                ).rows
            rawRows += page
            if (page.isNotEmpty()) {
                lastPagedRow = page.last()
                afterBytes = lastPagedRow.long("file_size_bytes")
                afterFileId = lastPagedRow.long("data_file_id")
            }
            if (page.size < limit) {
                exhausted = true
                break
            }
        }

        val partitionedIds =
            rawRows.mapNotNull { r ->
                if (r.longOrNull("spec_id") != null) r.long("data_file_id") else null
            }
        val partValuesByFile = reader.loadPartitionValues(catalog, cid, partitionedIds)
        val candidates =
            rawRows.map { r ->
                val fid = r.long("data_file_id")
                val specId = r.longOrNull("spec_id")
                val pvals = if (specId == null) null else partValuesByFile[fid].orEmpty()
                CompactionCandidate(
                    dataFileId = fid,
                    path = r.string("path"),
                    recordCount = r.long("record_count"),
                    fileSizeBytes = r.long("file_size_bytes"),
                    footerSize = r.longOrNull("footer_size"),
                    rowIdStart = r.long("row_id_start"),
                    explicitRowIds = r.bool("explicit_row_ids"),
                    dv =
                        r.longOrNull("dv_id")?.let { dvId ->
                            LiveDv(dvId, r.string("dv_path"), r.long("dv_count"))
                        },
                    beginSnapshot = r.long("begin_snapshot"),
                ) to Pair(specId, pvals)
            }
        val admitted = candidates.filter { (cand, _) -> filterTrustedCandidate(catalog, m.dataPath, cand) }
        val byBucket = admitted.groupBy({ Bucket(it.second.first, it.second.second) }) { it.first }
        if (ctx.objectPrefixFieldId != null) {
            val specIds = byBucket.keys.mapNotNull { it.specId }.distinct()
            for (chunk in specIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                val params =
                    buildMap<String, Any?>(chunk.size + 2) {
                        put("cid", cid)
                        put("tid", tableId)
                        chunk.forEachIndexed { i, sid -> put("s$i", sid) }
                    }
                val placeholders = chunk.indices.joinToString(", ") { ":s$it" }
                val fieldRows =
                    db.query(
                        catalog,
                        """
                        SELECT spec_id, source_field_id, transform, transform_param
                          FROM hog_partition_field
                         WHERE catalog_id = :cid AND table_id = :tid AND spec_id IN ($placeholders)
                         ORDER BY spec_id ASC, key_index ASC
                        """,
                        params,
                    ).rows
                val grouped = fieldRows.groupBy { it.long("spec_id") }
                for (sid in chunk) {
                    val fields =
                        grouped[sid].orEmpty().map { r ->
                            PartitionFieldDef(
                                sourceFieldId = r.long("source_field_id"),
                                transform = Transform.fromWire(r.string("transform")),
                                transformParam = r.intOrNull("transform_param"),
                            )
                        }
                    val idxMap = ctx.prefixKeyIndex as MutableMap<Long, Int?>
                    idxMap[sid] = ObjectPrefix.keyIndex(fields, ctx.objectPrefixFieldId)
                }
            }
        }
        m.candidates = admitted.map { it.first.dataFileId }
        if (!exhausted && lastPagedRow != null) {
            val lastBucket = Bucket(candidates.last().second.first, candidates.last().second.second)
            val tail =
                byBucket[lastBucket].orEmpty()
                    .takeLast(maxOf(0, cfg.minInputFiles - 1))
                    .map { it.dataFileId }
            windowCursors[cursorKey] =
                WindowCursor(
                    afterBytes = lastPagedRow.long("file_size_bytes"),
                    afterFileId = lastPagedRow.long("data_file_id"),
                    carried = tail,
                )
        } else {
            windowCursors.remove(cursorKey)
        }
        return CandidateFetch(
            ctx = ctx,
            budget = cfg.targetBytes,
            byBucket = byBucket,
            candidatesFetched = rawRows.size.toLong(),
            bucketsConsidered = byBucket.size.toLong(),
            bucketsAvailable = byBucket.size.toLong(),
            truncated = !exhausted || start != null,
        )
    }

    private fun purgeExpiredClaims(catalog: String) {
        val cid = db.resolveCatalogId(catalog)
        val now = Instant.now()
        db.writeBatch(catalog, "compact-purge") {
            execute(
                """
                DELETE FROM hog_compaction_claim
                 WHERE catalog_id = :cid
                   AND expires_at <= :now
                   AND (table_id, group_key) IN (
                       SELECT table_id, group_key FROM hog_compaction_claim
                        WHERE catalog_id = :cid AND expires_at <= :now
                        ORDER BY table_id ASC, group_key ASC
                        LIMIT :limit
                   )
                """,
                mapOf("cid" to cid, "now" to now, "limit" to PAGE_SIZE),
            )
        }
    }

    private fun claimGroup(
        catalog: String,
        cid: Long,
        tableId: Long,
        group: CompactionGroup,
        claimant: UUID,
        ttlSeconds: Long,
    ): Boolean {
        val now = Instant.now()
        val expires = now.plusSeconds(ttlSeconds)
        val d = db.dialect
        return try {
            db.writeBatch(catalog, "compact-claim") {
                for (file in group.files) {
                    affectOne(
                        """
                        INSERT INTO hog_compaction_claim
                            (catalog_id, table_id, group_key, input_file_ids, claimant, claimed_at, expires_at)
                        VALUES (:cid, :tid, :gkey, :ids, :claimant, :now, :expires)
                        ON CONFLICT (catalog_id, table_id, group_key) DO UPDATE
                           SET claimant = excluded.claimant,
                               claimed_at = excluded.claimed_at,
                               expires_at = excluded.expires_at
                         WHERE hog_compaction_claim.expires_at <= excluded.claimed_at
                        """,
                        mapOf(
                            "cid" to cid,
                            "tid" to tableId,
                            "gkey" to claimKey(file.dataFileId),
                            "ids" to d.bindLongList(listOf(file.dataFileId)),
                            "claimant" to d.bindUuid(claimant),
                            "now" to now,
                            "expires" to expires,
                        ),
                    ) { CLAIM_BUSY }
                }
            }
            true
        } catch (e: HoglakeException.CommitConflict) {
            if (e === CLAIM_BUSY) false else throw e
        }
    }

    private inner class DbCompactionStorage : CompactionStorage {
        override fun <T> withPlanningSession(body: (CompactionStorage.PlanningSession) -> T): T =
            body(
                object : CompactionStorage.PlanningSession {
                    override fun fetch(
                        catalog: String,
                        namespace: String,
                        table: String,
                        cfg: CompactionConfig,
                    ): CandidateFetch = this@MetadataDbCompactionBackend.fetch(catalog, namespace, table, cfg)

                    override fun liveClaimedFileIds(ctx: TableContext): Set<Long> {
                        val result = hashSetOf<Long>()
                        val now = Instant.now()
                        val st = states.getValue(ctx)
                        val candidates = st.candidates
                        val sqlCid = st.sqlCatalogId
                        for (chunk in candidates.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                            interrupted()
                            val params =
                                buildMap<String, Any?>(chunk.size + 3) {
                                    put("cid", sqlCid)
                                    put("tid", ctx.tableId)
                                    put("now", now)
                                    chunk.forEachIndexed { i, id -> put("k$i", claimKey(id)) }
                                }
                            val placeholders = chunk.indices.joinToString(", ") { ":k$it" }
                            val rows =
                                db.query(
                                    ctx.catalog,
                                    """
                                    SELECT group_key
                                      FROM hog_compaction_claim
                                     WHERE catalog_id = :cid
                                       AND table_id = :tid
                                       AND group_key IN ($placeholders)
                                       AND expires_at > :now
                                    """,
                                    params,
                                ).rows
                            rows.mapTo(result) { it.string("group_key").removePrefix("file:").toLong() }
                        }
                        return result
                    }

                    override fun reserve(
                        planned: PlanWithContext,
                        cfg: CompactionConfig,
                        room: Int,
                        claimant: UUID,
                    ): PlannedWork {
                        val ctx = planned.ctx
                        val items = mutableListOf<WorkItem>()
                        var busy = 0L
                        try {
                            for (group in planned.plan.groups) {
                                if (items.size >= room) break
                                interrupted()
                                val acquired =
                                    !cfg.claimsEnabled ||
                                        claimGroup(
                                            ctx.catalog,
                                            states.getValue(ctx).sqlCatalogId,
                                            ctx.tableId,
                                            group,
                                            claimant,
                                            cfg.claimTtlSeconds,
                                        )
                                if (!acquired) {
                                    busy++
                                    continue
                                }
                                val key = CompactionClaimKey.groupKey(group)
                                if (cfg.claimsEnabled) {
                                    claims[Triple(ctx.catalog, ctx.tableId, key)] = group.files.map { it.dataFileId }
                                }
                                items += WorkItem(ctx, group, claimant.takeIf { cfg.claimsEnabled })
                            }
                        } catch (error: Throwable) {
                            for (item in items) {
                                if (item.claimant != null) {
                                    runCatching { releaseClaim(ctx, CompactionClaimKey.groupKey(item.group), claimant) }
                                }
                            }
                            throw error
                        }
                        return PlannedWork(planned.plan.copy(claimedGroups = planned.plan.claimedGroups + busy), items)
                    }
                },
            )

        override fun liveTables(catalog: String): List<Pair<String, String>> {
            interrupted()
            val cat = reader.requireCatalog(catalog)
            validatedDataPath(catalog, cat)
            val cid = cat.catalogId
            executorCatalogId(catalog, cid)
            val result = mutableListOf<Pair<String, String>>()
            var afterTableId = -1L
            while (true) {
                interrupted()
                val rows =
                    db.query(
                        catalog,
                        """
                        SELECT ns.name AS namespace, tv.name AS table_name, t.table_id
                          FROM hog_table t
                          JOIN hog_table_version tv
                            ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id AND tv.end_snapshot IS NULL
                          JOIN hog_namespace ns
                            ON ns.catalog_id = tv.catalog_id AND ns.namespace_id = tv.namespace_id
                         WHERE t.catalog_id = :cid
                           AND t.dropped_snapshot IS NULL
                           AND t.table_id > :afterId
                         ORDER BY t.table_id ASC
                         LIMIT :limit
                        """,
                        mapOf("cid" to cid, "afterId" to afterTableId, "limit" to PAGE_SIZE),
                    ).rows
                for (row in rows) {
                    val nsName = row.string("namespace")
                    val tName = row.string("table_name")
                    val tid = row.long("table_id")
                    tableIds[Triple(catalog, nsName, tName)] = tid
                    result += nsName to tName
                    afterTableId = tid
                }
                if (rows.size < PAGE_SIZE) break
            }
            return result
        }

        override fun purgeExpired(catalog: String) = purgeExpiredClaims(catalog)

        override fun refreshClaim(
            ctx: TableContext,
            claimKey: String,
            bucketKeys: List<String>,
            claimant: UUID,
            cfg: CompactionConfig,
        ): Boolean {
            val ids = claims[Triple(ctx.catalog, ctx.tableId, claimKey)] ?: return false
            val now = Instant.now()
            val newExpires = now.plusSeconds(cfg.claimTtlSeconds)
            val d = db.dialect
            return try {
                db.writeBatch(ctx.catalog, "compact-refresh") {
                    for (id in ids) {
                        affectOne(
                            """
                            UPDATE hog_compaction_claim
                               SET expires_at = :newExpires
                             WHERE catalog_id = :cid
                               AND table_id = :tid
                               AND group_key = :gkey
                               AND claimant = :claimant
                               AND expires_at > :now
                            """,
                            mapOf(
                                "cid" to sqlCatalogIds.getValue(ctx.catalogId),
                                "tid" to ctx.tableId,
                                "gkey" to claimKey(id),
                                "claimant" to d.bindUuid(claimant),
                                "now" to now,
                                "newExpires" to newExpires,
                            ),
                        ) { CLAIM_BUSY }
                    }
                }
                true
            } catch (e: HoglakeException.CommitConflict) {
                if (e === CLAIM_BUSY) false else throw e
            }
        }

        override fun releaseClaim(
            ctx: TableContext,
            claimKey: String,
            claimant: UUID,
        ) {
            val key = Triple(ctx.catalog, ctx.tableId, claimKey)
            val ids = claims[key] ?: return
            val d = db.dialect
            db.writeBatch(ctx.catalog, "compact-release") {
                for (id in ids) {
                    execute(
                        """
                        DELETE FROM hog_compaction_claim
                         WHERE catalog_id = :cid
                           AND table_id = :tid
                           AND group_key = :gkey
                           AND claimant = :claimant
                        """,
                        mapOf(
                            "cid" to sqlCatalogIds.getValue(ctx.catalogId),
                            "tid" to ctx.tableId,
                            "gkey" to claimKey(id),
                            "claimant" to d.bindUuid(claimant),
                        ),
                    )
                }
            }
            claims.remove(key, ids)
        }

        override fun settleClaim(
            ctx: TableContext,
            claimKey: String,
            claimant: UUID,
            cfg: CompactionConfig,
            committed: Boolean,
            inputFileIds: List<Long>?,
        ) = releaseClaim(ctx, claimKey, claimant)

        override fun stageOutputPath(
            catalogId: Long,
            outputPath: String,
        ): Long =
            this@MetadataDbCompactionBackend.stageOutputPath(
                catalogNames.getValue(catalogId),
                sqlCatalogIds.getValue(catalogId),
                outputPath,
            )

        override fun publish(
            ctx: TableContext,
            group: CompactionGroup,
            outputPath: String,
            outputBytes: Long,
            footerSize: Long,
            stats: List<ColumnStats>?,
            splitOffsets: List<Long>?,
            survivors: Long,
            rowIdStart: Long,
            stagingId: Long,
        ): GroupOutcome {
            beforeCommit(ctx.catalog, group)
            val prefix = executor.prefixValue(ctx, group)
            return commitGroup(
                catalog = ctx.catalog,
                ctx = ctx,
                group = group,
                outputPath = outputPath,
                outputBytes = outputBytes,
                footerSize = footerSize,
                stats = stats,
                splitOffsets = splitOffsets,
                survivors = survivors,
                rowIdStart = rowIdStart,
                stagingId = stagingId,
                prefixValue = prefix,
            )
        }

        override fun recorded(
            catalog: String,
            trigger: MaintenanceTrigger,
            body: () -> CompactionResult,
        ): CompactionResult = runs.recorded(catalog, MaintenanceTask.COMPACTION, trigger, body = body)

        override fun isStatementLockTimeout(error: Throwable): Boolean =
            error is UnableToExecuteStatementException && Pg.isLockTimeout(error)

        override val carriesRequestAdmission: Boolean get() = db.dialect.engine == DbEngine.SQLITE

        override fun isTerminalFailure(error: Throwable): Boolean =
            error is HoglakeException.NotFound || error is HoglakeException.BackendUnavailable ||
                error is HoglakeException.CommitOutcomeUnknown || error is HoglakeException.DataPathUnverified ||
                error is InterruptedException || Thread.currentThread().isInterrupted

        override fun isRecoverablePlanningFailure(error: Throwable): Boolean =
            error is Exception && !isTerminalFailure(error)
    }

    private fun stageOutputPath(
        catalog: String,
        cid: Long,
        outputPath: String,
    ): Long {
        val d = db.dialect
        // Space before and after `RETURNING` so both PG and Hoglite return the generated removal_id.
        return db.writeBatch(catalog, "compact-stage") {
            query(
                """
                INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                VALUES (:cid, :path, 'data', 'compaction_staging', ${d.nowSql()}) RETURNING removal_id
                """,
                mapOf("cid" to cid, "path" to outputPath),
            )
        }[0].firstRow()!!.long("removal_id")
    }

    private fun commitGroup(
        catalog: String,
        ctx: TableContext,
        group: CompactionGroup,
        outputPath: String,
        outputBytes: Long,
        footerSize: Long,
        stats: List<ColumnStats>?,
        splitOffsets: List<Long>?,
        survivors: Long,
        rowIdStart: Long,
        stagingId: Long,
        prefixValue: String?,
    ): GroupOutcome {
        val st = states.getValue(ctx)
        val cid = st.sqlCatalogId
        val tid = ctx.tableId
        val ids = group.files.map { it.dataFileId }
        val idList = ids.joinToString(",")
        val planHead = st.head
        val d = db.dialect
        val clockSql = d.clockNowSql()
        var guardOutcome: GroupOutcome? = null
        var needsReStage = false

        fun guard(o: GroupOutcome): HoglakeException {
            guardOutcome = o
            return HoglakeException.CommitConflict("compaction guard refused: $o")
        }

        val retired = survivors == 0L
        var readbackSnapIdx = -1
        var readbackFileIdx = -1
        val results =
            try {
                db.writeBatch(
                    catalog = catalog,
                    txidPrefix = if (retired) "compact-retire" else "compact-commit",
                    commitLock = CommitLockPath.COMPACTION,
                    commitLockTimeoutMs = ctx.commitLockTimeoutMs,
                ) {
                    // 1. Staging ticket still untouched.
                    expectOne(
                        """
                        SELECT COUNT(*) FROM hog_file_removal
                         WHERE catalog_id = :cid
                           AND removal_id = :stagingId
                           AND drained_at IS NULL
                           AND claimed_at IS NULL
                           AND attempts = 0
                        """,
                        mapOf("cid" to cid, "stagingId" to stagingId),
                    ) {
                        needsReStage = true
                        guard(GroupOutcome.SkippedConflict)
                    }

                    // 2. Table still live & schema unchanged since planning.
                    expectOne(
                        """
                        SELECT COUNT(*) FROM hog_table
                         WHERE catalog_id = :cid AND table_id = :tid AND dropped_snapshot IS NULL
                        """,
                        mapOf("cid" to cid, "tid" to tid),
                    ) { guard(GroupOutcome.SkippedConflict) }

                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_catalog
                         WHERE catalog_id = :cid AND earliest_snapshot_id > :planHead
                        """,
                        mapOf("cid" to cid, "planHead" to planHead),
                    ) { guard(GroupOutcome.SkippedConflict) }

                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_snapshot_change
                         WHERE catalog_id = :cid
                           AND object_id = :tid
                           AND snapshot_id > :planHead
                           AND kind IN ('table_altered', 'table_dropped')
                        """,
                        mapOf("cid" to cid, "tid" to tid, "planHead" to planHead),
                    ) { guard(GroupOutcome.SkippedConflict) }

                    // 3. Live sort spec unchanged.
                    if (ctx.sortId == null) {
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_sort_spec
                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "tid" to tid),
                        ) { guard(GroupOutcome.SkippedConflict) }
                    } else {
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_sort_spec
                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL AND sort_id = :sortId
                            """,
                            mapOf("cid" to cid, "tid" to tid, "sortId" to ctx.sortId),
                        ) { guard(GroupOutcome.SkippedConflict) }
                    }

                    // 4. All input data files still live & DVs unchanged.
                    expectScalarInt(
                        ids.size.toLong(),
                        """
                        SELECT COUNT(*) FROM hog_data_file
                         WHERE catalog_id = :cid AND table_id = :tid
                           AND data_file_id IN ($idList)
                           AND end_snapshot IS NULL
                        """,
                        mapOf("cid" to cid, "tid" to tid),
                    ) { guard(GroupOutcome.SkippedConflict) }

                    for (f in group.files) {
                        val planned = f.dv
                        if (planned == null) {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_delete_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "fid" to f.dataFileId),
                            ) { guard(GroupOutcome.SkippedDvSuperseded) }
                        } else {
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_delete_file
                                 WHERE catalog_id = :cid
                                   AND data_file_id = :fid
                                   AND delete_file_id = :dvId
                                   AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "fid" to f.dataFileId, "dvId" to planned.deleteFileId),
                            ) { guard(GroupOutcome.SkippedDvSuperseded) }
                        }
                    }

                    // 5. Object-prefix layout guard (only when publishing a replacement file).
                    if (!retired) {
                        val plannedLayout = ctx.objectPrefix
                        if (ctx.objectPrefixFieldId == null) {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_table_layout
                                 WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            ) {
                                layoutMoved(ctx, outputPath)
                                guard(GroupOutcome.SkippedConflict)
                            }
                        } else if (plannedLayout != null && prefixValue != null) {
                            val parsingTypes =
                                ObjectPrefix.ALLOWED_TYPES
                                    .filter { ObjectPrefix.parseValue(prefixValue, it) != null }
                                    .map { it.wire }
                            val typePlaceholders = parsingTypes.indices.joinToString(", ") { ":tp$it" }
                            expectOne(
                                """
                                SELECT COUNT(*)
                                  FROM hog_table_layout l
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = l.catalog_id AND tv.table_id = l.table_id
                                   AND tv.end_snapshot IS NULL
                                  JOIN hog_namespace ns
                                    ON ns.catalog_id = tv.catalog_id AND ns.namespace_id = tv.namespace_id
                                  JOIN hog_column c
                                    ON c.catalog_id = l.catalog_id AND c.table_id = l.table_id
                                   AND c.field_id = l.object_prefix_field_id AND c.end_snapshot IS NULL
                                 WHERE l.catalog_id = :cid
                                   AND l.table_id = :tid
                                   AND l.end_snapshot IS NULL
                                   AND l.object_prefix_field_id = :fieldId
                                   AND ns.name = :nsName
                                   AND tv.name = :tName
                                   AND c.name = :cName
                                   AND c.col_type IN ($typePlaceholders)
                                """,
                                buildMap<String, Any?> {
                                    put("cid", cid)
                                    put("tid", tid)
                                    put("fieldId", ctx.objectPrefixFieldId)
                                    put("nsName", ctx.namespace)
                                    put("tName", ctx.table)
                                    put("cName", plannedLayout.fieldName)
                                    parsingTypes.forEachIndexed { i, t -> put("tp$i", t) }
                                },
                            ) {
                                layoutMoved(ctx, outputPath)
                                guard(GroupOutcome.SkippedConflict)
                            }
                        } else {
                            error("object-prefix group of ${ctx.namespace}.${ctx.table} reached commit without prefix")
                        }
                    }

                    // 6. Allocate snapshot (and next_file_id when writing replacement file).
                    val allocSql =
                        if (retired) {
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1
                             WHERE catalog_id = :cid
                            """
                        } else {
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   next_file_id = next_file_id + 1
                             WHERE catalog_id = :cid
                            """
                        }
                    affectOne(allocSql, mapOf("cid" to cid)) { HoglakeException.NotFound("catalog '$catalog'") }

                    val commitMsg =
                        if (retired) {
                            "retired ${group.files.size} fully-deleted files of ${ctx.namespace}.${ctx.table}"
                        } else {
                            "compacted ${group.files.size} files of ${ctx.namespace}.${ctx.table}"
                        }
                    execute(
                        """
                        INSERT INTO hog_snapshot
                            (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                        VALUES (
                            :cid,
                            (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                            CASE
                                WHEN (SELECT snapshot_time FROM hog_snapshot
                                       WHERE catalog_id = :cid
                                         AND snapshot_id = (
                                             SELECT last_snapshot_id - 1 FROM hog_catalog WHERE catalog_id = :cid
                                         )) > $clockSql
                                THEN (SELECT snapshot_time FROM hog_snapshot
                                       WHERE catalog_id = :cid
                                         AND snapshot_id = (
                                             SELECT last_snapshot_id - 1 FROM hog_catalog WHERE catalog_id = :cid
                                         ))
                                ELSE $clockSql
                            END,
                            (SELECT schema_version FROM hog_catalog WHERE catalog_id = :cid),
                            'compaction',
                            :msg
                        )
                        """,
                        mapOf("cid" to cid, "msg" to commitMsg),
                    )
                    execute(
                        """
                        INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                        VALUES (
                            :cid,
                            (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                            :kind,
                            :tid
                        )
                        """,
                        mapOf("cid" to cid, "kind" to ChangeKind.TABLE_COMPACTED.wire, "tid" to tid),
                    )

                    // 7. Insert replacement file + partition values + column stats + settle staging ticket.
                    if (!retired) {
                        execute(
                            """
                            INSERT INTO hog_data_file
                                (catalog_id, data_file_id, table_id, begin_snapshot, path, file_format,
                                 record_count, file_size_bytes, footer_size, row_id_start,
                                 explicit_row_ids, spec_id, stats_state, split_offsets)
                            VALUES (
                                :cid,
                                (SELECT next_file_id - 1 FROM hog_catalog WHERE catalog_id = :cid),
                                :tid,
                                (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                                :path,
                                'parquet',
                                :rc,
                                :bytes,
                                :footer,
                                :rowStart,
                                ${d.boolLit(true)},
                                :specId,
                                :statsState,
                                :splits
                            )
                            """,
                            mapOf(
                                "cid" to cid,
                                "tid" to tid,
                                "path" to outputPath,
                                "rc" to survivors,
                                "bytes" to outputBytes,
                                "footer" to footerSize,
                                "rowStart" to rowIdStart,
                                "specId" to (group.specId ?: TypedNull.BIGINT),
                                "statsState" to (if (stats != null) "provided" else "pending"),
                                "splits" to d.bindLongList(splitOffsets),
                            ),
                        )
                        group.partitionValues?.forEachIndexed { ki, pv ->
                            execute(
                                """
                                INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value)
                                VALUES (
                                    :cid,
                                    (SELECT next_file_id - 1 FROM hog_catalog WHERE catalog_id = :cid),
                                    :ki,
                                    :val
                                )
                                """,
                                mapOf("cid" to cid, "ki" to ki, "val" to (pv ?: TypedNull.VARCHAR)),
                            )
                        }
                        stats?.forEach { st ->
                            execute(
                                """
                                INSERT INTO hog_file_column_stats
                                    (catalog_id, data_file_id, field_id, value_count, null_count,
                                     nan_count, size_bytes, lower_bound, upper_bound)
                                VALUES (
                                    :cid,
                                    (SELECT next_file_id - 1 FROM hog_catalog WHERE catalog_id = :cid),
                                    :fieldId, :vc, :nc, :nan, :sb, :lo, :hi
                                )
                                """,
                                mapOf(
                                    "cid" to cid,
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
                        affectOne(
                            """
                            UPDATE hog_file_removal
                               SET drained_at = ${d.nowSql()},
                                   drained_outcome = 'registered',
                                   last_attempt_at = ${d.nowSql()}
                             WHERE catalog_id = :cid
                               AND removal_id = :stagingId
                               AND drained_at IS NULL
                               AND claimed_at IS NULL
                               AND attempts = 0
                            """,
                            mapOf("cid" to cid, "stagingId" to stagingId),
                        ) { guard(GroupOutcome.SkippedConflict) }
                    }

                    // 8. End-snapshot all compacted inputs and their live DVs.
                    expectAffected(
                        ids.size.toLong(),
                        """
                        UPDATE hog_data_file
                           SET end_snapshot = (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                         WHERE catalog_id = :cid
                           AND table_id = :tid
                           AND data_file_id IN ($idList)
                           AND end_snapshot IS NULL
                        """,
                        mapOf("cid" to cid, "tid" to tid),
                    ) { HoglakeException.CommitConflict("compaction inputs changed") }

                    for (file in group.files) {
                        val dv = file.dv ?: continue
                        affectOne(
                            """
                            UPDATE hog_delete_file
                               SET end_snapshot = (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                             WHERE catalog_id = :cid
                               AND data_file_id = :fid
                               AND delete_file_id = :dvId
                               AND end_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "fid" to file.dataFileId, "dvId" to dv.deleteFileId),
                        ) { HoglakeException.CommitConflict("compaction vector changed") }
                    }

                    readbackSnapIdx =
                        query(
                            "SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid",
                            mapOf("cid" to cid),
                        )
                    if (!retired) {
                        readbackFileIdx =
                            query(
                                "SELECT next_file_id - 1 AS file_id FROM hog_catalog WHERE catalog_id = :cid",
                                mapOf("cid" to cid),
                            )
                    }
                }
            } catch (e: HoglakeException.CommitConflict) {
                if (needsReStage) {
                    reStage(catalog, cid, outputPath)
                }
                val o = guardOutcome
                if (o != null) return o
                throw e
            }

        val snapshotId = results[readbackSnapIdx].firstRow()!!.long("last_snapshot_id")
        return if (retired) {
            GroupOutcome.Retired(snapshotId)
        } else {
            GroupOutcome.Committed(
                snapshotId = snapshotId,
                bytesOut = outputBytes,
                dataFileId = results[readbackFileIdx].firstRow()!!.long("file_id"),
            )
        }
    }

    private fun layoutMoved(
        ctx: TableContext,
        outputPath: String,
    ) {
        log.warn {
            "compaction group for ${ctx.namespace}.${ctx.table} was written to $outputPath under " +
                "object-prefix field ${ctx.objectPrefixFieldId ?: "none"}, but the live layout no longer names " +
                "that prefix; skipping the commit. The staged output stays queued for the cleanup drain"
        }
    }

    private fun reStage(
        catalog: String,
        cid: Long,
        outputPath: String,
    ) {
        runCatching { stageOutputPath(catalog, cid, outputPath) }
        log.warn {
            "compaction staging ticket for $outputPath was drained or claimed by cleanup " +
                "before the group committed; aborting the group and re-staging the path"
        }
    }

    companion object {
        private const val PAGE_SIZE: Int = 1_000
        private val CLAIM_BUSY = HoglakeException.CommitConflict("compaction inputs are already claimed")
    }
}
