package com.posthog.hoglake.commit

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.commit.CommitService.Companion.BLIND_PARTITIONED_REFUSAL
import com.posthog.hoglake.commit.CommitService.Companion.MAX_WARNED_BLIND_PARTITIONED
import com.posthog.hoglake.commit.CommitService.Companion.blindPartitionedRefusal
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.MetadataTxBuilder
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.ObjectPrefixLayout
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.MetadataDbFences
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.store.NamespaceFence
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Shared atomic commit service over [MetadataDb] on the converged `hog_*` schema.
 *
 * Runs identical SQL on PostgreSQL (serialized under [CommitLockPath.COMMIT]) and
 * converged SQLite (serialized in one guarded atomic write batch), supporting
 * appends, deletion vectors (staged and durable), atomic `file_ends` replacements,
 * idempotent receipts, optimistic conflict windows, object-prefix and namespace
 * containment enforcement, upload-claim settlement, and `tab` append-only table
 * restrictions.
 */
class MetadataDbCommitService(
    private val db: MetadataDb,
    private val refuseBlindPartitionedAppends: Boolean = false,
    private val resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
) {
    private val reader = MetadataDbCatalogReader(db)

    /**
     * Commit entry point. The audit and operation lines are written HERE, after
     * the write batch has resolved, and are [CommitService.commit]'s own
     * ([CommitRecords]): a publication and a replay read the same on either path.
     */
    fun commit(
        catalog: String,
        request: CommitRequest,
        userAgent: String? = null,
        allowedAppendTableUuids: Set<String>? = null,
        namespaceFence: NamespaceFence? = null,
        namespaceFences: Map<String, NamespaceFence> = emptyMap(),
    ): CommitResult {
        val outcome =
            try {
                publishOrReplay(
                    catalog,
                    request,
                    userAgent,
                    allowedAppendTableUuids,
                    namespaceFence,
                    namespaceFences,
                )
            } catch (e: Throwable) {
                CommitRecords.failed(catalog, request, e)
                throw e
            }
        CommitRecords.succeeded(catalog, request, outcome)
        return outcome.result
    }

    private fun publishOrReplay(
        catalog: String,
        request: CommitRequest,
        userAgent: String?,
        allowedAppendTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
        namespaceFences: Map<String, NamespaceFence>,
    ): CommitOutcome {
        CommitProtocol.validateAdmission(request)
        if (request.appends.isEmpty() && request.deletes.isEmpty() && request.fileEnds.isNullOrEmpty()) {
            throw HoglakeException.Validation("at least one of appends/deletes must be non-empty")
        }
        if (request.deletes.isNotEmpty() && request.readSnapshot == null) {
            throw HoglakeException.Validation("read_snapshot is required when deletes are present")
        }
        val requestJson = request.idempotencyKey?.let { commitFingerprint(request) }
        val fingerprintBytes = requestJson?.let { commitFingerprintDigest(it) }
        return db.inOperation(catalog, "commit") {
            var schemaReplans = 0
            var receiptReplans = 0
            while (true) {
                try {
                    return@inOperation doCommit(
                        catalog = catalog,
                        request = request,
                        fingerprintBytes = fingerprintBytes,
                        userAgent = userAgent,
                        allowedAppendTableUuids = allowedAppendTableUuids,
                        namespaceFence = namespaceFence,
                        namespaceFences = namespaceFences,
                    )
                } catch (e: HoglakeException.CommitConflict) {
                    when {
                        e === SCHEMA_CHANGED && schemaReplans < MAX_SCHEMA_REPLANS -> schemaReplans++
                        e === RECEIPT_CHANGED && receiptReplans < 1 -> receiptReplans++
                        e === SCHEMA_CHANGED ->
                            throw HoglakeException.CommitConflict(
                                "concurrent DDL changed the schema ${MAX_SCHEMA_REPLANS + 1} times while this " +
                                    "commit was being planned; retry",
                            )
                        e === RECEIPT_CHANGED ->
                            throw HoglakeException.CommitConflict("receipt changed during publication; retry")
                        else -> throw e
                    }
                }
            }
            @Suppress("UNREACHABLE_CODE")
            error("unreachable")
        }
    }

    /** Durable publication receipt for `GET /commit/receipts/{operation}`. */
    fun receipt(
        catalog: String,
        operation: UUID,
    ): CommitResult {
        val cat = reader.requireCatalog(catalog)
        val row =
            db.query(
                catalog,
                """
                SELECT snapshot_id, schema_version, ended_files
                  FROM hog_commit_receipt
                 WHERE catalog_id = :cid AND idempotency_key = :op
                """,
                mapOf("cid" to cat.catalogId, "op" to db.dialect.bindUuid(operation)),
            ).firstRow()
                ?: throw HoglakeException.NotFound(
                    "no commit receipt for operation $operation in catalog '$catalog'",
                )
        return CommitResult(
            snapshotId = row.long("snapshot_id"),
            schemaVersion = row.long("schema_version"),
            endedFiles = row.longOrNull("ended_files"),
        )
    }

    private fun doCommit(
        catalog: String,
        request: CommitRequest,
        fingerprintBytes: ByteArray?,
        userAgent: String?,
        allowedAppendTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
        namespaceFences: Map<String, NamespaceFence>,
    ): CommitOutcome {
        val d = db.dialect
        val cid = db.resolveCatalogId(catalog)
        val appendTableRestricted = allowedAppendTableUuids != null
        val pathAuditAt = if (appendTableRestricted) "append_path" else null

        // Merge duplicate (namespace, table) entries preserving request order.
        var order = LinkedHashMap<Pair<String, String>, Touched>()

        fun touch(
            namespace: String,
            table: String,
            expectedUuid: UUID?,
        ): Touched {
            val t = order.getOrPut(namespace to table) { Touched(namespace, table) }
            if (expectedUuid != null) t.expectedUuids += expectedUuid
            return t
        }
        var appends =
            request.appends.groupBy { it.namespace to it.table }.values.map { group ->
                val first = group.first()
                val t = touch(first.namespace, first.table, null)
                group.forEach { touch(it.namespace, it.table, it.expectedTableUuid) }
                t.appends = true
                first.copy(
                    files = group.flatMap { it.files },
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                )
            }
        var deletes =
            request.deletes.groupBy { it.namespace to it.table }.values.map { group ->
                val first = group.first()
                val t = touch(first.namespace, first.table, null)
                group.forEach { touch(it.namespace, it.table, it.expectedTableUuid) }
                t.deletes = true
                first.copy(
                    files = group.flatMap { it.files },
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                )
            }
        var ends = request.fileEnds.orEmpty()
        for (end in ends) {
            val t = touch(end.namespace, end.table, end.expectedTableUuid)
            t.ends = true
            t.endsAll = end.allFiles
        }

        // Phase 1 read batch: catalog head, existing receipt, and namespace/table name candidates
        // in one consistent snapshot so receipt replay never depends on table state.
        var catalogIdx = -1
        var receiptIdx: Int? = null
        val nsCandidatesIdx = LinkedHashMap<String, Int>()
        val tableCandidatesIdx = LinkedHashMap<Pair<String, String>, Int>()
        val distinctNsNames = order.values.map { it.namespace }.distinct()

        val resolveBatch =
            db.readBatch(catalog) {
                catalogIdx =
                    query(
                        """
                        SELECT catalog_id, name, data_path, last_snapshot_id, schema_version,
                               next_table_id, next_file_id, next_namespace_id, next_view_id,
                               snapshot_retention_seconds, consumer_floor,
                               earliest_snapshot_id, earliest_snapshot_time
                          FROM hog_catalog
                         WHERE catalog_id = :cid
                        """,
                        mapOf("cid" to cid),
                    )
                request.idempotencyKey?.let { key ->
                    receiptIdx =
                        query(
                            """
                            SELECT fingerprint, snapshot_id, schema_version, ended_files
                              FROM hog_commit_receipt
                             WHERE catalog_id = :cid AND idempotency_key = :key
                            """,
                            mapOf("cid" to cid, "key" to d.bindUuid(key)),
                        )
                }
                for (nsName in distinctNsNames) {
                    nsCandidatesIdx[nsName] =
                        query(
                            """
                            SELECT namespace_id, name, contained_field, contained_value, contained_org
                              FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND dropped = ${d.boolLit(false)}
                               AND ${d.foldedEquals("name", "name")}
                             ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
                            """,
                            mapOf("cid" to cid, "name" to nsName),
                        )
                }
                for (t in order.values) {
                    tableCandidatesIdx[t.namespace to t.table] =
                        query(
                            """
                            SELECT t.table_id, t.table_uuid, tv.namespace_id, ns.name AS namespace_name,
                                   tv.name AS table_name, t.created_snapshot,
                                   COALESCE(ts.next_row_id, 0) AS next_row_id
                              FROM hog_table t
                              JOIN hog_table_version tv
                                ON tv.catalog_id = t.catalog_id
                               AND tv.table_id = t.table_id
                               AND tv.end_snapshot IS NULL
                              JOIN hog_namespace ns
                                ON ns.catalog_id = tv.catalog_id
                               AND ns.namespace_id = tv.namespace_id
                               AND ns.dropped = ${d.boolLit(false)}
                              LEFT JOIN hog_table_stats ts
                                ON ts.catalog_id = t.catalog_id
                               AND ts.table_id = t.table_id
                             WHERE t.catalog_id = :cid
                               AND t.dropped_snapshot IS NULL
                               AND ${d.foldedEquals("ns.name", "nsName")}
                               AND ${d.foldedEquals("tv.name", "tName")}
                             ORDER BY (ns.name = :nsName) DESC, (tv.name = :tName) DESC,
                                      ns.namespace_id ASC, t.table_id ASC
                            """,
                            mapOf("cid" to cid, "nsName" to t.namespace, "tName" to t.table),
                        )
                }
            }

        val catRow =
            resolveBatch[catalogIdx].firstRow()?.let { mapCatalogRow(it, resolveBatch[catalogIdx].servedDataPath) }
                ?: throw HoglakeException.NotFound("catalog '$catalog'")
        val dataPath = resolveExpectedDataPath?.invoke(catalog, catRow) ?: catRow.dataPath
        val dataPathPrefix = dataPath.trimEnd('/') + "/"

        // Idempotency replay short-circuit (before table/snapshot validation).
        if (request.idempotencyKey != null) {
            val existing = resolveBatch[receiptIdx!!].firstRow()
            if (existing != null) {
                return replayedReceipt(catalog, request, request.idempotencyKey, fingerprintBytes!!, existing)
            }
        }

        // Resolve each touched (namespace, table) to its live identity & enforce fences + tab grants.
        val resolvedNsByRequest = HashMap<String, NamespaceInfo>()
        val resolvedByKey = LinkedHashMap<Pair<String, String>, ResolvedTable>()

        fun missingAppendTable(
            namespace: String,
            table: String,
        ): Nothing =
            throw HoglakeException.NotFound(
                "table '$namespace.$table' in catalog '$catalog'",
                auditAt = "append_table",
            )

        for (t in order.values) {
            val nsCandidates =
                resolveBatch[
                    nsCandidatesIdx.getValue(
                        t.namespace,
                    ),
                ].rows.map(MetadataDbFences::mapNamespace)
            val ns =
                try {
                    NameResolution.resolve("namespace", t.namespace, nsCandidates) { it.name }
                } catch (e: HoglakeException.AmbiguousName) {
                    if (appendTableRestricted) missingAppendTable(t.namespace, t.table)
                    throw e
                }
                    ?: if (appendTableRestricted) {
                        missingAppendTable(t.namespace, t.table)
                    } else {
                        throw HoglakeException.NotFound("namespace '${t.namespace}' in catalog '$catalog'")
                    }
            resolvedNsByRequest[t.namespace] = ns
            if (namespaceFence != null || namespaceFences.isNotEmpty()) {
                namespaceFence?.check(ns)
                if (namespaceFences.isNotEmpty()) {
                    val expected =
                        namespaceFences[ns.name]
                            ?: namespaceFences.entries.firstOrNull { Identifiers.foldEquals(it.key, ns.name) }?.value
                            ?: throw HoglakeException.Forbidden("access denied")
                    expected.check(ns)
                }
            }
            val tblCandidates =
                resolveBatch[tableCandidatesIdx.getValue(t.namespace to t.table)].rows
                    .filter { it.long("namespace_id") == ns.namespaceId }
                    .map { r ->
                        ResolvedTable(
                            tableId = r.long("table_id"),
                            tableUuid = r.uuid("table_uuid"),
                            namespace = ns,
                            name = r.string("table_name"),
                            createdSnapshot = r.long("created_snapshot"),
                            nextRowId = r.long("next_row_id"),
                        )
                    }
            val live =
                try {
                    NameResolution.resolve(
                        "table",
                        t.table,
                        tblCandidates,
                        NameResolution.inNamespace(ns.name),
                    ) { it.name }
                } catch (e: HoglakeException.AmbiguousName) {
                    if (appendTableRestricted) missingAppendTable(t.namespace, t.table)
                    throw e
                }
                    ?: if (appendTableRestricted) {
                        missingAppendTable(t.namespace, t.table)
                    } else {
                        throw droppedOrMissingTable(catalog, cid, ns, t.namespace, t.table)
                    }

            if (allowedAppendTableUuids != null && live.tableUuid.toString() !in allowedAppendTableUuids) {
                val grantedExpected = t.expectedUuids.filter { it.toString() in allowedAppendTableUuids }.distinct()
                val staleExpected =
                    if (grantedExpected.isEmpty()) {
                        null
                    } else {
                        findDroppedTableIncarnation(catalog, cid, ns.namespaceId, t.table, grantedExpected)
                    }
                if (staleExpected != null) {
                    throw HoglakeException.TableRecreated(
                        "table '${t.namespace}.${t.table}' was recreated; expected $staleExpected is no longer live; " +
                            "re-prepare against the current incarnation, replaying this request cannot succeed",
                        table = "${t.namespace}.${t.table}",
                        expectedTableUuid = staleExpected,
                        currentTableUuid = live.tableUuid,
                    )
                }
                missingAppendTable(t.namespace, t.table)
            }

            val mismatchedExpected = t.expectedUuids.firstOrNull { it != live.tableUuid }
            if (mismatchedExpected != null) {
                throw HoglakeException.TableRecreated(
                    "table '${live.namespace.name}.${live.name}' no longer has the expected UUID: it was " +
                        "recreated; re-read it before retrying",
                    table = "${live.namespace.name}.${live.name}",
                    expectedTableUuid = mismatchedExpected,
                    currentTableUuid = live.tableUuid,
                )
            }
            resolvedByKey[t.namespace to t.table] = live
        }

        // Re-key and merge appends, deletes, ends, and touched entries by resolved table_id using STORED names.
        fun stored(
            namespace: String,
            table: String,
        ): ResolvedTable = resolvedByKey.getValue(namespace to table)

        appends =
            appends.groupBy { stored(it.namespace, it.table).tableId }.values.map { group ->
                val row = stored(group.first().namespace, group.first().table)
                group.first().copy(
                    namespace = row.namespace.name,
                    table = row.name,
                    files = group.flatMap { it.files },
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                )
            }
        deletes =
            deletes.groupBy { stored(it.namespace, it.table).tableId }.values.map { group ->
                val row = stored(group.first().namespace, group.first().table)
                group.first().copy(
                    namespace = row.namespace.name,
                    table = row.name,
                    files = group.flatMap { it.files },
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                )
            }
        val endedIds = HashSet<Long>()
        ends =
            ends.map { end ->
                val row = stored(end.namespace, end.table)
                if (!endedIds.add(row.tableId)) {
                    throw HoglakeException.Validation(
                        "file_ends names ${row.namespace.name}.${row.name} more than once",
                    )
                }
                end.copy(namespace = row.namespace.name, table = row.name)
            }
        val mergedOrder = LinkedHashMap<Long, Touched>()
        val resolvedById = LinkedHashMap<Long, ResolvedTable>()
        for ((key, t) in order) {
            val row = resolvedByKey.getValue(key)
            resolvedById.putIfAbsent(row.tableId, row)
            val into =
                mergedOrder.getOrPut(row.tableId) {
                    Touched(row.namespace.name, row.name)
                }
            into.expectedUuids += t.expectedUuids
            into.appends = into.appends || t.appends
            into.deletes = into.deletes || t.deletes
            into.ends = into.ends || t.ends
            into.endsAll = into.endsAll || t.endsAll
        }
        val resolvedByStoredName =
            resolvedById.values.associateBy { it.namespace.name to it.name }

        // Phase 2 read batch: read planHead, specs, column types, layouts, containment, upload claims,
        // conflict window, and durable DV targets in ONE consistent snapshot.
        val allRawPaths = LinkedHashSet<String>()
        appends.forEach { a -> a.files.forEach { allRawPaths += it.path } }
        deletes.forEach { del -> del.files.forEach { allRawPaths += it.path } }

        val containmentNames =
            (
                resolvedById.values.map { it.namespace.name } +
                    allRawPaths.flatMap { Containment.segments(dataPath, it) }
            ).distinct()
        val containmentHiveHeads =
            allRawPaths.flatMap { Containment.hiveHeads(dataPath, it) }.distinct()

        val durableTargetIds =
            deletes.flatMap { del -> del.files.filter { it.dataFilePath == null && it.dataFileId > 0 } }
                .map { it.dataFileId }
                .distinct()

        val readSnapshot = request.readSnapshot
        val unchangedIds =
            mergedOrder.entries
                .filter { (_, t) -> t.endsAll || (request.requireUnchangedTables && t.deletes) }
                .map { it.key }
        val allTableIds = resolvedById.keys.toList()

        var planHeadIdx = -1
        val statsIdx = HashMap<Long, Int>()
        val specIdx = HashMap<Long, Int>()
        val singleSpecIdx = HashMap<Long, Int>()
        val colTypesIdx = HashMap<Long, Int>()
        val layoutIdx = HashMap<Long, Int>()
        val tupleConflictIdx = HashMap<Long, Int>()
        val containedIdxList = mutableListOf<Int>()
        val containedHiveIdxList = mutableListOf<Int>()
        val claimsIdxList = mutableListOf<Int>()
        val retainedDataIdxList = mutableListOf<Int>()
        val retainedDelIdxList = mutableListOf<Int>()
        val conflictIdxList = mutableListOf<Int>()
        val durableFileIdxList = mutableListOf<Int>()
        val durablePartValIdxList = mutableListOf<Int>()

        val planBatch =
            db.readBatch(catalog) {
                planHeadIdx =
                    query(
                        """
                        SELECT last_snapshot_id, earliest_snapshot_id, schema_version
                          FROM hog_catalog
                         WHERE catalog_id = :cid
                        """,
                        mapOf("cid" to cid),
                    )
                for ((tid, t) in mergedOrder) {
                    val row = resolvedById.getValue(tid)
                    statsIdx[tid] =
                        query(
                            """
                            SELECT COALESCE(next_row_id, 0) AS next_row_id
                              FROM hog_table_stats
                             WHERE catalog_id = :cid AND table_id = :tid
                            """,
                            mapOf("cid" to cid, "tid" to tid),
                        )
                    if (t.appends || t.ends) {
                        specIdx[tid] =
                            query(
                                """
                                SELECT ps.spec_id, pf.key_index, pf.source_field_id, pf.transform, pf.transform_param
                                  FROM hog_partition_spec ps
                                  JOIN hog_partition_field pf
                                    ON pf.catalog_id = ps.catalog_id
                                   AND pf.table_id = ps.table_id
                                   AND pf.spec_id = ps.spec_id
                                 WHERE ps.catalog_id = :cid
                                   AND ps.table_id = :tid
                                   AND ps.end_snapshot IS NULL
                                 ORDER BY ps.spec_id DESC, pf.key_index ASC
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            )
                    }
                    val hasPartEnds =
                        t.ends &&
                            ends.any {
                                it.namespace == row.namespace.name && it.table == row.name && it.partitions != null
                            }
                    if (hasPartEnds) {
                        singleSpecIdx[tid] =
                            query(
                                """
                                SELECT COUNT(*) AS cnt, MAX(begin_snapshot) AS max_begin
                                  FROM hog_partition_spec
                                 WHERE catalog_id = :cid AND table_id = :tid
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            )
                    }
                    if (t.appends) {
                        colTypesIdx[tid] =
                            query(
                                """
                                SELECT field_id, col_type
                                  FROM hog_column
                                 WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            )
                    }
                    layoutIdx[tid] =
                        query(
                            """
                            SELECT l.object_prefix_field_id, c.name, c.col_type
                              FROM hog_table_layout l
                              LEFT JOIN hog_column c
                                ON c.catalog_id = l.catalog_id
                               AND c.table_id = l.table_id
                               AND c.field_id = l.object_prefix_field_id
                               AND c.parent_field_id IS NULL
                               AND c.end_snapshot IS NULL
                             WHERE l.catalog_id = :cid
                               AND l.table_id = :tid
                               AND l.end_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "tid" to tid),
                        )
                }

                for (chunk in containmentNames.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                    val params =
                        buildMap<String, Any?>(chunk.size + 1) {
                            put("cid", cid)
                            chunk.forEachIndexed { i, n -> put("n$i", n) }
                        }
                    val ph = chunk.indices.joinToString(", ") { ":n$it" }
                    containedIdxList +=
                        query(
                            """
                            SELECT name, contained_field, contained_value, contained_org
                              FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND dropped = ${d.boolLit(false)}
                               AND contained_field IS NOT NULL
                               AND name IN ($ph)
                            """,
                            params,
                        )
                }
                for (head in containmentHiveHeads) {
                    containedHiveIdxList +=
                        query(
                            """
                            SELECT name, contained_field, contained_value, contained_org
                              FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND dropped = ${d.boolLit(false)}
                               AND contained_field = :cf
                               AND contained_value = :cv
                               AND contained_org IS NOT NULL
                            """,
                            mapOf("cid" to cid, "cf" to head.field, "cv" to head.value),
                        )
                }

                for (chunk in allRawPaths.toList().chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                    val params =
                        buildMap<String, Any?>(chunk.size + 1) {
                            put("cid", cid)
                            chunk.forEachIndexed { i, p -> put("p$i", p) }
                        }
                    val ph = chunk.indices.joinToString(", ") { ":p$it" }
                    claimsIdxList +=
                        query(
                            """
                            SELECT upload_id, path, file_kind, state, owner
                              FROM hog_upload
                             WHERE catalog_id = :cid AND path IN ($ph)
                            """,
                            params,
                        )
                    retainedDataIdxList +=
                        query(
                            """
                            SELECT DISTINCT path
                              FROM hog_data_file
                             WHERE catalog_id = :cid AND path IN ($ph)
                            """,
                            params,
                        )
                    retainedDelIdxList +=
                        query(
                            """
                            SELECT DISTINCT path
                              FROM hog_delete_file
                             WHERE catalog_id = :cid AND path IN ($ph)
                            """,
                            params,
                        )
                }

                if (readSnapshot != null) {
                    for (chunk in allTableIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                        val params =
                            buildMap<String, Any?>(chunk.size + 2) {
                                put("cid", cid)
                                put("rs", readSnapshot)
                                chunk.forEachIndexed { i, id -> put("t$i", id) }
                            }
                        val ph = chunk.indices.joinToString(", ") { ":t$it" }
                        conflictIdxList +=
                            query(
                                """
                                SELECT DISTINCT object_id, kind
                                  FROM hog_snapshot_change
                                 WHERE catalog_id = :cid
                                   AND snapshot_id > :rs
                                   AND object_id IN ($ph)
                                   AND kind IN ('table_altered', 'table_dropped',
                                                'table_created', 'table_inserted_into',
                                                'table_deleted_from', 'table_replaced')
                                """,
                                params,
                            )
                    }
                    for (end in ends) {
                        if (end.partitions == null) continue
                        val row = resolvedByStoredName.getValue(end.namespace to end.table)
                        val tuplesJson = JSON.writeValueAsString(end.partitions.distinct())
                        tupleConflictIdx[row.tableId] =
                            query(
                                tupleConflictSql(d),
                                mapOf(
                                    "cid" to cid,
                                    "tid" to row.tableId,
                                    "rs" to readSnapshot,
                                    "tuples" to tuplesJson,
                                ),
                            )
                    }
                }

                for (chunk in durableTargetIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                    val params =
                        buildMap<String, Any?>(chunk.size + 1) {
                            put("cid", cid)
                            chunk.forEachIndexed { i, id -> put("f$i", id) }
                        }
                    val ph = chunk.indices.joinToString(", ") { ":f$it" }
                    durableFileIdxList +=
                        query(
                            """
                            SELECT data_file_id, table_id, spec_id
                              FROM hog_data_file
                             WHERE catalog_id = :cid AND data_file_id IN ($ph)
                            """,
                            params,
                        )
                    durablePartValIdxList +=
                        query(
                            """
                            SELECT data_file_id, key_index, value
                              FROM hog_file_partition_value
                             WHERE catalog_id = :cid AND data_file_id IN ($ph)
                             ORDER BY data_file_id ASC, key_index ASC
                            """,
                            params,
                        )
                }
            }

        val planHeadRow =
            planBatch[planHeadIdx].firstRow()
                ?: throw HoglakeException.NotFound("catalog '$catalog'")
        val planHead = planHeadRow.long("last_snapshot_id")
        val earliestSnapshotId = planHeadRow.long("earliest_snapshot_id")

        // Validate readSnapshot bounds against planHead and expiry floor.
        if (readSnapshot != null) {
            if (readSnapshot < 0) {
                throw HoglakeException.Validation("read_snapshot must be non-negative, got $readSnapshot")
            }
            if (readSnapshot > planHead) {
                throw HoglakeException.Validation("read_snapshot $readSnapshot is ahead of head $planHead")
            }
            if (readSnapshot < earliestSnapshotId) {
                throw HoglakeException.Expired(
                    "read_snapshot $readSnapshot is below the expiry floor " +
                        "(earliest retained snapshot is $earliestSnapshotId)",
                )
            }
        }

        // Pre-flight conflict window evaluation (cause before structural validation symptom).
        val unchangedSet = unchangedIds.toSet()
        if (readSnapshot != null) {
            val conflictPairs = mutableListOf<Pair<Long, Boolean>>()
            for (idx in conflictIdxList) {
                for (r in planBatch[idx].rows) {
                    val objId = r.long("object_id")
                    val kind = r.string("kind")
                    val isDdl = kind == "table_altered" || kind == "table_dropped"
                    if (isDdl || objId in unchangedSet) {
                        conflictPairs += objId to isDdl
                    }
                }
            }
            for ((tid, idx) in tupleConflictIdx) {
                if ((planBatch[idx].firstRow()?.longOrNull(0) ?: 0L) > 0L) {
                    conflictPairs += tid to false
                }
            }
            if (conflictPairs.isNotEmpty()) {
                val names =
                    conflictPairs.mapNotNull { (id, _) ->
                        resolvedById[id]?.let { "${it.namespace.name}.${it.name}" }
                    }.distinct().sorted()
                if (conflictPairs.all { it.second }) {
                    throw HoglakeException.DdlSinceReadSnapshot(
                        "concurrent DDL since snapshot $readSnapshot on table(s): " +
                            names.joinToString(", ") +
                            "; re-prepare against current table info, replaying this request cannot succeed",
                        tables = names,
                        readSnapshot = readSnapshot,
                    )
                }
                throw HoglakeException.CommitConflict(
                    "concurrent table change since snapshot $readSnapshot on table(s): " +
                        names.joinToString(", "),
                )
            }
        }

        // Decode live partition specs, column types, and object-prefix layouts from planBatch.
        val specByTable = HashMap<Long, PartitionSpec?>()
        for ((tid, idx) in specIdx) {
            val rows = planBatch[idx].rows
            if (rows.isEmpty()) {
                specByTable[tid] = null
            } else {
                val liveSpecId = rows.first().long("spec_id")
                val fields =
                    rows.filter { it.long("spec_id") == liveSpecId }.map { r ->
                        PartitionFieldDef(
                            sourceFieldId = r.long("source_field_id"),
                            transform = Transform.fromWire(r.string("transform")),
                            transformParam = r.intOrNull("transform_param"),
                        )
                    }
                specByTable[tid] = PartitionSpec(liveSpecId, fields)
            }
        }

        for (end in ends) {
            val row = resolvedByStoredName.getValue(end.namespace to end.table)
            val spec = specByTable[row.tableId]
            FileEnds.checkArity(end, spec?.fields?.size)
            if (end.partitions != null) {
                FileEnds.checkEncoding(end, checkNotNull(spec).fields.map { it.transform })
            }
        }

        val layouts = HashMap<Long, ObjectPrefixLayout?>()
        for ((tid, idx) in layoutIdx) {
            val r = planBatch[idx].firstRow()
            layouts[tid] =
                if (r == null) {
                    null
                } else {
                    val fieldId = r.long("object_prefix_field_id")
                    val name = r.stringOrNull("name")
                    val type = r.stringOrNull("col_type")?.let(ColType::fromWire)
                    check(name != null && type != null && type in ObjectPrefix.ALLOWED_TYPES) {
                        "object-prefix field_id $fieldId of table_id=$tid is not a live column of an allowed " +
                            "type (name=$name, type=${type?.wire})"
                    }
                    ObjectPrefixLayout(fieldId, name, type)
                }
        }

        // Validate appends, paths, stats, and row-id overflow.
        val allPaths = LinkedHashMap<String, String>()

        fun claimPath(
            path: String,
            kind: String,
        ) {
            val prev = allPaths.putIfAbsent(path, kind)
            if (prev != null && prev != kind) {
                throw HoglakeException.Validation("one upload path cannot hold both data and deletion vectors")
            }
            if (!pathStaysUnder(path, dataPathPrefix)) {
                throw HoglakeException.Validation(
                    "file path escapes the catalog's data_path: $path",
                    auditAt = pathAuditAt,
                )
            }
        }

        val plannedAppends = mutableListOf<PlannedAppend>()
        for (append in appends) {
            val table = resolvedByStoredName.getValue(append.namespace to append.table)
            val spec = specByTable[table.tableId]
            val liveColTypes =
                planBatch[colTypesIdx.getValue(table.tableId)].rows
                    .associate { it.long("field_id") to ColType.fromWire(it.string("col_type")) }
            val startRowId =
                planBatch[statsIdx.getValue(table.tableId)].firstRow()?.long("next_row_id") ?: table.nextRowId
            var rows = startRowId
            for (file in append.files) {
                val sanitized =
                    CommitProtocol.validateFile(
                        file = file,
                        qualified = "${append.namespace}.${append.table}",
                        specFieldCount = spec?.fields?.size,
                        liveColumnTypes = liveColTypes,
                    )
                claimPath(file.path, "data")
                plannedAppends +=
                    PlannedAppend(
                        table = table,
                        file = file,
                        rowOffset = rows - startRowId,
                        specId = spec?.specId,
                        sanitizedStats = sanitized,
                    )
                rows =
                    try {
                        Math.addExact(rows, file.recordCount)
                    } catch (_: ArithmeticException) {
                        throw HoglakeException.Validation(
                            "row id overflow appending to ${append.namespace}.${append.table}",
                        )
                    }
            }
        }

        // Blind partitioned appends metric / WARN / optional refusal.
        if (readSnapshot == null) {
            val offending =
                appends.filter { a -> a.files.any { it.partitionValues != null } }
                    .map { "${it.namespace}.${it.table}" }
                    .sorted()
            for (qname in offending) {
                Metrics.blindPartitionedAppend(
                    catalog,
                    qname.substringBefore('.'),
                    qname.substringAfter('.'),
                )
                if (WARNED_BLIND_PARTITIONED.size >= MAX_WARNED_BLIND_PARTITIONED) {
                    if (WARNED_BLIND_PARTITIONED_CAPPED.compareAndSet(false, true)) {
                        log.warn {
                            "blind-partitioned append warnings suppressed past " +
                                "$MAX_WARNED_BLIND_PARTITIONED distinct tables"
                        }
                    }
                } else if (WARNED_BLIND_PARTITIONED.add("$catalog:$qname")) {
                    val ua = userAgent?.let { " (user-agent: $it)" } ?: ""
                    log.warn {
                        "blind partitioned append to $catalog.$qname$ua accepted: $BLIND_PARTITIONED_REFUSAL"
                    }
                }
            }
            if (offending.isNotEmpty() && refuseBlindPartitionedAppends) {
                throw HoglakeException.Validation(
                    "${blindPartitionedRefusal(offending)}: $BLIND_PARTITIONED_REFUSAL",
                )
            }
        }

        // Validate deletion vectors (staged and durable).
        val stagedIdsByPath =
            plannedAppends.withIndex().groupBy({ it.value.table.tableId to it.value.file.path }) { it.index }
        val plannedDeletes = mutableListOf<PlannedDelete>()
        val seenTargets = HashSet<Long>()
        val seenStaged = HashSet<Pair<Long, String>>()
        for (delete in deletes) {
            val table = resolvedByStoredName.getValue(delete.namespace to delete.table)
            val qname = "${delete.namespace}.${delete.table}"
            for (dv in delete.files) {
                claimPath(dv.path, "delete")
                if (dv.deleteCount <= 0) {
                    throw HoglakeException.Validation(
                        "delete_count must be > 0 for data_file_id ${dv.dataFileId} in $qname, got ${dv.deleteCount}",
                    )
                }
                val staged = dv.dataFilePath
                if (staged != null) {
                    if (dv.fileSizeBytes < 0) {
                        throw HoglakeException.Validation(
                            "negative file_size_bytes for delete of data_file_id ${dv.dataFileId} in $qname",
                        )
                    }
                    if (dv.dataFileId != 0L) {
                        throw HoglakeException.Validation(
                            "a deletion vector that names data_file_path must carry data_file_id 0 " +
                                "(the file is allocated by this commit)",
                        )
                    }
                    if (!seenStaged.add(table.tableId to staged)) {
                        throw HoglakeException.Validation(
                            "the staged file $staged has two deletion vectors in one commit",
                        )
                    }
                    val targets = stagedIdsByPath[table.tableId to staged].orEmpty()
                    if (targets.size != 1) {
                        val refusal =
                            HoglakeException.Validation(
                                "pending delete must target exactly one same-table append in this commit",
                            )
                        if (targets.isEmpty()) throw refusal
                        plannedDeletes += PlannedDelete(table, dv, stagedTarget = null, refusal = refusal)
                        continue
                    }
                    plannedDeletes += PlannedDelete(table, dv, stagedTarget = targets.single())
                } else {
                    if (dv.dataFileId <= 0) {
                        throw HoglakeException.Validation(
                            "a deletion vector needs a data_file_id (or data_file_path for a same-commit target)",
                        )
                    }
                    if (!seenTargets.add(dv.dataFileId)) {
                        throw HoglakeException.Validation(
                            "data_file_id ${dv.dataFileId} has two deletion vectors in one commit",
                        )
                    }
                    if (dv.fileSizeBytes < 0) {
                        throw HoglakeException.Validation(
                            "negative file_size_bytes for delete of data_file_id ${dv.dataFileId} in $qname",
                        )
                    }
                    plannedDeletes += PlannedDelete(table, dv, stagedTarget = null)
                }
            }
        }

        // Object-prefix layout validation for appends.
        for (append in appends) {
            val table = resolvedByStoredName.getValue(append.namespace to append.table)
            val layout = layouts[table.tableId] ?: continue
            val spec = specByTable[table.tableId]
            val keyIndex = spec?.let { ObjectPrefix.keyIndex(it.fields, layout.fieldId) }
            check(keyIndex != null) {
                "${append.namespace}.${append.table} has the object-prefix layout on '${layout.fieldName}' but " +
                    "its live spec has no single identity field on it"
            }
            val sanitized =
                plannedAppends.filter { it.table.tableId == table.tableId }
                    .map { it.file.copy(columnStats = it.sanitizedStats) }
            val violations =
                ObjectPrefixRules.appendViolations(
                    sanitized,
                    layout,
                    keyIndex,
                    table.namespace.name,
                    table.name,
                    dataPath,
                )
            if (violations.isNotEmpty()) {
                throw ObjectPrefixRules.violation(table.namespace.name, table.name, dataPath, layout, violations)
            }
        }

        // Namespace containment check on all registered paths (plain and org-scoped).
        val containedMap = LinkedHashMap<String, NamespaceContainment>()
        for (idx in containedIdxList + containedHiveIdxList) {
            for (r in planBatch[idx].rows) {
                containedMap[r.string("name")] =
                    NamespaceContainment(
                        field = r.string("contained_field"),
                        value = r.long("contained_value"),
                        org = r.stringOrNull("contained_org"),
                    )
            }
        }
        for (tbl in resolvedById.values) {
            tbl.namespace.containment?.let { containedMap[tbl.namespace.name] = it }
        }
        containmentRefusal(dataPath, appends, deletes, resolvedByStoredName, containedMap)?.let { throw it }

        // Restricted append-only token (`tab`) table-prefix, percent-encoding, and duplicate-path checks.
        if (appendTableRestricted && appends.isNotEmpty()) {
            for (append in appends) {
                val nsRoot =
                    containedMap[append.namespace]?.let { Containment.namespaceRoot(dataPath, append.namespace, it) }
                        ?: "${dataPath.trimEnd('/')}/data/${append.namespace}/"
                val tablePrefix = "$nsRoot${append.table}/"
                val offending = append.files.map { it.path }.filter { !pathStaysUnder(it, tablePrefix) }.distinct()
                if (offending.isNotEmpty()) {
                    throw HoglakeException.Validation(
                        "table '${append.namespace}.${append.table}': append path(s) outside table prefix " +
                            "'$tablePrefix': " +
                            offending.sorted().take(5).joinToString(", ") +
                            (if (offending.size > 5) " (+${offending.size - 5} more)" else ""),
                        auditAt = "append_path",
                    )
                }
                val encoded =
                    append.files.map { it.path }.filter { '%' in it.removePrefix(tablePrefix) }.distinct()
                if (encoded.isNotEmpty()) {
                    throw HoglakeException.Validation(
                        "table '${append.namespace}.${append.table}': append path(s) must not contain '%': " +
                            encoded.sorted().take(5).joinToString(", ") +
                            (if (encoded.size > 5) " (+${encoded.size - 5} more)" else ""),
                        auditAt = "append_path",
                    )
                }
            }
            val seenPaths = HashSet<String>(plannedAppends.size)
            val dupPath = plannedAppends.firstOrNull { !seenPaths.add(it.file.path) }
            if (dupPath != null) {
                val qname = "${dupPath.table.namespace.name}.${dupPath.table.name}"
                throw HoglakeException.Validation(
                    "table '$qname': duplicate path in append request: ${dupPath.file.path}",
                    auditAt = "append_path",
                )
            }
        }

        // Object-prefix layout validation for deletion vectors (deferred into in-tx guard after target checks).
        val dvViolations = LinkedHashMap<Long, MutableList<String>>()
        if (plannedDeletes.any { it.refusal == null && layouts[it.table.tableId] != null }) {
            val durableFiles = HashMap<Pair<Long, Long>, Long?>() // (tableId, fileId) -> specId
            for (idx in durableFileIdxList) {
                for (r in planBatch[idx].rows) {
                    durableFiles[r.long("table_id") to r.long("data_file_id")] = r.longOrNull("spec_id")
                }
            }
            val durablePvs = HashMap<Long, List<String?>>()
            for (idx in durablePartValIdxList) {
                planBatch[idx].rows.groupBy { it.long("data_file_id") }.forEach { (fid, rows) ->
                    durablePvs[fid] = rows.sortedBy { it.int("key_index") }.map { it.stringOrNull("value") }
                }
            }
            val neededSpecs =
                plannedDeletes.mapNotNull { p ->
                    if (p.refusal != null || p.stagedTarget != null) return@mapNotNull null
                    if (layouts[p.table.tableId] == null) return@mapNotNull null
                    durableFiles[p.table.tableId to p.registration.dataFileId]?.let { p.table.tableId to it }
                }.distinct()
            val durableSpecFields = loadSpecFields(catalog, cid, neededSpecs)
            for (p in plannedDeletes) {
                if (p.refusal != null) continue
                val layout = layouts[p.table.tableId] ?: continue
                val raw =
                    if (p.stagedTarget != null) {
                        val target = plannedAppends[p.stagedTarget]
                        val keyIndex =
                            specByTable[p.table.tableId]?.let {
                                ObjectPrefix.keyIndex(
                                    it.fields,
                                    layout.fieldId,
                                )
                            }
                        keyIndex?.let { target.file.partitionValues?.getOrNull(it) }
                    } else {
                        val key = p.table.tableId to p.registration.dataFileId
                        if (key !in durableFiles) continue
                        val specId = durableFiles[key]
                        val fields = specId?.let { durableSpecFields[p.table.tableId to it] }
                        fields?.let { ObjectPrefix.keyIndex(it, layout.fieldId) }
                            ?.let { durablePvs[p.registration.dataFileId]?.getOrNull(it) }
                    }
                ObjectPrefixRules.dvViolation(
                    p.registration,
                    raw,
                    layout,
                    p.table.namespace.name,
                    p.table.name,
                    dataPath,
                )?.let { dvViolations.getOrPut(p.table.tableId) { mutableListOf() } += it }
            }
        }

        // Upload claim settlement decision from planBatch.
        val claimRows =
            claimsIdxList.flatMap { idx ->
                planBatch[idx].rows.map { r ->
                    ClaimSettlementRow(
                        id = r.uuid("upload_id"),
                        owner = r.uuid("owner").toString(),
                        path = r.string("path"),
                        fileKind = r.string("file_kind"),
                        state = r.string("state"),
                    )
                }
            }
        val retainedPaths = HashSet<Pair<String, String>>()
        for (idx in retainedDataIdxList) {
            planBatch[idx].rows.forEach { retainedPaths += it.string("path") to "data" }
        }
        for (idx in retainedDelIdxList) {
            planBatch[idx].rows.forEach { retainedPaths += it.string("path") to "delete" }
        }
        val claimsToSettle =
            CommitProtocol.claimsToSettle(claimRows, retainedPaths, allPaths, request.idempotencyKey)
                .sortedBy { it.toString() }
        val registeredClaimsToVerify =
            claimRows.filter { it.state == "registered" && it.fileKind == allPaths[it.path] }
                .map { it.path to it.fileKind }
                .distinct()

        // Precompute single-spec optimization flags for partition-based file_ends.
        val singleSpecByTable = HashMap<Long, Boolean>()
        for ((tid, idx) in singleSpecIdx) {
            val r = planBatch[idx].firstRow()
            val cnt = r?.longOrNull("cnt") ?: 0L
            val maxBegin = r?.longOrNull("max_begin")
            val createdSnap = resolvedById.getValue(tid).createdSnapshot
            singleSpecByTable[tid] = cnt == 1L && maxBegin != null && maxBegin <= createdSnap
        }

        // ---- Build and execute the atomic write batch ----
        val replay = if (request.idempotencyKey == null) WriteReplay.KEYLESS_COMMIT else WriteReplay.CONVERGES
        val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
        val totalFiles = plannedAppends.size + plannedDeletes.size

        fun allocatedId(offset: Int): String =
            "(SELECT next_file_id - ${totalFiles - offset} FROM hog_catalog WHERE catalog_id = :cid)"

        val endedCountIndices = ArrayList<Int>()
        var readbackIdx = -1

        val results =
            try {
                db.writeBatch(
                    catalog = catalog,
                    txidPrefix = "commit",
                    replay = replay,
                    commitLock = CommitLockPath.COMMIT,
                ) {
                    // 0. Namespace fences.
                    val txFences = LinkedHashSet<NamespaceFence>()
                    if (namespaceFence != null) txFences += namespaceFence
                    txFences += namespaceFences.values
                    for (fence in txFences) {
                        MetadataDbFences.addNamespaceFence(this, d, cid, fence)
                    }

                    // 0b. Idempotency receipt guard before state guards.
                    request.idempotencyKey?.let { key ->
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_commit_receipt
                             WHERE catalog_id = :cid AND idempotency_key = :key
                            """,
                            mapOf("cid" to cid, "key" to d.bindUuid(key)),
                        ) { RECEIPT_CHANGED }
                    }

                    // 1. Table incarnation & liveness guards.
                    for ((tid, table) in resolvedById) {
                        val qname = "${table.namespace.name}.${table.name}"
                        val touched = mergedOrder.getValue(tid)
                        val requiredUuid =
                            touched.expectedUuids.firstOrNull()
                                ?: if (appendTableRestricted) table.tableUuid else null
                        if (requiredUuid != null) {
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_table
                                 WHERE catalog_id = :cid
                                   AND table_id = :tid
                                   AND dropped_snapshot IS NULL
                                   AND table_uuid = :tuuid
                                """,
                                mapOf("cid" to cid, "tid" to tid, "tuuid" to d.bindUuid(requiredUuid)),
                            ) {
                                classifyIncarnationFailure(
                                    catalog = catalog,
                                    cid = cid,
                                    table = table,
                                    expected = requiredUuid,
                                    appendTableRestricted = appendTableRestricted,
                                )
                            }
                        }
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_table
                             WHERE catalog_id = :cid AND table_id = :tid AND dropped_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "tid" to tid),
                        ) {
                            classifyLivenessFailure(catalog, cid, table)
                        }
                    }

                    // 2a. Per-table DDL/schema fence anchored at the Phase 1 resolution head
                    // so any concurrent rename or alter between table resolution and commit replans.
                    val ddlFenceHead = minOf(catRow.headSnapshotId, planHead)
                    expectZero(
                        """
                        SELECT COUNT(*) FROM hog_catalog
                         WHERE catalog_id = :cid AND earliest_snapshot_id > :planHead
                        """,
                        mapOf("cid" to cid, "planHead" to ddlFenceHead),
                    ) { SCHEMA_CHANGED }

                    for (chunk in allTableIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                        val params =
                            buildMap<String, Any?>(chunk.size + 2) {
                                put("cid", cid)
                                put("planHead", ddlFenceHead)
                                chunk.forEachIndexed { i, id -> put("t$i", id) }
                            }
                        val ph = chunk.indices.joinToString(", ") { ":t$it" }
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_snapshot_change
                             WHERE catalog_id = :cid
                               AND snapshot_id > :planHead
                               AND object_id IN ($ph)
                               AND kind IN ('table_altered', 'table_dropped')
                            """,
                            params,
                        ) { SCHEMA_CHANGED }
                    }

                    // 2b. In-tx readSnapshot expiry floor guard.
                    if (readSnapshot != null) {
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_catalog
                             WHERE catalog_id = :cid AND earliest_snapshot_id > :rs
                            """,
                            mapOf("cid" to cid, "rs" to readSnapshot),
                        ) {
                            HoglakeException.Expired(
                                "read_snapshot $readSnapshot is below the expiry floor; reconcile from a full " +
                                    "scan at a retained snapshot",
                            )
                        }
                    }

                    // 2c. In-tx conflict guards (CONTENT FIRST so mixed windows answer retryable CommitConflict).
                    if (readSnapshot != null) {
                        for (chunk in unchangedIds.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                            val params =
                                buildMap<String, Any?>(chunk.size + 2) {
                                    put("cid", cid)
                                    put("rs", readSnapshot)
                                    chunk.forEachIndexed { i, id -> put("t$i", id) }
                                }
                            val ph = chunk.indices.joinToString(", ") { ":t$it" }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_snapshot_change
                                 WHERE catalog_id = :cid
                                   AND snapshot_id > :rs
                                   AND object_id IN ($ph)
                                   AND kind IN ('table_created', 'table_inserted_into',
                                                'table_deleted_from', 'table_replaced')
                                """,
                                params,
                            ) {
                                val changedIds =
                                    db.query(
                                        catalog,
                                        """
                                        SELECT DISTINCT object_id FROM hog_snapshot_change
                                         WHERE catalog_id = :cid
                                           AND snapshot_id > :rs
                                           AND object_id IN ($ph)
                                           AND kind IN ('table_created', 'table_inserted_into',
                                                        'table_deleted_from', 'table_replaced')
                                        """,
                                        params,
                                    ).rows.map { it.long("object_id") }.toSet()
                                val names =
                                    changedIds.mapNotNull { id ->
                                        resolvedById[id]?.let { "${it.namespace.name}.${it.name}" }
                                    }.sorted()
                                HoglakeException.CommitConflict(
                                    "concurrent table change since snapshot $readSnapshot on table(s): " +
                                        names.joinToString(", "),
                                )
                            }
                        }
                        for (end in ends) {
                            if (end.partitions == null) continue
                            val table = resolvedByStoredName.getValue(end.namespace to end.table)
                            val tuplesJson = JSON.writeValueAsString(end.partitions.distinct())
                            expectZero(
                                tupleConflictSql(d),
                                mapOf(
                                    "cid" to cid,
                                    "tid" to table.tableId,
                                    "rs" to readSnapshot,
                                    "tuples" to tuplesJson,
                                ),
                            ) {
                                HoglakeException.CommitConflict(
                                    "concurrent table change since snapshot $readSnapshot on table(s): " +
                                        "${end.namespace}.${end.table}",
                                )
                            }
                        }
                        for ((tid, table) in resolvedById) {
                            val qname = "${table.namespace.name}.${table.name}"
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_snapshot_change
                                 WHERE catalog_id = :cid
                                   AND snapshot_id > :rs
                                   AND object_id = :tid
                                   AND kind IN ('table_altered', 'table_dropped')
                                """,
                                mapOf("cid" to cid, "rs" to readSnapshot, "tid" to tid),
                            ) {
                                HoglakeException.DdlSinceReadSnapshot(
                                    "concurrent DDL since snapshot $readSnapshot on table(s): $qname; " +
                                        "re-prepare against current table info, replaying this request cannot succeed",
                                    tables = listOf(qname),
                                    readSnapshot = readSnapshot,
                                )
                            }
                        }
                    }

                    // 2c'. Single-spec guard for partition-based file_ends.
                    for (end in ends) {
                        if (end.partitions == null) continue
                        val table = resolvedByStoredName.getValue(end.namespace to end.table)
                        if (singleSpecByTable[table.tableId] == true) continue
                        val specId = checkNotNull(specByTable[table.tableId]).specId
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_data_file
                             WHERE catalog_id = :cid
                               AND table_id = :tid
                               AND end_snapshot IS NULL
                               AND (spec_id IS NULL OR spec_id <> :specId)
                            """,
                            mapOf("cid" to cid, "tid" to table.tableId, "specId" to specId),
                        ) {
                            HoglakeException.PartitionSpecMismatch(
                                "table '${end.namespace}.${end.table}' has live files written under a partition spec " +
                                    "other than the live one ($specId); partitions cannot address them. " +
                                    "Rewrite or compact them first, or end the files with all_files",
                            )
                        }
                    }

                    // 2c''. Recorded-path non-reuse guard for replacements (`file_ends`) and restricted `tab` appends.
                    if (appendTableRestricted && plannedAppends.isNotEmpty()) {
                        val paths = plannedAppends.map { it.file.path }.distinct()
                        for (chunk in paths.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                            val params =
                                buildMap<String, Any?>(chunk.size + 1) {
                                    put("cid", cid)
                                    chunk.forEachIndexed { i, p -> put("p$i", p) }
                                }
                            val ph = chunk.indices.joinToString(", ") { ":p$it" }
                            expectZero(
                                """
                                SELECT (SELECT COUNT(*) FROM hog_data_file WHERE catalog_id = :cid AND path IN ($ph)) +
                                       (SELECT COUNT(*) FROM hog_delete_file WHERE catalog_id = :cid AND path IN ($ph))
                                """,
                                params,
                            ) {
                                val reused =
                                    db.query(
                                        catalog,
                                        """
                                        SELECT path FROM hog_data_file WHERE catalog_id = :cid AND path IN ($ph)
                                        UNION ALL
                                        SELECT path FROM hog_delete_file WHERE catalog_id = :cid AND path IN ($ph)
                                        LIMIT 1
                                        """,
                                        params,
                                    ).firstRow()?.string("path") ?: chunk.first()
                                val tName =
                                    plannedAppends.firstOrNull { it.file.path == reused }
                                        ?.let { "${it.table.namespace.name}.${it.table.name}" }
                                val label = if (tName != null) "table '$tName': " else ""
                                HoglakeException.Validation(
                                    "${label}cannot register path already recorded in catalog: $reused",
                                    auditAt = "append_path",
                                )
                            }
                        }
                    }
                    if (ends.isNotEmpty() && plannedAppends.isNotEmpty()) {
                        val paths = plannedAppends.map { it.file.path }.distinct()
                        for (chunk in paths.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                            val params =
                                buildMap<String, Any?>(chunk.size + 1) {
                                    put("cid", cid)
                                    chunk.forEachIndexed { i, p -> put("p$i", p) }
                                }
                            val ph = chunk.indices.joinToString(", ") { ":p$it" }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid AND path IN ($ph)
                                """,
                                params,
                            ) {
                                val recorded =
                                    db.query(
                                        catalog,
                                        """
                                        SELECT path FROM hog_data_file
                                         WHERE catalog_id = :cid AND path IN ($ph)
                                         LIMIT 1
                                        """,
                                        params,
                                    ).firstRow()?.string("path") ?: chunk.first()
                                FileEnds.recordedPathRefusal(recorded)
                            }
                        }
                    }

                    // 2d. Containment guard for previously uncontained namespaces and org hive heads.
                    val uncontained = containmentNames.filter { it !in containedMap }
                    val loadCurrentContainment = {
                        val nowMap = LinkedHashMap<String, NamespaceContainment>()
                        for (c in containmentNames.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                            val cp =
                                buildMap<String, Any?>(c.size + 1) {
                                    put("cid", cid)
                                    c.forEachIndexed { i, n -> put("n$i", n) }
                                }
                            val cph = c.indices.joinToString(", ") { ":n$it" }
                            for (r in db.query(
                                catalog,
                                """
                                SELECT name, contained_field, contained_value, contained_org
                                  FROM hog_namespace
                                 WHERE catalog_id = :cid
                                   AND dropped = ${d.boolLit(false)}
                                   AND contained_field IS NOT NULL
                                   AND name IN ($cph)
                                """,
                                cp,
                            ).rows) {
                                nowMap[r.string("name")] =
                                    NamespaceContainment(
                                        field = r.string("contained_field"),
                                        value = r.long("contained_value"),
                                        org = r.stringOrNull("contained_org"),
                                    )
                            }
                        }
                        for (head in containmentHiveHeads) {
                            for (r in db.query(
                                catalog,
                                """
                                SELECT name, contained_field, contained_value, contained_org
                                  FROM hog_namespace
                                 WHERE catalog_id = :cid
                                   AND dropped = ${d.boolLit(false)}
                                   AND contained_field = :cf
                                   AND contained_value = :cv
                                   AND contained_org IS NOT NULL
                                """,
                                mapOf("cid" to cid, "cf" to head.field, "cv" to head.value),
                            ).rows) {
                                nowMap[r.string("name")] =
                                    NamespaceContainment(
                                        field = r.string("contained_field"),
                                        value = r.long("contained_value"),
                                        org = r.stringOrNull("contained_org"),
                                    )
                            }
                        }
                        val refusal = containmentRefusal(dataPath, appends, deletes, resolvedByStoredName, nowMap)
                        if (refusal != null) {
                            refusal
                        } else {
                            HoglakeException.CommitConflict(
                                "a namespace this commit names changed containment during the commit; retry",
                            )
                        }
                    }
                    for (chunk in uncontained.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                        val params =
                            buildMap<String, Any?>(chunk.size + 1) {
                                put("cid", cid)
                                chunk.forEachIndexed { i, n -> put("n$i", n) }
                            }
                        val ph = chunk.indices.joinToString(", ") { ":n$it" }
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND dropped = ${d.boolLit(false)}
                               AND contained_field IS NOT NULL
                               AND name IN ($ph)
                            """,
                            params,
                        ) { loadCurrentContainment() }
                    }
                    val unownedHeads =
                        containmentHiveHeads.filter { h ->
                            containedMap.values.none { c ->
                                c.org == h.org && c.field == h.field && c.value == h.value
                            }
                        }
                    for (head in unownedHeads) {
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND dropped = ${d.boolLit(false)}
                               AND contained_field = :cf
                               AND contained_value = :cv
                               AND contained_org = :co
                            """,
                            mapOf("cid" to cid, "cf" to head.field, "cv" to head.value, "co" to head.org),
                        ) { loadCurrentContainment() }
                    }

                    // 2e. Recheck retained references for already-registered upload claims before writing files.
                    for ((regPath, regKind) in registeredClaimsToVerify) {
                        val tableName = if (regKind == "data") "hog_data_file" else "hog_delete_file"
                        expectOne(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM $tableName WHERE catalog_id = :cid AND path = :path
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid, "path" to regPath),
                        ) {
                            HoglakeException.CommitConflict(
                                "upload is fenced, already registered, or belongs to another operation",
                            )
                        }
                    }

                    // 3. Removal-queue collision guard.
                    for (chunk in allPaths.keys.toList().chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                        val params =
                            buildMap<String, Any?>(chunk.size + 1) {
                                put("cid", cid)
                                chunk.forEachIndexed { i, p -> put("p$i", p) }
                            }
                        val ph = chunk.indices.joinToString(", ") { ":p$it" }
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_file_removal
                             WHERE catalog_id = :cid AND drained_at IS NULL AND path IN ($ph)
                            """,
                            params,
                        ) {
                            HoglakeException.CommitConflict(
                                "a file path in this commit is queued for removal; claim a fresh path and retry",
                            )
                        }
                    }

                    // 3b. Deletion-vector target resolution and monotonicity guards.
                    for (p in plannedDeletes) {
                        val dv = p.registration
                        val qname = "${p.table.namespace.name}.${p.table.name}"
                        if (p.refusal != null) {
                            expectZero("SELECT 1") { p.refusal }
                        } else if (p.stagedTarget != null) {
                            val target = plannedAppends[p.stagedTarget]
                            if (dv.deleteCount > target.file.recordCount) {
                                expectZero("SELECT 1") {
                                    HoglakeException.Validation(
                                        "delete_count ${dv.deleteCount} exceeds record_count of the staged file " +
                                            "${target.file.path} in $qname",
                                    )
                                }
                            }
                        } else {
                            val target = dv.dataFileId
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND table_id = :tid
                                """,
                                mapOf("cid" to cid, "fid" to target, "tid" to p.table.tableId),
                            ) {
                                HoglakeException.Validation("delete for $qname targets unknown data_file_id $target")
                            }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid
                                   AND data_file_id = :fid
                                   AND end_snapshot IS NOT NULL
                                   AND end_snapshot > :rs
                                """,
                                mapOf("cid" to cid, "fid" to target, "rs" to readSnapshot!!),
                            ) {
                                HoglakeException.CommitConflict(
                                    "delete for $qname targets data_file_id $target, which was retired after " +
                                        "read snapshot $readSnapshot",
                                )
                            }
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "fid" to target),
                            ) {
                                HoglakeException.Validation(
                                    "delete for $qname targets data_file_id $target, which was retired at or " +
                                        "before read snapshot $readSnapshot",
                                )
                            }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND begin_snapshot > :rs
                                """,
                                mapOf("cid" to cid, "fid" to target, "rs" to readSnapshot),
                            ) {
                                HoglakeException.CommitConflict(
                                    "delete for $qname targets data_file_id $target created after read snapshot " +
                                        "$readSnapshot",
                                )
                            }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND record_count < :dc
                                """,
                                mapOf("cid" to cid, "fid" to target, "dc" to dv.deleteCount),
                            ) {
                                HoglakeException.Validation(
                                    "delete_count ${dv.deleteCount} exceeds record_count of data_file_id $target " +
                                        "in $qname",
                                )
                            }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_delete_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND begin_snapshot > :rs
                                """,
                                mapOf("cid" to cid, "fid" to target, "rs" to readSnapshot),
                            ) {
                                HoglakeException.CommitConflict(
                                    "deletion vector for data_file_id $target in $qname was superseded after " +
                                        "read snapshot $readSnapshot",
                                )
                            }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_delete_file
                                 WHERE catalog_id = :cid
                                   AND data_file_id = :fid
                                   AND end_snapshot IS NULL
                                   AND delete_count > :dc
                                """,
                                mapOf("cid" to cid, "fid" to target, "dc" to dv.deleteCount),
                            ) {
                                HoglakeException.Validation(
                                    "delete_count ${dv.deleteCount} for data_file_id $target in $qname shrinks the " +
                                        "live deletion vector — vectors only grow",
                                )
                            }
                        }
                    }

                    // 3c. DV object-prefix violation guard (after per-target liveness/conflict guards).
                    dvViolations.entries.firstOrNull()?.let { (tableId, violations) ->
                        val table = resolvedById.getValue(tableId)
                        val layout = layouts.getValue(tableId)!!
                        expectZero("SELECT :cnt", mapOf("cnt" to violations.size.toLong())) {
                            ObjectPrefixRules.violation(
                                table.namespace.name,
                                table.name,
                                dataPath,
                                layout,
                                violations,
                            )
                        }
                    }

                    // 4. Allocate snapshot + monotonic DB-clock hog_snapshot row + file IDs.
                    val clockSql = d.clockNowSql()
                    affectOne(
                        "UPDATE hog_catalog SET last_snapshot_id = last_snapshot_id + 1 WHERE catalog_id = :cid",
                        mapOf("cid" to cid),
                    ) { HoglakeException.NotFound("catalog '$catalog'") }

                    execute(
                        """
                        INSERT INTO hog_snapshot
                            (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                        SELECT :cid,
                               c.last_snapshot_id,
                               CASE
                                   WHEN COALESCE(prev.snapshot_time, $clockSql) > $clockSql
                                   THEN prev.snapshot_time
                                   ELSE $clockSql
                               END,
                               c.schema_version,
                               :author,
                               :message
                          FROM hog_catalog c
                          LEFT JOIN hog_snapshot prev
                            ON prev.catalog_id = c.catalog_id
                           AND prev.snapshot_id = c.last_snapshot_id - 1
                         WHERE c.catalog_id = :cid
                        """,
                        mapOf(
                            "cid" to cid,
                            "author" to (request.author ?: TypedNull.VARCHAR),
                            "message" to (request.message ?: TypedNull.VARCHAR),
                        ),
                    )

                    if (totalFiles > 0) {
                        affectOne(
                            "UPDATE hog_catalog SET next_file_id = next_file_id + :n WHERE catalog_id = :cid",
                            mapOf("cid" to cid, "n" to totalFiles.toLong()),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }
                    }

                    // 4b. Execute `file_ends` before inserting this commit's own appended files.
                    // Narrow by first partition key before full-tuple comparison, mark matched
                    // data files once with end_snapshot = headSql, and reuse end_snapshot = headSql
                    // for DV retirement and ended-file count while preserving gross hog_table_stats.
                    for (end in ends) {
                        val table = resolvedByStoredName.getValue(end.namespace to end.table)
                        val distinctTuples = end.partitions?.distinct()
                        val tuplesJson = distinctTuples?.let { JSON.writeValueAsString(it) }
                        val matchParams =
                            LinkedHashMap<String, Any?>().apply {
                                put("cid", cid)
                                put("tid", table.tableId)
                                if (tuplesJson != null) put("tuples", tuplesJson)
                            }
                        val firstKeyNarrow =
                            if (distinctTuples != null) {
                                buildFirstKeyNarrowingSql("f", distinctTuples, matchParams)
                            } else {
                                ""
                            }
                        val byTuple =
                            if (tuplesJson != null) {
                                "$firstKeyNarrow AND ${d.filePartitionTupleInJsonArray("f", "tuples")}"
                            } else {
                                ""
                            }
                        execute(
                            """
                            UPDATE hog_data_file
                               SET end_snapshot = $headSql
                             WHERE catalog_id = :cid
                               AND table_id = :tid
                               AND data_file_id IN (
                                   SELECT f.data_file_id
                                     FROM hog_data_file f
                                    WHERE f.catalog_id = :cid
                                      AND f.table_id = :tid
                                      AND f.end_snapshot IS NULL
                                      AND f.begin_snapshot < $headSql$byTuple
                               )
                            """,
                            matchParams,
                        )
                        execute(
                            """
                            UPDATE hog_delete_file
                               SET end_snapshot = $headSql
                             WHERE catalog_id = :cid
                               AND table_id = :tid
                               AND end_snapshot IS NULL
                               AND data_file_id IN (
                                   SELECT data_file_id
                                     FROM hog_data_file
                                    WHERE catalog_id = :cid
                                      AND table_id = :tid
                                      AND end_snapshot = $headSql
                               )
                            """,
                            mapOf("cid" to cid, "tid" to table.tableId),
                        )
                        endedCountIndices +=
                            query(
                                """
                                SELECT COUNT(*) FROM hog_data_file
                                 WHERE catalog_id = :cid
                                   AND table_id = :tid
                                   AND end_snapshot = $headSql
                                """,
                                mapOf("cid" to cid, "tid" to table.tableId),
                            )
                    }

                    // 5. Insert appended data files, partition values, and column stats in bounded batches.
                    val appendedIdByIndex = HashMap<Int, String>(plannedAppends.size)
                    plannedAppends.indices.forEach { i -> appendedIdByIndex[i] = allocatedId(i) }
                    for (chunk in plannedAppends.withIndex().chunked(BULK_INSERT_FILES_CHUNK)) {
                        val params = LinkedHashMap<String, Any?>(chunk.size * 10 + 1)
                        params["cid"] = cid
                        val tuples =
                            chunk.joinToString(", ") { (i, p) ->
                                val idSql = appendedIdByIndex.getValue(i)
                                params["tid$i"] = p.table.tableId
                                params["path$i"] = p.file.path
                                params["rc$i"] = p.file.recordCount
                                params["bytes$i"] = p.file.fileSizeBytes
                                params["footer$i"] = p.file.footerSize ?: TypedNull.BIGINT
                                params["rowOffset$i"] = p.rowOffset
                                params["specId$i"] = p.specId ?: TypedNull.BIGINT
                                params["statsState$i"] = if (p.sanitizedStats == null) "pending" else "provided"
                                params["splits$i"] = d.bindLongList(p.file.splitOffsets)
                                """(
                                    :cid, $idSql, :tid$i, $headSql, :path$i, 'parquet',
                                    :rc$i, :bytes$i, :footer$i,
                                    COALESCE(
                                        (SELECT next_row_id FROM hog_table_stats
                                          WHERE catalog_id = :cid AND table_id = :tid$i),
                                        0
                                    ) + :rowOffset$i,
                                    :specId$i, :statsState$i, :splits$i
                                )"""
                            }
                        execute(
                            """
                            INSERT INTO hog_data_file
                                (catalog_id, data_file_id, table_id, begin_snapshot, path, file_format,
                                 record_count, file_size_bytes, footer_size, row_id_start,
                                 spec_id, stats_state, split_offsets)
                            VALUES $tuples
                            """,
                            params,
                        )
                    }
                    val allPartRows =
                        plannedAppends.withIndex().flatMap { (i, p) ->
                            p.file.partitionValues.orEmpty().mapIndexed { ki, pv -> Triple(i, ki, pv) }
                        }
                    for (chunk in allPartRows.chunked(BULK_INSERT_CHILDREN_CHUNK)) {
                        val params = LinkedHashMap<String, Any?>(chunk.size * 2 + 1)
                        params["cid"] = cid
                        val tuples =
                            chunk.mapIndexed { idx, (fileIdx, ki, pv) ->
                                val idSql = appendedIdByIndex.getValue(fileIdx)
                                params["ki$idx"] = ki
                                params["val$idx"] = pv ?: TypedNull.VARCHAR
                                "(:cid, $idSql, :ki$idx, :val$idx)"
                            }.joinToString(", ")
                        execute(
                            """
                            INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value)
                            VALUES $tuples
                            """,
                            params,
                        )
                    }
                    val allStatRows =
                        plannedAppends.withIndex().flatMap { (i, p) ->
                            p.sanitizedStats.orEmpty().map { st -> i to st }
                        }
                    for (chunk in allStatRows.chunked(BULK_INSERT_STATS_CHUNK)) {
                        val params = LinkedHashMap<String, Any?>(chunk.size * 7 + 1)
                        params["cid"] = cid
                        val tuples =
                            chunk.mapIndexed { idx, (fileIdx, st) ->
                                val idSql = appendedIdByIndex.getValue(fileIdx)
                                params["fid$idx"] = st.fieldId
                                params["vc$idx"] = st.valueCount
                                params["nc$idx"] = st.nullCount
                                params["nan$idx"] = st.nanCount ?: TypedNull.BIGINT
                                params["sb$idx"] = st.sizeBytes ?: TypedNull.BIGINT
                                params["lo$idx"] = st.lowerBound?.let(d::bindBytes) ?: TypedNull.BINARY
                                params["hi$idx"] = st.upperBound?.let(d::bindBytes) ?: TypedNull.BINARY
                                "(:cid, $idSql, :fid$idx, :vc$idx, :nc$idx, :nan$idx, :sb$idx, :lo$idx, :hi$idx)"
                            }.joinToString(", ")
                        execute(
                            """
                            INSERT INTO hog_file_column_stats
                                (catalog_id, data_file_id, field_id, value_count, null_count,
                                 nan_count, size_bytes, lower_bound, upper_bound)
                            VALUES $tuples
                            """,
                            params,
                        )
                    }

                    // Advance row lineage and table stats once per appended table with overflow guards.
                    for (append in appends) {
                        val table = resolvedByStoredName.getValue(append.namespace to append.table)
                        val rows =
                            try {
                                append.files.fold(0L) { acc, f -> Math.addExact(acc, f.recordCount) }
                            } catch (_: ArithmeticException) {
                                throw HoglakeException.Validation(
                                    "row id overflow appending to ${append.namespace}.${append.table}",
                                )
                            }
                        val bytes =
                            try {
                                append.files.fold(0L) { acc, f -> Math.addExact(acc, f.fileSizeBytes) }
                            } catch (_: ArithmeticException) {
                                throw HoglakeException.Validation(
                                    "file_size_bytes sum overflows for ${append.namespace}.${append.table}",
                                )
                            }
                        addAppendStats(
                            tx = this,
                            cid = cid,
                            tableId = table.tableId,
                            qualified = "${append.namespace}.${append.table}",
                            rows = rows,
                            bytes = bytes,
                        )
                    }

                    // 6. Insert deletion vectors (staged and durable with supersession).
                    plannedDeletes.forEachIndexed { i, p ->
                        if (p.refusal != null) return@forEachIndexed
                        val idSql = allocatedId(plannedAppends.size + i)
                        val dv = p.registration
                        val qname = "${p.table.namespace.name}.${p.table.name}"
                        if (p.stagedTarget != null) {
                            execute(
                                """
                                INSERT INTO hog_delete_file
                                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot,
                                     path, file_format, delete_count, file_size_bytes)
                                VALUES (
                                    :cid, $idSql, :tid, ${appendedIdByIndex.getValue(p.stagedTarget)}, $headSql,
                                    :path, 'puffin-dv', :dc, :bytes
                                )
                                """,
                                mapOf(
                                    "cid" to cid,
                                    "tid" to p.table.tableId,
                                    "path" to dv.path,
                                    "dc" to dv.deleteCount,
                                    "bytes" to dv.fileSizeBytes,
                                ),
                            )
                        } else {
                            val target = dv.dataFileId
                            execute(
                                """
                                UPDATE hog_delete_file
                                   SET end_snapshot = $headSql
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "fid" to target),
                            )
                            execute(
                                """
                                INSERT INTO hog_delete_file
                                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot,
                                     path, file_format, delete_count, file_size_bytes)
                                VALUES (
                                    :cid, $idSql, :tid, :fid, $headSql,
                                    :path, 'puffin-dv', :dc, :bytes
                                )
                                """,
                                mapOf(
                                    "cid" to cid,
                                    "tid" to p.table.tableId,
                                    "fid" to target,
                                    "path" to dv.path,
                                    "dc" to dv.deleteCount,
                                    "bytes" to dv.fileSizeBytes,
                                ),
                            )
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_delete_file
                                 WHERE catalog_id = :cid AND data_file_id = :fid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "fid" to target),
                            ) {
                                HoglakeException.CommitConflict(
                                    "deletion vector supersession for data_file_id $target in $qname violated " +
                                        "the one-live-epoch invariant (a store bug; rolled back cleanly)",
                                )
                            }
                        }
                    }

                    // 7. Settle upload claims in bounded UUID-ordered batches.
                    val boundOwner = request.idempotencyKey?.let { d.bindUuid(it) }
                    for (chunk in claimsToSettle.chunked(BULK_SETTLE_CLAIMS_CHUNK)) {
                        val params =
                            buildMap<String, Any?>(chunk.size + 2) {
                                put("cid", cid)
                                put("owner", checkNotNull(boundOwner))
                                chunk.forEachIndexed { i, uid -> put("u$i", d.bindUuid(uid)) }
                            }
                        val ph = chunk.indices.joinToString(", ") { ":u$it" }
                        expectAffected(
                            chunk.size.toLong(),
                            """
                            UPDATE hog_upload
                               SET state = 'registered'
                             WHERE catalog_id = :cid
                               AND state = 'active'
                               AND owner = :owner
                               AND upload_id IN (
                                   SELECT upload_id FROM hog_upload
                                    WHERE catalog_id = :cid
                                      AND upload_id IN ($ph)
                                    ORDER BY upload_id ASC${d.forUpdate()}
                               )
                            """,
                            params,
                        ) {
                            HoglakeException.CommitConflict(
                                "upload is fenced, already registered, or belongs to another operation",
                            )
                        }
                    }

                    // 8. Typed change rows, durable idempotency receipt, and readback.
                    for ((tid, t) in mergedOrder) {
                        if (t.appends) {
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, 'table_inserted_into', :tid)
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            )
                        }
                        if (t.deletes || t.ends) {
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, 'table_deleted_from', :tid)
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            )
                        }
                        if (t.ends) {
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                SELECT :cid, $headSql, 'table_replaced', :tid
                                 WHERE EXISTS (
                                     SELECT 1 FROM hog_data_file
                                      WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot = $headSql
                                 )
                                """,
                                mapOf("cid" to cid, "tid" to tid),
                            )
                        }
                    }

                    if (request.idempotencyKey != null) {
                        val endedExpr =
                            if (ends.isNotEmpty()) {
                                "(SELECT COUNT(*) FROM hog_data_file " +
                                    "WHERE catalog_id = :cid AND end_snapshot = $headSql)"
                            } else {
                                "NULL"
                            }
                        execute(
                            """
                            INSERT INTO hog_commit_receipt
                                (catalog_id, idempotency_key, request, fingerprint, snapshot_id,
                                 schema_version, created_at, ended_files)
                            VALUES (
                                :cid, :key, NULL, :fp, $headSql,
                                (SELECT schema_version FROM hog_catalog WHERE catalog_id = :cid),
                                ${d.nowSql()}, $endedExpr
                            )
                            """,
                            mapOf(
                                "cid" to cid,
                                "key" to d.bindUuid(request.idempotencyKey),
                                "fp" to d.bindBytes(fingerprintBytes!!),
                            ),
                        )
                    }

                    readbackIdx =
                        query(
                            """
                            SELECT last_snapshot_id, schema_version
                              FROM hog_catalog
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid),
                        )
                }
            } catch (e: HoglakeException.CommitConflict) {
                if (e !== RECEIPT_CHANGED) throw e
                val key = checkNotNull(request.idempotencyKey)
                val existing =
                    db.query(
                        catalog,
                        """
                        SELECT fingerprint, snapshot_id, schema_version, ended_files
                          FROM hog_commit_receipt
                         WHERE catalog_id = :cid AND idempotency_key = :key
                        """,
                        mapOf("cid" to cid, "key" to d.bindUuid(key)),
                    ).firstRow()
                if (existing != null) {
                    return replayedReceipt(catalog, request, key, fingerprintBytes!!, existing)
                }
                throw e
            }

        val rb =
            results[readbackIdx].firstRow()
                ?: throw HoglakeException.CommitOutcomeUnknown("commit", "missing commit readback", replay)
        val endedFiles =
            if (endedCountIndices.isEmpty()) {
                null
            } else {
                endedCountIndices.sumOf { results[it].firstRow()!!.long(0) }
            }
        return CommitOutcome.published(
            CommitResult(
                snapshotId = rb.long("last_snapshot_id"),
                schemaVersion = rb.long("schema_version"),
                endedFiles = endedFiles,
            ),
            appends.map {
                val row = resolvedByStoredName.getValue(it.namespace to it.table)
                AppendedTable(it.namespace, it.table, row.tableUuid, it.expectedTableUuid, it.files.size)
            },
        )
    }

    private fun replayedReceipt(
        catalog: String,
        request: CommitRequest,
        key: UUID,
        fingerprint: ByteArray,
        row: MetadataRow,
    ): CommitOutcome {
        val digest = row.bytesOrNull("fingerprint")
        if (digest == null || digest.size != COMMIT_FINGERPRINT_LENGTH) {
            throw HoglakeException.Validation("idempotency_key $key has an invalid stored receipt")
        }
        if (digest[0] == COMMIT_FINGERPRINT_VERSION) {
            if (!digest.contentEquals(fingerprint)) {
                throw HoglakeException.Validation("idempotency_key $key was already used with a different payload")
            }
        } else {
            Metrics.commitReceiptUnknownDigestVersion(catalog)
        }
        return CommitOutcome.replayed(
            CommitResult(
                snapshotId = row.long("snapshot_id"),
                schemaVersion = row.long("schema_version"),
                endedFiles = row.longOrNull("ended_files"),
            ),
            request,
        )
    }

    private fun droppedOrMissingTable(
        catalog: String,
        cid: Long,
        ns: NamespaceInfo,
        reqNs: String,
        reqTable: String,
    ): HoglakeException {
        val d = db.dialect
        val dropped =
            db.query(
                catalog,
                """
                SELECT t.dropped_snapshot, ns.name AS namespace_name, tv.name AS table_name
                  FROM hog_table t
                  JOIN hog_table_version tv
                    ON tv.catalog_id = t.catalog_id
                   AND tv.table_id = t.table_id
                   AND tv.end_snapshot = t.dropped_snapshot
                  JOIN hog_namespace ns
                    ON ns.catalog_id = tv.catalog_id
                   AND ns.namespace_id = tv.namespace_id
                 WHERE t.catalog_id = :cid
                   AND tv.namespace_id = :nsId
                   AND ${d.foldedEquals("tv.name", "tName")}
                   AND t.dropped_snapshot IS NOT NULL
                 ORDER BY t.dropped_snapshot DESC, (tv.name = :tName) DESC, tv.name ASC
                 LIMIT 1
                """,
                mapOf("cid" to cid, "nsId" to ns.namespaceId, "tName" to reqTable),
            ).firstRow()
        if (dropped != null) {
            return HoglakeException.TableDropped(
                "table '${dropped.string("namespace_name")}.${dropped.string("table_name")}' in catalog '$catalog' " +
                    "was dropped at snapshot ${dropped.long("dropped_snapshot")}; stop, or recreate it",
            )
        }
        return HoglakeException.NotFound("table '$reqNs.$reqTable' in catalog '$catalog'")
    }

    private fun findDroppedTableIncarnation(
        catalog: String,
        cid: Long,
        namespaceId: Long,
        tableName: String,
        expectedUuids: List<UUID>,
    ): UUID? {
        val d = db.dialect
        val params =
            buildMap<String, Any?>(expectedUuids.size + 3) {
                put("cid", cid)
                put("nsId", namespaceId)
                put("tName", tableName)
                expectedUuids.forEachIndexed { i, u -> put("u$i", d.bindUuid(u)) }
            }
        val ph = expectedUuids.indices.joinToString(", ") { ":u$it" }
        return db.query(
            catalog,
            """
            SELECT t.table_uuid
              FROM hog_table t
              JOIN hog_table_version tv
                ON tv.catalog_id = t.catalog_id
               AND tv.table_id = t.table_id
               AND tv.end_snapshot = t.dropped_snapshot
             WHERE t.catalog_id = :cid
               AND tv.namespace_id = :nsId
               AND ${d.foldedEquals("tv.name", "tName")}
               AND t.dropped_snapshot IS NOT NULL
               AND t.table_uuid IN ($ph)
             ORDER BY t.dropped_snapshot DESC
             LIMIT 1
            """,
            params,
        ).firstRow()?.uuid("table_uuid")
    }

    private fun classifyIncarnationFailure(
        catalog: String,
        cid: Long,
        table: ResolvedTable,
        expected: UUID,
        appendTableRestricted: Boolean,
    ): HoglakeException {
        val d = db.dialect
        val qname = "${table.namespace.name}.${table.name}"
        val row =
            db.query(
                catalog,
                """
                SELECT t.dropped_snapshot,
                       (SELECT COUNT(*)
                          FROM hog_table s
                          JOIN hog_table_version w
                            ON w.catalog_id = s.catalog_id
                           AND w.table_id = s.table_id
                           AND w.end_snapshot IS NULL
                         WHERE s.catalog_id = :cid
                           AND s.dropped_snapshot IS NULL
                           AND w.namespace_id = :nsId
                           AND ${d.foldedEquals("w.name", "tName")}
                           AND s.table_uuid <> :expected) AS successors
                  FROM hog_table t
                 WHERE t.catalog_id = :cid AND t.table_id = :tid
                """,
                mapOf(
                    "cid" to cid,
                    "tid" to table.tableId,
                    "nsId" to table.namespace.namespaceId,
                    "tName" to table.name,
                    "expected" to d.bindUuid(expected),
                ),
            ).firstRow()
        val droppedAt = row?.longOrNull("dropped_snapshot")
        val successors = row?.longOrNull("successors") ?: 0L
        if (droppedAt != null && successors == 0L) {
            return HoglakeException.TableDropped(
                "table '$qname' in catalog '$catalog' was dropped at snapshot $droppedAt; stop, or recreate it",
            )
        }
        return HoglakeException.TableRecreated(
            "table '$qname' no longer has the expected UUID: it was recreated; re-read it before retrying",
            table = qname,
            expectedTableUuid = expected,
            currentTableUuid = table.tableUuid,
        )
    }

    private fun classifyLivenessFailure(
        catalog: String,
        cid: Long,
        table: ResolvedTable,
    ): HoglakeException {
        val qname = "${table.namespace.name}.${table.name}"
        val droppedAt =
            db.query(
                catalog,
                "SELECT dropped_snapshot FROM hog_table WHERE catalog_id = :cid AND table_id = :tid",
                mapOf("cid" to cid, "tid" to table.tableId),
            ).firstRow()?.longOrNull("dropped_snapshot")
        return if (droppedAt != null) {
            HoglakeException.TableDropped(
                "table '$qname' in catalog '$catalog' was dropped at snapshot $droppedAt; stop, or recreate it",
            )
        } else {
            HoglakeException.NotFound("table '$qname' in catalog '$catalog'")
        }
    }

    private fun loadSpecFields(
        catalog: String,
        cid: Long,
        specs: List<Pair<Long, Long>>,
    ): Map<Pair<Long, Long>, List<PartitionFieldDef>> {
        if (specs.isEmpty()) return emptyMap()
        val out = HashMap<Pair<Long, Long>, MutableList<PartitionFieldDef>>()
        for ((tid, specId) in specs) {
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT source_field_id, transform, transform_param
                      FROM hog_partition_field
                     WHERE catalog_id = :cid AND table_id = :tid AND spec_id = :sid
                     ORDER BY key_index ASC
                    """,
                    mapOf("cid" to cid, "tid" to tid, "sid" to specId),
                ).rows
            out[tid to specId] =
                rows.mapTo(mutableListOf()) { r ->
                    PartitionFieldDef(
                        sourceFieldId = r.long("source_field_id"),
                        transform = Transform.fromWire(r.string("transform")),
                        transformParam = r.intOrNull("transform_param"),
                    )
                }
        }
        return out
    }

    private fun addAppendStats(
        tx: MetadataTxBuilder,
        cid: Long,
        tableId: Long,
        qualified: String,
        rows: Long,
        bytes: Long,
    ) {
        if (rows > 0) {
            tx.expectZero(
                """
                SELECT COUNT(*) FROM hog_table_stats
                 WHERE catalog_id = :cid AND table_id = :tid AND next_row_id > :maxRowId
                """,
                mapOf("cid" to cid, "tid" to tableId, "maxRowId" to (Long.MAX_VALUE - rows)),
            ) { HoglakeException.Validation("row id overflow appending to $qualified") }
        }
        if (bytes > 0) {
            tx.expectZero(
                """
                SELECT COUNT(*) FROM hog_table_stats
                 WHERE catalog_id = :cid AND table_id = :tid AND file_size_bytes > :maxBytes
                """,
                mapOf("cid" to cid, "tid" to tableId, "maxBytes" to (Long.MAX_VALUE - bytes)),
            ) { HoglakeException.Validation("file_size_bytes total overflows for $qualified") }
        }
        tx.execute(
            """
            INSERT INTO hog_table_stats (catalog_id, table_id, record_count, file_size_bytes, next_row_id)
            VALUES (:cid, :tid, :rows, :bytes, :rows)
            ON CONFLICT (catalog_id, table_id) DO UPDATE SET
                record_count = hog_table_stats.record_count + excluded.record_count,
                file_size_bytes = hog_table_stats.file_size_bytes + excluded.file_size_bytes,
                next_row_id = hog_table_stats.next_row_id + excluded.next_row_id
            """,
            mapOf("cid" to cid, "tid" to tableId, "rows" to rows, "bytes" to bytes),
        )
    }

    private fun buildFirstKeyNarrowingSql(
        fileAlias: String,
        tuples: List<List<String?>>,
        params: MutableMap<String, Any?>,
    ): String {
        val firstVals = tuples.map { it.firstOrNull() }.distinct()
        val nonNull = firstVals.filterNotNull()
        val hasNull = firstVals.any { it == null }
        if (nonNull.size > MAX_FIRST_KEY_NARROW_VALUES) return ""
        val arms = mutableListOf<String>()
        if (nonNull.isNotEmpty()) {
            val ph =
                nonNull.mapIndexed { i, v ->
                    params["fk0_$i"] = v
                    ":fk0_$i"
                }.joinToString(", ")
            arms += "pv0.value IN ($ph)"
        }
        if (hasNull) {
            arms += "pv0.value IS NULL"
        }
        if (arms.isEmpty()) return ""
        return " AND EXISTS (" +
            "SELECT 1 FROM hog_file_partition_value pv0 " +
            "WHERE pv0.catalog_id = $fileAlias.catalog_id " +
            "AND pv0.data_file_id = $fileAlias.data_file_id " +
            "AND pv0.key_index = 0 " +
            "AND (${arms.joinToString(" OR ")}))"
    }

    private fun tupleConflictSql(d: com.posthog.hoglake.db.SqlDialect): String {
        fun compactedAt(col: String): String =
            "EXISTS (SELECT 1 FROM hog_snapshot_change c " +
                "WHERE c.catalog_id = :cid AND c.object_id = :tid " +
                "AND c.kind = 'table_compacted' AND c.snapshot_id = $col)"
        val tupleMatch = d.filePartitionTupleInJsonArray("f", "tuples")
        return """
            SELECT (
                SELECT COUNT(*) FROM hog_data_file f
                 WHERE f.catalog_id = :cid
                   AND f.table_id = :tid
                   AND $tupleMatch
                   AND ((f.begin_snapshot > :rs AND NOT ${compactedAt("f.begin_snapshot")})
                     OR (f.end_snapshot > :rs AND NOT ${compactedAt("f.end_snapshot")}))
            ) + (
                SELECT COUNT(*) FROM hog_delete_file df
                  JOIN hog_data_file f
                    ON f.catalog_id = df.catalog_id AND f.data_file_id = df.data_file_id
                 WHERE df.catalog_id = :cid
                   AND df.table_id = :tid
                   AND f.table_id = :tid
                   AND $tupleMatch
                   AND df.begin_snapshot > :rs
                   AND NOT ${compactedAt("df.begin_snapshot")}
            )
            """.trimIndent()
    }

    private fun containmentRefusal(
        dataPath: String,
        appends: List<TableAppend>,
        deletes: List<TableDeletes>,
        resolved: Map<Pair<String, String>, ResolvedTable>,
        contained: Map<String, NamespaceContainment>,
    ): HoglakeException.ContainmentViolation? {
        if (contained.isEmpty()) return null
        val tables =
            appends.map { a ->
                val r = resolved.getValue(a.namespace to a.table)
                Triple(r.namespace.name, r.name, a.files.map { it.path })
            } +
                deletes.map { del ->
                    val r = resolved.getValue(del.namespace to del.table)
                    Triple(r.namespace.name, r.name, del.files.map { it.path })
                }
        for ((namespace, table, paths) in tables) {
            val refused =
                paths.mapNotNull { p -> Containment.violation(dataPath, namespace, p, contained)?.let { p to it } }
            if (refused.isEmpty()) continue
            val (first, why) = refused.first()
            return HoglakeException.ContainmentViolation(
                "$why; refused $namespace.$table path '$first'" +
                    (if (refused.size > 1) " (+${refused.size - 1} more)" else ""),
                "$namespace.$table",
            )
        }
        return null
    }

    private fun mapCatalogRow(
        row: MetadataRow,
        servedDataPath: String? = null,
    ): MetadataDbCatalogReader.CatalogRow =
        MetadataDbCatalogReader.CatalogRow(
            catalogId = row.long("catalog_id"),
            name = row.string("name"),
            dataPath = row.string("data_path"),
            headSnapshotId = row.long("last_snapshot_id"),
            schemaVersion = row.long("schema_version"),
            nextTableId = row.long("next_table_id"),
            nextFileId = row.long("next_file_id"),
            nextNamespaceId = row.long("next_namespace_id"),
            nextViewId = row.long("next_view_id"),
            snapshotRetentionSeconds = row.longOrNull("snapshot_retention_seconds"),
            consumerFloor = row.bool("consumer_floor"),
            earliestSnapshotId = row.long("earliest_snapshot_id"),
            earliestSnapshotTime = row.instantOrNull("earliest_snapshot_time"),
            servedDataPath = servedDataPath,
        )

    private class Touched(
        val namespace: String,
        val table: String,
    ) {
        val expectedUuids = linkedSetOf<UUID>()
        var appends: Boolean = false
        var deletes: Boolean = false
        var ends: Boolean = false
        var endsAll: Boolean = false
    }

    private data class ResolvedTable(
        val tableId: Long,
        val tableUuid: UUID,
        val namespace: NamespaceInfo,
        val name: String,
        val createdSnapshot: Long,
        val nextRowId: Long,
    )

    private data class PlannedAppend(
        val table: ResolvedTable,
        val file: FileRegistration,
        val rowOffset: Long,
        val specId: Long?,
        val sanitizedStats: List<ColumnStats>?,
    )

    private data class PlannedDelete(
        val table: ResolvedTable,
        val registration: DeleteFileRegistration,
        val stagedTarget: Int?,
        val refusal: HoglakeException.Validation? = null,
    )

    companion object {
        private val log = KotlinLogging.logger {}
        private val JSON: ObjectMapper = jacksonObjectMapper()

        internal const val MAX_SCHEMA_REPLANS = 3
        private const val BULK_INSERT_FILES_CHUNK = 100
        private const val BULK_INSERT_CHILDREN_CHUNK = 250
        private const val BULK_INSERT_STATS_CHUNK = 100
        private const val BULK_SETTLE_CLAIMS_CHUNK = 200
        private const val MAX_FIRST_KEY_NARROW_VALUES = 250

        private val SCHEMA_CHANGED =
            HoglakeException.CommitConflict("concurrent DDL changed the schema while this commit was being planned")
        private val RECEIPT_CHANGED =
            HoglakeException.CommitConflict("receipt changed during publication")

        private val WARNED_BLIND_PARTITIONED = ConcurrentHashMap.newKeySet<String>()
        private val WARNED_BLIND_PARTITIONED_CAPPED = AtomicBoolean(false)
    }
}
