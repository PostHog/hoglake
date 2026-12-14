package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.commit.COMMIT_FINGERPRINT_LENGTH
import com.posthog.hoglake.commit.COMMIT_FINGERPRINT_VERSION
import com.posthog.hoglake.commit.CommitService.Companion.BLIND_PARTITIONED_REFUSAL
import com.posthog.hoglake.commit.CommitService.Companion.MAX_FILE_RECORD_COUNT
import com.posthog.hoglake.commit.CommitService.Companion.MAX_WARNED_BLIND_PARTITIONED
import com.posthog.hoglake.commit.CommitService.Companion.blindPartitionedRefusal
import com.posthog.hoglake.commit.FileEnds
import com.posthog.hoglake.commit.ObjectPrefixRules
import com.posthog.hoglake.commit.commitFingerprint
import com.posthog.hoglake.commit.commitFingerprintDigest
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.ObjectPrefixLayout
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.StatsSanity
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.model.validateFooterSize
import com.posthog.hoglake.model.validateSplitOffsets
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.store.NamespaceFence
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.UUID

/**
 * The hoglite port of CommitService.doCommit: one hoglake commit as ONE
 * hoglite transaction.
 *
 * The structure is the Postgres path's, with hoglite's serialization
 * standing in for the per-catalog advisory lock:
 *
 *  1. Kotlin-side validation against pre-flight reads (file shapes,
 *     stats sanity, path containment, claim settlement decisions) —
 *     everything that refuses on the REQUEST rather than the state.
 *  2. Guards IN the transaction for everything that refuses on the
 *     STATE: table liveness and incarnation, read_snapshot freshness,
 *     conflict windows, DV staleness and monotonicity. A guard miss
 *     rolls the whole transaction back and [HogliteTx.classify] decodes
 *     the failing statement's index to the typed hoglake refusal.
 *  3. Allocation (snapshot, file ids) as guarded counter UPDATEs whose
 *     post-bump expressions the inserts reference.
 *  4. The writes: file rows with server-assigned row lineage, DV epoch
 *     rows, typed change rows, the snapshot row, the receipt.
 *  5. The readback answers the CommitResult.
 *
 * Each materialized transaction has a fresh engine txid. Transport retries
 * keep its complete body fixed. An ambiguous outcome never permits replanning.
 *
 * Application receipts control client-key replay for their retention lifetime.
 * A receipt guard precedes state guards inside the transaction. Its private
 * rollback marker permits a bound receipt lookup. A missing receipt has one
 * replan of its own, apart from the schema fence's [MAX_SCHEMA_REPLANS].

 */

internal object HogliteCommit {
    private val log = KotlinLogging.logger {}

    // TODO(shared-rules): these checks repeat CommitService and UploadService
    // logic. One shared copy needs one agreed behavior first:
    //  - validateFile vs CommitService.validateFiles + sanitizeStats.
    //    Postgres validates all files before it sanitizes any. Postgres also
    //    counts Metrics.statsRepaired("commit"). The log text differs.
    //  - The deletion-vector checks in the resolution loop vs
    //    CommitService.validateDeleteRegistrations. The order and the
    //    messages differ.
    //  - settleDecision vs UploadService.claimsToSettle. The rule is the
    //    same. UploadClaim needs columns this query does not read.
    // Shared now: ObjectPrefixRules, MAX_FILE_RECORD_COUNT, MAX_WARNED_BLIND_PARTITIONED,
    // BLIND_PARTITIONED_REFUSAL, StatsSanity and the scan column-stats cap.

    private const val CONTENT_KINDS = "('table_created','table_inserted_into','table_deleted_from','table_replaced')"
    private const val DDL_KINDS = "('table_dropped','table_altered')"

    /** Schema-fence replans per commit, apart from the one receipt-recovery replan. */
    internal const val MAX_SCHEMA_REPLANS = 3

    fun commit(
        store: HogliteCatalogStore,
        catalog: String,
        request: CommitRequest,
        namespaceFence: NamespaceFence? = null,
        namespaceFences: Map<String, NamespaceFence> = emptyMap(),
    ): CommitResult {
        // Match CommitService's transaction admission before any planning or writes.
        FileEnds.validate(request)
        if (request.allowPendingDeletes &&
            (
                request.idempotencyKey == null || request.readSnapshot == null ||
                    !request.requireUnchangedTables ||
                    request.appends.any { it.expectedTableUuid == null } ||
                    request.deletes.any { it.expectedTableUuid == null }
            )
        ) {
            throw HoglakeException.Validation("transaction requires guarded idempotent publication")
        }
        if (request.deletes.any { table -> table.files.any { it.dataFilePath != null } } &&
            !request.allowPendingDeletes
        ) {
            throw HoglakeException.Validation("pending delete targets require /commit/transaction")
        }
        // Schema changes and receipts removed during recovery replan on
        // separate budgets, so one never spends the other's: PostgreSQL
        // serializes the commit behind its lock and refuses neither. Both
        // private markers prove that the materialized write rolls back. The
        // bound keeps continuous DDL on the table from livelocking a commit.
        var schemaReplans = 0
        var receiptReplans = 0
        while (true) {
            try {
                return doCommit(store, catalog, request, namespaceFence, namespaceFences)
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
    }

    private fun doCommit(
        store: HogliteCatalogStore,
        catalog: String,
        request: CommitRequest,
        namespaceFence: NamespaceFence?,
        namespaceFences: Map<String, NamespaceFence>,
    ): CommitResult {
        if (request.appends.isEmpty() && request.deletes.isEmpty() && request.fileEnds.isNullOrEmpty()) {
            throw HoglakeException.Validation("at least one of appends/deletes must be non-empty")
        }
        if (request.deletes.isNotEmpty() && request.readSnapshot == null) {
            throw HoglakeException.Validation("read_snapshot is required when deletes are present")
        }

        // Merge duplicate (namespace, table) entries preserving order,
        // as the Postgres path does, so one table gets one guard set
        // and one change row per kind.
        var order = LinkedHashMap<String, Touched>()

        fun touch(
            namespace: String,
            table: String,
            expectedUuid: UUID?,
        ): Touched {
            val t = order.getOrPut("$namespace.$table") { Touched(namespace, table) }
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

        // A table whose files this request ends is touched like a delete
        // target: guarded by incarnation and by the unchanged-since-read rule.
        var ends = request.fileEnds.orEmpty()
        for (end in ends) {
            val t = touch(end.namespace, end.table, end.expectedTableUuid)
            t.ends = true
            t.endsAll = end.allFiles
        }

        // Every read this attempt plans against, as ONE read-only
        // transaction (see PlanReads). Resolve identities before consuming
        // conflicts. Conflicts precede live-file validation and claims.
        val plan = PlanReads.read(store, catalog, request, order.values, appends, deletes)
        val meta = plan.meta()
        val dataPathPrefix = meta.dataPath.trimEnd('/') + "/"

        // Compare the original logical request, not its merged statement layout.
        val fingerprintBytes = commitFingerprintDigest(commitFingerprint(request))
        val fingerprint = fingerprintBytes.toHex()
        if (request.idempotencyKey != null) {
            val existing = plan.receipt()
            if (existing != null) {
                return replayedReceipt(store, catalog, request.idempotencyKey, fingerprintBytes, existing)
            }
        }

        val readSnapshot = request.readSnapshot
        if (readSnapshot != null) {
            if (readSnapshot < 0) {
                throw HoglakeException.Validation("read_snapshot must be non-negative, got $readSnapshot")
            }
            if (readSnapshot > meta.head) {
                throw HoglakeException.Validation(
                    "read_snapshot $readSnapshot is ahead of head ${meta.head}",
                )
            }
            if (readSnapshot < meta.earliestSnapshotId) {
                throw HoglakeException.Expired(
                    "read_snapshot $readSnapshot is below the expiry floor " +
                        "(earliest retained snapshot is ${meta.earliestSnapshotId})",
                )
            }
        }

        // Resolve every touched table. A name that misses the live index
        // but has a DROPPED incarnation is the typed 409 — a running
        // writer learns its table went away, with the drop snapshot to
        // line up against its own last commit.
        val resolved = LinkedHashMap<String, HogliteCatalogStore.TableRow>()
        for (t in order.values) {
            if (namespaceFence != null || namespaceFences.isNotEmpty()) {
                val ns = plan.resolveNamespace(t)
                namespaceFence?.check(ns)
                if (namespaceFences.isNotEmpty()) {
                    val expected =
                        namespaceFences[ns.name]
                            ?: namespaceFences.entries.firstOrNull { Identifiers.foldEquals(it.key, ns.name) }?.value
                            ?: throw HoglakeException.Forbidden("access denied")
                    expected.check(ns)
                }
            }
            val row =
                try {
                    plan.table(t)
                } catch (e: HoglakeException.NotFound) {
                    // A failure path (the commit is refused either way):
                    // this probe stays a separate read after the batch. By
                    // fold inside the RESOLVED namespace, naming the stored
                    // names; no namespace resolved, no probe.
                    val ns = plan.resolvedNamespace(t) ?: throw e
                    val dropped =
                        store.queryCatalog(
                            catalog,
                            "SELECT t.dropped_snapshot, v.namespace, v.name FROM tables t " +
                                "JOIN table_versions v ON v.table_id = t.id AND v.end_snapshot = t.dropped_snapshot " +
                                "WHERE v.namespace_id = ? AND v.name = ? COLLATE NOCASE " +
                                "AND t.dropped_snapshot IS NOT NULL " +
                                "ORDER BY t.dropped_snapshot DESC, v.name = ? DESC, v.name LIMIT 1",
                            ns.namespaceId,
                            t.table,
                            t.table,
                        ).firstRow()
                    if (dropped != null) {
                        throw HoglakeException.TableDropped(
                            "table '${dropped[1].asString()}.${dropped[2].asString()}' in catalog '$catalog' was " +
                                "dropped at snapshot ${dropped[0].asLong()}; stop, or recreate it",
                        )
                    }
                    throw e
                }
            val expected = t.expectedUuids.firstOrNull { it != row.tableUuid }
            if (expected != null) {
                throw HoglakeException.TableRecreated(
                    "table '${row.namespace}.${row.name}' no longer has the expected UUID: it was " +
                        "recreated; re-read it before retrying",
                    table = "${row.namespace}.${row.name}",
                    expectedTableUuid = expected,
                    currentTableUuid = row.tableUuid,
                )
            }
            resolved["${t.namespace}.${t.table}"] = row
        }

        // From here on every table is named by its STORED names, and one
        // table named in two spellings is one table, as on PostgreSQL:
        // appends and deletes merge by resolved table id (the first
        // spelling's position, files in request order), and two ends of
        // one table are the existing duplicate refusal. The members of a
        // legacy pair resolve to two ids and stay two tables. The plan's
        // per-table reads are found by table id (PlanReads.keyOf), so the
        // re-keying does not move them.
        fun storedRow(
            namespace: String,
            table: String,
        ) = resolved.getValue("$namespace.$table")
        appends =
            appends.groupBy { storedRow(it.namespace, it.table).tableId }.values.map { group ->
                val row = storedRow(group.first().namespace, group.first().table)
                group.first().copy(
                    namespace = row.namespace,
                    table = row.name,
                    files = group.flatMap { it.files },
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                )
            }
        deletes =
            deletes.groupBy { storedRow(it.namespace, it.table).tableId }.values.map { group ->
                val row = storedRow(group.first().namespace, group.first().table)
                group.first().copy(
                    namespace = row.namespace,
                    table = row.name,
                    files = group.flatMap { it.files },
                    expectedTableUuid = group.firstNotNullOfOrNull { it.expectedTableUuid },
                )
            }
        val endedIds = HashSet<Long>()
        ends =
            ends.map { end ->
                val row = storedRow(end.namespace, end.table)
                if (!endedIds.add(row.tableId)) {
                    throw HoglakeException.Validation("file_ends names ${row.namespace}.${row.name} more than once")
                }
                end.copy(namespace = row.namespace, table = row.name)
            }
        val merged = LinkedHashMap<String, Touched>()
        for ((key, t) in order) {
            val row = resolved.getValue(key)
            val into = merged.getOrPut("${row.namespace}.${row.name}") { Touched(row.namespace, row.name) }
            into.expectedUuids += t.expectedUuids
            into.appends = into.appends || t.appends
            into.deletes = into.deletes || t.deletes
            into.ends = into.ends || t.ends
            into.endsAll = into.endsAll || t.endsAll
        }
        order = merged
        val byStored = LinkedHashMap<String, HogliteCatalogStore.TableRow>()
        for (row in resolved.values) byStored.putIfAbsent("${row.namespace}.${row.name}", row)
        resolved.clear()
        resolved.putAll(byStored)

        // ---- the conflict window (the mixed rule needs the UNION, so
        // pre-flight collects it; the in-tx guards below close the race
        // with content conflicts FIRST so a mixed window answers
        // commit_conflict, never the non-retryable one).
        if (readSnapshot != null) {
            // (table id, is DDL): the window's rows, then the tables a `partitions`
            // end found its own tuples touched in, which are content conflicts.
            val rows =
                plan.conflicts().rows.map { it[0].asLong() to (it[1].asLong() == 1L) } +
                    ends.filter { it.partitions != null }
                        .map { resolved.getValue("${it.namespace}.${it.table}") }
                        .filter { plan.tupleConflict(it) }
                        .map { it.tableId to false }
            if (rows.isNotEmpty()) {
                val nameById = resolved.entries.associate { it.value.tableId to it.key }
                val names = rows.mapNotNull { nameById[it.first] }.distinct().sorted()
                if (rows.all { it.second }) {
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

        // What a partition-based end needs of the live spec, after the
        // conflicts (the cause before the symptom, as in CommitService).
        for (end in ends) {
            val spec = plan.spec(resolved.getValue("${end.namespace}.${end.table}"))
            FileEnds.checkArity(end, spec?.fields?.size)
            if (end.partitions != null) FileEnds.checkEncoding(end, checkNotNull(spec).fields.map { it.transform })
        }

        // The snapshot every definition below (spec, layout) is read at
        // is meta.head, read in the SAME snapshot as every table's fence
        // (tables.schema_version, read with its row above): the plan reads
        // are one transaction. The head must not be older than the fence —
        // DDL landing between a head read and a later fence read would be
        // invisible to planning while the fence already includes it, and
        // the tx would pass with the plan made against the older
        // definitions (an append planned without a just-set object-prefix
        // layout, or against a just-replaced spec). Read in one snapshot,
        // every DDL the fence admits is visible at the plan head, and any
        // DDL after it bumps a schema_version the fence then refuses (a
        // replan). When the reads were separate `/query` calls this took a
        // second meta read after the table reads; in one snapshot that
        // read returns this same row, so it is not repeated.

        // ---- request-side validation (refusals that do not depend on tx state)

        val allPaths = LinkedHashMap<String, String>() // path -> file_kind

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
                )
            }
        }

        val plannedAppends = mutableListOf<PlannedAppend>()
        for (append in appends) {
            val table = resolved.getValue("${append.namespace}.${append.table}")
            val spec = plan.spec(table)
            val liveColumnTypes = plan.columnTypes(table)
            var rows = table.nextRowId
            for (file in append.files) {
                val sanitizedStats =
                    validateFile(file, "${append.namespace}.${append.table}", spec?.fields?.size, liveColumnTypes)
                claimPath(file.path, "data")
                plannedAppends +=
                    PlannedAppend(table, file, rowOffset = rows - table.nextRowId, spec?.specId, sanitizedStats)
                rows =
                    try {
                        Math.addExact(rows, file.recordCount)
                    } catch (e: ArithmeticException) {
                        throw HoglakeException.Validation(
                            "row id overflow appending to ${append.namespace}.${append.table}",
                        )
                    }
            }
        }

        // Blind partitioned appends (CommitService's rule, verbatim):
        // a commit with no read_snapshot whose files carry partition
        // values. WARN + counter always; the 422 once the deployment's
        // flag is on.
        if (readSnapshot == null) {
            val offending =
                appends.filter { a -> a.files.any { it.partitionValues != null } }
                    .map { "${it.namespace}.${it.table}" }.sorted()
            for (qname in offending) {
                com.posthog.hoglake.observability.Metrics.blindPartitionedAppend(
                    catalog,
                    qname.substringBefore('.'),
                    qname.substringAfter('.'),
                )
                if (WARNED_BLIND_PARTITIONED.size >= MAX_WARNED_BLIND_PARTITIONED) {
                    // CommitService's cap: said once, then never again.
                    if (WARNED_BLIND_PARTITIONED_CAPPED.compareAndSet(false, true)) {
                        log.warn {
                            "blind-partitioned append warnings suppressed past " +
                                "$MAX_WARNED_BLIND_PARTITIONED distinct tables"
                        }
                    }
                } else if (WARNED_BLIND_PARTITIONED.add("$catalog:$qname")) {
                    log.warn {
                        "blind partitioned append to $catalog.$qname accepted: $BLIND_PARTITIONED_REFUSAL"
                    }
                }
            }
            if (offending.isNotEmpty() && store.refuseBlindPartitionedAppends) {
                throw HoglakeException.Validation(
                    "${blindPartitionedRefusal(offending)}: $BLIND_PARTITIONED_REFUSAL",
                )
            }
        }

        // DV targets: staged (this commit's appends, by path) or durable
        // (a data_file_id). Staged references must carry dataFileId 0.
        // Staged references resolve by (TABLE, path) — Postgres's
        // (tableId, path) resolution: a DV's target must be a file THIS
        // delete's table is appending, so a cross-table staged reference
        // can never bind another table's file to this table's DV row.
        val stagedIdsByPath =
            plannedAppends.withIndex().groupBy({ it.value.table.tableId to it.value.file.path }) { it.index }
        val plannedDeletes = mutableListOf<PlannedDelete>()
        val seenTargets = mutableSetOf<Long>()
        val seenStaged = mutableSetOf<Pair<Long, String>>()
        for (delete in deletes) {
            val table = resolved.getValue("${delete.namespace}.${delete.table}")
            for (dv in delete.files) {
                claimPath(dv.path, "delete")
                if (dv.deleteCount <= 0) {
                    throw HoglakeException.Validation(
                        "delete_count must be > 0 for data_file_id ${dv.dataFileId} " +
                            "in ${delete.namespace}.${delete.table}, got ${dv.deleteCount}",
                    )
                }
                val staged = dv.dataFilePath
                if (staged != null) {
                    if (dv.fileSizeBytes < 0) {
                        throw HoglakeException.Validation(
                            "negative file_size_bytes for delete of data_file_id ${dv.dataFileId} " +
                                "in ${delete.namespace}.${delete.table}",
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
                        // PostgreSQL checks path protection before ambiguous targets.
                        // Keep every path, but do not select a target.
                        plannedDeletes += PlannedDelete(table, dv, stagedTarget = null, refusal = refusal)
                        continue
                    }
                    val target = targets.single()
                    plannedDeletes += PlannedDelete(table, dv, stagedTarget = target)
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
                            "negative file_size_bytes for delete of data_file_id ${dv.dataFileId} " +
                                "in ${delete.namespace}.${delete.table}",
                        )
                    }
                    plannedDeletes += PlannedDelete(table, dv, stagedTarget = null)
                }
            }
        }

        // The object-prefix layout (CommitService step 4a): on the
        // SANITIZED stats, after the structural checks of appends and
        // DVs alike, before claims. A table without the option skips it.
        // The layout is read at the plan head (with the table's fence);
        // setting it bumps tables.schema_version, so the in-tx schema
        // fence below replans a commit that planned against the option
        // being off.
        val layouts = HashMap<Long, ObjectPrefixLayout?>()

        fun layoutFor(table: HogliteCatalogStore.TableRow): ObjectPrefixLayout? =
            layouts.getOrPut(table.tableId) { plan.layout(table) }

        for (append in appends) {
            val table = resolved.getValue("${append.namespace}.${append.table}")
            val layout = layoutFor(table) ?: continue
            val spec = plan.spec(table)
            val keyIndex = spec?.let { ObjectPrefix.keyIndex(it.fields, layout.fieldId) }
            // The DDL keeps exactly one identity field on the prefix field
            // in every spec while the option is on.
            check(keyIndex != null) {
                "${append.namespace}.${append.table} has the object-prefix layout on '${layout.fieldName}' but " +
                    "its live spec has no single identity field on it"
            }
            val sanitized =
                plannedAppends.filter { it.table.tableId == table.tableId }
                    .map { it.file.copy(columnStats = it.sanitizedStats) }
            // The STORED names: the table root is spelled with them
            // (docs/identifier-case.md, "The commit path"), so a path built
            // from another spelling of the request is refused.
            val violations =
                ObjectPrefixRules.appendViolations(
                    sanitized,
                    layout,
                    keyIndex,
                    table.namespace,
                    table.name,
                    meta.dataPath,
                )
            if (violations.isNotEmpty()) {
                throw ObjectPrefixRules.violation(table.namespace, table.name, meta.dataPath, layout, violations)
            }
        }
        // Namespace containment (CommitService step 4a'), on every
        // registered path, data and DV, after the object-prefix check of
        // the appends. The containment was read with the plan. The guard
        // below refuses a namespace marked since then.
        // The targets' STORED namespace names: containment compares path
        // prefixes as bytes. The plan read the containment of each target
        // with its resolution, and of the paths' literal segments by name.
        val containmentNames =
            containmentNames(
                meta.dataPath,
                resolved.values.map { it.namespace },
                allPaths.keys.toList(),
            )
        val targetsContained =
            resolved.values.map { plan.namespace(it) }.filter { it.containment != null }.map { it.name }
        val contained = (plan.contained() + targetsContained).intersect(containmentNames.toSet())
        containmentRefusal(meta.dataPath, appends, deletes, resolved, contained)?.let { throw it }
        // Deletion vectors on an option-on table live under their TARGET's
        // prefix. Computed here from immutable facts (a staged target's
        // planned values; a durable target's own spec and values), and
        // raised by a guard AFTER every per-target guard in the
        // transaction: CommitService checks DVs after their conflict and
        // liveness checks, so a stale or unknown target still answers
        // with those refusals first.
        val dvViolations = LinkedHashMap<Long, MutableList<String>>()
        for (p in plannedDeletes) {
            if (p.refusal != null) continue
            val layout = layoutFor(p.table) ?: continue
            val raw =
                if (p.stagedTarget != null) {
                    val target = plannedAppends[p.stagedTarget]
                    val keyIndex =
                        plan.spec(p.table)?.let { ObjectPrefix.keyIndex(it.fields, layout.fieldId) }
                    keyIndex?.let { target.file.partitionValues?.getOrNull(it) }
                } else {
                    // A target that is missing or another table's is refused
                    // by the in-tx guards, ahead of this check.
                    val target = plan.durableTarget(p.table, p.registration.dataFileId) ?: continue
                    target.specFields?.let { ObjectPrefix.keyIndex(it, layout.fieldId) }
                        ?.let { target.partitionValues?.getOrNull(it) }
                }
            ObjectPrefixRules.dvViolation(
                p.registration,
                raw,
                layout,
                p.table.namespace,
                p.table.name,
                meta.dataPath,
            )?.let { dvViolations.getOrPut(p.table.tableId) { mutableListOf() } += it }
        }

        // Upload claims: only paths WITH a claim row are gated; an
        // unclaimed path (a direct-to-S3 writer) passes. The claim owner
        // is the commit's OWN idempotency key (that is the wire contract:
        // a writer claims with owner=<key> and commits with
        // idempotency_key=<key>). The decision is pre-flight; the settle
        // lands in the transaction.
        val claimsToSettle = settleDecision(plan.claims(), plan.retainedPaths(), allPaths, request.idempotencyKey)

        // ---- build the transaction

        val tx = HogliteTx()
        val txFences = LinkedHashSet<NamespaceFence>()
        if (namespaceFence != null) txFences += namespaceFence
        txFences += namespaceFences.values
        for (fence in txFences) {
            store.addNamespaceFence(tx, fence)
        }
        // The store retains its outer catalog fence before this receipt guard.
        // A retained publication takes precedence over stale claim or DV state.
        request.idempotencyKey?.let { key ->
            tx.expectZero(
                "SELECT COUNT(*) FROM receipts WHERE idempotency_key = ?",
                key.toString(),
            ) { RECEIPT_CHANGED }
        }

        // 1. Table guards: live + incarnation, inside the transaction.
        for ((qname, t) in resolved) {
            // Incarnation BEFORE liveness: a recreate changes the table
            // id, and a caller holding the old incarnation must get the
            // retryable 409s (re-read), never a bare 404.
            val touched = order.values.first { "${it.namespace}.${it.table}" == qname }
            touched.expectedUuids.firstOrNull()?.let { expected ->
                tx.expectOne(
                    "SELECT COUNT(*) FROM tables WHERE id = ? AND dropped_snapshot IS NULL AND table_uuid = ?",
                    t.tableId,
                    expected.toString(),
                ) {
                    // Classify AFTER the rollback: the read sees the state
                    // that refused us. A live incarnation under the same
                    // name with a DIFFERENT uuid is a recreate (re-read,
                    // retryable); a dropped row with no successor is the
                    // drop ("stop") — Postgres's table_dropped, not the
                    // table_recreated a bare liveness miss would imply.
                    val row =
                        store.queryCatalog(
                            catalog,
                            "SELECT t.dropped_snapshot, " +
                                "(SELECT COUNT(*) FROM tables s JOIN table_versions w " +
                                "ON w.table_id = s.id AND w.end_snapshot IS NULL " +
                                // The RESOLVED namespace (the refused table's
                                // own), then the name by fold within it: a
                                // fold-equal table in a twin namespace is not
                                // this table's successor.
                                "WHERE s.dropped_snapshot IS NULL " +
                                "AND w.namespace_id = (SELECT namespace_id FROM tables WHERE id = ?) " +
                                "AND w.name = ? COLLATE NOCASE " +
                                "AND s.table_uuid <> ?) " +
                                "FROM tables t WHERE t.id = ?",
                            t.tableId,
                            t.name,
                            expected.toString(),
                            t.tableId,
                        ).firstRow()
                    if (row != null && row[0] != null && row[1].asLong() == 0L) {
                        HoglakeException.TableDropped(
                            "table '$qname' in catalog '$catalog' was dropped at snapshot " +
                                "${row[0].asLong()}; stop, or recreate it",
                        )
                    } else {
                        HoglakeException.TableRecreated(
                            "table '$qname' no longer has the expected UUID: it was recreated; " +
                                "re-read it before retrying",
                            table = qname,
                            expectedTableUuid = expected,
                            currentTableUuid = t.tableUuid,
                        )
                    }
                }
            }
            tx.expectOne(
                "SELECT COUNT(*) FROM tables WHERE id = ? AND dropped_snapshot IS NULL",
                t.tableId,
            ) {
                // Classify AFTER the rollback: the failure lambda runs
                // once the transaction is already dead, so this read sees
                // the state that refused us.
                val row =
                    store.queryCatalog(
                        catalog,
                        "SELECT dropped_snapshot FROM tables WHERE id = ?",
                        t.tableId,
                    ).firstRow()
                if (row != null && row[0] != null) {
                    HoglakeException.TableDropped(
                        "table '$qname' in catalog '$catalog' was dropped at snapshot " +
                            "${row[0].asLong()}; stop, or recreate it",
                    )
                } else {
                    HoglakeException.NotFound("table '$qname' in catalog '$catalog'")
                }
            }
        }

        // 2a. The schema fence, PER TOUCHED TABLE: planning (specs,
        // column types, stats validation) ran against the table's schema
        // as resolved; an ALTER that landed since invalidates that
        // planning even when the request carries no read_snapshot (a
        // blind append). Per-table — not the catalog-wide
        // meta.schema_version — so a createTable or an ALTER of an
        // UNRELATED table never replans (or worse, falsely 409s) a blind
        // append in a busy catalog. Failure replans via the commit()
        // wrapper, up to MAX_SCHEMA_REPLANS times.
        for (t in resolved.values) {
            tx.expectScalar(
                t.schemaVersion,
                "SELECT schema_version FROM tables WHERE id = ?",
                t.tableId,
            ) { SCHEMA_CHANGED }
        }

        // 2b. The expiry floor, in-tx: a sweep that advanced the floor
        // past this commit's read snapshot since planning must not let
        // the commit's conflict window silently empty (the change rows
        // are already purged). Same 410 the pre-flight check answers.
        if (readSnapshot != null) {
            tx.expectZero(
                "SELECT COUNT(*) FROM meta WHERE id = 1 AND earliest_snapshot_id > ?",
                readSnapshot,
            ) {
                HoglakeException.Expired(
                    "read_snapshot $readSnapshot is below the expiry floor; reconcile from a full " +
                        "scan at a retained snapshot",
                )
            }
        }

        // 2c. Conflict guards for the race between the pre-flight read
        // and this transaction. CONTENT FIRST: a mixed window must
        // answer the retryable code.
        if (readSnapshot != null) {
            val unchanged = unchangedIds(order, resolved, request)
            if (unchanged.isNotEmpty()) {
                val unchangedJson = store.json.writeValueAsString(unchanged)
                tx.expectZero(
                    "SELECT COUNT(*) FROM changes WHERE snapshot_id > ? AND kind IN $CONTENT_KINDS " +
                        "AND object_id IN (SELECT value FROM json_each(?))",
                    readSnapshot,
                    unchangedJson,
                ) {
                    // Runs after the rollback: name the tables whose content changed.
                    val ids =
                        store.queryCatalog(
                            catalog,
                            "SELECT DISTINCT object_id FROM changes WHERE snapshot_id > ? " +
                                "AND kind IN $CONTENT_KINDS AND object_id IN (SELECT value FROM json_each(?))",
                            readSnapshot,
                            unchangedJson,
                        ).rows.map { it[0].asLong() }.toSet()
                    val names = resolved.filter { it.value.tableId in ids }.keys.sorted()
                    HoglakeException.CommitConflict(
                        "concurrent table change since snapshot $readSnapshot on table(s): " +
                            names.joinToString(", "),
                    )
                }
            }
            // A `partitions` end conflicts on its own tuples only.
            for (end in ends) {
                if (end.partitions == null) continue
                val table = resolved.getValue("${end.namespace}.${end.table}")
                tx.expectZero(
                    tupleConflictSql("?"),
                    *tupleConflictArgs(
                        listOf(table.tableId),
                        store.json.writeValueAsString(FileEnds.tupleJson(end)),
                        readSnapshot,
                    ).toTypedArray(),
                ) {
                    HoglakeException.CommitConflict(
                        "concurrent table change since snapshot $readSnapshot on table(s): " +
                            "${end.namespace}.${end.table}",
                    )
                }
            }
            for ((qname, t) in resolved) {
                tx.expectZero(
                    "SELECT COUNT(*) FROM changes WHERE snapshot_id > ? AND kind IN $DDL_KINDS AND object_id = ?",
                    readSnapshot,
                    t.tableId,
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

        // 2c'. A partition tuple is only comparable under the spec it was
        // written for: a live file under another spec refuses a partition-based end.
        for (end in ends) {
            if (end.partitions == null) continue
            val table = resolved.getValue("${end.namespace}.${end.table}")
            // The scan reads every live file of the table: skipped when the table has only ever
            // had this spec (a spec change bumps the schema fence above, which replans).
            if (plan.singleSpec(table)) continue
            val specId = checkNotNull(plan.spec(table)).specId
            tx.expectZero(
                "SELECT COUNT(*) FROM files WHERE table_id = ? AND end_snapshot IS NULL " +
                    "AND (spec_id IS NULL OR spec_id <> ?)",
                table.tableId,
                specId,
            ) {
                HoglakeException.PartitionSpecMismatch(
                    "table '${end.namespace}.${end.table}' has live files written under a partition spec " +
                        "other than the live one ($specId); partitions cannot address them. " +
                        "Rewrite or compact them first, or end the files with all_files",
                )
            }
        }

        // 2c''. A replacement never re-registers a path the catalog has recorded, live or
        // ended: paths are deterministic, so the bytes of an ended file would be overwritten
        // under snapshots that still read it.
        if (ends.isNotEmpty() && plannedAppends.isNotEmpty()) {
            val pathsJson = store.json.writeValueAsString(plannedAppends.map { it.file.path })
            tx.expectZero(
                "SELECT COUNT(*) FROM files WHERE path IN (SELECT value FROM json_each(?))",
                pathsJson,
            ) {
                val recorded =
                    store.queryCatalog(
                        catalog,
                        "SELECT path FROM files WHERE path IN (SELECT value FROM json_each(?)) LIMIT 1",
                        pathsJson,
                    ).firstRow()?.get(0)?.asString() ?: plannedAppends.first().file.path
                FileEnds.recordedPathRefusal(recorded)
            }
        }

        // 2d. Containment marked since the plan. Postgres reads it under
        // the commit lock that marking also takes. Here the names the
        // plan saw uncontained must still be uncontained. The names it saw
        // contained need no guard: a clear removes refusals and cannot
        // add one. In practice only a foreign segment can trip this
        // guard. The target namespaces hold the commit's tables, so a
        // mark refuses them.
        val uncontained = containmentNames.filter { it !in contained }
        if (uncontained.isNotEmpty()) {
            tx.expectZero(
                "SELECT COUNT(*) FROM namespaces WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL " +
                    "AND name IN (SELECT value FROM json_each(?))",
                store.json.writeValueAsString(uncontained),
            ) {
                // Runs after the rollback: read the containment that
                // refused the commit, and name the path it refuses.
                val now =
                    store.queryCatalog(
                        catalog,
                        "SELECT name FROM namespaces WHERE dropped_snapshot IS NULL " +
                            "AND contained_field IS NOT NULL AND name IN (SELECT value FROM json_each(?))",
                        store.json.writeValueAsString(containmentNames),
                    ).rows.map { it[0].asString() }.toSet()
                // An if, not an Elvis: see HogliteTx.classify.
                val refusal = containmentRefusal(meta.dataPath, appends, deletes, resolved, now)
                if (refusal != null) {
                    refusal
                } else {
                    HoglakeException.CommitConflict(
                        "a namespace this commit names changed containment during the commit; retry",
                    )
                }
            }
        }

        // 3. Removal-queue collision: a path cleanup owns cannot be
        // registered (hoglake's refuseQueuedPaths).
        if (allPaths.isNotEmpty()) {
            tx.expectZero(
                "SELECT COUNT(*) FROM removals WHERE drained_at IS NULL " +
                    "AND path IN (SELECT value FROM json_each(?))",
                store.json.writeValueAsString(allPaths.keys),
            ) {
                HoglakeException.CommitConflict(
                    "a file path in this commit is queued for removal; claim a fresh path and retry",
                )
            }
        }

        // Target resolution follows merged registration order, AFTER
        // executed path protection and BEFORE allocation or mutation.
        // An ambiguous slot keeps its position without choosing an append.
        for (p in plannedDeletes) {
            val dv = p.registration
            val qname = "${p.table.namespace}.${p.table.name}"
            if (p.refusal != null) {
                tx.expectZero("SELECT 1") { p.refusal }
            } else if (p.stagedTarget != null) {
                val target = plannedAppends[p.stagedTarget]
                if (dv.deleteCount > target.file.recordCount) {
                    tx.expectZero("SELECT 1") {
                        HoglakeException.Validation(
                            "delete_count ${dv.deleteCount} exceeds record_count of the staged file " +
                                "${target.file.path} in $qname",
                        )
                    }
                }
            } else {
                val target = dv.dataFileId
                tx.expectOne(
                    "SELECT COUNT(*) FROM files WHERE id = ? AND table_id = ?",
                    target,
                    p.table.tableId,
                ) {
                    HoglakeException.Validation(
                        "delete for $qname targets unknown data_file_id $target",
                    )
                }
                // Target liveness, typed like Postgres's planDeletes:
                // retired AFTER the writer's read is the retryable
                // conflict (compaction landed mid-flight); retired AT OR
                // BEFORE it is the stale-request refusal. Without these a
                // DV can land on a dead compaction input and its deletes
                // never apply to the replacement's rows.
                tx.expectZero(
                    "SELECT COUNT(*) FROM files WHERE id = ? AND end_snapshot IS NOT NULL " +
                        "AND end_snapshot > ?",
                    target,
                    readSnapshot,
                ) {
                    HoglakeException.CommitConflict(
                        "delete for $qname targets data_file_id $target, which was retired after " +
                            "read snapshot $readSnapshot",
                    )
                }
                tx.expectOne(
                    "SELECT COUNT(*) FROM files WHERE id = ? AND end_snapshot IS NULL",
                    target,
                ) {
                    HoglakeException.Validation(
                        "delete for $qname targets data_file_id $target, which was retired at or " +
                            "before read snapshot $readSnapshot",
                    )
                }
                // The target appeared after the read: the vector was
                // planned without it. Retryable.
                tx.expectZero(
                    "SELECT COUNT(*) FROM files WHERE id = ? AND begin_snapshot > ?",
                    target,
                    readSnapshot!!,
                ) {
                    HoglakeException.CommitConflict(
                        "delete for $qname targets data_file_id $target created after read snapshot $readSnapshot",
                    )
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM files WHERE id = ? AND record_count < ?",
                    target,
                    dv.deleteCount,
                ) {
                    HoglakeException.Validation(
                        "delete_count ${dv.deleteCount} exceeds record_count of data_file_id $target in $qname",
                    )
                }
                // Staleness before monotonicity: a vector registered
                // after the read was not seen by this writer.
                tx.expectZero(
                    "SELECT COUNT(*) FROM dvs WHERE data_file_id = ? AND begin_snapshot > ?",
                    target,
                    readSnapshot,
                ) {
                    HoglakeException.CommitConflict(
                        "deletion vector for data_file_id $target in $qname was superseded after " +
                            "read snapshot $readSnapshot",
                    )
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM dvs d WHERE d.data_file_id = ? AND d.delete_count > ? " +
                        "AND d.epoch = (SELECT MAX(d2.epoch) FROM dvs d2 WHERE d2.data_file_id = d.data_file_id)",
                    target,
                    dv.deleteCount,
                ) {
                    HoglakeException.Validation(
                        "delete_count ${dv.deleteCount} for data_file_id $target in $qname shrinks the " +
                            "live deletion vector — vectors only grow",
                    )
                }
            }
        }

        // The DV object-prefix refusal, after every per-target guard
        // above (CommitService throws it after its planDeletes loop, for
        // the first table with violations).
        dvViolations.entries.firstOrNull()?.let { (tableId, violations) ->
            val table = resolved.values.first { it.tableId == tableId }
            val layout = layouts.getValue(tableId)!!
            tx.expectZero("SELECT ?", violations.size.toLong()) {
                ObjectPrefixRules.violation(table.namespace, table.name, meta.dataPath, layout, violations)
            }
        }

        // 4. Allocate: the snapshot (and its row, which the change rows of
        // step 8 reference), then the file ids this commit needs (data
        // files first, then DVs — the shared allocator's order).
        tx.allocateCommitSnapshot()
        tx.insertSnapshotRow(request.author, request.message)
        val totalFiles = plannedAppends.size + plannedDeletes.size
        if (totalFiles > 0) {
            tx.affectOne(
                "UPDATE meta SET next_file_id = next_file_id + $totalFiles WHERE id = 1",
            ) { HoglakeException.NotFound("catalog '$catalog'") }
        }

        fun allocatedId(offset: Int): String = "(SELECT next_file_id - $totalFiles + $offset FROM meta WHERE id = 1)"

        // 4b. End the files, BEFORE this commit's own file rows exist, and
        // never one that began in this snapshot. The totals, the DVs and the
        // files read the same live set, so the order is totals, DVs, files.
        // Nothing is queued for removal: ended rows follow retention,
        // expiry and cleanup, as truncate's do.
        val endedCountAt = ArrayList<Int>()
        for (end in ends) {
            val table = resolved.getValue("${end.namespace}.${end.table}")
            val byTuple =
                if (end.partitions != null) " AND f.partition_values_json IN (SELECT value FROM json_each(?))" else ""
            val live = "f.table_id = ? AND f.end_snapshot IS NULL AND f.begin_snapshot < ${HogliteSchema.HEAD_SQL}"
            val match = live + byTuple
            val matchArgs: Array<Any?> =
                if (end.partitions != null) {
                    arrayOf(table.tableId, store.json.writeValueAsString(FileEnds.tupleJson(end)))
                } else {
                    arrayOf(table.tableId)
                }
            endedCountAt += tx.add("SELECT COUNT(*) FROM files f WHERE $match", *matchArgs)
            val ended = "FROM files f WHERE $match"
            tx.add(
                "UPDATE table_totals SET " +
                    "record_count = record_count - (SELECT COALESCE(SUM(f.record_count), 0) $ended), " +
                    "file_count = file_count - (SELECT COUNT(*) $ended), " +
                    "file_size_bytes = file_size_bytes - (SELECT COALESCE(SUM(f.file_size_bytes), 0) $ended) " +
                    "WHERE table_id = ?",
                *matchArgs,
                *matchArgs,
                *matchArgs,
                table.tableId,
            )
            tx.add(
                "UPDATE dvs SET end_snapshot = ${HogliteSchema.HEAD_SQL} WHERE end_snapshot IS NULL " +
                    "AND data_file_id IN (SELECT f.id FROM files f WHERE $match)",
                *matchArgs,
            )
            tx.add(
                "UPDATE files SET end_snapshot = ${HogliteSchema.HEAD_SQL} WHERE id IN " +
                    "(SELECT f.id FROM files f WHERE $match)",
                *matchArgs,
            )
        }

        // 5. Appends: file rows with server-assigned row lineage.
        val appendedIdByIndex = mutableMapOf<Int, String>()
        plannedAppends.forEachIndexed { i, p ->
            val idSql = allocatedId(i)
            appendedIdByIndex[i] = idSql
            val statsJson = p.sanitizedStats?.let { store.json.writeValueAsString(it) }
            tx.add(
                "INSERT INTO files(id, table_id, path, record_count, file_size_bytes, footer_size, " +
                    "row_id_start, spec_id, partition_values_json, stats_state, stats_json, " +
                    "split_offsets_json, begin_snapshot) " +
                    "VALUES ($idSql, ?, ?, ?, ?, ?, " +
                    "(SELECT next_row_id FROM tables WHERE id = ?) + ${p.rowOffset}, ?, ?, ?, ?, ?, " +
                    "${HogliteSchema.HEAD_SQL})",
                p.table.tableId,
                p.file.path,
                p.file.recordCount,
                p.file.fileSizeBytes,
                p.file.footerSize,
                p.table.tableId,
                p.specId,
                p.file.partitionValues?.let { store.json.writeValueAsString(it) },
                if (p.sanitizedStats == null) "pending" else "provided",
                statsJson,
                p.file.splitOffsets?.let { offs -> store.json.writeValueAsString(offs) },
            )
        }
        // Row lineage advances once per appended table.
        for (append in appends) {
            val table = resolved.getValue("${append.namespace}.${append.table}")
            val rows = append.files.sumOf { it.recordCount }
            addAppendTotals(tx, table.tableId, "${append.namespace}.${append.table}", rows, append.files)
        }

        // 6. Deletes: history-preserving epoch writes. The live-epoch
        // invariant is a POSTCONDITION of each durable supersession.
        plannedDeletes.forEachIndexed { i, p ->
            if (p.refusal != null) return@forEachIndexed
            val idSql = allocatedId(plannedAppends.size + i)
            val dv = p.registration
            val qname = "${p.table.namespace}.${p.table.name}"
            if (p.stagedTarget != null) {
                tx.add(
                    "INSERT INTO dvs(data_file_id, table_id, delete_file_id, path, delete_count, " +
                        "file_size_bytes, begin_snapshot, epoch) " +
                        "VALUES (${appendedIdByIndex.getValue(p.stagedTarget)}, ?, $idSql, ?, ?, ?, " +
                        "${HogliteSchema.HEAD_SQL}, 1)",
                    p.table.tableId,
                    dv.path,
                    dv.deleteCount,
                    dv.fileSizeBytes,
                )
            } else {
                val target = dv.dataFileId
                // Supersession ends the live predecessor atomically
                // (Postgres's ended_dvs): exactly one DV per data file is
                // live at any head, which compaction's candidate join and
                // its GUARD 5, expiry's purge, and storage accounting all
                // assume. The UPDATE runs BEFORE the insert so the new
                // epoch stays live.
                tx.add(
                    "UPDATE dvs SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                        "WHERE data_file_id = ? AND end_snapshot IS NULL",
                    target,
                )
                tx.add(
                    "INSERT INTO dvs(data_file_id, table_id, delete_file_id, path, delete_count, " +
                        "file_size_bytes, begin_snapshot, epoch) " +
                        "SELECT f.id, f.table_id, $idSql, ?, ?, ?, ${HogliteSchema.HEAD_SQL}, " +
                        "COALESCE((SELECT MAX(d.epoch) FROM dvs d WHERE d.data_file_id = f.id), 0) + 1 " +
                        "FROM files f WHERE f.id = ?",
                    dv.path,
                    dv.deleteCount,
                    dv.fileSizeBytes,
                    target,
                )
                // The invariant, asserted: after supersession exactly one
                // live epoch remains for this file.
                tx.expectScalar(
                    1,
                    "SELECT COUNT(*) FROM dvs WHERE data_file_id = ? AND end_snapshot IS NULL",
                    target,
                ) {
                    HoglakeException.CommitConflict(
                        "deletion vector supersession for data_file_id $target in $qname violated " +
                            "the one-live-epoch invariant (a store bug; rolled back cleanly)",
                    )
                }
            }
        }

        // 7. Upload claim settlement (the decision was pre-flight).
        // The settle re-asserts the FULL claim predicate — active AND
        // ours — so an abandonment or a fence that landed between
        // pre-flight and this transaction stops the publication rather
        // than being overwritten back to registered.
        for (claimId in claimsToSettle) {
            tx.affectOne(
                "UPDATE uploads SET state = 'registered' WHERE upload_id = ? AND state = 'active' AND owner = ?",
                claimId,
                request.idempotencyKey?.toString(),
            ) {
                HoglakeException.CommitConflict(
                    "upload is fenced, already registered, or belongs to another operation",
                )
            }
        }

        // 8. Typed change rows (their snapshot row went in at step 4), the
        // receipt, then its ended count (which references it), readback.
        for (t in order.values) {
            val table = resolved.getValue("${t.namespace}.${t.table}")
            if (t.appends) {
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_inserted_into', ?)",
                    table.tableId,
                )
            }
            if (t.deletes || t.ends) {
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_deleted_from', ?)",
                    table.tableId,
                )
            }
            if (t.ends) {
                // Only for a table whose files this commit really ended (step 4b ran first).
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "SELECT ${HogliteSchema.HEAD_SQL}, 'table_replaced', ? WHERE EXISTS " +
                        "(SELECT 1 FROM files WHERE table_id = ? AND end_snapshot = ${HogliteSchema.HEAD_SQL})",
                    table.tableId,
                    table.tableId,
                )
            }
        }
        if (request.idempotencyKey != null) {
            tx.add(
                "INSERT INTO receipts(idempotency_key, fingerprint, snapshot_id, schema_version, created_at) " +
                    "VALUES (?, ?, ${HogliteSchema.HEAD_SQL}, (SELECT schema_version FROM meta WHERE id = 1), ?)",
                request.idempotencyKey.toString(),
                fingerprint,
                HogliteSchema.now(),
            )
        }
        if (request.idempotencyKey != null && ends.isNotEmpty()) {
            tx.add(HogliteSchema.RECEIPT_ENDED_DDL)
            tx.add(
                "INSERT INTO receipt_ended(idempotency_key, ended_files) VALUES " +
                    "(?, (SELECT COUNT(*) FROM files WHERE end_snapshot = ${HogliteSchema.HEAD_SQL}))",
                request.idempotencyKey.toString(),
            )
        }
        val readback = tx.add(HogliteSql.READBACK_COMMIT)

        // Only a new materialization mints an identity. Exact transport retries
        // reuse this txid, fingerprint, statement layout, arguments and timestamps.
        val txid = "ch:$catalog:${UUID.randomUUID()}"
        // An API caller's retry is a new transaction: under the same
        // idempotency_key it replays the receipt, so an unknown outcome
        // invites it; without a key it registers the files again (duplicate
        // paths are legal), so the 503 carries no Retry-After (#682).
        val replay = if (request.idempotencyKey == null) WriteReplay.KEYLESS_COMMIT else WriteReplay.CONVERGES
        val results =
            try {
                store.runTx(catalog, txid, fingerprint, tx, replay = replay)
            } catch (e: HoglakeException.CommitConflict) {
                if (e !== RECEIPT_CHANGED) throw e
                val key = checkNotNull(request.idempotencyKey)
                // This lookup stays inside the original catalogOperation binding.
                val existing =
                    store.queryCatalog(
                        catalog,
                        "SELECT fingerprint, snapshot_id, schema_version FROM receipts WHERE idempotency_key = ?",
                        key.toString(),
                    ).firstRow()
                if (existing != null) return replayedReceipt(store, catalog, key, fingerprintBytes, existing)
                // Cleanup removed the receipt. Only the receipt budget permits a replan.
                throw e
            }
        try {
            val result = results[readback]
            check(result.cols.size == 2 && result.rows.size == 1) { "invalid commit readback shape" }
            val row = result.rows.single()
            check(row.size == 2 && row.all { it is Int || it is Long }) { "invalid commit readback integers" }
            val ended =
                if (endedCountAt.isEmpty()) null else endedCountAt.sumOf { results[it].firstRow()!![0].asLong() }
            return CommitResult(snapshotId = row[0].asLong(), schemaVersion = row[1].asLong(), endedFiles = ended)
        } catch (e: Exception) {
            // The transaction answered, so it applied; what a retry does is
            // the same question as above.
            throw HoglakeException.CommitOutcomeUnknown(txid, "invalid commit readback: ${e.message}", replay)
        }
    }

    /** The data files a replacement ended under [key]; null when it recorded none, or the tenant has no such table. */
    private fun endedFilesOf(
        store: HogliteCatalogStore,
        catalog: String,
        key: UUID,
    ): Long? {
        val exists =
            store.queryCatalog(
                catalog,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'receipt_ended'",
            ).firstRow()!![0].asLong() > 0
        if (!exists) return null
        return store.queryCatalog(
            catalog,
            "SELECT ended_files FROM receipt_ended WHERE idempotency_key = ?",
            key.toString(),
        ).firstRow()?.get(0)?.asLong()
    }

    private fun replayedReceipt(
        store: HogliteCatalogStore,
        catalog: String,
        key: UUID,
        fingerprint: ByteArray,
        row: List<Any?>,
    ): CommitResult {
        val stored = row.getOrNull(0) as? String
        val valid =
            stored != null && stored.length == COMMIT_FINGERPRINT_LENGTH * 2 &&
                stored.all { it in '0'..'9' || it in 'a'..'f' || it in 'A'..'F' }
        if (!valid || row.size != 3 || row.drop(1).any { it !is Int && it !is Long }) {
            throw HoglakeException.Validation("idempotency_key $key has an invalid stored receipt")
        }
        val digest = checkNotNull(stored).chunked(2).map { it.toInt(16).toByte() }.toByteArray()
        if (digest[0] == COMMIT_FINGERPRINT_VERSION) {
            if (!digest.contentEquals(fingerprint)) {
                throw HoglakeException.Validation("idempotency_key $key was already used with a different payload")
            }
        } else {
            Metrics.commitReceiptUnknownDigestVersion(catalog)
        }
        return CommitResult(row[1].asLong(), row[2].asLong(), endedFilesOf(store, catalog, key))
    }

    /** The durable publication receipt, as GET /commit/receipts/{operation} serves it. */
    fun receipt(
        store: HogliteCatalogStore,
        catalog: String,
        operation: UUID,
    ): CommitResult {
        store.meta(catalog)
        val row =
            store.queryCatalog(
                catalog,
                "SELECT snapshot_id, schema_version FROM receipts WHERE idempotency_key = ?",
                operation.toString(),
            ).firstRow()
                ?: throw HoglakeException.NotFound(
                    "no commit receipt for operation $operation in catalog '$catalog'",
                )
        return CommitResult(
            snapshotId = row[0].asLong(),
            schemaVersion = row[1].asLong(),
            endedFiles = endedFilesOf(store, catalog, operation),
        )
    }

    // ---- internals ----------------------------------------------------------

    private class Touched(
        val namespace: String,
        val table: String,
    ) {
        val expectedUuids = linkedSetOf<UUID>()
        var appends: Boolean = false
        var deletes: Boolean = false
        var ends: Boolean = false

        /** An `all_files` end: guarded table-wide, like a delete target. */
        var endsAll: Boolean = false
    }

    /** One append planned against its table, with the running row offset within the commit. */
    private class PlannedAppend(
        val table: HogliteCatalogStore.TableRow,
        val file: FileRegistration,
        val rowOffset: Long,
        val specId: Long?,
        val sanitizedStats: List<ColumnStats>?,
    )

    private class PlannedDelete(
        val table: HogliteCatalogStore.TableRow,
        val registration: DeleteFileRegistration,
        /** Exact-one append index, or null for a durable or unresolved target. */
        val stagedTarget: Int?,
        /** An ambiguous staged target refuses at this slot, never by selecting an append. */
        val refusal: HoglakeException.Validation? = null,
    )

    /** A durable DV target's own spec fields and partition values, as the prefix check reads them. */
    private class DurableTarget(
        val specFields: List<PartitionFieldDef>?,
        val partitionValues: List<String?>?,
    )

    /**
     * Every read one commit attempt plans against, sent as ONE read-only
     * hoglite transaction ([HogliteCatalogStore.readCatalog]) on the
     * operation's bound incarnation.
     *
     * They used to be separate `/query` calls: 8 for an unkeyed append to
     * one table, 10 with an idempotency key and a read_snapshot. hoglite
     * parks each read until its snapshot is durable, and a parked read
     * holds one of the tenant's reader slots while it waits, so under
     * concurrent writers a commit's own reads queued behind each other's
     * parks. One transaction takes one slot and parks once.
     *
     * One snapshot is also the basis the separate reads approximated. The
     * meta row, the receipt, every table row (with its schema_version
     * fence), the definitions at the plan head, the claims and the
     * conflict window are one moment. The plan head is that snapshot's
     * meta.head, so every DDL the fence admits is visible to planning.
     *
     * Table ids are unknown while the statements are built, so a per-table
     * read names its table by [LIVE_TABLE_ID_SQL] (the live resolution
     * [table] decodes, as a subquery) and the plan head by
     * [HogliteSchema.HEAD_SQL]. Both evaluate inside the same snapshot as
     * the table and meta rows, so they are the id and head read back.
     *
     * Not batched, because they only run once the commit is refused: the
     * dropped-incarnation probe after a table miss and the post-rollback
     * classifiers of the guards.
     */
    private class PlanReads private constructor(
        private val store: HogliteCatalogStore,
        private val catalog: String,
    ) {
        private val statements = mutableListOf<HogliteStatement>()
        private lateinit var results: List<HogliteQueryResult>

        private var metaAt = -1
        private var receiptAt: Int? = null
        private val namespaceAt = HashMap<String, Int>()
        private val namespaceRows = HashMap<String, NamespaceInfo>()
        private val namespaceById = HashMap<Long, NamespaceInfo>()
        private val keysOf = HashMap<Long, MutableList<String>>()
        private val tableAt = HashMap<String, Int>()
        private val specAt = HashMap<String, Int>()
        private val columnTypesAt = HashMap<String, Int>()
        private val layoutAt = HashMap<String, Int>()
        private val singleSpecAt = HashMap<String, Int>()
        private val tupleConflictAt = HashMap<String, Int>()
        private var claimsAt: Int? = null
        private var retainedAt: Int? = null
        private var conflictsAt: Int? = null
        private var durableAt: Int? = null
        private var containedAt = -1

        private fun add(
            sql: String,
            args: List<Any?>,
        ): Int {
            statements += HogliteStatement(sql, args)
            return statements.size - 1
        }

        /** The catalog's meta row; a missing one is the missing catalog, as [HogliteCatalogStore.meta]. */
        fun meta(): HogliteCatalogStore.MetaRow = store.metaRow(catalog, results[metaAt])

        /** (fingerprint, snapshot_id, schema_version) of the request's key, or null. */
        fun receipt(): List<Any?>? = results[checkNotNull(receiptAt)].firstRow()

        /**
         * [HogliteCatalogStore.liveTable]'s answer and refusals for [t],
         * both names resolved by fold ([NameResolution]). The per-table
         * statements read the FIRST fold-equal candidate, which is the
         * resolved one whenever this returns; an ambiguous name throws
         * here, before any of them is read.
         */
        fun resolveNamespace(t: Touched): NamespaceInfo {
            val key = key(t.namespace, t.table)
            return namespaceRows.getOrPut(key) {
                store.resolveNamespace(t.namespace, results[namespaceAt.getValue(key)].rows)
                    ?: throw HoglakeException.NotFound("namespace '${t.namespace}' in catalog '$catalog'")
            }
        }

        fun table(t: Touched): HogliteCatalogStore.TableRow {
            val key = key(t.namespace, t.table)
            val ns = resolveNamespace(t)
            val row =
                store.resolveTable(ns.name, t.table, results[tableAt.getValue(key)].rows)
                    ?: throw HoglakeException.NotFound("table '${t.namespace}.${t.table}' in catalog '$catalog'")
            val table = store.tableRowOf(row)
            keysOf.getOrPut(table.tableId) { mutableListOf() } += key
            namespaceById[table.tableId] = ns
            return table
        }

        /** The namespace [table] resolved [t]'s namespace to, or null when it did not resolve. */
        fun resolvedNamespace(t: Touched): NamespaceInfo? = namespaceRows[key(t.namespace, t.table)]

        /** The resolved live namespace of [table], once [table] resolved it. */
        fun namespace(table: HogliteCatalogStore.TableRow): NamespaceInfo = namespaceById.getValue(table.tableId)

        /**
         * [table]'s statement in [map]: under the first request spelling
         * that planned one. Every spelling of one table read the same row
         * (the first fold-equal candidate), so any of them answers.
         */
        private fun <T> at(
            map: Map<String, T>,
            table: HogliteCatalogStore.TableRow,
        ): T = keysOf.getValue(table.tableId).firstNotNullOf { map[it] }

        /** Whether [table] has only ever had one partition spec, begun with the table. */
        fun singleSpec(table: HogliteCatalogStore.TableRow): Boolean =
            results[at(singleSpecAt, table)].firstRow()!![0].asLong() == 1L

        /** Whether another commit touched the tuples a `partitions` end of [table] targets since the read. */
        fun tupleConflict(table: HogliteCatalogStore.TableRow): Boolean =
            results[at(tupleConflictAt, table)].firstRow()!![0].asLong() > 0L

        /** The live partition spec at the plan head of an appended table ([HogliteCatalogStore.specAt]). */
        fun spec(table: HogliteCatalogStore.TableRow): PartitionSpec? =
            results[at(specAt, table)].firstRow()?.let { r ->
                PartitionSpec(r[0].asLong(), store.json.readValue<List<PartitionFieldDef>>(r[1].asString()))
            }

        /** The live field_id -> type map stats validation checks against (every node, containers included). */
        fun columnTypes(table: HogliteCatalogStore.TableRow): Map<Long, ColType> =
            results[at(columnTypesAt, table)].rows
                .associate { it[0].asLong() to ColType.fromWire(it[1].asString()) }

        /**
         * The table's object-prefix layout at the plan head, or null when
         * the option is off: CommitService.layoutOf over `table_layouts`
         * and the live top-level columns. A layout row whose column is not
         * a live top-level column of an allowed type is a broken invariant
         * (the DDL refuses dropping, renaming, or promoting the field out
         * of the allowed set): a 500, never a commit that silently skips
         * the check.
         */
        fun layout(table: HogliteCatalogStore.TableRow): ObjectPrefixLayout? {
            val row = results[at(layoutAt, table)].firstRow() ?: return null
            val fieldId = row[0].asLong()
            val name = row[1] as? String
            val type = (row[2] as? String)?.let { ColType.fromWire(it) }
            check(name != null && type != null && type in ObjectPrefix.ALLOWED_TYPES) {
                "object-prefix field_id $fieldId of table_id=${table.tableId} is not a live column of an allowed " +
                    "type (name=$name, type=${type?.wire})"
            }
            return ObjectPrefixLayout(fieldId, name, type)
        }

        /**
         * The live contained namespaces among the names the commit may
         * reach. A superset of [containmentNames]: the caller intersects
         * it with that exact set.
         */
        fun contained(): Set<String> = results[containedAt].rows.map { it[0].asString() }.toSet()

        /** The upload rows of the commit's paths. */
        fun claims(): List<List<Any?>> = claimsAt?.let { results[it].rows } ?: emptyList()

        /** (path, kind) still held by a file or DV row, for every claimed path. */
        fun retainedPaths(): Set<Pair<String, String>> = retainedAt?.let { retainedPathSet(results[it]) } ?: emptySet()

        /** (object_id, is_ddl) of the changes in the conflict window since read_snapshot. */
        fun conflicts(): HogliteQueryResult = results[checkNotNull(conflictsAt)]

        /**
         * [dataFileId]'s spec (its OWN, retired or not — expiry keeps every
         * spec a file can name) and partition values, or null when it is
         * not a file of [table] (the transaction's guards refuse that
         * first). Both are immutable for a file id, so a pre-flight read is
         * exact.
         */
        fun durableTarget(
            table: HogliteCatalogStore.TableRow,
            dataFileId: Long,
        ): DurableTarget? {
            val row =
                results[checkNotNull(durableAt)].rows.firstOrNull {
                    it[0].asLong() == dataFileId && it[1].asLong() == table.tableId
                } ?: return null
            return DurableTarget(
                specFields = (row[3] as? String)?.let { store.json.readValue<List<PartitionFieldDef>>(it) },
                partitionValues = (row[2] as? String)?.let { store.json.readValue<List<String?>>(it) },
            )
        }

        companion object {
            private fun key(
                namespace: String,
                table: String,
            ) = "$namespace.$table"

            fun read(
                store: HogliteCatalogStore,
                catalog: String,
                request: CommitRequest,
                touched: Collection<Touched>,
                appends: List<TableAppend>,
                deletes: List<TableDeletes>,
            ): PlanReads {
                val p = PlanReads(store, catalog)
                p.metaAt = p.add(store.metaSql, emptyList())
                request.idempotencyKey?.let {
                    p.receiptAt =
                        p.add(
                            "SELECT fingerprint, snapshot_id, schema_version FROM receipts WHERE idempotency_key = ?",
                            listOf(it.toString()),
                        )
                }
                val head = HogliteSchema.HEAD_SQL
                for (t in touched) {
                    val key = key(t.namespace, t.table)
                    val id = HogliteNames.tableArgs(t.namespace, t.table)
                    p.namespaceAt[key] =
                        p.add(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(t.namespace))
                    p.tableAt[key] =
                        p.add(
                            "SELECT ${HogliteCatalogStore.TABLE_ROW_COLUMNS} FROM tables t " +
                                "JOIN table_versions v ON v.table_id = t.id AND v.end_snapshot IS NULL " +
                                "WHERE t.namespace = ${HogliteNames.LIVE_NAMESPACE_NAME_FIRST} " +
                                "AND t.name = ? COLLATE NOCASE AND t.dropped_snapshot IS NULL " +
                                "ORDER BY t.name = ? DESC, t.name LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                            id,
                        )
                    if (t.ends &&
                        request.fileEnds.orEmpty().any {
                            it.namespace == t.namespace && it.table == t.table && it.partitions != null
                        }
                    ) {
                        // Whether the table has only ever had its one live spec, begun with it.
                        p.singleSpecAt[key] =
                            p.add(
                                "SELECT CASE WHEN COUNT(*) = 1 AND MAX(s.begin_snapshot) <= " +
                                    "(SELECT created_snapshot FROM tables WHERE id = $LIVE_TABLE_ID_SQL) " +
                                    "THEN 1 ELSE 0 END FROM partition_specs s WHERE s.table_id = $LIVE_TABLE_ID_SQL",
                                id + id,
                            )
                    }
                    if (t.appends || t.ends) {
                        p.specAt[key] =
                            p.add(
                                "SELECT spec_id, fields_json FROM partition_specs " +
                                    "WHERE table_id = $LIVE_TABLE_ID_SQL " +
                                    "AND begin_snapshot <= $head AND (end_snapshot IS NULL OR end_snapshot > $head) " +
                                    "ORDER BY spec_id DESC LIMIT 1",
                                id,
                            )
                    }
                    if (t.appends) {
                        p.columnTypesAt[key] =
                            p.add(
                                "SELECT field_id, type FROM columns WHERE table_id = $LIVE_TABLE_ID_SQL " +
                                    "AND end_snapshot IS NULL",
                                id,
                            )
                    }
                    // The layout field and its live top-level column, at the plan head.
                    p.layoutAt[key] =
                        p.add(
                            "SELECT l.object_prefix_field_id, c.name, c.type FROM table_layouts l " +
                                "LEFT JOIN columns c ON c.table_id = l.table_id " +
                                "AND c.field_id = l.object_prefix_field_id AND c.parent_field_id IS NULL " +
                                "AND c.begin_snapshot <= $head " +
                                "AND (c.end_snapshot IS NULL OR c.end_snapshot > $head) " +
                                "WHERE l.table_id = $LIVE_TABLE_ID_SQL " +
                                "AND l.begin_snapshot <= $head " +
                                "AND (l.end_snapshot IS NULL OR l.end_snapshot > $head) " +
                                "ORDER BY c.ordinal",
                            id,
                        )
                }

                val paths = LinkedHashSet<String>()
                appends.forEach { a -> a.files.forEach { paths += it.path } }
                deletes.forEach { d -> d.files.forEach { paths += it.path } }
                // The data_path is in the meta row of this same batch, so
                // the exact names are unknown here. Every split of a path
                // at a `/` is a candidate data_path, and the names under
                // all of them are a superset of the exact names.
                val candidates =
                    touched.map { it.namespace } +
                        paths.flatMap { path ->
                            path.indices.filter { path[it] == '/' }
                                .flatMap { Containment.segments(path.substring(0, it), path) }
                        }
                p.containedAt =
                    p.add(
                        "SELECT name FROM namespaces WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL " +
                            "AND name IN (SELECT value FROM json_each(?))",
                        listOf(store.json.writeValueAsString(candidates.distinct())),
                    )
                if (paths.isNotEmpty()) {
                    val inList = "SELECT value FROM json_each(?)"
                    val pathJson = store.json.writeValueAsString(paths)
                    p.claimsAt = p.add(CLAIMS_SQL + "WHERE path IN ($inList)", listOf(pathJson))
                    // Only claimed paths are ever looked up in this set, so
                    // the read is limited to them: a commit without claims
                    // probes no file or DV row.
                    val claimed = "SELECT path FROM uploads WHERE path IN ($inList)"
                    p.retainedAt =
                        p.add(
                            "SELECT path, 0 FROM files WHERE path IN ($claimed) " +
                                "UNION SELECT path, 1 FROM dvs WHERE path IN ($claimed)",
                            listOf(pathJson, pathJson),
                        )
                }

                val readSnapshot = request.readSnapshot
                if (readSnapshot != null) {
                    // The window covers every touched table for DDL; the
                    // content arm (an empty IN-list is not SQL) only the
                    // unchanged delete targets.
                    val all = touched.toList()
                    val unchanged =
                        all.filter { it.endsAll || (request.requireUnchangedTables && it.deletes) }
                    val contentArm =
                        if (unchanged.isEmpty()) {
                            ""
                        } else {
                            " OR (kind IN $CONTENT_KINDS AND object_id IN ($LIVE_TABLE_IDS_SQL))"
                        }
                    p.conflictsAt =
                        p.add(
                            "SELECT DISTINCT object_id, CASE WHEN kind IN $DDL_KINDS THEN 1 ELSE 0 END FROM changes " +
                                "WHERE snapshot_id > ? " +
                                "AND object_id IN ($LIVE_TABLE_IDS_SQL) " +
                                "AND (kind IN $DDL_KINDS$contentArm)",
                            buildList {
                                add(readSnapshot)
                                add(store.json.writeValueAsString(all.map { listOf(it.namespace, it.table) }))
                                if (unchanged.isNotEmpty()) {
                                    add(store.json.writeValueAsString(unchanged.map { listOf(it.namespace, it.table) }))
                                }
                            },
                        )
                }

                // A `partitions` end conflicts only on its own tuples: statements
                // answered in the same snapshot as the window above.
                if (readSnapshot != null) {
                    for (end in request.fileEnds.orEmpty()) {
                        if (end.partitions == null) continue
                        val id = HogliteNames.tableArgs(end.namespace, end.table)
                        p.tupleConflictAt[key(end.namespace, end.table)] =
                            p.add(
                                tupleConflictSql(LIVE_TABLE_ID_SQL),
                                tupleConflictArgs(
                                    id,
                                    store.json.writeValueAsString(FileEnds.tupleJson(end)),
                                    readSnapshot,
                                ),
                            )
                    }
                }

                // Durable DV targets, for the object-prefix check on layout
                // tables; by primary key, filtered to the DV's table in Kotlin.
                val targets =
                    deletes.flatMap { d -> d.files.filter { it.dataFilePath == null && it.dataFileId > 0 } }
                        .map { it.dataFileId }.distinct()
                if (targets.isNotEmpty()) {
                    p.durableAt =
                        p.add(
                            "SELECT f.id, f.table_id, f.partition_values_json, s.fields_json FROM files f " +
                                "LEFT JOIN partition_specs s ON s.table_id = f.table_id AND s.spec_id = f.spec_id " +
                                "WHERE f.id IN (SELECT value FROM json_each(?))",
                            listOf(store.json.writeValueAsString(targets)),
                        )
                }

                p.results = store.readCatalog(catalog, p.statements)
                return p
            }
        }
    }

    /**
     * The count of commits' traces on the tuples of a `partitions` end since a read snapshot: a data
     * file of the table in one of them that began or ended, or a deletion vector registered against
     * one, outside compaction snapshots (which rewrite files and no rows). [tableExpr] names the
     * table; its `?`s are bound first by [tupleConflictArgs].
     */
    private fun tupleConflictSql(tableExpr: String): String {
        fun compactedAt(column: String) =
            "EXISTS (SELECT 1 FROM changes c WHERE c.snapshot_id = $column " +
                "AND c.kind = 'table_compacted' AND c.object_id = f.table_id)"
        val tuples = "f.partition_values_json IN (SELECT value FROM json_each(?))"
        return "SELECT (SELECT COUNT(*) FROM files f WHERE f.table_id = $tableExpr AND $tuples " +
            "AND ((f.begin_snapshot > ? AND NOT ${compactedAt("f.begin_snapshot")}) " +
            "OR (f.end_snapshot > ? AND NOT ${compactedAt("f.end_snapshot")}))) + " +
            "(SELECT COUNT(*) FROM dvs d JOIN files f ON f.id = d.data_file_id " +
            "WHERE f.table_id = $tableExpr AND d.table_id = f.table_id AND $tuples " +
            "AND d.begin_snapshot > ? AND NOT ${compactedAt("d.begin_snapshot")})"
    }

    private fun tupleConflictArgs(
        tableArgs: List<Any?>,
        tuplesJson: String,
        readSnapshot: Long,
    ): List<Any?> = tableArgs + tuplesJson + readSnapshot + readSnapshot + tableArgs + tuplesJson + readSnapshot

    /**
     * The live table id of (namespace, name), as [HogliteCatalogStore.liveTable]
     * resolves it by fold, for a read that cannot bind the id yet: the first
     * fold-equal candidate, which is the resolved table whenever
     * [PlanReads.table] answers. Args: [HogliteNames.tableArgs].
     */
    private const val LIVE_TABLE_ID_SQL = HogliteNames.LIVE_TABLE_ID_FIRST

    /**
     * The same scalar resolution for each bound [namespace, name] pair.
     * Keep pairs intact (not independent name sets), and preserve the live
     * namespace, version and table predicates of [LIVE_TABLE_ID_SQL].
     * One JSON bind avoids 2N variables without adding read transactions or
     * changing result indexes. It does not bound rows, bytes or execution time.
     * The inner ORDER BY refers to `requested.value` from two levels out:
     * hoglited's SQLite (3.54.1) accepts that, SQLite 3.46.1 refuses it
     * ("no such column"), so an older engine fails every planned commit.
     */
    private const val LIVE_TABLE_IDS_SQL =
        "SELECT (SELECT t.id FROM tables t WHERE t.namespace = (SELECT n.name FROM namespaces n " +
            "WHERE n.name = json_extract(requested.value, '$[0]') COLLATE NOCASE AND n.dropped_snapshot IS NULL " +
            "ORDER BY n.name = json_extract(requested.value, '$[0]') DESC, n.name LIMIT 1) " +
            "AND t.name = json_extract(requested.value, '$[1]') COLLATE NOCASE AND t.dropped_snapshot IS NULL " +
            "ORDER BY t.name = json_extract(requested.value, '$[1]') DESC, t.name LIMIT 1) " +
            "FROM json_each(?) requested"

    /**
     * The namespace names a commit must know the containment of: its
     * targets' and its paths' segments. CommitService.containmentNames,
     * which is private there.
     */
    private fun containmentNames(
        dataPath: String,
        namespaces: List<String>,
        paths: List<String>,
    ): List<String> = (namespaces + paths.flatMap { Containment.segments(dataPath, it) }).distinct()

    /**
     * CommitService.checkContainment over every table of the commit, in
     * its order (appends, then deletes): the refusal of the first table
     * with a refused path, or null. Returned, not thrown, so a guard
     * failure can return it too.
     */
    private fun containmentRefusal(
        dataPath: String,
        appends: List<TableAppend>,
        deletes: List<TableDeletes>,
        resolved: Map<String, HogliteCatalogStore.TableRow>,
        contained: Set<String>,
    ): HoglakeException.ContainmentViolation? {
        if (contained.isEmpty()) return null

        // Each table by its STORED names, whatever spelling the request used.
        fun stored(
            namespace: String,
            table: String,
        ) = resolved.getValue("$namespace.$table")
        val tables =
            appends.map {
                    a ->
                stored(a.namespace, a.table).let { Triple(it.namespace, it.name, a.files.map { f -> f.path }) }
            } +
                deletes.map {
                        d ->
                    stored(d.namespace, d.table).let {
                        Triple(
                            it.namespace, it.name,
                            d.files.map {
                                    f ->
                                f.path
                            },
                        )
                    }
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

    /** The tables a guarded request's CONTENT window covers: delete targets when requireUnchangedTables. */
    private fun unchangedIds(
        order: Map<String, Touched>,
        resolved: Map<String, HogliteCatalogStore.TableRow>,
        request: CommitRequest,
    ): List<Long> {
        return order.values
            .filter { it.endsAll || (request.requireUnchangedTables && it.deletes) }
            .map { resolved.getValue("${it.namespace}.${it.table}").tableId }
    }

    /**
     * CommitService.validateFiles + sanitizeStats, ported check for
     * check. Returns the SANITIZED stats (bounds dropped, counts
     * clamped) for storage; null when the registration defers stats
     * (PENDING, for the hydrator).
     */
    internal fun validateFile(
        file: FileRegistration,
        qualified: String,
        specFieldCount: Int?,
        liveColumnTypes: Map<Long, ColType>,
    ): List<ColumnStats>? {
        if (file.path.isBlank()) {
            throw HoglakeException.Validation("blank file path in append to $qualified")
        }
        if (file.recordCount < 0) {
            throw HoglakeException.Validation("negative record_count for ${file.path} in $qualified")
        }
        if (file.recordCount > MAX_FILE_RECORD_COUNT) {
            throw HoglakeException.Validation(
                "record_count ${file.recordCount} for ${file.path} in $qualified exceeds " +
                    "the per-file cap $MAX_FILE_RECORD_COUNT (2^48); no real file has that many rows",
            )
        }
        if (file.fileSizeBytes < 0) {
            throw HoglakeException.Validation("negative file_size_bytes for ${file.path} in $qualified")
        }
        file.validateFooterSize()
        file.validateSplitOffsets()
        val values = file.partitionValues
        if (specFieldCount != null) {
            if (values == null) {
                throw HoglakeException.Validation(
                    "$qualified is partitioned ($specFieldCount field(s)) but ${file.path} has no partition_values",
                )
            }
            if (values.size != specFieldCount) {
                throw HoglakeException.Validation(
                    "partition_values arity ${values.size} for ${file.path} in $qualified " +
                        "does not match the live spec's $specFieldCount field(s)",
                )
            }
        } else if (values != null) {
            throw HoglakeException.Validation(
                "partition_values given for ${file.path} but $qualified is not partitioned",
            )
        }
        val stats = file.columnStats ?: return null
        val seenFieldIds = HashSet<Long>()
        val sanitized =
            stats.map { stat ->
                val colType =
                    liveColumnTypes[stat.fieldId]
                        ?: throw HoglakeException.Validation(
                            "unknown field_id ${stat.fieldId} in stats for ${file.path} in $qualified",
                        )
                if (colType == ColType.VARIANT) {
                    throw HoglakeException.Validation(
                        "variant column statistics are not supported; omit field_id ${stat.fieldId}",
                    )
                }
                if (colType.isNested) {
                    throw HoglakeException.Validation(
                        "field_id ${stat.fieldId} in stats for ${file.path} in $qualified is a " +
                            "'${colType.wire}' column; nested containers carry no values, so stats are " +
                            "per LEAF field — ship the element/key/value/struct-field ids instead",
                    )
                }
                if (!seenFieldIds.add(stat.fieldId)) {
                    throw HoglakeException.Validation(
                        "duplicate field_id ${stat.fieldId} in stats for ${file.path} in $qualified",
                    )
                }
                if (stat.valueCount < 0 || stat.nullCount < 0) {
                    throw HoglakeException.Validation(
                        "negative value_count/null_count for field_id ${stat.fieldId} in stats for " +
                            "${file.path} in $qualified",
                    )
                }
                // StatsSanity's repairs (drop impossible bounds, clamp
                // impossible counts) — refuse nothing more, fix what a
                // client cannot have meant, warn once per repaired row.
                val checked = StatsSanity.check(stat, colType)
                if (checked.repairs.isNotEmpty()) {
                    log.warn {
                        "repaired stats for field_id ${stat.fieldId} in ${file.path}: " +
                            checked.repairs.joinToString("; ")
                    }
                }
                checked.stats
            }
        // Store the SANITIZED stats, not the wire's — readers prune on
        // these bounds, so storing a wrong one is a wrong answer.
        return sanitized
    }

    /**
     * Add one appended table's row-id advance and totals to [tx].
     *
     * The planning loop checks [rows] against the allocator it READ, but a
     * concurrent blind append can move next_row_id before this transaction
     * runs. So a guard checks the allocator value inside the transaction,
     * before the advance. The guard refuses the whole transaction, so the
     * file rows whose row_id_start reads the allocator roll back too.
     *
     * The byte sum is checked like CommitService's byteSum, because a
     * wrapped sum is a negative total and this schema has no CHECK.
     * Both guards keep a running value an exact INTEGER: SQLite turns an
     * overflowing `+` into a REAL.
     */
    internal fun addAppendTotals(
        tx: HogliteTx,
        tableId: Long,
        qualified: String,
        rows: Long,
        files: List<FileRegistration>,
    ) {
        val bytes =
            try {
                files.fold(0L) { acc, f -> Math.addExact(acc, f.fileSizeBytes) }
            } catch (_: ArithmeticException) {
                throw HoglakeException.Validation("file_size_bytes sum overflows for $qualified")
            }
        if (rows > 0) {
            tx.expectZero(
                "SELECT COUNT(*) FROM tables WHERE id = ? AND next_row_id > ?",
                tableId,
                Long.MAX_VALUE - rows,
            ) { HoglakeException.Validation("row id overflow appending to $qualified") }
            tx.add("UPDATE tables SET next_row_id = next_row_id + $rows WHERE id = ?", tableId)
        }
        tx.expectZero(
            "SELECT COUNT(*) FROM table_totals WHERE table_id = ? AND file_size_bytes > ?",
            tableId,
            Long.MAX_VALUE - bytes,
        ) { HoglakeException.Validation("file_size_bytes total overflows for $qualified") }
        tx.add(
            "INSERT INTO table_totals(table_id, record_count, file_count, file_size_bytes) VALUES (?, ?, ?, ?) " +
                "ON CONFLICT(table_id) DO UPDATE SET " +
                "record_count = table_totals.record_count + excluded.record_count, " +
                "file_count = table_totals.file_count + excluded.file_count, " +
                "file_size_bytes = table_totals.file_size_bytes + excluded.file_size_bytes",
            tableId,
            rows,
            files.size.toLong(),
            bytes,
        )
    }

    internal fun decideClaims(
        store: HogliteCatalogStore,
        catalog: String,
        paths: Map<String, String>,
        owner: UUID?,
    ): List<String> {
        if (paths.isEmpty()) return emptyList()
        val pathJson = store.json.writeValueAsString(paths.keys)
        val claims =
            store.queryCatalog(
                catalog,
                CLAIMS_SQL + "WHERE path IN (SELECT value FROM json_each(?))",
                pathJson,
            ).rows
        if (claims.isEmpty()) return emptyList()
        val retainedPaths =
            retainedPathSet(
                store.queryCatalog(
                    catalog,
                    "SELECT path, 0 FROM files WHERE path IN (SELECT value FROM json_each(?)) " +
                        "UNION SELECT path, 1 FROM dvs WHERE path IN (SELECT value FROM json_each(?))",
                    pathJson,
                    pathJson,
                ),
            )
        return settleDecision(claims, retainedPaths, paths, owner)
    }

    /** The upload rows a claim decision reads; the caller appends the path filter. */
    private const val CLAIMS_SQL = "SELECT upload_id, path, file_kind, state, owner FROM uploads "

    /**
     * Immutable objects still referenced at a retained snapshot may be
     * referenced again; ownership never permits rewriting them. Numeric
     * kind markers, not the 'data'/'delete' strings: hoglite's /query gate
     * scans the TEXT for DML words, and a 'delete' literal is one. The
     * mapping back happens here.
     */
    private fun retainedPathSet(result: HogliteQueryResult): Set<Pair<String, String>> =
        result.rows.map { it[0].asString() to (if (it[1].asLong() == 0L) "data" else "delete") }.toSet()

    /**
     * The upload-claim decision (UploadService.claimsToSettle's logic,
     * against the tenant's uploads table), over rows the planning batch
     * already read: [claims] are the upload rows of [paths],
     * [retainedPaths] the (path, kind) pairs a file or DV row still holds,
     * for at least every claimed path. Only paths WITH a claim row are
     * gated; each must be active, owned by this commit's owner, and of the
     * right file kind — anything else is the fenced/registered/
     * foreign-owner CommitConflict. Returns the claim ids to settle in the
     * transaction.
     */
    private fun settleDecision(
        claims: List<List<Any?>>,
        retainedPaths: Set<Pair<String, String>>,
        paths: Map<String, String>,
        owner: UUID?,
    ): List<String> {
        val settle = mutableListOf<String>()
        for (claim in claims) {
            val path = claim[1].asString()
            val kind = claim[2].asString()
            val state = claim[3].asString()
            val claimOwner = claim[4].asString()
            if (state == "registered" && kind == paths[path] && (path to kind) in retainedPaths) {
                continue
            }
            if (state != "active" || claimOwner != owner?.toString() || kind != paths[path]) {
                throw HoglakeException.CommitConflict(
                    "upload is fenced, already registered, or belongs to another operation",
                )
            }
            settle += claim[0].asString()
        }
        return settle
    }

    private fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it) }
}

// The schema-fence failure, matched by IDENTITY in commit()'s retry
// wrapper: a guard lambda returns this one instance, classify passes it
// through, and only a reference-equal catch means "replan", never a
// lookalike CommitConflict from another guard.
private val SCHEMA_CHANGED =
    HoglakeException.CommitConflict("concurrent DDL changed the schema while this commit was being planned")

// Only this registered guard marker permits receipt recovery after a rollback.
private val RECEIPT_CHANGED = HoglakeException.CommitConflict("receipt changed during publication")

// Blind-partitioned WARN dedupe, per (catalog, table), for the process's life.
// Capped at CommitService's MAX_WARNED_BLIND_PARTITIONED: the keys are names.
private val WARNED_BLIND_PARTITIONED = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

// Whether the cap's own line has been logged.
private val WARNED_BLIND_PARTITIONED_CAPPED = java.util.concurrent.atomic.AtomicBoolean(false)
