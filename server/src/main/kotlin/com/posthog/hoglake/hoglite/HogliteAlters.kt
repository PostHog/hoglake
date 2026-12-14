package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.SortSpec
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.allNodes
import com.posthog.hoglake.model.assignFieldIds
import com.posthog.hoglake.model.boundReencodeFor
import com.posthog.hoglake.model.canPromoteTo
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.service.TableMetadata
import com.posthog.hoglake.service.TableResponseBudget
import com.posthog.hoglake.service.VariantShredding
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.store.NamespaceFence
import java.util.Base64
import java.util.UUID

// Only runTx may return these exact rollback markers; never classify prose/status as them.
private val ALTER_SCHEMA_CHANGED = HoglakeException.CommitConflict("table schema changed while planning alter")
private val ALTER_FILE_SET_CHANGED = HoglakeException.CommitConflict("file set changed while planning alter")

/** File-fence replans per alter, apart from the one schema-fence replan. */
internal const val MAX_FILE_SET_REPLANS = 3

/**
 * [AlterBackend] on hoglite: [com.posthog.hoglake.service.AlterService]'s
 * op semantics over the tenant's versioned rows.
 *
 * One ALTER is one hoglite transaction: guards (incarnation, optional
 * read_snapshot DDL fence), the DDL snapshot allocation, the
 * `table_altered` change row, and the per-op effects — column version
 * rows ended/opened, table version rows ended/opened, spec
 * replacements — land together. The op-by-op VALIDATION logic is a
 * direct port of AlterService's: same refusal order, same messages,
 * same typed exceptions; the pure validators (requireColumn,
 * replaceNode, the struct-interior rules) are duplicated here because
 * AlterService's are private to it and worth exactly one copy each.
 */
internal class HogliteAlters(
    private val store: HogliteCatalogStore,
) : AlterBackend {
    override fun alterTable(
        catalog: String,
        namespace: String,
        table: String,
        ops: List<AlterOp>,
        expectedTableUuid: UUID?,
        readSnapshot: Long?,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): TableInfo =
        Audit.audited(
            "table_alter",
            catalog,
            "$namespace.$table",
            detail = { "ops=${summarize(ops)}" },
            actor = { author },
            message = { message },
        ) {
            store.catalogOperation(catalog) {
                if (ops.isEmpty()) throw HoglakeException.Validation("ops must contain at least one operation")
                var original: Triple<Long, Long, UUID>? = null
                // The schema fence and the file fence replan on separate budgets,
                // so steady appends to the promoted table never spend the schema
                // replan: PostgreSQL serializes the alter behind its lock and
                // refuses neither. The bound keeps continuous ingest from
                // livelocking a promote.
                var schemaReplans = 0
                var fileSetReplans = 0
                while (true) {
                    // ONE read-only transaction for the head, the namespace
                    // and the table's version row AT that head
                    // (HogliteCatalogStore.headTableRow): the identity and
                    // every versioned row read at meta.head below describe one
                    // snapshot. Read apart, a rename and a declaration change
                    // landing between a live-row read and the head read made
                    // the no-op receipt report the old name with the new
                    // head's columns.
                    val (meta, ns, t) =
                        store.headTableRow(catalog, namespace, table, namespaceFence = namespaceFence)
                    val target = Triple(ns.namespaceId, t.tableId, t.tableUuid)
                    val first = original
                    if (first == null) {
                        original = target
                    } else if (target != first) {
                        throw HoglakeException.TableRecreated(
                            "table '${ns.name}.${t.name}' was recreated under the alter; re-read and retry",
                            table = "${ns.name}.${t.name}",
                            expectedTableUuid = first.third,
                            currentTableUuid = t.tableUuid,
                        )
                    }
                    // The head and the table's fence (t.schemaVersion) come from
                    // the same snapshot: the shape below is read at meta.head,
                    // which includes every DDL the fence counts and nothing
                    // later, so the schema guard cannot pass a plan made against
                    // older definitions (e.g. set_object_prefix_field approved
                    // against a spec a concurrent alter just replaced), and any
                    // later DDL trips the fence.
                    if (expectedTableUuid != null && t.tableUuid != expectedTableUuid) {
                        throw HoglakeException.TableRecreated(
                            "table '${ns.name}.${t.name}' no longer has the expected UUID: it was " +
                                "recreated; re-read it before retrying",
                            table = "${ns.name}.${t.name}",
                            expectedTableUuid = expectedTableUuid,
                            currentTableUuid = t.tableUuid,
                        )
                    }
                    if (readSnapshot != null) {
                        if (readSnapshot < 0 || readSnapshot > meta.head) {
                            throw HoglakeException.Validation("read_snapshot must be between zero and catalog head")
                        }
                        if (readSnapshot < meta.earliestSnapshotId) {
                            throw HoglakeException.Expired("read_snapshot is below the expiry floor")
                        }
                        if (ddlChangedSince(catalog, t.tableId, readSnapshot)) {
                            throw HoglakeException.DdlSinceReadSnapshot(
                                "concurrent DDL since snapshot $readSnapshot on table(s): " +
                                    "${ns.name}.${t.name}; re-read the table and re-issue the alter, " +
                                    "replaying this request cannot succeed",
                                tables = listOf("${ns.name}.${t.name}"),
                                readSnapshot = readSnapshot,
                            )
                        }
                    }

                    // Live shape as of the pre-alter head.
                    val state =
                        TableState(
                            cols = store.columnsAt(catalog, t.tableId, meta.head),
                            namespace = ns.name,
                            name = t.name,
                            comment = t.comment,
                            properties = t.properties,
                            spec = store.specAt(catalog, t.tableId, meta.head),
                            sortSpec = store.sortSpecAt(catalog, t.tableId, meta.head),
                            // Pinned like the rest of the shape: setting it bumps
                            // tables.schema_version, so the fence below refuses a
                            // plan made against a stale value.
                            objectPrefixFieldId = store.layoutAt(catalog, t.tableId, meta.head),
                            // The spec-id allocator is MAX(spec_id) + 1 over EVERY
                            // spec row, retired ones included, not from the live spec.
                            // The schema fence protects partition allocation. A separate
                            // maximum guard also protects sort allocation from expiry.
                            maxSpecId =
                                store.queryCatalog(
                                    catalog,
                                    "SELECT COALESCE(MAX(spec_id), 0) FROM partition_specs WHERE table_id = ?",
                                    t.tableId,
                                ).firstRow()!![0].asLong(),
                            maxSortId =
                                store.queryCatalog(
                                    catalog,
                                    "SELECT COALESCE(MAX(spec_id), 0) FROM sort_specs WHERE table_id = ?",
                                    t.tableId,
                                ).firstRow()!![0].asLong(),
                        )

                    // The field-id allocator is planned LOCALLY across the ops of
                    // one alter: the first AddColumn pins it with a scalar guard, and
                    // later ones advance the pinned value (each reads the same
                    // pre-tx row, so without this the second AddColumn's guard would
                    // always trip on the first's bump).
                    val plannedNextFieldId = longArrayOf(-1L)

                    // Nothing but re-declarations of what each column already
                    // declares: no tx at all, as AlterService mints no
                    // snapshot (see its setVariantShredding). Validated op by
                    // op first, so a bad one is the same 422 either way.
                    if (ops.all { it is AlterOp.SetVariantShredding && unchangedVariantShredding(state, it) }) {
                        val sortedCols = state.cols.sortedBy { it.ordinal }
                        if (maxResponseBytes != null) {
                            TableResponseBudget.checkLocalTable(
                                maxResponseBytes,
                                ns,
                                state.name,
                                sortedCols,
                                tableId = t.tableId,
                                tableUuid = t.tableUuid,
                                readSnapshotId = meta.head,
                            )
                        }
                        val agg =
                            store.queryCatalog(
                                catalog,
                                "SELECT COALESCE(SUM(record_count),0), COUNT(*), COALESCE(SUM(file_size_bytes),0) " +
                                    "FROM files WHERE table_id = ? AND begin_snapshot <= ? " +
                                    "AND (end_snapshot IS NULL OR end_snapshot > ?)",
                                t.tableId,
                                meta.head,
                                meta.head,
                            ).firstRow()!!
                        return@catalogOperation TableInfo(
                            tableId = t.tableId,
                            tableUuid = t.tableUuid,
                            namespace = ns.name,
                            name = state.name,
                            comment = state.comment,
                            properties = state.properties,
                            columns = sortedCols,
                            readSnapshotId = meta.head,
                            recordCount = agg[0].asLong(),
                            fileCount = agg[1].asLong(),
                            fileSizeBytes = agg[2].asLong(),
                            partitionSpec = state.spec,
                            sortSpec = state.sortSpec,
                            snapshotId = meta.head,
                            objectPrefixField =
                                state.objectPrefixFieldId?.let { id ->
                                    state.cols.single { it.fieldId == id }.def.name
                                },
                        )
                    }

                    val tx = HogliteTx()
                    if (namespaceFence != null) store.addNamespaceFence(tx, namespaceFence)
                    tx.expectOne(
                        "SELECT COUNT(*) FROM tables WHERE id = ? AND dropped_snapshot IS NULL AND table_uuid = ?",
                        t.tableId,
                        t.tableUuid.toString(),
                    ) {
                        HoglakeException.TableRecreated(
                            "table '${ns.name}.${t.name}' was recreated under the alter",
                            table = "${ns.name}.${t.name}",
                            expectedTableUuid = t.tableUuid,
                            currentTableUuid = t.tableUuid,
                        )
                    }
                    if (readSnapshot != null) {
                        tx.expectZero(
                            "SELECT COUNT(*) FROM changes WHERE object_id = ? AND snapshot_id > ? " +
                                "AND kind IN ('table_altered', 'table_dropped')",
                            t.tableId,
                            readSnapshot,
                        ) {
                            HoglakeException.DdlSinceReadSnapshot(
                                "concurrent DDL since snapshot $readSnapshot on table(s): ${ns.name}.${t.name}; " +
                                    "re-read the table and re-issue the alter",
                                tables = listOf("${ns.name}.${t.name}"),
                                readSnapshot = readSnapshot,
                            )
                        }
                    }
                    // The schema fence: the ops were planned against head's
                    // columns/specs in Kotlin; an unguarded alter (readSnapshot =
                    // null) has no changes-window guard, so without this a
                    // concurrent alter between planning and the tx would be
                    // overwritten by stale in-memory state. Same OCC as the commit
                    // path's per-table schema fence. This precise rollback permits
                    // one unguarded schema replan in this catalog binding.
                    tx.expectScalar(
                        t.schemaVersion,
                        "SELECT schema_version FROM tables WHERE id = ?",
                        t.tableId,
                    ) {
                        ALTER_SCHEMA_CHANGED
                    }
                    if (readSnapshot != null) {
                        // The expiry floor, in-tx: a sweep that purged the window
                        // since planning must not let the changes guard pass empty.
                        tx.expectZero(
                            "SELECT COUNT(*) FROM meta WHERE id = 1 AND earliest_snapshot_id > ?",
                            readSnapshot,
                        ) {
                            HoglakeException.Expired(
                                "read_snapshot $readSnapshot is below the expiry floor; re-read the table and re-issue",
                            )
                        }
                    }
                    if (ops.any { it is AlterOp.SetSortOrder }) {
                        // Expiry can remove ended sort specs without changing the schema fence.
                        tx.expectScalar(
                            state.maxSortId,
                            "SELECT COALESCE(MAX(spec_id), 0) FROM sort_specs WHERE table_id = ?",
                            t.tableId,
                        ) { ALTER_SCHEMA_CHANGED }
                    }
                    tx.allocateDdlSnapshot()
                    tx.insertSnapshotRow(author, message)
                    tx.add(
                        "INSERT INTO changes(snapshot_id, kind, object_id) " +
                            "VALUES (${HogliteSchema.HEAD_SQL}, 'table_altered', ?)",
                        t.tableId,
                    )
                    // Publish the schema change for the commit path's per-table
                    // fence: a blind append planned against the old schema fails
                    // its fence and replans rather than landing stale.
                    tx.add("UPDATE tables SET schema_version = schema_version + 1 WHERE id = ?", t.tableId)
                    for (op in ops) applyOp(catalog, tx, t, ns.namespaceId, ns.name, state, op, plannedNextFieldId)
                    // After every promotion has patched the shared plan.
                    patchWidenedBounds(tx, state)
                    if (maxResponseBytes != null) {
                        TableResponseBudget.checkLocalTable(
                            maxResponseBytes,
                            ns,
                            state.name,
                            state.cols.sortedBy { it.ordinal },
                            tableId = t.tableId,
                            tableUuid = t.tableUuid,
                        )
                    }

                    val readback = tx.add(HogliteSql.READBACK_DDL)
                    // STAYS EXACT, like the Postgres path (#232): table_totals is
                    // exact at head in-tx (commit, compaction, truncate and create
                    // keep it), and an alter changes no file counts, so the row is
                    // the totals at the snapshot this receipt answers for, in O(1)
                    // under the write lock. Read IN the transaction, as
                    // AlterService does: a read after the commit could fail
                    // although the alter applied, and invite its replay (#682).
                    val totals =
                        tx.add(
                            "SELECT COALESCE(tt.record_count,0), COALESCE(tt.file_count,0), " +
                                "COALESCE(tt.file_size_bytes,0) FROM tables t " +
                                "LEFT JOIN table_totals tt ON tt.table_id = t.id WHERE t.id = ?",
                            t.tableId,
                        )
                    val results =
                        try {
                            store.runTx(
                                catalog,
                                HogliteCatalogStore.freshTxid("alter"),
                                null,
                                tx,
                                replay = WriteReplay.DDL,
                            )
                        } catch (e: HoglakeException.CommitConflict) {
                            when {
                                e === ALTER_SCHEMA_CHANGED && readSnapshot == null && schemaReplans < 1 ->
                                    schemaReplans++
                                e === ALTER_FILE_SET_CHANGED && fileSetReplans < MAX_FILE_SET_REPLANS ->
                                    fileSetReplans++
                                e === ALTER_SCHEMA_CHANGED || e === ALTER_FILE_SET_CHANGED ->
                                    throw HoglakeException.CommitConflict(
                                        "table ${ns.name}.${t.name} changed under the alter; re-read and retry",
                                    )
                                else -> throw e
                            }
                            // Nothing from the rejected plan is reused. In particular
                            // transport retries of runTx above retain their own body/id;
                            // the next application plan gets a fresh tx/state/allocators.
                            continue
                        }
                    // Decoding and the staged collision reports are deliberately
                    // OUTSIDE the catch.
                    state.staged.forEach { it(results) }
                    val snapshotId = results[readback].firstRow()!![0].asLong()
                    val agg = results[totals].firstRow()!!
                    return@catalogOperation TableInfo(
                        tableId = t.tableId,
                        tableUuid = t.tableUuid,
                        namespace = ns.name,
                        name = state.name,
                        comment = state.comment,
                        properties = state.properties,
                        columns = state.cols.sortedBy { it.ordinal },
                        readSnapshotId = snapshotId,
                        recordCount = agg[0].asLong(),
                        fileCount = agg[1].asLong(),
                        fileSizeBytes = agg[2].asLong(),
                        partitionSpec = state.spec,
                        sortSpec =
                            state.sortSpec?.let {
                                if (state.sortInsertedHere) it.copy(beginSnapshot = snapshotId) else it
                            },
                        snapshotId = snapshotId,
                        objectPrefixField =
                            state.objectPrefixFieldId?.let { id -> state.cols.single { it.fieldId == id }.def.name },
                    )
                }
                error("unreachable: bounded alter attempts")
            }
        }

    private fun summarize(ops: List<AlterOp>): String =
        ops.groupingBy { it::class.simpleName ?: "Op" }
            .eachCount()
            .entries
            .joinToString(",") { (kind, n) -> if (n == 1) kind else "${kind}x$n" }

    private fun ddlChangedSince(
        catalog: String,
        tableId: Long,
        readSnapshot: Long,
    ): Boolean =
        store.queryCatalog(
            catalog,
            "SELECT COUNT(*) FROM changes WHERE object_id = ? AND snapshot_id > ? " +
                "AND kind IN ('table_altered', 'table_dropped')",
            tableId,
            readSnapshot,
        ).firstRow()!![0].asLong() > 0

    // ---- op application (AlterService.applyOp, ported) -------------------

    private class TableState(
        var cols: List<Column>,
        /** The namespace's STORED name. */
        val namespace: String,
        var name: String,
        var comment: String?,
        var properties: Map<String, String>,
        var spec: PartitionSpec?,
        var sortSpec: SortSpec?,
        /** The object-prefix field's id (`table_layouts`); null = the option is off. */
        var objectPrefixFieldId: Long?,
        /** MAX(spec_id) over the table's spec rows as this alter has left them so far. */
        var maxSpecId: Long,
        /** Sort ids use the same historical MAX + 1 allocator as partition ids. */
        var maxSortId: Long,
        var sortInsertedHere: Boolean = false,
        /** Whether an earlier op of THIS alter inserted the live spec (begun at its snapshot). */
        var specInsertedHere: Boolean = false,
        var statsLoaded: Boolean = false,
        val statsRewrites: MutableMap<Long, StatsRewrite> = linkedMapOf(),
        /**
         * What this plan found colliding by fold, reported once its
         * transaction has committed (with the flag off; with it on the
         * collision has already thrown). A replan builds a new state, so
         * a rejected plan reports nothing.
         */
        val staged: MutableList<(List<HogliteQueryResult>) -> Unit> = mutableListOf(),
    ) {
        /** [NameResolution]'s `where` for this table's columns, in stored names. */
        val where: String get() = NameResolution.inTable(namespace, name)
    }

    /** [stats] starts as [original]; a widened entry is a copy, every other entry the same instance. */
    private class StatsRewrite(
        val originalJson: String,
        val original: List<ColumnStats>,
        var stats: List<ColumnStats> = original,
        var touched: Boolean = false,
    )

    private class Located(
        val column: Column,
        val parent: Column?,
        /** The column's dotted path in STORED spellings, whatever the request spelled. */
        val storedPath: String = column.def.name,
    )

    private fun applyOp(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        namespaceId: Long,
        namespaceName: String,
        state: TableState,
        op: AlterOp,
        plannedNextFieldId: LongArray,
    ) {
        when (op) {
            is AlterOp.AddColumn -> addColumn(catalog, tx, t, state, op, plannedNextFieldId)
            is AlterOp.DropColumn -> dropColumn(tx, t, state, op)
            is AlterOp.RenameColumn -> renameColumn(catalog, tx, t, state, op)
            is AlterOp.PromoteColumn -> promoteColumn(catalog, tx, t, state, op)
            is AlterOp.RenameTable -> renameTable(catalog, tx, t, namespaceId, namespaceName, state, op)
            is AlterOp.SetPartitionSpec -> setPartitionSpec(tx, t, state, op)
            is AlterOp.SetSortOrder -> setSortOrder(tx, t, state, op)
            is AlterOp.SetObjectPrefixField -> setObjectPrefixField(catalog, tx, t, state, op)
            is AlterOp.SetVariantShredding -> {
                // AlterService.setVariantShredding on hoglite's column
                // rows: the same resolution, the same refusals
                // (VariantShredding.alteredTypeParams), the same ended
                // row and replacement under the field id, and the same
                // nothing-written when the declaration is already there.
                val (located, params) = resolveVariantShredding(state, op)
                val col = located.column
                if (VariantShredding.same(col.def.typeParams, op.shredding)) return
                val updated = col.copy(def = col.def.copy(typeParams = params))
                endOrDeleteColumnRow(tx, t.tableId, col.fieldId)
                insertColumnVersion(tx, t.tableId, updated, located.parent?.fieldId)
                state.cols = replaceNode(state.cols, col.fieldId) { updated }
            }
            is AlterOp.SetColumnComment -> {
                TableMetadata.validateComment(op.comment)
                val located = requireColumn(state, op.name)
                val col = located.column
                val updated = col.copy(def = col.def.copy(comment = op.comment))
                endOrDeleteColumnRow(tx, t.tableId, col.fieldId)
                insertColumnVersion(tx, t.tableId, updated, located.parent?.fieldId)
                state.cols = replaceNode(state.cols, col.fieldId) { updated }
            }
            is AlterOp.SetTableComment -> {
                TableMetadata.validateComment(op.comment)
                state.comment = op.comment
                rewriteMetadata(tx, t, namespaceId, state)
            }
            is AlterOp.SetProperties -> {
                TableMetadata.validateProperties(op.properties)
                state.properties = op.properties.toMap()
                rewriteMetadata(tx, t, namespaceId, state)
            }
        }
    }

    private fun addColumn(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.AddColumn,
        plannedNextFieldId: LongArray,
    ) {
        // The parent resolves by fold, segment by segment, and the refusals
        // name it by its STORED path.
        val located = op.parent?.let { requireStructParentLocated(state, it) }
        val parent = located?.column
        val siblings = parent?.children ?: state.cols
        val where = if (located == null) "" else " of struct '${located.storedPath}'"
        if (siblings.any { it.def.name == op.def.name }) {
            throw HoglakeException.Validation(
                "column '${Identifiers.cap(op.def.name)}'$where already exists",
            )
        }
        val site = store.collidingNames.at(catalog, t.tableId, CollidingNames.Parent.TABLE)
        siblings.firstOrNull { Identifiers.foldEquals(it.def.name, op.def.name) }?.let { other ->
            stageColumn(site, state) { CollidingNames.columnExists(other.def.name, where) }
        }
        ColumnTrees.validate(
            listOf(op.def),
            depthOffset = parent?.let { depthOf(state, it) } ?: 0,
            existingNodes = state.cols.allNodes().size,
            colliding = site,
        )
        requireAddedSubtreeNullable(op)
        requireFieldIds(catalog, tx, t, "cannot add column '${op.def.name}'")
        val count = ColumnTrees.nodeCount(listOf(op.def))
        // Allocate the field-id range in the transaction; the VALUES are
        // computed here, pinned by a scalar guard on the allocator. Only
        // the FIRST AddColumn of this alter reads and guards the row;
        // later ones advance the locally pinned value.
        val nextField =
            if (plannedNextFieldId[0] >= 0) {
                plannedNextFieldId[0]
            } else {
                val current =
                    store.queryCatalog(
                        catalog,
                        "SELECT next_field_id FROM tables WHERE id = ?",
                        t.tableId,
                    ).firstRow()!![0].asLong()
                tx.expectScalar(
                    current,
                    "SELECT next_field_id FROM tables WHERE id = ?",
                    t.tableId,
                ) { HoglakeException.CommitConflict("table ${t.namespace}.${t.name} changed under the alter") }
                current
            }
        plannedNextFieldId[0] = nextField + count
        tx.affectOne(
            "UPDATE tables SET next_field_id = next_field_id + $count WHERE id = ?",
            t.tableId,
        ) { HoglakeException.NotFound("table '${t.namespace}.${t.name}' in catalog") }
        val assigned = assignFieldIds(listOf(op.def), nextField).single()
        val col = assigned.copy(ordinal = (siblings.maxOfOrNull { it.ordinal } ?: -1) + 1)
        insertSubtree(tx, t.tableId, col, parent?.fieldId)
        state.cols =
            if (parent == null) {
                state.cols + col
            } else {
                replaceNode(state.cols, parent.fieldId) { it.copy(children = it.children + col) }
            }
    }

    private fun requireAddedSubtreeNullable(op: AlterOp.AddColumn) {
        val top = op.parent?.let { "$it.${op.def.name}" } ?: op.def.name

        fun walk(
            def: com.posthog.hoglake.model.ColumnDef,
            qualified: String,
            isMapKey: Boolean,
        ) {
            if (!def.nullable && !isMapKey) {
                val which = if (qualified == top) "it is" else "'$qualified' inside it is"
                throw HoglakeException.Validation(
                    "cannot add column '$top': $which declared required (nullable=false), but " +
                        "hoglake has no column defaults; files written before the column read NULL " +
                        "for it, so every node of an added column must be nullable (a map's key excepted)",
                )
            }
            def.children?.forEachIndexed { i, child ->
                walk(child, "$qualified.${child.name}", isMapKey = def.type == ColType.MAP && i == 0)
            }
        }
        walk(op.def, top, isMapKey = false)
    }

    private fun dropColumn(
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.DropColumn,
    ) {
        val located = requireColumn(state, op.name)
        val col = located.column
        val parent = located.parent
        if (parent == null && state.cols.size == 1) {
            throw HoglakeException.Validation("cannot drop '${op.name}': it is the last column")
        }
        if (parent != null && parent.children.size == 1) {
            throw HoglakeException.Validation(
                "cannot drop '${op.name}': it is the last field of struct '${parent.def.name}', " +
                    "and a struct with no fields has no representation in parquet or Iceberg",
            )
        }
        val doomed = col.selfAndDescendants().map { it.fieldId }.toSet()
        // Ahead of the spec guard, which would also refuse it, for the
        // message (AlterService.dropColumn).
        if (state.objectPrefixFieldId?.let { it in doomed } == true) {
            throw HoglakeException.Validation(
                "cannot drop column '${op.name}': it is the table's object-prefix field, which every file's " +
                    "path depends on and which cannot be unset",
            )
        }
        state.spec?.fields?.firstOrNull { it.sourceFieldId in doomed }?.let { f ->
            throw HoglakeException.Validation(
                if (f.sourceFieldId == col.fieldId) {
                    "cannot drop column '${op.name}': it is a source of the live partition spec"
                } else {
                    "cannot drop column '${op.name}': field_id ${f.sourceFieldId} inside it " +
                        "is a source of the live partition spec"
                },
            )
        }
        state.sortSpec?.fields?.firstOrNull { it.sourceFieldId in doomed }?.let { f ->
            throw HoglakeException.Validation(
                if (f.sourceFieldId == col.fieldId) {
                    "cannot drop column '${op.name}': it is a source of the live sort order"
                } else {
                    "cannot drop column '${op.name}': field_id ${f.sourceFieldId} inside it " +
                        "is a source of the live sort order"
                },
            )
        }
        for (id in doomed) endOrDeleteColumnRow(tx, t.tableId, id)
        state.cols =
            if (parent == null) {
                state.cols.filter { it.fieldId != col.fieldId }
            } else {
                replaceNode(state.cols, parent.fieldId) { p ->
                    p.copy(children = p.children.filter { it.fieldId != col.fieldId })
                }
            }
    }

    private fun renameColumn(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.RenameColumn,
    ) {
        val site = store.collidingNames.at(catalog, t.tableId, CollidingNames.Parent.TABLE)
        Identifiers.validateColumn(op.to, colliding = site)
        val located = requireColumn(state, op.from)
        val col = located.column
        // The field's NAME is in every file's path (`<name>=<value>/`).
        if (col.fieldId == state.objectPrefixFieldId) {
            throw HoglakeException.Validation(
                "cannot rename column '${op.from}': it is the table's object-prefix field, and its name is " +
                    "part of every file's path",
            )
        }
        val siblings = located.parent?.children ?: state.cols
        val where = located.parent?.let { " of struct '${it.def.name}'" } ?: ""
        if (siblings.any { it.def.name == op.to }) {
            throw HoglakeException.Validation("column '${op.to}'$where already exists")
        }
        // A sibling in another spelling is staged. The column itself is
        // excluded BY FIELD ID, so a rename that changes only its own case
        // is legal.
        siblings.firstOrNull { it.fieldId != col.fieldId && Identifiers.foldEquals(it.def.name, op.to) }?.let { other ->
            stageColumn(site, state) { CollidingNames.columnExists(other.def.name, where) }
        }
        // The field-id contract guard: files whose parquet schema
        // carries no field ids bind columns by NAME; renaming while any
        // such file is live would silently NULL that column's history.
        requireFieldIds(catalog, tx, t, "cannot rename column '${op.from}' to '${op.to}'")
        endOrDeleteColumnRow(tx, t.tableId, col.fieldId)
        // Only THIS node's row is rewritten; children keep their rows.
        val renamed = col.copy(def = col.def.copy(name = op.to))
        insertColumnVersion(tx, t.tableId, renamed, located.parent?.fieldId)
        state.cols = replaceNode(state.cols, col.fieldId) { renamed }
    }

    private fun promoteColumn(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.PromoteColumn,
    ) {
        val located = requireColumn(state, op.name)
        val col = located.column
        if (col.def.type.isNested || op.to.isNested) {
            throw HoglakeException.Validation(
                "cannot promote column '${op.name}': '${col.def.type.wire}' and '${op.to.wire}' " +
                    "include a nested container type, and nested containers are not promotable; " +
                    "promote a struct's LEAF field instead",
            )
        }
        if (!col.def.type.canPromoteTo(op.to)) {
            throw HoglakeException.Validation(
                "cannot promote column '${op.name}' from '${col.def.type.wire}' to '${op.to.wire}'",
            )
        }
        endOrDeleteColumnRow(tx, t.tableId, col.fieldId)
        val promoted = col.copy(def = col.def.copy(type = op.to))
        insertColumnVersion(tx, t.tableId, promoted, located.parent?.fieldId)
        state.cols = replaceNode(state.cols, col.fieldId) { promoted }
        reencodeStatsOnPromote(catalog, tx, t.tableId, state, col.fieldId, col.def.type, op.to)
    }

    /**
     * Same-transaction stats re-encode for a width-changing promote
     * (AlterService.reencodeStatsOnPromote): stored bounds for the
     * column were written in the OLD type's 4-byte encoding; readers
     * decode bounds under the LIVE type. The stored stats are the file
     * row's JSON column-stats list, so the re-encode reads every file's
     * list and [patchWidenedBounds] writes back only the changed bounds,
     * guarded on their old values. All promotions share one plan; a
     * table-scoped fence detects files added after the read, and a
     * stat-less count fence files hydrated after it.
     */
    private fun reencodeStatsOnPromote(
        catalog: String,
        tx: HogliteTx,
        tableId: Long,
        state: TableState,
        fieldId: Long,
        from: ColType,
        to: ColType,
    ) {
        val widen: (ByteArray) -> ByteArray =
            when (boundReencodeFor(from, to)) {
                com.posthog.hoglake.model.BoundReencode.NONE -> return
                com.posthog.hoglake.model.BoundReencode.INT_TO_LONG -> { b ->
                    IcebergSingleValue.encode(ColType.LONG, (IcebergSingleValue.decode(ColType.INT, b) as Int).toLong())
                }
                com.posthog.hoglake.model.BoundReencode.FLOAT_TO_DOUBLE -> { b ->
                    IcebergSingleValue.encode(
                        ColType.DOUBLE,
                        (IcebergSingleValue.decode(ColType.FLOAT, b) as Float).toDouble(),
                    )
                }
            }
        if (!state.statsLoaded) {
            // The file fence, BEFORE the stats read, including an empty set. The
            // allocator and the head come from one row: every file below the
            // allocator began at or before that head, and every file inserted
            // later begins after it. The guard counts only THIS table's later
            // files (files_listing index), so appends to other tables in a busy
            // catalog never trip it.
            val pinned =
                store.queryCatalog(catalog, "SELECT next_file_id, next_snapshot - 1 FROM meta WHERE id = 1")
                    .firstRow()!!
            val nextFile = pinned[0].asLong()
            tx.expectZero(
                "SELECT COUNT(*) FROM files WHERE table_id = ? AND begin_snapshot > ?",
                tableId,
                pinned[1].asLong(),
            ) { ALTER_FILE_SET_CHANGED }
            // Hydration gives an EXISTING live file its stats (#675), which the fence above
            // cannot see. It is the only move out of this count (requeue moves failed to
            // pending, both inside it), so a hydration between this read and the commit
            // lowers it and forces a fresh plan that re-encodes the file; an ended file
            // lowers it too, which only costs a replan. `+table_id` keeps the planner on
            // files_live_stats, so the cost is the catalog's stat-less backlog, not the
            // table's retained manifest.
            val statless =
                "SELECT COUNT(*) FROM files WHERE stats_state IN ('pending', 'failed') " +
                    "AND end_snapshot IS NULL AND +table_id = ?"
            tx.expectScalar(
                store.queryCatalog(catalog, statless, tableId).firstRow()!![0].asLong(),
                statless,
                tableId,
            ) { ALTER_FILE_SET_CHANGED }
            // Reuse files_listing's complete ordering, including ended rows. The
            // pinned allocator ceiling excludes later appends; the fence forces
            // a fresh plan if this table was appended to while paging.
            var cursor: Triple<Long, Long, Long>? = null
            var pageSize = 256
            while (true) {
                val after = if (cursor == null) "" else " AND (begin_snapshot, row_id_start, id) > (?, ?, ?)"
                val args =
                    buildList<Any> {
                        add(tableId)
                        add(nextFile)
                        cursor?.let {
                            add(it.first)
                            add(it.second)
                            add(it.third)
                        }
                        add(pageSize)
                    }
                val rows =
                    try {
                        store.queryCatalog(
                            catalog,
                            "SELECT id, stats_json, begin_snapshot, row_id_start FROM files " +
                                "WHERE table_id = ? AND id < ? AND stats_json IS NOT NULL" + after +
                                " ORDER BY begin_snapshot, row_id_start, id LIMIT ?",
                            *args.toTypedArray(),
                        ).rows
                    } catch (tooLarge: HoglakeException.BackendResultTooLarge) {
                        // A row-bounded batch can still exceed the byte cap. Narrow
                        // the next statement, never retry the same refused request.
                        if (pageSize == 1) throw tooLarge
                        pageSize = maxOf(1, pageSize / 2)
                        continue
                    }
                for (row in rows) {
                    val original = row[1].asString()
                    state.statsRewrites[row[0].asLong()] = StatsRewrite(original, store.json.readValue(original))
                }
                if (rows.size < pageSize) break
                val last = rows.last()
                cursor = Triple(last[2].asLong(), last[3].asLong(), last[0].asLong())
            }
            state.statsLoaded = true
        }
        for (rewrite in state.statsRewrites.values) {
            rewrite.stats =
                rewrite.stats.map { stat ->
                    if (stat.fieldId != fieldId) {
                        stat
                    } else {
                        val lower = stat.lowerBound?.let { if (it.size == 4) widen(it) else it }
                        val upper = stat.upperBound?.let { if (it.size == 4) widen(it) else it }
                        if (lower !== stat.lowerBound || upper !== stat.upperBound) {
                            rewrite.touched = true
                            stat.copy(lowerBound = lower, upperBound = upper)
                        } else {
                            stat
                        }
                    }
                }
        }
    }

    /**
     * Write the widened bounds as patches to the stored stats, not as
     * whole `stats_json` rewrites: hoglited caps a `/tx` body at 64 MiB,
     * and a rewrite sent each touched file's stats twice, as the value and
     * as its guard, so a wide table's promote could never fit (#684). Like
     * PostgreSQL's UPDATE of the bound columns, only the bounds change.
     *
     * A file's patch is `[file id]` followed, per widened entry, by
     * `[entry index, field id, old lower, new lower, old upper, new
     * upper]`, the bounds as stored (base64) text. Every widened entry of
     * a file goes in one `json_set`, so SQLite writes the file's stats
     * once, not once per promoted column; past [BOUND_ENTRIES_PER_WRITE]
     * entries the rest go in a later write of the same file. A statement
     * takes patches with the same entry count, up to
     * [BOUND_PATCHES_PER_STATEMENT] entries, as one JSON argument and must
     * update one row per patch: a file whose entry moved, or whose bound
     * changed, since the read rolls the alter back. A concurrent change to
     * the entry's other stats (null count, sizes) is kept, not a conflict:
     * the widened bound depends only on the old one, which the guard pins.
     * UPDATE ... FROM applies one source row per target row, so a file's
     * later writes go in later statements.
     *
     * Every patch still goes in the alter's one transaction, at about 75
     * bytes per widened stats entry on the wire, so an alter tops out around
     * 800k-850k of them (files times promoted columns): past that the tx
     * body is over the cap and [HogliteClient.tx] refuses it with
     * Validation on every attempt. Spreading the patches across
     * transactions under the file fence is not done; the read holds every
     * file's stats in heap, which bounds the same catalogs.
     */
    private fun patchWidenedBounds(
        tx: HogliteTx,
        state: TableState,
    ) {
        // Keyed by (the file's nth write, entries per write): one SQL shape
        // each, and no file twice in one statement.
        val writes = linkedMapOf<Pair<Int, Int>, MutableList<List<Any?>>>()
        for ((fileId, rewrite) in state.statsRewrites) {
            if (!rewrite.touched) continue
            val stored = store.json.readTree(rewrite.originalJson)
            val widened = rewrite.stats.indices.filter { rewrite.stats[it] !== rewrite.original[it] }
            widened.chunked(BOUND_ENTRIES_PER_WRITE).forEachIndexed { nth, entries ->
                writes.getOrPut(nth to entries.size) { mutableListOf() }.add(
                    buildList {
                        add(fileId)
                        for (i in entries) {
                            val stat = rewrite.stats[i]
                            add(i)
                            add(stat.fieldId)
                            add(stored.path(i).path("lowerBound").textValue())
                            add(stat.lowerBound?.let(BASE64::encodeToString))
                            add(stored.path(i).path("upperBound").textValue())
                            add(stat.upperBound?.let(BASE64::encodeToString))
                        }
                    },
                )
            }
        }
        for ((key, patches) in writes) {
            val entries = key.second
            val sql = patchBoundsSql(entries)
            for (batch in patches.chunked(maxOf(1, BOUND_PATCHES_PER_STATEMENT / entries))) {
                tx.affectExactly(batch.size.toLong(), sql, store.json.writeValueAsString(batch)) {
                    HoglakeException.CommitConflict("file stats changed under the alter")
                }
            }
        }
    }

    /**
     * [patchWidenedBounds]'s statement for patches of [entries] widened
     * entries each; `?` is the JSON array of patches.
     */
    private fun patchBoundsSql(entries: Int): String {
        val range = 0 until entries
        val columns =
            range.joinToString("") { e ->
                val at = 1 + 6 * e
                ", '$[' || json_extract(value, '$[$at]') || ']' AS at$e" +
                    ", json_extract(value, '$[${at + 1}]') AS field_id$e" +
                    ", json_extract(value, '$[${at + 2}]') AS old_lower$e" +
                    ", json_extract(value, '$[${at + 3}]') AS new_lower$e" +
                    ", json_extract(value, '$[${at + 4}]') AS old_upper$e" +
                    ", json_extract(value, '$[${at + 5}]') AS new_upper$e"
            }
        val sets =
            range.joinToString(", ") { e ->
                "p.at$e || '.lowerBound', p.new_lower$e, p.at$e || '.upperBound', p.new_upper$e"
            }
        val guards =
            range.joinToString("") { e ->
                " AND json_extract(stats_json, p.at$e || '.fieldId') = p.field_id$e" +
                    " AND json_extract(stats_json, p.at$e || '.lowerBound') IS p.old_lower$e" +
                    " AND json_extract(stats_json, p.at$e || '.upperBound') IS p.old_upper$e"
            }
        return "UPDATE files SET stats_json = json_set(stats_json, $sets) " +
            "FROM (SELECT json_extract(value, '$[0]') AS id$columns FROM json_each(?)) AS p " +
            "WHERE files.id = p.id$guards"
    }

    private fun rewriteMetadata(
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        namespaceId: Long,
        state: TableState,
    ) {
        endOrDeleteVersionRow(tx, t.tableId)
        insertVersion(tx, t.tableId, namespaceId, t.namespace, state.name, state.comment, state.properties)
    }

    private fun renameTable(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        namespaceId: Long,
        namespaceName: String,
        state: TableState,
        op: AlterOp.RenameTable,
    ) {
        Identifiers.validate("table", op.newName)
        // The table's NAME is in every file's path
        // (`<data_path>/data/<ns>/<table>/`), so a rename would strand them
        // and hand the old prefix to whichever table takes the name next.
        if (state.objectPrefixFieldId != null) {
            throw HoglakeException.Validation(
                "cannot rename table '${state.name}': it has the object-prefix layout, and its name is part of " +
                    "every file's path",
            )
        }
        tx.expectZero(
            "SELECT COUNT(*) FROM table_versions WHERE namespace_id = ? AND name = ? " +
                "AND end_snapshot IS NULL AND table_id <> ?",
            namespaceId,
            op.newName,
            t.tableId,
        ) { CollidingNames.tableExists(op.newName, namespaceName) }
        // Another spelling of a live table, and a live view in any
        // spelling, are staged. The table itself is excluded by ID, so a
        // rename that changes only its own case is legal.
        state.staged += store.stageTableName(catalog, tx, namespaceId, namespaceName, op.newName, selfId = t.tableId)
        endOrDeleteVersionRow(tx, t.tableId)
        insertVersion(tx, t.tableId, namespaceId, namespaceName, op.newName, state.comment, state.properties)
        // The identity row's namespace/name are the head cache.
        tx.affectOne(
            "UPDATE tables SET name = ? WHERE id = ?",
            op.newName,
            t.tableId,
        ) { HoglakeException.NotFound("table '$namespaceName.${t.name}' in catalog") }
        state.name = op.newName
    }

    private fun setPartitionSpec(
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.SetPartitionSpec,
    ) {
        state.objectPrefixFieldId?.let { fieldId ->
            if (ObjectPrefix.keyIndex(op.fields, fieldId) == null) {
                val name = state.cols.single { it.fieldId == fieldId }.def.name
                throw HoglakeException.Validation(
                    "set_partition_spec must keep exactly one identity field on '$name' (field_id $fieldId): it " +
                        "is the table's object-prefix field, and every file's path is named by its value",
                )
            }
        }
        AlterService.validatePartitionFields(state.cols, op.fields)
        // AlterService.endOrDeleteSpec: a spec begun by an earlier op of
        // this same alter was never visible, so it is deleted (and its id
        // freed for the next MAX + 1, as on Postgres); otherwise the live
        // spec is ended. Ending a same-snapshot row instead would leave an
        // empty interval and burn an id the Postgres path reuses.
        tx.add(
            "DELETE FROM partition_specs WHERE table_id = ? AND end_snapshot IS NULL " +
                "AND begin_snapshot = ${HogliteSchema.HEAD_SQL}",
            t.tableId,
        )
        tx.add(
            "UPDATE partition_specs SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                "WHERE table_id = ? AND end_snapshot IS NULL",
            t.tableId,
        )
        if (state.specInsertedHere) {
            state.maxSpecId -= 1
            state.specInsertedHere = false
        }
        if (op.fields.isEmpty()) {
            state.spec = null
            return
        }
        tx.add(
            "INSERT INTO partition_specs(table_id, spec_id, fields_json, begin_snapshot) " +
                "VALUES (?, (SELECT COALESCE(MAX(spec_id), 0) + 1 FROM partition_specs WHERE table_id = ?), " +
                "?, ${HogliteSchema.HEAD_SQL})",
            t.tableId,
            t.tableId,
            store.json.writeValueAsString(op.fields),
        )
        // The new id is max+1 computed in-transaction; the receipt wants the
        // value, planned from the same max (see maxSpecId).
        state.maxSpecId += 1
        state.specInsertedHere = true
        state.spec = PartitionSpec(state.maxSpecId, op.fields)
    }

    /**
     * AlterService.setObjectPrefixField, ported: same rules, same order,
     * same messages. The emptiness rule is read here for the refusal
     * order AND re-asserted as an in-transaction guard: a commit landing
     * between this read and the transaction would otherwise leave a file
     * that predates the layout. (The converse race — a commit planned
     * before the option and landing after — fails its per-table schema
     * fence, which this alter bumps, and replans against the layout.)
     */
    private fun setObjectPrefixField(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.SetObjectPrefixField,
    ) {
        val located = requireColumn(state, op.name)
        val col = located.column
        if (located.parent != null) {
            throw HoglakeException.Validation(
                "set_object_prefix_field: '${op.name}' is a nested field; the object-prefix field must be a " +
                    "top-level column",
            )
        }
        if (col.def.type !in ObjectPrefix.ALLOWED_TYPES) {
            throw HoglakeException.Validation(
                "set_object_prefix_field: '${op.name}' is '${col.def.type.wire}'; the object-prefix field must " +
                    "be one of ${ObjectPrefix.ALLOWED_TYPES.map { it.wire }.sorted()}",
            )
        }
        val current = state.objectPrefixFieldId
        if (current == col.fieldId) return
        if (current != null) {
            val name = state.cols.single { it.fieldId == current }.def.name
            throw HoglakeException.Validation(
                "set_object_prefix_field: the table's object-prefix field is already '$name', and it cannot " +
                    "be changed",
            )
        }
        if (ObjectPrefix.keyIndex(state.spec?.fields.orEmpty(), col.fieldId) == null) {
            throw HoglakeException.Validation(
                "set_object_prefix_field: the partition spec must have exactly one identity field on " +
                    "'${op.name}' (field_id ${col.fieldId}); set one first, in this request or an earlier one",
            )
        }
        val notEmpty = {
            HoglakeException.Validation(
                "set_object_prefix_field: the table has live data files or deletion vectors; the option can " +
                    "only be set on an empty table, so that no file predates the layout",
            )
        }
        val live =
            store.queryCatalog(catalog, TABLE_LIVE_OBJECTS_SQL, t.tableId, t.tableId).firstRow()!![0].asLong()
        if (live > 0) throw notEmpty()
        tx.expectZero(TABLE_LIVE_OBJECTS_SQL, t.tableId, t.tableId) { notEmpty() }
        tx.add(
            "INSERT INTO table_layouts(table_id, begin_snapshot, object_prefix_field_id) " +
                "VALUES (?, ${HogliteSchema.HEAD_SQL}, ?)",
            t.tableId,
            col.fieldId,
        )
        state.objectPrefixFieldId = col.fieldId
    }

    private fun setSortOrder(
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        state: TableState,
        op: AlterOp.SetSortOrder,
    ) {
        AlterService.validateSortFields(state.cols, op.fields)
        // An intermediate spec in this alter was never visible; free its id.
        tx.add(
            "DELETE FROM sort_specs WHERE table_id = ? AND end_snapshot IS NULL " +
                "AND begin_snapshot = ${HogliteSchema.HEAD_SQL}",
            t.tableId,
        )
        tx.add(
            "UPDATE sort_specs SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                "WHERE table_id = ? AND end_snapshot IS NULL",
            t.tableId,
        )
        if (state.sortInsertedHere) {
            state.maxSortId -= 1
            state.sortInsertedHere = false
        }
        if (op.fields.isEmpty()) {
            state.sortSpec = null
            return
        }
        tx.add(
            "INSERT INTO sort_specs(table_id, spec_id, fields_json, begin_snapshot) " +
                "VALUES (?, (SELECT COALESCE(MAX(spec_id), 0) + 1 FROM sort_specs WHERE table_id = ?), " +
                "?, ${HogliteSchema.HEAD_SQL})",
            t.tableId,
            t.tableId,
            store.json.writeValueAsString(op.fields),
        )
        state.maxSortId += 1
        state.sortInsertedHere = true
        // The actual begin snapshot is assigned from the transaction readback.
        state.sortSpec = SortSpec(state.maxSortId, op.fields, 0)
    }

    // ---- row lifecycle helpers -------------------------------------------

    /**
     * Retire a field's live column row at this transaction's snapshot:
     * delete it if it was OPENED by this same transaction (never
     * visible), else end it.
     */
    private fun endOrDeleteColumnRow(
        tx: HogliteTx,
        tableId: Long,
        fieldId: Long,
    ) {
        tx.add(
            "DELETE FROM columns WHERE table_id = ? AND field_id = ? " +
                "AND begin_snapshot = ${HogliteSchema.HEAD_SQL}",
            tableId,
            fieldId,
        )
        tx.add(
            "UPDATE columns SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                "WHERE table_id = ? AND field_id = ? AND end_snapshot IS NULL",
            tableId,
            fieldId,
        )
    }

    /** Insert one column VERSION row (node only — children keep their own rows). */
    private fun insertColumnVersion(
        tx: HogliteTx,
        tableId: Long,
        col: Column,
        parentFieldId: Long?,
    ) {
        tx.add(
            "INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, " +
                "type_params_json, nullable, comment, begin_snapshot) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
            tableId,
            col.fieldId,
            parentFieldId,
            col.ordinal,
            col.def.name,
            col.def.type.wire,
            col.def.typeParams?.let { store.json.writeValueAsString(it) },
            if (col.def.nullable) 1L else 0L,
            col.def.comment,
        )
    }

    /** Insert a whole new subtree's column rows (add_column). */
    private fun insertSubtree(
        tx: HogliteTx,
        tableId: Long,
        root: Column,
        rootParent: Long?,
    ) {
        fun walk(
            col: Column,
            parent: Long?,
        ) {
            insertColumnVersion(tx, tableId, col, parent)
            col.children.forEach { walk(it, col.fieldId) }
        }
        walk(root, rootParent)
    }

    private fun endOrDeleteVersionRow(
        tx: HogliteTx,
        tableId: Long,
    ) {
        tx.add(
            "DELETE FROM table_versions WHERE table_id = ? AND begin_snapshot = ${HogliteSchema.HEAD_SQL}",
            tableId,
        )
        tx.add(
            "UPDATE table_versions SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                "WHERE table_id = ? AND end_snapshot IS NULL",
            tableId,
        )
    }

    private fun insertVersion(
        tx: HogliteTx,
        tableId: Long,
        namespaceId: Long,
        namespace: String,
        name: String,
        comment: String?,
        properties: Map<String, String>,
    ) {
        tx.add(
            "INSERT INTO table_versions(table_id, namespace_id, namespace, name, comment, properties_json, " +
                "begin_snapshot) VALUES (?, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
            tableId,
            namespaceId,
            namespace,
            name,
            comment,
            store.json.writeValueAsString(properties),
        )
    }

    /**
     * The field-id guard for add/rename column: refuse (409
     * `idless_files_present`) while any LIVE file of the table is
     * flagged missing_field_ids. A guard INSIDE the transaction, so a
     * hydrator flag landing mid-alter refuses it rather than racing it.
     */
    private fun requireFieldIds(
        catalog: String,
        tx: HogliteTx,
        t: HogliteCatalogStore.TableRow,
        action: String,
    ) {
        val idlessLive =
            store.queryCatalog(
                catalog,
                "SELECT COUNT(*) FROM files WHERE table_id = ? AND missing_field_ids = 1 " +
                    "AND end_snapshot IS NULL",
                t.tableId,
            ).firstRow()!![0].asLong()
        tx.expectZero(
            "SELECT COUNT(*) FROM files WHERE table_id = ? AND missing_field_ids = 1 " +
                "AND end_snapshot IS NULL",
            t.tableId,
        ) {
            HoglakeException.IdlessFilesPresent(
                "$action: $idlessLive id-less live data file(s) bind columns by name; " +
                    "rewrite (compact) or retire them first",
            )
        }
    }

    /**
     * Stage a column fold collision found in memory against the live
     * columns read at the plan head (which the schema fence pins): thrown
     * now with the flag on, reported once the alter commits with it off.
     */
    private fun stageColumn(
        site: CollidingNames.Site,
        state: TableState,
        refusal: () -> HoglakeException,
    ) {
        if (store.collidingNames.refuse) site.found(CollidingNames.Kind.COLUMN, refusal)
        state.staged += { site.found(CollidingNames.Kind.COLUMN, refusal) }
    }

    // ---- the pure forest walkers (AlterService's, one copy each) ---------

    private fun requireColumn(
        state: TableState,
        path: String,
    ): Located {
        val shown = Identifiers.cap(path)
        val segments = path.split('.')
        if (segments.any { it.isEmpty() }) {
            throw HoglakeException.Validation(
                "invalid column path '$shown': a path is dot-separated column names, none empty",
            )
        }
        var siblings = state.cols
        var parent: Column? = null
        var current: Column? = null
        val stored = mutableListOf<String>()
        for ((i, segment) in segments.withIndex()) {
            if (i > 0) {
                val container =
                    current ?: throw HoglakeException.Validation("column '$shown' does not exist")
                assertStructInterior(container, segments.take(i).joinToString("."), path)
                parent = container
                siblings = container.children
            }
            val candidates = siblings.filter { it.def.name == segment }
            if (candidates.size > 1) {
                throw HoglakeException.Validation(
                    "column path '$shown' is ambiguous: ${candidates.size} live columns are named " +
                        "'$segment' here (field ids ${candidates.map { it.fieldId }.sorted()}); " +
                        "the catalog is inconsistent and this ALTER will not guess",
                )
            }
            // By fold (docs/identifier-case.md, "Resolution"): the exact
            // spelling, else the one fold-equal sibling, else ambiguous.
            current =
                NameResolution.among("column", segment, siblings, state.where) { it.def.name }
                    ?: throw HoglakeException.Validation(
                        if (i == 0) {
                            "column '$shown' does not exist"
                        } else {
                            "column '$shown' does not exist: struct " +
                                "'${segments.take(i).joinToString(".")}' has no field " +
                                "'${Identifiers.cap(segment)}'"
                        },
                    )
            stored += current.def.name
        }
        return Located(current!!, parent, stored.joinToString("."))
    }

    /** AlterService.resolveVariantShredding: the addressed column and its new `type_params`, or the refusal. */
    private fun resolveVariantShredding(
        state: TableState,
        op: AlterOp.SetVariantShredding,
    ): Pair<Located, Map<String, Any?>?> {
        val located = requireColumn(state, op.name)
        val params =
            VariantShredding.alteredTypeParams(
                located.column.def,
                op.name,
                nested = located.parent != null,
                op.shredding,
            )
        return located to params
    }

    /** Whether [op], validated, re-declares what its column declares in [state]. */
    private fun unchangedVariantShredding(
        state: TableState,
        op: AlterOp.SetVariantShredding,
    ): Boolean {
        val (located, _) = resolveVariantShredding(state, op)
        return VariantShredding.same(located.column.def.typeParams, op.shredding)
    }

    private fun requireStructParentLocated(
        state: TableState,
        path: String,
    ): Located {
        val located = requireColumn(state, path)
        assertStructInterior(located.column, path, path)
        return located
    }

    private fun assertStructInterior(
        container: Column,
        containerPath: String,
        fullPath: String,
    ) {
        if (container.def.type == ColType.STRUCT) return
        if (container.def.type.isNested) {
            throw HoglakeException.Validation(
                "cannot address '${Identifiers.cap(fullPath)}': " +
                    "'$containerPath' is a '${container.def.type.wire}', " +
                    "and list/map internals (element, key, value) cannot be added, dropped or " +
                    "renamed — only struct fields can",
            )
        }
        throw HoglakeException.Validation(
            "cannot address '${Identifiers.cap(fullPath)}': " +
                "'$containerPath' is '${container.def.type.wire}', not a struct",
        )
    }

    private fun depthOf(
        state: TableState,
        node: Column,
    ): Int = AlterService.findChain(state.cols, node.fieldId, emptyList())?.size ?: 1

    private fun replaceNode(
        siblings: List<Column>,
        fieldId: Long,
        transform: (Column) -> Column,
    ): List<Column> =
        siblings.map { c ->
            when {
                c.fieldId == fieldId -> transform(c)
                c.children.isEmpty() -> c
                else -> c.copy(children = replaceNode(c.children, fieldId, transform))
            }
        }

    private companion object {
        /** Jackson's encoding of a ByteArray, which is how `stats_json` stores a bound. */
        val BASE64: Base64.Encoder = Base64.getEncoder()

        /** Widened entries per statement: a few hundred KB of argument, well under hoglited's caps. */
        const val BOUND_PATCHES_PER_STATEMENT = 5000

        /**
         * Widened entries per write of one file: `json_set` then takes 101
         * arguments, under SQLite's default 127-argument function cap.
         */
        const val BOUND_ENTRIES_PER_WRITE = 25

        /** setObjectPrefixField's emptiness probe: live data files plus live deletion vectors. */
        const val TABLE_LIVE_OBJECTS_SQL =
            "SELECT (SELECT COUNT(*) FROM files WHERE table_id = ? AND end_snapshot IS NULL) + " +
                "(SELECT COUNT(*) FROM dvs WHERE table_id = ? AND end_snapshot IS NULL)"
    }
}
