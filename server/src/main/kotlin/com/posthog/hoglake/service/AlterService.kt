package com.posthog.hoglake.service

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.BoundReencode
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.SortSpec
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.model.allNodes
import com.posthog.hoglake.model.boundReencodeFor
import com.posthog.hoglake.model.canPromoteTo
import com.posthog.hoglake.model.icebergType
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.persistence.LayoutRepo
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.SnapshotRepo
import com.posthog.hoglake.persistence.SortRepo
import com.posthog.hoglake.persistence.SpecRepo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.TableRow
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import java.util.UUID

/**
 * Schema evolution: one ALTER request is one DDL commit. The whole op
 * list applies atomically in a single transaction under the per-catalog
 * commit lock, minting exactly one snapshot with exactly one
 * `table_altered` change row regardless of op count.
 *
 * Ops apply IN ORDER against the evolving table state: each op is
 * validated against the shape produced by the ops before it, so e.g.
 * `[add c2, rename c2 -> c3]` works in one request and `[drop x,
 * rename x -> y]` fails Validation on the second op.
 *
 * Versioned-row mechanics follow the schema's rule (visible at S iff
 * begin_snapshot <= S AND (end_snapshot IS NULL OR S < end_snapshot)):
 * a mutation ends the live row at the new snapshot and inserts a
 * replacement beginning there. When an op mutates a row that an earlier
 * op in the SAME request created (begin_snapshot == new snapshot), the
 * row is deleted instead of ended — it was never visible at any
 * snapshot, and end == begin would violate the schema CHECK.
 */
class AlterService(
    private val jdbi: Jdbi,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this service stages the
     * refusal of a name that collides with a live sibling after ASCII
     * case folding. See [CollidingNames].
     */
    internal val collidingNames: CollidingNames = CollidingNames(),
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
            if (ops.isEmpty()) {
                throw HoglakeException.Validation("ops must contain at least one operation")
            }
            jdbi.inTransactionUnchecked { h ->
                val cat =
                    CatalogRepo.findByName(h, catalog)
                        ?: throw HoglakeException.NotFound("catalog '$catalog'")
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                val ns =
                    NamespaceRepo.findLiveByName(h, cat.catalogId, namespace)
                        ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                namespaceFence?.check(ns)
                val t =
                    TableRepo.findLive(h, cat.catalogId, ns.namespaceId, table)
                        ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")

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
                    val head = CatalogRepo.findByName(h, catalog)!!
                    if (readSnapshot < 0 || readSnapshot > head.headSnapshotId) {
                        throw HoglakeException.Validation("read_snapshot must be between zero and catalog head")
                    }
                    if (readSnapshot < head.earliestSnapshotId) {
                        throw HoglakeException.Expired("read_snapshot is below the expiry floor")
                    }
                    val changed =
                        h.createQuery(
                            """
                            SELECT EXISTS (SELECT 1 FROM hog_snapshot_change
                            WHERE catalog_id = :catalog AND object_id = :table
                              AND snapshot_id > :snapshot AND kind IN ('table_altered', 'table_dropped'))
                            """,
                        ).bind("catalog", cat.catalogId).bind("table", t.tableId)
                            .bind("snapshot", readSnapshot).mapTo(Boolean::class.java).one()
                    if (changed) {
                        // The same typed refusal the commit path gives, and
                        // for the same reason: this request's read_snapshot
                        // is fixed, so replaying it can only be refused
                        // again. (A subclass of CommitConflict, so a client
                        // that only knows the old class is unaffected.)
                        throw HoglakeException.DdlSinceReadSnapshot(
                            "concurrent DDL since snapshot $readSnapshot on table(s): " +
                                "${ns.name}.${t.name}; re-read the table and re-issue the alter, " +
                                "replaying this request cannot succeed",
                            tables = listOf("${ns.name}.${t.name}"),
                            readSnapshot = readSnapshot,
                        )
                    }
                }
                // Live shape as of the head, read under the lock: no commit
                // or DDL can move it until this transaction ends, so it is
                // the pre-alter head whether or not a snapshot is minted.
                val head = CatalogRepo.findByName(h, catalog)!!.headSnapshotId
                val state =
                    TableState(
                        catalogName = cat.name,
                        ns = ns,
                        cols = TableRepo.columnsAt(h, cat.catalogId, t.tableId, head),
                        name = t.name,
                        comment = t.comment,
                        properties = t.properties,
                        spec = SpecRepo.specAt(h, cat.catalogId, t.tableId, head),
                        sortSpec = SortRepo.sortSpecAt(h, cat.catalogId, t.tableId, head),
                        objectPrefixFieldId = LayoutRepo.layoutAt(h, cat.catalogId, t.tableId, head),
                    )

                // A request of nothing but set_variant_shredding ops that
                // each re-declare what their column already declares mints
                // NO snapshot: see setVariantShredding. Decided here, before
                // the allocation, because every other op writes under the
                // allocated snapshot; and exact, because no op in such a
                // request changes the state the next one is judged against.
                // Each op is still resolved and validated, so a bad one is
                // the same 422 it would be in a request that commits.
                if (ops.all { it is AlterOp.SetVariantShredding && unchangedVariantShredding(state, it) }) {
                    val noop = receipt(h, cat.catalogId, t, ns.name, state, head, exact = false)
                    if (maxResponseBytes != null) {
                        TableResponseBudget.checkLocalTable(
                            maxResponseBytes,
                            ns,
                            noop.name,
                            noop.columns,
                            tableId = noop.tableId,
                            tableUuid = noop.tableUuid,
                            readSnapshotId = noop.readSnapshotId,
                        )
                    }
                    return@inTransactionUnchecked noop
                }

                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                check(alloc.snapshotId == head + 1) { "head moved under the commit lock: $head -> ${alloc.snapshotId}" }
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.TABLE_ALTERED,
                    t.tableId,
                )
                for (op in ops) {
                    applyOp(h, cat.catalogId, t.tableId, ns.namespaceId, alloc.snapshotId, state, op)
                }
                val result = receipt(h, cat.catalogId, t, ns.name, state, alloc.snapshotId, exact = true)
                if (maxResponseBytes != null) {
                    TableResponseBudget.checkLocalTable(
                        maxResponseBytes,
                        ns,
                        result.name,
                        result.columns,
                        tableId = result.tableId,
                        tableUuid = result.tableUuid,
                        readSnapshotId = result.readSnapshotId,
                    )
                }
                result
            }
        }

    /**
     * The alter's receipt: the table as [state] left it, resolved at
     * [snapshot] — the alter's own snapshot, or the unmoved head when the
     * request changed nothing.
     *
     * [exact] totals (a changing alter) are `FileRepo.aggregateAt`, which
     * STAYS EXACT, deliberately (#232): this is the only other server
     * caller of it, and it cannot use the maintenance sampler's totals,
     * because the snapshot it must answer for was allocated in THIS
     * transaction, so no published generation can have seen it. It is
     * also the right trade on cost — a DDL receipt is rare (a schema
     * change, not a flush) and already pays for the per-catalog commit
     * lock, beside which one aggregate is noise. The freshness fields
     * stay null: an exact number has no age.
     *
     * A no-op receipt (`exact = false`) has neither justification: it
     * answers for the head a GET would answer for, and a reconcile script
     * is invited to issue it on every deploy — a scan of every live file
     * row under the commit lock, with every commit on the catalog waiting,
     * for a request that changed nothing. So it answers as a head GET
     * does: the sampler's totals with their freshness fields
     * ([sampledTotals], one indexed row read), or no totals at all while
     * the sampler has none — null, never 0.
     */
    private fun receipt(
        h: Handle,
        catalogId: Long,
        t: TableRow,
        namespace: String,
        state: TableState,
        snapshot: Long,
        exact: Boolean,
    ): TableInfo {
        val agg = if (exact) FileRepo.aggregateAt(h, catalogId, t.tableId, snapshot) else null
        val sampled = if (exact) null else sampledTotals(h, catalogId, t.tableId)
        return TableInfo(
            tableId = t.tableId,
            tableUuid = t.tableUuid,
            namespace = namespace,
            name = state.name,
            comment = state.comment,
            properties = state.properties,
            columns = state.cols.sortedBy { it.ordinal },
            // The snapshot this TableInfo is resolved at.
            readSnapshotId = snapshot,
            recordCount = agg?.recordCount ?: sampled?.recordCount,
            fileCount = agg?.fileCount ?: sampled?.fileCount,
            fileSizeBytes = agg?.fileSizeBytes ?: sampled?.fileSizeBytes,
            totalsSnapshotId = sampled?.snapshotId,
            totalsAsOf = sampled?.asOf,
            partitionSpec = state.spec,
            sortSpec = state.sortSpec,
            // Top-level by construction, and present: the field can
            // be neither dropped nor renamed while the option is on.
            objectPrefixField =
                state.objectPrefixFieldId?.let { id -> state.cols.single { it.fieldId == id }.def.name },
            snapshotId = snapshot,
        )
    }

    /** Audit-detail summary of an op list: op kinds with counts, in order of first appearance. */
    private fun summarize(ops: List<AlterOp>): String =
        ops.groupingBy { it::class.simpleName ?: "Op" }
            .eachCount()
            .entries
            .joinToString(",") { (kind, n) -> if (n == 1) kind else "${kind}x$n" }

    // ---- op application --------------------------------------------------

    /**
     * The evolving in-request view of the table's live shape. [cols] is
     * the column FOREST (top-level columns, each container carrying its
     * children), rebuilt rather than mutated — the tree is immutable, so
     * every op produces a new forest.
     */
    private class TableState(
        /** The catalog's name: where this request's fold collisions are counted ([CollidingNames]). */
        val catalogName: String,
        /** The table's namespace, resolved: its STORED name is what messages and refusals quote. */
        val ns: NamespaceInfo,
        var cols: List<Column>,
        var name: String,
        var comment: String?,
        var properties: Map<String, String>,
        var spec: PartitionSpec?,
        var sortSpec: SortSpec?,
        /** The object-prefix field's id (`hog_table_layout`); null = the option is off. */
        var objectPrefixFieldId: Long?,
    )

    /** A column found by dotted path, with the chain that reached it. */
    private class Located(
        val column: Column,
        /** null when [column] is top-level. */
        val parent: Column?,
    )

    private fun applyOp(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        namespaceId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp,
    ) = when (op) {
        is AlterOp.AddColumn -> addColumn(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.DropColumn -> dropColumn(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.RenameColumn -> renameColumn(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.PromoteColumn -> promoteColumn(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.RenameTable ->
            renameTable(h, catalogId, tableId, namespaceId, snapshot, state, op)
        is AlterOp.SetPartitionSpec -> setPartitionSpec(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.SetSortOrder -> setSortOrder(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.SetObjectPrefixField -> setObjectPrefixField(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.SetVariantShredding -> setVariantShredding(h, catalogId, tableId, snapshot, state, op)
        is AlterOp.SetColumnComment -> {
            TableMetadata.validateComment(op.comment)
            val located = requireColumn(state, op.name)
            val col = located.column
            val updated = col.copy(def = col.def.copy(comment = op.comment))
            endOrDeleteColumnRow(h, catalogId, tableId, col.fieldId, snapshot)
            TableRepo.insertColumns(
                h,
                catalogId,
                tableId,
                snapshot,
                listOf(updated.copy(children = emptyList())),
                located.parent?.fieldId,
            )
            state.cols = replaceNode(state.cols, col.fieldId) { updated }
        }
        is AlterOp.SetTableComment -> {
            TableMetadata.validateComment(op.comment)
            state.comment = op.comment
            rewriteMetadata(h, catalogId, tableId, namespaceId, snapshot, state)
        }
        is AlterOp.SetProperties -> {
            TableMetadata.validateProperties(op.properties)
            state.properties = op.properties.toMap()
            rewriteMetadata(h, catalogId, tableId, namespaceId, snapshot, state)
        }
    }

    /**
     * Add a column, either at top level or as a new field of an
     * existing STRUCT ([AlterOp.AddColumn.parent], a dotted path).
     *
     * The new column may itself be nested: the whole subtree is
     * validated (shape, synthetic names, depth — measured from the
     * graft point, so adding a 3-deep struct into a 6-deep one is
     * refused exactly like declaring a 9-deep column would be) and its
     * ids are allocated depth-first in one go.
     *
     * Adding into a LIST or a MAP is refused: Iceberg has no "add a
     * field to a list", and the only thing a list HAS is its element.
     */
    private fun addColumn(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.AddColumn,
    ) {
        val parent = op.parent?.let { requireStructParent(state, it) }
        val siblings = parent?.children ?: state.cols
        // The NEW name is capped — it reaches here before
        // ColumnTrees.validate, so the identifier pattern has not
        // applied to it. The PARENT is not: `where` is non-empty only
        // when requireStructParent above resolved every segment, and it
        // quotes the STORED spelling of each, so it is already bounded,
        // and clipping it is the over-application this sweep exists to
        // remove.
        val where = if (op.parent == null) "" else " of struct '${storedPath(state, op.parent)}'"
        if (siblings.any { it.def.name == op.def.name }) {
            throw HoglakeException.Validation(
                "column '${Identifiers.cap(op.def.name)}'$where already exists",
            )
        }
        // existingNodes makes the node cap a cap on the POST-GRAFT
        // total. Capping the addition alone would be no cap at all: the
        // caller simply adds again. The site stages the new subtree's own
        // fold collisions and a `_hog` prefix in another case.
        val colliding = collidingNames.at(state.catalogName, tableId, CollidingNames.Parent.TABLE)
        ColumnTrees.validate(
            listOf(op.def),
            depthOffset = parent?.let { depthOf(state, it) } ?: 0,
            existingNodes = state.cols.allNodes().size,
            colliding = colliding,
        )
        // A live sibling fold-equal to the new name, after the shape check
        // so the name has met the identifier policy.
        siblings.firstOrNull { Identifiers.foldEquals(it.def.name, op.def.name) }?.let { other ->
            colliding.found(CollidingNames.Kind.COLUMN) { CollidingNames.columnExists(other.def.name, where) }
        }
        // After the shape check (so the walk below sees a legal tree and
        // every name it quotes has met the identifier policy) and before
        // any file-state query or id allocation: an added column must be
        // nullable at every node. See [requireAddedSubtreeNullable].
        requireAddedSubtreeNullable(op)
        // A name-bound file may already contain the added name (for example
        // after DROP + ADD). Without field IDs its old values would become
        // values of this new column instead of nulls. The guard refuses
        // while a file PROVEN id-less (missing_field_ids) is live; a file
        // whose footer nobody has read is trusted, the way every
        // inline-stats file always was — see requireFieldIds.
        requireFieldIds(h, catalogId, tableId, "cannot add column '${op.def.name}'")
        val count = ColumnTrees.nodeCount(listOf(op.def))
        val firstFieldId = TableRepo.allocateFieldIds(h, catalogId, tableId, count)
        val assigned = ColumnTrees.assignFieldIds(listOf(op.def), firstFieldId).single()
        val col = assigned.copy(ordinal = (siblings.maxOfOrNull { it.ordinal } ?: -1) + 1)
        TableRepo.insertColumns(h, catalogId, tableId, snapshot, listOf(col), parent?.fieldId)
        state.cols =
            if (parent == null) {
                state.cols + col
            } else {
                replaceNode(state.cols, parent.fieldId) { it.copy(children = it.children + col) }
            }
    }

    /**
     * Refuse an add_column whose subtree declares ANY node required
     * (`nullable=false`): the added column itself, a field added into a
     * struct `parent`, or a child at any depth inside an added
     * container.
     *
     * hoglake has no column defaults — nothing like Iceberg v3's
     * `initial-default` / `write-default`; a hog_column row is name,
     * type, type_params, nullable, ordinal, comment — so every file
     * written before the alter reads NULL for the new column, and a
     * schema that declares it required is a lie about those files.
     * Readers that trust the flag (Arrow/DuckDB non-nullable fields,
     * Iceberg federation) misbehave on them, and compaction's rewriter
     * fills a column an input lacks with nulls, so compacted output
     * would carry NULLs under a required column. Iceberg v2's rule is
     * the same: "added columns must be optional". A v3-style
     * initial-default would relax this; until one exists, refuse.
     *
     * UNCONDITIONAL, even on a table with no live files: the rule is
     * then one sentence rather than a file-state query whose answer can
     * change between the check and the commit (a pending file's id
     * state is unknown; a file committed concurrently is not yet
     * visible), and a required column is still expressible at
     * create_table, where no earlier file exists.
     *
     * The one exception is a MAP's `key` NODE: [ColumnTrees.validate]
     * forces `key.nullable=false` (Iceberg map keys are non-nullable), so
     * exempting that node is the only way a map is addable at all. The
     * exemption stops there: every other node — the map's `value`, a
     * list's `element`, every struct field, and the fields of a
     * STRUCT-typed key — is checked uniformly.
     *
     * The ORDER is deliberate: this runs after the duplicate-sibling
     * check and [ColumnTrees.validate], and before [requireFieldIds], so
     * "already exists", the identifier policy and the depth cap answer
     * first, and the quoted path is bounded by construction (every
     * non-synthetic name has met the identifier policy, synthetic names
     * are the literal element/key/value, depth is capped, and
     * `op.parent` was resolved against stored names by
     * [requireStructParent]); and a required column is refused as a 422
     * before any file-state query could answer 409 for it.
     */
    private fun requireAddedSubtreeNullable(op: AlterOp.AddColumn) {
        val top = op.parent?.let { "$it.${op.def.name}" } ?: op.def.name

        fun walk(
            def: ColumnDef,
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

    /**
     * Drop a column — top-level, or a field of a struct by dotted path.
     * The whole SUBTREE goes: a dropped struct takes its fields with it,
     * and each of their versioned rows is retired at [snapshot].
     *
     * A field of a list or a map cannot be dropped (there is nothing
     * left of a list without its element); the path resolver refuses to
     * address one at all.
     */
    private fun dropColumn(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.DropColumn,
    ) {
        val located = requireColumn(state, op.name)
        val col = located.column
        val parent = located.parent
        if (parent == null && state.cols.size == 1) {
            throw HoglakeException.Validation(
                "cannot drop '${op.name}': it is the last column",
            )
        }
        if (parent != null && parent.children.size == 1) {
            throw HoglakeException.Validation(
                "cannot drop '${op.name}': it is the last field of struct '${parent.def.name}', " +
                    "and a struct with no fields has no representation in parquet or Iceberg",
            )
        }
        // The whole subtree's ids, not just this node's: a partition or
        // sort source hiding inside the dropped struct is exactly as
        // fatal as the struct itself being one.
        val doomed = col.selfAndDescendants().map { it.fieldId }.toSet()
        // Ahead of the spec guard, which would also refuse it (the field
        // is an identity source), for the message: the reason the column
        // must stay is the layout, and dropping the spec field first does
        // not help.
        if (state.objectPrefixFieldId?.let { it in doomed } == true) {
            throw HoglakeException.Validation(
                "cannot drop column '${op.name}': it is the table's object-prefix field, which every file's " +
                    "path depends on and which cannot be unset",
            )
        }
        val spec = state.spec
        spec?.fields?.firstOrNull { it.sourceFieldId in doomed }?.let { f ->
            throw HoglakeException.Validation(
                dropBlockedMessage(op.name, col, f.sourceFieldId, "partition spec"),
            )
        }
        val sortSpec = state.sortSpec
        sortSpec?.fields?.firstOrNull { it.sourceFieldId in doomed }?.let { f ->
            throw HoglakeException.Validation(
                dropBlockedMessage(op.name, col, f.sourceFieldId, "sort order"),
            )
        }
        for (id in doomed) endOrDeleteColumnRow(h, catalogId, tableId, id, snapshot)
        state.cols =
            if (parent == null) {
                state.cols.filter { it.fieldId != col.fieldId }
            } else {
                replaceNode(state.cols, parent.fieldId) { p ->
                    p.copy(children = p.children.filter { it.fieldId != col.fieldId })
                }
            }
    }

    private fun dropBlockedMessage(
        path: String,
        dropped: Column,
        sourceFieldId: Long,
        what: String,
    ): String =
        if (sourceFieldId == dropped.fieldId) {
            "cannot drop column '$path': it is a source of the live $what"
        } else {
            "cannot drop column '$path': field_id $sourceFieldId inside it " +
                "is a source of the live $what"
        }

    private fun renameColumn(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.RenameColumn,
    ) {
        val colliding = collidingNames.at(state.catalogName, tableId, CollidingNames.Parent.TABLE)
        Identifiers.validateColumn(op.to, colliding = colliding)
        val located = requireColumn(state, op.from)
        val col = located.column
        // The field's NAME is in every file's path (`<name>=<value>/`), and
        // the layout is checked against the live name, so a rename would
        // strand every file already written.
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
        // Fold-equal to a sibling OTHER than this column, by field id: a
        // rename that changes only this column's case passes.
        siblings.firstOrNull { it.fieldId != col.fieldId && Identifiers.foldEquals(it.def.name, op.to) }?.let { other ->
            colliding.found(CollidingNames.Kind.COLUMN) { CollidingNames.columnExists(other.def.name, where) }
        }
        // The field-id contract guard: files whose parquet schema carries
        // no field ids bind columns by NAME. Renaming while any such file
        // is live (visible at head) would silently NULL that column's
        // history in readers, so the rename is refused (409) until the
        // id-less files are compacted, expired, or otherwise retired.
        // Only a file the hydrator has PROVEN id-less counts
        // (missing_field_ids); a `pending` or `failed` file is trusted.
        // Until #445 the guard also refused over those, on the grounds
        // that an unread footer leaves the id state unknown — but a file
        // registered with client-shipped stats is never read either and
        // was never refused, so the clause verified only the deferred
        // path, and on a busy table with deferred stats (a new pending
        // file every flush, one sweep per HOGLAKE_HYDRATOR_INTERVAL_MS)
        // it refused forever and crash-looped the writer. See
        // requireFieldIds for what the flag is and is not.
        // RenameTable is unaffected — table binding rides table_uuid.
        requireFieldIds(h, catalogId, tableId, "cannot rename column '${op.from}' to '${op.to}'")
        endOrDeleteColumnRow(h, catalogId, tableId, col.fieldId, snapshot)
        // Only THIS row is rewritten; the children keep their own live
        // rows (and their parent_field_id, which is the stable field id,
        // not the version) — so renaming a struct does not churn its
        // fields' history.
        val renamed = col.copy(def = col.def.copy(name = op.to))
        TableRepo.insertColumns(
            h,
            catalogId,
            tableId,
            snapshot,
            listOf(renamed.copy(children = emptyList())),
            located.parent?.fieldId,
        )
        state.cols = replaceNode(state.cols, col.fieldId) { renamed }
    }

    /**
     * The field-id guard for `add_column` and `rename_column`: refuse
     * (409 `idless_files_present`) while any LIVE file of the table is
     * flagged `missing_field_ids`. Runs under the per-catalog commit
     * lock, so its cost is lock-held cost.
     *
     * WHAT THE FLAG IS. The hydrator's footer read sets it when a leaf
     * lacks `PARQUET:field_id`, and ONLY the hydrator sets it:
     * `CommitTail` inserts file rows without the column, so every file
     * lands at the column default (false). A file registered with
     * client-shipped stats is never claimed by the hydrator, so it never
     * gets a server-side field-id check at all and the flag stays false
     * for its whole life. The flag is therefore an AFTER-THE-FACT AUDIT
     * of the deferred-stats path, not a timely guard. Its lag is the
     * sweep's, and the sweep is a queue, not a scan: `CLAIM_PENDING_SQL`
     * walks each catalog's pending files in `data_file_id` order from
     * the lowest pending id each sweep (rows leave the pending index as
     * they resolve, so it looks like a continuation),
     * [com.posthog.hoglake.hydrator.Hydrator.DEFAULT_SWEEP_LIMIT] rows per
     * replica per HOGLAKE_HYDRATOR_INTERVAL_MS split evenly across the
     * catalogs with work (FOR UPDATE SKIP LOCKED keeps replicas
     * disjoint). A newly committed file therefore waits behind the
     * catalog's whole backlog — backlog / (limit × replicas) intervals
     * at best, slower on a busy instance, unbounded on a catalog whose
     * backlog grows (millrace's 24.7M on 2026-10-22 is ~250 replica-days
     * at 1,000 per 15 min) — and any number of renames can land in that
     * window. Once set the
     * flag holds: a `failed`
     * verdict that parsed the footer keeps it (`markFailed` writes the
     * verdict), a rehydrate leaves it alone, and only ending the row
     * (compaction, expiry, drop) takes the file out of the count.
     *
     * WHAT IT IS NOT. Until #445 the guard also refused while any live
     * file was `stats_state IN ('pending', 'failed')`, treating an unread
     * footer as id-less until proven otherwise. That clause protected
     * only the deferred-stats path — the inline-stats path, which is
     * every millpond file, was never checked and never refused — and on
     * a busy table it never cleared: a writer fleet flushing deferred
     * files every ~90 s keeps the table permanently non-empty of pending
     * files between 15-minute sweeps, so a client adding a column
     * retried the same 409 until its flush budget expired and the pod
     * restarted (#445). `failed` files are trusted the same way now,
     * which includes the pre-parse failure (object missing, over the
     * whole-object cap): `markFailed` with a null verdict COALESCEs the
     * flag to its current value, so such a file is unflagged and
     * unguarded, exactly as an inline-stats file is.
     *
     * COST. The count is a range over the V26 partial index
     * `hog_data_file_missing_field_ids (catalog_id, table_id) WHERE
     * missing_field_ids AND end_snapshot IS NULL`: O(flagged live files
     * of the table), a handful of pages on any instance, and zero rows
     * walked for a table with none. The OR'd statement this replaces
     * could not be served by a partial index at all (no BitmapOr was
     * chosen): measured, it was an Index Scan over `hog_data_file_live`
     * on `(catalog_id, table_id)` with the OR applied as a per-row
     * filter — the table's WHOLE live set under the lock, every
     * add_column and rename_column — or a Seq Scan of the manifest when
     * the planner went sequential. `AlterGuardPlanIntegrationTest` pins
     * the new plan.
     */
    private fun requireFieldIds(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        action: String,
    ) {
        val idlessLive =
            h.createQuery(REQUIRE_FIELD_IDS_SQL)
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .mapTo(Long::class.java)
                .one()
        if (idlessLive > 0) {
            throw HoglakeException.IdlessFilesPresent(
                "$action: $idlessLive id-less live data file(s) bind columns by name; " +
                    "rewrite (compact) or retire them first",
            )
        }
    }

    private fun promoteColumn(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.PromoteColumn,
    ) {
        val located = requireColumn(state, op.name)
        val col = located.column
        // Containers first, with their own reason: "cannot promote list
        // to long" is true but unhelpful, and the honest answer is that
        // a container has no promotion at all — not that this particular
        // target is wrong.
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
        endOrDeleteColumnRow(h, catalogId, tableId, col.fieldId, snapshot)
        val promoted = col.copy(def = col.def.copy(type = op.to))
        TableRepo.insertColumns(
            h,
            catalogId,
            tableId,
            snapshot,
            listOf(promoted.copy(children = emptyList())),
            located.parent?.fieldId,
        )
        state.cols = replaceNode(state.cols, col.fieldId) { promoted }
        // Field-id-keyed, so a struct LEAF re-encodes exactly like a
        // top-level column: nothing about the stats path knows or cares
        // that the column lives inside a struct.
        reencodeStatsOnPromote(h, catalogId, tableId, col.fieldId, col.def.type, op.to)
    }

    /**
     * Same-transaction stats re-encode for a width-changing promote:
     * existing hog_file_column_stats bounds for the column were written
     * in the OLD type's 4-byte Iceberg encoding; readers and compaction's
     * bound-merge decode bounds under the LIVE type (8 bytes after
     * int->long / float->double), so stale-width rows would either fail
     * decoding forever (the poison-group compaction wedge) or be skipped.
     * Values are preserved exactly — both promotions are lossless widens.
     *
     * Caveat, stated: a time-travel reader decoding these bounds at a
     * PRE-promote snapshot (column type still int/float there) sees
     * 8-byte encodings. Bounds are advisory pruning metadata, and the
     * head-correctness + never-wedge-compaction trade wins; clients that
     * cannot decode a bound must treat it as absent (the "NULL, never
     * guessed" contract's read-side dual).
     *
     * Bounded work: only this column's rows with 4-byte bounds, under the
     * catalog lock — promote is rare DDL. A hydrator sweep that read the
     * old type and has not committed its bounds is invisible to the scan
     * below; the promote stats fence ([Locks.acquirePromoteStatsFence],
     * #729) makes that sweep check them against the promoted type
     * before its COMMIT, or leave them pending if it cannot take the
     * fence (`Hydrator.writeNarrow`), and makes this scan wait out a
     * sweep's writes already under way. A compaction group
     * aggregated under the old type commits under the catalog lock too,
     * after this transaction, and widens its own bounds to the live type
     * there (`CompactionService.widenToLiveTypes`).
     *
     * Which promotions need this falls out of the facade mapping rather
     * than a list: bounds are stored in the MAPPED Iceberg type's
     * encoding, so a promotion re-encodes iff the mapped type changes
     * ([boundReencodeFor]). Over the matrix as it actually stands:
     *
     *  - FREE, both sides map to Iceberg int: int8 -> int16, int8 -> int,
     *    int16 -> int, uint8 -> uint16.
     *  - WIDENS 4 bytes to 8, int -> long: int8/int16/int -> long, and
     *    uint8/uint16 -> uint32 — note that last pair, where neither type
     *    name says "long" and a rule written over names would miss it.
     *  - WIDENS 4 to 8, float -> double: float -> double.
     *
     * Nothing else is promotable, so nothing else can reach here.
     */
    private fun reencodeStatsOnPromote(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        fieldId: Long,
        from: ColType,
        to: ColType,
    ) {
        val reencode = boundReencodeFor(from, to)
        if (reencode == BoundReencode.NONE) return
        Locks.acquirePromoteStatsFence(h, catalogId)

        data class Stale(val dataFileId: Long, val lower: ByteArray?, val upper: ByteArray?)

        val stale =
            h.createQuery(
                """
                SELECT s.data_file_id, s.lower_bound, s.upper_bound
                FROM hog_file_column_stats s
                JOIN hog_data_file f
                  ON f.catalog_id = s.catalog_id AND f.data_file_id = s.data_file_id
                WHERE s.catalog_id = :catalogId AND f.table_id = :tableId
                  AND s.field_id = :fieldId
                  AND (octet_length(s.lower_bound) = 4 OR octet_length(s.upper_bound) = 4)
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("fieldId", fieldId)
                .map {
                        rs,
                        _,
                    ->
                    Stale(rs.getLong("data_file_id"), rs.getBytes("lower_bound"), rs.getBytes("upper_bound"))
                }
                .list()
        if (stale.isEmpty()) return
        val batch =
            h.prepareBatch(
                """
                UPDATE hog_file_column_stats
                   SET lower_bound = :lower, upper_bound = :upper
                 WHERE catalog_id = :catalogId AND data_file_id = :dataFileId AND field_id = :fieldId
                """,
            )
        for (row in stale) {
            batch
                .bind("lower", row.lower?.let { IcebergSingleValue.widen(reencode, it) })
                .bind("upper", row.upper?.let { IcebergSingleValue.widen(reencode, it) })
                .bind("catalogId", catalogId)
                .bind("dataFileId", row.dataFileId)
                .bind("fieldId", fieldId)
                .add()
        }
        batch.execute()
    }

    private fun rewriteMetadata(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        namespaceId: Long,
        snapshot: Long,
        state: TableState,
    ) {
        endOrDeleteVersionRow(h, catalogId, tableId, snapshot)
        TableRepo.insertVersion(
            h,
            catalogId,
            tableId,
            snapshot,
            namespaceId,
            state.name,
            state.comment,
            state.properties,
        )
    }

    private fun renameTable(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        namespaceId: Long,
        snapshot: Long,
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
        // Against the namespace's other tables and its views, excluding this
        // table by id: renaming `Events` to `EVENTS` passes.
        RelationNames.requireFree(
            h,
            catalogId,
            state.catalogName,
            state.ns,
            op.newName,
            CollidingNames.Kind.TABLE,
            collidingNames,
            selfTableId = tableId,
        )
        endOrDeleteVersionRow(h, catalogId, tableId, snapshot)
        TableRepo.insertVersion(
            h,
            catalogId,
            tableId,
            snapshot,
            namespaceId,
            op.newName,
            state.comment,
            state.properties,
        )
        state.name = op.newName
    }

    private fun setPartitionSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.SetPartitionSpec,
    ) {
        // HERE, not in installPartitionSpec: createTable and atomic
        // creation share that, and neither can have the option.
        state.objectPrefixFieldId?.let { fieldId ->
            if (ObjectPrefix.keyIndex(op.fields, fieldId) == null) {
                val name = state.cols.single { it.fieldId == fieldId }.def.name
                throw HoglakeException.Validation(
                    "set_partition_spec must keep exactly one identity field on '$name' (field_id $fieldId): it " +
                        "is the table's object-prefix field, and every file's path is named by its value",
                )
            }
        }
        state.spec = installPartitionSpec(h, catalogId, tableId, snapshot, state.cols, op.fields)
    }

    /**
     * Turn on the object-prefix layout ([ObjectPrefix], V29): from this
     * snapshot on, CommitService refuses any data file or deletion vector
     * of the table that is not under `<table root><name>=<value>/`.
     *
     * Every rule here exists so that the layout, once on, is true of EVERY
     * live file and stays true:
     *
     *  - a TOP-LEVEL column of an [ObjectPrefix.ALLOWED_TYPES] type, whose
     *    values are non-negative longs with one canonical spelling;
     *  - exactly one IDENTITY field on it in the (evolving) spec, so a
     *    file's partition value IS its rows' value, which the commit
     *    proves with the file's stats. Checked here explicitly, because
     *    validatePartitionFields has no duplicate check, and kept by
     *    [setPartitionSpec];
     *  - an EMPTY table: no live data file and no live deletion vector.
     *    Then no file predates the layout, so nothing has to decide
     *    whether an old file counts, no DV targets a file with no value,
     *    and no compaction can be in flight between plan and commit (a
     *    table with compactable inputs is not empty). Opting a non-empty
     *    table in is a rewrite, and a separate route;
     *  - set once. The same field again is a no-op; a different field is
     *    refused, and there is no unset (drop the table instead). With the
     *    refusals of renaming the table, renaming the column and dropping
     *    it, the names in every path stay the names at set time.
     *
     * Ops apply in order, so `[set_partition_spec(identity(team_id)),
     * set_object_prefix_field(team_id)]` works in one request.
     */
    private fun setObjectPrefixField(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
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
        val nonEmpty =
            h.createQuery(TABLE_HAS_LIVE_FILES_SQL)
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .mapTo(Boolean::class.java)
                .one()
        if (nonEmpty) {
            throw HoglakeException.Validation(
                "set_object_prefix_field: the table has live data files or deletion vectors; the option can " +
                    "only be set on an empty table, so that no file predates the layout",
            )
        }
        h.createUpdate(
            """
            INSERT INTO hog_table_layout (catalog_id, table_id, begin_snapshot, object_prefix_field_id)
            VALUES (:catalogId, :tableId, :snapshot, :fieldId)
            """,
        )
            .bind("catalogId", catalogId)
            .bind("tableId", tableId)
            .bind("snapshot", snapshot)
            .bind("fieldId", col.fieldId)
            .execute()
        state.objectPrefixFieldId = col.fieldId
    }

    internal fun installPartitionSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        columns: List<Column>,
        fields: List<PartitionFieldDef>,
    ): PartitionSpec? {
        validatePartitionFields(columns, fields)
        endOrDeleteSpec(h, catalogId, tableId, snapshot)
        if (fields.isEmpty()) {
            return null
        }
        val specId =
            h.createQuery(
                """
            SELECT COALESCE(MAX(spec_id), 0) + 1 FROM hog_partition_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .mapTo(Long::class.javaObjectType)
                .one()
        h.createUpdate(
            """
            INSERT INTO hog_partition_spec (catalog_id, table_id, spec_id, begin_snapshot)
            VALUES (:catalogId, :tableId, :specId, :beginSnapshot)
            """,
        )
            .bind("catalogId", catalogId)
            .bind("tableId", tableId)
            .bind("specId", specId)
            .bind("beginSnapshot", snapshot)
            .execute()
        val batch =
            h.prepareBatch(
                """
            INSERT INTO hog_partition_field
                (catalog_id, table_id, spec_id, key_index, source_field_id, transform, transform_param)
            VALUES (:catalogId, :tableId, :specId, :keyIndex, :sourceFieldId, :transform, :transformParam)
            """,
            )
        fields.forEachIndexed { i, f ->
            batch
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("specId", specId)
                .bind("keyIndex", i)
                .bind("sourceFieldId", f.sourceFieldId)
                .bind("transform", f.transform.wire)
                .bind("transformParam", f.transformParam)
                .add()
        }
        batch.execute()
        return PartitionSpec(specId, fields)
    }

    /**
     * SetPartitionSpec's twin for sort orders: validate every source
     * field against the post-ops live columns, retire the live spec,
     * mint sort_id = max + 1 with the new fields (empty = unsorted).
     * Advisory for writers, binding for compaction rewrites.
     */
    private fun setSortOrder(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.SetSortOrder,
    ) {
        state.sortSpec = installSortSpec(h, catalogId, tableId, snapshot, state.cols, op.fields)
    }

    internal fun installSortSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        columns: List<Column>,
        fields: List<SortFieldDef>,
    ): SortSpec? {
        validateSortFields(columns, fields)
        endOrDeleteSortSpec(h, catalogId, tableId, snapshot)
        if (fields.isEmpty()) {
            return null
        }
        val sortId =
            h.createQuery(
                """
            SELECT COALESCE(MAX(sort_id), 0) + 1 FROM hog_sort_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .mapTo(Long::class.javaObjectType)
                .one()
        h.createUpdate(
            """
            INSERT INTO hog_sort_spec (catalog_id, table_id, sort_id, begin_snapshot)
            VALUES (:catalogId, :tableId, :sortId, :beginSnapshot)
            """,
        )
            .bind("catalogId", catalogId)
            .bind("tableId", tableId)
            .bind("sortId", sortId)
            .bind("beginSnapshot", snapshot)
            .execute()
        val batch =
            h.prepareBatch(
                """
            INSERT INTO hog_sort_field
                (catalog_id, table_id, sort_id, key_index, source_field_id, direction, null_order)
            VALUES (:catalogId, :tableId, :sortId, :keyIndex, :sourceFieldId, :direction, :nullOrder)
            """,
            )
        fields.forEachIndexed { i, f ->
            batch
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("sortId", sortId)
                .bind("keyIndex", i)
                .bind("sourceFieldId", f.sourceFieldId)
                .bind("direction", f.direction.wire)
                .bind("nullOrder", f.nullOrder.wire)
                .add()
        }
        batch.execute()
        return SortSpec(sortId, fields, snapshot)
    }

    // ---- row lifecycle helpers -------------------------------------------

    /**
     * Resolve a column by DOTTED PATH — `addr` for a top-level column,
     * `addr.zip` for a field of the struct `addr`. Names cannot contain
     * `.` (the identifier policy), so the split is unambiguous.
     *
     * Only STRUCT interiors are addressable. A path that steps through a
     * `list` or a `map` is refused by name, because Iceberg has no
     * add/drop/rename for an element, a key or a value — the container's
     * shape IS its type, and changing it would be a type change, not a
     * column op.
     */
    private fun requireColumn(
        state: TableState,
        path: String,
    ): Located {
        // CAPPED throughout. A column PATH is caller input that never
        // meets Identifiers.validate — its segments are matched against
        // stored names, not vetted — so nothing bounds its length before
        // these messages quote it.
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
        for ((i, segment) in segments.withIndex()) {
            if (i > 0) {
                val container =
                    current ?: throw HoglakeException.Validation("column '$shown' does not exist")
                assertStructInterior(container, segments.take(i).joinToString("."), path)
                parent = container
                siblings = container.children
            }
            // singleOrNull, not find: the DDL path refuses duplicate
            // sibling names, but the DATABASE only enforces unique
            // (parent, ordinal) — not (parent, name). A catalog that
            // acquired two siblings called the same thing (a hand-edited
            // row, a restored dump) would otherwise have alter ops act on
            // whichever came first, silently, forever. Belt and
            // suspenders, and loud.
            val exact = siblings.filter { it.def.name == segment }
            if (exact.size > 1) {
                throw HoglakeException.Validation(
                    "column path '$shown' is ambiguous: ${exact.size} live columns are named " +
                        "'$segment' here (field ids ${exact.map { it.fieldId }.sorted()}); " +
                        "the catalog is inconsistent and this ALTER will not guess",
                )
            }
            // By fold, as every lookup by name is (NameResolution): the
            // exact sibling if there is one, otherwise the one fold-equal
            // sibling, otherwise ambiguous. `payload.UserId` finds
            // `Payload.userid`.
            current =
                NameResolution.among(
                    "column",
                    segment,
                    siblings,
                    NameResolution.inTable(state.ns.name, state.name),
                ) { it.def.name }
                    ?: throw HoglakeException.Validation(
                        if (i == 0) {
                            "column '$shown' does not exist"
                        } else {
                            // The SEGMENT is capped, the resolved prefix
                            // is not: `segment` is by definition the
                            // part that matched nothing, so it is
                            // unvalidated caller input, while the prefix
                            // names columns that exist.
                            "column '$shown' does not exist: struct " +
                                "'${segments.take(i).joinToString(".")}' has no field " +
                                "'${Identifiers.cap(segment)}'"
                        },
                    )
        }
        return Located(current!!, parent)
    }

    /**
     * Replace (or, with a null declaration, clear) the shredded layout a
     * top-level variant column declares. The column keeps its field id,
     * the way a comment change or a rename does: the row is ended and a
     * replacement with the new `type_params` begins at [snapshot].
     *
     * Nothing about the table's FILES is checked or changed. The
     * declaration is the target that writers which honour one (pyhoglake,
     * the Trino connector) lay the column out in and that compaction
     * copies into; each file's footer carries its own layout and readers
     * use that, so files written under the old declaration stay as they
     * are and keep reading.
     *
     * Re-declaring what the column already declares — compared as JSON
     * values, [VariantShredding.same] — writes NOTHING: no column row, and
     * when the whole request is such ops, no snapshot either (alterTable).
     * This departs from set_column_comment and set_object_prefix_field,
     * which commit a snapshot for a no-change request, deliberately: a
     * setup or reconcile script re-applies declarations on every deploy,
     * and a DDL snapshot it did not need would refuse every in-flight
     * prepared commit (ddl_since_read_snapshot) for a change nobody made.
     * A changed declaration commits like any other alter: a DDL snapshot,
     * which a writer holding an older read_snapshot meets as
     * ddl_since_read_snapshot and re-reads for.
     */
    private fun setVariantShredding(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
        state: TableState,
        op: AlterOp.SetVariantShredding,
    ) {
        val (located, params) = resolveVariantShredding(state, op)
        val col = located.column
        if (VariantShredding.same(col.def.typeParams, op.shredding)) return
        val updated = col.copy(def = col.def.copy(typeParams = params))
        endOrDeleteColumnRow(h, catalogId, tableId, col.fieldId, snapshot)
        TableRepo.insertColumns(
            h,
            catalogId,
            tableId,
            snapshot,
            listOf(updated.copy(children = emptyList())),
            located.parent?.fieldId,
        )
        state.cols = replaceNode(state.cols, col.fieldId) { updated }
    }

    /**
     * The column a set_variant_shredding op addresses and the `type_params`
     * it asks for, or the refusal: unknown path, not a variant, nested, or
     * a declaration outside the grammar. Shared by the write and by the
     * no-op decision, so both refuse identically.
     */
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

    /** Whether [op], validated, re-declares what its column declares in [state] (so it writes nothing). */
    private fun unchangedVariantShredding(
        state: TableState,
        op: AlterOp.SetVariantShredding,
    ): Boolean {
        val (located, _) = resolveVariantShredding(state, op)
        return VariantShredding.same(located.column.def.typeParams, op.shredding)
    }

    /**
     * [path] with each segment in its STORED spelling: `payload.kind`
     * resolves by fold to `Payload.Kind`, and a message quotes the latter.
     * Re-resolves each prefix; a path is at most the depth cap long.
     */
    private fun storedPath(
        state: TableState,
        path: String,
    ): String {
        val segments = path.split('.')
        return segments.indices.joinToString(".") { i ->
            requireColumn(state, segments.take(i + 1).joinToString(".")).column.def.name
        }
    }

    /** Resolve a dotted path that must name an existing struct (add_column's `parent`). */
    private fun requireStructParent(
        state: TableState,
        path: String,
    ): Column {
        val located = requireColumn(state, path)
        assertStructInterior(located.column, path, path)
        return located.column
    }

    /** [container] must be a struct for [path] to be addressable inside it. */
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

    /** Depth of [node] in [state]'s forest, top-level counting as 1. */
    private fun depthOf(
        state: TableState,
        node: Column,
    ): Int = findChain(state.cols, node.fieldId, emptyList())?.size ?: 1

    /** Rebuild the forest with [transform] applied to the node carrying [fieldId]. */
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

    /**
     * Retire a field's live column row at [snapshot]: delete it if this
     * request created it (begin_snapshot == snapshot — never visible),
     * else end-snapshot it.
     */
    private fun endOrDeleteColumnRow(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        fieldId: Long,
        snapshot: Long,
    ) {
        val deleted =
            h.createUpdate(
                """
            DELETE FROM hog_column
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND field_id = :fieldId AND begin_snapshot = :snapshot
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("fieldId", fieldId)
                .bind("snapshot", snapshot)
                .execute()
        if (deleted == 0) {
            h.createUpdate(
                """
                UPDATE hog_column SET end_snapshot = :snapshot
                WHERE catalog_id = :catalogId AND table_id = :tableId
                  AND field_id = :fieldId AND end_snapshot IS NULL
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("fieldId", fieldId)
                .bind("snapshot", snapshot)
                .execute()
        }
    }

    /** Same delete-if-created-here-else-end rule for hog_table_version. */
    private fun endOrDeleteVersionRow(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ) {
        val deleted =
            h.createUpdate(
                """
            DELETE FROM hog_table_version
            WHERE catalog_id = :catalogId AND table_id = :tableId AND begin_snapshot = :snapshot
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        if (deleted == 0) {
            h.createUpdate(
                """
                UPDATE hog_table_version SET end_snapshot = :snapshot
                WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        }
    }

    /**
     * Retire the live partition spec (if any): delete it (fields cascade)
     * when this request created it, else end-snapshot it.
     */
    private fun endOrDeleteSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ) {
        val deleted =
            h.createUpdate(
                """
            DELETE FROM hog_partition_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND end_snapshot IS NULL AND begin_snapshot = :snapshot
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        if (deleted == 0) {
            h.createUpdate(
                """
                UPDATE hog_partition_spec SET end_snapshot = :snapshot
                WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        }
    }

    /** Same delete-if-created-here-else-end rule for the sort spec (fields cascade). */
    private fun endOrDeleteSortSpec(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ) {
        val deleted =
            h.createUpdate(
                """
            DELETE FROM hog_sort_spec
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND end_snapshot IS NULL AND begin_snapshot = :snapshot
            """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        if (deleted == 0) {
            h.createUpdate(
                """
                UPDATE hog_sort_spec SET end_snapshot = :snapshot
                WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                """,
            )
                .bind("catalogId", catalogId)
                .bind("tableId", tableId)
                .bind("snapshot", snapshot)
                .execute()
        }
    }

    /**
     * Not private: BUCKETABLE_TYPES is a contract the tests assert by
     * CONTENTS (so adding a type is a conscious act) and that
     * pyhoglake's parity test compares against its own allowlist.
     */
    internal fun validatePartitionFields(
        columns: List<Column>,
        fields: List<PartitionFieldDef>,
    ) = Companion.validatePartitionFields(columns, fields)

    internal fun validateSortFields(
        columns: List<Column>,
        fields: List<SortFieldDef>,
    ) = Companion.validateSortFields(columns, fields)

    internal fun requireSourceField(
        cols: List<Column>,
        fieldId: Long,
        what: String,
    ): Column = Companion.requireSourceField(cols, fieldId, what)

    companion object {
        internal fun validatePartitionFields(
            columns: List<Column>,
            fields: List<PartitionFieldDef>,
        ) {
            for (f in fields) {
                val col = requireSourceField(columns, f.sourceFieldId, "partition")
                when (f.transform) {
                    Transform.BUCKET -> {
                        if (f.transformParam == null || f.transformParam < 1) {
                            throw HoglakeException.Validation(
                                "bucket transform requires transform_param >= 1",
                            )
                        }
                        if (col.def.type !in BUCKETABLE_TYPES) {
                            // Name the actual reason: "not bucketable" sends a
                            // caller looking for a syntax error, when the answer
                            // is that nobody has specified how to hash this type.
                            val why =
                                when (col.def.type) {
                                    in HASH_DOMAIN_MISMATCHED ->
                                        "Iceberg hashes the MAPPED type's representation " +
                                            "('${col.def.type.wire}' maps to " +
                                            "'${col.def.type.icebergType.wire}'), and hoglake has no " +
                                            "cross-language contract for that hash yet"
                                    // NOT "the spec excludes it" — Iceberg buckets
                                    // strings, and json maps to string. The problem
                                    // is that JSON has no canonical byte form.
                                    ColType.JSON ->
                                        "the bucket hash runs over bytes, and documents that are equal " +
                                            "as JSON can have different bytes (key order, whitespace, " +
                                            "number spelling), so bucket assignment would depend on " +
                                            "which writer serialized the value rather than on the value"
                                    else -> "the Iceberg spec excludes it from the bucket hash domain"
                                }
                            throw HoglakeException.Validation(
                                "bucket transform cannot be applied to column '${col.def.name}' of type " +
                                    "'${col.def.type.wire}': $why; bucketable types are " +
                                    "${BUCKETABLE_TYPES.map { it.wire }.sorted()}",
                            )
                        }
                    }
                    else ->
                        if (f.transformParam != null) {
                            throw HoglakeException.Validation(
                                "transform '${f.transform.wire}' does not take transform_param",
                            )
                        }
                }
                if (f.transform in TEMPORAL_TRANSFORMS && col.def.type !in TEMPORAL_TYPES) {
                    throw HoglakeException.Validation(
                        "transform '${f.transform.wire}' requires a date or timestamp column; " +
                            "'${col.def.name}' is '${col.def.type.wire}'",
                    )
                }
            }
        }

        internal fun validateSortFields(
            columns: List<Column>,
            fields: List<SortFieldDef>,
        ) {
            val seen = HashSet<Long>()
            for (f in fields) {
                requireSourceField(columns, f.sourceFieldId, "sort")
                if (!seen.add(f.sourceFieldId)) {
                    throw HoglakeException.Validation(
                        "duplicate sort source field_id ${f.sourceFieldId}",
                    )
                }
            }
        }

        internal fun requireSourceField(
            cols: List<Column>,
            fieldId: Long,
            what: String,
        ): Column {
            val chain =
                findChain(cols, fieldId, emptyList())
                    ?: throw HoglakeException.Validation(
                        "$what source field_id $fieldId is not a live column",
                    )
            val col = chain.last()
            val path = chain.joinToString(".") { it.def.name }
            // VARIANT is a catalog SCALAR, so `isNested` is false for it and
            // the container refusal below never fires — but a variant has no
            // single value a transform could read either. #77 refused it at
            // the two call sites; refusing it HERE covers a variant reached
            // through a struct, which the call-site checks (top-level only)
            // did not see.
            if (col.def.type == ColType.VARIANT) {
                throw HoglakeException.Validation(
                    "$what source field_id $fieldId ('$path') is a 'variant': a variant has no single " +
                        "scalar value, so it cannot be a $what source",
                )
            }
            if (col.def.type.isNested) {
                throw HoglakeException.Validation(
                    "$what source field_id $fieldId ('$path') is a " +
                        "'${col.def.type.wire}': a nested " +
                        "container has no single value per row and cannot be a $what source; use one " +
                        "of its leaf fields",
                )
            }
            val repeated = chain.dropLast(1).firstOrNull { it.def.type == ColType.LIST || it.def.type == ColType.MAP }
            if (repeated != null) {
                throw HoglakeException.Validation(
                    "$what source field_id $fieldId ('$path') sits under " +
                        "'${repeated.def.name}', a " +
                        "'${repeated.def.type.wire}': a row has many such values, so it cannot be a " +
                        "$what source; struct leaves are the only nested fields that can",
                )
            }
            return col
        }

        internal fun findChain(
            siblings: List<Column>,
            fieldId: Long,
            prefix: List<Column>,
        ): List<Column>? {
            for (c in siblings) {
                val here = prefix + c
                if (c.fieldId == fieldId) return here
                findChain(c.children, fieldId, here)?.let { return it }
            }
            return null
        }

        /**
         * The field-id guard's count ([requireFieldIds]); the statement
         * production issues, exposed for `AlterGuardPlanIntegrationTest`
         * to EXPLAIN. Every predicate is the partial index's own
         * (`hog_data_file_missing_field_ids`, V26), so the planner has
         * nothing to answer from the heap.
         */
        internal const val REQUIRE_FIELD_IDS_SQL: String =
            """
            SELECT count(*)
            FROM hog_data_file
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND missing_field_ids AND end_snapshot IS NULL
            """

        /**
         * [setObjectPrefixField]'s emptiness probe, under the commit lock,
         * exposed for `AlterGuardPlanIntegrationTest`.
         *
         * The data-file half is a LIMIT 1 in `hog_data_file_live`'s own
         * order (catalog_id, table_id, begin_snapshot), not an EXISTS, on
         * purpose. Postgres drops ORDER BY from an EXISTS, and a bare
         * EXISTS let the planner pick a Seq Scan that "stops at the first
         * match" whenever the statistics say the table's rows are common —
         * which they still say after a truncate, the one state this probe
         * is asked about with a big table behind it, and then the scan
         * finds nothing and reads the whole manifest. In index order the
         * index is cheaper under any estimate: a descent either way.
         *
         * The DV half is the same LIMIT 1 on `hog_delete_file_live`, whose
         * key (catalog_id, table_id) has no column after table_id to order
         * by. So table_id is spelled as a closed range, not an equality:
         * an equality makes `ORDER BY table_id` redundant and Postgres
         * drops it, which is the bare EXISTS again. As that EXISTS, after
         * a truncate with the statistics not yet refreshed, it was a Seq
         * Scan of ALL of `hog_delete_file`, across every catalog, not just
         * this catalog's DVs (2,041 buffers for 50k ended DVs in
         * `AlterGuardPlanIntegrationTest`). In range order a heap scan has
         * to read and sort every matching row before the first, so the
         * index wins whenever the relation is more than a few pages.
         * (`hog_delete_file_changefeed` gives the same order with ended
         * rows in it; the partial index is the smaller one, and the plan
         * test pins it.)
         *
         * It is the backstop: a DV on a dead file is refused at commit,
         * and compaction and truncate end a file's DVs with it, so a table
         * with no live data file should have no live DV either. It runs
         * only when the first half found nothing.
         */
        internal const val TABLE_HAS_LIVE_FILES_SQL: String =
            """
            SELECT (SELECT true FROM hog_data_file
                     WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                     ORDER BY begin_snapshot LIMIT 1) IS NOT NULL
                OR (SELECT true FROM hog_delete_file
                     WHERE catalog_id = :catalogId AND table_id >= :tableId AND table_id <= :tableId
                       AND end_snapshot IS NULL
                     ORDER BY table_id LIMIT 1) IS NOT NULL
            """

        val TEMPORAL_TRANSFORMS =
            setOf(Transform.YEAR, Transform.MONTH, Transform.DAY, Transform.HOUR)

        /**
         * Sources year/month/day/hour accept. Every timestamp precision
         * qualifies: the transforms are epoch-relative integers, which
         * the declared precision does not change. `hour` on a `date`
         * column is accepted here for continuity with the pre-parity
         * behaviour, even though Iceberg does not define it — tightening
         * that is a separate, breaking change, not a type-parity one.
         */
        val TEMPORAL_TYPES =
            setOf(
                ColType.DATE,
                ColType.TIMESTAMP_S,
                ColType.TIMESTAMP_MS,
                ColType.TIMESTAMP,
                ColType.TIMESTAMP_NS,
                ColType.TIMESTAMPTZ,
            )

        /**
         * Sources bucket(n) accepts — an explicit ALLOWLIST, not the
         * complement of an exclusion list.
         *
         * That shape is the point. Written as `entries - excluded`, every
         * ColType added in future became bucketable by default, and the
         * only thing standing between a new type and an unverified hash
         * contract was someone remembering to add a line. The policy is
         * admit-deliberately (docs/iceberg-federation.md §3), so the code has
         * to fail closed: a new member is NOT bucketable until it is
         * named here, and naming it means having decided how it hashes.
         * pyhoglake's `_BUCKETABLE` is already a positive list, and the
         * two must stay set-equal (test_transforms.py parses this
         * declaration); the client is where bucket values are actually
         * computed, so a divergence means the server accepting a spec the
         * writer cannot honour.
         *
         * What is deliberately absent, and why:
         *
         *  - boolean/float/double: outside the Iceberg spec's Appendix-B
         *    hash domain outright.
         *  - json: two documents that are equal AS JSON (key order,
         *    whitespace, number spelling, unicode escaping) have
         *    different bytes, and the hash runs over bytes — so bucket
         *    assignment depends on which writer serialized the value,
         *    not on the value. Equal data would scatter across
         *    partitions and prune wrong. Iceberg buckets strings
         *    perfectly well; it is JSON's lack of a canonical byte form
         *    that makes this unsafe.
         *  - uint32/uint64/timestamp_s/timestamp_ms/timestamp_ns: the
         *    hash-domain mismatch. Appendix B hashes the MAPPED type's
         *    representation — timestamps as micros, uint64-as-decimal as
         *    minimal two's-complement bytes, uint32-as-long as the
         *    zero-extended value — and the server never computes bucket
         *    values, it only accepts the strings clients send. Until
         *    there is a client contract for hashing on the mapped value
         *    AND cross-language bucket vectors proving both sides agree,
         *    accepting a bucket spec on these would be accepting
         *    partition values nobody has verified. Identity and truncate
         *    only; re-admitting them is a deliberate future change with
         *    those vectors attached, not a default.
         */
        val BUCKETABLE_TYPES =
            setOf(
                ColType.INT8,
                ColType.INT16,
                ColType.INT,
                ColType.LONG,
                ColType.UINT8,
                ColType.UINT16,
                ColType.DECIMAL,
                ColType.DATE,
                ColType.TIME,
                ColType.TIMESTAMP,
                ColType.TIMESTAMPTZ,
                ColType.STRING,
                ColType.UUID_T,
                ColType.BINARY,
            )

        /** Types whose bucket refusal is about the mapped type's hash domain. */
        val HASH_DOMAIN_MISMATCHED =
            setOf(
                ColType.UINT32,
                ColType.UINT64,
                ColType.TIMESTAMP_S,
                ColType.TIMESTAMP_MS,
                ColType.TIMESTAMP_NS,
            )
    }
}
