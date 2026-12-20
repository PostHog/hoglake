package com.posthog.hoglake.service

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.observability.Audit
import java.util.UUID

/**
 * Shared schema-alter validation, column-forest navigation, and audit framing used by
 * both PostgreSQL ([AlterService]) and Hoglite ([com.posthog.hoglake.hoglite.HogliteAlters]).
 */
internal object AlterProtocol {
    /** A column located by dotted path, with its enclosing parent (null if top-level) and stored dotted path. */
    data class Located(
        val column: Column,
        val parent: Column?,
        val storedPath: String,
    )

    /** Audit-detail summary of an op list: op kinds with counts, in order of first appearance. */
    fun summarize(ops: List<AlterOp>): String =
        ops.groupingBy { it::class.simpleName ?: "Op" }
            .eachCount()
            .entries
            .joinToString(",") { (kind, n) -> if (n == 1) kind else "${kind}x$n" }

    inline fun auditedAlter(
        catalog: String,
        namespace: String,
        table: String,
        ops: List<AlterOp>,
        author: String?,
        message: String?,
        block: () -> TableInfo,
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
            block()
        }

    fun checkExpectedTableUuid(
        namespace: String,
        table: String,
        expectedTableUuid: UUID?,
        currentTableUuid: UUID,
    ) {
        if (expectedTableUuid != null && currentTableUuid != expectedTableUuid) {
            throw HoglakeException.TableRecreated(
                "table '$namespace.$table' no longer has the expected UUID: it was recreated; " +
                    "re-read it before retrying",
                table = "$namespace.$table",
                expectedTableUuid = expectedTableUuid,
                currentTableUuid = currentTableUuid,
            )
        }
    }

    fun checkReadSnapshot(
        readSnapshot: Long?,
        headSnapshotId: Long,
        earliestSnapshotId: Long,
        namespace: String,
        table: String,
        ddlChangedSince: (Long) -> Boolean,
    ) {
        if (readSnapshot == null) return
        if (readSnapshot < 0 || readSnapshot > headSnapshotId) {
            throw HoglakeException.Validation("read_snapshot must be between zero and catalog head")
        }
        if (readSnapshot < earliestSnapshotId) {
            throw HoglakeException.Expired("read_snapshot is below the expiry floor")
        }
        if (ddlChangedSince(readSnapshot)) {
            throw HoglakeException.DdlSinceReadSnapshot(
                "concurrent DDL since snapshot $readSnapshot on table(s): $namespace.$table; " +
                    "re-read the table and re-issue the alter, replaying this request cannot succeed",
                tables = listOf("$namespace.$table"),
                readSnapshot = readSnapshot,
            )
        }
    }

    /**
     * Resolve a dotted column path against [cols], walking only into struct containers.
     * Enforces case-folded resolution ([NameResolution.among]) and refuses duplicate exact siblings.
     */
    fun requireColumn(
        cols: List<Column>,
        where: String,
        path: String,
    ): Located {
        val shown = Identifiers.cap(path)
        val segments = path.split('.')
        if (segments.any { it.isEmpty() }) {
            throw HoglakeException.Validation(
                "invalid column path '$shown': a path is dot-separated column names, none empty",
            )
        }
        var siblings = cols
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
            val exact = siblings.filter { it.def.name == segment }
            if (exact.size > 1) {
                throw HoglakeException.Validation(
                    "column path '$shown' is ambiguous: ${exact.size} live columns are named " +
                        "'$segment' here (field ids ${exact.map { it.fieldId }.sorted()}); " +
                        "the catalog is inconsistent and this ALTER will not guess",
                )
            }
            current =
                NameResolution.among("column", segment, siblings, where) { it.def.name }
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

    fun requireStructParent(
        cols: List<Column>,
        where: String,
        path: String,
    ): Located {
        val located = requireColumn(cols, where, path)
        assertStructInterior(located.column, path, path)
        return located
    }

    fun assertStructInterior(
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

    fun resolveVariantShredding(
        cols: List<Column>,
        where: String,
        op: AlterOp.SetVariantShredding,
    ): Pair<Located, Map<String, Any?>?> {
        val located = requireColumn(cols, where, op.name)
        val params =
            VariantShredding.alteredTypeParams(
                located.column.def,
                op.name,
                nested = located.parent != null,
                op.shredding,
            )
        return located to params
    }

    fun unchangedVariantShredding(
        cols: List<Column>,
        where: String,
        op: AlterOp.SetVariantShredding,
    ): Boolean {
        val (located, _) = resolveVariantShredding(cols, where, op)
        return VariantShredding.same(located.column.def.typeParams, op.shredding)
    }

    /** Depth of [node] in [cols], top-level counting as 1. */
    fun depthOf(
        cols: List<Column>,
        node: Column,
    ): Int = AlterService.findChain(cols, node.fieldId, emptyList())?.size ?: 1

    /** Rebuild [siblings] with [transform] applied to the node carrying [fieldId]. */
    fun replaceNode(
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
}
