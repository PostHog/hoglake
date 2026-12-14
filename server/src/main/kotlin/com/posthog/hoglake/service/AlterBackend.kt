package com.posthog.hoglake.service

import com.posthog.hoglake.api.NamespaceContainmentDto
import com.posthog.hoglake.api.toDto
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.store.NamespaceFence
import com.posthog.hoglake.wireObjectMapper
import java.util.UUID

/**
 * Exact wire-JSON byte check for a dedicated local-only table response, used
 * before committing a budgeted CREATE or ALTER so a wide table schema or
 * generated metadata that expands past the 256 KiB cap is refused without
 * publishing the mutation.
 */
internal object TableResponseBudget {
    private val wireJson = wireObjectMapper()
    private val placeholderUuid = UUID(0L, 0L)

    fun checkLocalTable(
        maxResponseBytes: Int,
        ns: NamespaceInfo,
        tableName: String,
        columns: List<Column>,
        tableId: Long = Long.MAX_VALUE,
        tableUuid: UUID = placeholderUuid,
        readSnapshotId: Long = Long.MAX_VALUE,
    ) {
        val payload =
            mapOf(
                "namespace_id" to ns.namespaceId,
                "namespace" to ns.name,
                "containment" to ns.containment?.let { NamespaceContainmentDto(it.field, it.value, it.org) },
                "table_id" to tableId,
                "table_uuid" to tableUuid,
                "name" to tableName,
                "read_snapshot_id" to readSnapshotId,
                "columns" to columns.map { it.toDto() },
            )
        if (wireJson.writeValueAsBytes(payload).size > maxResponseBytes) {
            throw HoglakeException.BackendResultTooLarge(
                "table metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
            )
        }
    }

    fun checkCreate(
        maxResponseBytes: Int,
        ns: NamespaceInfo,
        tableName: String,
        columnDefs: List<ColumnDef>,
    ) {
        val synthetic = columnDefs.mapIndexed { idx, def -> syntheticColumn(def, idx) }
        checkLocalTable(maxResponseBytes, ns, tableName, synthetic)
    }

    private fun syntheticColumn(
        def: ColumnDef,
        ordinal: Int,
    ): Column =
        Column(
            fieldId = Long.MAX_VALUE,
            ordinal = ordinal,
            def = def,
            children = def.children.orEmpty().mapIndexed { idx, child -> syntheticColumn(child, idx) },
        )
}

/**
 * The ALTER seam. The Postgres implementation is [AlterService]; the
 * hoglite backend's is [com.posthog.hoglake.hoglite.HogliteAlters]. The
 * op semantics — including the guarded variant's
 * `DdlSinceReadSnapshot` — are documented on [AlterService].
 */
interface AlterBackend {
    fun alterTable(
        catalog: String,
        namespace: String,
        table: String,
        ops: List<AlterOp>,
        expectedTableUuid: UUID? = null,
        readSnapshot: Long? = null,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
        maxResponseBytes: Int? = null,
    ): TableInfo
}
