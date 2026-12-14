package com.posthog.hoglake.service

import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.initialColumns
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.model.validateFooterSize
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import java.util.UUID

/**
 * Shared table-creation protocol rules used by both PostgreSQL ([TableCreationService])
 * and Hoglite ([com.posthog.hoglake.hoglite.HogliteTableCreations]).
 *
 * Owns definition validation, replacement preflight checks, write-path computation,
 * publish file validation, and audit + metrics observability.
 */
internal object TableCreationProtocol {
    const val MAX_PUBLISH_FILES = 10_000

    fun validateDefinition(
        definition: TableCreationDefinition,
        assignedColumns: List<Column>? = null,
    ) {
        TableMetadata.validateComment(definition.comment)
        TableMetadata.validateProperties(definition.properties)
        Identifiers.validate("table", definition.name)
        if (definition.columns.isEmpty()) {
            throw HoglakeException.Validation("table '${definition.name}' must have at least one column")
        }
        ColumnTrees.validate(definition.columns)
        val cols = assignedColumns ?: initialColumns(definition.columns)
        AlterService.validatePartitionFields(cols, definition.partitionFields)
        AlterService.validateSortFields(cols, definition.sortFields)
        Identifiers.validate("namespace", definition.namespace)
    }

    fun validateReplacementSnapshot(
        replacement: ReplacementTarget,
        earliestSnapshotId: Long,
        headSnapshotId: Long,
        author: String?,
        message: String?,
    ) {
        if (replacement.expectedTableUuid != null) {
            requireOperationMetadata(author, message)
        }
        if (replacement.readSnapshot < earliestSnapshotId || replacement.readSnapshot > headSnapshotId) {
            throw HoglakeException.CommitConflict("replacement read snapshot is not retained")
        }
    }

    fun validateReplacementTarget(
        namespace: String,
        tableName: String,
        replacement: ReplacementTarget,
        targetUuid: UUID?,
        hasObjectPrefixLayout: () -> Boolean,
    ) {
        if (targetUuid != replacement.expectedTableUuid) {
            throw HoglakeException.CommitConflict("replacement target does not match read snapshot")
        }
        if (hasObjectPrefixLayout()) {
            throw HoglakeException.Validation(
                "cannot replace table '$namespace.$tableName': it has the " +
                    "object-prefix layout (object_prefix_field), which a replacement would not carry " +
                    "over; drop the table and create it instead",
            )
        }
    }

    /**
     * Where a creation's files go: `<data_path>/data/<uuid>/`, or, in a contained
     * namespace, `<uuid>/` under [Containment.namespaceRoot].
     */
    fun writePath(
        dataPath: String,
        ns: NamespaceInfo,
        uuid: UUID,
    ): String =
        if (ns.containment != null) {
            Containment.namespaceRoot(dataPath, ns.name, ns.containment) + "$uuid/"
        } else {
            dataPath.trimEnd('/') + "/data/$uuid/"
        }

    fun validatePublishFiles(
        files: List<FileRegistration>,
        writePath: String,
        checkPathStaysUnder: Boolean = true,
    ) {
        if (files.size > MAX_PUBLISH_FILES) throw HoglakeException.Validation("too many files")
        if (files.map { it.path }.toSet().size != files.size) {
            throw HoglakeException.Validation("duplicate file paths")
        }
        files.forEach {
            if (!it.path.startsWith(writePath) || (checkPathStaysUnder && !pathStaysUnder(it.path, writePath))) {
                throw HoglakeException.Validation("file outside operation write_path")
            }
            it.validateFooterSize(required = true)
        }
    }

    fun observed(
        action: String,
        catalog: String,
        operation: UUID,
        outcome: (TableCreation) -> String,
        attemptedDefinition: () -> TableCreationDefinition? = { null },
        block: () -> TableCreation,
    ): TableCreation =
        Audit.audited(
            "table_creation_$action",
            catalog,
            operation.toString(),
            successOutcome = outcome,
            actor = { (it?.definition ?: attemptedDefinition())?.author },
            message = { (it?.definition ?: attemptedDefinition())?.message },
            detail = { "operation=$operation state=${it.state} snapshot=${it.snapshotId}" },
        ) {
            val result =
                try {
                    block()
                } catch (e: Throwable) {
                    Metrics.tableCreationRecorded(catalog, action, Audit.failureOutcome(e))
                    throw e
                }
            val status = outcome(result)
            Metrics.tableCreationRecorded(catalog, action, status)
            if (action == "publish" && status == "committed") Metrics.commitRecorded(catalog, "committed")
            result
        }
}
