package com.posthog.hoglake.service

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.persistence.CatalogRepo
import org.jdbi.v3.core.Jdbi
import java.time.Instant
import java.util.UUID

data class ReplacementTarget(val expectedTableUuid: UUID?, val readSnapshot: Long)

data class TableCreationDefinition(
    val namespace: String,
    val name: String,
    val columns: List<ColumnDef>,
    val replacement: ReplacementTarget? = null,
    val partitionFields: List<PartitionFieldDef> = emptyList(),
    val sortFields: List<SortFieldDef> = emptyList(),
    val comment: String? = null,
    val properties: Map<String, String> = emptyMap(),
    val author: String? = null,
    val message: String? = null,
)

data class TableCreation(
    val operationId: UUID,
    val tableUuid: UUID,
    val definition: TableCreationDefinition,
    val columns: List<Column>,
    val writePath: String,
    val state: String,
    val expiresAt: Instant,
    val snapshotId: Long?,
    val schemaVersion: Long?,
    val reason: String?,
)

/**
 * PostgreSQL unpublished table-creation definitions and durable publication
 * receipts, delegating directly to the shared [MetadataDbTableCreationBackend]
 * over [PostgresMetadataDb].
 */
class TableCreationService private constructor(
    private val backend: MetadataDbTableCreationBackend,
) : TableCreationBackend by backend {
    constructor(
        jdbi: Jdbi,
        catalogs: CatalogService,
        commits: CommitService,
        lockTimeoutMs: Long = CommitService.DEFAULT_COMMIT_LOCK_TIMEOUT_MS,
    ) : this(
        MetadataDbTableCreationBackend(
            db = PostgresMetadataDb(jdbi),
            collidingNames = catalogs.collidingNames,
            commitLockTimeoutMs = lockTimeoutMs,
            pgPublishExec = { h, catalog, cat, operation, definition, targetId, files ->
                val table =
                    try {
                        catalogs.createTable(
                            h,
                            catalog,
                            definition.namespace,
                            definition.name,
                            definition.columns,
                            operation.tableUuid,
                            replacementTableId = targetId,
                            partitionFields = definition.partitionFields,
                            sortFields = definition.sortFields,
                            comment = definition.comment,
                            properties = definition.properties,
                            author = definition.author,
                            message = definition.message,
                        )
                    } catch (_: HoglakeException.AlreadyExists) {
                        return@MetadataDbTableCreationBackend MetadataDbTableCreationBackend.PgPublishResult.Rejected(
                            "target_exists",
                        )
                    } catch (e: HoglakeException.Validation) {
                        LOG.warn {
                            "table creation ${operation.operationId} in $catalog was prepared with a " +
                                "definition this server refuses (${e.message}); rejecting the " +
                                "receipt rather than leaving it prepared forever"
                        }
                        return@MetadataDbTableCreationBackend MetadataDbTableCreationBackend.PgPublishResult.Rejected(
                            "definition_invalid",
                        )
                    }
                check(table.columns == operation.columns)
                for (file in files) {
                    if (!pathStaysUnder(file.path, operation.writePath)) {
                        throw HoglakeException.Validation("file path must stay under ${operation.writePath}")
                    }
                }
                val published = CatalogRepo.require(h, catalog)
                commits.registerInitialFiles(
                    h,
                    cat.catalogId,
                    cat.dataPath,
                    table.namespace,
                    table.name,
                    table.tableId,
                    published.headSnapshotId,
                    files,
                    operation.operationId,
                )
                MetadataDbTableCreationBackend.PgPublishResult.Committed(
                    published.headSnapshotId,
                    published.schemaVersion,
                )
            },
        ),
    )

    private companion object {
        private val LOG = io.github.oshai.kotlinlogging.KotlinLogging.logger {}
    }
}
