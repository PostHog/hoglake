package com.posthog.hoglake.service

import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.initialColumns
import com.posthog.hoglake.model.validateFooterSize
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.LayoutRepo
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.statement.UnableToExecuteStatementException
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
 * Unpublished definitions plus permanent publication receipts. Every state transition takes
 * an operation row lock; publication takes the catalog lock first. A prepared status is never a cleanup permit:
 * only a terminal rejected/aborted receipt fences an in-flight publication.
 */
class TableCreationService(
    private val jdbi: Jdbi,
    private val catalogs: CatalogService,
    private val commits: CommitService,
    private val lockTimeoutMs: Long = CommitService.DEFAULT_COMMIT_LOCK_TIMEOUT_MS,
) : TableCreationBackend {
    private val log = io.github.oshai.kotlinlogging.KotlinLogging.logger {}

    private val mapper =
        jacksonObjectMapper().findAndRegisterModules().enable(
            SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS,
        )

    override fun prepare(
        catalog: String,
        operationId: UUID,
        definition: TableCreationDefinition,
        namespaceFence: NamespaceFence?,
    ): TableCreation {
        var replay = false
        return observed("prepare", catalog, operationId, { if (replay) "replayed" else it.state }, { definition }) {
            operationTransaction { h ->
                val cat = CatalogRepo.require(h, catalog)
                val encoded = TableCreationDefinitionCodec.encode(definition)
                if (exists(h, cat.catalogId, operationId)) {
                    replay = true
                    requireSame(h, cat.catalogId, operationId, "definition", encoded)
                    return@operationTransaction load(h, cat.catalogId, operationId)
                }
                // The node cap lives in ColumnTrees.validate, which
                // this reaches through validateTableDefinition — so
                // prepare, plain createTable and add_column all enforce
                // the same one. It used to live here alone, which capped
                // the ONE path that had it and left the others building
                // the forest prepare refused.
                TableMetadata.validateComment(definition.comment)
                TableMetadata.validateProperties(definition.properties)
                catalogs.validateTableDefinition(definition.name, definition.columns)
                AlterService(
                    jdbi,
                    catalogs.collidingNames,
                ).validatePartitionFields(initialColumns(definition.columns), definition.partitionFields)
                AlterService(jdbi, catalogs.collidingNames).validateSortFields(
                    initialColumns(definition.columns),
                    definition.sortFields,
                )
                Identifiers.validate("namespace", definition.namespace)
                val ns =
                    NamespaceRepo.findLiveByName(h, cat.catalogId, definition.namespace)
                        ?: throw HoglakeException.NotFound("namespace '${definition.namespace}'")
                namespaceFence?.check(ns)
                // The definition's fold collisions, staged here so a refusal
                // comes before a receipt exists; publish (createTable) stages
                // them again, so with the flag off one atomic creation counts
                // twice in hoglake_colliding_names_total.
                ColumnTrees.validate(
                    definition.columns,
                    colliding = catalogs.collidingNames.at(cat.name, ns.namespaceId),
                )
                definition.replacement?.let {
                    if (it.expectedTableUuid != null) requireOperationMetadata(definition.author, definition.message)
                    if (it.readSnapshot < cat.earliestSnapshotId || it.readSnapshot > cat.headSnapshotId) {
                        throw HoglakeException.CommitConflict("replacement read snapshot is not retained")
                    }
                    val target = TableRepo.findAt(h, cat.catalogId, ns.namespaceId, definition.name, it.readSnapshot)
                    if (target?.tableUuid != it.expectedTableUuid) {
                        throw HoglakeException.CommitConflict("replacement target does not match read snapshot")
                    }
                    // Here, so no receipt is ever prepared for a replacement
                    // that no definition could publish. Live at head is sound
                    // because the option has no unset; a set after the read
                    // snapshot is `target_changed` at publish, and
                    // CatalogService.createTable is the backstop.
                    if (target != null && LayoutRepo.live(h, cat.catalogId, listOf(target.tableId)).isNotEmpty()) {
                        throw HoglakeException.Validation(
                            "cannot replace table '${ns.name}.${target.name}': it has the " +
                                "object-prefix layout (object_prefix_field), which a replacement would not carry " +
                                "over; drop the table and create it instead",
                        )
                    }
                }
                // Prefix includes a server-generated identity: even a future catalog recreation
                // and reused client operation id cannot reuse old object paths.
                val uuid = UUID.randomUUID()
                val inserted =
                    h.createUpdate(
                        """
                INSERT INTO hog_table_creation (catalog_id, operation_id, namespace_id, definition, table_uuid, write_path)
                VALUES (:catalog, :operation, :namespace, CAST(:definition AS jsonb), :uuid, :path)
                ON CONFLICT (catalog_id, operation_id) DO NOTHING
                """,
                    ).bind("catalog", cat.catalogId).bind("operation", operationId)
                        .bind("namespace", ns.namespaceId).bind("definition", encoded).bind("uuid", uuid)
                        .bind("path", writePath(cat.dataPath, ns, uuid)).execute()
                replay = inserted == 0
                requireSame(h, cat.catalogId, operationId, "definition", encoded)
                load(h, cat.catalogId, operationId)
            }
        }
    }

    /**
     * Where a creation's files go: `<data_path>/data/<uuid>/`, or, in a
     * contained namespace (V33), `<uuid>/` under the namespace's prefix
     * ([Containment.namespaceRoot]), the only place its files may be
     * registered. A namespace marked
     * after prepare fails the publish with `containment_violation`, and
     * the writer re-prepares.
     */
    private fun writePath(
        dataPath: String,
        ns: com.posthog.hoglake.model.NamespaceInfo,
        uuid: UUID,
    ): String =
        if (ns.containment != null) {
            Containment.namespaceRoot(dataPath, ns.name, ns.containment) + "$uuid/"
        } else {
            dataPath.trimEnd('/') + "/data/$uuid/"
        }

    override fun status(
        catalog: String,
        operationId: UUID,
    ): TableCreation =
        operationTransaction { h ->
            val cat = CatalogRepo.require(h, catalog)
            load(h, cat.catalogId, operationId)
        }

    override fun abort(
        catalog: String,
        operationId: UUID,
    ): TableCreation {
        var replay = false
        var attempted: TableCreationDefinition? = null
        return observed("abort", catalog, operationId, { if (replay) "replayed" else it.state }, { attempted }) {
            operationTransaction { h ->
                val cat = CatalogRepo.require(h, catalog)
                val operation = load(h, cat.catalogId, operationId)
                attempted = operation.definition
                replay = operation.state != "prepared"
                if (operation.state == "prepared") transition(h, cat.catalogId, operationId, "aborted", "client_abort")
                load(h, cat.catalogId, operationId)
            }
        }
    }

    override fun publish(
        catalog: String,
        operationId: UUID,
        files: List<FileRegistration>,
        namespaceFence: NamespaceFence?,
    ): TableCreation {
        var replay = false
        var attempted: TableCreationDefinition? = null
        return observed("publish", catalog, operationId, { if (replay) "replayed" else it.state }, { attempted }) {
            operationTransaction { h ->
                val catalogId = CatalogRepo.require(h, catalog).catalogId
                Locks.acquireCatalogCommitLock(h, catalogId, catalog, CommitLockPath.DDL, lockTimeoutMs)
                val cat = CatalogRepo.require(h, catalog)
                val operation = load(h, cat.catalogId, operationId)
                attempted = operation.definition
                replay = operation.state != "prepared"
                val encoded = mapper.writeValueAsString(files)
                if (operation.state == "committed" || operation.state == "rejected") {
                    requireSame(h, cat.catalogId, operationId, "files", encoded)
                    return@operationTransaction operation
                }
                if (operation.state == "aborted") return@operationTransaction operation
                if (files.size > 10000) throw HoglakeException.Validation("too many files")
                if (files.map { it.path }.toSet().size != files.size) {
                    throw HoglakeException.Validation(
                        "duplicate file paths",
                    )
                }
                files.forEach {
                    if (!it.path.startsWith(
                            operation.writePath,
                        )
                    ) {
                        throw HoglakeException.Validation("file outside operation write_path")
                    }
                    it.validateFooterSize(required = true)
                }
                h.createUpdate(
                    """
                UPDATE hog_table_creation SET files = CAST(:files AS jsonb) WHERE catalog_id = :catalog AND
                operation_id = :operation
                """,
                )
                    .bind("files", encoded).bind("catalog", cat.catalogId).bind("operation", operationId).execute()
                val definition = operation.definition
                // A lookup that has turned ambiguous since prepare (a twin
                // created in another case) is a durable rejection, never a 422
                // that rolls back and leaves the receipt `prepared` until
                // expiry: `namespace_changed` here, `target_changed` below.
                val ns =
                    try {
                        NamespaceRepo.findLiveByName(h, cat.catalogId, definition.namespace)
                    } catch (e: HoglakeException.AmbiguousName) {
                        transition(h, cat.catalogId, operationId, "rejected", "namespace_changed")
                        return@operationTransaction load(h, cat.catalogId, operationId)
                    }
                if (ns != null) namespaceFence?.check(ns)
                val originalNamespace =
                    h.createQuery(
                        """
                    SELECT namespace_id FROM hog_table_creation
                    WHERE catalog_id = :catalog AND operation_id = :operation
                    """,
                    )
                        .bind("catalog", cat.catalogId).bind("operation", operationId).mapTo(Long::class.java).one()
                val replacement = definition.replacement
                // A replacement names what the caller read, so its target
                // resolves by fold like any lookup. A plain creation is TAKING
                // the name: only the exact spelling is an existing target
                // (`target_exists`), and a fold-equal table or view is the
                // creation's own collision, staged by createTable's
                // RelationNames.requireFree as on POST /tables
                // (docs/identifier-case.md, rollout step 3). Never
                // `ambiguous_name`: a legacy pair is just a collision here.
                // Same statement either way (liveFoldEqual, LIMIT 2).
                var targetAmbiguous = false
                val target =
                    ns?.let {
                        if (replacement != null) {
                            try {
                                TableRepo.findLive(h, cat.catalogId, it.namespaceId, definition.name)
                            } catch (e: HoglakeException.AmbiguousName) {
                                targetAmbiguous = true
                                null
                            }
                        } else {
                            TableRepo.liveFoldEqual(h, cat.catalogId, it.namespaceId, definition.name)
                                .firstOrNull { t -> t.name == definition.name }
                        }
                    }
                // Any recorded change to the target since the guarded
                // snapshot rejects the replacement — EXCEPT
                // 'table_compacted'. Compaction rewrites which files back
                // a table and never which rows are visible in it, so it
                // cannot invalidate anything a replacement read; and the
                // incarnation being retired here is about to have all its
                // files end-snapshotted anyway. Counting it meant a
                // CREATE OR REPLACE of a continuously compacted table
                // could never land: production publishes a compaction
                // group every couple of minutes on one table, and this
                // rejection is DURABLE (`rejected`/`target_changed`), so
                // an upload that outlived one interval burned its receipt
                // and the retry raced the next group. Same rule, and the
                // same reason, as CommitService.checkConflicts.
                val targetModified =
                    replacement != null && target != null &&
                        h.createQuery(
                            """
                        SELECT EXISTS (SELECT 1 FROM hog_snapshot_change
                        WHERE catalog_id = :catalog AND object_id = :table
                          AND snapshot_id > :snapshot
                          AND kind LIKE 'table_%' AND kind <> 'table_compacted')
                        """,
                        ).bind("catalog", cat.catalogId).bind("table", target.tableId)
                            .bind("snapshot", replacement.readSnapshot).mapTo(Boolean::class.java).one()
                val targetChanged =
                    replacement != null && (
                        replacement.readSnapshot < cat.earliestSnapshotId ||
                            target?.tableUuid != replacement.expectedTableUuid || targetModified
                    )
                if (ns == null || ns.namespaceId != originalNamespace) {
                    transition(h, cat.catalogId, operationId, "rejected", "namespace_changed")
                } else if (targetAmbiguous || targetChanged) {
                    transition(h, cat.catalogId, operationId, "rejected", "target_changed")
                } else if (replacement == null && target != null) {
                    transition(h, cat.catalogId, operationId, "rejected", "target_exists")
                } else {
                    // A receipt PREPARED under an older, laxer rule set
                    // can hold a definition this server now refuses — a
                    // reserved `_hog` name, a forest past the node cap, a
                    // shape a later check tightened. Letting the
                    // Validation escape rolls the transaction back and
                    // leaves the operation `prepared` FOREVER: every
                    // retry re-validates and re-fails, and the only exit
                    // is an explicit abort the client has no reason to
                    // send, since from its side publish is just 422-ing.
                    //
                    // `rejected` is the terminal state this belongs in.
                    // It is the same shape as target_exists and
                    // namespace_changed: the receipt was honestly
                    // prepared and is no longer publishable, through no
                    // fault of THIS call.
                    //
                    // Scoped to createTable deliberately. The file checks
                    // below are about the arguments of this call, and a
                    // client that posts a blank path deserves a 422 it
                    // can fix by posting again — not a dead receipt.
                    val table =
                        try {
                            catalogs.createTable(
                                h,
                                catalog,
                                definition.namespace,
                                definition.name,
                                definition.columns,
                                operation.tableUuid,
                                replacementTableId = target?.tableId,
                                partitionFields = definition.partitionFields,
                                sortFields = definition.sortFields,
                                comment = definition.comment,
                                properties = definition.properties,
                                author = definition.author,
                                message = definition.message,
                            )
                        } catch (e: HoglakeException.AlreadyExists) {
                            // A creation refused for a fold-equal table or view
                            // (HOGLAKE_REFUSE_COLLIDING_NAMES on; counted by
                            // requireFree already) is the same durable answer as
                            // the exact target: thrown, it would roll back and
                            // leave the receipt `prepared` until expiry. A
                            // replacement too: its target is excluded by id,
                            // so what refused it is a twin, and createTable
                            // throws before it allocates a snapshot or retires
                            // the target, so the transaction has written only
                            // the receipt's files and the target stays live.
                            transition(h, cat.catalogId, operationId, "rejected", "target_exists")
                            return@operationTransaction load(h, cat.catalogId, operationId)
                        } catch (e: HoglakeException.Validation) {
                            log.warn {
                                "table creation $operationId in $catalog was prepared with a " +
                                    "definition this server refuses (${e.message}); rejecting the " +
                                    "receipt rather than leaving it prepared forever"
                            }
                            transition(h, cat.catalogId, operationId, "rejected", "definition_invalid")
                            return@operationTransaction load(h, cat.catalogId, operationId)
                        }
                    check(table.columns == operation.columns)
                    val published = CatalogRepo.require(h, catalog)
                    commits.registerInitialFiles(
                        h,
                        cat.catalogId,
                        cat.dataPath,
                        // The STORED names: the commit path's prefix checks
                        // spell paths with them, and the definition may name
                        // the namespace in another case.
                        table.namespace,
                        table.name,
                        table.tableId,
                        published.headSnapshotId,
                        files,
                        operationId,
                    )
                    h.createUpdate(
                        """
                    UPDATE hog_table_creation SET state = 'committed', snapshot_id = :snapshot, schema_version = :version
                    WHERE catalog_id = :catalog AND operation_id = :operation
                    """,
                    ).bind("snapshot", published.headSnapshotId).bind("version", published.schemaVersion)
                        .bind("catalog", cat.catalogId).bind("operation", operationId).execute()
                }
                load(h, cat.catalogId, operationId)
            }
        }
    }

    private fun observed(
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
            // The block returns only after its database transaction commits or rolls back.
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

    private fun <T> operationTransaction(block: (Handle) -> T): T =
        try {
            jdbi.inTransactionUnchecked { h ->
                if (lockTimeoutMs > 0) {
                    h.createQuery("SELECT set_config('lock_timeout', :timeout, true)")
                        .bind("timeout", lockTimeoutMs.toString()).mapTo(String::class.java).one()
                }
                block(h)
            }
        } catch (e: UnableToExecuteStatementException) {
            if (Pg.isLockTimeout(e)) {
                throw HoglakeException.CommitQueueTimeout("table creation lock timed out after ${lockTimeoutMs}ms")
            }
            // `prepare` takes no commit lock, so one that resolved the
            // catalog (and its live namespace) and whose INSERT then ran into
            // a catalog drop — the namespace dropped and the catalog deleted
            // in between — fails the receipt's foreign key. The drop won the
            // race; the answer is the 404 the request gets a moment later.
            if (Pg.isCatalogForeignKeyViolation(e)) {
                throw HoglakeException.NotFound("catalog dropped while this table creation was in flight")
            }
            throw e
        }

    private fun exists(
        h: Handle,
        catalog: Long,
        operation: UUID,
    ): Boolean =
        h.createQuery(
            """
            SELECT count(*) FROM hog_table_creation
            WHERE catalog_id = :catalog AND operation_id = :operation
            """,
        )
            .bind("catalog", catalog).bind("operation", operation).mapTo(Int::class.java).one() == 1

    private fun requireSame(
        h: Handle,
        catalog: Long,
        operation: UUID,
        column: String,
        encoded: String,
    ) {
        check(column == "definition" || column == "files")
        if (column == "definition") {
            val stored =
                h.createQuery(
                    """
                SELECT definition::text FROM hog_table_creation
                WHERE catalog_id = :catalog AND operation_id = :operation
                """,
                ).bind("catalog", catalog).bind("operation", operation).mapTo(String::class.java).one()
            val normalized =
                TableCreationDefinitionCodec.encode(
                    TableCreationDefinitionCodec.decode(stored, "table creation operation $operation"),
                )
            val same =
                h.createQuery("SELECT CAST(:stored AS jsonb) = CAST(:requested AS jsonb)")
                    .bind("stored", normalized).bind("requested", encoded).mapTo(Boolean::class.java).one()
            if (!same) {
                throw HoglakeException.CommitConflict("operation id reused with a different definition")
            }
            return
        }
        val same =
            h.createQuery(
                """
                SELECT $column = CAST(:encoded AS jsonb) FROM hog_table_creation WHERE catalog_id = :catalog AND
                operation_id = :operation
                """,
            )
                .bind(
                    "encoded",
                    encoded,
                ).bind("catalog", catalog).bind("operation", operation).mapTo(Boolean::class.java).one()
        if (!same) throw HoglakeException.CommitConflict("operation id reused with a different $column")
    }

    private fun transition(
        h: Handle,
        catalog: Long,
        operation: UUID,
        state: String,
        reason: String,
    ) {
        h.createUpdate(
            """
            UPDATE hog_table_creation SET state = :state, reason = :reason WHERE catalog_id = :catalog AND
            operation_id = :operation AND state = 'prepared'
            """,
        )
            .bind("state", state).bind("reason", reason).bind("catalog", catalog).bind("operation", operation).execute()
    }

    private fun load(
        h: Handle,
        catalog: Long,
        operation: UUID,
    ): TableCreation {
        // Always lock before inspecting state. Publish acquires catalog -> operation;
        // other endpoints never acquire the catalog lock while holding this row.
        h.createQuery(
            """
            SELECT operation_id FROM hog_table_creation
            WHERE catalog_id = :catalog AND operation_id = :operation FOR UPDATE
            """,
        ).bind("catalog", catalog).bind("operation", operation).mapTo(UUID::class.java)
            .findOne().orElseThrow { HoglakeException.NotFound("table creation operation '$operation'") }
        // Lazy expiry is sufficient to fence late publication; no object deletion is performed.
        h.createUpdate(
            """
            UPDATE hog_table_creation SET state = 'aborted', reason = 'expired' WHERE catalog_id = :catalog AND
            operation_id = :operation AND state = 'prepared' AND expires_at <= clock_timestamp()
            """,
        )
            .bind("catalog", catalog).bind("operation", operation).execute()
        return h.createQuery(
            "SELECT * FROM hog_table_creation WHERE catalog_id = :catalog AND operation_id = :operation",
        )
            .bind("catalog", catalog).bind("operation", operation)
            .map { rs, _ ->
                val definition =
                    TableCreationDefinitionCodec.decode(
                        rs.getString("definition"),
                        "table creation operation $operation",
                    )
                TableCreation(
                    operation, rs.getObject("table_uuid", UUID::class.java), definition,
                    initialColumns(definition.columns),
                    rs.getString(
                        "write_path",
                    ),
                    rs.getString(
                        "state",
                    ),
                    rs.getObject("expires_at", java.time.OffsetDateTime::class.java).toInstant(),
                    rs.getObject("snapshot_id")?.let { (it as Number).toLong() },
                    rs.getObject("schema_version")?.let { (it as Number).toLong() }, rs.getString("reason"),
                )
            }.findOne().orElseThrow { HoglakeException.NotFound("table creation operation '$operation'") }
    }
}
