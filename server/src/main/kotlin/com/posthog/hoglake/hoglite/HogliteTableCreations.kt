package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.initialColumns
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.model.validateFooterSize
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.service.TableCreation
import com.posthog.hoglake.service.TableCreationBackend
import com.posthog.hoglake.service.TableCreationDefinition
import com.posthog.hoglake.service.TableCreationDefinitionCodec
import com.posthog.hoglake.service.TableMetadata
import com.posthog.hoglake.service.requireOperationMetadata
import com.posthog.hoglake.store.NamespaceFence
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * [TableCreationBackend] on hoglite: the prepare → publish|abort
 * protocol of [com.posthog.hoglake.service.TableCreationService] over
 * the tenant's `table_creations` table.
 *
 * Semantics ported from the Postgres path:
 *  - prepare is idempotent on the operation id: a replay with the same
 *    definition returns the receipt, a reuse with a different one is a
 *    409 ("operation id reused with a different definition").
 *  - publish's replay/terminal handling: `committed`/`rejected` compare
 *    the file list and return the receipt; `aborted` answers as-is.
 *  - publish's rejection reasons — `namespace_changed`,
 *    `target_changed` (any table_* change except `table_compacted`
 *    since the guarded read snapshot, or a uuid/expiry-floor miss),
 *    `target_exists`, `definition_invalid` — land as DURABLE receipt
 *    states, never as rolled-back 4xx that would strand the operation
 *    `prepared` forever.
 *  - a successful publish is ONE hoglite transaction: allocate the DDL
 *    snapshot, retire the replaced incarnation (drop mark + the
 *    consumer-fencing change pair), insert the new incarnation
 *    (identity, version, columns, specs, totals), register the initial
 *    files AT THAT SAME snapshot with server-assigned row lineage,
 *    settle the operation's upload claims (owner = operation id), and
 *    transition the receipt to `committed`.
 *  - lazy expiry: a `prepared` receipt past its 24h `expires_at` is
 *    aborted with reason `expired` on the next touch; no sweep, and no
 *    object deletion (same as Postgres).
 */
internal class HogliteTableCreations(
    private val store: HogliteCatalogStore,
) : TableCreationBackend {
    private val mapper = jacksonObjectMapper()
    private val preparedAndLive = "state = 'prepared' AND julianday(expires_at) > ${HogliteSchema.CREATION_NOW_SQL}"

    override fun prepare(
        catalog: String,
        operationId: UUID,
        definition: TableCreationDefinition,
        namespaceFence: NamespaceFence?,
    ): TableCreation {
        var replay = false
        return observed("prepare", catalog, operationId, { if (replay) "replayed" else it.state }, { definition }) {
            store.catalogOperation(catalog) {
                val meta = store.meta(catalog)
                val encoded = TableCreationDefinitionCodec.encode(definition)
                // Idempotent replay: the stored definition decides.
                loadOrNull(catalog, operationId)?.let { existing ->
                    replay = true
                    requireSameDefinition(existing, definition, operationId)
                    return@catalogOperation existing
                }
                // hoglake refuses a malformed definition at PREPARE, so the
                // receipt never records something publish must reject.
                TableMetadata.validateComment(definition.comment)
                TableMetadata.validateProperties(definition.properties)
                Identifiers.validate("table", definition.name)
                if (definition.columns.isEmpty()) {
                    throw HoglakeException.Validation("table '${definition.name}' must have at least one column")
                }
                com.posthog.hoglake.service.ColumnTrees.validate(definition.columns)
                val cols = initialColumns(definition.columns)
                AlterService.validatePartitionFields(cols, definition.partitionFields)
                AlterService.validateSortFields(cols, definition.sortFields)
                Identifiers.validate("namespace", definition.namespace)
                val ns = store.liveNamespace(catalog, definition.namespace)
                namespaceFence?.check(ns)
                // Sibling columns that differ only by case, and `_hog` in
                // another case, staged at PREPARE against the namespace (the
                // table has no id yet). Publish re-validates exact rules only,
                // so one creation is counted once.
                com.posthog.hoglake.service.ColumnTrees.validate(
                    definition.columns,
                    colliding = store.collidingNames.at(catalog, ns.namespaceId),
                )
                definition.replacement?.let {
                    if (it.expectedTableUuid != null) requireOperationMetadata(definition.author, definition.message)
                    if (it.readSnapshot < meta.earliestSnapshotId || it.readSnapshot > meta.head) {
                        throw HoglakeException.CommitConflict("replacement read snapshot is not retained")
                    }
                    val target =
                        tableAtOrNull(catalog, ns, definition.namespace, definition.name, it.readSnapshot)
                    if (target?.tableUuid != it.expectedTableUuid) {
                        throw HoglakeException.CommitConflict("replacement target does not match read snapshot")
                    }
                    // TableCreationService.prepare: no receipt is ever prepared
                    // for a replacement no definition could publish. Live at head
                    // is sound because the option has no unset; a set after the
                    // read snapshot is `target_changed` at publish, and publish's
                    // definition check below is the backstop.
                    if (target != null && store.liveLayouts(catalog).containsKey(target.tableId)) {
                        throw HoglakeException.Validation(
                            "cannot replace table '${definition.namespace}.${definition.name}': it has the " +
                                "object-prefix layout (object_prefix_field), which a replacement would not carry " +
                                "over; drop the table and create it instead",
                        )
                    }
                }
                // The receipt's write path carries a server-generated identity:
                // even a future catalog recreation and reused operation id
                // cannot reuse old object paths.
                val tableUuid = UUID.randomUUID()
                val namespacePath = if (ns.containment == null) "" else "${ns.name}/"
                val writePath = meta.dataPath.trimEnd('/') + "/data/$namespacePath$tableUuid/"
                val now = Instant.now()
                val tx = HogliteTx()
                if (namespaceFence != null) store.addNamespaceFence(tx, namespaceFence)
                // A racing prepare of the same operation id makes this guard
                // fail; the classify below re-reads and answers as a replay or
                // the reuse conflict, mirroring ON CONFLICT DO NOTHING.
                tx.expectZero(
                    "SELECT COUNT(*) FROM table_creations WHERE operation = ?",
                    operationId.toString(),
                ) {
                    val stored = store.loadCreationOrThrow(catalog, operationId)
                    if (stored.definition == definition) {
                        throw PrepareRaceWon(catalog, operationId, stored)
                    }
                    HoglakeException.CommitConflict("operation id reused with a different definition")
                }
                tx.add(
                    "INSERT INTO table_creations(operation, namespace_id, definition_json, table_uuid, write_path, " +
                        "state, expires_at, created_at) VALUES (?, ?, ?, ?, ?, 'prepared', ?, ?)",
                    operationId.toString(),
                    ns.namespaceId,
                    encoded,
                    tableUuid.toString(),
                    writePath,
                    HogliteSchema.fmt(now.plus(24, ChronoUnit.HOURS)),
                    HogliteSchema.fmt(now),
                )
                try {
                    store.runTx(catalog, HogliteCatalogStore.freshTxid("prepare"), null, tx)
                } catch (won: PrepareRaceWon) {
                    replay = true
                    return@catalogOperation won.receipt
                }
                return@catalogOperation loadOrNull(catalog, operationId)!!
            }
        }
    }

    override fun status(
        catalog: String,
        operationId: UUID,
    ): TableCreation =
        store.catalogOperation(catalog) {
            store.meta(catalog) // 404 first, as on the Postgres path
            store.loadCreationOrThrow(catalog, operationId, persistExpiry = false)
        }

    override fun abort(
        catalog: String,
        operationId: UUID,
    ): TableCreation {
        var replay = false
        var attempted: TableCreationDefinition? = null
        return observed("abort", catalog, operationId, { if (replay) "replayed" else it.state }, { attempted }) {
            store.catalogOperation(catalog) {
                val operation = store.loadCreationOrThrow(catalog, operationId)
                attempted = operation.definition
                replay = operation.state != "prepared"
                if (operation.state != "prepared") return@catalogOperation operation
                val tx = HogliteTx()
                val update =
                    tx.add(
                        "UPDATE table_creations SET state = 'aborted', " +
                            "reason = CASE WHEN julianday(expires_at) <= ${HogliteSchema.CREATION_NOW_SQL} " +
                            "THEN 'expired' ELSE 'client_abort' END " +
                            "WHERE operation = ? AND state = 'prepared'",
                        operationId.toString(),
                    )
                val result = store.runTx(catalog, HogliteCatalogStore.freshTxid("abort"), null, tx)
                replay = result[update].affected == 0L
                return@catalogOperation store.loadCreationOrThrow(catalog, operationId)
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
            store.catalogOperation(catalog) {
                val meta = store.meta(catalog)
                val operation = store.loadCreationOrThrow(catalog, operationId)
                attempted = operation.definition
                replay = operation.state != "prepared"
                val encodedFiles = mapper.writeValueAsString(files)
                // Terminal receipts are the answer to every retry.
                if (operation.state == "committed" || operation.state == "rejected") {
                    requireSameFiles(catalog, operationId, encodedFiles)
                    return@catalogOperation operation
                }
                if (operation.state == "aborted") return@catalogOperation operation
                if (files.size > 10000) throw HoglakeException.Validation("too many files")
                if (files.map { it.path }.toSet().size != files.size) {
                    throw HoglakeException.Validation("duplicate file paths")
                }
                files.forEach {
                    if (!it.path.startsWith(operation.writePath) || !pathStaysUnder(it.path, operation.writePath)) {
                        throw HoglakeException.Validation("file outside operation write_path")
                    }
                    it.validateFooterSize(required = true)
                }
                val definition = operation.definition
                // The namespace resolves by fold to its stored name, which the
                // new rows carry and the containment check compares.
                // A lookup that has turned ambiguous since prepare (a twin
                // created in another case) is a durable rejection, never a 422
                // that rolls back and leaves the receipt `prepared` until expiry:
                // `namespace_changed` here, `target_changed` for the target.
                var nsAmbiguous = false
                val nsInfo =
                    try {
                        store.resolveNamespace(
                            definition.namespace,
                            store.queryCatalog(
                                catalog,
                                HogliteNames.LIVE_NAMESPACE_CANDIDATES,
                                *HogliteNames.nameArgs(definition.namespace).toTypedArray(),
                            ).rows,
                        )
                    } catch (e: HoglakeException.AmbiguousName) {
                        nsAmbiguous = true
                        null
                    }
                val ns = nsInfo?.namespaceId
                if (nsInfo != null) namespaceFence?.check(nsInfo)
                val originalNamespace =
                    store.queryCatalog(
                        catalog,
                        "SELECT namespace_id FROM table_creations WHERE operation = ?",
                        operationId.toString(),
                    ).firstRow()!![0].asLong()
                val replacement = definition.replacement
                // A replacement (guarded or replace-if-absent) names what the
                // caller read, so its target resolves by fold ([NameResolution])
                // like any lookup: replacing `events` retires `Events`, as
                // TableCreationService's TableRepo.findLive does. A plain
                // creation is TAKING the name: only the exact spelling is the
                // existing target (`target_exists`); another spelling, a legacy
                // pair included, is a fold collision, staged in the transaction
                // below as CatalogStore.createTable stages it.
                var targetAmbiguous = false
                val target =
                    nsInfo?.let {
                        val rows =
                            store.queryCatalog(
                                catalog,
                                "SELECT t.id, t.table_uuid, t.name FROM tables t " +
                                    "WHERE t.namespace = ? AND t.name = ? COLLATE NOCASE " +
                                    "AND t.dropped_snapshot IS NULL " +
                                    "ORDER BY t.name = ? DESC, t.name LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                                it.name,
                                definition.name,
                                definition.name,
                            ).rows
                        if (replacement != null) {
                            try {
                                NameResolution.resolve(
                                    "table",
                                    definition.name,
                                    rows,
                                    NameResolution.inNamespace(it.name),
                                ) { r -> r[2].asString() }
                            } catch (e: HoglakeException.AmbiguousName) {
                                targetAmbiguous = true
                                null
                            }
                        } else {
                            rows.firstOrNull { r -> r[2].asString() == definition.name }
                        }
                    }
                val targetModified =
                    replacement != null && target != null &&
                        store.queryCatalog(
                            catalog,
                            "SELECT COUNT(*) FROM changes WHERE object_id = ? AND snapshot_id > ? " +
                                "AND kind LIKE 'table_%' AND kind <> 'table_compacted'",
                            target[0].asLong(),
                            replacement.readSnapshot,
                        ).firstRow()!![0].asLong() > 0
                val targetChanged =
                    replacement != null && (
                        replacement.readSnapshot < meta.earliestSnapshotId ||
                            target?.get(1)?.asString() != replacement.expectedTableUuid?.toString() ||
                            targetModified
                    )
                val rejectReason =
                    when {
                        nsAmbiguous || ns == null || ns != originalNamespace -> "namespace_changed"
                        targetAmbiguous || targetChanged -> "target_changed"
                        replacement == null && target != null -> "target_exists"
                        else -> null
                    }
                if (rejectReason != null) {
                    // The attempted files are recorded WITH the rejection, so a
                    // replay of the same publish compares equal (Postgres writes
                    // the payload before the rejection branches).
                    val tx = HogliteTx()
                    tx.affectOne(
                        "UPDATE table_creations SET files_json = ? WHERE operation = ? AND $preparedAndLive",
                        encodedFiles,
                        operationId.toString(),
                    ) {
                        throw PublishRace(store.loadCreationOrThrow(catalog, operationId))
                    }
                    tx.affectOne(
                        "UPDATE table_creations SET state = 'rejected', reason = ? " +
                            "WHERE operation = ? AND $preparedAndLive",
                        rejectReason,
                        operationId.toString(),
                    ) { throw PublishRace(store.loadCreationOrThrow(catalog, operationId)) }
                    try {
                        store.runTx(catalog, HogliteCatalogStore.freshTxid("publish-reject"), null, tx)
                    } catch (race: PublishRace) {
                        replay = true
                        // The winner's receipt answers only a replay of the SAME
                        // payload; a different payload raced is the typed reuse.
                        if (race.receipt.state != "aborted") requireSameFiles(catalog, operationId, encodedFiles)
                        return@catalogOperation race.receipt
                    }
                    return@catalogOperation store.loadCreationOrThrow(catalog, operationId)
                }

                // The publish transaction. Every preflight fact that could have
                // changed is re-asserted as a guard inside it.
                val cols = initialColumns(definition.columns)
                val maxFieldId = cols.flatMap { it.selfAndDescendants() }.maxOf { it.fieldId }
                val newIdSql = "(SELECT next_table_id - 1 FROM meta WHERE id = 1)"
                val tx = HogliteTx()
                if (namespaceFence != null) store.addNamespaceFence(tx, namespaceFence)
                // The stored namespace name: containment compares path prefixes as bytes.
                val storedNamespace = checkNotNull(nsInfo) { "a publish past the reject branch has its namespace" }.name
                guardContainment(catalog, tx, meta.dataPath, storedNamespace, definition.name, files)
                tx.affectOne(
                    "UPDATE table_creations SET files_json = ? WHERE operation = ? AND $preparedAndLive",
                    encodedFiles,
                    operationId.toString(),
                ) {
                    // A concurrent abort/expiry won; answer with the receipt it left.
                    throw PublishRace(store.loadCreationOrThrow(catalog, operationId))
                }
                tx.expectOne(
                    "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
                    originalNamespace,
                ) { nsChangedRace }
                if (replacement != null) {
                    // The expiry floor, in-tx and FIRST: the changes guard below
                    // only proves "no change since read_snapshot" while that
                    // window is retained. A sweep that advanced past it after
                    // the preflight read may have purged the change row of an
                    // acknowledged append, and an empty window would then pass.
                    // Same guard, same reason, as commit and alter; the
                    // preflight's answer to an unretained snapshot is
                    // `target_changed`, so the race is too.
                    tx.expectZero(
                        "SELECT COUNT(*) FROM meta WHERE id = 1 AND earliest_snapshot_id > ?",
                        replacement.readSnapshot,
                    ) { targetChangedRace }
                    val expectedUuid = replacement.expectedTableUuid
                    if (expectedUuid == null) {
                        // Replace-if-absent: the name was free at read_snapshot
                        // and (preflight) still is. Nothing is retired; a table
                        // that appeared since is a changed target, as the
                        // preflight would have answered.
                        // By fold, as the preflight resolves the target.
                        // Through `tables`' head name (a live table's head name
                        // is its live version's), keyed on the stored namespace:
                        // one search of tables_live_name_nocase, and one
                        // namespace's live tables on a tenant without it.
                        tx.expectZero(
                            "SELECT COUNT(*) FROM tables t " +
                                "WHERE t.namespace = ? AND t.name = ? COLLATE NOCASE AND t.dropped_snapshot IS NULL " +
                                "AND t.namespace_id = ?",
                            storedNamespace,
                            definition.name,
                            originalNamespace,
                        ) { targetChangedRace }
                    } else {
                        // The guarded target must still be the live incarnation,
                        // and nothing but compaction may have touched it since
                        // the read. The preflight proved target's uuid matches.
                        // By the resolved target's id: the target may be spelled
                        // otherwise than the definition (it resolved by fold).
                        tx.expectOne(
                            "SELECT COUNT(*) FROM tables t JOIN table_versions v ON v.table_id = t.id " +
                                "WHERE t.id = ? AND v.namespace_id = ? AND v.end_snapshot IS NULL " +
                                "AND t.dropped_snapshot IS NULL AND t.table_uuid = ?",
                            checkNotNull(target) { "a matched replacement target is live" }[0].asLong(),
                            originalNamespace,
                            expectedUuid.toString(),
                        ) { targetChangedRace }
                        tx.expectZero(
                            "SELECT COUNT(*) FROM changes WHERE object_id = ? AND snapshot_id > ? " +
                                "AND kind LIKE 'table_%' AND kind <> 'table_compacted'",
                            checkNotNull(target) { "a matched replacement target is live" }[0].asLong(),
                            replacement.readSnapshot,
                        ) { targetChangedRace }
                    }
                } else {
                    tx.expectZero(
                        "SELECT COUNT(*) FROM tables t JOIN table_versions v ON v.table_id = t.id " +
                            "WHERE v.namespace_id = ? AND v.name = ? AND v.end_snapshot IS NULL " +
                            "AND t.dropped_snapshot IS NULL",
                        originalNamespace,
                        definition.name,
                    ) { targetExistsRace }
                }
                // A definition the server NOW refuses (prepared under a laxer
                // binary) must land as a durable rejection, not a 422 that
                // strands the receipt prepared forever.
                try {
                    TableMetadata.validateComment(definition.comment)
                    TableMetadata.validateProperties(definition.properties)
                    Identifiers.validate("table", definition.name)
                    com.posthog.hoglake.service.ColumnTrees.validate(definition.columns)
                    AlterService.validatePartitionFields(cols, definition.partitionFields)
                    AlterService.validateSortFields(cols, definition.sortFields)
                    // CatalogService.createTable's backstop: replacing a table
                    // with the object-prefix layout would mint an incarnation
                    // without it under the same path scope. Reaching here means
                    // the receipt was prepared without prepare's check (an older
                    // binary); rejected, never left prepared. The layout cannot
                    // be set between this read and the transaction without a
                    // `table_altered` change, which the guard above refuses.
                    val replacingLayoutTable =
                        replacement != null && target != null &&
                            store.liveLayouts(catalog).containsKey(target[0].asLong())
                    if (replacingLayoutTable) {
                        throw HoglakeException.Validation(
                            "cannot replace table '${definition.namespace}.${definition.name}': it has the " +
                                "object-prefix layout, which a replacement would not carry over",
                        )
                    }
                } catch (e: HoglakeException.Validation) {
                    return@catalogOperation rejectDurably(
                        catalog,
                        operationId,
                        encodedFiles,
                        "definition_invalid",
                    ) { replay = true }
                }

                tx.allocateDdlSnapshot()
                tx.insertSnapshotRow(definition.author, definition.message)
                // Only a replacement that found a live target retires one (and
                // fences the new incarnation's feed): CatalogService.createTable
                // keys both on replacementTableId, which is null for
                // replace-if-absent.
                val retired = target?.takeIf { replacement != null }?.get(0)?.asLong()
                if (retired != null) {
                    val oldId = retired
                    tx.add(
                        "INSERT INTO changes(snapshot_id, kind, object_id) " +
                            "VALUES (${HogliteSchema.HEAD_SQL}, 'table_dropped', ?)",
                        oldId,
                    )
                    tx.affectOne(
                        "UPDATE tables SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} WHERE id = ?",
                        oldId,
                    ) { targetChangedRace }
                    tx.affectOne(
                        "UPDATE table_versions SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                            "WHERE table_id = ? AND end_snapshot IS NULL",
                        oldId,
                    ) { targetChangedRace }
                    tx.add(
                        "UPDATE columns SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                            "WHERE table_id = ? AND end_snapshot IS NULL",
                        oldId,
                    )
                }
                // Fold collisions of the name being taken: a live table in
                // another spelling, a live view in any. A replaced target is
                // excluded BY ID: it is dropped by the retire statements above,
                // but a refusal's stored name is re-read after the rollback,
                // when it is live again, and must name the sibling, not it.
                // (Publish answers that refusal as `rejected`/`target_exists`,
                // so the name reaches only the exception, as on PostgreSQL.)
                val staged =
                    store.stageTableName(
                        catalog,
                        tx,
                        originalNamespace,
                        storedNamespace,
                        definition.name,
                        selfId = retired,
                    )
                tx.affectOne(
                    "UPDATE meta SET next_table_id = next_table_id + 1 WHERE id = 1",
                ) { HoglakeException.NotFound("catalog '$catalog'") }
                tx.add(
                    "INSERT INTO tables(id, namespace_id, namespace, name, table_uuid, replaced_table_id, " +
                        "next_field_id, created_snapshot) " +
                        "VALUES ($newIdSql, ?, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                    originalNamespace,
                    storedNamespace,
                    definition.name,
                    operation.tableUuid.toString(),
                    retired,
                    maxFieldId + 1,
                )
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_created', $newIdSql)",
                )
                if (retired != null) {
                    // The new incarnation's feed fences consumers whose window
                    // starts before publication (same pair as truncate).
                    tx.add(
                        "INSERT INTO changes(snapshot_id, kind, object_id) " +
                            "VALUES (${HogliteSchema.HEAD_SQL}, 'table_altered', $newIdSql)",
                    )
                    tx.add(
                        "INSERT INTO changes(snapshot_id, kind, object_id) " +
                            "VALUES (${HogliteSchema.HEAD_SQL}, 'table_deleted_from', $newIdSql)",
                    )
                }
                tx.add(
                    "INSERT INTO table_versions(table_id, namespace_id, namespace, name, comment, properties_json, " +
                        "begin_snapshot) VALUES ($newIdSql, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                    originalNamespace,
                    storedNamespace,
                    definition.name,
                    definition.comment,
                    mapper.writeValueAsString(definition.properties),
                )
                store.insertColumnRows(tx, newIdSql, cols)
                tx.add("INSERT INTO table_totals(table_id) VALUES ($newIdSql)")
                if (definition.partitionFields.isNotEmpty()) {
                    tx.add(
                        "INSERT INTO partition_specs(table_id, spec_id, fields_json, begin_snapshot) " +
                            "VALUES ($newIdSql, 1, ?, ${HogliteSchema.HEAD_SQL})",
                        mapper.writeValueAsString(definition.partitionFields),
                    )
                }
                if (definition.sortFields.isNotEmpty()) {
                    tx.add(
                        "INSERT INTO sort_specs(table_id, spec_id, fields_json, begin_snapshot) " +
                            "VALUES ($newIdSql, 1, ?, ${HogliteSchema.HEAD_SQL})",
                        mapper.writeValueAsString(definition.sortFields),
                    )
                }

                // registerInitialFiles, AT the creation snapshot: file rows with
                // server-assigned row lineage from the new table's zeroed
                // allocator, the claims the operation owned settled, and the
                // removal-queue refusal.
                if (files.isNotEmpty()) {
                    val liveColumnTypes =
                        cols.flatMap { it.selfAndDescendants() }
                            .filter { !it.def.type.isNested }
                            .associate { it.fieldId to it.def.type }
                    val specFieldCount =
                        definition.partitionFields.size.takeIf { definition.partitionFields.isNotEmpty() }
                    val specId: Long? = if (specFieldCount != null) 1L else null
                    tx.expectZero(
                        "SELECT COUNT(*) FROM removals WHERE drained_at IS NULL AND path IN " +
                            "(${files.joinToString(",") { "?" }})",
                        *files.map { it.path }.toTypedArray(),
                    ) {
                        HoglakeException.CommitConflict(
                            "path(s) scheduled for deletion by the cleanup queue; use fresh paths, " +
                                "or retry after the removal queue drains",
                        )
                    }
                    tx.affectOne(
                        "UPDATE meta SET next_file_id = next_file_id + ${files.size} WHERE id = 1",
                    ) { HoglakeException.NotFound("catalog '$catalog'") }
                    var rowOffset = 0L
                    files.forEachIndexed { i, f ->
                        val sanitized =
                            HogliteCommit.validateFile(
                                f,
                                "${definition.namespace}.${definition.name}",
                                specFieldCount,
                                liveColumnTypes,
                            )
                        val idSql = "(SELECT next_file_id - ${files.size} + $i FROM meta WHERE id = 1)"
                        tx.add(
                            "INSERT INTO files(id, table_id, path, record_count, file_size_bytes, footer_size, " +
                                "row_id_start, spec_id, partition_values_json, stats_state, stats_json, " +
                                "split_offsets_json, begin_snapshot) " +
                                "VALUES ($idSql, $newIdSql, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                            f.path,
                            f.recordCount,
                            f.fileSizeBytes,
                            f.footerSize,
                            rowOffset,
                            specId,
                            f.partitionValues?.let { mapper.writeValueAsString(it) },
                            if (sanitized == null) "pending" else "provided",
                            sanitized?.let { mapper.writeValueAsString(it) },
                            f.splitOffsets?.let { mapper.writeValueAsString(it) },
                        )
                        rowOffset = Math.addExact(rowOffset, f.recordCount)
                    }
                    tx.add(
                        "UPDATE tables SET next_row_id = next_row_id + $rowOffset WHERE id = $newIdSql",
                    )
                    tx.add(
                        "UPDATE table_totals SET record_count = ?, file_count = ?, file_size_bytes = ? " +
                            "WHERE table_id = $newIdSql",
                        files.sumOf { it.recordCount },
                        files.size.toLong(),
                        files.sumOf { it.fileSizeBytes },
                    )
                    tx.add(
                        "INSERT INTO changes(snapshot_id, kind, object_id) " +
                            "VALUES (${HogliteSchema.HEAD_SQL}, 'table_inserted_into', $newIdSql)",
                    )
                    // Settle the operation's claims (owner = operation id), the
                    // same decision decideClaims makes for commits.
                    val claimPaths = files.associate { it.path to "data" }
                    val toSettle = HogliteCommit.decideClaims(store, catalog, claimPaths, operationId)
                    for (uploadId in toSettle) {
                        tx.affectOne(
                            "UPDATE uploads SET state = 'registered' " +
                                "WHERE upload_id = ? AND state = 'active' AND owner = ?",
                            uploadId,
                            operationId.toString(),
                        ) {
                            HoglakeException.CommitConflict(
                                "upload is fenced, already registered, or belongs to another operation",
                            )
                        }
                    }
                }
                tx.affectOne(
                    "UPDATE table_creations SET state = 'committed', snapshot_id = ${HogliteSchema.HEAD_SQL}, " +
                        "schema_version = (SELECT schema_version FROM meta WHERE id = 1) " +
                        "WHERE operation = ? AND $preparedAndLive",
                    operationId.toString(),
                ) { throw PublishRace(store.loadCreationOrThrow(catalog, operationId)) }
                try {
                    staged(store.runTx(catalog, HogliteCatalogStore.freshTxid("publish"), null, tx))
                } catch (race: PublishRace) {
                    replay = true
                    if (race.receipt.state != "aborted") requireSameFiles(catalog, operationId, encodedFiles)
                    return@catalogOperation race.receipt
                } catch (e: HoglakeException) {
                    when (e) {
                        // The three durable guards; anything else (removal queue,
                        // claim settle) stays the transient refusal the caller
                        // retries.
                        nsChangedRace -> return@catalogOperation rejectDurably(
                            catalog,
                            operationId,
                            encodedFiles,
                            "namespace_changed",
                        ) { replay = true }
                        targetChangedRace -> return@catalogOperation rejectDurably(
                            catalog,
                            operationId,
                            encodedFiles,
                            "target_changed",
                        ) { replay = true }
                        targetExistsRace -> return@catalogOperation rejectDurably(
                            catalog,
                            operationId,
                            encodedFiles,
                            "target_exists",
                        ) { replay = true }
                        // A creation's staged collision with the flag on (a
                        // fold-equal table, or a view in any spelling; counted
                        // by the staging): the same durable answer as the
                        // exact target, as TableCreationService answers it.
                        // A replacement too: hoglited rolled the whole
                        // transaction back, retirement included, so the target
                        // is live as before and only the receipt is written.
                        is HoglakeException.AlreadyExists -> return@catalogOperation rejectDurably(
                            catalog,
                            operationId,
                            encodedFiles,
                            "target_exists",
                        ) { replay = true }
                        else -> throw e
                    }
                }
                return@catalogOperation store.loadCreationOrThrow(catalog, operationId)
            }
        }
    }

    /**
     * Land the operation's terminal REJECTED receipt (with the attempted
     * payload recorded, so a replay compares equal) and answer it.
     */
    private fun rejectDurably(
        catalog: String,
        operationId: UUID,
        encodedFiles: String,
        reason: String,
        onReplay: () -> Unit,
    ): TableCreation {
        val tx = HogliteTx()
        tx.affectOne(
            "UPDATE table_creations SET files_json = ? WHERE operation = ? AND $preparedAndLive",
            encodedFiles,
            operationId.toString(),
        ) { throw PublishRace(store.loadCreationOrThrow(catalog, operationId)) }
        tx.affectOne(
            "UPDATE table_creations SET state = 'rejected', reason = ? WHERE operation = ? AND $preparedAndLive",
            reason,
            operationId.toString(),
        ) { throw PublishRace(store.loadCreationOrThrow(catalog, operationId)) }
        try {
            store.runTx(catalog, HogliteCatalogStore.freshTxid("publish-reject"), null, tx)
        } catch (race: PublishRace) {
            onReplay()
            if (race.receipt.state != "aborted") requireSameFiles(catalog, operationId, encodedFiles)
            return race.receipt
        }
        return store.loadCreationOrThrow(catalog, operationId)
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

    /** registerInitialFiles checks this under PG's lock; the guard closes our preflight-to-tx gap. */
    private fun guardContainment(
        catalog: String,
        tx: HogliteTx,
        dataPath: String,
        namespace: String,
        table: String,
        files: List<FileRegistration>,
    ) {
        if (files.isEmpty()) return
        val names = setOf(namespace) + files.flatMap { Containment.segments(dataPath, it.path) }

        fun contained(): Set<String> =
            store.queryCatalog(
                catalog,
                "SELECT name FROM namespaces WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL " +
                    "AND name IN (SELECT value FROM json_each(?))",
                mapper.writeValueAsString(names),
            ).rows.map { it[0].asString() }.toSet()

        fun refusal(current: Set<String>): HoglakeException.ContainmentViolation? {
            for (file in files) {
                val why = Containment.violation(dataPath, namespace, file.path, current) ?: continue
                return HoglakeException.ContainmentViolation(
                    "$why; refused $namespace.$table path '${file.path}'",
                    "$namespace.$table",
                )
            }
            return null
        }
        val current = contained()
        refusal(current)?.let { throw it }
        val uncontained = names - current
        if (uncontained.isNotEmpty()) {
            tx.expectZero(
                "SELECT COUNT(*) FROM namespaces WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL " +
                    "AND name IN (SELECT value FROM json_each(?))",
                mapper.writeValueAsString(uncontained),
            ) {
                val changed = refusal(contained())
                if (changed != null) {
                    changed
                } else {
                    HoglakeException.CommitConflict("namespace containment changed during publication")
                }
            }
        }
    }

    /** Same-definition check for a prepare replay (decoded structures, not bytes). */
    private fun requireSameDefinition(
        existing: TableCreation,
        requested: TableCreationDefinition,
        operationId: UUID,
    ) {
        if (existing.definition != requested) {
            throw HoglakeException.CommitConflict("operation id reused with a different definition")
        }
    }

    private fun requireSameFiles(
        catalog: String,
        operationId: UUID,
        encodedFiles: String,
    ) {
        val stored =
            store.queryCatalog(
                catalog,
                "SELECT files_json FROM table_creations WHERE operation = ?",
                operationId.toString(),
            ).firstRow()?.get(0) as? String
        val same =
            stored != null &&
                mapper.readValue<List<FileRegistration>>(stored) ==
                mapper.readValue<List<FileRegistration>>(encodedFiles)
        if (!same) throw HoglakeException.CommitConflict("operation id reused with a different files")
    }

    private fun transition(
        catalog: String,
        operationId: UUID,
        state: String,
        reason: String,
    ) {
        val tx = HogliteTx()
        tx.add(
            "UPDATE table_creations SET state = ?, reason = ? WHERE operation = ? AND state = 'prepared'",
            state,
            reason,
            operationId.toString(),
        )
        store.runTx(catalog, HogliteCatalogStore.freshTxid("transition"), null, tx)
    }

    private fun tableAtOrNull(
        catalog: String,
        ns: NamespaceInfo,
        namespace: String,
        table: String,
        at: Long,
    ): HogliteCatalogStore.TableRow? =
        try {
            store.tableAt(catalog, ns.namespaceId, namespace, table, at, ns.name)
        } catch (e: HoglakeException.NotFound) {
            null
        }

    private fun loadOrNull(
        catalog: String,
        operationId: UUID,
    ): TableCreation? =
        try {
            store.loadCreationOrThrow(catalog, operationId)
        } catch (e: HoglakeException.NotFound) {
            null
        }

    /** A prepare that lost the race to an identical one: the winner's receipt is the answer. */
    private class PrepareRaceWon(
        catalog: String,
        operationId: UUID,
        val receipt: TableCreation,
    ) : RuntimeException("prepare race on $operationId in $catalog")

    /** A publish whose receipt transitioned mid-flight: the new receipt is the answer. */
    private class PublishRace(val receipt: TableCreation) : RuntimeException("publish race")

    /*
     * Publish-time guard failures that must land as DURABLE rejections
     * (the operation's terminal receipt), matched by IDENTITY so a
     * lookalike transient conflict — the removal-queue guard, a claim
     * settle — still propagates to the caller as retryable.
     */
    private val nsChangedRace = HoglakeException.NotFound("namespace changed during publication")
    private val targetChangedRace = HoglakeException.CommitConflict("replacement target changed during publication")
    private val targetExistsRace = HoglakeException.AlreadyExists("table appeared during publication")
}
