package com.posthog.hoglake.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.commit.ClaimSettlementRow
import com.posthog.hoglake.commit.CommitProtocol
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataTxBuilder
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.initialColumns
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.store.NamespaceFence
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * Shared atomic [TableCreationBackend] (prepare -> publish|abort with durable
 * receipts) over [MetadataDb] on the converged `hog_*` schema.
 *
 * Runs identical SQL on PostgreSQL and converged SQLite, reusing
 * [TableCreationProtocol], [TableCreationDefinitionCodec], [ColumnTrees],
 * [Containment], and [CommitProtocol].
 */
class MetadataDbTableCreationBackend(
    private val db: MetadataDb,
    internal val collidingNames: CollidingNames = CollidingNames(),
) : TableCreationBackend {
    private val reader = MetadataDbCatalogReader(db)

    override fun prepare(
        catalog: String,
        operationId: UUID,
        definition: TableCreationDefinition,
        namespaceFence: NamespaceFence?,
    ): TableCreation {
        var replay = false
        return TableCreationProtocol.observed(
            "prepare",
            catalog,
            operationId,
            { if (replay) "replayed" else it.state },
            { definition },
        ) {
            db.inOperation(catalog, "table creation prepare") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val encoded = TableCreationDefinitionCodec.encode(definition)

                loadOrNull(catalog, cid, operationId)?.let { existing ->
                    replay = true
                    requireSameDefinition(existing, definition)
                    return@inOperation existing
                }

                TableCreationProtocol.validateDefinition(definition)
                val ns =
                    reader.findLiveNamespace(catalog, cid, definition.namespace)
                        ?: throw HoglakeException.NotFound(
                            "namespace '${definition.namespace}' in catalog '$catalog'",
                        )
                namespaceFence?.check(ns)
                ColumnTrees.validate(
                    definition.columns,
                    colliding = collidingNames.at(cat.name, ns.namespaceId),
                )
                definition.replacement?.let { rep ->
                    TableCreationProtocol.validateReplacementSnapshot(
                        rep,
                        cat.earliestSnapshotId,
                        cat.headSnapshotId,
                        definition.author,
                        definition.message,
                    )
                    val target =
                        reader.findTableAt(catalog, cid, ns.namespaceId, ns.name, definition.name, rep.readSnapshot)
                    TableCreationProtocol.validateReplacementTarget(
                        definition.namespace,
                        definition.name,
                        rep,
                        target?.tableUuid,
                    ) {
                        target != null && hasLiveLayout(catalog, cid, target.tableId)
                    }
                }

                val tableUuid = UUID.randomUUID()
                val writePath = TableCreationProtocol.writePath(cat.dataPath, ns, tableUuid)
                val expiresAt = Instant.now().plus(24, ChronoUnit.HOURS)
                val d = db.dialect

                db.writeBatch(catalog, "prepare", replay = WriteReplay.DDL) {
                    namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }
                    execute(
                        """
                        ${d.insertIgnorePrefix()} hog_table_creation
                            (catalog_id, operation_id, namespace_id, definition, table_uuid,
                             write_path, state, expires_at)
                        VALUES (:cid, :opId, :nsId, ${d.jsonParam("def")}, :uuid, :wp, 'prepared', :exp)
                        ${d.insertIgnoreSuffix("catalog_id, operation_id")}
                        """,
                        mapOf(
                            "cid" to cid,
                            "opId" to d.bindUuid(operationId),
                            "nsId" to ns.namespaceId,
                            "def" to encoded,
                            "uuid" to d.bindUuid(tableUuid),
                            "wp" to writePath,
                            "exp" to expiresAt,
                        ),
                    )
                }
                val stored = loadOrThrow(catalog, cid, operationId)
                if (stored.tableUuid != tableUuid) {
                    requireSameDefinition(stored, definition)
                    replay = true
                }
                stored
            }
        }
    }

    override fun status(
        catalog: String,
        operationId: UUID,
    ): TableCreation =
        db.inOperation(catalog, "table creation status") {
            val cat = reader.requireCatalog(catalog)
            loadOrThrow(catalog, cat.catalogId, operationId, persistExpiry = false)
        }

    override fun abort(
        catalog: String,
        operationId: UUID,
    ): TableCreation {
        var replay = false
        var attempted: TableCreationDefinition? = null
        return TableCreationProtocol.observed(
            "abort",
            catalog,
            operationId,
            { if (replay) "replayed" else it.state },
            { attempted },
        ) {
            db.inOperation(catalog, "table creation abort") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val operation = loadOrThrow(catalog, cid, operationId)
                attempted = operation.definition
                replay = operation.state != "prepared"
                if (operation.state != "prepared") return@inOperation operation
                val d = db.dialect
                val res =
                    db.writeBatch(catalog, "abort") {
                        execute(
                            """
                            UPDATE hog_table_creation
                               SET state = 'aborted',
                                   reason = CASE WHEN expires_at <= ${d.clockNowSql()}
                                                 THEN 'expired' ELSE 'client_abort' END
                             WHERE catalog_id = :cid
                               AND operation_id = :opId
                               AND state = 'prepared'
                            """,
                            mapOf("cid" to cid, "opId" to d.bindUuid(operationId)),
                        )
                    }
                replay = res[0].affected == 0L
                loadOrThrow(catalog, cid, operationId)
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
        return TableCreationProtocol.observed(
            "publish",
            catalog,
            operationId,
            { if (replay) "replayed" else it.state },
            { attempted },
        ) {
            db.inOperation(catalog, "table creation publish") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val d = db.dialect
                val loaded = loadRowOrThrow(catalog, cid, operationId)
                val operation = loaded.creation
                attempted = operation.definition
                replay = operation.state != "prepared"
                val encodedFiles = JSON.writeValueAsString(files)
                if (operation.state == "committed" || operation.state == "rejected") {
                    requireSameFiles(catalog, cid, operationId, encodedFiles)
                    return@inOperation operation
                }
                if (operation.state == "aborted") return@inOperation operation
                TableCreationProtocol.validatePublishFiles(files, operation.writePath)

                val definition = operation.definition
                var nsAmbiguous = false
                val nsInfo =
                    try {
                        reader.findLiveNamespace(catalog, cid, definition.namespace)
                    } catch (_: HoglakeException.AmbiguousName) {
                        nsAmbiguous = true
                        null
                    }
                if (nsInfo != null) namespaceFence?.check(nsInfo)
                val originalNamespace = loaded.namespaceId
                val replacement = definition.replacement

                var targetAmbiguous = false
                val target =
                    nsInfo?.let { ns ->
                        val rows =
                            db.query(
                                catalog,
                                """
                                SELECT t.table_id, t.table_uuid, tv.name
                                  FROM hog_table t
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = t.catalog_id
                                   AND tv.table_id = t.table_id
                                   AND tv.end_snapshot IS NULL
                                 WHERE t.catalog_id = :cid
                                   AND tv.namespace_id = :nsId
                                   AND t.dropped_snapshot IS NULL
                                   AND ${d.foldedEquals("tv.name", "name")}
                                 ${d.exactFirstOrderBy("tv.name", "name", NameResolution.CANDIDATE_LIMIT)}
                                """,
                                mapOf("cid" to cid, "nsId" to ns.namespaceId, "name" to definition.name),
                            ).rows
                        if (replacement != null) {
                            try {
                                NameResolution.resolve(
                                    "table",
                                    definition.name,
                                    rows,
                                    NameResolution.inNamespace(ns.name),
                                ) { r -> r.string("name") }
                            } catch (_: HoglakeException.AmbiguousName) {
                                targetAmbiguous = true
                                null
                            }
                        } else {
                            rows.firstOrNull { r -> r.string("name") == definition.name }
                        }
                    }

                val targetId = target?.long("table_id")
                val targetUuid = target?.uuid("table_uuid")
                val targetModified =
                    replacement != null && targetId != null &&
                        db.query(
                            catalog,
                            """
                            SELECT COUNT(*) AS n
                              FROM hog_snapshot_change
                             WHERE catalog_id = :cid
                               AND object_id = :tid
                               AND snapshot_id > :snap
                               AND kind LIKE 'table_%'
                               AND kind <> 'table_compacted'
                            """,
                            mapOf("cid" to cid, "tid" to targetId, "snap" to replacement.readSnapshot),
                        ).firstRow()!!.long("n") > 0L
                val targetChanged =
                    replacement != null && (
                        replacement.readSnapshot < cat.earliestSnapshotId ||
                            targetUuid != replacement.expectedTableUuid ||
                            targetModified
                    )
                val rejectReason =
                    when {
                        nsAmbiguous || nsInfo == null || nsInfo.namespaceId != originalNamespace -> "namespace_changed"
                        targetAmbiguous || targetChanged -> "target_changed"
                        replacement == null && target != null -> "target_exists"
                        else -> null
                    }
                if (rejectReason != null) {
                    return@inOperation rejectDurably(catalog, cid, operationId, encodedFiles, rejectReason) {
                        replay = true
                    }
                }

                val cols = initialColumns(definition.columns)
                try {
                    TableCreationProtocol.validateDefinition(definition, assignedColumns = cols)
                    ColumnTrees.validate(
                        definition.columns,
                        colliding = collidingNames.at(cat.name, nsInfo!!.namespaceId),
                    )
                    if (replacement != null && targetId != null && hasLiveLayout(catalog, cid, targetId)) {
                        throw HoglakeException.Validation(
                            "cannot replace table '${definition.namespace}.${definition.name}': it has the " +
                                "object-prefix layout, which a replacement would not carry over",
                        )
                    }
                } catch (_: HoglakeException.Validation) {
                    return@inOperation rejectDurably(catalog, cid, operationId, encodedFiles, "definition_invalid") {
                        replay = true
                    }
                }

                val storedNamespace = nsInfo!!.name
                val containmentGuard =
                    preflightContainment(catalog, cid, cat.dataPath, nsInfo, definition.name, files)
                val retiredId = targetId.takeIf { replacement != null }
                val postCommitWarnings = mutableListOf<() -> Unit>()
                checkPublishNameCollisions(
                    catalog = catalog,
                    cid = cid,
                    catalogName = cat.name,
                    ns = nsInfo,
                    name = definition.name,
                    selfTableId = retiredId,
                    postCommitWarnings = postCommitWarnings,
                )

                val liveColumnTypes =
                    cols.flatMap { it.selfAndDescendants() }
                        .filter { !it.def.type.isNested }
                        .associate { it.fieldId to it.def.type }
                val specFieldCount = definition.partitionFields.size.takeIf { it > 0 }
                val sanitizedFiles =
                    files.map { f ->
                        f to
                            CommitProtocol.validateFile(
                                f,
                                "${definition.namespace}.${definition.name}",
                                specFieldCount,
                                liveColumnTypes,
                            )
                    }
                val claimPlan =
                    if (files.isNotEmpty()) {
                        decideUploadClaims(catalog, cid, files, operationId)
                    } else {
                        ClaimPlan(emptyList(), emptyList())
                    }
                val claimsToSettle = claimPlan.toSettle
                val registeredPathsToVerify = claimPlan.registeredToVerify
                val maxFieldId = cols.flatMap { it.selfAndDescendants() }.maxOf { it.fieldId }
                val preparedAndLive = "state = 'prepared' AND expires_at > ${d.clockNowSql()}"
                val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
                val newTableIdSql = "(SELECT next_table_id - 1 FROM hog_catalog WHERE catalog_id = :cid)"
                val clockSql = d.clockNowSql()

                try {
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = "publish",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DDL,
                    ) {
                        namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }

                        val containmentError = {
                            val current =
                                queryContained(
                                    catalog,
                                    cid,
                                    containmentGuard.allNames,
                                    containmentGuard.allHiveHeads,
                                )
                            var refusal: HoglakeException? = null
                            for (file in files) {
                                val why = Containment.violation(cat.dataPath, storedNamespace, file.path, current)
                                if (why != null) {
                                    refusal =
                                        HoglakeException.ContainmentViolation(
                                            "$why; refused $storedNamespace.${definition.name} path '${file.path}'",
                                            "$storedNamespace.${definition.name}",
                                        )
                                    break
                                }
                            }
                            if (refusal != null) {
                                refusal
                            } else {
                                HoglakeException.CommitConflict(
                                    "namespace containment changed during publication",
                                )
                            }
                        }
                        if (containmentGuard.uncontainedNames.isNotEmpty()) {
                            val uncontainedList = containmentGuard.uncontainedNames.toList()
                            for (chunk in uncontainedList.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                                val params =
                                    buildMap<String, Any?>(chunk.size + 1) {
                                        put("cid", cid)
                                        chunk.forEachIndexed { i, n -> put("u$i", n) }
                                    }
                                val placeholders = chunk.indices.joinToString(", ") { ":u$it" }
                                expectZero(
                                    """
                                    SELECT COUNT(*) FROM hog_namespace
                                     WHERE catalog_id = :cid
                                       AND dropped = ${d.boolLit(false)}
                                       AND contained_field IS NOT NULL
                                       AND name IN ($placeholders)
                                    """,
                                    params,
                                ) { containmentError() }
                            }
                        }
                        for (head in containmentGuard.unownedHiveHeads) {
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
                            ) { containmentError() }
                        }

                        affectOne(
                            """
                            UPDATE hog_table_creation
                               SET files = ${d.jsonParam("files")}
                             WHERE catalog_id = :cid
                               AND operation_id = :opId
                               AND $preparedAndLive
                            """,
                            mapOf("cid" to cid, "opId" to d.bindUuid(operationId), "files" to encodedFiles),
                        ) { throw PublishRace(loadOrThrow(catalog, cid, operationId)) }

                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid AND namespace_id = :nsId AND dropped = ${d.boolLit(false)}
                            """,
                            mapOf("cid" to cid, "nsId" to originalNamespace),
                        ) { nsChangedRace }
                        if (storedNamespace != definition.namespace) {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_namespace
                                 WHERE catalog_id = :cid
                                   AND namespace_id <> :nsId
                                   AND dropped = ${d.boolLit(false)}
                                   AND ${d.foldedEquals("name", "reqNs")}
                                """,
                                mapOf("cid" to cid, "nsId" to originalNamespace, "reqNs" to definition.namespace),
                            ) { nsChangedRace }
                        }

                        if (replacement != null) {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_catalog
                                 WHERE catalog_id = :cid AND earliest_snapshot_id > :snap
                                """,
                                mapOf("cid" to cid, "snap" to replacement.readSnapshot),
                            ) { targetChangedRace }
                            val expectedUuid = replacement.expectedTableUuid
                            if (expectedUuid == null) {
                                expectZero(
                                    """
                                    SELECT COUNT(*) FROM hog_table t
                                      JOIN hog_table_version tv
                                        ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id
                                       AND tv.end_snapshot IS NULL
                                     WHERE t.catalog_id = :cid
                                       AND tv.namespace_id = :nsId
                                       AND t.dropped_snapshot IS NULL
                                       AND ${d.foldedEquals("tv.name", "name")}
                                    """,
                                    mapOf("cid" to cid, "nsId" to originalNamespace, "name" to definition.name),
                                ) { targetChangedRace }
                            } else {
                                val tid = checkNotNull(targetId)
                                expectOne(
                                    """
                                    SELECT COUNT(*) FROM hog_table t
                                      JOIN hog_table_version tv
                                        ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id
                                       AND tv.end_snapshot IS NULL
                                     WHERE t.catalog_id = :cid
                                       AND t.table_id = :tid
                                       AND tv.namespace_id = :nsId
                                       AND t.dropped_snapshot IS NULL
                                       AND t.table_uuid = :uuid
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "tid" to tid,
                                        "nsId" to originalNamespace,
                                        "uuid" to d.bindUuid(expectedUuid),
                                    ),
                                ) { targetChangedRace }
                                expectZero(
                                    """
                                    SELECT COUNT(*) FROM hog_table t
                                      JOIN hog_table_version tv
                                        ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id
                                       AND tv.end_snapshot IS NULL
                                     WHERE t.catalog_id = :cid
                                       AND t.table_id <> :tid
                                       AND tv.namespace_id = :nsId
                                       AND t.dropped_snapshot IS NULL
                                       AND ${d.foldedEquals("tv.name", "name")}
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "tid" to tid,
                                        "nsId" to originalNamespace,
                                        "name" to definition.name,
                                    ),
                                ) { targetChangedRace }
                                expectZero(
                                    """
                                    SELECT COUNT(*) FROM hog_snapshot_change
                                     WHERE catalog_id = :cid
                                       AND object_id = :tid
                                       AND snapshot_id > :snap
                                       AND kind LIKE 'table_%'
                                       AND kind <> 'table_compacted'
                                    """,
                                    mapOf("cid" to cid, "tid" to tid, "snap" to replacement.readSnapshot),
                                ) { targetChangedRace }
                            }
                        } else {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_table t
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id
                                   AND tv.end_snapshot IS NULL
                                 WHERE t.catalog_id = :cid
                                   AND tv.namespace_id = :nsId
                                   AND tv.name = :name
                                   AND t.dropped_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "nsId" to originalNamespace, "name" to definition.name),
                            ) { targetExistsRace }
                        }

                        if (collidingNames.refuse) {
                            addPublishNameGuards(this, cid, originalNamespace, definition.name, retiredId)
                        }

                        // Allocate DDL snapshot + next_table_id (+ next_file_id for initial files).
                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1,
                                   next_table_id = next_table_id + 1,
                                   next_file_id = next_file_id + :fileCount
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid, "fileCount" to files.size),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }

                        execute(
                            """
                            INSERT INTO hog_snapshot
                                (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                            VALUES (
                                :cid,
                                $headSql,
                                CASE
                                    WHEN (SELECT snapshot_time FROM hog_snapshot
                                           WHERE catalog_id = :cid
                                             AND snapshot_id = (
                                                 SELECT last_snapshot_id - 1 FROM hog_catalog WHERE catalog_id = :cid
                                             )) > $clockSql
                                    THEN (SELECT snapshot_time FROM hog_snapshot
                                           WHERE catalog_id = :cid
                                             AND snapshot_id = (
                                                 SELECT last_snapshot_id - 1 FROM hog_catalog WHERE catalog_id = :cid
                                             ))
                                    ELSE $clockSql
                                END,
                                (SELECT schema_version FROM hog_catalog WHERE catalog_id = :cid),
                                :author,
                                :msg
                            )
                            """,
                            mapOf(
                                "cid" to cid,
                                "author" to (definition.author ?: TypedNull.VARCHAR),
                                "msg" to (definition.message ?: TypedNull.VARCHAR),
                            ),
                        )

                        if (retiredId != null) {
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, :tid)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_DROPPED.wire, "tid" to retiredId),
                            )
                            affectOne(
                                """
                                UPDATE hog_table SET dropped_snapshot = $headSql
                                 WHERE catalog_id = :cid AND table_id = :tid AND dropped_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "tid" to retiredId),
                            ) { targetChangedRace }
                            affectOne(
                                """
                                UPDATE hog_table_version SET end_snapshot = $headSql
                                 WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "tid" to retiredId),
                            ) { targetChangedRace }
                            execute(
                                """
                                UPDATE hog_column SET end_snapshot = $headSql
                                 WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "tid" to retiredId),
                            )
                        }

                        execute(
                            """
                            INSERT INTO hog_table
                                (catalog_id, table_id, table_uuid, created_snapshot, next_field_id, replaced_table_id)
                            VALUES (:cid, $newTableIdSql, :uuid, $headSql, :nextFid, :replacedId)
                            """,
                            mapOf(
                                "cid" to cid,
                                "uuid" to d.bindUuid(operation.tableUuid),
                                "nextFid" to maxFieldId + 1,
                                "replacedId" to (retiredId ?: TypedNull.BIGINT),
                            ),
                        )
                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, $newTableIdSql)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.TABLE_CREATED.wire),
                        )
                        if (retiredId != null) {
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, $newTableIdSql)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_ALTERED.wire),
                            )
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, $newTableIdSql)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_DELETED_FROM.wire),
                            )
                        }
                        execute(
                            """
                            INSERT INTO hog_table_version
                                (catalog_id, table_id, begin_snapshot, namespace_id, name, comment, properties)
                            VALUES (:cid, $newTableIdSql, $headSql, :nsId, :name, :comment, ${d.jsonParam("props")})
                            """,
                            mapOf(
                                "cid" to cid,
                                "nsId" to originalNamespace,
                                "name" to definition.name,
                                "comment" to (definition.comment ?: TypedNull.VARCHAR),
                                "props" to JSON.writeValueAsString(definition.properties),
                            ),
                        )
                        emitInsertColumns(this, cid, newTableIdSql, headSql, cols, parentFieldId = null)

                        var totalRows = 0L
                        var totalBytes = 0L
                        for ((f, _) in sanitizedFiles) {
                            totalRows = Math.addExact(totalRows, f.recordCount)
                            totalBytes = Math.addExact(totalBytes, f.fileSizeBytes)
                        }
                        execute(
                            """
                            INSERT INTO hog_table_stats (catalog_id, table_id, record_count, file_size_bytes, next_row_id)
                            VALUES (:cid, $newTableIdSql, :rc, :bytes, :rc)
                            """,
                            mapOf("cid" to cid, "rc" to totalRows, "bytes" to totalBytes),
                        )

                        if (definition.partitionFields.isNotEmpty()) {
                            execute(
                                """
                                INSERT INTO hog_partition_spec (catalog_id, table_id, spec_id, begin_snapshot)
                                VALUES (:cid, $newTableIdSql, 1, $headSql)
                                """,
                                mapOf("cid" to cid),
                            )
                            definition.partitionFields.forEachIndexed { ki, pf ->
                                execute(
                                    """
                                    INSERT INTO hog_partition_field
                                        (catalog_id, table_id, spec_id, key_index, source_field_id,
                                         transform, transform_param)
                                    VALUES (:cid, $newTableIdSql, 1, :ki, :srcId, :tr, :param)
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "ki" to ki,
                                        "srcId" to pf.sourceFieldId,
                                        "tr" to pf.transform.wire,
                                        "param" to (pf.transformParam ?: TypedNull.INTEGER),
                                    ),
                                )
                            }
                        }
                        if (definition.sortFields.isNotEmpty()) {
                            execute(
                                """
                                INSERT INTO hog_sort_spec (catalog_id, table_id, sort_id, begin_snapshot)
                                VALUES (:cid, $newTableIdSql, 1, $headSql)
                                """,
                                mapOf("cid" to cid),
                            )
                            definition.sortFields.forEachIndexed { ki, sf ->
                                execute(
                                    """
                                    INSERT INTO hog_sort_field
                                        (catalog_id, table_id, sort_id, key_index, source_field_id,
                                         direction, null_order)
                                    VALUES (:cid, $newTableIdSql, 1, :ki, :srcId, :dir, :nullOrder)
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "ki" to ki,
                                        "srcId" to sf.sourceFieldId,
                                        "dir" to sf.direction.wire,
                                        "nullOrder" to sf.nullOrder.wire,
                                    ),
                                )
                            }
                        }

                        if (sanitizedFiles.isNotEmpty()) {
                            // Refuse paths scheduled in the undrained removal queue.
                            for (chunk in files.map { it.path }.distinct().chunked(
                                MetadataDbCatalogReader.IN_CHUNK_SIZE,
                            )) {
                                val params =
                                    buildMap<String, Any?>(chunk.size + 1) {
                                        put("cid", cid)
                                        chunk.forEachIndexed { idx, p -> put("p$idx", p) }
                                    }
                                val placeholders = chunk.indices.joinToString(", ") { ":p$it" }
                                expectZero(
                                    """
                                    SELECT COUNT(*) FROM hog_file_removal
                                     WHERE catalog_id = :cid AND drained_at IS NULL AND path IN ($placeholders)
                                    """,
                                    params,
                                ) {
                                    HoglakeException.CommitConflict(
                                        "path(s) scheduled for deletion by the cleanup queue; use fresh paths, " +
                                            "or retry after the removal queue drains",
                                    )
                                }
                            }
                            for (regPath in registeredPathsToVerify) {
                                expectOne(
                                    """
                                    SELECT CASE WHEN EXISTS (
                                        SELECT 1 FROM hog_data_file WHERE catalog_id = :cid AND path = :path
                                    ) THEN 1 ELSE 0 END
                                    """,
                                    mapOf("cid" to cid, "path" to regPath),
                                ) {
                                    HoglakeException.CommitConflict(
                                        "upload is fenced, already registered, or belongs to another operation",
                                    )
                                }
                            }
                            val specId: Long? = if (specFieldCount != null) 1L else null
                            val fileOffsets = ArrayList<Long>(sanitizedFiles.size)
                            var rowOffset = 0L
                            for ((f, _) in sanitizedFiles) {
                                fileOffsets += rowOffset
                                rowOffset = Math.addExact(rowOffset, f.recordCount)
                            }
                            for (chunk in sanitizedFiles.withIndex().chunked(BULK_INSERT_FILES_CHUNK)) {
                                val params = LinkedHashMap<String, Any?>(chunk.size * 8 + 1)
                                params["cid"] = cid
                                val tuples =
                                    chunk.joinToString(", ") { (i, pair) ->
                                        val (f, stats) = pair
                                        val offset = sanitizedFiles.size - i
                                        val fileIdSql =
                                            "(SELECT next_file_id - $offset FROM hog_catalog WHERE catalog_id = :cid)"
                                        params["path$i"] = f.path
                                        params["rc$i"] = f.recordCount
                                        params["bytes$i"] = f.fileSizeBytes
                                        params["footer$i"] = f.footerSize ?: TypedNull.BIGINT
                                        params["rowStart$i"] = fileOffsets[i]
                                        params["specId$i"] = specId ?: TypedNull.BIGINT
                                        params["statsState$i"] = if (stats == null) "pending" else "provided"
                                        params["splits$i"] = d.bindLongList(f.splitOffsets)
                                        "(:cid, $fileIdSql, $newTableIdSql, $headSql, :path$i, 'parquet', " +
                                            ":rc$i, :bytes$i, :footer$i, :rowStart$i, " +
                                            ":specId$i, :statsState$i, :splits$i)"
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
                            val partRows =
                                sanitizedFiles.withIndex().flatMap { (i, pair) ->
                                    pair.first.partitionValues.orEmpty().mapIndexed { ki, pv -> Triple(i, ki, pv) }
                                }
                            for (chunk in partRows.chunked(BULK_INSERT_CHILDREN_CHUNK)) {
                                val params = LinkedHashMap<String, Any?>(chunk.size * 2 + 1)
                                params["cid"] = cid
                                val tuples =
                                    chunk.mapIndexed { idx, (fileIdx, ki, pv) ->
                                        val offset = sanitizedFiles.size - fileIdx
                                        val fileIdSql =
                                            "(SELECT next_file_id - $offset FROM hog_catalog WHERE catalog_id = :cid)"
                                        params["ki$idx"] = ki
                                        params["val$idx"] = pv ?: TypedNull.VARCHAR
                                        "(:cid, $fileIdSql, :ki$idx, :val$idx)"
                                    }.joinToString(", ")
                                execute(
                                    """
                                    INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value)
                                    VALUES $tuples
                                    """,
                                    params,
                                )
                            }
                            val statRows =
                                sanitizedFiles.withIndex().flatMap { (i, pair) ->
                                    pair.second.orEmpty().map { st -> i to st }
                                }
                            for (chunk in statRows.chunked(BULK_INSERT_STATS_CHUNK)) {
                                val params = LinkedHashMap<String, Any?>(chunk.size * 7 + 1)
                                params["cid"] = cid
                                val tuples =
                                    chunk.mapIndexed { idx, (fileIdx, st) ->
                                        val offset = sanitizedFiles.size - fileIdx
                                        val fileIdSql =
                                            "(SELECT next_file_id - $offset FROM hog_catalog WHERE catalog_id = :cid)"
                                        params["fid$idx"] = st.fieldId
                                        params["vc$idx"] = st.valueCount
                                        params["nc$idx"] = st.nullCount
                                        params["nan$idx"] = st.nanCount ?: TypedNull.BIGINT
                                        params["sb$idx"] = st.sizeBytes ?: TypedNull.BIGINT
                                        params["lo$idx"] = st.lowerBound?.let(d::bindBytes) ?: TypedNull.BINARY
                                        params["hi$idx"] = st.upperBound?.let(d::bindBytes) ?: TypedNull.BINARY
                                        "(:cid, $fileIdSql, :fid$idx, :vc$idx, :nc$idx, " +
                                            ":nan$idx, :sb$idx, :lo$idx, :hi$idx)"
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
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, $newTableIdSql)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_INSERTED_INTO.wire),
                            )
                            for (uploadId in claimsToSettle) {
                                affectOne(
                                    """
                                    UPDATE hog_upload
                                       SET state = 'registered'
                                     WHERE catalog_id = :cid
                                       AND upload_id = :uid
                                       AND state = 'active'
                                       AND owner = :owner
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "uid" to d.bindUuid(uploadId),
                                        "owner" to d.bindUuid(operationId),
                                    ),
                                ) {
                                    HoglakeException.CommitConflict(
                                        "upload is fenced, already registered, or belongs to another operation",
                                    )
                                }
                            }
                        }

                        affectOne(
                            """
                            UPDATE hog_table_creation
                               SET state = 'committed',
                                   snapshot_id = $headSql,
                                   schema_version = (SELECT schema_version FROM hog_catalog WHERE catalog_id = :cid)
                             WHERE catalog_id = :cid
                               AND operation_id = :opId
                               AND $preparedAndLive
                            """,
                            mapOf("cid" to cid, "opId" to d.bindUuid(operationId)),
                        ) { throw PublishRace(loadOrThrow(catalog, cid, operationId)) }
                    }
                } catch (race: PublishRace) {
                    replay = true
                    if (race.receipt.state != "aborted") requireSameFiles(catalog, cid, operationId, encodedFiles)
                    return@inOperation race.receipt
                } catch (e: HoglakeException) {
                    when (e) {
                        nsChangedRace ->
                            return@inOperation rejectDurably(
                                catalog,
                                cid,
                                operationId,
                                encodedFiles,
                                "namespace_changed",
                            ) { replay = true }
                        targetChangedRace ->
                            return@inOperation rejectDurably(
                                catalog,
                                cid,
                                operationId,
                                encodedFiles,
                                "target_changed",
                            ) { replay = true }
                        targetExistsRace, is HoglakeException.AlreadyExists ->
                            return@inOperation rejectDurably(
                                catalog,
                                cid,
                                operationId,
                                encodedFiles,
                                "target_exists",
                            ) { replay = true }
                        else -> throw e
                    }
                }
                postCommitWarnings.forEach { it() }
                loadOrThrow(catalog, cid, operationId)
            }
        }
    }

    // ---- helpers --------------------------------------------------------

    private data class LoadedCreation(
        val creation: TableCreation,
        val namespaceId: Long,
    )

    private fun loadOrNull(
        catalog: String,
        cid: Long,
        operationId: UUID,
    ): TableCreation? =
        try {
            loadOrThrow(catalog, cid, operationId)
        } catch (_: HoglakeException.NotFound) {
            null
        }

    private fun loadOrThrow(
        catalog: String,
        cid: Long,
        operationId: UUID,
        persistExpiry: Boolean = true,
    ): TableCreation = loadRowOrThrow(catalog, cid, operationId, persistExpiry).creation

    private fun loadRowOrThrow(
        catalog: String,
        cid: Long,
        operationId: UUID,
        persistExpiry: Boolean = true,
    ): LoadedCreation {
        val d = db.dialect
        val row =
            db.query(
                catalog,
                """
                SELECT operation_id, namespace_id,
                       CAST(definition AS text) AS def_json,
                       table_uuid, write_path, state, expires_at,
                       snapshot_id, schema_version, reason,
                       CASE WHEN expires_at <= ${d.clockNowSql()}
                            THEN ${d.boolLit(true)} ELSE ${d.boolLit(false)} END AS is_expired
                  FROM hog_table_creation
                 WHERE catalog_id = :cid AND operation_id = :opId
                """,
                mapOf("cid" to cid, "opId" to d.bindUuid(operationId)),
            ).firstRow() ?: throw HoglakeException.NotFound("table creation operation '$operationId'")

        val state = row.string("state")
        val expired = row.bool("is_expired")
        if (state == "prepared" && expired) {
            if (persistExpiry) {
                db.writeBatch(catalog, "creation-expire") {
                    execute(
                        """
                        UPDATE hog_table_creation
                           SET state = 'aborted', reason = 'expired'
                         WHERE catalog_id = :cid
                           AND operation_id = :opId
                           AND state = 'prepared'
                           AND expires_at <= ${d.clockNowSql()}
                        """,
                        mapOf("cid" to cid, "opId" to d.bindUuid(operationId)),
                    )
                }
                return loadRowOrThrow(catalog, cid, operationId, persistExpiry = false)
            }
            val definition = TableCreationDefinitionCodec.decode(row.string("def_json"))
            return LoadedCreation(
                creation =
                    TableCreation(
                        operationId = row.uuid("operation_id"),
                        tableUuid = row.uuid("table_uuid"),
                        writePath = row.string("write_path"),
                        state = "aborted",
                        expiresAt = row.instant("expires_at"),
                        snapshotId = null,
                        schemaVersion = null,
                        reason = "expired",
                        definition = definition,
                        columns = initialColumns(definition.columns),
                    ),
                namespaceId = row.long("namespace_id"),
            )
        }
        val definition = TableCreationDefinitionCodec.decode(row.string("def_json"))
        return LoadedCreation(
            creation =
                TableCreation(
                    operationId = row.uuid("operation_id"),
                    tableUuid = row.uuid("table_uuid"),
                    writePath = row.string("write_path"),
                    state = state,
                    expiresAt = row.instant("expires_at"),
                    snapshotId = row.longOrNull("snapshot_id"),
                    schemaVersion = row.longOrNull("schema_version"),
                    reason = row.stringOrNull("reason"),
                    definition = definition,
                    columns = initialColumns(definition.columns),
                ),
            namespaceId = row.long("namespace_id"),
        )
    }

    private fun rejectDurably(
        catalog: String,
        cid: Long,
        operationId: UUID,
        encodedFiles: String,
        reason: String,
        onReplay: () -> Unit,
    ): TableCreation {
        val d = db.dialect
        val preparedAndLive = "state = 'prepared' AND expires_at > ${d.clockNowSql()}"
        try {
            db.writeBatch(catalog, "publish-reject") {
                affectOne(
                    """
                    UPDATE hog_table_creation
                       SET files = ${d.jsonParam("files")},
                           state = 'rejected',
                           reason = :reason
                     WHERE catalog_id = :cid
                       AND operation_id = :opId
                       AND $preparedAndLive
                    """,
                    mapOf(
                        "cid" to cid,
                        "opId" to d.bindUuid(operationId),
                        "files" to encodedFiles,
                        "reason" to reason,
                    ),
                ) { throw PublishRace(loadOrThrow(catalog, cid, operationId)) }
            }
        } catch (race: PublishRace) {
            onReplay()
            if (race.receipt.state != "aborted") requireSameFiles(catalog, cid, operationId, encodedFiles)
            return race.receipt
        }
        return loadOrThrow(catalog, cid, operationId)
    }

    private fun hasLiveLayout(
        catalog: String,
        cid: Long,
        tableId: Long,
    ): Boolean =
        db.query(
            catalog,
            """
            SELECT COUNT(*) AS n FROM hog_table_layout
             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
            """,
            mapOf("cid" to cid, "tid" to tableId),
        ).firstRow()!!.long("n") > 0L

    private data class ContainmentGuard(
        val allNames: Set<String>,
        val uncontainedNames: Set<String>,
        val allHiveHeads: List<Containment.HiveHead>,
        val unownedHiveHeads: List<Containment.HiveHead>,
    )

    private fun preflightContainment(
        catalog: String,
        cid: Long,
        dataPath: String,
        nsInfo: NamespaceInfo,
        table: String,
        files: List<FileRegistration>,
    ): ContainmentGuard {
        if (files.isEmpty()) return ContainmentGuard(emptySet(), emptySet(), emptyList(), emptyList())
        val namespace = nsInfo.name
        val names = setOf(namespace) + files.flatMap { Containment.segments(dataPath, it.path) }
        val hiveHeads = files.flatMap { Containment.hiveHeads(dataPath, it.path) }.distinct()
        val current = queryContained(catalog, cid, names, hiveHeads).toMutableMap()
        nsInfo.containment?.let { current[namespace] = it }
        for (file in files) {
            val why = Containment.violation(dataPath, namespace, file.path, current)
            if (why != null) {
                throw HoglakeException.ContainmentViolation(
                    "$why; refused $namespace.$table path '${file.path}'",
                    "$namespace.$table",
                )
            }
        }
        val unownedHeads =
            hiveHeads.filter { h ->
                current.values.none { c -> c.org == h.org && c.field == h.field && c.value == h.value }
            }
        return ContainmentGuard(
            allNames = names,
            uncontainedNames = names - current.keys,
            allHiveHeads = hiveHeads,
            unownedHiveHeads = unownedHeads,
        )
    }

    private fun queryContained(
        catalog: String,
        cid: Long,
        names: Set<String>,
        hiveHeads: List<Containment.HiveHead>,
    ): Map<String, NamespaceContainment> {
        val d = db.dialect
        val out = LinkedHashMap<String, NamespaceContainment>()
        for (chunk in names.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("cid", cid)
                    chunk.forEachIndexed { i, n -> put("n$i", n) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":n$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT name, contained_field, contained_value, contained_org
                      FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       AND contained_field IS NOT NULL
                       AND name IN ($placeholders)
                    """,
                    params,
                ).rows
            for (r in rows) {
                out[r.string("name")] =
                    NamespaceContainment(
                        field = r.string("contained_field"),
                        value = r.long("contained_value"),
                        org = r.stringOrNull("contained_org"),
                    )
            }
        }
        for (head in hiveHeads) {
            val rows =
                db.query(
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
                ).rows
            for (r in rows) {
                out[r.string("name")] =
                    NamespaceContainment(
                        field = r.string("contained_field"),
                        value = r.long("contained_value"),
                        org = r.stringOrNull("contained_org"),
                    )
            }
        }
        return out
    }

    private fun checkPublishNameCollisions(
        catalog: String,
        cid: Long,
        catalogName: String,
        ns: NamespaceInfo,
        name: String,
        selfTableId: Long?,
        postCommitWarnings: MutableList<() -> Unit>,
    ) {
        val d = db.dialect
        val batch =
            db.readBatch(catalog) {
                query(
                    """
                    SELECT tv.table_id, tv.name
                      FROM hog_table_version tv
                      JOIN hog_table t
                        ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
                       AND t.dropped_snapshot IS NULL
                     WHERE tv.catalog_id = :cid
                       AND tv.namespace_id = :nsId
                       AND tv.end_snapshot IS NULL
                       AND ${d.foldedEquals("tv.name", "name")}
                     ${d.exactFirstOrderBy("tv.name", "name", 2)}
                    """,
                    mapOf("cid" to cid, "nsId" to ns.namespaceId, "name" to name),
                )
                query(
                    """
                    SELECT view_id, name
                      FROM hog_view
                     WHERE catalog_id = :cid
                       AND namespace_id = :nsId
                       AND end_snapshot IS NULL
                       AND ${d.foldedEquals("name", "name")}
                     ${d.exactFirstOrderBy("name", "name", 2)}
                    """,
                    mapOf("cid" to cid, "nsId" to ns.namespaceId, "name" to name),
                )
            }
        val otherTables =
            batch[0].rows
                .filter { it.long("table_id") != selfTableId }
                .map { it.string("name") }
        val views = batch[1].rows.map { it.string("name") }
        val site = collidingNames.at(catalogName, ns.namespaceId)
        otherTables.firstOrNull { it != name }?.let { tName ->
            if (!collidingNames.refuse) {
                postCommitWarnings += {
                    site.found(CollidingNames.Kind.TABLE) { CollidingNames.tableExists(tName, ns.name) }
                }
            }
        }
        views.firstOrNull()?.let { vName ->
            if (!collidingNames.refuse) {
                postCommitWarnings += {
                    site.found(CollidingNames.Kind.TABLE_VIEW) { CollidingNames.viewExists(vName, ns.name) }
                }
            }
        }
    }

    private fun addPublishNameGuards(
        tx: MetadataTxBuilder,
        cid: Long,
        nsId: Long,
        name: String,
        selfTableId: Long?,
    ) {
        val d = db.dialect
        val selfClause = if (selfTableId != null) "AND tv.table_id != :selfTid " else ""
        val tableParams =
            buildMap<String, Any?> {
                put("cid", cid)
                put("nsId", nsId)
                put("name", name)
                if (selfTableId != null) put("selfTid", selfTableId)
            }
        tx.expectZero(
            """
            SELECT COUNT(*) FROM hog_table_version tv
              JOIN hog_table t
                ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
               AND t.dropped_snapshot IS NULL
             WHERE tv.catalog_id = :cid
               AND tv.namespace_id = :nsId
               AND tv.end_snapshot IS NULL
               $selfClause
               AND ${d.foldedEquals("tv.name", "name")}
            """,
            tableParams,
        ) { targetExistsRace }
        tx.expectZero(
            """
            SELECT COUNT(*) FROM hog_view
             WHERE catalog_id = :cid
               AND namespace_id = :nsId
               AND end_snapshot IS NULL
               AND ${d.foldedEquals("name", "name")}
            """,
            mapOf("cid" to cid, "nsId" to nsId, "name" to name),
        ) { targetExistsRace }
    }

    private data class ClaimPlan(
        val toSettle: List<UUID>,
        val registeredToVerify: List<String>,
    )

    private fun decideUploadClaims(
        catalog: String,
        cid: Long,
        files: List<FileRegistration>,
        operationId: UUID,
    ): ClaimPlan {
        val paths = files.map { it.path }.distinct()
        val kinds = paths.associateWith { "data" }
        val claims = mutableListOf<ClaimSettlementRow<UUID>>()
        val retained = mutableSetOf<Pair<String, String>>()
        for (chunk in paths.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("cid", cid)
                    chunk.forEachIndexed { i, p -> put("p$i", p) }
                }
            val placeholders = chunk.indices.joinToString(", ") { ":p$it" }
            val batch =
                db.readBatch(catalog) {
                    query(
                        """
                        SELECT upload_id, owner, path, file_kind, state
                          FROM hog_upload
                         WHERE catalog_id = :cid AND path IN ($placeholders)
                        """,
                        params,
                    )
                    query(
                        """
                        SELECT path FROM hog_data_file
                         WHERE catalog_id = :cid AND path IN ($placeholders)
                        """,
                        params,
                    )
                }
            for (r in batch[0].rows) {
                claims +=
                    ClaimSettlementRow(
                        id = r.uuid("upload_id"),
                        owner = r.uuid("owner").toString(),
                        path = r.string("path"),
                        fileKind = r.string("file_kind"),
                        state = r.string("state"),
                    )
            }
            for (r in batch[1].rows) {
                retained += r.string("path") to "data"
            }
        }
        val toSettle =
            CommitProtocol.claimsToSettle(claims, retained, kinds, operationId)
                .sortedBy { it.toString() }
        val registeredToVerify =
            claims.filter { it.state == "registered" && it.fileKind == "data" }
                .map { it.path }
                .distinct()
        return ClaimPlan(toSettle, registeredToVerify)
    }

    private fun emitInsertColumns(
        tx: MetadataTxBuilder,
        cid: Long,
        tableIdSql: String,
        headSql: String,
        cols: List<Column>,
        parentFieldId: Long?,
    ) {
        val d = db.dialect
        for (c in cols) {
            val typeParamsJson = c.def.typeParams?.let { JSON.writeValueAsString(it) }
            val typeParamsExpr = if (typeParamsJson != null) d.jsonParam("typeParams") else "NULL"
            tx.execute(
                """
                INSERT INTO hog_column
                    (catalog_id, table_id, field_id, begin_snapshot, name, col_type,
                     type_params, nullable, ordinal, comment, parent_field_id)
                VALUES (
                    :cid, $tableIdSql, :fid, $headSql, :name, :colType,
                    $typeParamsExpr, :nullable, :ordinal, :comment, :parentFieldId
                )
                """,
                buildMap<String, Any?> {
                    put("cid", cid)
                    put("fid", c.fieldId)
                    put("name", c.def.name)
                    put("colType", c.def.type.wire)
                    if (typeParamsJson != null) put("typeParams", typeParamsJson)
                    put("nullable", d.bindBool(c.def.nullable))
                    put("ordinal", c.ordinal)
                    put("comment", c.def.comment ?: TypedNull.VARCHAR)
                    put("parentFieldId", parentFieldId ?: TypedNull.BIGINT)
                },
            )
            if (c.children.isNotEmpty()) {
                emitInsertColumns(tx, cid, tableIdSql, headSql, c.children, c.fieldId)
            }
        }
    }

    private fun requireSameDefinition(
        existing: TableCreation,
        requested: TableCreationDefinition,
    ) {
        val a = TableCreationDefinitionCodec.encode(existing.definition)
        val b = TableCreationDefinitionCodec.encode(requested)
        if (a != b) {
            throw HoglakeException.CommitConflict("operation id reused with a different definition")
        }
    }

    private fun requireSameFiles(
        catalog: String,
        cid: Long,
        operationId: UUID,
        encodedFiles: String,
    ) {
        val d = db.dialect
        val stored =
            db.query(
                catalog,
                """
                SELECT CAST(files AS text) AS files_json
                  FROM hog_table_creation
                 WHERE catalog_id = :cid AND operation_id = :opId
                """,
                mapOf("cid" to cid, "opId" to d.bindUuid(operationId)),
            ).firstRow()?.stringOrNull("files_json")
        val same =
            stored != null &&
                JSON.readValue<List<FileRegistration>>(stored) ==
                JSON.readValue<List<FileRegistration>>(encodedFiles)
        if (!same) throw HoglakeException.CommitConflict("operation id reused with a different files")
    }

    private class PublishRace(val receipt: TableCreation) : RuntimeException("publish race")

    private companion object {
        private const val BULK_INSERT_FILES_CHUNK = 100
        private const val BULK_INSERT_CHILDREN_CHUNK = 250
        private const val BULK_INSERT_STATS_CHUNK = 100
        private val JSON: ObjectMapper = jacksonObjectMapper()
        private val nsChangedRace = HoglakeException.NotFound("namespace changed during publication")
        private val targetChangedRace = HoglakeException.CommitConflict("replacement target changed during publication")
        private val targetExistsRace = HoglakeException.AlreadyExists("table appeared during publication")
    }
}
