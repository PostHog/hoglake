package com.posthog.hoglake.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataTxBuilder
import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.BoundReencode
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.SortSpec
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.allNodes
import com.posthog.hoglake.model.boundReencodeFor
import com.posthog.hoglake.model.canPromoteTo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.statement.UnableToExecuteStatementException
import org.slf4j.LoggerFactory
import java.util.UUID

/**
 * Shared [AlterBackend] over [MetadataDb] on the converged `hog_*` schema.
 *
 * Applies all [AlterOp]s atomically in one [MetadataDb.writeBatch] under
 * [CommitLockPath.DDL] with [WriteReplay.DDL], sharing validation, column-forest
 * navigation, and audit framing with [AlterService] via [AlterProtocol],
 * [ColumnTrees], [ObjectPrefix], [TableMetadata], and [TableResponseBudget].
 */
class MetadataDbAlterBackend internal constructor(
    private val db: MetadataDb,
    internal val collidingNames: CollidingNames = CollidingNames(),
    private val noopTotalsProvider: ((catalog: String, catalogId: Long, tableId: Long) -> SampledTotals?)? = null,
    private val commitLockTimeoutMs: Long = 0,
) : AlterBackend {
    constructor(
        db: MetadataDb,
        collidingNames: CollidingNames = CollidingNames(),
    ) : this(db, collidingNames, null, 0)

    private val reader = MetadataDbCatalogReader(db)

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
        AlterProtocol.auditedAlter(catalog, namespace, table, ops, author, message) {
            db.inOperation(catalog, "alter table") {
                db.inLockedWrite(
                    catalog,
                    commitLock = CommitLockPath.DDL,
                    commitLockTimeoutMs = commitLockTimeoutMs,
                ) {
                    val isPostgres = db is PostgresMetadataDb
                    val alterSchemaChanged =
                        HoglakeException.CommitConflict("table schema changed while planning alter")
                    val alterFileSetChanged =
                        HoglakeException.CommitConflict("file set changed while planning alter")
                    val alterTableGone =
                        HoglakeException.CommitConflict("table dropped or recreated while planning alter")
                    var original: Triple<Long, Long, UUID>? = null
                    var schemaReplans = 0
                    var fileSetReplans = 0
                    while (true) {
                        val plan =
                            loadPlanSnapshot(
                                catalog = catalog,
                                namespace = namespace,
                                table = table,
                                namespaceFence = namespaceFence,
                            )
                        val target = Triple(plan.ns.namespaceId, plan.table.tableId, plan.table.tableUuid)
                        val first = original
                        if (first == null) {
                            original = target
                        } else if (target != first && expectedTableUuid != null) {
                            throw HoglakeException.TableRecreated(
                                "table '${plan.ns.name}.${plan.table.name}' was recreated under the alter; " +
                                    "re-read and retry",
                                table = "${plan.ns.name}.${plan.table.name}",
                                expectedTableUuid = expectedTableUuid,
                                currentTableUuid = plan.table.tableUuid,
                            )
                        }
                        AlterProtocol.checkExpectedTableUuid(
                            plan.ns.name,
                            plan.table.name,
                            expectedTableUuid,
                            plan.table.tableUuid,
                        )
                        AlterProtocol.checkReadSnapshot(
                            readSnapshot = readSnapshot,
                            headSnapshotId = plan.cat.headSnapshotId,
                            earliestSnapshotId = plan.cat.earliestSnapshotId,
                            namespace = plan.ns.name,
                            table = plan.table.name,
                        ) { snap -> ddlChangedSince(catalog, plan.cat.catalogId, plan.table.tableId, snap) }

                        val state =
                            TableState(
                                catalogName = plan.cat.name,
                                ns = plan.ns,
                                cols = plan.cols,
                                name = plan.table.name,
                                comment = plan.table.comment,
                                properties = plan.table.properties,
                                spec = plan.spec,
                                sortSpec = plan.sortSpec,
                                objectPrefixFieldId = plan.objectPrefixFieldId,
                                nextFieldId = plan.table.nextFieldId,
                                maxSpecId = plan.maxSpecId,
                                maxSortId = plan.maxSortId,
                            )

                        // No-op fast path: every op is a SetVariantShredding re-declaring what its column
                        // already declares -> mint NO snapshot.
                        if (ops.all {
                                it is AlterOp.SetVariantShredding &&
                                    AlterProtocol.unchangedVariantShredding(state.cols, state.where, it)
                            }
                        ) {
                            val sortedCols = state.cols.sortedBy { it.ordinal }
                            if (maxResponseBytes != null) {
                                TableResponseBudget.checkLocalTable(
                                    maxResponseBytes,
                                    plan.ns,
                                    state.name,
                                    sortedCols,
                                    tableId = plan.table.tableId,
                                    tableUuid = plan.table.tableUuid,
                                    readSnapshotId = plan.cat.headSnapshotId,
                                )
                            }
                            val sampled = noopTotalsProvider?.invoke(catalog, plan.cat.catalogId, plan.table.tableId)
                            val exact =
                                if (
                                    sampled == null &&
                                    noopTotalsProvider == null &&
                                    db.dialect.engine == DbEngine.SQLITE
                                ) {
                                    readExactTotalsAt(
                                        catalog,
                                        plan.cat.catalogId,
                                        plan.table.tableId,
                                        plan.cat.headSnapshotId,
                                    )
                                } else {
                                    null
                                }
                            return@inLockedWrite TableInfo(
                                tableId = plan.table.tableId,
                                tableUuid = plan.table.tableUuid,
                                namespace = plan.ns.name,
                                name = state.name,
                                comment = state.comment,
                                properties = state.properties,
                                columns = sortedCols,
                                readSnapshotId = plan.cat.headSnapshotId,
                                recordCount = exact?.recordCount ?: sampled?.recordCount,
                                fileCount = exact?.fileCount ?: sampled?.fileCount,
                                fileSizeBytes = exact?.fileSizeBytes ?: sampled?.fileSizeBytes,
                                totalsSnapshotId = sampled?.snapshotId,
                                totalsAsOf = sampled?.asOf,
                                partitionSpec = state.spec,
                                sortSpec = state.sortSpec,
                                objectPrefixField =
                                    state.objectPrefixFieldId?.let { id ->
                                        state.cols.single { it.fieldId == id }.def.name
                                    },
                                snapshotId = plan.cat.headSnapshotId,
                            )
                        }

                        // Apply all ops in order against the evolving in-memory table state.
                        for (op in ops) {
                            applyOpInMemory(catalog, plan.cat.catalogId, plan.table.tableId, state, op)
                        }

                        if (maxResponseBytes != null) {
                            TableResponseBudget.checkLocalTable(
                                maxResponseBytes,
                                plan.ns,
                                state.name,
                                state.cols.sortedBy { it.ordinal },
                                tableId = plan.table.tableId,
                                tableUuid = plan.table.tableUuid,
                            )
                        }

                        val initialNodes = flattenWithParents(plan.cols)
                        val finalNodes = flattenWithParents(state.cols)

                        // Determine width-changing promotions on pre-existing fields (chained promotions
                        // collapse cleanly from initial type -> final type). On PostgreSQL we re-encode
                        // stale 4-byte bounds inside the locked + promote-fenced transaction with a single
                        // scan + JDBC batch and no row cap; on embedded SQLite we page + CAS with a cap.
                        val widenPlans =
                            initialNodes.mapNotNull { (fid, initial) ->
                                val final = finalNodes[fid] ?: return@mapNotNull null
                                val reencode = boundReencodeFor(initial.column.def.type, final.column.def.type)
                                if (reencode == BoundReencode.NONE) {
                                    null
                                } else {
                                    WidenPlan(
                                        fieldId = fid,
                                        reencode = reencode,
                                        staleRows =
                                            if (isPostgres) {
                                                emptyList()
                                            } else {
                                                loadStaleFourByteBounds(
                                                    catalog,
                                                    plan.cat.catalogId,
                                                    plan.table.tableId,
                                                    fid,
                                                )
                                            },
                                    )
                                }
                            }

                        val cid = plan.cat.catalogId
                        val tid = plan.table.tableId
                        val d = db.dialect

                        var readbackIdx = -1
                        var totalsIdx = -1
                        val results =
                            try {
                                db.writeBatch(
                                    catalog = catalog,
                                    txidPrefix = "alter",
                                    replay = WriteReplay.DDL,
                                    commitLock = CommitLockPath.DDL,
                                    promoteStatsFence = !isPostgres && widenPlans.isNotEmpty(),
                                ) {
                                    // 1. Namespace fence (live + matching containment).
                                    namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }

                                    // 2. Table incarnation + allocator fence.
                                    expectOne(
                                        """
                                        SELECT COUNT(*) FROM hog_table
                                         WHERE catalog_id = :cid
                                           AND table_id = :tid
                                           AND dropped_snapshot IS NULL
                                           AND table_uuid = :uuid
                                        """,
                                        mapOf("cid" to cid, "tid" to tid, "uuid" to d.bindUuid(plan.table.tableUuid)),
                                    ) { alterTableGone }

                                    // 3. Optional caller read_snapshot expiry-floor + DDL fence.
                                    if (readSnapshot != null) {
                                        expectZero(
                                            """
                                            SELECT COUNT(*) FROM hog_catalog
                                             WHERE catalog_id = :cid AND earliest_snapshot_id > :readSnap
                                            """,
                                            mapOf("cid" to cid, "readSnap" to readSnapshot),
                                        ) {
                                            HoglakeException.Expired("read_snapshot is below the expiry floor")
                                        }
                                        expectZero(
                                            """
                                            SELECT COUNT(*) FROM hog_snapshot_change
                                             WHERE catalog_id = :cid
                                               AND object_id = :tid
                                               AND snapshot_id > :readSnap
                                               AND kind IN ('table_altered', 'table_dropped')
                                            """,
                                            mapOf("cid" to cid, "tid" to tid, "readSnap" to readSnapshot),
                                        ) {
                                            HoglakeException.DdlSinceReadSnapshot(
                                                "concurrent DDL since snapshot $readSnapshot on table(s): " +
                                                    "${plan.ns.name}.${plan.table.name}; " +
                                                    "re-read the table and re-issue the alter, " +
                                                    "replaying this request cannot succeed",
                                                tables = listOf("${plan.ns.name}.${plan.table.name}"),
                                                readSnapshot = readSnapshot,
                                            )
                                        }
                                    }

                                    // 4. Per-table schema & expiry-floor fence since planHead.
                                    expectZero(
                                        """
                                        SELECT COUNT(*) FROM hog_catalog
                                         WHERE catalog_id = :cid AND earliest_snapshot_id > :planHead
                                        """,
                                        mapOf("cid" to cid, "planHead" to plan.cat.headSnapshotId),
                                    ) { alterSchemaChanged }

                                    expectZero(
                                        """
                                        SELECT COUNT(*) FROM hog_snapshot_change
                                         WHERE catalog_id = :cid
                                           AND object_id = :tid
                                           AND snapshot_id > :planHead
                                           AND kind IN ('table_altered', 'table_dropped')
                                        """,
                                        mapOf("cid" to cid, "tid" to tid, "planHead" to plan.cat.headSnapshotId),
                                    ) { alterSchemaChanged }

                                    expectOne(
                                        """
                                        SELECT COUNT(*) FROM hog_table
                                         WHERE catalog_id = :cid AND table_id = :tid AND next_field_id = :nextFid
                                        """,
                                        mapOf("cid" to cid, "tid" to tid, "nextFid" to plan.table.nextFieldId),
                                    ) { alterSchemaChanged }

                                    if (state.specChanged) {
                                        expectScalarInt(
                                            plan.maxSpecId,
                                            """
                                            SELECT COALESCE(MAX(spec_id), 0) FROM hog_partition_spec
                                             WHERE catalog_id = :cid AND table_id = :tid
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        ) { alterSchemaChanged }
                                    }
                                    if (state.sortSpecChanged) {
                                        expectScalarInt(
                                            plan.maxSortId,
                                            """
                                            SELECT COALESCE(MAX(sort_id), 0) FROM hog_sort_spec
                                             WHERE catalog_id = :cid AND table_id = :tid
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        ) { alterSchemaChanged }
                                    }

                                    // 5. In-tx field-id guard, empty-table guard, and rename uniqueness guard.
                                    // On PostgreSQL the preflight checks already ran inside inLockedWrite under
                                    // the commit lock using PG_REQUIRE_FIELD_IDS_SQL / PG_TABLE_HAS_LIVE_FILES_SQL.
                                    if (!isPostgres && state.needsFieldIdGuard) {
                                        expectZero(
                                            """
                                            SELECT COUNT(*) FROM hog_data_file
                                             WHERE catalog_id = :cid
                                               AND table_id = :tid
                                               AND missing_field_ids = ${d.boolLit(true)}
                                               AND end_snapshot IS NULL
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        ) {
                                            HoglakeException.IdlessFilesPresent(
                                                "${state.fieldIdGuardAction}: id-less live data file(s) " +
                                                    "bind columns by name; rewrite (compact) or retire them first",
                                            )
                                        }
                                    }
                                    if (!isPostgres && state.needsEmptyTableGuard) {
                                        expectZero(
                                            """
                                            SELECT CASE WHEN EXISTS (
                                                SELECT 1 FROM hog_data_file
                                                 WHERE catalog_id = :cid AND table_id = :tid
                                                   AND end_snapshot IS NULL
                                                 ORDER BY begin_snapshot LIMIT 1
                                            ) THEN 1 ELSE 0 END
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        ) {
                                            HoglakeException.Validation(
                                                "set_object_prefix_field: the table has live data files or " +
                                                    "deletion vectors; the option can only be set on an empty table, " +
                                                    "so that no file predates the layout",
                                            )
                                        }
                                        expectZero(
                                            """
                                            SELECT CASE WHEN EXISTS (
                                                SELECT 1 FROM hog_delete_file
                                                 WHERE catalog_id = :cid AND table_id >= :tid AND table_id <= :tid
                                                   AND end_snapshot IS NULL
                                                 ORDER BY table_id LIMIT 1
                                            ) THEN 1 ELSE 0 END
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        ) {
                                            HoglakeException.Validation(
                                                "set_object_prefix_field: the table has live data files or " +
                                                    "deletion vectors; the option can only be set on an empty table, " +
                                                    "so that no file predates the layout",
                                            )
                                        }
                                    }
                                    if (state.renamed) {
                                        addRenameUniquenessGuards(
                                            tx = this,
                                            cid = cid,
                                            ns = plan.ns,
                                            tableId = tid,
                                            newName = state.name,
                                        )
                                    }

                                    // 6. Allocate DDL snapshot + record snapshot & change rows using the DB clock
                                    // clamped monotonically against the predecessor snapshot's timestamp.
                                    affectOne(
                                        """
                                        UPDATE hog_catalog
                                           SET last_snapshot_id = last_snapshot_id + 1,
                                               schema_version = schema_version + 1
                                         WHERE catalog_id = :cid
                                        """,
                                        mapOf("cid" to cid),
                                    ) { HoglakeException.NotFound("catalog '$catalog'") }

                                    val clockSql = d.clockNowSql()
                                    execute(
                                        """
                                        INSERT INTO hog_snapshot
                                            (catalog_id, snapshot_id, snapshot_time, schema_version, author,
                                             commit_message)
                                        VALUES (
                                            :cid,
                                            (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                                            CASE
                                                WHEN (SELECT snapshot_time FROM hog_snapshot
                                                       WHERE catalog_id = :cid
                                                         AND snapshot_id = (
                                                             SELECT last_snapshot_id - 1 FROM hog_catalog
                                                              WHERE catalog_id = :cid
                                                         )) > $clockSql
                                                THEN (SELECT snapshot_time FROM hog_snapshot
                                                       WHERE catalog_id = :cid
                                                         AND snapshot_id = (
                                                             SELECT last_snapshot_id - 1 FROM hog_catalog
                                                              WHERE catalog_id = :cid
                                                         ))
                                                ELSE $clockSql
                                            END,
                                            (SELECT schema_version FROM hog_catalog WHERE catalog_id = :cid),
                                            :author,
                                            :message
                                        )
                                        """,
                                        mapOf(
                                            "cid" to cid,
                                            "author" to (author ?: TypedNull.VARCHAR),
                                            "message" to (message ?: TypedNull.VARCHAR),
                                        ),
                                    )
                                    execute(
                                        """
                                        INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                        VALUES (
                                            :cid,
                                            (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                                            :kind,
                                            :tid
                                        )
                                        """,
                                        mapOf("cid" to cid, "kind" to ChangeKind.TABLE_ALTERED.wire, "tid" to tid),
                                    )

                                    // 7. Advance next_field_id relatively if any new columns were allocated.
                                    val fieldIdDelta = state.nextFieldId - plan.table.nextFieldId
                                    if (fieldIdDelta > 0L) {
                                        affectOne(
                                            """
                                            UPDATE hog_table
                                               SET next_field_id = next_field_id + :delta
                                             WHERE catalog_id = :cid AND table_id = :tid
                                            """,
                                            mapOf("cid" to cid, "tid" to tid, "delta" to fieldIdDelta),
                                        ) { alterSchemaChanged }
                                    }

                                    // 8. Emit net column diffs (dropped / modified / added).
                                    emitColumnDiffs(this, cid, tid, initialNodes, finalNodes)

                                    // 9. Emit table version row if name, comment, or properties changed.
                                    if (state.versionChanged) {
                                        execute(
                                            """
                                            UPDATE hog_table_version
                                               SET end_snapshot = (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        )
                                        execute(
                                            """
                                            INSERT INTO hog_table_version
                                                (catalog_id, table_id, begin_snapshot, namespace_id, name, comment, properties)
                                            VALUES (
                                                :cid,
                                                :tid,
                                                (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                                                :nsId,
                                                :name,
                                                :comment,
                                                ${d.jsonParam("props")}
                                            )
                                            """,
                                            mapOf(
                                                "cid" to cid,
                                                "tid" to tid,
                                                "nsId" to plan.ns.namespaceId,
                                                "name" to state.name,
                                                "comment" to (state.comment ?: TypedNull.VARCHAR),
                                                "props" to JSON.writeValueAsString(state.properties),
                                            ),
                                        )
                                    }

                                    // 10. Partition spec replacement.
                                    if (state.specChanged) {
                                        execute(
                                            """
                                            UPDATE hog_partition_spec
                                               SET end_snapshot = (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        )
                                        state.spec?.let { spec ->
                                            execute(
                                                """
                                                INSERT INTO hog_partition_spec (catalog_id, table_id, spec_id, begin_snapshot)
                                                VALUES (
                                                    :cid,
                                                    :tid,
                                                    :specId,
                                                    (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                                                )
                                                """,
                                                mapOf("cid" to cid, "tid" to tid, "specId" to spec.specId),
                                            )
                                            spec.fields.forEachIndexed { idx, f ->
                                                execute(
                                                    """
                                                    INSERT INTO hog_partition_field
                                                        (catalog_id, table_id, spec_id, key_index, source_field_id,
                                                         transform, transform_param)
                                                    VALUES (:cid, :tid, :specId, :keyIndex, :srcId, :transform, :param)
                                                    """,
                                                    mapOf(
                                                        "cid" to cid,
                                                        "tid" to tid,
                                                        "specId" to spec.specId,
                                                        "keyIndex" to idx,
                                                        "srcId" to f.sourceFieldId,
                                                        "transform" to f.transform.wire,
                                                        "param" to (f.transformParam ?: TypedNull.INTEGER),
                                                    ),
                                                )
                                            }
                                        }
                                    }

                                    // 11. Sort spec replacement.
                                    if (state.sortSpecChanged) {
                                        execute(
                                            """
                                            UPDATE hog_sort_spec
                                               SET end_snapshot = (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                                            """,
                                            mapOf("cid" to cid, "tid" to tid),
                                        )
                                        state.sortSpec?.let { sortSpec ->
                                            execute(
                                                """
                                                INSERT INTO hog_sort_spec (catalog_id, table_id, sort_id, begin_snapshot)
                                                VALUES (
                                                    :cid,
                                                    :tid,
                                                    :sortId,
                                                    (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                                                )
                                                """,
                                                mapOf("cid" to cid, "tid" to tid, "sortId" to sortSpec.sortId),
                                            )
                                            sortSpec.fields.forEachIndexed { idx, f ->
                                                execute(
                                                    """
                                                    INSERT INTO hog_sort_field
                                                        (catalog_id, table_id, sort_id, key_index, source_field_id,
                                                         direction, null_order)
                                                    VALUES (:cid, :tid, :sortId, :keyIndex, :srcId, :dir, :nullOrder)
                                                    """,
                                                    mapOf(
                                                        "cid" to cid,
                                                        "tid" to tid,
                                                        "sortId" to sortSpec.sortId,
                                                        "keyIndex" to idx,
                                                        "srcId" to f.sourceFieldId,
                                                        "dir" to f.direction.wire,
                                                        "nullOrder" to f.nullOrder.wire,
                                                    ),
                                                )
                                            }
                                        }
                                    }

                                    // 12. Object-prefix layout opt-in.
                                    if (state.layoutAdded) {
                                        execute(
                                            """
                                            INSERT INTO hog_table_layout
                                                (catalog_id, table_id, begin_snapshot, object_prefix_field_id)
                                            VALUES (
                                                :cid,
                                                :tid,
                                                (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                                                :fieldId
                                            )
                                            """,
                                            mapOf("cid" to cid, "tid" to tid, "fieldId" to state.objectPrefixFieldId!!),
                                        )
                                    }

                                    // 13. Width-changing promote bound widening (SQLite CAS path; PG runs
                                    // reencodeStatsOnPromotePg below inside the locked transaction).
                                    if (!isPostgres) {
                                        for (wp in widenPlans) {
                                            for (row in wp.staleRows) {
                                                val widenedLower =
                                                    row.lower?.let {
                                                        if (it.size == 4) {
                                                            IcebergSingleValue.widen(wp.reencode, it)
                                                        } else {
                                                            it
                                                        }
                                                    }
                                                val widenedUpper =
                                                    row.upper?.let {
                                                        if (it.size == 4) {
                                                            IcebergSingleValue.widen(wp.reencode, it)
                                                        } else {
                                                            it
                                                        }
                                                    }
                                                val loMatch =
                                                    if (row.lower == null) {
                                                        "lower_bound IS NULL"
                                                    } else {
                                                        "lower_bound = :oldLo"
                                                    }
                                                val hiMatch =
                                                    if (row.upper == null) {
                                                        "upper_bound IS NULL"
                                                    } else {
                                                        "upper_bound = :oldHi"
                                                    }
                                                affectOne(
                                                    """
                                                    UPDATE hog_file_column_stats
                                                       SET lower_bound = :lo, upper_bound = :hi
                                                     WHERE catalog_id = :cid
                                                       AND data_file_id = :fid
                                                       AND field_id = :fieldId
                                                       AND $loMatch
                                                       AND $hiMatch
                                                    """,
                                                    buildMap<String, Any?> {
                                                        put("cid", cid)
                                                        put("fid", row.dataFileId)
                                                        put("fieldId", wp.fieldId)
                                                        put("lo", widenedLower?.let(d::bindBytes) ?: TypedNull.BINARY)
                                                        put("hi", widenedUpper?.let(d::bindBytes) ?: TypedNull.BINARY)
                                                        if (row.lower != null) put("oldLo", d.bindBytes(row.lower))
                                                        if (row.upper != null) put("oldHi", d.bindBytes(row.upper))
                                                    },
                                                ) { alterFileSetChanged }
                                            }
                                            expectZero(
                                                """
                                                SELECT COUNT(*)
                                                  FROM hog_file_column_stats s
                                                  JOIN hog_data_file f
                                                    ON f.catalog_id = s.catalog_id AND f.data_file_id = s.data_file_id
                                                 WHERE s.catalog_id = :cid
                                                   AND f.table_id = :tid
                                                   AND s.field_id = :fieldId
                                                   AND (
                                                       ${d.binaryByteLengthEquals("s.lower_bound", 4)}
                                                       OR ${d.binaryByteLengthEquals("s.upper_bound", 4)}
                                                   )
                                                """,
                                                mapOf("cid" to cid, "tid" to tid, "fieldId" to wp.fieldId),
                                            ) { alterFileSetChanged }
                                        }
                                    }

                                    // 14. In-transaction readback of allocated snapshot (+ exact totals on SQLite).
                                    readbackIdx =
                                        query(
                                            "SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid",
                                            mapOf("cid" to cid),
                                        )
                                    if (!isPostgres) {
                                        totalsIdx =
                                            query(
                                                """
                                                SELECT COUNT(*) AS fc,
                                                       COALESCE(SUM(record_count), 0) AS rc,
                                                       COALESCE(SUM(file_size_bytes), 0) AS fb
                                                  FROM hog_data_file
                                                 WHERE catalog_id = :cid
                                                   AND table_id = :tid
                                                   AND begin_snapshot <= (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                                                   AND (
                                                       end_snapshot IS NULL
                                                       OR (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid) < end_snapshot
                                                   )
                                                """,
                                                mapOf("cid" to cid, "tid" to tid),
                                            )
                                    }
                                }
                            } catch (e: UnableToExecuteStatementException) {
                                if (state.renamed && Pg.isUniqueViolation(e)) {
                                    throw HoglakeException.AlreadyExists("table '${state.name}' already exists")
                                }
                                throw e
                            } catch (e: HoglakeException.CommitConflict) {
                                // Inside a PostgreSQL inLockedWrite transaction, statements may
                                // already have mutated the transaction; never loop/replan in place.
                                if (isPostgres) throw e
                                when {
                                    e === alterTableGone -> {
                                        val currentCat = reader.requireCatalog(catalog)
                                        val currentTable =
                                            reader.findTableAt(
                                                catalog,
                                                cid,
                                                plan.ns.namespaceId,
                                                plan.ns.name,
                                                table,
                                                currentCat.headSnapshotId,
                                            )
                                        if (currentTable == null) {
                                            throw HoglakeException.NotFound(
                                                "table '$namespace.$table' in catalog '$catalog'",
                                            )
                                        }
                                        if (expectedTableUuid != null) {
                                            throw HoglakeException.TableRecreated(
                                                "table '${plan.ns.name}.${plan.table.name}' was recreated under the " +
                                                    "alter; re-read and retry",
                                                table = "${plan.ns.name}.${plan.table.name}",
                                                expectedTableUuid = expectedTableUuid,
                                                currentTableUuid = currentTable.tableUuid,
                                            )
                                        }
                                        if (schemaReplans < 1) {
                                            schemaReplans++
                                            continue
                                        }
                                        throw HoglakeException.CommitConflict(
                                            "table ${plan.ns.name}.${plan.table.name} changed under the alter; " +
                                                "re-read and retry",
                                        )
                                    }
                                    e === alterSchemaChanged && readSnapshot == null && schemaReplans < 1 ->
                                        schemaReplans++
                                    e === alterFileSetChanged && fileSetReplans < MAX_FILE_SET_REPLANS ->
                                        fileSetReplans++
                                    e === alterSchemaChanged || e === alterFileSetChanged ->
                                        throw HoglakeException.CommitConflict(
                                            "table ${plan.ns.name}.${plan.table.name} changed under the alter; " +
                                                "re-read and retry",
                                        )
                                    else -> throw e
                                }
                                continue
                            }

                        if (isPostgres && widenPlans.isNotEmpty()) {
                            reencodeStatsOnPromotePg(db, catalog, cid, tid, widenPlans)
                        }

                        // Staged non-refusing collision warnings run after the writeBatch
                        // (on PostgreSQL, right before inLockedWrite commits, matching main;
                        // on stateless SQLite, after writeBatch committed).
                        state.postCommitWarnings.forEach { it() }

                        val snapshotId = results[readbackIdx].firstRow()!!.long("last_snapshot_id")
                        val totals =
                            if (isPostgres) {
                                readLiveTotals(catalog, cid, tid)
                            } else {
                                val aggRow = results[totalsIdx].firstRow()!!
                                Totals(aggRow.long("fc"), aggRow.long("rc"), aggRow.long("fb"))
                            }
                        val finalSortSpec =
                            if (state.sortSpecChanged) {
                                state.sortSpec?.copy(beginSnapshot = snapshotId)
                            } else {
                                state.sortSpec
                            }
                        return@inLockedWrite TableInfo(
                            tableId = tid,
                            tableUuid = plan.table.tableUuid,
                            namespace = plan.ns.name,
                            name = state.name,
                            comment = state.comment,
                            properties = state.properties,
                            columns = state.cols.sortedBy { it.ordinal },
                            readSnapshotId = snapshotId,
                            recordCount = totals.recordCount,
                            fileCount = totals.fileCount,
                            fileSizeBytes = totals.fileSizeBytes,
                            partitionSpec = state.spec,
                            sortSpec = finalSortSpec,
                            objectPrefixField =
                                state.objectPrefixFieldId?.let { id ->
                                    state.cols.single { it.fieldId == id }.def.name
                                },
                            snapshotId = snapshotId,
                        )
                    }
                    error("unreachable")
                }
            }
        }

    // ---- snapshot loading -----------------------------------------------

    private data class PlanSnapshot(
        val cat: MetadataDbCatalogReader.CatalogRow,
        val ns: NamespaceInfo,
        val table: MetadataDbCatalogReader.TableSnapshotRow,
        val cols: List<Column>,
        val spec: PartitionSpec?,
        val sortSpec: SortSpec?,
        val objectPrefixFieldId: Long?,
        val maxSpecId: Long,
        val maxSortId: Long,
    )

    private data class Totals(val fileCount: Long, val recordCount: Long, val fileSizeBytes: Long)

    private data class FlattenedNode(
        val column: Column,
        val parentFieldId: Long?,
    )

    private data class StaleBound(
        val dataFileId: Long,
        val lower: ByteArray?,
        val upper: ByteArray?,
    )

    private data class WidenPlan(
        val fieldId: Long,
        val reencode: BoundReencode,
        val staleRows: List<StaleBound>,
    )

    private class TableState(
        val catalogName: String,
        val ns: NamespaceInfo,
        var cols: List<Column>,
        var name: String,
        var comment: String?,
        var properties: Map<String, String>,
        var spec: PartitionSpec?,
        var sortSpec: SortSpec?,
        var objectPrefixFieldId: Long?,
        var nextFieldId: Long,
        val maxSpecId: Long,
        val maxSortId: Long,
    ) {
        val where: String get() = NameResolution.inTable(ns.name, name)
        var versionChanged: Boolean = false
        var renamed: Boolean = false
        var specChanged: Boolean = false
        var sortSpecChanged: Boolean = false
        var layoutAdded: Boolean = false
        var needsFieldIdGuard: Boolean = false
        var fieldIdGuardAction: String = "cannot alter table"
        var needsEmptyTableGuard: Boolean = false
        val postCommitWarnings: MutableList<() -> Unit> = mutableListOf()
    }

    private fun loadPlanSnapshot(
        catalog: String,
        namespace: String,
        table: String,
        namespaceFence: NamespaceFence?,
    ): PlanSnapshot {
        val cat = reader.requireCatalog(catalog)
        val at = cat.headSnapshotId
        val (ns, resolved) =
            reader.resolveTableAt(
                catalog = catalog,
                catalogId = cat.catalogId,
                namespace = namespace,
                table = table,
                snapshot = at,
                headRead = true,
                namespaceFence = namespaceFence,
            )
        val cid = cat.catalogId
        val tid = resolved.tableId
        val batch =
            db.readBatch(catalog) {
                query(
                    """
                    SELECT field_id, parent_field_id, name, col_type,
                           CAST(type_params AS text) AS type_params_json,
                           nullable, ordinal, comment
                      FROM hog_column
                     WHERE catalog_id = :cid AND table_id = :tid
                       AND begin_snapshot <= :at AND (end_snapshot IS NULL OR :at < end_snapshot)
                    """,
                    mapOf("cid" to cid, "tid" to tid, "at" to at),
                )
                query(
                    """
                    SELECT COALESCE(MAX(spec_id), 0) AS max_id
                      FROM hog_partition_spec
                     WHERE catalog_id = :cid AND table_id = :tid
                    """,
                    mapOf("cid" to cid, "tid" to tid),
                )
                query(
                    """
                    SELECT COALESCE(MAX(sort_id), 0) AS max_id
                      FROM hog_sort_spec
                     WHERE catalog_id = :cid AND table_id = :tid
                    """,
                    mapOf("cid" to cid, "tid" to tid),
                )
                query(
                    """
                    SELECT object_prefix_field_id
                      FROM hog_table_layout
                     WHERE catalog_id = :cid AND table_id = :tid
                       AND begin_snapshot <= :at AND (end_snapshot IS NULL OR :at < end_snapshot)
                     ORDER BY begin_snapshot DESC
                     LIMIT 1
                    """,
                    mapOf("cid" to cid, "tid" to tid, "at" to at),
                )
            }
        val cols = MetadataDbCatalogReader.assembleColumns(batch[0].rows)
        val maxSpecId = batch[1].firstRow()!!.long("max_id")
        val maxSortId = batch[2].firstRow()!!.long("max_id")
        val layoutFieldId = batch[3].firstRow()?.long("object_prefix_field_id")
        val spec = reader.loadPartitionSpecAt(catalog, cid, tid, at)
        val sortSpec = reader.loadSortSpecAt(catalog, cid, tid, at)
        return PlanSnapshot(
            cat = cat,
            ns = ns,
            table = resolved,
            cols = cols,
            spec = spec,
            sortSpec = sortSpec,
            objectPrefixFieldId = layoutFieldId,
            maxSpecId = maxSpecId,
            maxSortId = maxSortId,
        )
    }

    private fun ddlChangedSince(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ): Boolean =
        db.query(
            catalog,
            """
            SELECT COUNT(*) AS n
              FROM hog_snapshot_change
             WHERE catalog_id = :cid
               AND object_id = :tid
               AND snapshot_id > :snap
               AND kind IN ('table_altered', 'table_dropped')
            """,
            mapOf("cid" to catalogId, "tid" to tableId, "snap" to snapshot),
        ).firstRow()!!.long("n") > 0L

    /**
     * Exact live totals at head under the PostgreSQL commit lock — uses
     * `end_snapshot IS NULL` so PostgreSQL stays on the live-files partial
     * index without walking ended file rows.
     */
    private fun readLiveTotals(
        catalog: String,
        catalogId: Long,
        tableId: Long,
    ): Totals {
        val row =
            db.query(
                catalog,
                """
                SELECT COUNT(*) AS fc,
                       COALESCE(SUM(record_count), 0) AS rc,
                       COALESCE(SUM(file_size_bytes), 0) AS fb
                  FROM hog_data_file
                 WHERE catalog_id = :cid AND table_id = :tid
                   AND end_snapshot IS NULL
                """,
                mapOf("cid" to catalogId, "tid" to tableId),
            ).firstRow()!!
        return Totals(row.long("fc"), row.long("rc"), row.long("fb"))
    }

    /**
     * Snapshot-pinned totals for stateless SQLite no-op alters so a concurrent
     * append or truncate between planning at [snapshot] and reading totals
     * cannot skew the receipt for [snapshot].
     */
    private fun readExactTotalsAt(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        snapshot: Long,
    ): Totals {
        val row =
            db.query(
                catalog,
                """
                SELECT COUNT(*) AS fc,
                       COALESCE(SUM(record_count), 0) AS rc,
                       COALESCE(SUM(file_size_bytes), 0) AS fb
                  FROM hog_data_file
                 WHERE catalog_id = :cid AND table_id = :tid
                   AND begin_snapshot <= :snap
                   AND (end_snapshot IS NULL OR :snap < end_snapshot)
                """,
                mapOf("cid" to catalogId, "tid" to tableId, "snap" to snapshot),
            ).firstRow()!!
        return Totals(row.long("fc"), row.long("rc"), row.long("fb"))
    }

    private fun loadStaleFourByteBounds(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        fieldId: Long,
    ): List<StaleBound> {
        val d = db.dialect
        val out = mutableListOf<StaleBound>()
        var afterFileId = -1L
        while (true) {
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT s.data_file_id, s.lower_bound, s.upper_bound
                      FROM hog_file_column_stats s
                      JOIN hog_data_file f
                        ON f.catalog_id = s.catalog_id AND f.data_file_id = s.data_file_id
                     WHERE s.catalog_id = :cid
                       AND f.table_id = :tid
                       AND s.field_id = :fieldId
                       AND s.data_file_id > :afterFileId
                       AND (
                           ${d.binaryByteLengthEquals("s.lower_bound", 4)}
                           OR ${d.binaryByteLengthEquals("s.upper_bound", 4)}
                       )
                     ORDER BY s.data_file_id ASC
                     LIMIT :pageSize
                    """,
                    mapOf(
                        "cid" to catalogId,
                        "tid" to tableId,
                        "fieldId" to fieldId,
                        "afterFileId" to afterFileId,
                        "pageSize" to STALE_BOUND_PAGE_SIZE,
                    ),
                ).rows
            if (rows.isEmpty()) break
            for (r in rows) {
                val fid = r.long("data_file_id")
                afterFileId = fid
                out +=
                    StaleBound(
                        dataFileId = fid,
                        lower = r.bytesOrNull("lower_bound"),
                        upper = r.bytesOrNull("upper_bound"),
                    )
                if (out.size > MAX_WIDEN_ROWS) {
                    throw HoglakeException.Validation(
                        "cannot promote field_id $fieldId in one alter: more than $MAX_WIDEN_ROWS files " +
                            "have 4-byte column statistics bounds requiring re-encoding",
                    )
                }
            }
            if (rows.size < STALE_BOUND_PAGE_SIZE) break
        }
        return out
    }

    // ---- in-memory op application ---------------------------------------

    private fun applyOpInMemory(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        state: TableState,
        op: AlterOp,
    ) {
        when (op) {
            is AlterOp.AddColumn -> applyAddColumn(catalog, catalogId, tableId, state, op)
            is AlterOp.DropColumn -> applyDropColumn(state, op)
            is AlterOp.RenameColumn -> applyRenameColumn(catalog, catalogId, tableId, state, op)
            is AlterOp.PromoteColumn -> applyPromoteColumn(state, op)
            is AlterOp.RenameTable -> applyRenameTable(catalog, catalogId, tableId, state, op)
            is AlterOp.SetPartitionSpec -> applySetPartitionSpec(state, op)
            is AlterOp.SetSortOrder -> applySetSortOrder(state, op)
            is AlterOp.SetObjectPrefixField -> applySetObjectPrefixField(catalog, catalogId, tableId, state, op)
            is AlterOp.SetVariantShredding -> applySetVariantShredding(state, op)
            is AlterOp.SetColumnComment -> {
                TableMetadata.validateComment(op.comment)
                val located = AlterProtocol.requireColumn(state.cols, state.where, op.name)
                val col = located.column
                val updated = col.copy(def = col.def.copy(comment = op.comment))
                state.cols = AlterProtocol.replaceNode(state.cols, col.fieldId) { updated }
            }
            is AlterOp.SetTableComment -> {
                TableMetadata.validateComment(op.comment)
                state.comment = op.comment
                state.versionChanged = true
            }
            is AlterOp.SetProperties -> {
                TableMetadata.validateProperties(op.properties)
                state.properties = op.properties.toMap()
                state.versionChanged = true
            }
        }
    }

    private fun applyAddColumn(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        state: TableState,
        op: AlterOp.AddColumn,
    ) {
        val parent = op.parent?.let { AlterProtocol.requireStructParent(state.cols, state.where, it).column }
        val siblings = parent?.children ?: state.cols
        val where =
            if (op.parent == null) {
                ""
            } else {
                " of struct '${AlterProtocol.requireColumn(state.cols, state.where, op.parent).storedPath}'"
            }
        if (siblings.any { it.def.name == op.def.name }) {
            throw HoglakeException.Validation(
                "column '${Identifiers.cap(op.def.name)}'$where already exists",
            )
        }
        val colliding = collidingNames.at(state.catalogName, tableId, CollidingNames.Parent.TABLE)
        ColumnTrees.validate(
            listOf(op.def),
            depthOffset = parent?.let { AlterProtocol.depthOf(state.cols, it) } ?: 0,
            existingNodes = state.cols.allNodes().size,
            colliding = colliding,
        )
        siblings.firstOrNull { Identifiers.foldEquals(it.def.name, op.def.name) }?.let { other ->
            if (collidingNames.refuse) {
                colliding.found(CollidingNames.Kind.COLUMN) { CollidingNames.columnExists(other.def.name, where) }
            } else {
                state.postCommitWarnings += {
                    colliding.found(CollidingNames.Kind.COLUMN) { CollidingNames.columnExists(other.def.name, where) }
                }
            }
        }
        requireAddedSubtreeNullable(op)
        val action = "cannot add column '${op.def.name}'"
        checkFieldIdsPreFlight(catalog, catalogId, tableId, action)
        state.needsFieldIdGuard = true
        state.fieldIdGuardAction = action

        val count = ColumnTrees.nodeCount(listOf(op.def))
        val firstFieldId = state.nextFieldId
        state.nextFieldId += count
        val assigned = ColumnTrees.assignFieldIds(listOf(op.def), firstFieldId).single()
        val col = assigned.copy(ordinal = (siblings.maxOfOrNull { it.ordinal } ?: -1) + 1)
        state.cols =
            if (parent == null) {
                state.cols + col
            } else {
                AlterProtocol.replaceNode(state.cols, parent.fieldId) { it.copy(children = it.children + col) }
            }
    }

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

    private fun applyDropColumn(
        state: TableState,
        op: AlterOp.DropColumn,
    ) {
        val located = AlterProtocol.requireColumn(state.cols, state.where, op.name)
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
        if (state.objectPrefixFieldId?.let { it in doomed } == true) {
            throw HoglakeException.Validation(
                "cannot drop column '${op.name}': it is the table's object-prefix field, which every file's " +
                    "path depends on and which cannot be unset",
            )
        }
        state.spec?.fields?.firstOrNull { it.sourceFieldId in doomed }?.let { f ->
            throw HoglakeException.Validation(dropBlockedMessage(op.name, col, f.sourceFieldId, "partition spec"))
        }
        state.sortSpec?.fields?.firstOrNull { it.sourceFieldId in doomed }?.let { f ->
            throw HoglakeException.Validation(dropBlockedMessage(op.name, col, f.sourceFieldId, "sort order"))
        }
        state.cols =
            if (parent == null) {
                state.cols.filter { it.fieldId != col.fieldId }
            } else {
                AlterProtocol.replaceNode(state.cols, parent.fieldId) { p ->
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
            "cannot drop column '$path': field_id $sourceFieldId inside it is a source of the live $what"
        }

    private fun applyRenameColumn(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        state: TableState,
        op: AlterOp.RenameColumn,
    ) {
        val colliding = collidingNames.at(state.catalogName, tableId, CollidingNames.Parent.TABLE)
        Identifiers.validateColumn(op.to, colliding = colliding)
        val located = AlterProtocol.requireColumn(state.cols, state.where, op.from)
        val col = located.column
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
        siblings.firstOrNull { it.fieldId != col.fieldId && Identifiers.foldEquals(it.def.name, op.to) }?.let { other ->
            if (collidingNames.refuse) {
                colliding.found(CollidingNames.Kind.COLUMN) { CollidingNames.columnExists(other.def.name, where) }
            } else {
                state.postCommitWarnings += {
                    colliding.found(CollidingNames.Kind.COLUMN) { CollidingNames.columnExists(other.def.name, where) }
                }
            }
        }
        val action = "cannot rename column '${op.from}' to '${op.to}'"
        checkFieldIdsPreFlight(catalog, catalogId, tableId, action)
        state.needsFieldIdGuard = true
        state.fieldIdGuardAction = action

        val renamed = col.copy(def = col.def.copy(name = op.to))
        state.cols = AlterProtocol.replaceNode(state.cols, col.fieldId) { renamed }
    }

    private fun applyPromoteColumn(
        state: TableState,
        op: AlterOp.PromoteColumn,
    ) {
        val located = AlterProtocol.requireColumn(state.cols, state.where, op.name)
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
        val promoted = col.copy(def = col.def.copy(type = op.to))
        state.cols = AlterProtocol.replaceNode(state.cols, col.fieldId) { promoted }
    }

    private fun applyRenameTable(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        state: TableState,
        op: AlterOp.RenameTable,
    ) {
        Identifiers.validate("table", op.newName)
        if (state.objectPrefixFieldId != null) {
            throw HoglakeException.Validation(
                "cannot rename table '${state.name}': it has the object-prefix layout, and its name is part of " +
                    "every file's path",
            )
        }
        checkRenameTargetFree(catalog, catalogId, state.ns, tableId, op.newName, state)
        state.name = op.newName
        state.versionChanged = true
        state.renamed = true
    }

    private fun checkRenameTargetFree(
        catalog: String,
        catalogId: Long,
        ns: NamespaceInfo,
        selfTableId: Long,
        newName: String,
        state: TableState,
    ) {
        val d = db.dialect
        val batch =
            db.readBatch(catalog) {
                query(
                    """
                    SELECT tv.table_id, tv.name
                      FROM hog_table_version tv
                      JOIN hog_table t
                        ON t.catalog_id = tv.catalog_id
                       AND t.table_id = tv.table_id
                       AND t.dropped_snapshot IS NULL
                     WHERE tv.catalog_id = :cid
                       AND tv.namespace_id = :nsId
                       AND tv.end_snapshot IS NULL
                       AND ${d.foldedEquals("tv.name", "name")}
                     ${d.exactFirstOrderBy("tv.name", "name", 2)}
                    """,
                    mapOf("cid" to catalogId, "nsId" to ns.namespaceId, "name" to newName),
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
                    mapOf("cid" to catalogId, "nsId" to ns.namespaceId, "name" to newName),
                )
            }
        val otherTables =
            batch[0].rows
                .filter { it.long("table_id") != selfTableId }
                .map { it.string("name") }
        val views = batch[1].rows.map { it.string("name") }

        otherTables.firstOrNull { it == newName }?.let { throw CollidingNames.tableExists(it, ns.name) }
        val site = collidingNames.at(state.catalogName, ns.namespaceId)
        otherTables.firstOrNull()?.let { tName ->
            if (collidingNames.refuse) {
                site.found(CollidingNames.Kind.TABLE) { CollidingNames.tableExists(tName, ns.name) }
            } else {
                state.postCommitWarnings += {
                    site.found(CollidingNames.Kind.TABLE) { CollidingNames.tableExists(tName, ns.name) }
                }
            }
        }
        views.firstOrNull()?.let { vName ->
            if (collidingNames.refuse) {
                site.found(CollidingNames.Kind.TABLE_VIEW) { CollidingNames.viewExists(vName, ns.name) }
            } else {
                state.postCommitWarnings += {
                    site.found(CollidingNames.Kind.TABLE_VIEW) { CollidingNames.viewExists(vName, ns.name) }
                }
            }
        }
    }

    private fun addRenameUniquenessGuards(
        tx: MetadataTxBuilder,
        cid: Long,
        ns: NamespaceInfo,
        tableId: Long,
        newName: String,
    ) {
        val d = db.dialect
        tx.expectZero(
            """
            SELECT COUNT(*) FROM hog_table_version tv
              JOIN hog_table t
                ON t.catalog_id = tv.catalog_id
               AND t.table_id = tv.table_id
               AND t.dropped_snapshot IS NULL
             WHERE tv.catalog_id = :cid
               AND tv.namespace_id = :nsId
               AND tv.table_id != :tid
               AND tv.end_snapshot IS NULL
               AND tv.name = :name
            """,
            mapOf("cid" to cid, "nsId" to ns.namespaceId, "tid" to tableId, "name" to newName),
        ) { CollidingNames.tableExists(newName, ns.name) }
        if (collidingNames.refuse) {
            tx.expectZero(
                """
                SELECT COUNT(*) FROM hog_table_version tv
                  JOIN hog_table t
                    ON t.catalog_id = tv.catalog_id
                   AND t.table_id = tv.table_id
                   AND t.dropped_snapshot IS NULL
                 WHERE tv.catalog_id = :cid
                   AND tv.namespace_id = :nsId
                   AND tv.table_id != :tid
                   AND tv.end_snapshot IS NULL
                   AND ${d.foldedEquals("tv.name", "name")}
                """,
                mapOf("cid" to cid, "nsId" to ns.namespaceId, "tid" to tableId, "name" to newName),
            ) { CollidingNames.tableExists(newName, ns.name) }
            tx.expectZero(
                """
                SELECT COUNT(*) FROM hog_view
                 WHERE catalog_id = :cid
                   AND namespace_id = :nsId
                   AND end_snapshot IS NULL
                   AND ${d.foldedEquals("name", "name")}
                """,
                mapOf("cid" to cid, "nsId" to ns.namespaceId, "name" to newName),
            ) { CollidingNames.viewExists(newName, ns.name) }
        }
    }

    private fun applySetPartitionSpec(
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
        state.spec = if (op.fields.isEmpty()) null else PartitionSpec(state.maxSpecId + 1, op.fields)
        state.specChanged = true
    }

    private fun applySetSortOrder(
        state: TableState,
        op: AlterOp.SetSortOrder,
    ) {
        AlterService.validateSortFields(state.cols, op.fields)
        state.sortSpec = if (op.fields.isEmpty()) null else SortSpec(state.maxSortId + 1, op.fields, beginSnapshot = 0L)
        state.sortSpecChanged = true
    }

    private fun applySetObjectPrefixField(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        state: TableState,
        op: AlterOp.SetObjectPrefixField,
    ) {
        val located = AlterProtocol.requireColumn(state.cols, state.where, op.name)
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
        val hasFiles =
            if (db.dialect.engine == DbEngine.POSTGRES) {
                db.query(
                    catalog,
                    PG_TABLE_HAS_LIVE_FILES_SQL,
                    mapOf("catalogId" to catalogId, "tableId" to tableId),
                ).firstRow()!!.bool(0)
            } else {
                db.readBatch(catalog) {
                    query(
                        """
                        SELECT CASE WHEN EXISTS (
                            SELECT 1 FROM hog_data_file
                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                             ORDER BY begin_snapshot LIMIT 1
                        ) THEN 1 ELSE 0 END AS n
                        """,
                        mapOf("cid" to catalogId, "tid" to tableId),
                    )
                    query(
                        """
                        SELECT CASE WHEN EXISTS (
                            SELECT 1 FROM hog_delete_file
                             WHERE catalog_id = :cid AND table_id >= :tid AND table_id <= :tid
                               AND end_snapshot IS NULL
                             ORDER BY table_id LIMIT 1
                        ) THEN 1 ELSE 0 END AS n
                        """,
                        mapOf("cid" to catalogId, "tid" to tableId),
                    )
                }.any { it.firstRow()!!.long("n") > 0L }
            }
        if (hasFiles) {
            throw HoglakeException.Validation(
                "set_object_prefix_field: the table has live data files or deletion vectors; the option can " +
                    "only be set on an empty table, so that no file predates the layout",
            )
        }
        state.objectPrefixFieldId = col.fieldId
        state.layoutAdded = true
        state.needsEmptyTableGuard = true
    }

    private fun applySetVariantShredding(
        state: TableState,
        op: AlterOp.SetVariantShredding,
    ) {
        val (located, params) = AlterProtocol.resolveVariantShredding(state.cols, state.where, op)
        val col = located.column
        if (VariantShredding.same(col.def.typeParams, op.shredding)) return
        val updated = col.copy(def = col.def.copy(typeParams = params))
        state.cols = AlterProtocol.replaceNode(state.cols, col.fieldId) { updated }
    }

    private fun checkFieldIdsPreFlight(
        catalog: String,
        catalogId: Long,
        tableId: Long,
        action: String,
    ) {
        val idlessLive =
            if (db.dialect.engine == DbEngine.POSTGRES) {
                db.query(
                    catalog,
                    PG_REQUIRE_FIELD_IDS_SQL,
                    mapOf("catalogId" to catalogId, "tableId" to tableId),
                ).firstRow()!!.long(0)
            } else {
                val d = db.dialect
                db.query(
                    catalog,
                    """
                    SELECT COUNT(*) AS n
                      FROM hog_data_file
                     WHERE catalog_id = :cid
                       AND table_id = :tid
                       AND missing_field_ids = ${d.boolLit(true)}
                       AND end_snapshot IS NULL
                    """,
                    mapOf("cid" to catalogId, "tid" to tableId),
                ).firstRow()!!.long("n")
            }
        if (idlessLive > 0) {
            throw HoglakeException.IdlessFilesPresent(
                "$action: $idlessLive id-less live data file(s) bind columns by name; " +
                    "rewrite (compact) or retire them first",
            )
        }
    }

    /**
     * Re-encodes existing 4-byte column stats bounds to 8-byte bounds on
     * PostgreSQL inside the active DDL transaction under the promote stats
     * fence (preserving `main` behavior; tracked for paged or read-time
     * widening in #867).
     */
    private fun reencodeStatsOnPromotePg(
        pg: PostgresMetadataDb,
        catalog: String,
        catalogId: Long,
        tableId: Long,
        widenPlans: List<WidenPlan>,
    ) {
        val startNanos = System.nanoTime()
        var totalWidened = 0
        pg.withHandle { h ->
            Locks.acquirePromoteStatsFence(h, catalogId)
            for (wp in widenPlans) {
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
                        .bind("fieldId", wp.fieldId)
                        .map { rs, _ ->
                            StaleBound(
                                rs.getLong("data_file_id"),
                                rs.getBytes("lower_bound"),
                                rs.getBytes("upper_bound"),
                            )
                        }
                        .list()
                if (stale.isEmpty()) continue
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
                        .bind("lower", row.lower?.let { IcebergSingleValue.widen(wp.reencode, it) })
                        .bind("upper", row.upper?.let { IcebergSingleValue.widen(wp.reencode, it) })
                        .bind("catalogId", catalogId)
                        .bind("dataFileId", row.dataFileId)
                        .bind("fieldId", wp.fieldId)
                        .add()
                }
                batch.execute()
                totalWidened += stale.size
            }
        }
        if (totalWidened > 0) {
            val elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L
            LOG.info(
                "promote_column re-encoded {} stats rows under commit lock " +
                    "(catalog={}, table_id={}, fields={}, elapsed_ms={})",
                totalWidened,
                catalog,
                tableId,
                widenPlans.map { it.fieldId },
                elapsedMs,
            )
        }
    }

    // ---- column diff SQL emission ---------------------------------------

    private fun flattenWithParents(cols: List<Column>): LinkedHashMap<Long, FlattenedNode> {
        val out = LinkedHashMap<Long, FlattenedNode>()

        fun walk(
            list: List<Column>,
            parentId: Long?,
        ) {
            for (c in list) {
                out[c.fieldId] = FlattenedNode(c, parentId)
                walk(c.children, c.fieldId)
            }
        }
        walk(cols, null)
        return out
    }

    private fun emitColumnDiffs(
        tx: MetadataTxBuilder,
        cid: Long,
        tid: Long,
        initial: Map<Long, FlattenedNode>,
        final: Map<Long, FlattenedNode>,
    ) {
        val d = db.dialect
        // 1. End dropped or modified pre-existing columns.
        for ((fid, initNode) in initial) {
            val finalNode = final[fid]
            val changed = finalNode == null || !sameColumnRow(initNode, finalNode)
            if (changed) {
                tx.execute(
                    """
                    UPDATE hog_column
                       SET end_snapshot = (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)
                     WHERE catalog_id = :cid
                       AND table_id = :tid
                       AND field_id = :fid
                       AND end_snapshot IS NULL
                    """,
                    mapOf("cid" to cid, "tid" to tid, "fid" to fid),
                )
            }
        }
        // 2. Insert added or modified columns (parent-before-child order preserved by LinkedHashMap).
        for ((fid, finalNode) in final) {
            val initNode = initial[fid]
            if (initNode == null || !sameColumnRow(initNode, finalNode)) {
                val c = finalNode.column
                val typeParamsJson = c.def.typeParams?.let { JSON.writeValueAsString(it) }
                val typeParamsExpr = if (typeParamsJson != null) d.jsonParam("typeParams") else "NULL"
                tx.execute(
                    """
                    INSERT INTO hog_column
                        (catalog_id, table_id, field_id, begin_snapshot, name, col_type,
                         type_params, nullable, ordinal, comment, parent_field_id)
                    VALUES (
                        :cid,
                        :tid,
                        :fid,
                        (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid),
                        :name,
                        :colType,
                        $typeParamsExpr,
                        :nullable,
                        :ordinal,
                        :comment,
                        :parentFieldId
                    )
                    """,
                    buildMap<String, Any?> {
                        put("cid", cid)
                        put("tid", tid)
                        put("fid", fid)
                        put("name", c.def.name)
                        put("colType", c.def.type.wire)
                        if (typeParamsJson != null) put("typeParams", typeParamsJson)
                        put("nullable", d.bindBool(c.def.nullable))
                        put("ordinal", c.ordinal)
                        put("comment", c.def.comment ?: TypedNull.VARCHAR)
                        put("parentFieldId", finalNode.parentFieldId ?: TypedNull.BIGINT)
                    },
                )
            }
        }
    }

    private fun sameColumnRow(
        a: FlattenedNode,
        b: FlattenedNode,
    ): Boolean =
        a.parentFieldId == b.parentFieldId &&
            a.column.ordinal == b.column.ordinal &&
            a.column.def.name == b.column.def.name &&
            a.column.def.type == b.column.def.type &&
            a.column.def.nullable == b.column.def.nullable &&
            a.column.def.comment == b.column.def.comment &&
            a.column.def.typeParams == b.column.def.typeParams

    internal companion object {
        private val LOG = LoggerFactory.getLogger(MetadataDbAlterBackend::class.java)
        private val JSON: ObjectMapper = jacksonObjectMapper()
        private const val MAX_FILE_SET_REPLANS: Int = 3
        private const val STALE_BOUND_PAGE_SIZE: Int = 500
        private const val MAX_WIDEN_ROWS: Int = 10_000

        /**
         * The PostgreSQL field-id guard count executed under the commit lock.
         * Hits the partial index on `(catalog_id, table_id) WHERE
         * missing_field_ids AND end_snapshot IS NULL` so well-formed tables
         * answer in a single index-only probe with zero heap fetches.
         * Exposed `internal` so `AlterGuardPlanIntegrationTest` EXPLAINs the
         * exact statement production runs.
         */
        internal const val PG_REQUIRE_FIELD_IDS_SQL: String =
            """
            SELECT count(*)
            FROM hog_data_file
            WHERE catalog_id = :catalogId AND table_id = :tableId
              AND missing_field_ids AND end_snapshot IS NULL
            """

        /**
         * The PostgreSQL `set_object_prefix_field` emptiness probe executed
         * under the commit lock. Uses ordered `LIMIT 1` subqueries (not
         * `EXISTS`, which drops `ORDER BY` and can regress to a sequential
         * scan after a truncate) and range-bounds `table_id` on
         * `hog_delete_file` so both arms stay on their live-file indexes.
         * Exposed `internal` so `AlterGuardPlanIntegrationTest` EXPLAINs the
         * exact statement production runs.
         */
        internal const val PG_TABLE_HAS_LIVE_FILES_SQL: String =
            """
            SELECT (SELECT true FROM hog_data_file
                     WHERE catalog_id = :catalogId AND table_id = :tableId AND end_snapshot IS NULL
                     ORDER BY begin_snapshot LIMIT 1) IS NOT NULL
                OR (SELECT true FROM hog_delete_file
                     WHERE catalog_id = :catalogId AND table_id >= :tableId AND table_id <= :tableId
                       AND end_snapshot IS NULL
                     ORDER BY table_id LIMIT 1) IS NOT NULL
            """
    }
}
