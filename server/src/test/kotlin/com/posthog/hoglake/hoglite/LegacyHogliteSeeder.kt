package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.commit.commitFingerprintDigest
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.service.TableCreationDefinition
import com.posthog.hoglake.wireObjectMapper
import java.time.Instant
import java.util.HexFormat
import java.util.UUID

/**
 * Test-only seeder that writes directly to the legacy 22-table SQLite schema
 * ([HogliteSchema.DDL]) so [HogliteMigrationsIntegrationTest] and
 * [HogliteSelectorConvergedIntegrationTest] can rehearse legacy-to-converged
 * migrations against live `hoglited` without keeping legacy production store code.
 */
internal object LegacyHogliteSeeder {
    const val NAME_GUARD_SQL = "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ?"
    const val DROP_FENCE_SQL = "SELECT COUNT(*) FROM meta WHERE id = 1 AND dropping = 0"
    private val legacyJson = jacksonObjectMapper()
    private val hexFormat = HexFormat.of()

    data class SeededTable(
        val tableId: Long,
        val tableUuid: UUID,
        val namespaceId: Long,
    )

    data class SeededRichTenant(
        val tableId: Long,
        val tableUuid: UUID,
        val namespaceId: Long,
        val firstFileId: Long,
        val commitSnapshotId: Long,
        val idempotencyKey: UUID,
        val fingerprint: String,
    )

    fun createCatalog(
        client: HogliteClient,
        tenant: String,
        catalog: String,
        dataPath: String,
        author: String? = "alice",
        message: String? = "create",
    ) {
        client.createTenant(tenant, dataPath)
        val now = HogliteSchema.now()
        val stmts =
            HogliteSchema.DDL.map { HogliteStatement(it) } +
                listOf(
                    HogliteStatement(
                        "INSERT INTO meta(id, name, data_path, next_snapshot, next_table_id, " +
                            "next_namespace_id, next_file_id, next_view_id, schema_version, " +
                            "earliest_snapshot_id, consumer_floor, dropping) " +
                            "VALUES (1, ?, ?, 1, 1, 1, 1, 1, 0, 0, 1, 0)",
                        listOf(catalog, dataPath),
                    ),
                    HogliteStatement(
                        "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                            "VALUES (0, ?, ?, ?, 0)",
                        listOf(now, author, message),
                    ),
                )
        client.tx(tenant, "legacy-create-cat-${UUID.randomUUID()}", null, stmts)
    }

    fun createNamespace(
        client: HogliteClient,
        tenant: String,
        catalog: String,
        name: String,
        containment: NamespaceContainment? = null,
        author: String? = "alice",
        message: String? = "ns",
    ): Long {
        val now = HogliteSchema.now()
        val res =
            client.tx(
                tenant,
                "legacy-create-ns-${UUID.randomUUID()}",
                null,
                listOf(
                    HogliteStatement(NAME_GUARD_SQL, listOf(catalog), expectScalarInt = 1L),
                    HogliteStatement(DROP_FENCE_SQL, expectScalarInt = 1L),
                    HogliteStatement(
                        "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                            "SELECT next_snapshot, ?, ?, ?, schema_version + 1 FROM meta WHERE id = 1",
                        listOf(now, author, message),
                    ),
                    HogliteStatement(
                        "INSERT INTO namespaces(id, name, created_snapshot, contained_field, contained_value) " +
                            "SELECT next_namespace_id, ?, next_snapshot, ?, ? FROM meta WHERE id = 1",
                        listOf(name, containment?.field, containment?.value),
                    ),
                    HogliteStatement(
                        "INSERT INTO changes(snapshot_id, kind, object_id) " +
                            "SELECT next_snapshot, ?, next_namespace_id FROM meta WHERE id = 1",
                        listOf(ChangeKind.NAMESPACE_CREATED.wire),
                    ),
                    HogliteStatement(
                        "UPDATE meta SET next_snapshot = next_snapshot + 1, " +
                            "next_namespace_id = next_namespace_id + 1, schema_version = schema_version + 1 " +
                            "WHERE id = 1",
                    ),
                    HogliteStatement("SELECT next_namespace_id - 1 FROM meta WHERE id = 1"),
                ),
            )
        return res.last().firstRow()!![0].asLong()
    }

    fun createTable(
        client: HogliteClient,
        tenant: String,
        catalog: String,
        namespaceId: Long,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        comment: String? = null,
        propertiesJson: String = "{}",
        author: String? = "alice",
        message: String? = "create table",
    ): SeededTable {
        val now = HogliteSchema.now()
        val tableUuid = UUID.randomUUID()
        val nextFieldId = columns.size + 1L
        val stmts = mutableListOf<HogliteStatement>()
        stmts += HogliteStatement(NAME_GUARD_SQL, listOf(catalog), expectScalarInt = 1L)
        stmts += HogliteStatement(DROP_FENCE_SQL, expectScalarInt = 1L)
        stmts +=
            HogliteStatement(
                "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                    "SELECT next_snapshot, ?, ?, ?, schema_version + 1 FROM meta WHERE id = 1",
                listOf(now, author, message),
            )
        stmts +=
            HogliteStatement(
                "INSERT INTO tables(id, namespace_id, namespace, name, table_uuid, comment, properties_json, " +
                    "next_row_id, next_field_id, schema_version, created_snapshot) " +
                    "SELECT next_table_id, ?, ?, ?, ?, ?, ?, 0, ?, 1, next_snapshot FROM meta WHERE id = 1",
                listOf(namespaceId, namespace, name, tableUuid.toString(), comment, propertiesJson, nextFieldId),
            )
        stmts +=
            HogliteStatement(
                "INSERT INTO table_versions(" +
                    "table_id, namespace_id, namespace, name, comment, properties_json, begin_snapshot" +
                    ") SELECT next_table_id, ?, ?, ?, ?, ?, next_snapshot FROM meta WHERE id = 1",
                listOf(namespaceId, namespace, name, comment, propertiesJson),
            )
        stmts +=
            HogliteStatement(
                "INSERT INTO table_totals(table_id, record_count, file_count, file_size_bytes) " +
                    "SELECT next_table_id, 0, 0, 0 FROM meta WHERE id = 1",
            )
        columns.forEachIndexed { idx, col ->
            val fid = idx + 1L
            stmts +=
                HogliteStatement(
                    "INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, " +
                        "type_params_json, nullable, comment, begin_snapshot) " +
                        "SELECT next_table_id, ?, NULL, ?, ?, ?, NULL, ?, ?, next_snapshot FROM meta WHERE id = 1",
                    listOf(fid, idx, col.name, col.type.wire, if (col.nullable) 1 else 0, col.comment),
                )
        }
        stmts +=
            HogliteStatement(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "SELECT next_snapshot, ?, next_table_id FROM meta WHERE id = 1",
                listOf(ChangeKind.TABLE_CREATED.wire),
            )
        stmts +=
            HogliteStatement(
                "UPDATE meta SET next_snapshot = next_snapshot + 1, next_table_id = next_table_id + 1, " +
                    "schema_version = schema_version + 1 WHERE id = 1",
            )
        stmts += HogliteStatement("SELECT next_table_id - 1 FROM meta WHERE id = 1")
        val res = client.tx(tenant, "legacy-create-tbl-${UUID.randomUUID()}", null, stmts)
        val tableId = res.last().firstRow()!![0].asLong()
        return SeededTable(tableId = tableId, tableUuid = tableUuid, namespaceId = namespaceId)
    }

    fun appendFiles(
        client: HogliteClient,
        tenant: String,
        catalog: String,
        tableId: Long,
        files: List<LegacyFileSpec>,
        idempotencyKey: UUID? = null,
        fingerprint: String? = null,
        author: String? = "alice",
        message: String? = "append",
    ): Pair<Long, Long> {
        val now = HogliteSchema.now()
        val stmts = mutableListOf<HogliteStatement>()
        stmts += HogliteStatement(NAME_GUARD_SQL, listOf(catalog), expectScalarInt = 1L)
        stmts += HogliteStatement(DROP_FENCE_SQL, expectScalarInt = 1L)
        stmts +=
            HogliteStatement(
                "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                    "SELECT next_snapshot, ?, ?, ?, schema_version FROM meta WHERE id = 1",
                listOf(now, author, message),
            )
        var totalRecords = 0L
        var totalBytes = 0L
        files.forEachIndexed { idx, f ->
            val statsJson = f.stats?.let(::encodeLegacyStatsJson)
            val statsState = f.statsState ?: if (statsJson != null) "provided" else "pending"
            stmts +=
                HogliteStatement(
                    "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                        "footer_size, row_id_start, spec_id, stats_state, path, partition_values_json, " +
                        "stats_json, split_offsets_json) " +
                        "SELECT next_file_id + ?, ?, next_snapshot, ?, ?, ?, " +
                        "(SELECT next_row_id + ? FROM tables WHERE id = ?), ?, ?, ?, ?, ?, ? " +
                        "FROM meta WHERE id = 1",
                    listOf(
                        idx.toLong(),
                        tableId,
                        f.recordCount,
                        f.fileSizeBytes,
                        f.footerSize,
                        totalRecords,
                        tableId,
                        f.specId,
                        statsState,
                        f.path,
                        f.partitionValues?.let { legacyJson.writeValueAsString(it) },
                        statsJson,
                        f.splitOffsets?.let { legacyJson.writeValueAsString(it) },
                    ),
                )
            totalRecords += f.recordCount
            totalBytes += f.fileSizeBytes
        }
        stmts +=
            HogliteStatement(
                "UPDATE tables SET next_row_id = next_row_id + ? WHERE id = ?",
                listOf(totalRecords, tableId),
            )
        stmts +=
            HogliteStatement(
                "UPDATE table_totals SET record_count = record_count + ?, file_count = file_count + ?, " +
                    "file_size_bytes = file_size_bytes + ? WHERE table_id = ?",
                listOf(totalRecords, files.size.toLong(), totalBytes, tableId),
            )
        stmts +=
            HogliteStatement(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "SELECT next_snapshot, ?, ? FROM meta WHERE id = 1",
                listOf(ChangeKind.TABLE_INSERTED_INTO.wire, tableId),
            )
        if (idempotencyKey != null && fingerprint != null) {
            stmts +=
                HogliteStatement(
                    "INSERT INTO receipts(idempotency_key, fingerprint, snapshot_id, schema_version, created_at) " +
                        "SELECT ?, ?, next_snapshot, schema_version, ? FROM meta WHERE id = 1",
                    listOf(idempotencyKey.toString(), fingerprint, now),
                )
        }
        stmts +=
            HogliteStatement(
                "UPDATE meta SET next_snapshot = next_snapshot + 1, next_file_id = next_file_id + ? WHERE id = 1",
                listOf(files.size.toLong()),
            )
        stmts +=
            HogliteStatement(
                "SELECT next_snapshot - 1, next_file_id - ? FROM meta WHERE id = 1",
                listOf(files.size.toLong()),
            )
        val res = client.tx(tenant, "legacy-append-${UUID.randomUUID()}", null, stmts)
        val row = res.last().firstRow()!!
        return row[0].asLong() to row[1].asLong()
    }

    data class LegacyFileSpec(
        val path: String,
        val recordCount: Long,
        val fileSizeBytes: Long,
        val footerSize: Long? = null,
        val stats: List<ColumnStats>? = null,
        val statsState: String? = null,
        val partitionValues: List<String?>? = null,
        val splitOffsets: List<Long>? = null,
        val specId: Long? = null,
    )

    fun encodeLegacyStatsJson(stats: List<ColumnStats>): String = legacyJson.writeValueAsString(stats)

    fun populateRichLegacyTenant(
        client: HogliteClient,
        catalog: String,
        tenant: String,
        dataPath: String,
    ): SeededRichTenant {
        createCatalog(client, tenant, catalog, dataPath)
        val nsId = createNamespace(client, tenant, catalog, "team_42", NamespaceContainment("team_id", 42L))
        val table =
            createTable(
                client = client,
                tenant = tenant,
                catalog = catalog,
                namespaceId = nsId,
                namespace = "team_42",
                name = "events",
                columns =
                    listOf(
                        ColumnDef("id", ColType.LONG, nullable = false),
                        ColumnDef("day", ColType.DATE, nullable = true),
                        ColumnDef("team_id", ColType.LONG, nullable = false),
                    ),
                comment = "events table",
                propertiesJson = """{"k":"v"}""",
            )
        val now = HogliteSchema.now()
        val later = HogliteSchema.fmt(Instant.now().plusSeconds(3600))
        // Add partition spec, sort spec, and table layout at a fresh snapshot.
        client.tx(
            tenant,
            "legacy-specs-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                        "SELECT next_snapshot, ?, 'alice', 'configure table', " +
                        "schema_version + 1 FROM meta WHERE id = 1",
                    listOf(now),
                ),
                HogliteStatement(
                    "INSERT INTO partition_specs(table_id, spec_id, fields_json, begin_snapshot) " +
                        "SELECT ?, 1, ?, next_snapshot FROM meta WHERE id = 1",
                    listOf(
                        table.tableId,
                        legacyJson.writeValueAsString(
                            listOf(
                                PartitionFieldDef(1L, Transform.BUCKET, 16),
                                PartitionFieldDef(3L, Transform.IDENTITY, null),
                            ),
                        ),
                    ),
                ),
                HogliteStatement(
                    "INSERT INTO sort_specs(table_id, spec_id, fields_json, begin_snapshot) " +
                        "SELECT ?, 1, ?, next_snapshot FROM meta WHERE id = 1",
                    listOf(
                        table.tableId,
                        legacyJson.writeValueAsString(
                            listOf(SortFieldDef(1L, SortDirection.ASC, NullOrder.NULLS_LAST)),
                        ),
                    ),
                ),
                HogliteStatement(
                    "INSERT INTO table_layouts(table_id, object_prefix_field_id, begin_snapshot) " +
                        "SELECT ?, 3, next_snapshot FROM meta WHERE id = 1",
                    listOf(table.tableId),
                ),
                HogliteStatement(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "SELECT next_snapshot, ?, ? FROM meta WHERE id = 1",
                    listOf(ChangeKind.TABLE_ALTERED.wire, table.tableId),
                ),
                HogliteStatement(
                    "UPDATE meta SET next_snapshot = next_snapshot + 1, " +
                        "schema_version = schema_version + 1 WHERE id = 1",
                ),
            ),
        )

        val boundsLower = byteArrayOf(0x00, 0x01, 0x7F, 0x80.toByte(), 0xFF.toByte(), 0x10, 0x20, 0x30)
        val boundsUpper = byteArrayOf(0x7F, 0x00, 0xAA.toByte(), 0xFE.toByte(), 0x01, 0x02, 0x03, 0x40)
        val teamBound = ObjectPrefix.expectedBound(ColType.LONG, 42L)
        val idempotencyKey = UUID.randomUUID()
        val fingerprint = """{"appends":[{"table":"events","count":3}]}"""
        val legacyHexFingerprint = hexFormat.formatHex(commitFingerprintDigest(fingerprint))
        val (commitSnap, firstFileId) =
            appendFiles(
                client = client,
                tenant = tenant,
                catalog = catalog,
                tableId = table.tableId,
                files =
                    (1..3).map { i ->
                        LegacyFileSpec(
                            path = "$dataPath/data/team_42/events/team_id=42/f$i.parquet",
                            recordCount = 10L,
                            fileSizeBytes = 1000L,
                            footerSize = 128L,
                            specId = 1L,
                            stats =
                                listOf(
                                    ColumnStats(1L, 10L, 1L, 0L, 256L, boundsLower, boundsUpper),
                                    ColumnStats(3L, 10L, 0L, 0L, 80L, teamBound, teamBound),
                                ),
                            partitionValues = listOf("$i", "42"),
                            splitOffsets = listOf(4L, 512L),
                        )
                    },
                idempotencyKey = idempotencyKey,
                fingerprint = legacyHexFingerprint,
            )

        // Seed DV, view, offset, upload, table creation, removal, maintenance run, and compaction claim.
        val defJson =
            wireObjectMapper().writeValueAsString(
                TableCreationDefinition(
                    namespace = "team_42",
                    name = "staged_t",
                    columns = listOf(ColumnDef("x", ColType.INT)),
                ),
            )
        client.tx(
            tenant,
            "legacy-aux-${UUID.randomUUID()}",
            null,
            listOf(
                HogliteStatement(
                    "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                        "SELECT next_snapshot, ?, 'alice', 'dv and view', schema_version + 1 FROM meta WHERE id = 1",
                    listOf(now),
                ),
                HogliteStatement(
                    "INSERT INTO dvs(data_file_id, table_id, delete_file_id, path, delete_count, " +
                        "file_size_bytes, begin_snapshot, epoch) " +
                        "SELECT ?, ?, next_file_id, ?, 2, 64, next_snapshot, 1 FROM meta WHERE id = 1",
                    listOf(firstFileId, table.tableId, "$dataPath/data/team_42/events/team_id=42/dv1.puffin"),
                ),
                HogliteStatement(
                    "INSERT INTO views(" +
                        "id, namespace_id, namespace, name, view_uuid, dialect, sql_text, created_snapshot" +
                        ") SELECT next_view_id, ?, 'team_42', 'events_v', ?, 'trino', " +
                        "'SELECT * FROM events', next_snapshot FROM meta WHERE id = 1",
                    listOf(nsId, UUID.randomUUID().toString()),
                ),
                HogliteStatement(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "SELECT next_snapshot, ?, ? FROM meta WHERE id = 1",
                    listOf(ChangeKind.TABLE_DELETED_FROM.wire, table.tableId),
                ),
                HogliteStatement(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "SELECT next_snapshot, ?, next_view_id FROM meta WHERE id = 1",
                    listOf(ChangeKind.VIEW_CREATED.wire),
                ),
                HogliteStatement(
                    "UPDATE meta SET next_snapshot = next_snapshot + 1, next_file_id = next_file_id + 1, " +
                        "next_view_id = next_view_id + 1, schema_version = schema_version + 1 WHERE id = 1",
                ),
                HogliteStatement(
                    "INSERT INTO offsets(consumer_id, table_uuid, committed_snapshot, updated_at) " +
                        "VALUES ('consumer-1', ?, ?, ?)",
                    listOf(table.tableUuid.toString(), commitSnap, now),
                ),
                HogliteStatement(
                    "INSERT INTO uploads(upload_id, owner, prefix, file_kind, path, state, claimed_at, expires_at) " +
                        "VALUES (?, ?, ?, 'data', ?, 'active', ?, ?)",
                    listOf(
                        UUID.randomUUID().toString(),
                        UUID.randomUUID().toString(),
                        "$dataPath/data/team_42/events",
                        "$dataPath/data/team_42/events/pending.parquet",
                        now,
                        later,
                    ),
                ),
                HogliteStatement(
                    "INSERT INTO table_creations(operation, namespace_id, definition_json, table_uuid, " +
                        "write_path, state, expires_at, created_at) " +
                        "VALUES (?, ?, ?, ?, ?, 'prepared', ?, ?)",
                    listOf(
                        UUID.randomUUID().toString(),
                        nsId,
                        defJson,
                        UUID.randomUUID().toString(),
                        "$dataPath/data/team_42/staged_t",
                        later,
                        now,
                    ),
                ),
                HogliteStatement(
                    "INSERT INTO removals(path, file_kind, reason, queued_snapshot, queued_at) " +
                        "VALUES (?, 'data', 'snapshot_expiry', ?, ?)",
                    listOf("$dataPath/data/team_42/events/old.parquet", commitSnap, now),
                ),
                HogliteStatement(
                    "INSERT INTO maintenance_runs(task, run_trigger, started_at, finished_at, status, result_json) " +
                        "VALUES ('cleanup', 'loop', ?, ?, 'ok', '{}')",
                    listOf(now, now),
                ),
                HogliteStatement(
                    "INSERT INTO compaction_claims(" +
                        "table_id, group_key, input_file_ids_json, claimant, claimed_at, expires_at" +
                        ") VALUES (?, 'gk-1', '[1,2]', ?, ?, ?)",
                    listOf(table.tableId, UUID.randomUUID().toString(), now, later),
                ),
            ),
        )
        return SeededRichTenant(
            tableId = table.tableId,
            tableUuid = table.tableUuid,
            namespaceId = nsId,
            firstFileId = firstFileId,
            commitSnapshotId = commitSnap,
            idempotencyKey = idempotencyKey,
            fingerprint = fingerprint,
        )
    }
}
