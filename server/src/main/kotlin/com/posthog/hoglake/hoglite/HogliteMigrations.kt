package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortFieldDef
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.Base64
import java.util.UUID

/** Current schema state of a Hoglite tenant inspected via `sqlite_master` and `hog_schema_migrations`. */
internal sealed interface TenantSchemaState {
    /** Neither `hog_catalog` nor legacy `meta` exists. */
    data object Unbootstrapped : TenantSchemaState

    /** Legacy 22-table schema (`meta` present, `hog_schema_migrations` absent or below [HogliteMigrations.LATEST_VERSION]). */
    data object Legacy : TenantSchemaState

    /** Converged `hog_*` schema at [version] == [HogliteMigrations.LATEST_VERSION]. */
    data class Current(val version: Long) : TenantSchemaState

    /** Tenant has a newer schema version than this server understands (fail closed). */
    data class UnsupportedFutureVersion(val version: Long) : TenantSchemaState
}

/** Result of [HogliteMigrations.ensureMigrated]. */
internal enum class MigrationOutcome {
    /** Tenant was already at [HogliteMigrations.LATEST_VERSION]. */
    ALREADY_CURRENT,

    /** Legacy tenant was migrated in-place to [HogliteMigrations.LATEST_VERSION] and legacy tables were dropped. */
    MIGRATED_FROM_LEGACY,
}

/**
 * Versioned, idempotent, resumable SQLite tenant schema migration engine for
 * Hoglite catalogs.
 *
 * - Fresh tenants bootstrap directly to [LATEST_VERSION] via [bootstrapStatements]
 *   in a single atomic `/tx`.
 * - Legacy 22-table tenants (`HogliteSchema.DDL`) migrate in-place into the
 *   converged `hog_*` schema (`HogliteConvergedSchema.DDL`) via [ensureMigrated]:
 *   1. Creates all `hog_*` tables/indexes idempotently.
 *   2. Copies all rows in topological parent-before-child order using SQLite
 *      in-place `ON CONFLICT DO UPDATE` upserts (never `INSERT OR REPLACE` on
 *      FK parents, which would cascade deletes under `PRAGMA foreign_keys = ON`),
 *      paging large tables (`files`, `dvs`, `removals`, `maintenance_runs`,
 *      `snapshots`, `changes`) so wide/large tenants never exceed `/tx` time
 *      or body-size limits.
 *   3. De-normalizes JSON columns (`files.stats_json` -> `hog_file_column_stats`,
 *      `files.partition_values_json` -> `hog_file_partition_value`,
 *      `partition_specs.fields_json` -> `hog_partition_field`,
 *      `sort_specs.fields_json` -> `hog_sort_field`) and joins `table_totals` +
 *      `tables.next_row_id` -> `hog_table_stats` and `receipts` + `receipt_ended`
 *      -> `hog_commit_receipt`.
 *   4. Verifies exact counter and row-count parity inside one atomic finalization
 *      `/tx` that records `version = 1` in `hog_schema_migrations` and drops all
 *      legacy tables in child-before-parent order. If a concurrent legacy write
 *      landed during the copy, retries with delta sync and orphan pruning.
 */
internal object HogliteMigrations {
    private val log = KotlinLogging.logger {}
    private val json: ObjectMapper = jacksonObjectMapper()

    private val columnStatsListType = object : TypeReference<List<ColumnStats>>() {}
    private val nullableStringListType = object : TypeReference<List<String?>>() {}
    private val partitionFieldListType = object : TypeReference<List<PartitionFieldDef>>() {}
    private val sortFieldListType = object : TypeReference<List<SortFieldDef>>() {}

    const val LATEST_VERSION: Long = 1L
    const val DEFAULT_PAGE_SIZE: Int = 200
    private const val MAX_STAT_ROWS_PER_TX: Int = 400
    private const val MAX_CONCURRENT_SYNC_ATTEMPTS: Int = 5
    private const val CID: Long = HogliteConvergedSchema.CATALOG_ID

    private class ConcurrentLegacyWriteException(message: String) : RuntimeException(message)

    private class AlreadyMigratedByPeerException : RuntimeException("already migrated by peer")

    /**
     * Build the single-transaction statement list that bootstraps a brand-new
     * tenant directly onto the converged `hog_*` schema at [LATEST_VERSION].
     */
    fun bootstrapTx(
        catalogName: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): Pair<HogliteTx, Int> {
        val tx = HogliteTx()
        tx.expectZero(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('hog_catalog', 'meta')",
        ) {
            HoglakeException.AlreadyExists("catalog '$catalogName' already exists")
        }
        tx.expectOne(HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL) {
            HoglakeException.BackendUnavailable(
                "hoglite tenant connection does not enforce PRAGMA foreign_keys; refusing to bootstrap '$catalogName'",
            )
        }
        for (ddl in HogliteConvergedSchema.DDL) {
            tx.add(ddl)
        }
        tx.add(
            "INSERT INTO hog_catalog(" +
                "catalog_id, name, data_path, last_snapshot_id, schema_version, " +
                "next_table_id, next_file_id, next_namespace_id, consumer_floor, " +
                "earliest_snapshot_id, next_view_id, created_at, dropping" +
                ") VALUES (1, ?, ?, 0, 0, 1, 1, 1, 1, 0, 1, ${HogliteSchema.NOW_SQL}, 0)",
            catalogName,
            dataPath,
        )
        tx.add(
            "INSERT INTO hog_snapshot(" +
                "catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message" +
                ") VALUES (1, 0, ${HogliteSchema.NOW_SQL}, 0, ?, ?)",
            author,
            message,
        )
        tx.add(
            "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                "VALUES (?, 'converged_hog_schema', ${HogliteSchema.NOW_SQL})",
            LATEST_VERSION,
        )
        val readback =
            tx.add(
                "SELECT catalog_id, name, data_path, last_snapshot_id, schema_version, " +
                    "earliest_snapshot_time, snapshot_retention_seconds, consumer_floor, earliest_snapshot_id " +
                    "FROM hog_catalog WHERE catalog_id = 1",
            )
        return tx to readback
    }

    /** Inspect the current schema state of [tenant]. */
    fun inspectState(
        client: HogliteClient,
        tenant: String,
    ): TenantSchemaState {
        val tables =
            client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' " +
                    "AND name IN ('hog_schema_migrations', 'hog_catalog', 'meta')",
            ).rows.map { it[0].asString() }.toSet()

        if ("hog_schema_migrations" in tables) {
            val maxVersion =
                client.query(tenant, "SELECT COALESCE(MAX(version), 0) FROM hog_schema_migrations")
                    .firstRow()!![0].asLong()
            if (maxVersion > LATEST_VERSION) {
                return TenantSchemaState.UnsupportedFutureVersion(maxVersion)
            }
            if (maxVersion == LATEST_VERSION) {
                return TenantSchemaState.Current(maxVersion)
            }
        }
        if ("meta" in tables) {
            return TenantSchemaState.Legacy
        }
        return TenantSchemaState.Unbootstrapped
    }

    /**
     * Ensure [tenant] is at [LATEST_VERSION], migrating it in-place from the
     * legacy 22-table schema if needed. Safe to retry after any interruption
     * and safe under concurrent calls from multiple replicas.
     */
    fun ensureMigrated(
        client: HogliteClient,
        tenant: String,
        pageSize: Int = DEFAULT_PAGE_SIZE,
    ): MigrationOutcome {
        require(pageSize > 0) { "pageSize must be positive" }
        return when (val state = inspectState(client, tenant)) {
            is TenantSchemaState.Current -> MigrationOutcome.ALREADY_CURRENT
            is TenantSchemaState.Unbootstrapped ->
                throw HoglakeException.NotFound("tenant '$tenant' is not bootstrapped")
            is TenantSchemaState.UnsupportedFutureVersion ->
                throw HoglakeException.BackendUnavailable(
                    "tenant '$tenant' has schema version ${state.version}, " +
                        "newer than supported version $LATEST_VERSION",
                )
            is TenantSchemaState.Legacy -> {
                migrateLegacyToV1(client, tenant, pageSize)
                MigrationOutcome.MIGRATED_FROM_LEGACY
            }
        }
    }

    /**
     * Execute the legacy-to-V1 migration for [tenant].
     *
     * Exposed `internal` so tests can simulate interrupted runs (calling
     * [ensureConvergedDdl] + partial copies before calling [ensureMigrated]).
     */
    internal fun migrateLegacyToV1(
        client: HogliteClient,
        tenant: String,
        pageSize: Int = DEFAULT_PAGE_SIZE,
    ) {
        ensureConvergedDdl(client, tenant)

        val legacyTables = existingLegacyTables(client, tenant)
        if ("meta" !in legacyTables) {
            // A concurrent replica already finished and dropped the legacy tables.
            val after = inspectState(client, tenant)
            if (after is TenantSchemaState.Current) return
            throw HoglakeException.BackendUnavailable("tenant '$tenant' lost legacy meta table during migration")
        }

        val colsByTable = legacyTables.associateWith { tableColumns(client, tenant, it) }

        for (attempt in 1..MAX_CONCURRENT_SYNC_ATTEMPTS) {
            if (attempt > 1) {
                if (inspectState(client, tenant) is TenantSchemaState.Current) return
                pruneOrphanedConvergedRows(client, tenant, legacyTables)
            }

            copyCatalog(client, tenant, colsByTable)
            copySnapshots(client, tenant, legacyTables, pageSize)
            copyChanges(client, tenant, legacyTables, pageSize)
            copyNamespaces(client, tenant, legacyTables, colsByTable)
            copyTablesAndStats(client, tenant, legacyTables, colsByTable)
            copyTableVersions(client, tenant, legacyTables)
            copyColumns(client, tenant, legacyTables)
            copyPartitionSpecs(client, tenant, legacyTables)
            copySortSpecs(client, tenant, legacyTables)
            copyTableLayouts(client, tenant, legacyTables)
            copyFilesAndNormalizedChildren(client, tenant, legacyTables, colsByTable, pageSize)
            copyDeleteFiles(client, tenant, legacyTables, pageSize)
            copyViews(client, tenant, legacyTables)
            copyOffsets(client, tenant, legacyTables)
            copyRemovals(client, tenant, legacyTables, colsByTable, pageSize)
            copyMaintenanceRuns(client, tenant, legacyTables, pageSize)
            copyTableCreations(client, tenant, legacyTables)
            copyCommitReceipts(client, tenant, legacyTables)
            copyUploads(client, tenant, legacyTables)
            copyCompactionClaims(client, tenant, legacyTables)

            try {
                finalizeMigrationToV1(client, tenant, legacyTables, colsByTable)
                log.info { "migrated hoglite tenant '$tenant' to converged schema v$LATEST_VERSION (attempt $attempt)" }
                return
            } catch (_: AlreadyMigratedByPeerException) {
                log.info { "hoglite tenant '$tenant' was already migrated to v$LATEST_VERSION by another replica" }
                return
            } catch (e: ConcurrentLegacyWriteException) {
                log.warn {
                    "hoglite tenant '$tenant' changed during migration attempt " +
                        "$attempt/$MAX_CONCURRENT_SYNC_ATTEMPTS: ${e.message}"
                }
                if (attempt == MAX_CONCURRENT_SYNC_ATTEMPTS) {
                    throw HoglakeException.BackendUnavailable(
                        "migration of tenant '$tenant' could not finalize after $MAX_CONCURRENT_SYNC_ATTEMPTS " +
                            "attempts due to concurrent legacy writes: ${e.message}",
                    )
                }
            }
        }
    }

    /** Phase A: create all `hog_*` tables and indexes idempotently in one `/tx`. */
    internal fun ensureConvergedDdl(
        client: HogliteClient,
        tenant: String,
    ) {
        val tx = HogliteTx()
        tx.expectOne(HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL) {
            HoglakeException.BackendUnavailable(
                "hoglite tenant '$tenant' does not enforce PRAGMA foreign_keys; refusing to migrate",
            )
        }
        for (ddl in HogliteConvergedSchema.DDL) {
            tx.add(ddl)
        }
        runMigrationTx(client, tenant, "mig-v1-ddl", tx)
    }

    private fun existingLegacyTables(
        client: HogliteClient,
        tenant: String,
    ): Set<String> {
        val placeholders = HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER.joinToString(",") { "?" }
        return client.query(
            tenant,
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ($placeholders)",
            HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER,
        ).rows.map { it[0].asString() }.toSet()
    }

    private fun tableColumns(
        client: HogliteClient,
        tenant: String,
        table: String,
    ): Set<String> =
        client.query(tenant, "SELECT name FROM pragma_table_info('$table')")
            .rows
            .map { it[0].asString() }
            .toSet()

    private fun copyCatalog(
        client: HogliteClient,
        tenant: String,
        colsByTable: Map<String, Set<String>>,
    ) {
        val metaCols = colsByTable["meta"] ?: emptySet()
        val earliestTimeExpr = if ("earliest_snapshot_time" in metaCols) "m.earliest_snapshot_time" else "NULL"
        val nextViewExpr = if ("next_view_id" in metaCols) "m.next_view_id" else "1"
        val droppingExpr = if ("dropping" in metaCols) "m.dropping" else "0"
        val retentionExpr =
            if ("snapshot_retention_seconds" in metaCols) "m.snapshot_retention_seconds" else "NULL"
        val consumerFloorExpr = if ("consumer_floor" in metaCols) "m.consumer_floor" else "1"
        val earliestSnapExpr = if ("earliest_snapshot_id" in metaCols) "m.earliest_snapshot_id" else "0"
        val createdAtExpr =
            if ("snapshots" in colsByTable) {
                "COALESCE((SELECT MIN(ts) FROM snapshots), ${HogliteSchema.NOW_SQL})"
            } else {
                HogliteSchema.NOW_SQL
            }

        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_catalog(
                   catalog_id, name, data_path, last_snapshot_id, schema_version,
                   next_table_id, next_file_id, next_namespace_id,
                   snapshot_retention_seconds, consumer_floor, earliest_snapshot_id,
                   earliest_snapshot_time, next_view_id, created_at, dropping
               )
               SELECT 1, m.name, m.data_path, m.next_snapshot - 1, m.schema_version,
                      m.next_table_id, m.next_file_id, m.next_namespace_id,
                      $retentionExpr, $consumerFloorExpr, $earliestSnapExpr,
                      $earliestTimeExpr, $nextViewExpr, $createdAtExpr, $droppingExpr
                 FROM meta m WHERE m.id = 1
               ON CONFLICT(catalog_id) DO UPDATE SET
                   name = excluded.name,
                   data_path = excluded.data_path,
                   last_snapshot_id = excluded.last_snapshot_id,
                   schema_version = excluded.schema_version,
                   next_table_id = excluded.next_table_id,
                   next_file_id = excluded.next_file_id,
                   next_namespace_id = excluded.next_namespace_id,
                   snapshot_retention_seconds = excluded.snapshot_retention_seconds,
                   consumer_floor = excluded.consumer_floor,
                   earliest_snapshot_id = excluded.earliest_snapshot_id,
                   earliest_snapshot_time = excluded.earliest_snapshot_time,
                   next_view_id = excluded.next_view_id,
                   dropping = excluded.dropping""",
        )
        runMigrationTx(client, tenant, "mig-v1-catalog", tx)
    }

    private fun copySnapshots(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("snapshots" !in legacyTables) return
        var cursor = Long.MIN_VALUE
        while (true) {
            val rows =
                client.query(
                    tenant,
                    "SELECT id, ts, schema_version, author, message FROM snapshots " +
                        "WHERE id > ? ORDER BY id LIMIT ?",
                    listOf(cursor, pageSize.toLong()),
                ).rows
            if (rows.isEmpty()) break
            val tx = HogliteTx()
            for (r in rows) {
                tx.add(
                    "INSERT INTO hog_snapshot(" +
                        "catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message" +
                        ") VALUES (?, ?, ?, ?, ?, ?) " +
                        "ON CONFLICT(catalog_id, snapshot_id) DO UPDATE SET " +
                        "snapshot_time = excluded.snapshot_time, " +
                        "schema_version = excluded.schema_version, " +
                        "author = excluded.author, " +
                        "commit_message = excluded.commit_message",
                    CID,
                    r[0].asLong(),
                    r[1].asString(),
                    r[2].asLong(),
                    r[3] as? String,
                    r[4] as? String,
                )
            }
            runMigrationTx(client, tenant, "mig-v1-snapshots", tx)
            cursor = rows.last()[0].asLong()
            if (rows.size < pageSize) break
        }
    }

    /**
     * `changes` has no primary key, so copying per distinct `snapshot_id` page
     * replaces each page's `[minSnap, maxSnap]` range atomically — 100%
     * idempotent across interrupted retries.
     */
    private fun copyChanges(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("changes" !in legacyTables) return
        var snapCursor = Long.MIN_VALUE
        while (true) {
            val snapIds =
                client.query(
                    tenant,
                    "SELECT DISTINCT snapshot_id FROM changes WHERE snapshot_id > ? ORDER BY snapshot_id LIMIT ?",
                    listOf(snapCursor, pageSize.toLong()),
                ).rows.map { it[0].asLong() }
            if (snapIds.isEmpty()) break
            val minSnap = snapIds.first()
            val maxSnap = snapIds.last()
            val tx = HogliteTx()
            tx.add(
                "DELETE FROM hog_snapshot_change WHERE catalog_id = ? AND snapshot_id BETWEEN ? AND ?",
                CID,
                minSnap,
                maxSnap,
            )
            tx.add(
                "INSERT INTO hog_snapshot_change(catalog_id, snapshot_id, kind, object_id) " +
                    "SELECT ?, snapshot_id, kind, object_id FROM changes " +
                    "WHERE snapshot_id BETWEEN ? AND ?",
                CID,
                minSnap,
                maxSnap,
            )
            runMigrationTx(client, tenant, "mig-v1-changes", tx)
            snapCursor = maxSnap
            if (snapIds.size < pageSize) break
        }
    }

    private fun copyNamespaces(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
    ) {
        if ("namespaces" !in legacyTables) return
        val nsCols = colsByTable["namespaces"] ?: emptySet()
        val fieldExpr = if ("contained_field" in nsCols) "n.contained_field" else "NULL"
        val valueExpr = if ("contained_value" in nsCols) "n.contained_value" else "NULL"
        val orgExpr = if ("contained_org" in nsCols) "n.contained_org" else "NULL"
        val createdAtExpr =
            if ("snapshots" in legacyTables) {
                "COALESCE((SELECT ts FROM snapshots s WHERE s.id = n.created_snapshot), ${HogliteSchema.NOW_SQL})"
            } else {
                HogliteSchema.NOW_SQL
            }
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_namespace(
                   catalog_id, namespace_id, name, dropped, created_at,
                   contained_field, contained_value, contained_org
               )
               SELECT 1, n.id, n.name,
                      CASE WHEN n.dropped_snapshot IS NOT NULL THEN 1 ELSE 0 END,
                      $createdAtExpr,
                      $fieldExpr, $valueExpr, $orgExpr
                 FROM namespaces n WHERE 1 = 1
               ON CONFLICT(catalog_id, namespace_id) DO UPDATE SET
                   name = excluded.name,
                   dropped = excluded.dropped,
                   contained_field = excluded.contained_field,
                   contained_value = excluded.contained_value,
                   contained_org = excluded.contained_org""",
        )
        runMigrationTx(client, tenant, "mig-v1-namespaces", tx)
    }

    private fun copyTablesAndStats(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
    ) {
        if ("tables" !in legacyTables) return
        val tCols = colsByTable["tables"] ?: emptySet()
        val replacedExpr = if ("replaced_table_id" in tCols) "t.replaced_table_id" else "NULL"
        val retireExpr = if ("retirement_eligible_at" in tCols) "t.retirement_eligible_at" else "NULL"
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_table(
                   catalog_id, table_id, table_uuid, created_snapshot, dropped_snapshot,
                   next_field_id, replaced_table_id, retirement_eligible_at
               )
               SELECT 1, t.id, t.table_uuid, t.created_snapshot, t.dropped_snapshot,
                      t.next_field_id, $replacedExpr, $retireExpr
                 FROM tables t WHERE 1 = 1
               ON CONFLICT(catalog_id, table_id) DO UPDATE SET
                   dropped_snapshot = excluded.dropped_snapshot,
                   next_field_id = excluded.next_field_id,
                   replaced_table_id = excluded.replaced_table_id,
                   retirement_eligible_at = excluded.retirement_eligible_at""",
        )
        if ("table_totals" in legacyTables) {
            tx.add(
                """INSERT INTO hog_table_stats(catalog_id, table_id, record_count, file_size_bytes, next_row_id)
                   SELECT 1, t.id,
                          COALESCE(tt.record_count, 0),
                          COALESCE(tt.file_size_bytes, 0),
                          t.next_row_id
                     FROM tables t
                     LEFT JOIN table_totals tt ON tt.table_id = t.id
                    WHERE 1 = 1
                   ON CONFLICT(catalog_id, table_id) DO UPDATE SET
                       record_count = excluded.record_count,
                       file_size_bytes = excluded.file_size_bytes,
                       next_row_id = excluded.next_row_id""",
            )
        } else {
            tx.add(
                """INSERT INTO hog_table_stats(catalog_id, table_id, record_count, file_size_bytes, next_row_id)
                   SELECT 1, t.id, 0, 0, t.next_row_id FROM tables t WHERE 1 = 1
                   ON CONFLICT(catalog_id, table_id) DO UPDATE SET
                       next_row_id = excluded.next_row_id""",
            )
        }
        runMigrationTx(client, tenant, "mig-v1-tables", tx)
    }

    private fun copyTableVersions(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("table_versions" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_table_version(
                   catalog_id, table_id, begin_snapshot, end_snapshot,
                   namespace_id, name, comment, properties
               )
               SELECT 1, table_id, begin_snapshot, end_snapshot,
                      namespace_id, name, comment, properties_json
                 FROM table_versions WHERE 1 = 1
               ON CONFLICT(catalog_id, table_id, begin_snapshot) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot,
                   namespace_id = excluded.namespace_id,
                   name = excluded.name,
                   comment = excluded.comment,
                   properties = excluded.properties""",
        )
        runMigrationTx(client, tenant, "mig-v1-table-versions", tx)
    }

    private fun copyColumns(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("columns" !in legacyTables) return
        val tx = HogliteTx()
        // End-snapshot already-copied rows that were ended in legacy before inserting new live rows
        // so hog_column_live_ordinal cannot collide mid-retry.
        tx.add(
            """UPDATE hog_column SET end_snapshot = (
                   SELECT c.end_snapshot FROM columns c
                    WHERE c.table_id = hog_column.table_id
                      AND c.field_id = hog_column.field_id
                      AND c.begin_snapshot = hog_column.begin_snapshot
               )
               WHERE catalog_id = 1 AND end_snapshot IS NULL
                 AND EXISTS (
                     SELECT 1 FROM columns c
                      WHERE c.table_id = hog_column.table_id
                        AND c.field_id = hog_column.field_id
                        AND c.begin_snapshot = hog_column.begin_snapshot
                        AND c.end_snapshot IS NOT NULL
                 )""",
        )
        tx.add(
            """INSERT INTO hog_column(
                   catalog_id, table_id, field_id, begin_snapshot, end_snapshot,
                   name, col_type, type_params, nullable, ordinal, parent_field_id, comment
               )
               SELECT 1, table_id, field_id, begin_snapshot, end_snapshot,
                      name, type, type_params_json, nullable, ordinal, parent_field_id, comment
                 FROM columns WHERE 1 = 1
               ON CONFLICT(catalog_id, table_id, field_id, begin_snapshot) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot,
                   name = excluded.name,
                   col_type = excluded.col_type,
                   type_params = excluded.type_params,
                   nullable = excluded.nullable,
                   ordinal = excluded.ordinal,
                   parent_field_id = excluded.parent_field_id,
                   comment = excluded.comment""",
        )
        runMigrationTx(client, tenant, "mig-v1-columns", tx)
    }

    private fun copyPartitionSpecs(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("partition_specs" !in legacyTables) return
        val rows =
            client.query(
                tenant,
                "SELECT table_id, spec_id, fields_json, begin_snapshot, end_snapshot " +
                    "FROM partition_specs ORDER BY table_id, spec_id",
            ).rows
        if (rows.isEmpty()) return
        val tx = HogliteTx()
        for (r in rows) {
            val tableId = r[0].asLong()
            val specId = r[1].asLong()
            val fields = json.readValue(r[2].asString(), partitionFieldListType)
            val beginSnap = r[3].asLong()
            val endSnap = r[4].asLongOrNull()
            tx.add(
                "INSERT INTO hog_partition_spec(catalog_id, table_id, spec_id, begin_snapshot, end_snapshot) " +
                    "VALUES (?, ?, ?, ?, ?) " +
                    "ON CONFLICT(catalog_id, table_id, spec_id) DO UPDATE SET end_snapshot = excluded.end_snapshot",
                CID,
                tableId,
                specId,
                beginSnap,
                endSnap,
            )
            fields.forEachIndexed { idx, f ->
                tx.add(
                    "INSERT INTO hog_partition_field(" +
                        "catalog_id, table_id, spec_id, key_index, source_field_id, transform, transform_param" +
                        ") VALUES (?, ?, ?, ?, ?, ?, ?) " +
                        "ON CONFLICT(catalog_id, table_id, spec_id, key_index) DO NOTHING",
                    CID,
                    tableId,
                    specId,
                    idx.toLong(),
                    f.sourceFieldId,
                    f.transform.wire,
                    f.transformParam?.toLong(),
                )
            }
        }
        runMigrationTx(client, tenant, "mig-v1-partition-specs", tx)
    }

    private fun copySortSpecs(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("sort_specs" !in legacyTables) return
        val rows =
            client.query(
                tenant,
                "SELECT table_id, spec_id, fields_json, begin_snapshot, end_snapshot " +
                    "FROM sort_specs ORDER BY table_id, spec_id",
            ).rows
        if (rows.isEmpty()) return
        val tx = HogliteTx()
        for (r in rows) {
            val tableId = r[0].asLong()
            val sortId = r[1].asLong()
            val fields = json.readValue(r[2].asString(), sortFieldListType)
            val beginSnap = r[3].asLong()
            val endSnap = r[4].asLongOrNull()
            tx.add(
                "INSERT INTO hog_sort_spec(catalog_id, table_id, sort_id, begin_snapshot, end_snapshot) " +
                    "VALUES (?, ?, ?, ?, ?) " +
                    "ON CONFLICT(catalog_id, table_id, sort_id) DO UPDATE SET end_snapshot = excluded.end_snapshot",
                CID,
                tableId,
                sortId,
                beginSnap,
                endSnap,
            )
            fields.forEachIndexed { idx, f ->
                tx.add(
                    "INSERT INTO hog_sort_field(" +
                        "catalog_id, table_id, sort_id, key_index, source_field_id, direction, null_order" +
                        ") VALUES (?, ?, ?, ?, ?, ?, ?) " +
                        "ON CONFLICT(catalog_id, table_id, sort_id, key_index) DO NOTHING",
                    CID,
                    tableId,
                    sortId,
                    idx.toLong(),
                    f.sourceFieldId,
                    f.direction.wire,
                    f.nullOrder.wire,
                )
            }
        }
        runMigrationTx(client, tenant, "mig-v1-sort-specs", tx)
    }

    private fun copyTableLayouts(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("table_layouts" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_table_layout(
                   catalog_id, table_id, begin_snapshot, end_snapshot, object_prefix_field_id
               )
               SELECT 1, table_id, begin_snapshot, end_snapshot, object_prefix_field_id
                 FROM table_layouts WHERE 1 = 1
               ON CONFLICT(catalog_id, table_id, begin_snapshot) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot,
                   object_prefix_field_id = excluded.object_prefix_field_id""",
        )
        runMigrationTx(client, tenant, "mig-v1-table-layouts", tx)
    }

    /**
     * Paged copy of `files` -> `hog_data_file` plus normalized
     * `hog_file_column_stats` and `hog_file_partition_value` child tables.
     */
    internal fun copyFilesAndNormalizedChildren(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
        pageSize: Int,
        maxPages: Int = Int.MAX_VALUE,
    ) {
        if ("files" !in legacyTables) return
        val fCols = colsByTable["files"] ?: emptySet()
        val missingExpr = if ("missing_field_ids" in fCols) "missing_field_ids" else "0"
        val quarantinedExpr = if ("prefix_quarantined" in fCols) "prefix_quarantined" else "0"
        val splitOffsetsExpr = if ("split_offsets_json" in fCols) "split_offsets_json" else "NULL"

        var cursor = Long.MIN_VALUE
        var pagesCopied = 0
        while (pagesCopied < maxPages) {
            val rows =
                client.query(
                    tenant,
                    "SELECT id, table_id, begin_snapshot, end_snapshot, record_count, file_size_bytes, " +
                        "footer_size, row_id_start, spec_id, explicit_row_ids, $missingExpr, $quarantinedExpr, " +
                        "file_format, stats_state, path, $splitOffsetsExpr, partition_values_json, stats_json " +
                        "FROM files WHERE id > ? ORDER BY id LIMIT ?",
                    listOf(cursor, pageSize.toLong()),
                ).rows
            if (rows.isEmpty()) break

            val fileTx = HogliteTx()
            val pendingStatRows = mutableListOf<Pair<Long, ColumnStats>>()
            val pendingPartRows = mutableListOf<Triple<Long, Long, String?>>()

            for (r in rows) {
                val fileId = r[0].asLong()
                fileTx.add(
                    """INSERT INTO hog_data_file(
                           catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot,
                           record_count, file_size_bytes, footer_size, row_id_start, spec_id,
                           explicit_row_ids, missing_field_ids, prefix_quarantined,
                           file_format, stats_state, path, split_offsets
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(catalog_id, data_file_id) DO UPDATE SET
                           end_snapshot = excluded.end_snapshot,
                           footer_size = excluded.footer_size,
                           missing_field_ids = excluded.missing_field_ids,
                           prefix_quarantined = excluded.prefix_quarantined,
                           stats_state = excluded.stats_state,
                           split_offsets = excluded.split_offsets""",
                    CID,
                    fileId,
                    r[1].asLong(),
                    r[2].asLong(),
                    r[3].asLongOrNull(),
                    r[4].asLong(),
                    r[5].asLong(),
                    r[6].asLongOrNull(),
                    r[7].asLong(),
                    r[8].asLongOrNull(),
                    r[9].asLong(),
                    r[10].asLong(),
                    r[11].asLong(),
                    r[12].asString(),
                    r[13].asString(),
                    r[14].asString(),
                    r[15] as? String,
                )

                val partJson = r[16] as? String
                if (!partJson.isNullOrBlank()) {
                    val values = json.readValue(partJson, nullableStringListType)
                    values.forEachIndexed { idx, value ->
                        pendingPartRows += Triple(fileId, idx.toLong(), value)
                    }
                }

                val statsJson = r[17] as? String
                if (!statsJson.isNullOrBlank()) {
                    val stats = json.readValue(statsJson, columnStatsListType)
                    for (cs in stats) {
                        pendingStatRows += fileId to cs
                    }
                }
            }

            runMigrationTx(client, tenant, "mig-v1-files", fileTx)

            for (chunk in pendingPartRows.chunked(MAX_STAT_ROWS_PER_TX)) {
                val partTx = HogliteTx()
                for ((fileId, keyIndex, value) in chunk) {
                    partTx.add(
                        "INSERT INTO hog_file_partition_value(catalog_id, data_file_id, key_index, value) " +
                            "VALUES (?, ?, ?, ?) " +
                            "ON CONFLICT(catalog_id, data_file_id, key_index) DO UPDATE SET value = excluded.value",
                        CID,
                        fileId,
                        keyIndex,
                        value,
                    )
                }
                runMigrationTx(client, tenant, "mig-v1-file-parts", partTx)
            }

            for (chunk in pendingStatRows.chunked(MAX_STAT_ROWS_PER_TX)) {
                val statsTx = HogliteTx()
                for ((fileId, cs) in chunk) {
                    statsTx.add(
                        """INSERT INTO hog_file_column_stats(
                               catalog_id, data_file_id, field_id, value_count, null_count,
                               nan_count, size_bytes, lower_bound, upper_bound
                           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                           ON CONFLICT(catalog_id, data_file_id, field_id) DO UPDATE SET
                               value_count = excluded.value_count,
                               null_count = excluded.null_count,
                               nan_count = excluded.nan_count,
                               size_bytes = excluded.size_bytes,
                               lower_bound = excluded.lower_bound,
                               upper_bound = excluded.upper_bound""",
                        CID,
                        fileId,
                        cs.fieldId,
                        cs.valueCount,
                        cs.nullCount,
                        cs.nanCount,
                        cs.sizeBytes,
                        cs.lowerBound?.let { Base64.getEncoder().encodeToString(it) },
                        cs.upperBound?.let { Base64.getEncoder().encodeToString(it) },
                    )
                }
                runMigrationTx(client, tenant, "mig-v1-file-stats", statsTx)
            }

            cursor = rows.last()[0].asLong()
            pagesCopied++
            if (rows.size < pageSize) break
        }
    }

    private fun copyDeleteFiles(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("dvs" !in legacyTables) return
        // End-snapshot any already-migrated DV rows that became ended in legacy before inserting new live rows
        // so hog_delete_file_one_live_per_data_file cannot collide mid-retry.
        val endTx = HogliteTx()
        endTx.add(
            """UPDATE hog_delete_file SET end_snapshot = (
                   SELECT d.end_snapshot FROM dvs d WHERE d.delete_file_id = hog_delete_file.delete_file_id
               )
               WHERE catalog_id = 1 AND end_snapshot IS NULL
                 AND EXISTS (
                     SELECT 1 FROM dvs d
                      WHERE d.delete_file_id = hog_delete_file.delete_file_id
                        AND d.end_snapshot IS NOT NULL
                 )""",
        )
        runMigrationTx(client, tenant, "mig-v1-dvs-end", endTx)

        var cursor = Long.MIN_VALUE
        while (true) {
            val rows =
                client.query(
                    tenant,
                    "SELECT delete_file_id, table_id, data_file_id, begin_snapshot, end_snapshot, " +
                        "path, delete_count, file_size_bytes FROM dvs " +
                        "WHERE delete_file_id > ? ORDER BY delete_file_id LIMIT ?",
                    listOf(cursor, pageSize.toLong()),
                ).rows
            if (rows.isEmpty()) break
            val tx = HogliteTx()
            for (r in rows) {
                tx.add(
                    """INSERT INTO hog_delete_file(
                           catalog_id, delete_file_id, table_id, data_file_id,
                           begin_snapshot, end_snapshot, path, file_format,
                           delete_count, file_size_bytes
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, 'puffin-dv', ?, ?)
                       ON CONFLICT(catalog_id, delete_file_id) DO UPDATE SET
                           end_snapshot = excluded.end_snapshot""",
                    CID,
                    r[0].asLong(),
                    r[1].asLong(),
                    r[2].asLong(),
                    r[3].asLong(),
                    r[4].asLongOrNull(),
                    r[5].asString(),
                    r[6].asLong(),
                    r[7].asLong(),
                )
            }
            runMigrationTx(client, tenant, "mig-v1-dvs", tx)
            cursor = rows.last()[0].asLong()
            if (rows.size < pageSize) break
        }
    }

    private fun copyViews(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("views" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """UPDATE hog_view SET end_snapshot = (
                   SELECT v.dropped_snapshot FROM views v WHERE v.id = hog_view.view_id
               )
               WHERE catalog_id = 1 AND end_snapshot IS NULL
                 AND EXISTS (
                     SELECT 1 FROM views v WHERE v.id = hog_view.view_id AND v.dropped_snapshot IS NOT NULL
                 )""",
        )
        tx.add(
            """INSERT INTO hog_view(
                   catalog_id, view_id, view_uuid, namespace_id, name,
                   dialect, sql, begin_snapshot, end_snapshot
               )
               SELECT 1, id, view_uuid, namespace_id, name,
                      dialect, sql_text, created_snapshot, dropped_snapshot
                 FROM views WHERE 1 = 1
               ON CONFLICT(catalog_id, view_id) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot""",
        )
        runMigrationTx(client, tenant, "mig-v1-views", tx)
    }

    private fun copyOffsets(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("offsets" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_consumer_offset(
                   catalog_id, consumer_id, table_uuid, committed_snapshot, updated_at
               )
               SELECT 1, consumer_id, table_uuid, committed_snapshot, updated_at
                 FROM offsets WHERE 1 = 1
               ON CONFLICT(catalog_id, consumer_id, table_uuid) DO UPDATE SET
                   committed_snapshot = excluded.committed_snapshot,
                   updated_at = excluded.updated_at""",
        )
        runMigrationTx(client, tenant, "mig-v1-offsets", tx)
    }

    private fun copyRemovals(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
        pageSize: Int,
    ) {
        if ("removals" !in legacyTables) return
        val rCols = colsByTable["removals"] ?: emptySet()
        val schedExpr =
            if ("scheduled_at" in rCols) "COALESCE(scheduled_at, queued_at)" else "queued_at"
        val claimedAtExpr = if ("claimed_at" in rCols) "claimed_at" else "NULL"
        val claimedByExpr = if ("claimed_by" in rCols) "claimed_by" else "NULL"

        var cursor = Long.MIN_VALUE
        while (true) {
            val rows =
                client.query(
                    tenant,
                    "SELECT id, path, file_kind, reason, $schedExpr, attempts, last_attempt_at, " +
                        "drained_at, drained_outcome, $claimedAtExpr, $claimedByExpr " +
                        "FROM removals WHERE id > ? ORDER BY id LIMIT ?",
                    listOf(cursor, pageSize.toLong()),
                ).rows
            if (rows.isEmpty()) break
            val tx = HogliteTx()
            for (r in rows) {
                tx.add(
                    """INSERT INTO hog_file_removal(
                           removal_id, catalog_id, path, file_kind, reason, scheduled_at,
                           attempts, last_attempt_at, drained_at, drained_outcome, claimed_at, claimed_by
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(removal_id) DO UPDATE SET
                           attempts = excluded.attempts,
                           last_attempt_at = excluded.last_attempt_at,
                           drained_at = excluded.drained_at,
                           drained_outcome = excluded.drained_outcome,
                           claimed_at = excluded.claimed_at,
                           claimed_by = excluded.claimed_by""",
                    r[0].asLong(),
                    CID,
                    r[1].asString(),
                    r[2].asString(),
                    r[3].asString(),
                    r[4].asString(),
                    r[5].asLong(),
                    r[6] as? String,
                    r[7] as? String,
                    r[8] as? String,
                    r[9] as? String,
                    r[10] as? String,
                )
            }
            runMigrationTx(client, tenant, "mig-v1-removals", tx)
            cursor = rows.last()[0].asLong()
            if (rows.size < pageSize) break
        }
    }

    private fun copyMaintenanceRuns(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("maintenance_runs" !in legacyTables) return
        var cursor = Long.MIN_VALUE
        while (true) {
            val rows =
                client.query(
                    tenant,
                    "SELECT id, task, run_trigger, started_at, finished_at, status, error, result_json " +
                        "FROM maintenance_runs WHERE id > ? ORDER BY id LIMIT ?",
                    listOf(cursor, pageSize.toLong()),
                ).rows
            if (rows.isEmpty()) break
            val tx = HogliteTx()
            for (r in rows) {
                tx.add(
                    """INSERT INTO hog_maintenance_run(
                           run_id, catalog_id, task, run_trigger, started_at, finished_at,
                           status, error, result
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(run_id) DO NOTHING""",
                    r[0].asLong(),
                    CID,
                    r[1].asString(),
                    r[2].asString(),
                    r[3].asString(),
                    r[4].asString(),
                    r[5].asString(),
                    r[6] as? String,
                    r[7] as? String,
                )
            }
            runMigrationTx(client, tenant, "mig-v1-maint-runs", tx)
            cursor = rows.last()[0].asLong()
            if (rows.size < pageSize) break
        }
    }

    private fun copyTableCreations(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("table_creations" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_table_creation(
                   catalog_id, operation_id, namespace_id, definition, table_uuid, write_path,
                   state, expires_at, files, snapshot_id, schema_version, reason
               )
               SELECT 1, operation, namespace_id, definition_json, table_uuid, write_path,
                      state, expires_at, files_json, snapshot_id, schema_version, reason
                 FROM table_creations WHERE 1 = 1
               ON CONFLICT(catalog_id, operation_id) DO UPDATE SET
                   state = excluded.state,
                   expires_at = excluded.expires_at,
                   files = excluded.files,
                   snapshot_id = excluded.snapshot_id,
                   schema_version = excluded.schema_version,
                   reason = excluded.reason""",
        )
        runMigrationTx(client, tenant, "mig-v1-table-creations", tx)
    }

    private fun copyCommitReceipts(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("receipts" !in legacyTables) return
        val joinEnded =
            if ("receipt_ended" in legacyTables) {
                "LEFT JOIN receipt_ended re ON re.idempotency_key = r.idempotency_key"
            } else {
                ""
            }
        val endedExpr = if ("receipt_ended" in legacyTables) "re.ended_files" else "NULL"
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_commit_receipt(
                   catalog_id, idempotency_key, request, fingerprint,
                   snapshot_id, schema_version, created_at, ended_files
               )
               SELECT 1, r.idempotency_key, NULL, r.fingerprint,
                      r.snapshot_id, r.schema_version, r.created_at, $endedExpr
                 FROM receipts r $joinEnded WHERE 1 = 1
               ON CONFLICT(catalog_id, idempotency_key) DO UPDATE SET
                   ended_files = excluded.ended_files""",
        )
        runMigrationTx(client, tenant, "mig-v1-receipts", tx)
    }

    private fun copyUploads(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("uploads" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_upload(
                   catalog_id, upload_id, owner, prefix, path,
                   file_kind, state, expires_at, last_scheduled_at
               )
               SELECT 1, upload_id, owner, prefix, path,
                      file_kind, state, expires_at, scheduled_at
                 FROM uploads WHERE 1 = 1
               ON CONFLICT(catalog_id, upload_id) DO UPDATE SET
                   state = excluded.state,
                   expires_at = excluded.expires_at,
                   last_scheduled_at = excluded.last_scheduled_at""",
        )
        runMigrationTx(client, tenant, "mig-v1-uploads", tx)
    }

    private fun copyCompactionClaims(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("compaction_claims" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_compaction_claim(
                   catalog_id, table_id, group_key, input_file_ids,
                   claimant, claimed_at, expires_at
               )
               SELECT 1, table_id, group_key, input_file_ids_json,
                      claimant, claimed_at, expires_at
                 FROM compaction_claims WHERE 1 = 1
               ON CONFLICT(catalog_id, table_id, group_key) DO UPDATE SET
                   input_file_ids = excluded.input_file_ids,
                   claimant = excluded.claimant,
                   claimed_at = excluded.claimed_at,
                   expires_at = excluded.expires_at""",
        )
        runMigrationTx(client, tenant, "mig-v1-compaction-claims", tx)
    }

    /**
     * When retrying after a concurrent legacy delete (e.g. expiry or cleanup
     * purge ran on an older pod mid-migration), prune rows from `hog_*` that no
     * longer exist in the corresponding legacy table before re-copying.
     */
    private fun pruneOrphanedConvergedRows(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        val tx = HogliteTx()
        if ("dvs" in legacyTables) {
            tx.add(
                "DELETE FROM hog_delete_file WHERE catalog_id = 1 " +
                    "AND delete_file_id NOT IN (SELECT delete_file_id FROM dvs)",
            )
        }
        if ("files" in legacyTables) {
            tx.add(
                "DELETE FROM hog_data_file WHERE catalog_id = 1 " +
                    "AND data_file_id NOT IN (SELECT id FROM files)",
            )
        }
        if ("snapshots" in legacyTables) {
            tx.add(
                "DELETE FROM hog_snapshot WHERE catalog_id = 1 " +
                    "AND snapshot_id NOT IN (SELECT id FROM snapshots)",
            )
        }
        if ("offsets" in legacyTables) {
            tx.add(
                "DELETE FROM hog_consumer_offset WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM offsets o " +
                    "WHERE o.consumer_id = hog_consumer_offset.consumer_id " +
                    "AND o.table_uuid = hog_consumer_offset.table_uuid)",
            )
        }
        if ("removals" in legacyTables) {
            tx.add("DELETE FROM hog_file_removal WHERE catalog_id = 1 AND removal_id NOT IN (SELECT id FROM removals)")
        }
        if ("maintenance_runs" in legacyTables) {
            tx.add(
                "DELETE FROM hog_maintenance_run WHERE catalog_id = 1 " +
                    "AND run_id NOT IN (SELECT id FROM maintenance_runs)",
            )
        }
        if ("receipts" in legacyTables) {
            tx.add(
                "DELETE FROM hog_commit_receipt WHERE catalog_id = 1 " +
                    "AND idempotency_key NOT IN (SELECT idempotency_key FROM receipts)",
            )
        }
        if ("compaction_claims" in legacyTables) {
            tx.add(
                "DELETE FROM hog_compaction_claim WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM compaction_claims cc " +
                    "WHERE cc.table_id = hog_compaction_claim.table_id " +
                    "AND cc.group_key = hog_compaction_claim.group_key)",
            )
        }
        if (tx.size > 0) {
            runMigrationTx(client, tenant, "mig-v1-prune", tx)
        }
    }

    /**
     * Phase D: in ONE atomic transaction, verify that no legacy table changed
     * since the copy, record `version = 1` in `hog_schema_migrations`, and drop
     * all legacy tables in strict child-before-parent order.
     */
    private fun finalizeMigrationToV1(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
    ) {
        val statements = mutableListOf<HogliteStatement>()
        val guardHandlers = mutableMapOf<Int, () -> RuntimeException>()

        fun addGuard(
            sql: String,
            expected: Long,
            args: List<Any?> = emptyList(),
            onFailure: () -> RuntimeException,
        ) {
            statements += HogliteStatement(sql, args, expectScalarInt = expected)
            guardHandlers[statements.lastIndex] = onFailure
        }

        addGuard(
            "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
            expected = 0L,
            args = listOf(LATEST_VERSION),
        ) { AlreadyMigratedByPeerException() }

        // Verify catalog counters match meta verbatim.
        val metaCols = colsByTable["meta"] ?: emptySet()
        val nextViewCheck =
            if ("next_view_id" in metaCols) "AND c.next_view_id = m.next_view_id " else ""
        val earliestCheck =
            if ("earliest_snapshot_id" in metaCols) "AND c.earliest_snapshot_id = m.earliest_snapshot_id " else ""
        addGuard(
            """SELECT COUNT(*) FROM hog_catalog c JOIN meta m ON m.id = 1
                WHERE c.catalog_id = 1
                  AND c.last_snapshot_id = m.next_snapshot - 1
                  AND c.schema_version = m.schema_version
                  AND c.next_table_id = m.next_table_id
                  AND c.next_namespace_id = m.next_namespace_id
                  AND c.next_file_id = m.next_file_id
                  $nextViewCheck$earliestCheck""",
            expected = 1L,
        ) { ConcurrentLegacyWriteException("meta counters advanced during migration") }

        // Verify exact row-count parity for every legacy table present.
        val parityPairs =
            listOf(
                "snapshots" to "hog_snapshot",
                "changes" to "hog_snapshot_change",
                "namespaces" to "hog_namespace",
                "tables" to "hog_table",
                "table_versions" to "hog_table_version",
                "columns" to "hog_column",
                "partition_specs" to "hog_partition_spec",
                "sort_specs" to "hog_sort_spec",
                "table_layouts" to "hog_table_layout",
                "files" to "hog_data_file",
                "dvs" to "hog_delete_file",
                "views" to "hog_view",
                "offsets" to "hog_consumer_offset",
                "removals" to "hog_file_removal",
                "maintenance_runs" to "hog_maintenance_run",
                "table_creations" to "hog_table_creation",
                "receipts" to "hog_commit_receipt",
                "uploads" to "hog_upload",
                "compaction_claims" to "hog_compaction_claim",
            )
        for ((legacy, converged) in parityPairs) {
            if (legacy in legacyTables) {
                addGuard(
                    "SELECT CASE WHEN (SELECT COUNT(*) FROM $legacy) = " +
                        "(SELECT COUNT(*) FROM $converged WHERE catalog_id = 1) THEN 1 ELSE 0 END",
                    expected = 1L,
                ) { ConcurrentLegacyWriteException("row count mismatch between $legacy and $converged") }
            }
        }

        // Verify foreign-key enforcement is active on this connection before dropping legacy tables.
        addGuard(HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL, expected = 1L) {
            HoglakeException.BackendUnavailable(
                "hoglite tenant '$tenant' does not enforce PRAGMA foreign_keys; refusing to finalize migration",
            )
        }

        statements +=
            HogliteStatement(
                "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                    "VALUES (?, 'converged_hog_schema', ${HogliteSchema.NOW_SQL})",
                listOf(LATEST_VERSION),
            )

        // Drop all legacy tables in strict child-before-parent order inside the same atomic tx.
        for (legacy in HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER) {
            statements += HogliteStatement("DROP TABLE IF EXISTS $legacy")
        }

        try {
            client.tx(tenant, "mig-v1-finalize-${UUID.randomUUID()}", null, statements)
        } catch (g: HogliteGuardFailure) {
            throw guardHandlers[g.statementIndex]?.invoke()
                ?: ConcurrentLegacyWriteException("finalization guard ${g.statementIndex} failed: ${g.message}")
        }
    }

    private fun runMigrationTx(
        client: HogliteClient,
        tenant: String,
        prefix: String,
        tx: HogliteTx,
    ) {
        try {
            client.tx(tenant, "$prefix-${UUID.randomUUID()}", null, tx.statements())
        } catch (g: HogliteGuardFailure) {
            throw tx.classify(g)
        }
    }
}
