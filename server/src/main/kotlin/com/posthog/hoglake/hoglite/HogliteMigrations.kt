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
import java.util.HexFormat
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

    /**
     * Legacy tenant was migrated in-place to [HogliteMigrations.LATEST_VERSION]; its legacy
     * tables are renamed for reclaim, and dropped only if the caller asked for reclaim.
     */
    MIGRATED_FROM_LEGACY,
}

/**
 * Versioned, idempotent, resumable SQLite tenant schema migration engine for
 * Hoglite catalogs.
 *
 * - Fresh tenants bootstrap directly to [LATEST_VERSION] via [bootstrapTx]
 *   in a single atomic `/tx`.
 * - Legacy 22-table tenants (`HogliteSchema.DDL`) migrate in-place into the
 *   converged `hog_*` schema (`HogliteConvergedSchema.DDL`) via [ensureMigrated]:
 *   1. Creates all `hog_*` tables/indexes idempotently.
 *   2. Copies all rows in topological parent-before-child order using SQLite
 *      in-place `ON CONFLICT DO UPDATE` upserts (never `INSERT OR REPLACE` on
 *      FK parents, which would cascade deletes under `PRAGMA foreign_keys = ON`).
 *      Paged: `files`, `dvs`, `removals`, `maintenance_runs`, `snapshots`,
 *      `changes`, `partition_specs`, `sort_specs`, `receipts`, `uploads`
 *      (key-cursor pages, child rows and estimated bytes capped per `/tx`),
 *      `columns` (pages of whole tables) and `table_creations` (pages capped by
 *      `files_json` + `definition_json` bytes). One server-side
 *      `INSERT ... SELECT` each, so no request body, only hoglited's 5 s
 *      deadline, bounds them: `namespaces`, `tables` (+ `table_totals`),
 *      `table_versions`, `table_layouts`, `views`, `offsets` and
 *      `compaction_claims`, whose rows number in the tables, namespaces,
 *      consumers or in-flight compaction groups of one catalog: thousands, not
 *      the 10^5 and more that `columns` (width x ALTER history) or a few
 *      staged creates' `files_json` reach (not measured here; an estimate from
 *      the row shapes). The same holds for their prune deletes and for the
 *      bounded verification reads.
 *   3. Normalizes JSON columns (`files.stats_json` -> `hog_file_column_stats`,
 *      `files.partition_values_json` -> `hog_file_partition_value`,
 *      `partition_specs.fields_json` -> `hog_partition_field`,
 *      `sort_specs.fields_json` -> `hog_sort_field`), converts legacy hex
 *      `receipts.fingerprint` digests to base64 to match `SqliteSqlDialect`, and
 *      joins `table_totals` + `tables.next_row_id` -> `hog_table_stats` and
 *      `receipts` + `receipt_ended` -> `hog_commit_receipt`.
 *   4. Acquires an exclusive, lease-backed monotonic epoch (`hog_migration_epoch`)
 *      so competing replicas wait for the active owner instead of stealing work
 *      or overwriting destination rows.
 *   5. Freezes legacy writers at the database level (`meta.dropping = 2`, enforced
 *      by every legacy writer via `HogliteCatalogStore.DROP_FENCE_SQL` including
 *      older replicas predating this migration) before verifying parity across
 *      all tables (renewing the lease periodically during read-only passes).
 *      If a concurrent legacy write landed during the online bulk copy before
 *      the freeze, catches up ONLY the changed/missing delta rows while frozen
 *      and re-verifies. A freeze found on entry belongs to a migrator that died
 *      before its `finally`: once this run owns the lease it lifts it
 *      ([releaseStaleFreeze]) and copies online like any first attempt.
 *   6. Finalizes in one atomic `/tx` whose cost is independent of the data
 *      (O(schema)): it checks the lease epoch, `meta.dropping = 2`, single-row
 *      `hog_catalog <-> meta` parity and `PRAGMA foreign_keys = 1`, records
 *      `version = 1` in `hog_schema_migrations`, deletes the single `meta` row
 *      and renames every legacy data table to [reclaimName]. The empty `meta`
 *      table stays as the fence for legacy code: `createCatalog` refuses
 *      (`META_TABLE_EXISTS_SQL`), writes fail `NAME_GUARD_SQL`, reads of `meta`
 *      find no row, and every other legacy read fails to prepare on a renamed
 *      table, so no legacy read is served from a table being reclaimed. This
 *      server's store answers all of them 503 (`HogliteCatalogStore.migrationRefusal`).
 *      A cutover whose answer is lost is resolved by reading the tenant
 *      ([cutoverOwner]). On any other non-finalizing exit
 *      [unfreezeAndReleaseLease] unfreezes (`meta.dropping = 0`) and releases
 *      the lease, guarded on `version = 1` being absent and on our epoch.
 *   7. Only when asked (`reclaimLegacy`, off by default, see [ensureMigrated]):
 *      reclaims the renamed legacy tables plus `hog_migration_epoch` via
 *      [reclaimLegacyTables] in bounded resumable row-delete batches followed
 *      by empty-table `DROP TABLE IF EXISTS`, so SQLite B-tree page freeing
 *      never runs inside the cutover transaction.
 */
internal object HogliteMigrations {
    private val log = KotlinLogging.logger {}
    private val json: ObjectMapper = jacksonObjectMapper()
    private val hexFormat: HexFormat = HexFormat.of()

    private val columnStatsListType = object : TypeReference<List<ColumnStats>>() {}
    private val nullableStringListType = object : TypeReference<List<String?>>() {}
    private val partitionFieldListType = object : TypeReference<List<PartitionFieldDef>>() {}
    private val sortFieldListType = object : TypeReference<List<SortFieldDef>>() {}

    const val LATEST_VERSION: Long = 1L
    const val DEFAULT_PAGE_SIZE: Int = 200
    private const val MAX_CHILD_ROWS_PER_TX: Int = 400
    private const val MAX_BATCH_EST_BYTES: Int = 4 shl 20 // 4 MiB soft cap, well under hoglited's 64 MiB limit
    private const val MAX_CONCURRENT_SYNC_ATTEMPTS: Int = 5
    private const val DEFAULT_LEASE_TTL_SECONDS: Long = 30L
    private const val DEFAULT_LEASE_WAIT_TIMEOUT_MS: Long = 45_000L
    private const val CID: Long = HogliteConvergedSchema.CATALOG_ID

    /** Prefix of a legacy data table's name between cutover and its reclamation. */
    const val RECLAIM_PREFIX: String = "legacy_reclaim_"

    /**
     * Sentinel stored in legacy `meta.dropping` during the final catch-up,
     * verification, and cutover window. Every legacy writer (including older
     * replicas predating this migration) enforces `meta.dropping = 0` in
     * `HogliteCatalogStore.DROP_FENCE_SQL`, while a real `dropCatalog` uses `1`.
     * This server's store answers such a write 503 rather than a drop's 404
     * (`HogliteCatalogStore.migrationRefusal`) and refuses a drop; namespace-fenced
     * reads keep serving, as unfenced ones do, since nothing changes under the freeze.
     */
    private const val MIGRATING_DROP_FENCE: Long = HogliteCatalogStore.MIGRATING_DROP_FENCE
    private const val EPOCH_TABLE_DDL: String =
        "CREATE TABLE IF NOT EXISTS hog_migration_epoch(" +
            "id INTEGER PRIMARY KEY CHECK (id = 1), " +
            "epoch INTEGER NOT NULL DEFAULT 0, " +
            "owner_id TEXT, " +
            "lease_expires_at TEXT)"

    private data class ActiveLease(
        val epoch: Long,
        val ownerId: String,
        val leaseTtlSeconds: Long,
        var lastRenewedNanos: Long = System.nanoTime(),
    )

    private val activeLease = ThreadLocal<ActiveLease?>()

    private class ConcurrentLegacyWriteException(message: String) : RuntimeException(message)

    private class SupersededEpochException(message: String) : RuntimeException(message)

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
        // Create the empty legacy `meta` fence table (0 rows) so an older legacy replica's
        // createCatalog (META_TABLE_EXISTS_SQL), dropCatalog (empty meta refused) and writes
        // (NAME_GUARD_SQL/DROP_FENCE_SQL) are refused. Its reads of `meta` find no row, and its
        // reads of any other legacy table fail to prepare: a fresh tenant has none.
        tx.add(
            "CREATE TABLE IF NOT EXISTS ${HogliteConvergedSchema.LEGACY_FENCE_TABLE}(" +
                "id INTEGER PRIMARY KEY CHECK (id = 1), " +
                "name TEXT NOT NULL, " +
                "data_path TEXT NOT NULL, " +
                "dropping INTEGER NOT NULL DEFAULT $MIGRATING_DROP_FENCE)",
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
     *
     * Reclaiming the legacy tables is a separate, explicit step, off unless
     * [reclaimLegacy] asks for it (here, or [reclaimLegacyTables] directly):
     * no runtime reads the converged schema yet, and until reclaim runs the
     * legacy data is intact under its `legacy_reclaim_*` names, so an operator
     * can still undo a cutover. With [reclaimLegacy], a [TenantSchemaState.Current]
     * tenant resumes an interrupted reclaim (a no-op when clean).
     */
    fun ensureMigrated(
        client: HogliteClient,
        tenant: String,
        pageSize: Int = DEFAULT_PAGE_SIZE,
        reclaimLegacy: Boolean = false,
    ): MigrationOutcome {
        require(pageSize > 0) { "pageSize must be positive" }
        return when (val state = inspectState(client, tenant)) {
            is TenantSchemaState.Current -> {
                if (reclaimLegacy) reclaimLegacyTables(client, tenant, pageSize)
                MigrationOutcome.ALREADY_CURRENT
            }
            is TenantSchemaState.Unbootstrapped ->
                throw HoglakeException.NotFound("tenant '$tenant' is not bootstrapped")
            is TenantSchemaState.UnsupportedFutureVersion ->
                throw HoglakeException.BackendUnavailable(
                    "tenant '$tenant' has schema version ${state.version}, " +
                        "newer than supported version $LATEST_VERSION",
                )
            is TenantSchemaState.Legacy -> migrateLegacyToV1(client, tenant, pageSize, reclaimLegacy = reclaimLegacy)
        }
    }

    /**
     * Execute the legacy-to-V1 migration for [tenant].
     *
     * Exposed `internal` with optional test hooks ([beforeFinalize],
     * [afterCatalogCopy], [afterVerify] and the others) so integration tests
     * can deterministically rehearse in-place writes, legacy expiry deletes,
     * and peer completion races mid-migration. [reclaimLegacy] as in
     * [ensureMigrated].
     */
    internal fun migrateLegacyToV1(
        client: HogliteClient,
        tenant: String,
        pageSize: Int = DEFAULT_PAGE_SIZE,
        leaseTtlSeconds: Long = DEFAULT_LEASE_TTL_SECONDS,
        leaseWaitTimeoutMs: Long = DEFAULT_LEASE_WAIT_TIMEOUT_MS,
        beforeFinalize: ((attempt: Int) -> Unit)? = null,
        afterCatalogCopy: ((attempt: Int) -> Unit)? = null,
        afterSnapshotsCopy: ((attempt: Int) -> Unit)? = null,
        afterDvPage: ((attempt: Int, page: Int) -> Unit)? = null,
        beforeFileWrite: ((attempt: Int) -> Unit)? = null,
        beforeFileStatsWrite: ((attempt: Int) -> Unit)? = null,
        onFileUpserted: ((attempt: Int, fileId: Long) -> Unit)? = null,
        onVerifyPage: ((attempt: Int) -> Unit)? = null,
        afterVerify: ((attempt: Int) -> Unit)? = null,
        afterFinalizeBeforeMark: (() -> Unit)? = null,
        reclaimLegacy: Boolean = false,
    ): MigrationOutcome {
        try {
            ensureConvergedDdl(client, tenant)
        } catch (_: AlreadyMigratedByPeerException) {
            log.info { "hoglite tenant '$tenant' was already migrated to v$LATEST_VERSION by another replica" }
            return MigrationOutcome.ALREADY_CURRENT
        }

        val legacyTables = existingLegacyTables(client, tenant)
        if ("meta" !in legacyTables) {
            if (inspectState(client, tenant) is TenantSchemaState.Current) {
                return MigrationOutcome.ALREADY_CURRENT
            }
            throw HoglakeException.BackendUnavailable("tenant '$tenant' lost legacy meta table during migration")
        }

        val colsByTable = legacyTables.associateWith { tableColumns(client, tenant, it) }
        val ownerId = UUID.randomUUID().toString()
        val effectiveLeaseTtl = leaseTtlSeconds.coerceAtLeast(1L)
        val prevLease = activeLease.get()
        var currentLease: ActiveLease? = null
        var finalized = false
        var frozen = false

        try {
            for (attempt in 1..MAX_CONCURRENT_SYNC_ATTEMPTS) {
                try {
                    if (attempt > 1 && inspectState(client, tenant) is TenantSchemaState.Current) {
                        return MigrationOutcome.ALREADY_CURRENT
                    }
                    // Claim or renew our exclusive lease and monotonic fencing epoch. If another
                    // replica holds an active lease, wait for it to finish instead of stealing it.
                    val lease =
                        claimMigrationLease(
                            client = client,
                            tenant = tenant,
                            ownerId = ownerId,
                            leaseTtlSeconds = effectiveLeaseTtl,
                            waitTimeoutMs = leaseWaitTimeoutMs,
                        )
                    currentLease = lease
                    activeLease.set(lease)
                    if (!frozen) releaseStaleFreeze(client, tenant, colsByTable)

                    // On frozen catch-up attempts (attempt > 1 while meta.dropping = 2), copy ONLY
                    // rows missing or modified since Phase 1 so we never replay the entire bulk
                    // copy under the write freeze. If schema_version changed (column promotion
                    // widened bounds inside stats_json), refresh file stats fully.
                    val deltaOnly = frozen
                    val schemaChanged =
                        if (deltaOnly) {
                            val destVer =
                                client.query(tenant, "SELECT schema_version FROM hog_catalog WHERE catalog_id = 1")
                                    .firstRow()?.get(0)?.asLongOrNull()
                            val srcVer =
                                client.query(tenant, "SELECT schema_version FROM meta WHERE id = 1")
                                    .firstRow()?.get(0)?.asLongOrNull()
                            destVer == null || srcVer == null || destVer != srcVer
                        } else {
                            false
                        }

                    // Always prune stale destination rows before copying (including attempt 1 on a resumed
                    // migration) so rows expired in legacy (e.g. a dropped & expired view whose name was
                    // reused) cannot collide on unique live-name indexes before finalization.
                    pruneOrphanedConvergedRows(client, tenant, legacyTables, pageSize)

                    copyCatalog(client, tenant, colsByTable)
                    afterCatalogCopy?.invoke(attempt)
                    copySnapshots(client, tenant, legacyTables, pageSize, deltaOnly = deltaOnly)
                    afterSnapshotsCopy?.invoke(attempt)
                    copyChanges(client, tenant, legacyTables, pageSize, deltaOnly = deltaOnly)
                    copyNamespaces(client, tenant, legacyTables, colsByTable)
                    copyTablesAndStats(client, tenant, legacyTables, colsByTable)
                    copyTableVersions(client, tenant, legacyTables)
                    copyColumns(client, tenant, legacyTables, pageSize)
                    copyPartitionSpecs(client, tenant, legacyTables, pageSize)
                    copySortSpecs(client, tenant, legacyTables, pageSize)
                    copyTableLayouts(client, tenant, legacyTables)
                    copyFilesAndNormalizedChildren(
                        client,
                        tenant,
                        legacyTables,
                        colsByTable,
                        pageSize,
                        deltaOnly = deltaOnly && !schemaChanged,
                        beforeFileWrite = beforeFileWrite?.let { hook -> { hook(attempt) } },
                        beforeStatsWrite = beforeFileStatsWrite?.let { hook -> { hook(attempt) } },
                        onFileUpserted = onFileUpserted?.let { hook -> { fileId -> hook(attempt, fileId) } },
                    )
                    copyDeleteFiles(client, tenant, legacyTables, pageSize, deltaOnly = deltaOnly) { page ->
                        afterDvPage?.invoke(attempt, page)
                    }
                    copyViews(client, tenant, legacyTables)
                    copyOffsets(client, tenant, legacyTables)
                    copyRemovals(client, tenant, legacyTables, colsByTable, pageSize, deltaOnly = deltaOnly)
                    copyMaintenanceRuns(client, tenant, legacyTables, pageSize, deltaOnly = deltaOnly)
                    copyTableCreations(client, tenant, legacyTables, pageSize)
                    copyCommitReceipts(client, tenant, legacyTables, pageSize, deltaOnly = deltaOnly)
                    copyUploads(client, tenant, legacyTables, pageSize, deltaOnly = deltaOnly)
                    copyCompactionClaims(client, tenant, legacyTables)

                    beforeFinalize?.invoke(attempt)

                    // Phase 2: freeze legacy writers (including older replicas predating this
                    // code) at the database level via meta.dropping = 2 before paged verification
                    // and cutover. Remains frozen across any delta catch-up attempt so convergence
                    // is guaranteed; released atomically in finally on non-finalizing exit.
                    freezeLegacyWrites(client, tenant, colsByTable, lease)
                    frozen = true

                    verifyFrozenParityPaged(
                        client = client,
                        tenant = tenant,
                        legacyTables = legacyTables,
                        colsByTable = colsByTable,
                        pageSize = pageSize,
                        onVerifyPage = onVerifyPage?.let { hook -> { hook(attempt) } },
                    )
                    afterVerify?.invoke(attempt)

                    val cutover =
                        finalizeMigrationToV1(client, tenant, legacyTables, colsByTable, lease, afterFinalizeBeforeMark)
                    finalized = true
                    if (reclaimLegacy) {
                        try {
                            reclaimLegacyTables(client, tenant, pageSize)
                        } catch (e: Exception) {
                            // Cutover to v1 is already durable; a subsequent ensureMigrated call
                            // will resume reclaiming any remaining legacy tables cleanly.
                            log.warn(e) {
                                "post-cutover legacy reclamation interrupted for tenant '$tenant'; " +
                                    "will resume on next ensureMigrated"
                            }
                        }
                    }
                    log.info {
                        "migrated hoglite tenant '$tenant' to converged schema v$LATEST_VERSION " +
                            "(attempt $attempt, $cutover)"
                    }
                    return cutover
                } catch (_: AlreadyMigratedByPeerException) {
                    currentLease = null
                    log.info { "hoglite tenant '$tenant' was already migrated to v$LATEST_VERSION by another replica" }
                    return MigrationOutcome.ALREADY_CURRENT
                } catch (e: SupersededEpochException) {
                    // Another replica legally took over after our lease expired. Clear our lease
                    // handle and let the next iteration wait for the new owner to finish.
                    currentLease = null
                    log.info {
                        "hoglite tenant '$tenant' migration lease was superseded on attempt " +
                            "$attempt/$MAX_CONCURRENT_SYNC_ATTEMPTS: ${e.message}"
                    }
                    if (attempt == MAX_CONCURRENT_SYNC_ATTEMPTS) {
                        if (inspectState(client, tenant) is TenantSchemaState.Current) {
                            return MigrationOutcome.ALREADY_CURRENT
                        }
                        throw HoglakeException.BackendUnavailable(
                            "migration of tenant '$tenant' was superseded after $MAX_CONCURRENT_SYNC_ATTEMPTS " +
                                "attempts: ${e.message}",
                        )
                    }
                } catch (r: HogliteRejected) {
                    if (isMissingLegacyTableRejection(r) && inspectState(client, tenant) is TenantSchemaState.Current) {
                        currentLease = null
                        log.info {
                            "hoglite tenant '$tenant' was finalized by a peer replica during copy attempt $attempt"
                        }
                        return MigrationOutcome.ALREADY_CURRENT
                    }
                    if (isForeignKeyRejection(r)) {
                        log.warn {
                            "hoglite tenant '$tenant' hit FK drift during migration attempt " +
                                "$attempt/$MAX_CONCURRENT_SYNC_ATTEMPTS: ${r.body}"
                        }
                        if (attempt == MAX_CONCURRENT_SYNC_ATTEMPTS) {
                            throw HoglakeException.BackendUnavailable(
                                "migration of tenant '$tenant' could not finalize after " +
                                    "$MAX_CONCURRENT_SYNC_ATTEMPTS attempts due to concurrent legacy writes: ${r.body}",
                            )
                        }
                        continue
                    }
                    throw r
                } catch (e: ConcurrentLegacyWriteException) {
                    log.warn {
                        "hoglite tenant '$tenant' changed during migration attempt " +
                            "$attempt/$MAX_CONCURRENT_SYNC_ATTEMPTS: ${e.message}"
                    }
                    if (attempt == MAX_CONCURRENT_SYNC_ATTEMPTS) {
                        throw HoglakeException.BackendUnavailable(
                            "migration of tenant '$tenant' could not finalize after " +
                                "$MAX_CONCURRENT_SYNC_ATTEMPTS attempts due to concurrent legacy writes: ${e.message}",
                        )
                    }
                }
            }
            error("unreachable")
        } finally {
            if (!finalized) {
                currentLease?.let { unfreezeAndReleaseLease(client, tenant, colsByTable, it) }
            }
            if (prevLease == null) activeLease.remove() else activeLease.set(prevLease)
        }
    }

    /** Phase A: create all `hog_*` tables, indexes, and the temporary migration epoch fence idempotently. */
    internal fun ensureConvergedDdl(
        client: HogliteClient,
        tenant: String,
    ) {
        val statements = mutableListOf<HogliteStatement>()
        // Create the migration ledger first and guard version = 1 not applied so a lagging
        // migrator cannot recreate hog_migration_epoch on a tenant already at v1 (where the
        // empty `meta` table is retained as the legacy-replica fence).
        statements += HogliteStatement(HogliteConvergedSchema.DDL.first())
        statements +=
            HogliteStatement(
                "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                listOf(LATEST_VERSION),
                expectScalarInt = 0L,
            )
        statements +=
            HogliteStatement(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'meta'",
                expectScalarInt = 1L,
            )
        statements +=
            HogliteStatement(
                HogliteCatalogStore.FOREIGN_KEYS_PROBE_SQL,
                expectScalarInt = 1L,
            )
        for (ddl in HogliteConvergedSchema.DDL.drop(1)) {
            statements += HogliteStatement(ddl)
        }
        statements += HogliteStatement(EPOCH_TABLE_DDL)
        statements +=
            HogliteStatement(
                "INSERT INTO hog_migration_epoch(id, epoch) VALUES (1, 0) ON CONFLICT(id) DO NOTHING",
            )
        try {
            client.tx(tenant, "mig-v1-ddl-${UUID.randomUUID()}", null, statements)
        } catch (g: HogliteGuardFailure) {
            when (g.statementIndex) {
                1 -> throw AlreadyMigratedByPeerException()
                2 -> {
                    if (inspectState(client, tenant) is TenantSchemaState.Current) {
                        throw AlreadyMigratedByPeerException()
                    }
                    throw HoglakeException.BackendUnavailable(
                        "tenant '$tenant' lost legacy meta table before migration DDL",
                    )
                }
                3 ->
                    throw HoglakeException.BackendUnavailable(
                        "hoglite tenant '$tenant' does not enforce PRAGMA foreign_keys; refusing to migrate",
                    )
                else -> throw g
            }
        }
    }

    /**
     * Atomically acquire or renew the exclusive migration lease and advance the monotonic
     * fencing epoch. If another replica currently holds a live lease, wait for it to finish
     * (returning via [AlreadyMigratedByPeerException]) or expire rather than stealing its epoch.
     */
    private fun claimMigrationLease(
        client: HogliteClient,
        tenant: String,
        ownerId: String,
        leaseTtlSeconds: Long,
        waitTimeoutMs: Long,
    ): ActiveLease {
        val deadlineNanos = System.nanoTime() + waitTimeoutMs.coerceAtLeast(1L) * 1_000_000L
        var backoffMs = 50L
        while (true) {
            val statements =
                listOf(
                    HogliteStatement(
                        "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                        listOf(LATEST_VERSION),
                        expectScalarInt = 0L,
                    ),
                    HogliteStatement(
                        "UPDATE hog_migration_epoch " +
                            "SET epoch = epoch + 1, " +
                            "owner_id = ?, " +
                            "lease_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || ? || ' seconds') " +
                            "WHERE id = 1 " +
                            "AND (owner_id IS NULL OR owner_id = ? " +
                            "OR lease_expires_at IS NULL OR lease_expires_at <= ${HogliteSchema.NOW_SQL})",
                        listOf(ownerId, leaseTtlSeconds, ownerId),
                        expectAffected = 1L,
                    ),
                    HogliteStatement("SELECT epoch FROM hog_migration_epoch WHERE id = 1"),
                )
            try {
                val res = client.tx(tenant, "mig-v1-lease-${UUID.randomUUID()}", null, statements)
                val epoch = res[2].firstRow()!![0].asLong()
                return ActiveLease(epoch = epoch, ownerId = ownerId, leaseTtlSeconds = leaseTtlSeconds)
            } catch (g: HogliteGuardFailure) {
                if (g.statementIndex == 0) throw AlreadyMigratedByPeerException()
                if (g.statementIndex == 1) {
                    if (System.nanoTime() >= deadlineNanos) {
                        if (inspectState(client, tenant) is TenantSchemaState.Current) {
                            throw AlreadyMigratedByPeerException()
                        }
                        throw HoglakeException.BackendUnavailable(
                            "timed out waiting for peer migration lease on tenant '$tenant'",
                        )
                    }
                    try {
                        Thread.sleep(backoffMs)
                    } catch (_: InterruptedException) {
                        Thread.currentThread().interrupt()
                        throw HoglakeException.BackendUnavailable(
                            "interrupted while waiting for peer migration lease on tenant '$tenant'",
                        )
                    }
                    backoffMs = (backoffMs * 2).coerceAtMost(250L)
                    continue
                }
                throw ConcurrentLegacyWriteException("failed to claim migration lease: ${g.message}")
            } catch (r: HogliteRejected) {
                if (isMissingLegacyTableRejection(r) && inspectState(client, tenant) is TenantSchemaState.Current) {
                    throw AlreadyMigratedByPeerException()
                }
                throw r
            }
        }
    }

    /**
     * Renew the active migration lease during long read-only passes (such as
     * [verifyFrozenParityPaged] or zero-orphan prune scans) once a third of its TTL
     * has elapsed, so an active owner is never preempted while making progress.
     */
    private fun maybeRenewLease(
        client: HogliteClient,
        tenant: String,
    ) {
        val lease = activeLease.get() ?: return
        val renewIntervalNanos = (lease.leaseTtlSeconds * 1_000_000_000L / 3L).coerceAtLeast(100_000_000L)
        if (System.nanoTime() - lease.lastRenewedNanos < renewIntervalNanos) return
        val statements =
            listOf(
                HogliteStatement(
                    "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                    listOf(LATEST_VERSION),
                    expectScalarInt = 0L,
                ),
                HogliteStatement(
                    "UPDATE hog_migration_epoch " +
                        "SET lease_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || ? || ' seconds') " +
                        "WHERE id = 1 AND epoch = ? AND owner_id = ?",
                    listOf(lease.leaseTtlSeconds, lease.epoch, lease.ownerId),
                    expectAffected = 1L,
                ),
            )
        try {
            client.tx(tenant, "mig-v1-lease-renew-${UUID.randomUUID()}", null, statements)
            lease.lastRenewedNanos = System.nanoTime()
        } catch (g: HogliteGuardFailure) {
            when (g.statementIndex) {
                0 -> throw AlreadyMigratedByPeerException()
                1 ->
                    throw SupersededEpochException(
                        "superseded by a competing migration epoch during read pass (expected ${lease.epoch})",
                    )
            }
            throw g
        }
    }

    /**
     * Freeze every legacy writer at the database level by setting `meta.dropping = 2`
     * under our active migration lease. Every legacy write transaction (including from
     * older replicas predating this migration) enforces `meta.dropping = 0` via
     * [HogliteCatalogStore.DROP_FENCE_SQL]. Refuses if a real `dropCatalog` (`dropping = 1`)
     * is already in progress.
     */
    private fun freezeLegacyWrites(
        client: HogliteClient,
        tenant: String,
        colsByTable: Map<String, Set<String>>,
        lease: ActiveLease,
    ) {
        val metaCols = colsByTable["meta"] ?: emptySet()
        if ("dropping" !in metaCols) {
            throw HoglakeException.BackendUnavailable(
                "legacy tenant '$tenant' meta table is missing the dropping write-fence column",
            )
        }
        val statements =
            listOf(
                HogliteStatement(
                    "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                    listOf(LATEST_VERSION),
                    expectScalarInt = 0L,
                ),
                HogliteStatement(
                    "UPDATE hog_migration_epoch " +
                        "SET lease_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || ? || ' seconds') " +
                        "WHERE id = 1 AND epoch = ? AND owner_id = ?",
                    listOf(lease.leaseTtlSeconds, lease.epoch, lease.ownerId),
                    expectAffected = 1L,
                ),
                HogliteStatement(
                    "UPDATE meta SET dropping = ? WHERE id = 1 AND dropping IN (0, ?)",
                    listOf(MIGRATING_DROP_FENCE, MIGRATING_DROP_FENCE),
                    expectAffected = 1L,
                ),
            )
        try {
            client.tx(tenant, "mig-v1-freeze-${UUID.randomUUID()}", null, statements)
            lease.lastRenewedNanos = System.nanoTime()
        } catch (g: HogliteGuardFailure) {
            when (g.statementIndex) {
                0 -> throw AlreadyMigratedByPeerException()
                1 ->
                    throw SupersededEpochException(
                        "superseded by a competing migration epoch before freeze (expected ${lease.epoch})",
                    )
                2 ->
                    throw HoglakeException.NotFound(
                        "catalog '$tenant' (it is being dropped)",
                    )
            }
            throw g
        }
    }

    /**
     * Lift a write freeze (`meta.dropping = 2`) this run did not set, once it
     * owns the lease: one left by a migrator that died between its freeze and
     * its `finally`. The lease is ours, so whoever froze has lost it (its later
     * writes and its cutover fail their epoch guards in [runMigrationTx] and
     * [finalizeMigrationToV1]), and the freeze protects nothing; the bulk copy
     * that follows is online, so legacy writers get their availability back for
     * its whole length and the freeze is set again, by this run, only for
     * verification and cutover. Copying under the stale freeze in delta mode
     * would also be correct, but would keep the catalog refusing writes for the
     * full copy of a tenant nobody had copied yet.
     *
     * Same guards as every copy transaction (v1 not recorded, our epoch); the
     * update touches only `dropping = 2`, never a real drop's `1`.
     */
    private fun releaseStaleFreeze(
        client: HogliteClient,
        tenant: String,
        colsByTable: Map<String, Set<String>>,
    ) {
        if ("dropping" !in (colsByTable["meta"] ?: emptySet())) return
        val tx = HogliteTx()
        tx.add("UPDATE meta SET dropping = 0 WHERE id = 1 AND dropping = ?", MIGRATING_DROP_FENCE)
        val res = runMigrationTx(client, tenant, "mig-v1-release-stale-freeze", tx)
        if (res[0].affected > 0L) {
            log.warn { "lifted a stale migration write freeze (meta.dropping = 2) on hoglite tenant '$tenant'" }
        }
    }

    /**
     * Best-effort atomic unfreeze (`meta.dropping = 0` when `= 2`) and explicit lease
     * release on non-finalizing exit, strictly guarded on `hog_schema_migrations`
     * NOT having `version = 1` (protecting against an ambiguous `CommitOutcomeUnknown`
     * after cutover actually committed) and on our `(epoch, owner_id)` so a superseded
     * migrator can never unfreeze or release a newer owner's session.
     */
    private fun unfreezeAndReleaseLease(
        client: HogliteClient,
        tenant: String,
        colsByTable: Map<String, Set<String>>,
        lease: ActiveLease,
    ) {
        try {
            val statements = mutableListOf<HogliteStatement>()
            statements +=
                HogliteStatement(
                    "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                    listOf(LATEST_VERSION),
                    expectScalarInt = 0L,
                )
            statements +=
                HogliteStatement(
                    "SELECT COUNT(*) FROM hog_migration_epoch WHERE id = 1 AND epoch = ? AND owner_id = ?",
                    listOf(lease.epoch, lease.ownerId),
                    expectScalarInt = 1L,
                )
            if ("dropping" in (colsByTable["meta"] ?: emptySet())) {
                statements +=
                    HogliteStatement(
                        "UPDATE meta SET dropping = 0 WHERE id = 1 AND dropping = ?",
                        listOf(MIGRATING_DROP_FENCE),
                    )
            }
            statements +=
                HogliteStatement(
                    "UPDATE hog_migration_epoch SET owner_id = NULL, lease_expires_at = NULL " +
                        "WHERE id = 1 AND epoch = ? AND owner_id = ?",
                    listOf(lease.epoch, lease.ownerId),
                )
            client.tx(tenant, "mig-v1-lease-release-${UUID.randomUUID()}", null, statements)
        } catch (_: Exception) {
            // Best-effort: cutover may already have committed, or a peer took over.
        }
    }

    private fun isMissingLegacyTableRejection(r: HogliteRejected): Boolean =
        r.status in setOf(409, 422) && r.body.contains("no such table", ignoreCase = true)

    private fun isForeignKeyRejection(r: HogliteRejected): Boolean =
        r.status in setOf(409, 422) && r.body.contains("FOREIGN KEY constraint failed", ignoreCase = true)

    internal fun isResultTooLargeRejection(r: HogliteRejected): Boolean =
        r.body.contains("result_too_large", ignoreCase = true)

    /** Adaptive page-size shrinker for reads that hit hoglited's 64 MiB response limit. */
    internal fun <T> readWithShrinkingPage(
        initialLimit: Int,
        fetch: (limit: Int) -> T,
    ): Pair<T, Int> {
        var limit = initialLimit.coerceAtLeast(1)
        while (true) {
            try {
                return fetch(limit) to limit
            } catch (r: HogliteRejected) {
                if (isResultTooLargeRejection(r)) {
                    if (limit <= 1) {
                        throw HoglakeException.BackendResultTooLarge(
                            "legacy file row exceeds hoglite response limit even at page size 1: ${r.body}",
                        )
                    }
                    limit = (limit / 2).coerceAtLeast(1)
                    continue
                }
                throw r
            }
        }
    }

    /**
     * Legacy `receipts.fingerprint` stores lowercase hex of the 32-byte SHA-256
     * digest, while the converged schema uses base64 to match
     * [com.posthog.hoglake.db.SqliteSqlDialect.bindBytes] / `readBytes`.
     */
    internal fun hexFingerprintToBase64(raw: String?): String? {
        if (raw == null) return null
        val trimmed = raw.trim()
        if (trimmed.isNotEmpty() && trimmed.length % 2 == 0 && trimmed.all { it.isHexChar() }) {
            return Base64.getEncoder().encodeToString(hexFormat.parseHex(trimmed))
        }
        return raw
    }

    private fun Char.isHexChar(): Boolean = this in '0'..'9' || this in 'a'..'f' || this in 'A'..'F'

    private fun existingLegacyTables(
        client: HogliteClient,
        tenant: String,
    ): Set<String> {
        val allLegacy = HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER + HogliteConvergedSchema.LEGACY_FENCE_TABLE
        val placeholders = allLegacy.joinToString(",") { "?" }
        return client.query(
            tenant,
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ($placeholders)",
            allLegacy,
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
        val droppingExpr =
            if ("dropping" in metaCols) {
                "CASE WHEN m.dropping = $MIGRATING_DROP_FENCE THEN 0 ELSE m.dropping END"
            } else {
                "0"
            }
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
        deltaOnly: Boolean = false,
    ) {
        if ("snapshots" !in legacyTables) return

        fun writeSnapshotRows(rows: List<List<Any?>>) {
            var tx = HogliteTx()
            var txBytes = 0
            for (r in rows) {
                val author = r[3] as? String
                val message = r[4] as? String
                val rowEstBytes = 256 + (author?.length ?: 0) + (message?.length ?: 0)
                if (tx.size > 0 && txBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    runMigrationTx(client, tenant, "mig-v1-snapshots", tx)
                    tx = HogliteTx()
                    txBytes = 0
                }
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
                    author,
                    message,
                )
                txBytes += rowEstBytes
            }
            if (tx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-snapshots", tx)
            }
        }

        var cursor = Long.MIN_VALUE
        var currentLimit = pageSize.coerceAtLeast(1)
        if (deltaOnly) {
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (true) {
                maybeRenewLease(client, tenant)
                val probe =
                    client.query(
                        tenant,
                        "SELECT s.id, " +
                            "(hs.snapshot_id IS NULL " +
                            "OR hs.snapshot_time IS NOT s.ts " +
                            "OR hs.schema_version IS NOT s.schema_version " +
                            "OR hs.author IS NOT s.author " +
                            "OR hs.commit_message IS NOT s.message) AS changed " +
                            "FROM snapshots s " +
                            "LEFT JOIN hog_snapshot hs ON hs.catalog_id = 1 AND hs.snapshot_id = s.id " +
                            "WHERE s.id > ? ORDER BY s.id LIMIT ?",
                        listOf(cursor, probeLimit),
                    ).rows
                if (probe.isEmpty()) break
                val changedIds = probe.filter { it[1].asLong() != 0L }.map { it[0].asLong() }
                var offset = 0
                while (offset < changedIds.size) {
                    val remaining = changedIds.size - offset
                    val (res, usedChunk) =
                        readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                            val slice = changedIds.subList(offset, (offset + lim).coerceAtMost(changedIds.size))
                            val idList = slice.joinToString(",")
                            client.query(
                                tenant,
                                "SELECT id, ts, schema_version, author, message FROM snapshots " +
                                    "WHERE id IN ($idList) ORDER BY id",
                            )
                        }
                    currentLimit = usedChunk.coerceAtLeast(1)
                    if (res.rows.isNotEmpty()) writeSnapshotRows(res.rows)
                    offset += usedChunk
                }
                cursor = probe.last()[0].asLong()
                if (probe.size < probeLimit) break
            }
            return
        }

        while (true) {
            maybeRenewLease(client, tenant)
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.query(
                        tenant,
                        "SELECT id, ts, schema_version, author, message FROM snapshots " +
                            "WHERE id > ? ORDER BY id LIMIT ?",
                        listOf(cursor, lim.toLong()),
                    )
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break
            writeSnapshotRows(rows)
            cursor = rows.last()[0].asLong()
            if (rows.size < usedLimit) break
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
        deltaOnly: Boolean = false,
    ) {
        if ("changes" !in legacyTables) return
        var snapCursor = Long.MIN_VALUE
        while (true) {
            maybeRenewLease(client, tenant)
            val snapIds =
                client.query(
                    tenant,
                    "SELECT DISTINCT snapshot_id FROM changes WHERE snapshot_id > ? ORDER BY snapshot_id LIMIT ?",
                    listOf(snapCursor, pageSize.toLong()),
                ).rows.map { it[0].asLong() }
            if (snapIds.isEmpty()) break
            val minSnap = snapIds.first()
            val maxSnap = snapIds.last()
            if (deltaOnly) {
                val diff =
                    client.query(
                        tenant,
                        """SELECT
                               (SELECT COUNT(*) FROM changes WHERE snapshot_id BETWEEN ? AND ?) -
                               (SELECT COUNT(*) FROM hog_snapshot_change
                                 WHERE catalog_id = 1 AND snapshot_id BETWEEN ? AND ?),
                               (SELECT COUNT(*) FROM (
                                   SELECT snapshot_id, kind, object_id, COUNT(*) AS n
                                     FROM changes WHERE snapshot_id BETWEEN ? AND ?
                                    GROUP BY snapshot_id, kind, object_id
                                   EXCEPT
                                   SELECT snapshot_id, kind, object_id, COUNT(*) AS n
                                     FROM hog_snapshot_change
                                    WHERE catalog_id = 1 AND snapshot_id BETWEEN ? AND ?
                                    GROUP BY snapshot_id, kind, object_id
                               ))""",
                        listOf(minSnap, maxSnap, minSnap, maxSnap, minSnap, maxSnap, minSnap, maxSnap),
                    ).firstRow()!!
                if (diff[0].asLong() == 0L && diff[1].asLong() == 0L) {
                    snapCursor = maxSnap
                    if (snapIds.size < pageSize) break
                    continue
                }
            }
            val tx = HogliteTx()
            tx.add(
                "DELETE FROM hog_snapshot_change WHERE catalog_id = ? AND snapshot_id BETWEEN ? AND ?",
                CID,
                minSnap,
                maxSnap,
            )
            tx.add(
                "INSERT INTO hog_snapshot_change(catalog_id, snapshot_id, kind, object_id) " +
                    "SELECT ?, c.snapshot_id, c.kind, c.object_id FROM changes c " +
                    "WHERE c.snapshot_id BETWEEN ? AND ? " +
                    "AND EXISTS (SELECT 1 FROM hog_snapshot hs " +
                    "WHERE hs.catalog_id = ? AND hs.snapshot_id = c.snapshot_id)",
                CID,
                minSnap,
                maxSnap,
                CID,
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
            """UPDATE hog_table_version SET end_snapshot = (
                   SELECT tv.end_snapshot FROM table_versions tv
                    WHERE tv.table_id = hog_table_version.table_id
                      AND tv.begin_snapshot = hog_table_version.begin_snapshot
               )
               WHERE catalog_id = 1 AND end_snapshot IS NULL
                 AND EXISTS (
                     SELECT 1 FROM table_versions tv
                      WHERE tv.table_id = hog_table_version.table_id
                        AND tv.begin_snapshot = hog_table_version.begin_snapshot
                        AND tv.end_snapshot IS NOT NULL
                 )""",
        )
        tx.add(
            """INSERT INTO hog_table_version(
                   catalog_id, table_id, begin_snapshot, end_snapshot,
                   namespace_id, name, comment, properties
               )
               SELECT 1, tv.table_id, tv.begin_snapshot, tv.end_snapshot,
                      tv.namespace_id, tv.name, tv.comment, tv.properties_json
                 FROM table_versions tv
                WHERE EXISTS (SELECT 1 FROM hog_table ht WHERE ht.catalog_id = 1 AND ht.table_id = tv.table_id)
                  AND EXISTS (
                      SELECT 1 FROM hog_namespace hn WHERE hn.catalog_id = 1 AND hn.namespace_id = tv.namespace_id
                  )
               ON CONFLICT(catalog_id, table_id, begin_snapshot) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot,
                   namespace_id = excluded.namespace_id,
                   name = excluded.name,
                   comment = excluded.comment,
                   properties = excluded.properties""",
        )
        runMigrationTx(client, tenant, "mig-v1-table-versions", tx)
    }

    /**
     * Paged copy of `columns` -> `hog_column`, one transaction per page of
     * [pageSize] table ids. `columns` holds a row per field per schema version
     * of every table, so its row count grows with width times ALTER history.
     *
     * What this bounds: the number of TABLES per transaction, so the cost of a
     * catalog with many tables is split. What it does not bound: the rows in a
     * page (a page of [pageSize] wide tables with long histories is still one
     * statement over all their column rows), and a single table is never
     * split, however wide. That is deliberate: a page holds whole tables so
     * the end-then-insert of a table's live rows never straddles two
     * transactions; splitting a table would let a live row be inserted while
     * the row whose ordinal it reuses is still live, which the live-ordinal
     * unique index refuses. A table wide enough to cross hoglited's 5 s
     * deadline alone fails this copy (a `query_timeout` rejection, not data
     * loss); lower [pageSize] for a catalog of many wide tables.
     */
    private fun copyColumns(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("columns" !in legacyTables) return
        val distinct = "SELECT DISTINCT table_id FROM columns WHERE table_id > ?"
        forEachTableIdPage(client, tenant, distinct, pageSize) { lo, hi -> copyColumnsPage(client, tenant, lo, hi) }
    }

    private fun copyColumnsPage(
        client: HogliteClient,
        tenant: String,
        lo: Long,
        hi: Long,
    ) {
        val tx = HogliteTx()
        tx.add(
            """UPDATE hog_column SET end_snapshot = (
                   SELECT c.end_snapshot FROM columns c
                    WHERE c.table_id = hog_column.table_id
                      AND c.field_id = hog_column.field_id
                      AND c.begin_snapshot = hog_column.begin_snapshot
               )
               WHERE catalog_id = 1 AND table_id BETWEEN ? AND ? AND end_snapshot IS NULL
                 AND EXISTS (
                     SELECT 1 FROM columns c
                      WHERE c.table_id = hog_column.table_id
                        AND c.field_id = hog_column.field_id
                        AND c.begin_snapshot = hog_column.begin_snapshot
                        AND c.end_snapshot IS NOT NULL
                 )""",
            lo,
            hi,
        )
        tx.add(
            """INSERT INTO hog_column(
                   catalog_id, table_id, field_id, begin_snapshot, end_snapshot,
                   name, col_type, type_params, nullable, ordinal, parent_field_id, comment
               )
               SELECT 1, c.table_id, c.field_id, c.begin_snapshot, c.end_snapshot,
                      c.name, c.type, c.type_params_json, c.nullable, c.ordinal, c.parent_field_id, c.comment
                 FROM columns c
                WHERE c.table_id BETWEEN ? AND ?
                  AND EXISTS (SELECT 1 FROM hog_table ht WHERE ht.catalog_id = 1 AND ht.table_id = c.table_id)
               ON CONFLICT(catalog_id, table_id, field_id, begin_snapshot) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot,
                   name = excluded.name,
                   col_type = excluded.col_type,
                   type_params = excluded.type_params,
                   nullable = excluded.nullable,
                   ordinal = excluded.ordinal,
                   parent_field_id = excluded.parent_field_id,
                   comment = excluded.comment""",
            lo,
            hi,
        )
        runMigrationTx(client, tenant, "mig-v1-columns", tx)
    }

    /**
     * Walk the distinct `table_id`s [distinctSql] yields (one `?`, the
     * exclusive cursor; it must read an index whose prefix is `table_id`) in
     * pages of [pageSize], calling [block] with each page's inclusive range.
     */
    private fun forEachTableIdPage(
        client: HogliteClient,
        tenant: String,
        distinctSql: String,
        pageSize: Int,
        block: (lo: Long, hi: Long) -> Unit,
    ) {
        val limit = pageSize.coerceAtLeast(1)
        var cursor = Long.MIN_VALUE
        while (true) {
            maybeRenewLease(client, tenant)
            val ids =
                client.query(tenant, "$distinctSql ORDER BY table_id LIMIT ?", listOf(cursor, limit.toLong()))
                    .rows.map { it[0].asLong() }
            if (ids.isEmpty()) break
            block(ids.first(), ids.last())
            cursor = ids.last()
            if (ids.size < limit) break
        }
    }

    /**
     * Paged copy of `partition_specs` -> `hog_partition_spec` + `hog_partition_field`,
     * bounded by `(table_id, spec_id)` cursor, [pageSize], and per-tx row/byte caps.
     */
    private fun copyPartitionSpecs(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("partition_specs" !in legacyTables) return
        var lastTableId = Long.MIN_VALUE
        var lastSpecId = Long.MIN_VALUE
        var currentLimit = pageSize.coerceAtLeast(1)
        while (true) {
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.query(
                        tenant,
                        "SELECT ps.table_id, ps.spec_id, ps.fields_json, ps.begin_snapshot, ps.end_snapshot " +
                            "FROM partition_specs ps " +
                            "WHERE (ps.table_id > ? OR (ps.table_id = ? AND ps.spec_id > ?)) " +
                            "AND EXISTS (SELECT 1 FROM hog_table ht " +
                            "WHERE ht.catalog_id = 1 AND ht.table_id = ps.table_id) " +
                            "ORDER BY ps.table_id, ps.spec_id LIMIT ?",
                        listOf(lastTableId, lastTableId, lastSpecId, lim.toLong()),
                    )
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break

            var batchTx = HogliteTx()
            var batchStatements = 0
            var batchBytes = 0
            for (r in rows) {
                val tableId = r[0].asLong()
                val specId = r[1].asLong()
                val fieldsJson = r[2].asString()
                val fields = json.readValue(fieldsJson, partitionFieldListType)
                val beginSnap = r[3].asLong()
                val endSnap = r[4].asLongOrNull()
                val needed = 2 + fields.size
                val estBytes = 512 + fieldsJson.length * 2
                if (batchTx.size > 0 &&
                    (batchStatements + needed > MAX_CHILD_ROWS_PER_TX || batchBytes + estBytes > MAX_BATCH_EST_BYTES)
                ) {
                    runMigrationTx(client, tenant, "mig-v1-part-specs", batchTx)
                    batchTx = HogliteTx()
                    batchStatements = 0
                    batchBytes = 0
                }
                // Replace parent + full field set atomically in the same transaction so a competing
                // migrator can never finalize while fields are temporarily deleted.
                batchTx.add(
                    "INSERT INTO hog_partition_spec(catalog_id, table_id, spec_id, begin_snapshot, end_snapshot) " +
                        "VALUES (?, ?, ?, ?, ?) " +
                        "ON CONFLICT(catalog_id, table_id, spec_id) DO UPDATE SET " +
                        "begin_snapshot = excluded.begin_snapshot, end_snapshot = excluded.end_snapshot",
                    CID,
                    tableId,
                    specId,
                    beginSnap,
                    endSnap,
                )
                batchTx.add(
                    "DELETE FROM hog_partition_field WHERE catalog_id = ? AND table_id = ? AND spec_id = ?",
                    CID,
                    tableId,
                    specId,
                )
                fields.forEachIndexed { idx, f ->
                    batchTx.add(
                        "INSERT INTO hog_partition_field(" +
                            "catalog_id, table_id, spec_id, key_index, source_field_id, transform, transform_param" +
                            ") VALUES (?, ?, ?, ?, ?, ?, ?)",
                        CID,
                        tableId,
                        specId,
                        idx.toLong(),
                        f.sourceFieldId,
                        f.transform.wire,
                        f.transformParam?.toLong(),
                    )
                }
                batchStatements += needed
                batchBytes += estBytes
            }
            if (batchTx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-part-specs", batchTx)
            }

            lastTableId = rows.last()[0].asLong()
            lastSpecId = rows.last()[1].asLong()
            if (rows.size < usedLimit) break
        }
    }

    /**
     * Paged copy of `sort_specs` -> `hog_sort_spec` + `hog_sort_field`,
     * bounded by `(table_id, spec_id)` cursor, [pageSize], and per-tx row caps.
     */
    private fun copySortSpecs(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("sort_specs" !in legacyTables) return
        var lastTableId = Long.MIN_VALUE
        var lastSpecId = Long.MIN_VALUE
        var currentLimit = pageSize.coerceAtLeast(1)
        while (true) {
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.query(
                        tenant,
                        "SELECT ss.table_id, ss.spec_id, ss.fields_json, ss.begin_snapshot, ss.end_snapshot " +
                            "FROM sort_specs ss " +
                            "WHERE (ss.table_id > ? OR (ss.table_id = ? AND ss.spec_id > ?)) " +
                            "AND EXISTS (SELECT 1 FROM hog_table ht " +
                            "WHERE ht.catalog_id = 1 AND ht.table_id = ss.table_id) " +
                            "ORDER BY ss.table_id, ss.spec_id LIMIT ?",
                        listOf(lastTableId, lastTableId, lastSpecId, lim.toLong()),
                    )
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break

            var batchTx = HogliteTx()
            var batchStatements = 0
            var batchBytes = 0
            for (r in rows) {
                val tableId = r[0].asLong()
                val sortId = r[1].asLong()
                val fieldsJson = r[2].asString()
                val fields = json.readValue(fieldsJson, sortFieldListType)
                val beginSnap = r[3].asLong()
                val endSnap = r[4].asLongOrNull()
                val needed = 2 + fields.size
                val estBytes = 512 + fieldsJson.length * 2
                if (batchTx.size > 0 &&
                    (batchStatements + needed > MAX_CHILD_ROWS_PER_TX || batchBytes + estBytes > MAX_BATCH_EST_BYTES)
                ) {
                    runMigrationTx(client, tenant, "mig-v1-sort-specs", batchTx)
                    batchTx = HogliteTx()
                    batchStatements = 0
                    batchBytes = 0
                }
                // Replace parent + full field set atomically in the same transaction so a competing
                // migrator can never finalize while fields are temporarily deleted.
                batchTx.add(
                    "INSERT INTO hog_sort_spec(catalog_id, table_id, sort_id, begin_snapshot, end_snapshot) " +
                        "VALUES (?, ?, ?, ?, ?) " +
                        "ON CONFLICT(catalog_id, table_id, sort_id) DO UPDATE SET " +
                        "begin_snapshot = excluded.begin_snapshot, end_snapshot = excluded.end_snapshot",
                    CID,
                    tableId,
                    sortId,
                    beginSnap,
                    endSnap,
                )
                batchTx.add(
                    "DELETE FROM hog_sort_field WHERE catalog_id = ? AND table_id = ? AND sort_id = ?",
                    CID,
                    tableId,
                    sortId,
                )
                fields.forEachIndexed { idx, f ->
                    batchTx.add(
                        "INSERT INTO hog_sort_field(" +
                            "catalog_id, table_id, sort_id, key_index, source_field_id, direction, null_order" +
                            ") VALUES (?, ?, ?, ?, ?, ?, ?)",
                        CID,
                        tableId,
                        sortId,
                        idx.toLong(),
                        f.sourceFieldId,
                        f.direction.wire,
                        f.nullOrder.wire,
                    )
                }
                batchStatements += needed
                batchBytes += estBytes
            }
            if (batchTx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-sort-specs", batchTx)
            }

            lastTableId = rows.last()[0].asLong()
            lastSpecId = rows.last()[1].asLong()
            if (rows.size < usedLimit) break
        }
    }

    private fun copyTableLayouts(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
    ) {
        if ("table_layouts" !in legacyTables) return
        val tx = HogliteTx()
        tx.add(
            """UPDATE hog_table_layout SET end_snapshot = (
                   SELECT tl.end_snapshot FROM table_layouts tl
                    WHERE tl.table_id = hog_table_layout.table_id
                      AND tl.begin_snapshot = hog_table_layout.begin_snapshot
               )
               WHERE catalog_id = 1 AND end_snapshot IS NULL
                 AND EXISTS (
                     SELECT 1 FROM table_layouts tl
                      WHERE tl.table_id = hog_table_layout.table_id
                        AND tl.begin_snapshot = hog_table_layout.begin_snapshot
                        AND tl.end_snapshot IS NOT NULL
                 )""",
        )
        tx.add(
            """INSERT INTO hog_table_layout(
                   catalog_id, table_id, begin_snapshot, end_snapshot, object_prefix_field_id
               )
               SELECT 1, tl.table_id, tl.begin_snapshot, tl.end_snapshot, tl.object_prefix_field_id
                 FROM table_layouts tl
                WHERE EXISTS (SELECT 1 FROM hog_table ht WHERE ht.catalog_id = 1 AND ht.table_id = tl.table_id)
               ON CONFLICT(catalog_id, table_id, begin_snapshot) DO UPDATE SET
                   end_snapshot = excluded.end_snapshot,
                   object_prefix_field_id = excluded.object_prefix_field_id""",
        )
        runMigrationTx(client, tenant, "mig-v1-table-layouts", tx)
    }

    /**
     * Paged copy of `files` -> `hog_data_file` plus normalized
     * `hog_file_column_stats` and `hog_file_partition_value` child tables,
     * bounding write transactions by both row count and estimated encoded bytes.
     */
    internal fun copyFilesAndNormalizedChildren(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
        pageSize: Int,
        maxPages: Int = Int.MAX_VALUE,
        deltaOnly: Boolean = false,
        beforeFileWrite: (() -> Unit)? = null,
        beforeStatsWrite: (() -> Unit)? = null,
        onFileUpserted: ((fileId: Long) -> Unit)? = null,
    ) {
        if ("files" !in legacyTables) return
        val fCols = colsByTable["files"] ?: emptySet()
        val missingExpr = if ("missing_field_ids" in fCols) "f.missing_field_ids" else "0"
        val quarantinedExpr = if ("prefix_quarantined" in fCols) "f.prefix_quarantined" else "0"
        val splitOffsetsExpr = if ("split_offsets_json" in fCols) "f.split_offsets_json" else "NULL"
        val missingDiff =
            if ("missing_field_ids" in fCols) " OR h.missing_field_ids IS NOT f.missing_field_ids" else ""
        val quarDiff =
            if ("prefix_quarantined" in fCols) " OR h.prefix_quarantined IS NOT f.prefix_quarantined" else ""
        val splitDiff =
            if ("split_offsets_json" in fCols) " OR h.split_offsets IS NOT f.split_offsets_json" else ""

        val selectCols =
            "SELECT f.id, f.table_id, f.begin_snapshot, f.end_snapshot, f.record_count, f.file_size_bytes, " +
                "f.footer_size, f.row_id_start, f.spec_id, f.explicit_row_ids, " +
                "$missingExpr, $quarantinedExpr, f.file_format, f.stats_state, f.path, " +
                "$splitOffsetsExpr, f.partition_values_json, f.stats_json " +
                "FROM files f "

        fun writeFileRows(
            rows: List<List<Any?>>,
            pageSchemaVersion: Long,
        ) {
            var fileTx = HogliteTx()
            var fileTxEstBytes = 0
            val pendingStatRows = mutableListOf<Pair<Long, ColumnStats>>()
            val pendingPartRows = mutableListOf<Triple<Long, Long, String?>>()

            for (r in rows) {
                val fileId = r[0].asLong()
                val path = r[14].asString()
                val splits = r[15] as? String
                val rowEstBytes = 512 + path.length + (splits?.length ?: 0)
                if (fileTx.size > 0 && fileTxEstBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    beforeFileWrite?.invoke()
                    runMigrationTx(client, tenant, "mig-v1-files", fileTx)
                    fileTx = HogliteTx()
                    fileTxEstBytes = 0
                }
                onFileUpserted?.invoke(fileId)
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
                    path,
                    splits,
                )
                fileTxEstBytes += rowEstBytes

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

            if (fileTx.size > 0) {
                beforeFileWrite?.invoke()
                runMigrationTx(client, tenant, "mig-v1-files", fileTx)
            }

            for (chunk in pendingPartRows.chunked(MAX_CHILD_ROWS_PER_TX)) {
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

            if (pendingStatRows.isNotEmpty()) {
                beforeStatsWrite?.invoke()
            }

            var statsTx = HogliteTx()
            var statsTxBytes = 0
            for ((fileId, cs) in pendingStatRows) {
                val lo = cs.lowerBound?.let { Base64.getEncoder().encodeToString(it) }
                val hi = cs.upperBound?.let { Base64.getEncoder().encodeToString(it) }
                val est = 320 + (lo?.length ?: 0) + (hi?.length ?: 0)
                if (statsTx.size >= MAX_CHILD_ROWS_PER_TX ||
                    (statsTx.size > 0 && statsTxBytes + est > MAX_BATCH_EST_BYTES)
                ) {
                    // Guard on the source schema_version captured with this page so a paused
                    // migrator holding pre-promotion bounds cannot overwrite widened bounds.
                    runMigrationTx(
                        client,
                        tenant,
                        "mig-v1-file-stats",
                        statsTx,
                        requiredSchemaVersion = pageSchemaVersion,
                    )
                    statsTx = HogliteTx()
                    statsTxBytes = 0
                }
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
                    lo,
                    hi,
                )
                statsTxBytes += est
            }
            if (statsTx.size > 0) {
                runMigrationTx(
                    client,
                    tenant,
                    "mig-v1-file-stats",
                    statsTx,
                    requiredSchemaVersion = pageSchemaVersion,
                )
            }
        }

        var cursor = Long.MIN_VALUE
        var currentLimit = pageSize.coerceAtLeast(1)
        var pagesCopied = 0
        if (deltaOnly) {
            // Frozen delta catch-up: probe bounded ID pages without reading stats_json/path
            // and fetch/upsert ONLY files that are missing or modified since Phase 1.
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (pagesCopied < maxPages) {
                maybeRenewLease(client, tenant)
                val probeRows =
                    client.query(
                        tenant,
                        "SELECT f.id, " +
                            "(h.data_file_id IS NULL " +
                            "OR h.end_snapshot IS NOT f.end_snapshot " +
                            "OR h.stats_state IS NOT f.stats_state " +
                            "OR h.footer_size IS NOT f.footer_size$missingDiff$quarDiff$splitDiff) AS changed " +
                            "FROM files f " +
                            "LEFT JOIN hog_data_file h ON h.catalog_id = 1 AND h.data_file_id = f.id " +
                            "WHERE f.id > ? " +
                            "AND EXISTS (SELECT 1 FROM hog_table ht " +
                            "WHERE ht.catalog_id = 1 AND ht.table_id = f.table_id) " +
                            "ORDER BY f.id LIMIT ?",
                        listOf(cursor, probeLimit),
                    ).rows
                if (probeRows.isEmpty()) break
                val changedIds = probeRows.filter { it[1].asLong() != 0L }.map { it[0].asLong() }
                if (changedIds.isNotEmpty()) {
                    var offset = 0
                    while (offset < changedIds.size) {
                        val remaining = changedIds.size - offset
                        val (readResults, usedChunk) =
                            readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                                val slice = changedIds.subList(offset, (offset + lim).coerceAtMost(changedIds.size))
                                val idList = slice.joinToString(",")
                                client.readTx(
                                    tenant,
                                    listOf(
                                        HogliteStatement("SELECT schema_version FROM meta WHERE id = 1"),
                                        HogliteStatement("${selectCols}WHERE f.id IN ($idList) ORDER BY f.id"),
                                    ),
                                )
                            }
                        currentLimit = usedChunk.coerceAtLeast(1)
                        val pageSchemaVersion = readResults[0].firstRow()!![0].asLong()
                        val rows = readResults[1].rows
                        if (rows.isNotEmpty()) {
                            writeFileRows(rows, pageSchemaVersion)
                        }
                        offset += usedChunk
                    }
                }
                cursor = probeRows.last()[0].asLong()
                pagesCopied++
                if (probeRows.size < probeLimit) break
            }
            return
        }

        val pageSql =
            "${selectCols}WHERE f.id > ? " +
                "AND EXISTS (SELECT 1 FROM hog_table ht " +
                "WHERE ht.catalog_id = 1 AND ht.table_id = f.table_id) " +
                "ORDER BY f.id LIMIT ?"

        while (pagesCopied < maxPages) {
            val (readResults, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.readTx(
                        tenant,
                        listOf(
                            HogliteStatement("SELECT schema_version FROM meta WHERE id = 1"),
                            HogliteStatement(pageSql, listOf(cursor, lim.toLong())),
                        ),
                    )
                }
            currentLimit = usedLimit
            val pageSchemaVersion = readResults[0].firstRow()!![0].asLong()
            val rows = readResults[1].rows
            if (rows.isEmpty()) break

            writeFileRows(rows, pageSchemaVersion)

            cursor = rows.last()[0].asLong()
            pagesCopied++
            if (rows.size < usedLimit) break
        }
    }

    private fun copyDeleteFiles(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
        deltaOnly: Boolean = false,
        afterPage: ((page: Int) -> Unit)? = null,
    ) {
        if ("dvs" !in legacyTables) return
        val reconcileLimit = pageSize.coerceAtLeast(1).toLong()
        var endCursor = Long.MIN_VALUE
        while (true) {
            val rows =
                client.query(
                    tenant,
                    "SELECT hdf.delete_file_id, " +
                        "(SELECT d.end_snapshot FROM dvs d WHERE d.delete_file_id = hdf.delete_file_id) " +
                        "FROM hog_delete_file hdf " +
                        "WHERE hdf.catalog_id = 1 AND hdf.end_snapshot IS NULL AND hdf.delete_file_id > ? " +
                        "ORDER BY hdf.delete_file_id LIMIT ?",
                    listOf(endCursor, reconcileLimit),
                ).rows
            if (rows.isEmpty()) break
            maybeRenewLease(client, tenant)
            val endedIds = rows.filter { it[1].asLongOrNull() != null }.map { it[0].asLong() }
            if (endedIds.isNotEmpty()) {
                val endTx = HogliteTx()
                endTx.add(
                    """UPDATE hog_delete_file SET end_snapshot = (
                           SELECT d.end_snapshot FROM dvs d WHERE d.delete_file_id = hog_delete_file.delete_file_id
                       )
                       WHERE catalog_id = 1 AND end_snapshot IS NULL
                         AND delete_file_id BETWEEN ? AND ?
                         AND EXISTS (
                             SELECT 1 FROM dvs d
                              WHERE d.delete_file_id = hog_delete_file.delete_file_id
                                AND d.end_snapshot IS NOT NULL
                         )""",
                    endedIds.first(),
                    endedIds.last(),
                )
                runMigrationTx(client, tenant, "mig-v1-dvs-end", endTx)
            }
            endCursor = rows.last()[0].asLong()
            if (rows.size < reconcileLimit) break
        }

        fun writeDvRows(rows: List<List<Any?>>) {
            var tx = HogliteTx()
            var txBytes = 0
            for (r in rows) {
                val dvId = r[0].asLong()
                val tableId = r[1].asLong()
                val dataFileId = r[2].asLong()
                val beginSnap = r[3].asLong()
                val endSnap = r[4].asLongOrNull()
                val path = r[5].asString()
                val rowEstBytes = 640 + path.length
                if (tx.size > 0 && txBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    runMigrationTx(client, tenant, "mig-v1-dvs", tx)
                    tx = HogliteTx()
                    txBytes = 0
                }
                if (endSnap == null) {
                    // Reconcile any predecessor DV that became ended/removed in legacy between pages
                    // in the same atomic transaction before inserting the superseding live DV.
                    tx.add(
                        """UPDATE hog_delete_file
                              SET end_snapshot = (
                                  SELECT d.end_snapshot FROM dvs d
                                   WHERE d.delete_file_id = hog_delete_file.delete_file_id
                              )
                            WHERE catalog_id = 1 AND data_file_id = ? AND delete_file_id <> ?
                              AND end_snapshot IS NULL
                              AND EXISTS (
                                  SELECT 1 FROM dvs d
                                   WHERE d.delete_file_id = hog_delete_file.delete_file_id
                                     AND d.end_snapshot IS NOT NULL
                              )""",
                        dataFileId,
                        dvId,
                    )
                    tx.add(
                        """DELETE FROM hog_delete_file
                            WHERE catalog_id = 1 AND data_file_id = ? AND delete_file_id <> ?
                              AND end_snapshot IS NULL
                              AND NOT EXISTS (
                                  SELECT 1 FROM dvs d
                                   WHERE d.delete_file_id = hog_delete_file.delete_file_id
                              )""",
                        dataFileId,
                        dvId,
                    )
                }
                tx.add(
                    """INSERT INTO hog_delete_file(
                           catalog_id, delete_file_id, table_id, data_file_id,
                           begin_snapshot, end_snapshot, path, file_format,
                           delete_count, file_size_bytes
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, 'puffin-dv', ?, ?)
                       ON CONFLICT(catalog_id, delete_file_id) DO UPDATE SET
                           end_snapshot = excluded.end_snapshot""",
                    CID,
                    dvId,
                    tableId,
                    dataFileId,
                    beginSnap,
                    endSnap,
                    path,
                    r[6].asLong(),
                    r[7].asLong(),
                )
                txBytes += rowEstBytes
            }
            if (tx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-dvs", tx)
            }
        }

        var cursor = Long.MIN_VALUE
        var page = 0
        var currentLimit = pageSize.coerceAtLeast(1)
        if (deltaOnly) {
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (true) {
                maybeRenewLease(client, tenant)
                val probe =
                    client.query(
                        tenant,
                        "SELECT d.delete_file_id, " +
                            "(hdf.delete_file_id IS NULL OR hdf.end_snapshot IS NOT d.end_snapshot) AS changed " +
                            "FROM dvs d " +
                            "LEFT JOIN hog_delete_file hdf " +
                            "ON hdf.catalog_id = 1 AND hdf.delete_file_id = d.delete_file_id " +
                            "WHERE d.delete_file_id > ? " +
                            "AND EXISTS (SELECT 1 FROM hog_table ht " +
                            "WHERE ht.catalog_id = 1 AND ht.table_id = d.table_id) " +
                            "AND EXISTS (SELECT 1 FROM hog_data_file df " +
                            "WHERE df.catalog_id = 1 AND df.data_file_id = d.data_file_id) " +
                            "ORDER BY d.delete_file_id LIMIT ?",
                        listOf(cursor, probeLimit),
                    ).rows
                if (probe.isEmpty()) break
                val changedIds = probe.filter { it[1].asLong() != 0L }.map { it[0].asLong() }
                var offset = 0
                while (offset < changedIds.size) {
                    val remaining = changedIds.size - offset
                    val (res, usedChunk) =
                        readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                            val slice = changedIds.subList(offset, (offset + lim).coerceAtMost(changedIds.size))
                            val idList = slice.joinToString(",")
                            client.query(
                                tenant,
                                "SELECT delete_file_id, table_id, data_file_id, begin_snapshot, end_snapshot, " +
                                    "path, delete_count, file_size_bytes FROM dvs " +
                                    "WHERE delete_file_id IN ($idList) ORDER BY delete_file_id",
                            )
                        }
                    currentLimit = usedChunk.coerceAtLeast(1)
                    if (res.rows.isNotEmpty()) writeDvRows(res.rows)
                    offset += usedChunk
                }
                page++
                afterPage?.invoke(page)
                cursor = probe.last()[0].asLong()
                if (probe.size < probeLimit) break
            }
            return
        }

        while (true) {
            maybeRenewLease(client, tenant)
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.query(
                        tenant,
                        "SELECT d.delete_file_id, d.table_id, d.data_file_id, d.begin_snapshot, d.end_snapshot, " +
                            "d.path, d.delete_count, d.file_size_bytes FROM dvs d " +
                            "WHERE d.delete_file_id > ? " +
                            "AND EXISTS (SELECT 1 FROM hog_table ht " +
                            "WHERE ht.catalog_id = 1 AND ht.table_id = d.table_id) " +
                            "AND EXISTS (SELECT 1 FROM hog_data_file df " +
                            "WHERE df.catalog_id = 1 AND df.data_file_id = d.data_file_id) " +
                            "ORDER BY d.delete_file_id LIMIT ?",
                        listOf(cursor, lim.toLong()),
                    )
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break
            writeDvRows(rows)
            page++
            afterPage?.invoke(page)
            cursor = rows.last()[0].asLong()
            if (rows.size < usedLimit) break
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
               SELECT 1, v.id, v.view_uuid, v.namespace_id, v.name,
                      v.dialect, v.sql_text, v.created_snapshot, v.dropped_snapshot
                 FROM views v
                WHERE EXISTS (
                    SELECT 1 FROM hog_namespace hn WHERE hn.catalog_id = 1 AND hn.namespace_id = v.namespace_id
                )
               ON CONFLICT(catalog_id, view_id) DO UPDATE SET
                   name = excluded.name,
                   dialect = excluded.dialect,
                   sql = excluded.sql,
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
        deltaOnly: Boolean = false,
    ) {
        if ("removals" !in legacyTables) return
        syncRemovalSequence(client, tenant)
        val rCols = colsByTable["removals"] ?: emptySet()
        val schedExpr =
            if ("scheduled_at" in rCols) "COALESCE(scheduled_at, queued_at)" else "queued_at"
        val claimedAtExpr = if ("claimed_at" in rCols) "claimed_at" else "NULL"
        val claimedByExpr = if ("claimed_by" in rCols) "claimed_by" else "NULL"
        val claimDiff =
            if ("claimed_at" in rCols && "claimed_by" in rCols) {
                " OR hfr.claimed_at IS NOT r.claimed_at OR hfr.claimed_by IS NOT r.claimed_by"
            } else {
                ""
            }

        fun writeRemovalRows(rows: List<List<Any?>>) {
            var tx = HogliteTx()
            var txBytes = 0
            for (r in rows) {
                val path = r[1].asString()
                val reason = r[3].asString()
                val rowEstBytes = 384 + path.length + reason.length
                if (tx.size > 0 && txBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    runMigrationTx(client, tenant, "mig-v1-removals", tx)
                    tx = HogliteTx()
                    txBytes = 0
                }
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
                    path,
                    r[2].asString(),
                    reason,
                    r[4].asString(),
                    r[5].asLong(),
                    r[6] as? String,
                    r[7] as? String,
                    r[8] as? String,
                    r[9] as? String,
                    r[10] as? String,
                )
                txBytes += rowEstBytes
            }
            if (tx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-removals", tx)
            }
        }

        var cursor = Long.MIN_VALUE
        var currentLimit = pageSize.coerceAtLeast(1)
        if (deltaOnly) {
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (true) {
                maybeRenewLease(client, tenant)
                val probe =
                    client.query(
                        tenant,
                        "SELECT r.id, " +
                            "(hfr.removal_id IS NULL " +
                            "OR hfr.attempts IS NOT r.attempts " +
                            "OR hfr.drained_at IS NOT r.drained_at " +
                            "OR hfr.drained_outcome IS NOT r.drained_outcome$claimDiff) AS changed " +
                            "FROM removals r " +
                            "LEFT JOIN hog_file_removal hfr ON hfr.catalog_id = 1 AND hfr.removal_id = r.id " +
                            "WHERE r.id > ? ORDER BY r.id LIMIT ?",
                        listOf(cursor, probeLimit),
                    ).rows
                if (probe.isEmpty()) break
                val changedIds = probe.filter { it[1].asLong() != 0L }.map { it[0].asLong() }
                var offset = 0
                while (offset < changedIds.size) {
                    val remaining = changedIds.size - offset
                    val (res, usedChunk) =
                        readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                            val slice = changedIds.subList(offset, (offset + lim).coerceAtMost(changedIds.size))
                            val idList = slice.joinToString(",")
                            client.query(
                                tenant,
                                "SELECT id, path, file_kind, reason, $schedExpr, attempts, last_attempt_at, " +
                                    "drained_at, drained_outcome, $claimedAtExpr, $claimedByExpr " +
                                    "FROM removals WHERE id IN ($idList) ORDER BY id",
                            )
                        }
                    currentLimit = usedChunk.coerceAtLeast(1)
                    if (res.rows.isNotEmpty()) writeRemovalRows(res.rows)
                    offset += usedChunk
                }
                cursor = probe.last()[0].asLong()
                if (probe.size < probeLimit) break
            }
            return
        }

        while (true) {
            maybeRenewLease(client, tenant)
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.query(
                        tenant,
                        "SELECT id, path, file_kind, reason, $schedExpr, attempts, last_attempt_at, " +
                            "drained_at, drained_outcome, $claimedAtExpr, $claimedByExpr " +
                            "FROM removals WHERE id > ? ORDER BY id LIMIT ?",
                        listOf(cursor, lim.toLong()),
                    )
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break
            writeRemovalRows(rows)
            cursor = rows.last()[0].asLong()
            if (rows.size < usedLimit) break
        }
    }

    /**
     * Carry `removals`' AUTOINCREMENT high-water mark (`sqlite_sequence`) to
     * `hog_file_removal`, never lowering it. Copying rows with explicit ids
     * leaves the destination's mark at the highest id COPIED, but the drained
     * ledger purge deletes rows, the newest included, and a containment mark's
     * race arm reads only ids above its watermark (`HogliteSchema`'s `removals`),
     * so an id issued and purged before the migration must not be issued again.
     * Rerun on every attempt (a frozen catch-up included);
     * [verifyBoundedMetadataTables] checks it under the freeze. `removals` is
     * the only legacy AUTOINCREMENT table: `maintenance_runs` reuses ids already,
     * so there is no mark to carry for `hog_maintenance_run`.
     */
    private fun syncRemovalSequence(
        client: HogliteClient,
        tenant: String,
    ) {
        val tx = HogliteTx()
        tx.add(
            "UPDATE sqlite_sequence SET seq = (SELECT seq FROM sqlite_sequence WHERE name = 'removals') " +
                "WHERE name = 'hog_file_removal' " +
                "AND seq < (SELECT seq FROM sqlite_sequence WHERE name = 'removals')",
        )
        tx.add(
            "INSERT INTO sqlite_sequence(name, seq) " +
                "SELECT 'hog_file_removal', seq FROM sqlite_sequence WHERE name = 'removals' " +
                "AND NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'hog_file_removal')",
        )
        runMigrationTx(client, tenant, "mig-v1-removal-seq", tx)
    }

    private fun copyMaintenanceRuns(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
        deltaOnly: Boolean = false,
    ) {
        if ("maintenance_runs" !in legacyTables) return

        fun writeRunRows(rows: List<List<Any?>>) {
            var tx = HogliteTx()
            var txBytes = 0
            for (r in rows) {
                val errorText = r[6] as? String
                val resultJson = r[7] as? String
                val rowEstBytes = 384 + (errorText?.length ?: 0) + (resultJson?.length ?: 0)
                if (tx.size > 0 && txBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    runMigrationTx(client, tenant, "mig-v1-maint-runs", tx)
                    tx = HogliteTx()
                    txBytes = 0
                }
                // Legacy maintenance_runs.id is plain INTEGER PRIMARY KEY (not AUTOINCREMENT),
                // so a cleanup purge + new run can reuse an ID; refresh all fields on conflict.
                tx.add(
                    """INSERT INTO hog_maintenance_run(
                           run_id, catalog_id, task, run_trigger, started_at, finished_at,
                           status, error, result
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(run_id) DO UPDATE SET
                           task = excluded.task,
                           run_trigger = excluded.run_trigger,
                           started_at = excluded.started_at,
                           finished_at = excluded.finished_at,
                           status = excluded.status,
                           error = excluded.error,
                           result = excluded.result""",
                    r[0].asLong(),
                    CID,
                    r[1].asString(),
                    r[2].asString(),
                    r[3].asString(),
                    r[4].asString(),
                    r[5].asString(),
                    errorText,
                    resultJson,
                )
                txBytes += rowEstBytes
            }
            if (tx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-maint-runs", tx)
            }
        }

        var cursor = Long.MIN_VALUE
        var currentLimit = pageSize.coerceAtLeast(1)
        if (deltaOnly) {
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (true) {
                maybeRenewLease(client, tenant)
                val probe =
                    client.query(
                        tenant,
                        "SELECT mr.id, " +
                            "(hmr.run_id IS NULL " +
                            "OR hmr.task IS NOT mr.task " +
                            "OR hmr.started_at IS NOT mr.started_at " +
                            "OR hmr.status IS NOT mr.status) AS changed " +
                            "FROM maintenance_runs mr " +
                            "LEFT JOIN hog_maintenance_run hmr ON hmr.catalog_id = 1 AND hmr.run_id = mr.id " +
                            "WHERE mr.id > ? ORDER BY mr.id LIMIT ?",
                        listOf(cursor, probeLimit),
                    ).rows
                if (probe.isEmpty()) break
                val changedIds = probe.filter { it[1].asLong() != 0L }.map { it[0].asLong() }
                var offset = 0
                while (offset < changedIds.size) {
                    val remaining = changedIds.size - offset
                    val (res, usedChunk) =
                        readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                            val slice = changedIds.subList(offset, (offset + lim).coerceAtMost(changedIds.size))
                            val idList = slice.joinToString(",")
                            client.query(
                                tenant,
                                "SELECT id, task, run_trigger, started_at, finished_at, status, error, result_json " +
                                    "FROM maintenance_runs WHERE id IN ($idList) ORDER BY id",
                            )
                        }
                    currentLimit = usedChunk.coerceAtLeast(1)
                    if (res.rows.isNotEmpty()) writeRunRows(res.rows)
                    offset += usedChunk
                }
                cursor = probe.last()[0].asLong()
                if (probe.size < probeLimit) break
            }
            return
        }

        while (true) {
            maybeRenewLease(client, tenant)
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    client.query(
                        tenant,
                        "SELECT id, task, run_trigger, started_at, finished_at, status, error, result_json " +
                            "FROM maintenance_runs WHERE id > ? ORDER BY id LIMIT ?",
                        listOf(cursor, lim.toLong()),
                    )
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break
            writeRunRows(rows)
            cursor = rows.last()[0].asLong()
            if (rows.size < usedLimit) break
        }
    }

    /**
     * Paged copy of `table_creations` -> `hog_table_creation`, keyed on
     * `operation`. A staged create carries its whole file list in `files_json`
     * (and its definition in `definition_json`), so a few rows can be many MiB:
     * each transaction copies a run of operations whose summed lengths stay
     * under [MAX_BATCH_EST_BYTES] (one oversized row goes alone), read from a
     * key-only page of [pageSize] rows.
     */
    private fun copyTableCreations(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        if ("table_creations" !in legacyTables) return
        val limit = pageSize.coerceAtLeast(1)
        val keySql =
            "SELECT operation, COALESCE(length(CAST(files_json AS BLOB)), 0) + " +
                "COALESCE(length(CAST(definition_json AS BLOB)), 0) " +
                "FROM table_creations"
        var cursor: String? = null
        while (true) {
            maybeRenewLease(client, tenant)
            val rows =
                if (cursor == null) {
                    client.query(tenant, "$keySql ORDER BY operation LIMIT ?", listOf(limit.toLong())).rows
                } else {
                    client.query(
                        tenant,
                        "$keySql WHERE operation > ? ORDER BY operation LIMIT ?",
                        listOf(cursor, limit.toLong()),
                    ).rows
                }
            if (rows.isEmpty()) break
            var chunkStart = 0
            var chunkBytes = 0L
            for (i in rows.indices) {
                val bytes = rows[i][1].asLong()
                if (i > chunkStart && chunkBytes + bytes > MAX_BATCH_EST_BYTES) {
                    copyTableCreationRange(client, tenant, rows[chunkStart][0].asString(), rows[i - 1][0].asString())
                    chunkStart = i
                    chunkBytes = 0L
                }
                chunkBytes += bytes
            }
            copyTableCreationRange(client, tenant, rows[chunkStart][0].asString(), rows.last()[0].asString())
            cursor = rows.last()[0].asString()
            if (rows.size < limit) break
        }
    }

    private fun copyTableCreationRange(
        client: HogliteClient,
        tenant: String,
        lo: String,
        hi: String,
    ) {
        val tx = HogliteTx()
        tx.add(
            """INSERT INTO hog_table_creation(
                   catalog_id, operation_id, namespace_id, definition, table_uuid, write_path,
                   state, expires_at, files, snapshot_id, schema_version, reason
               )
               SELECT 1, operation, namespace_id, definition_json, table_uuid, write_path,
                      state, expires_at, files_json, snapshot_id, schema_version, reason
                 FROM table_creations WHERE operation BETWEEN ? AND ?
               ON CONFLICT(catalog_id, operation_id) DO UPDATE SET
                   state = excluded.state,
                   expires_at = excluded.expires_at,
                   files = excluded.files,
                   snapshot_id = excluded.snapshot_id,
                   schema_version = excluded.schema_version,
                   reason = excluded.reason""",
            lo,
            hi,
        )
        runMigrationTx(client, tenant, "mig-v1-table-creations", tx)
    }

    /**
     * Paged copy of `receipts` (+ optional `receipt_ended`) -> `hog_commit_receipt`,
     * converting legacy hex SHA-256 fingerprints into base64 so shared
     * `MetadataRow.bytesOrNull("fingerprint")` returns the exact original digest.
     */
    private fun copyCommitReceipts(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
        deltaOnly: Boolean = false,
    ) {
        if ("receipts" !in legacyTables) return
        val joinEnded =
            if ("receipt_ended" in legacyTables) {
                "LEFT JOIN receipt_ended re ON re.idempotency_key = r.idempotency_key"
            } else {
                ""
            }
        val endedExpr = if ("receipt_ended" in legacyTables) "re.ended_files" else "NULL"

        fun writeReceiptRows(rows: List<List<Any?>>) {
            var tx = HogliteTx()
            var txBytes = 0
            for (r in rows) {
                val key = r[0].asString()
                val fp = hexFingerprintToBase64(r[1] as? String)
                val rowEstBytes = 320 + key.length + (fp?.length ?: 0)
                if (tx.size > 0 && txBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    runMigrationTx(client, tenant, "mig-v1-receipts", tx)
                    tx = HogliteTx()
                    txBytes = 0
                }
                tx.add(
                    """INSERT INTO hog_commit_receipt(
                           catalog_id, idempotency_key, request, fingerprint,
                           snapshot_id, schema_version, created_at, ended_files
                       ) VALUES (?, ?, NULL, ?, ?, ?, ?, ?)
                       ON CONFLICT(catalog_id, idempotency_key) DO UPDATE SET
                           fingerprint = excluded.fingerprint,
                           snapshot_id = excluded.snapshot_id,
                           schema_version = excluded.schema_version,
                           created_at = excluded.created_at,
                           ended_files = excluded.ended_files""",
                    CID,
                    key,
                    fp,
                    r[2].asLong(),
                    r[3].asLong(),
                    r[4].asString(),
                    r[5].asLongOrNull(),
                )
                txBytes += rowEstBytes
            }
            if (tx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-receipts", tx)
            }
        }

        var cursor: String? = null
        var currentLimit = pageSize.coerceAtLeast(1)
        if (deltaOnly) {
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (true) {
                maybeRenewLease(client, tenant)
                val probe =
                    if (cursor == null) {
                        client.query(
                            tenant,
                            "SELECT r.idempotency_key, " +
                                "(hcr.idempotency_key IS NULL " +
                                "OR hcr.snapshot_id IS NOT r.snapshot_id " +
                                "OR hcr.schema_version IS NOT r.schema_version " +
                                "OR hcr.created_at IS NOT r.created_at) AS changed " +
                                "FROM receipts r " +
                                "LEFT JOIN hog_commit_receipt hcr " +
                                "ON hcr.catalog_id = 1 AND hcr.idempotency_key = r.idempotency_key " +
                                "ORDER BY r.idempotency_key LIMIT ?",
                            listOf(probeLimit),
                        ).rows
                    } else {
                        client.query(
                            tenant,
                            "SELECT r.idempotency_key, " +
                                "(hcr.idempotency_key IS NULL " +
                                "OR hcr.snapshot_id IS NOT r.snapshot_id " +
                                "OR hcr.schema_version IS NOT r.schema_version " +
                                "OR hcr.created_at IS NOT r.created_at) AS changed " +
                                "FROM receipts r " +
                                "LEFT JOIN hog_commit_receipt hcr " +
                                "ON hcr.catalog_id = 1 AND hcr.idempotency_key = r.idempotency_key " +
                                "WHERE r.idempotency_key > ? ORDER BY r.idempotency_key LIMIT ?",
                            listOf(cursor, probeLimit),
                        ).rows
                    }
                if (probe.isEmpty()) break
                val changedKeys = probe.filter { it[1].asLong() != 0L }.map { it[0].asString() }
                var offset = 0
                while (offset < changedKeys.size) {
                    val remaining = changedKeys.size - offset
                    val (res, usedChunk) =
                        readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                            val slice = changedKeys.subList(offset, (offset + lim).coerceAtMost(changedKeys.size))
                            val ph = slice.joinToString(",") { "?" }
                            client.query(
                                tenant,
                                "SELECT r.idempotency_key, r.fingerprint, r.snapshot_id, r.schema_version, " +
                                    "r.created_at, $endedExpr FROM receipts r $joinEnded " +
                                    "WHERE r.idempotency_key IN ($ph) ORDER BY r.idempotency_key",
                                slice,
                            )
                        }
                    currentLimit = usedChunk.coerceAtLeast(1)
                    if (res.rows.isNotEmpty()) writeReceiptRows(res.rows)
                    offset += usedChunk
                }
                cursor = probe.last()[0].asString()
                if (probe.size < probeLimit) break
            }
            return
        }

        while (true) {
            maybeRenewLease(client, tenant)
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    if (cursor == null) {
                        client.query(
                            tenant,
                            "SELECT r.idempotency_key, r.fingerprint, r.snapshot_id, r.schema_version, " +
                                "r.created_at, $endedExpr FROM receipts r $joinEnded " +
                                "ORDER BY r.idempotency_key LIMIT ?",
                            listOf(lim.toLong()),
                        )
                    } else {
                        client.query(
                            tenant,
                            "SELECT r.idempotency_key, r.fingerprint, r.snapshot_id, r.schema_version, " +
                                "r.created_at, $endedExpr FROM receipts r $joinEnded " +
                                "WHERE r.idempotency_key > ? ORDER BY r.idempotency_key LIMIT ?",
                            listOf(cursor, lim.toLong()),
                        )
                    }
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break
            writeReceiptRows(rows)
            cursor = rows.last()[0].asString()
            if (rows.size < usedLimit) break
        }
    }

    private fun copyUploads(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
        deltaOnly: Boolean = false,
    ) {
        if ("uploads" !in legacyTables) return

        fun writeUploadRows(rows: List<List<Any?>>) {
            var tx = HogliteTx()
            var txBytes = 0
            for (r in rows) {
                val uploadId = r[0].asString()
                val prefix = r[2].asString()
                val path = r[3].asString()
                val rowEstBytes = 384 + uploadId.length + prefix.length + path.length
                if (tx.size > 0 && txBytes + rowEstBytes > MAX_BATCH_EST_BYTES) {
                    runMigrationTx(client, tenant, "mig-v1-uploads", tx)
                    tx = HogliteTx()
                    txBytes = 0
                }
                tx.add(
                    """INSERT INTO hog_upload(
                           catalog_id, upload_id, owner, prefix, path,
                           file_kind, state, expires_at, last_scheduled_at
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(catalog_id, upload_id) DO UPDATE SET
                           state = excluded.state,
                           expires_at = excluded.expires_at,
                           last_scheduled_at = excluded.last_scheduled_at""",
                    CID,
                    uploadId,
                    r[1].asString(),
                    prefix,
                    path,
                    r[4].asString(),
                    r[5].asString(),
                    r[6].asString(),
                    r[7] as? String,
                )
                txBytes += rowEstBytes
            }
            if (tx.size > 0) {
                runMigrationTx(client, tenant, "mig-v1-uploads", tx)
            }
        }

        var cursor: String? = null
        var currentLimit = pageSize.coerceAtLeast(1)
        if (deltaOnly) {
            val probeLimit = pageSize.coerceAtLeast(1).toLong()
            while (true) {
                maybeRenewLease(client, tenant)
                val probe =
                    if (cursor == null) {
                        client.query(
                            tenant,
                            "SELECT u.upload_id, " +
                                "(hu.upload_id IS NULL " +
                                "OR hu.state IS NOT u.state " +
                                "OR hu.expires_at IS NOT u.expires_at " +
                                "OR hu.last_scheduled_at IS NOT u.scheduled_at) AS changed " +
                                "FROM uploads u " +
                                "LEFT JOIN hog_upload hu ON hu.catalog_id = 1 AND hu.upload_id = u.upload_id " +
                                "ORDER BY u.upload_id LIMIT ?",
                            listOf(probeLimit),
                        ).rows
                    } else {
                        client.query(
                            tenant,
                            "SELECT u.upload_id, " +
                                "(hu.upload_id IS NULL " +
                                "OR hu.state IS NOT u.state " +
                                "OR hu.expires_at IS NOT u.expires_at " +
                                "OR hu.last_scheduled_at IS NOT u.scheduled_at) AS changed " +
                                "FROM uploads u " +
                                "LEFT JOIN hog_upload hu ON hu.catalog_id = 1 AND hu.upload_id = u.upload_id " +
                                "WHERE u.upload_id > ? ORDER BY u.upload_id LIMIT ?",
                            listOf(cursor, probeLimit),
                        ).rows
                    }
                if (probe.isEmpty()) break
                val changedIds = probe.filter { it[1].asLong() != 0L }.map { it[0].asString() }
                var offset = 0
                while (offset < changedIds.size) {
                    val remaining = changedIds.size - offset
                    val (res, usedChunk) =
                        readWithShrinkingPage(currentLimit.coerceAtMost(remaining)) { lim ->
                            val slice = changedIds.subList(offset, (offset + lim).coerceAtMost(changedIds.size))
                            val ph = slice.joinToString(",") { "?" }
                            client.query(
                                tenant,
                                "SELECT upload_id, owner, prefix, path, file_kind, state, expires_at, scheduled_at " +
                                    "FROM uploads WHERE upload_id IN ($ph) ORDER BY upload_id",
                                slice,
                            )
                        }
                    currentLimit = usedChunk.coerceAtLeast(1)
                    if (res.rows.isNotEmpty()) writeUploadRows(res.rows)
                    offset += usedChunk
                }
                cursor = probe.last()[0].asString()
                if (probe.size < probeLimit) break
            }
            return
        }

        while (true) {
            maybeRenewLease(client, tenant)
            val (res, usedLimit) =
                readWithShrinkingPage(currentLimit) { lim ->
                    if (cursor == null) {
                        client.query(
                            tenant,
                            "SELECT upload_id, owner, prefix, path, file_kind, state, expires_at, scheduled_at " +
                                "FROM uploads ORDER BY upload_id LIMIT ?",
                            listOf(lim.toLong()),
                        )
                    } else {
                        client.query(
                            tenant,
                            "SELECT upload_id, owner, prefix, path, file_kind, state, expires_at, scheduled_at " +
                                "FROM uploads WHERE upload_id > ? ORDER BY upload_id LIMIT ?",
                            listOf(cursor, lim.toLong()),
                        )
                    }
                }
            currentLimit = usedLimit
            val rows = res.rows
            if (rows.isEmpty()) break
            writeUploadRows(rows)
            cursor = rows.last()[0].asString()
            if (rows.size < usedLimit) break
        }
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
     * When retrying after a concurrent legacy delete (expiry purging ended
     * version rows, files, DVs, snapshots, views, or cleanup purging ledger
     * rows), prune rows from every converged table that no longer exist in the
     * corresponding legacy table before re-copying.
     */
    private fun pruneOrphanedConvergedRows(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        pageSize: Int,
    ) {
        val pruneLimit = pageSize.coerceAtLeast(1).toLong()
        // Page the unbounded manifest tables (hog_delete_file, hog_data_file) by destination
        // key range so large resumed migrations never cross hoglited's write deadline.
        if ("dvs" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                val rows =
                    client.query(
                        tenant,
                        "SELECT hdf.delete_file_id, " +
                            "EXISTS (SELECT 1 FROM dvs d WHERE d.delete_file_id = hdf.delete_file_id) " +
                            "FROM hog_delete_file hdf " +
                            "WHERE hdf.catalog_id = 1 AND hdf.delete_file_id > ? " +
                            "ORDER BY hdf.delete_file_id LIMIT ?",
                        listOf(cursor, pruneLimit),
                    ).rows
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanIds = rows.filter { it[1].asLong() == 0L }.map { it[0].asLong() }
                if (orphanIds.isNotEmpty()) {
                    val dvTx = HogliteTx()
                    dvTx.add(
                        "DELETE FROM hog_delete_file WHERE catalog_id = 1 AND delete_file_id BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM dvs d " +
                            "WHERE d.delete_file_id = hog_delete_file.delete_file_id)",
                        orphanIds.first(),
                        orphanIds.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-dvs", dvTx)
                }
                cursor = rows.last()[0].asLong()
                if (rows.size < pruneLimit) break
            }
        }
        if ("files" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                val rows =
                    client.query(
                        tenant,
                        "SELECT df.data_file_id, " +
                            "EXISTS (SELECT 1 FROM files f WHERE f.id = df.data_file_id) " +
                            "FROM hog_data_file df " +
                            "WHERE df.catalog_id = 1 AND df.data_file_id > ? " +
                            "ORDER BY df.data_file_id LIMIT ?",
                        listOf(cursor, pruneLimit),
                    ).rows
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanIds = rows.filter { it[1].asLong() == 0L }.map { it[0].asLong() }
                if (orphanIds.isNotEmpty()) {
                    val fileTx = HogliteTx()
                    fileTx.add(
                        "DELETE FROM hog_data_file WHERE catalog_id = 1 AND data_file_id BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM files f WHERE f.id = hog_data_file.data_file_id)",
                        orphanIds.first(),
                        orphanIds.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-files", fileTx)
                }
                cursor = rows.last()[0].asLong()
                if (rows.size < pruneLimit) break
            }
        }
        if ("removals" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                val rows =
                    client.query(
                        tenant,
                        "SELECT hfr.removal_id, " +
                            "EXISTS (SELECT 1 FROM removals r WHERE r.id = hfr.removal_id) " +
                            "FROM hog_file_removal hfr " +
                            "WHERE hfr.catalog_id = 1 AND hfr.removal_id > ? " +
                            "ORDER BY hfr.removal_id LIMIT ?",
                        listOf(cursor, pruneLimit),
                    ).rows
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanIds = rows.filter { it[1].asLong() == 0L }.map { it[0].asLong() }
                if (orphanIds.isNotEmpty()) {
                    val remTx = HogliteTx()
                    remTx.add(
                        "DELETE FROM hog_file_removal WHERE catalog_id = 1 AND removal_id BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM removals r WHERE r.id = hog_file_removal.removal_id)",
                        orphanIds.first(),
                        orphanIds.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-removals", remTx)
                }
                cursor = rows.last()[0].asLong()
                if (rows.size < pruneLimit) break
            }
        }
        if ("snapshots" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                val rows =
                    client.query(
                        tenant,
                        "SELECT hs.snapshot_id, " +
                            "EXISTS (SELECT 1 FROM snapshots s WHERE s.id = hs.snapshot_id) " +
                            "FROM hog_snapshot hs " +
                            "WHERE hs.catalog_id = 1 AND hs.snapshot_id > ? " +
                            "ORDER BY hs.snapshot_id LIMIT ?",
                        listOf(cursor, pruneLimit),
                    ).rows
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanIds = rows.filter { it[1].asLong() == 0L }.map { it[0].asLong() }
                if (orphanIds.isNotEmpty()) {
                    val snapTx = HogliteTx()
                    snapTx.add(
                        "DELETE FROM hog_snapshot WHERE catalog_id = 1 AND snapshot_id BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM snapshots s WHERE s.id = hog_snapshot.snapshot_id)",
                        orphanIds.first(),
                        orphanIds.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-snapshots", snapTx)
                }
                cursor = rows.last()[0].asLong()
                if (rows.size < pruneLimit) break
            }
        }
        if ("maintenance_runs" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                val rows =
                    client.query(
                        tenant,
                        "SELECT hmr.run_id, " +
                            "EXISTS (SELECT 1 FROM maintenance_runs mr WHERE mr.id = hmr.run_id) " +
                            "FROM hog_maintenance_run hmr " +
                            "WHERE hmr.catalog_id = 1 AND hmr.run_id > ? " +
                            "ORDER BY hmr.run_id LIMIT ?",
                        listOf(cursor, pruneLimit),
                    ).rows
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanIds = rows.filter { it[1].asLong() == 0L }.map { it[0].asLong() }
                if (orphanIds.isNotEmpty()) {
                    val mrTx = HogliteTx()
                    mrTx.add(
                        "DELETE FROM hog_maintenance_run WHERE catalog_id = 1 AND run_id BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM maintenance_runs mr " +
                            "WHERE mr.id = hog_maintenance_run.run_id)",
                        orphanIds.first(),
                        orphanIds.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-maint-runs", mrTx)
                }
                cursor = rows.last()[0].asLong()
                if (rows.size < pruneLimit) break
            }
        }
        if ("receipts" in legacyTables) {
            var cursor: String? = null
            while (true) {
                val rows =
                    if (cursor == null) {
                        client.query(
                            tenant,
                            "SELECT hcr.idempotency_key, " +
                                "EXISTS (SELECT 1 FROM receipts r WHERE r.idempotency_key = hcr.idempotency_key) " +
                                "FROM hog_commit_receipt hcr " +
                                "WHERE hcr.catalog_id = 1 ORDER BY hcr.idempotency_key LIMIT ?",
                            listOf(pruneLimit),
                        ).rows
                    } else {
                        client.query(
                            tenant,
                            "SELECT hcr.idempotency_key, " +
                                "EXISTS (SELECT 1 FROM receipts r WHERE r.idempotency_key = hcr.idempotency_key) " +
                                "FROM hog_commit_receipt hcr " +
                                "WHERE hcr.catalog_id = 1 AND hcr.idempotency_key > ? " +
                                "ORDER BY hcr.idempotency_key LIMIT ?",
                            listOf(cursor, pruneLimit),
                        ).rows
                    }
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanKeys = rows.filter { it[1].asLong() == 0L }.map { it[0].asString() }
                if (orphanKeys.isNotEmpty()) {
                    val rcTx = HogliteTx()
                    rcTx.add(
                        "DELETE FROM hog_commit_receipt WHERE catalog_id = 1 " +
                            "AND idempotency_key BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM receipts r " +
                            "WHERE r.idempotency_key = hog_commit_receipt.idempotency_key)",
                        orphanKeys.first(),
                        orphanKeys.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-receipts", rcTx)
                }
                cursor = rows.last()[0].asString()
                if (rows.size < pruneLimit) break
            }
        }
        if ("uploads" in legacyTables) {
            var cursor: String? = null
            while (true) {
                val rows =
                    if (cursor == null) {
                        client.query(
                            tenant,
                            "SELECT hu.upload_id, " +
                                "EXISTS (SELECT 1 FROM uploads u WHERE u.upload_id = hu.upload_id) " +
                                "FROM hog_upload hu " +
                                "WHERE hu.catalog_id = 1 ORDER BY hu.upload_id LIMIT ?",
                            listOf(pruneLimit),
                        ).rows
                    } else {
                        client.query(
                            tenant,
                            "SELECT hu.upload_id, " +
                                "EXISTS (SELECT 1 FROM uploads u WHERE u.upload_id = hu.upload_id) " +
                                "FROM hog_upload hu " +
                                "WHERE hu.catalog_id = 1 AND hu.upload_id > ? " +
                                "ORDER BY hu.upload_id LIMIT ?",
                            listOf(cursor, pruneLimit),
                        ).rows
                    }
                if (rows.isEmpty()) break
                maybeRenewLease(client, tenant)
                val orphanIds = rows.filter { it[1].asLong() == 0L }.map { it[0].asString() }
                if (orphanIds.isNotEmpty()) {
                    val upTx = HogliteTx()
                    upTx.add(
                        "DELETE FROM hog_upload WHERE catalog_id = 1 " +
                            "AND upload_id BETWEEN ? AND ? " +
                            "AND NOT EXISTS (SELECT 1 FROM uploads u " +
                            "WHERE u.upload_id = hog_upload.upload_id)",
                        orphanIds.first(),
                        orphanIds.last(),
                    )
                    runMigrationTx(client, tenant, "mig-v1-prune-uploads", upTx)
                }
                cursor = rows.last()[0].asString()
                if (rows.size < pruneLimit) break
            }
        }

        if ("columns" in legacyTables) {
            // Paged by table id like copyColumns, for the same reason (row count = width x history).
            forEachTableIdPage(
                client,
                tenant,
                "SELECT DISTINCT table_id FROM hog_column WHERE catalog_id = 1 AND table_id > ?",
                pageSize,
            ) { lo, hi ->
                val colTx = HogliteTx()
                colTx.add(
                    "DELETE FROM hog_column WHERE catalog_id = 1 AND table_id BETWEEN ? AND ? " +
                        "AND NOT EXISTS (SELECT 1 FROM columns c " +
                        "WHERE c.table_id = hog_column.table_id " +
                        "AND c.field_id = hog_column.field_id " +
                        "AND c.begin_snapshot = hog_column.begin_snapshot)",
                    lo,
                    hi,
                )
                runMigrationTx(client, tenant, "mig-v1-prune-columns", colTx)
            }
        }

        val tx = HogliteTx()
        if ("table_versions" in legacyTables) {
            tx.add(
                "DELETE FROM hog_table_version WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM table_versions tv " +
                    "WHERE tv.table_id = hog_table_version.table_id " +
                    "AND tv.begin_snapshot = hog_table_version.begin_snapshot)",
            )
        }
        if ("partition_specs" in legacyTables) {
            tx.add(
                "DELETE FROM hog_partition_spec WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM partition_specs ps " +
                    "WHERE ps.table_id = hog_partition_spec.table_id " +
                    "AND ps.spec_id = hog_partition_spec.spec_id)",
            )
        }
        if ("sort_specs" in legacyTables) {
            tx.add(
                "DELETE FROM hog_sort_spec WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM sort_specs ss " +
                    "WHERE ss.table_id = hog_sort_spec.table_id " +
                    "AND ss.spec_id = hog_sort_spec.sort_id)",
            )
        }
        if ("table_layouts" in legacyTables) {
            tx.add(
                "DELETE FROM hog_table_layout WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM table_layouts tl " +
                    "WHERE tl.table_id = hog_table_layout.table_id " +
                    "AND tl.begin_snapshot = hog_table_layout.begin_snapshot)",
            )
        }
        if ("views" in legacyTables) {
            tx.add("DELETE FROM hog_view WHERE catalog_id = 1 AND view_id NOT IN (SELECT id FROM views)")
        }
        if ("tables" in legacyTables) {
            tx.add("DELETE FROM hog_table WHERE catalog_id = 1 AND table_id NOT IN (SELECT id FROM tables)")
        }
        if ("offsets" in legacyTables) {
            tx.add(
                "DELETE FROM hog_consumer_offset WHERE catalog_id = 1 " +
                    "AND NOT EXISTS (SELECT 1 FROM offsets o " +
                    "WHERE o.consumer_id = hog_consumer_offset.consumer_id " +
                    "AND o.table_uuid = hog_consumer_offset.table_uuid)",
            )
        }
        if ("table_creations" in legacyTables) {
            tx.add(
                "DELETE FROM hog_table_creation WHERE catalog_id = 1 " +
                    "AND operation_id NOT IN (SELECT operation FROM table_creations)",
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
     * Phase 3: verify parity across every legacy table while legacy writes are
     * frozen (`meta.dropping = 2`), so [finalizeMigrationToV1] checks only the
     * single `meta` row.
     *
     * Every growable table (`files`, `dvs`, `removals`, `snapshots`, `changes`,
     * `receipts`, `maintenance_runs`, `uploads`) is verified in both directions
     * in bounded [pageSize] pages with periodic lease renewal, on the columns
     * the copy can change; bounded metadata tables
     * ([verifyBoundedMetadataTables]) by row count plus a column comparison
     * per table, one read-only statement each.
     */
    private fun verifyFrozenParityPaged(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
        pageSize: Int,
        onVerifyPage: (() -> Unit)? = null,
    ) {
        val verifyPageSize = pageSize.coerceAtLeast(1).toLong()
        if ("files" in legacyTables) {
            val fCols = colsByTable["files"] ?: emptySet()
            val missingDiff =
                if ("missing_field_ids" in fCols) " OR h.missing_field_ids IS NOT f.missing_field_ids" else ""
            val quarDiff =
                if ("prefix_quarantined" in fCols) " OR h.prefix_quarantined IS NOT f.prefix_quarantined" else ""
            val splitDiff =
                if ("split_offsets_json" in fCols) " OR h.split_offsets IS NOT f.split_offsets_json" else ""
            var cursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(id), ?),
                                  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT f.id,
                                        (h.data_file_id IS NULL
                                         OR h.end_snapshot IS NOT f.end_snapshot
                                         OR h.stats_state IS NOT f.stats_state
                                         OR h.footer_size IS NOT f.footer_size$missingDiff$quarDiff$splitDiff)
                                        AS mismatch
                                   FROM files f
                                   LEFT JOIN hog_data_file h
                                     ON h.catalog_id = 1 AND h.data_file_id = f.id
                                  WHERE f.id > ?
                                  ORDER BY f.id LIMIT ?
                             )""",
                        listOf(cursor, cursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("files drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asLong()
                if (count < verifyPageSize) break
            }

            var destCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(data_file_id), ?),
                                  SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT h.data_file_id,
                                        (f.id IS NULL) AS missing
                                   FROM hog_data_file h
                                   LEFT JOIN files f ON f.id = h.data_file_id
                                  WHERE h.catalog_id = 1 AND h.data_file_id > ?
                                  ORDER BY h.data_file_id LIMIT ?
                             )""",
                        listOf(destCursor, destCursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException("extra hog_data_file rows detected during paged verification")
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asLong()
                if (count < verifyPageSize) break
            }
        }

        if ("dvs" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(delete_file_id), ?),
                                  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT d.delete_file_id,
                                        (h.delete_file_id IS NULL
                                         OR h.end_snapshot IS NOT d.end_snapshot) AS mismatch
                                   FROM dvs d
                                   LEFT JOIN hog_delete_file h
                                     ON h.catalog_id = 1 AND h.delete_file_id = d.delete_file_id
                                  WHERE d.delete_file_id > ?
                                  ORDER BY d.delete_file_id LIMIT ?
                             )""",
                        listOf(cursor, cursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("dvs drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asLong()
                if (count < verifyPageSize) break
            }

            var destCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(delete_file_id), ?),
                                  SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT h.delete_file_id,
                                        (d.delete_file_id IS NULL) AS missing
                                   FROM hog_delete_file h
                                   LEFT JOIN dvs d ON d.delete_file_id = h.delete_file_id
                                  WHERE h.catalog_id = 1 AND h.delete_file_id > ?
                                  ORDER BY h.delete_file_id LIMIT ?
                             )""",
                        listOf(destCursor, destCursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException(
                        "extra hog_delete_file rows detected during paged verification",
                    )
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asLong()
                if (count < verifyPageSize) break
            }
        }

        if ("removals" in legacyTables) {
            val rCols = colsByTable["removals"] ?: emptySet()
            val claimDiff =
                if ("claimed_at" in rCols && "claimed_by" in rCols) {
                    " OR h.claimed_at IS NOT r.claimed_at OR h.claimed_by IS NOT r.claimed_by"
                } else {
                    ""
                }
            var cursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(id), ?),
                                  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT r.id,
                                        (h.removal_id IS NULL
                                         OR h.attempts IS NOT r.attempts
                                         OR h.drained_at IS NOT r.drained_at
                                         OR h.drained_outcome IS NOT r.drained_outcome$claimDiff) AS mismatch
                                   FROM removals r
                                   LEFT JOIN hog_file_removal h
                                     ON h.catalog_id = 1 AND h.removal_id = r.id
                                  WHERE r.id > ?
                                  ORDER BY r.id LIMIT ?
                             )""",
                        listOf(cursor, cursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("removals drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asLong()
                if (count < verifyPageSize) break
            }

            var destCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(removal_id), ?),
                                  SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT h.removal_id,
                                        (r.id IS NULL) AS missing
                                   FROM hog_file_removal h
                                   LEFT JOIN removals r ON r.id = h.removal_id
                                  WHERE h.catalog_id = 1 AND h.removal_id > ?
                                  ORDER BY h.removal_id LIMIT ?
                             )""",
                        listOf(destCursor, destCursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException(
                        "extra hog_file_removal rows detected during paged verification",
                    )
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asLong()
                if (count < verifyPageSize) break
            }
        }

        if ("snapshots" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(id), ?),
                                  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT s.id,
                                        (h.snapshot_id IS NULL
                                         OR h.snapshot_time IS NOT s.ts
                                         OR h.schema_version IS NOT s.schema_version
                                         OR h.author IS NOT s.author
                                         OR h.commit_message IS NOT s.message) AS mismatch
                                   FROM snapshots s
                                   LEFT JOIN hog_snapshot h
                                     ON h.catalog_id = 1 AND h.snapshot_id = s.id
                                  WHERE s.id > ?
                                  ORDER BY s.id LIMIT ?
                             )""",
                        listOf(cursor, cursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("snapshots drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asLong()
                if (count < verifyPageSize) break
            }

            var destCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(snapshot_id), ?),
                                  SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT h.snapshot_id,
                                        (s.id IS NULL) AS missing
                                   FROM hog_snapshot h
                                   LEFT JOIN snapshots s ON s.id = h.snapshot_id
                                  WHERE h.catalog_id = 1 AND h.snapshot_id > ?
                                  ORDER BY h.snapshot_id LIMIT ?
                             )""",
                        listOf(destCursor, destCursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException("extra hog_snapshot rows detected during paged verification")
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asLong()
                if (count < verifyPageSize) break
            }
        }

        if ("changes" in legacyTables) {
            var snapCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val snapIds =
                    client.query(
                        tenant,
                        "SELECT DISTINCT snapshot_id FROM changes WHERE snapshot_id > ? " +
                            "ORDER BY snapshot_id LIMIT ?",
                        listOf(snapCursor, verifyPageSize),
                    ).rows.map { it[0].asLong() }
                if (snapIds.isEmpty()) break
                val lo = snapIds.first()
                val hi = snapIds.last()
                val diff =
                    client.query(
                        tenant,
                        """SELECT
                               (SELECT COUNT(*) FROM changes WHERE snapshot_id BETWEEN ? AND ?) -
                               (SELECT COUNT(*) FROM hog_snapshot_change
                                 WHERE catalog_id = 1 AND snapshot_id BETWEEN ? AND ?),
                               (SELECT COUNT(*) FROM (
                                   SELECT snapshot_id, kind, object_id, COUNT(*) AS n
                                     FROM changes WHERE snapshot_id BETWEEN ? AND ?
                                    GROUP BY snapshot_id, kind, object_id
                                   EXCEPT
                                   SELECT snapshot_id, kind, object_id, COUNT(*) AS n
                                     FROM hog_snapshot_change
                                    WHERE catalog_id = 1 AND snapshot_id BETWEEN ? AND ?
                                    GROUP BY snapshot_id, kind, object_id
                               ))""",
                        listOf(lo, hi, lo, hi, lo, hi, lo, hi),
                    ).firstRow()!!
                if (diff[0].asLong() != 0L || diff[1].asLong() != 0L) {
                    throw ConcurrentLegacyWriteException("changes drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                snapCursor = hi
                if (snapIds.size < verifyPageSize) break
            }

            var destSnapCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val destSnaps =
                    client.query(
                        tenant,
                        "SELECT DISTINCT snapshot_id FROM hog_snapshot_change " +
                            "WHERE catalog_id = 1 AND snapshot_id > ? ORDER BY snapshot_id LIMIT ?",
                        listOf(destSnapCursor, verifyPageSize),
                    ).rows.map { it[0].asLong() }
                if (destSnaps.isEmpty()) break
                val lo = destSnaps.first()
                val hi = destSnaps.last()
                val extraSnaps =
                    client.query(
                        tenant,
                        "SELECT COUNT(*) FROM (" +
                            "SELECT DISTINCT snapshot_id FROM hog_snapshot_change " +
                            "WHERE catalog_id = 1 AND snapshot_id BETWEEN ? AND ? " +
                            "EXCEPT SELECT DISTINCT snapshot_id FROM changes WHERE snapshot_id BETWEEN ? AND ?)",
                        listOf(lo, hi, lo, hi),
                    ).firstRow()!![0].asLong()
                if (extraSnaps > 0L) {
                    throw ConcurrentLegacyWriteException(
                        "extra hog_snapshot_change rows detected during paged verification",
                    )
                }
                onVerifyPage?.invoke()
                destSnapCursor = hi
                if (destSnaps.size < verifyPageSize) break
            }
        }

        if ("receipts" in legacyTables) {
            var cursor: String? = null
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    if (cursor == null) {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(idempotency_key),
                                      SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT r.idempotency_key,
                                            (h.idempotency_key IS NULL
                                             OR h.snapshot_id IS NOT r.snapshot_id
                                             OR h.schema_version IS NOT r.schema_version
                                             OR h.created_at IS NOT r.created_at) AS mismatch
                                       FROM receipts r
                                       LEFT JOIN hog_commit_receipt h
                                         ON h.catalog_id = 1 AND h.idempotency_key = r.idempotency_key
                                      ORDER BY r.idempotency_key LIMIT ?
                                 )""",
                            listOf(verifyPageSize),
                        ).firstRow()!!
                    } else {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(idempotency_key),
                                      SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT r.idempotency_key,
                                            (h.idempotency_key IS NULL
                                             OR h.snapshot_id IS NOT r.snapshot_id
                                             OR h.schema_version IS NOT r.schema_version
                                             OR h.created_at IS NOT r.created_at) AS mismatch
                                       FROM receipts r
                                       LEFT JOIN hog_commit_receipt h
                                         ON h.catalog_id = 1 AND h.idempotency_key = r.idempotency_key
                                      WHERE r.idempotency_key > ?
                                      ORDER BY r.idempotency_key LIMIT ?
                                 )""",
                            listOf(cursor, verifyPageSize),
                        ).firstRow()!!
                    }
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("receipts drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asString()
                if (count < verifyPageSize) break
            }

            var destCursor: String? = null
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    if (destCursor == null) {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(idempotency_key),
                                      SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT h.idempotency_key,
                                            (r.idempotency_key IS NULL) AS missing
                                       FROM hog_commit_receipt h
                                       LEFT JOIN receipts r ON r.idempotency_key = h.idempotency_key
                                      WHERE h.catalog_id = 1
                                      ORDER BY h.idempotency_key LIMIT ?
                                 )""",
                            listOf(verifyPageSize),
                        ).firstRow()!!
                    } else {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(idempotency_key),
                                      SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT h.idempotency_key,
                                            (r.idempotency_key IS NULL) AS missing
                                       FROM hog_commit_receipt h
                                       LEFT JOIN receipts r ON r.idempotency_key = h.idempotency_key
                                      WHERE h.catalog_id = 1 AND h.idempotency_key > ?
                                      ORDER BY h.idempotency_key LIMIT ?
                                 )""",
                            listOf(destCursor, verifyPageSize),
                        ).firstRow()!!
                    }
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException(
                        "extra hog_commit_receipt rows detected during paged verification",
                    )
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asString()
                if (count < verifyPageSize) break
            }
        }

        if ("maintenance_runs" in legacyTables) {
            var cursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(id), ?),
                                  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT mr.id,
                                        (h.run_id IS NULL
                                         OR h.task IS NOT mr.task
                                         OR h.started_at IS NOT mr.started_at
                                         OR h.status IS NOT mr.status) AS mismatch
                                   FROM maintenance_runs mr
                                   LEFT JOIN hog_maintenance_run h
                                     ON h.catalog_id = 1 AND h.run_id = mr.id
                                  WHERE mr.id > ?
                                  ORDER BY mr.id LIMIT ?
                             )""",
                        listOf(cursor, cursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("maintenance_runs drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asLong()
                if (count < verifyPageSize) break
            }

            var destCursor = Long.MIN_VALUE
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    client.query(
                        tenant,
                        """SELECT COUNT(*), COALESCE(MAX(run_id), ?),
                                  SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                             FROM (
                                 SELECT h.run_id,
                                        (mr.id IS NULL) AS missing
                                   FROM hog_maintenance_run h
                                   LEFT JOIN maintenance_runs mr ON mr.id = h.run_id
                                  WHERE h.catalog_id = 1 AND h.run_id > ?
                                  ORDER BY h.run_id LIMIT ?
                             )""",
                        listOf(destCursor, destCursor, verifyPageSize),
                    ).firstRow()!!
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException(
                        "extra hog_maintenance_run rows detected during paged verification",
                    )
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asLong()
                if (count < verifyPageSize) break
            }
        }

        if ("uploads" in legacyTables) {
            var cursor: String? = null
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    if (cursor == null) {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(upload_id),
                                      SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT u.upload_id,
                                            (h.upload_id IS NULL
                                             OR h.state IS NOT u.state
                                             OR h.expires_at IS NOT u.expires_at
                                             OR h.last_scheduled_at IS NOT u.scheduled_at) AS mismatch
                                       FROM uploads u
                                       LEFT JOIN hog_upload h
                                         ON h.catalog_id = 1 AND h.upload_id = u.upload_id
                                      ORDER BY u.upload_id LIMIT ?
                                 )""",
                            listOf(verifyPageSize),
                        ).firstRow()!!
                    } else {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(upload_id),
                                      SUM(CASE WHEN mismatch THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT u.upload_id,
                                            (h.upload_id IS NULL
                                             OR h.state IS NOT u.state
                                             OR h.expires_at IS NOT u.expires_at
                                             OR h.last_scheduled_at IS NOT u.scheduled_at) AS mismatch
                                       FROM uploads u
                                       LEFT JOIN hog_upload h
                                         ON h.catalog_id = 1 AND h.upload_id = u.upload_id
                                      WHERE u.upload_id > ?
                                      ORDER BY u.upload_id LIMIT ?
                                 )""",
                            listOf(cursor, verifyPageSize),
                        ).firstRow()!!
                    }
                val count = res[0].asLong()
                if (count == 0L) break
                val mismatches = res[2].asLongOrNull() ?: 0L
                if (mismatches > 0L) {
                    throw ConcurrentLegacyWriteException("uploads drift detected during paged verification")
                }
                onVerifyPage?.invoke()
                cursor = res[1].asString()
                if (count < verifyPageSize) break
            }

            var destCursor: String? = null
            while (true) {
                maybeRenewLease(client, tenant)
                val res =
                    if (destCursor == null) {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(upload_id),
                                      SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT h.upload_id,
                                            (u.upload_id IS NULL) AS missing
                                       FROM hog_upload h
                                       LEFT JOIN uploads u ON u.upload_id = h.upload_id
                                      WHERE h.catalog_id = 1
                                      ORDER BY h.upload_id LIMIT ?
                                 )""",
                            listOf(verifyPageSize),
                        ).firstRow()!!
                    } else {
                        client.query(
                            tenant,
                            """SELECT COUNT(*), MAX(upload_id),
                                      SUM(CASE WHEN missing THEN 1 ELSE 0 END)
                                 FROM (
                                     SELECT h.upload_id,
                                            (u.upload_id IS NULL) AS missing
                                       FROM hog_upload h
                                       LEFT JOIN uploads u ON u.upload_id = h.upload_id
                                      WHERE h.catalog_id = 1 AND h.upload_id > ?
                                      ORDER BY h.upload_id LIMIT ?
                                 )""",
                            listOf(destCursor, verifyPageSize),
                        ).firstRow()!!
                    }
                val count = res[0].asLong()
                if (count == 0L) break
                val extras = res[2].asLongOrNull() ?: 0L
                if (extras > 0L) {
                    throw ConcurrentLegacyWriteException(
                        "extra hog_upload rows detected during paged verification",
                    )
                }
                onVerifyPage?.invoke()
                destCursor = res[1].asString()
                if (count < verifyPageSize) break
            }
        }

        // Verify bounded metadata tables in read-only queries under the active write freeze.
        verifyBoundedMetadataTables(client, tenant, legacyTables, colsByTable)
    }

    private fun verifyBoundedMetadataTables(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
    ) {
        fun checkZero(
            sql: String,
            reason: String,
        ) {
            maybeRenewLease(client, tenant)
            val n = client.query(tenant, sql).firstRow()!![0].asLong()
            if (n != 0L) throw ConcurrentLegacyWriteException(reason)
        }

        val boundedPairs =
            listOf(
                "namespaces" to "hog_namespace",
                "tables" to "hog_table",
                "table_versions" to "hog_table_version",
                "columns" to "hog_column",
                "partition_specs" to "hog_partition_spec",
                "sort_specs" to "hog_sort_spec",
                "table_layouts" to "hog_table_layout",
                "views" to "hog_view",
                "offsets" to "hog_consumer_offset",
                "table_creations" to "hog_table_creation",
                "compaction_claims" to "hog_compaction_claim",
            )
        for ((legacy, converged) in boundedPairs) {
            if (legacy in legacyTables) {
                checkZero(
                    "SELECT CASE WHEN (SELECT COUNT(*) FROM $legacy) = " +
                        "(SELECT COUNT(*) FROM $converged WHERE catalog_id = 1) THEN 0 ELSE 1 END",
                    "row count mismatch between $legacy and $converged",
                )
            }
        }
        if ("removals" in legacyTables) {
            checkZero(
                "SELECT CASE WHEN COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'hog_file_removal'), 0) >= " +
                    "COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'removals'), 0) THEN 0 ELSE 1 END",
                "hog_file_removal id sequence is behind legacy removals",
            )
        }
        if ("offsets" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM offsets o
                   LEFT JOIN hog_consumer_offset h
                     ON h.catalog_id = 1 AND h.consumer_id = o.consumer_id AND h.table_uuid = o.table_uuid
                   WHERE h.committed_snapshot IS NOT o.committed_snapshot
                      OR h.updated_at IS NOT o.updated_at""",
                "consumer offsets changed during migration",
            )
        }
        if ("table_creations" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM table_creations tc
                   LEFT JOIN hog_table_creation h ON h.catalog_id = 1 AND h.operation_id = tc.operation
                   WHERE h.state IS NOT tc.state
                      OR h.snapshot_id IS NOT tc.snapshot_id
                      OR h.reason IS NOT tc.reason
                      OR h.files IS NOT tc.files_json""",
                "table_creations changed during migration",
            )
        }
        if ("compaction_claims" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM compaction_claims cc
                   LEFT JOIN hog_compaction_claim h
                     ON h.catalog_id = 1 AND h.table_id = cc.table_id AND h.group_key = cc.group_key
                   WHERE h.claimant IS NOT cc.claimant OR h.expires_at IS NOT cc.expires_at""",
                "compaction_claims changed during migration",
            )
        }
        if ("namespaces" in legacyTables) {
            val nsCols = colsByTable["namespaces"] ?: emptySet()
            val containDiff =
                if ("contained_field" in nsCols && "contained_value" in nsCols) {
                    " OR h.contained_field IS NOT n.contained_field OR h.contained_value IS NOT n.contained_value"
                } else {
                    ""
                }
            checkZero(
                """SELECT COUNT(*) FROM namespaces n
                   LEFT JOIN hog_namespace h ON h.catalog_id = 1 AND h.namespace_id = n.id
                   WHERE h.dropped IS NOT (CASE WHEN n.dropped_snapshot IS NOT NULL THEN 1 ELSE 0 END)$containDiff""",
                "namespaces changed during migration",
            )
        }
        if ("sort_specs" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM sort_specs ss
                   LEFT JOIN hog_sort_spec h
                     ON h.catalog_id = 1 AND h.table_id = ss.table_id AND h.sort_id = ss.spec_id
                   WHERE h.begin_snapshot IS NOT ss.begin_snapshot
                      OR h.end_snapshot IS NOT ss.end_snapshot""",
                "sort_specs changed or reused id during migration",
            )
            checkZero(
                "SELECT CASE WHEN COALESCE((SELECT SUM(json_array_length(fields_json)) FROM sort_specs), 0) = " +
                    "(SELECT COUNT(*) FROM hog_sort_field WHERE catalog_id = 1) THEN 0 ELSE 1 END",
                "hog_sort_field count mismatch during migration",
            )
        }
        if ("partition_specs" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM partition_specs ps
                   LEFT JOIN hog_partition_spec h
                     ON h.catalog_id = 1 AND h.table_id = ps.table_id AND h.spec_id = ps.spec_id
                   WHERE h.begin_snapshot IS NOT ps.begin_snapshot
                      OR h.end_snapshot IS NOT ps.end_snapshot""",
                "partition_specs changed or reused id during migration",
            )
            checkZero(
                "SELECT CASE WHEN COALESCE((SELECT SUM(json_array_length(fields_json)) FROM partition_specs), 0) = " +
                    "(SELECT COUNT(*) FROM hog_partition_field WHERE catalog_id = 1) THEN 0 ELSE 1 END",
                "hog_partition_field count mismatch during migration",
            )
        }
        if ("table_versions" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM table_versions tv
                   LEFT JOIN hog_table_version h
                     ON h.catalog_id = 1 AND h.table_id = tv.table_id AND h.begin_snapshot = tv.begin_snapshot
                   WHERE h.end_snapshot IS NOT tv.end_snapshot""",
                "table_versions changed during migration",
            )
        }
        if ("columns" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM columns c
                   LEFT JOIN hog_column h
                     ON h.catalog_id = 1 AND h.table_id = c.table_id
                    AND h.field_id = c.field_id AND h.begin_snapshot = c.begin_snapshot
                   WHERE h.end_snapshot IS NOT c.end_snapshot""",
                "columns changed during migration",
            )
        }
        if ("table_layouts" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM table_layouts tl
                   LEFT JOIN hog_table_layout h
                     ON h.catalog_id = 1 AND h.table_id = tl.table_id AND h.begin_snapshot = tl.begin_snapshot
                   WHERE h.end_snapshot IS NOT tl.end_snapshot""",
                "table_layouts changed during migration",
            )
        }
        if ("views" in legacyTables) {
            checkZero(
                """SELECT COUNT(*) FROM views v
                   LEFT JOIN hog_view h ON h.catalog_id = 1 AND h.view_id = v.id
                   WHERE h.end_snapshot IS NOT v.dropped_snapshot""",
                "views changed during migration",
            )
        }
    }

    /**
     * Phase 4: the atomic cutover transaction, while legacy writes remain
     * frozen (`meta.dropping = 2`). Its cost does not depend on the data.
     *
     * Checks only:
     *  - `hog_schema_migrations` has no v1 row,
     *  - our `(epoch, owner_id)` lease still owns `hog_migration_epoch`,
     *  - `meta.dropping = 2` (proving the write freeze held continuously across
     *    [verifyFrozenParityPaged] and was not replaced by `dropCatalog`),
     *  - single-row `hog_catalog <-> meta` counter/option parity (`c.dropping = 0`),
     *  - `PRAGMA foreign_keys = 1`,
     * then records `version = 1`, deletes the `meta` row and renames each legacy
     * data table to [reclaimName] (schema-only work); [reclaimLegacyTables]
     * deletes their rows and drops them later.
     *
     * [afterApply] is a test hook run after the transaction answered. A
     * [HoglakeException.BackendUnavailable] from the transaction (a lost
     * answer is a [HoglakeException.CommitOutcomeUnknown]) or the hook is
     * resolved by [cutoverOwner]; returns the outcome to report.
     */
    private fun finalizeMigrationToV1(
        client: HogliteClient,
        tenant: String,
        legacyTables: Set<String>,
        colsByTable: Map<String, Set<String>>,
        lease: ActiveLease,
        afterApply: (() -> Unit)? = null,
    ): MigrationOutcome {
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

        addGuard(
            "SELECT COUNT(*) FROM hog_migration_epoch WHERE id = 1 AND epoch = ? AND owner_id = ?",
            expected = 1L,
            args = listOf(lease.epoch, lease.ownerId),
        ) { SupersededEpochException("superseded by a competing migration epoch before finalization") }

        // Prove the database-level write fence stayed continuously active across verification and cutover
        // (and was not overwritten to 1 by a concurrent dropCatalog on an empty catalog).
        addGuard(
            "SELECT COUNT(*) FROM meta WHERE id = 1 AND dropping = ?",
            expected = 1L,
            args = listOf(MIGRATING_DROP_FENCE),
        ) {
            val curDropping =
                client.query(tenant, "SELECT dropping FROM meta WHERE id = 1").firstRow()?.get(0)?.asLongOrNull()
            if (curDropping == 1L) {
                HoglakeException.NotFound("catalog '$tenant' (it is being dropped)")
            } else {
                ConcurrentLegacyWriteException("legacy write fence changed from $MIGRATING_DROP_FENCE to $curDropping")
            }
        }

        // Single-row O(1) parity guard on hog_catalog <-> meta (with hog_catalog.dropping = 0).
        val metaCols = colsByTable["meta"] ?: emptySet()
        val metaChecks =
            buildString {
                if ("next_view_id" in metaCols) append(" AND c.next_view_id = m.next_view_id")
                if ("earliest_snapshot_id" in metaCols) append(" AND c.earliest_snapshot_id = m.earliest_snapshot_id")
                if ("earliest_snapshot_time" in metaCols) {
                    append(" AND c.earliest_snapshot_time IS m.earliest_snapshot_time")
                }
                if ("snapshot_retention_seconds" in metaCols) {
                    append(" AND c.snapshot_retention_seconds IS m.snapshot_retention_seconds")
                }
                if ("consumer_floor" in metaCols) append(" AND c.consumer_floor = m.consumer_floor")
                if ("dropping" in metaCols) append(" AND c.dropping = 0")
            }
        addGuard(
            """SELECT COUNT(*) FROM hog_catalog c JOIN meta m ON m.id = 1
                WHERE c.catalog_id = 1
                  AND c.last_snapshot_id = m.next_snapshot - 1
                  AND c.schema_version = m.schema_version
                  AND c.next_table_id = m.next_table_id
                  AND c.next_namespace_id = m.next_namespace_id
                  AND c.next_file_id = m.next_file_id
                  $metaChecks""",
            expected = 1L,
        ) { ConcurrentLegacyWriteException("meta counters or options changed during migration") }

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
        // Delete the single legacy `meta` row while keeping the empty `meta` table in place:
        // legacy createCatalog sees `meta` exists (AlreadyExists), legacy dropCatalog refuses an
        // empty `meta` table (BackendUnavailable / NAME_GUARD_SQL), legacy writes fail
        // NAME_GUARD_SQL, and legacy reads of `meta` find no row. Reads that never touch `meta`
        // are what the renames below refuse.
        statements +=
            HogliteStatement(
                "DELETE FROM ${HogliteConvergedSchema.LEGACY_FENCE_TABLE} WHERE id = 1",
                expectAffected = 1L,
            )
        // Move every legacy data table out of the names legacy code reads, in the same
        // transaction: a legacy read that never touches `meta` (any replica version) now fails
        // to prepare instead of answering from tables reclaimLegacyTables() is emptying batch by
        // batch. RENAME rewrites the schema only (O(schema), no rows), children's FOREIGN KEY
        // clauses included.
        for (table in HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER) {
            if (table in legacyTables) {
                statements += HogliteStatement("ALTER TABLE $table RENAME TO ${reclaimName(table)}")
            }
        }

        // Intentionally NO DROP TABLE inside cutover: SQLite B-tree page reclamation is O(pages)
        // and runs post-cutover in bounded batches via reclaimLegacyTables().
        try {
            client.tx(tenant, "mig-v1-finalize-${UUID.randomUUID()}", null, statements)
            afterApply?.invoke()
        } catch (g: HogliteGuardFailure) {
            throw guardHandlers[g.statementIndex]?.invoke()
                ?: ConcurrentLegacyWriteException("finalization guard ${g.statementIndex} failed: ${g.message}")
        } catch (e: HoglakeException.BackendUnavailable) {
            // The answer was lost (CommitOutcomeUnknown is a BackendUnavailable) or the call failed
            // where it may have applied. The tenant says which: v1 recorded means the cutover
            // landed, and no finalize but ours can have landed while our epoch still owns the lease.
            // Not recorded: rethrow; the caller's finally unfreezes under our epoch and the v1
            // absence, so a finalize still in flight either lands first (and the unfreeze no-ops)
            // or fails its epoch guard after the release.
            val resolved = runCatching { cutoverOwner(client, tenant, lease) }.getOrNull() ?: throw e
            log.warn(e) { "hoglite tenant '$tenant' cutover answer was lost; re-read shows it applied" }
            return resolved
        }
        return MigrationOutcome.MIGRATED_FROM_LEGACY
    }

    /**
     * After a cutover whose answer was lost: null when v1 is not recorded,
     * [MigrationOutcome.MIGRATED_FROM_LEGACY] when it is and [lease] still owns
     * the epoch (the cutover was ours), [MigrationOutcome.ALREADY_CURRENT] when
     * a peer superseded the lease and cut over itself. The attribution is
     * best-effort: if a peer's reclaim dropped `hog_migration_epoch` before
     * this read, our own cutover is reported as ALREADY_CURRENT. The tenant's
     * state is the same either way.
     */
    private fun cutoverOwner(
        client: HogliteClient,
        tenant: String,
        lease: ActiveLease,
    ): MigrationOutcome? {
        if (inspectState(client, tenant) !is TenantSchemaState.Current) return null
        val ours =
            try {
                client.query(
                    tenant,
                    "SELECT COUNT(*) FROM hog_migration_epoch WHERE id = 1 AND epoch = ? AND owner_id = ?",
                    listOf(lease.epoch, lease.ownerId),
                ).firstRow()!![0].asLong() == 1L
            } catch (r: HogliteRejected) {
                if (isMissingLegacyTableRejection(r)) false else throw r
            }
        return if (ours) MigrationOutcome.MIGRATED_FROM_LEGACY else MigrationOutcome.ALREADY_CURRENT
    }

    /** The name a legacy data table carries from cutover until [reclaimLegacyTables] drops it. */
    internal fun reclaimName(legacyTable: String): String = "$RECLAIM_PREFIX$legacyTable"

    /**
     * Phase 5: post-cutover, resumable reclamation of all 21 legacy data/history
     * tables plus `hog_migration_epoch`.
     *
     * Guarded on `hog_schema_migrations.version = 1` in every transaction so it
     * can never touch an unmigrated tenant. Deletes rows in bounded [pageSize]
     * batches before issuing `DROP TABLE IF EXISTS` on each now-empty table so
     * SQLite never walks a large B-tree inside one write deadline. Retains the
     * empty `meta` table as the permanent legacy-replica fence.
     */
    internal fun reclaimLegacyTables(
        client: HogliteClient,
        tenant: String,
        pageSize: Int = DEFAULT_PAGE_SIZE,
    ) {
        // Cutover renames the legacy tables (finalizeMigrationToV1); the legacy names are
        // listed too, so a tenant cut over without the rename is reclaimed the same way.
        val reclaimable =
            HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER.map(::reclaimName) +
                HogliteConvergedSchema.LEGACY_TABLES_DROP_ORDER + "hog_migration_epoch"
        val placeholders = reclaimable.joinToString(",") { "?" }
        val existing =
            client.query(
                tenant,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ($placeholders)",
                reclaimable,
            ).rows.map { it[0].asString() }.toSet()
        if (existing.isEmpty()) return

        val batchLimit = pageSize.coerceAtLeast(1).toLong()
        for (table in reclaimable) {
            if (table !in existing) continue
            while (true) {
                val res =
                    try {
                        client.tx(
                            tenant,
                            "mig-v1-reclaim-rows-${UUID.randomUUID()}",
                            null,
                            listOf(
                                HogliteStatement(
                                    "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                                    listOf(LATEST_VERSION),
                                    expectScalarInt = 1L,
                                ),
                                HogliteStatement(
                                    "DELETE FROM $table WHERE rowid IN (SELECT rowid FROM $table LIMIT ?)",
                                    listOf(batchLimit),
                                ),
                            ),
                        )
                    } catch (r: HogliteRejected) {
                        if (isMissingLegacyTableRejection(r)) break
                        throw r
                    }
                if (res[1].affected < batchLimit) break
            }
            try {
                client.tx(
                    tenant,
                    "mig-v1-reclaim-drop-${UUID.randomUUID()}",
                    null,
                    listOf(
                        HogliteStatement(
                            "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                            listOf(LATEST_VERSION),
                            expectScalarInt = 1L,
                        ),
                        HogliteStatement("DROP TABLE IF EXISTS $table"),
                    ),
                )
            } catch (r: HogliteRejected) {
                if (!isMissingLegacyTableRejection(r)) throw r
            }
        }
    }

    private fun runMigrationTx(
        client: HogliteClient,
        tenant: String,
        prefix: String,
        tx: HogliteTx,
        requiredSchemaVersion: Long? = null,
    ): List<HogliteQueryResult> {
        val guardStmts = mutableListOf<HogliteStatement>()
        val ledgerIdx = guardStmts.size
        guardStmts +=
            HogliteStatement(
                "SELECT COUNT(*) FROM hog_schema_migrations WHERE version = ?",
                listOf(LATEST_VERSION),
                expectScalarInt = 0L,
            )
        val lease = activeLease.get()
        val epochIdx: Int?
        if (lease != null) {
            epochIdx = guardStmts.size
            // Atomically verify ownership/epoch and extend the active lease on every page write.
            guardStmts +=
                HogliteStatement(
                    "UPDATE hog_migration_epoch " +
                        "SET lease_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || ? || ' seconds') " +
                        "WHERE id = 1 AND epoch = ? AND owner_id = ?",
                    listOf(lease.leaseTtlSeconds, lease.epoch, lease.ownerId),
                    expectAffected = 1L,
                )
        } else {
            epochIdx = null
        }
        val schemaIdx: Int?
        if (requiredSchemaVersion != null) {
            schemaIdx = guardStmts.size
            guardStmts +=
                HogliteStatement(
                    "SELECT COUNT(*) FROM meta WHERE id = 1 AND schema_version = ?",
                    listOf(requiredSchemaVersion),
                    expectScalarInt = 1L,
                )
        } else {
            schemaIdx = null
        }
        val statements = guardStmts + tx.statements()
        try {
            val results = client.tx(tenant, "$prefix-${UUID.randomUUID()}", null, statements)
            if (lease != null) {
                lease.lastRenewedNanos = System.nanoTime()
            }
            return results.subList(guardStmts.size, results.size)
        } catch (g: HogliteGuardFailure) {
            when (g.statementIndex) {
                ledgerIdx -> throw AlreadyMigratedByPeerException()
                epochIdx ->
                    throw SupersededEpochException(
                        "superseded by a competing migration epoch (expected ${lease?.epoch})",
                    )
                schemaIdx ->
                    throw ConcurrentLegacyWriteException(
                        "meta.schema_version changed from $requiredSchemaVersion before stats write landed",
                    )
            }
            if (guardStmts.isNotEmpty()) {
                throw tx.classify(HogliteGuardFailure(g.statementIndex - guardStmts.size, g.message ?: "guard failed"))
            }
            throw tx.classify(g)
        }
    }
}
