package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.HoglakeException

/** Current schema state of a Hoglite tenant inspected via `sqlite_master` and `hog_schema_migrations`. */
internal sealed interface TenantSchemaState {
    /** Neither `hog_catalog` nor legacy `meta` exists. */
    data object Unbootstrapped : TenantSchemaState

    /** Unmigrated legacy schema (`meta` present, `hog_schema_migrations` absent or below v1). */
    data object UnsupportedLegacy : TenantSchemaState

    /** Converged `hog_*` schema at [version] in `1 until LATEST_VERSION`, upgradable in-place. */
    data class NeedsMigration(val version: Long) : TenantSchemaState

    /** Converged `hog_*` schema at [version] == [HogliteMigrations.LATEST_VERSION]. */
    data class Current(val version: Long) : TenantSchemaState

    /** Tenant has a newer schema version than this server understands (fail closed). */
    data class UnsupportedFutureVersion(val version: Long) : TenantSchemaState
}

/** Result of [HogliteMigrations.ensureMigrated]. */
internal enum class MigrationOutcome {
    /** Tenant was already at [HogliteMigrations.LATEST_VERSION]. */
    ALREADY_CURRENT,

    /** Tenant was upgraded in-place to [HogliteMigrations.LATEST_VERSION]. */
    MIGRATED,
}

/**
 * Versioned SQLite tenant schema bootstrap and incremental migration engine
 * for Hoglite catalogs.
 *
 * - Fresh tenants bootstrap directly to [LATEST_VERSION] via [bootstrapTx] in a
 *   single atomic `/tx`.
 * - Existing converged tenants below [LATEST_VERSION] upgrade in-place via
 *   [ensureMigrated] using atomic, version-fenced `/tx` steps.
 * - Unmigrated pre-v1 legacy tenants and future schema versions newer than
 *   [LATEST_VERSION] fail closed with [HoglakeException.BackendUnavailable].
 */
internal object HogliteMigrations {
    const val LATEST_VERSION: Long = 2L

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
        tx.expectOne(HogliteDataPath.FOREIGN_KEYS_PROBE_SQL) {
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
                ") VALUES (1, ?, ?, 0, 0, 1, 1, 1, 1, 0, 1, ${HogliteConvergedSchema.NOW_SQL}, 0)",
            catalogName,
            dataPath,
        )
        tx.add(
            "INSERT INTO hog_snapshot(" +
                "catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message" +
                ") VALUES (1, 0, ${HogliteConvergedSchema.NOW_SQL}, 0, ?, ?)",
            author,
            message,
        )
        tx.add(
            "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                "VALUES (?, 'converged_hog_schema', ${HogliteConvergedSchema.NOW_SQL})",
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
            if (maxVersion >= 1L) {
                return TenantSchemaState.NeedsMigration(maxVersion)
            }
        }
        if ("meta" in tables || "hog_catalog" in tables) {
            return TenantSchemaState.UnsupportedLegacy
        }
        return TenantSchemaState.Unbootstrapped
    }

    /**
     * Verify [tenant] is at [LATEST_VERSION], upgrading converged tenants
     * incrementally in-place and failing closed on unbootstrapped, unmigrated
     * legacy, or unsupported future-version tenants.
     */
    fun ensureMigrated(
        client: HogliteClient,
        tenant: String,
    ): MigrationOutcome =
        when (val state = inspectState(client, tenant)) {
            is TenantSchemaState.Current -> MigrationOutcome.ALREADY_CURRENT
            is TenantSchemaState.NeedsMigration -> applyPendingMigrations(client, tenant, state.version)
            is TenantSchemaState.Unbootstrapped ->
                throw HoglakeException.NotFound("tenant '$tenant' is not bootstrapped")
            is TenantSchemaState.UnsupportedLegacy ->
                throw HoglakeException.BackendUnavailable(
                    "tenant '$tenant' is on an unsupported legacy schema below v1",
                )
            is TenantSchemaState.UnsupportedFutureVersion ->
                throw HoglakeException.BackendUnavailable(
                    "tenant '$tenant' has schema version ${state.version}, " +
                        "newer than supported version $LATEST_VERSION",
                )
        }

    private fun applyPendingMigrations(
        client: HogliteClient,
        tenant: String,
        fromVersion: Long,
    ): MigrationOutcome {
        var current = fromVersion
        var appliedAny = false
        if (current < 2L) {
            appliedAny = migrateV1ToV2(client, tenant) || appliedAny
            current = 2L
        }
        check(current == LATEST_VERSION) { "migration chain ended at v$current, expected v$LATEST_VERSION" }
        return if (appliedAny) MigrationOutcome.MIGRATED else MigrationOutcome.ALREADY_CURRENT
    }

    private fun migrateV1ToV2(
        client: HogliteClient,
        tenant: String,
    ): Boolean {
        val tx = HogliteTx()
        tx.expectScalar(1L, "SELECT COALESCE(MAX(version), 0) FROM hog_schema_migrations") {
            HoglakeException.CommitConflict("hoglite tenant '$tenant' schema version changed before v1->v2 migration")
        }
        tx.add("ALTER TABLE hog_delete_file ADD COLUMN purge_by TEXT")
        tx.add(
            "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                "VALUES (2, 'delete_file_purge_by', ${HogliteConvergedSchema.NOW_SQL})",
        )
        return try {
            client.tx(tenant, HogliteDataPath.freshTxid("migrate-v1-v2"), null, tx.statements())
            true
        } catch (g: HogliteGuardFailure) {
            // Another replica may have completed the upgrade concurrently.
            when (val rechecked = inspectState(client, tenant)) {
                is TenantSchemaState.Current -> false
                is TenantSchemaState.NeedsMigration ->
                    if (rechecked.version >= 2L) false else throw tx.classify(g)
                is TenantSchemaState.UnsupportedFutureVersion ->
                    throw HoglakeException.BackendUnavailable(
                        "tenant '$tenant' has schema version ${rechecked.version}, " +
                            "newer than supported version $LATEST_VERSION",
                    )
                else -> throw tx.classify(g)
            }
        }
    }

    private fun Any?.asLong(): Long =
        when (this) {
            is Number -> toLong()
            is String -> toLong()
            else -> throw IllegalStateException("expected integer column, got: $this")
        }

    private fun Any?.asString(): String =
        when (this) {
            is String -> this
            else -> toString()
        }
}
