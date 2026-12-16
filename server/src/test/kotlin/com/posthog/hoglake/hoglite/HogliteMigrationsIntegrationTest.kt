package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.HoglakeException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * Live `hoglited` integration tests for [HogliteMigrations]:
 *  1. Fresh tenant bootstrap directly onto the converged `hog_*` v1 schema.
 *  2. Unbootstrapped tenant fails with [HoglakeException.NotFound].
 *  3. Unmigrated legacy tenant fails closed with [HoglakeException.BackendUnavailable].
 *  4. Unsupported future schema version fails closed with [HoglakeException.BackendUnavailable].
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteMigrationsIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    private fun freshTenant(prefix: String): Pair<String, String> {
        val cat = "$prefix-${UUID.randomUUID().toString().take(8)}"
        val tenant = "t-$cat"
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$cat"
        engine.client.createTenant(tenant, dataPath)
        return cat to tenant
    }

    @Test
    fun `bootstrapTx initializes converged v1 schema atomically and ensureMigrated is idempotent`() {
        val (cat, tenant) = freshTenant("mig-fresh")
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$cat"

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Unbootstrapped)
        assertThatThrownBy { HogliteMigrations.ensureMigrated(engine.client, tenant) }
            .isInstanceOf(HoglakeException.NotFound::class.java)

        val (tx, readbackIdx) = HogliteMigrations.bootstrapTx(cat, dataPath, author = "test", message = "init")
        val res = engine.client.tx(tenant, "bootstrap-$cat", null, tx.statements())
        val row = res[readbackIdx].rows.single()
        assertThat(row[1]).isEqualTo(cat)
        assertThat(row[2]).isEqualTo(dataPath)
        assertThat((row[3] as Number).toLong()).isEqualTo(0L)

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
    }

    @Test
    fun `unmigrated legacy tenant fails closed`() {
        val (cat, tenant) = freshTenant("mig-legacy")
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$cat"

        val tx = HogliteTx()
        tx.add("CREATE TABLE meta(id INTEGER PRIMARY KEY CHECK (id = 1), name TEXT NOT NULL, data_path TEXT NOT NULL)")
        tx.add("INSERT INTO meta(id, name, data_path) VALUES (1, ?, ?)", cat, dataPath)
        engine.client.tx(tenant, "seed-legacy-$cat", null, tx.statements())

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.UnsupportedLegacy)
        assertThatThrownBy { HogliteMigrations.ensureMigrated(engine.client, tenant) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("unsupported legacy schema")
    }

    @Test
    fun `unsupported future schema version fails closed`() {
        val (cat, tenant) = freshTenant("mig-future")
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$cat"

        val (boot, _) = HogliteMigrations.bootstrapTx(cat, dataPath, author = "test", message = "init")
        engine.client.tx(tenant, "bootstrap-$cat", null, boot.statements())

        val bump = HogliteTx()
        bump.add(
            "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                "VALUES (?, 'future_schema', ${HogliteConvergedSchema.NOW_SQL})",
            HogliteMigrations.LATEST_VERSION + 1L,
        )
        engine.client.tx(tenant, "bump-future-$cat", null, bump.statements())

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.UnsupportedFutureVersion(HogliteMigrations.LATEST_VERSION + 1L))
        assertThatThrownBy { HogliteMigrations.ensureMigrated(engine.client, tenant) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("newer than supported version")
    }

    @Test
    fun `v1 tenant upgrades atomically to v2 preserving existing delete files with null purge_by`() {
        val (cat, tenant) = freshTenant("mig-v1-to-v2")
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$cat"

        // Seed a realistic converged v1 tenant: every table except `purge_by` on hog_delete_file,
        // version = 1 in hog_schema_migrations, plus an existing live DV row.
        val seed = HogliteTx()
        for (ddl in HogliteConvergedSchema.DDL) {
            val v1Ddl =
                if (ddl.contains("CREATE TABLE IF NOT EXISTS hog_delete_file(")) {
                    ddl.replace("purge_by TEXT,\n", "")
                } else {
                    ddl
                }
            seed.add(v1Ddl)
        }
        seed.add(
            "INSERT INTO hog_catalog(" +
                "catalog_id, name, data_path, last_snapshot_id, schema_version, " +
                "next_table_id, next_file_id, next_namespace_id, consumer_floor, " +
                "earliest_snapshot_id, next_view_id, created_at, dropping" +
                ") VALUES (1, ?, ?, 2, 1, 2, 3, 2, 1, 0, 1, ${HogliteConvergedSchema.NOW_SQL}, 0)",
            cat,
            dataPath,
        )
        seed.add(
            "INSERT INTO hog_snapshot(catalog_id, snapshot_id, snapshot_time, schema_version) " +
                "VALUES (1, 0, ${HogliteConvergedSchema.NOW_SQL}, 0)",
        )
        seed.add(
            "INSERT INTO hog_table(catalog_id, table_id, table_uuid, created_snapshot) " +
                "VALUES (1, 1, '11111111-1111-1111-1111-111111111111', 1)",
        )
        seed.add(
            "INSERT INTO hog_data_file(" +
                "catalog_id, data_file_id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                "row_id_start, path) VALUES (1, 1, 1, 1, 100, 1024, 0, ?)",
            "$dataPath/d1.parquet",
        )
        seed.add(
            "INSERT INTO hog_delete_file(" +
                "catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot, " +
                "path, delete_count, file_size_bytes) VALUES (1, 2, 1, 1, 2, ?, 3, 64)",
            "$dataPath/dv1.puffin",
        )
        seed.add(
            "INSERT INTO hog_schema_migrations(version, description, applied_at) " +
                "VALUES (1, 'converged_hog_schema', ${HogliteConvergedSchema.NOW_SQL})",
        )
        engine.client.tx(tenant, "seed-v1-$cat", null, seed.statements())

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.NeedsMigration(1L))

        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.MIGRATED)

        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))

        val existing =
            engine.client.query(
                tenant,
                "SELECT delete_file_id, purge_by FROM hog_delete_file WHERE catalog_id = 1 AND delete_file_id = 2",
            ).firstRow()!!
        assertThat((existing[0] as Number).toLong()).isEqualTo(2L)
        assertThat(existing[1]).isNull()

        // Idempotent second call sees Current and does not re-run DDL.
        assertThat(HogliteMigrations.ensureMigrated(engine.client, tenant))
            .isEqualTo(MigrationOutcome.ALREADY_CURRENT)
    }
}
