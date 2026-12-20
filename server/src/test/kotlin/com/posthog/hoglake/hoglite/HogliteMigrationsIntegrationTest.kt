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
}
