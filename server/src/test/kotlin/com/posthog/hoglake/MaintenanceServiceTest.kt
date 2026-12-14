package com.posthog.hoglake

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatIllegalArgumentException
import org.jdbi.v3.core.Jdbi
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.TimeUnit

class MaintenanceServiceTest {
    @ParameterizedTest
    @ValueSource(
        strings = [
            "compaction", "cleanup", "expiry", "hydrator", "retirement", "reindex", "maintenance_summary", "metrics",
        ],
    )
    fun `the process inherits all intervals but starts with just one enabled`(role: String) {
        val java = System.getProperty("java.home") + "/bin/java"
        val builder =
            ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), ConfigBootProbe::class.java.name)
        builder.environment().apply {
            put("HOGLAKE_MAINTENANCE_SERVICE", role)
            // Four reserved connections leave room for any one of compaction, cleanup or reindex, but not all three.
            put("HOGLAKE_DB_POOL_SIZE", "5")
            put("HOGLAKE_COMPACTION_PARALLEL_GROUPS", "1")
            put("HOGLAKE_CLEANUP_WORKERS", "1")
            for (service in MaintenanceService.entries) {
                put("HOGLAKE_${service.name}_INTERVAL_MS", if (service.loopName == role) "12345" else "45678")
            }
        }
        val child = builder.redirectErrorStream(true).start()
        try {
            assertThat(child.waitFor(30, TimeUnit.SECONDS)).isTrue()
            val output = child.inputStream.bufferedReader().readText()
            assertThat(child.exitValue()).describedAs("%s", output).isZero()
            assertThat(output).contains("api=false loops={$role=12345}")
        } finally {
            child.destroyForcibly()
        }
    }

    @Test
    fun `invalid selected service fails before readiness while unrelated services stay lazy`() {
        val db = Jdbi.create { error("unexpected connection") }
        val invalid =
            Config(
                maintenanceService = MaintenanceService.RETIREMENT,
                retirementIntervalMs = 1,
                retirementRunBudgetMs = 0,
            )
        assertThatIllegalArgumentException().isThrownBy { App.build(invalid, db) }
            .withMessageContaining("retirement run budget")
        App.build(Config(maintenanceService = MaintenanceService.EXPIRY, retirementRunBudgetMs = 0), db).close()
    }

    @Test
    fun `only absence selects combined mode`() {
        assertThat(MaintenanceService.parse(null)).isNull()
        for (raw in listOf("", " ", "verify", "cleanup,expiry", "Expiry")) {
            assertThatIllegalArgumentException().isThrownBy { MaintenanceService.parse(raw) }
                .withMessageContaining("HOGLAKE_MAINTENANCE_SERVICE")
        }
    }

    @Test
    fun `a dedicated worker cannot serve requests or wait for a request to start postgres`() {
        val cfg = Config(maintenanceService = MaintenanceService.EXPIRY)
        assertThat(cfg.apiEnabled).isFalse()
        assertThatIllegalArgumentException().isThrownBy { cfg.copy(apiEnabled = true) }
            .withMessageContaining("HOGLAKE_API_ENABLED")
        assertThatIllegalArgumentException().isThrownBy { cfg.copy(defaultBackend = "none") }
            .withMessageContaining("HOGLAKE_DEFAULT_BACKEND")
        assertThatIllegalArgumentException().isThrownBy { cfg.copy(expiryIntervalMs = 0) }
            .withMessageContaining("HOGLAKE_EXPIRY_INTERVAL_MS")
        assertThatIllegalArgumentException().isThrownBy { cfg.copy(cleanupIntervalMs = 1) }
            .withMessageContaining("only the selected loop")
    }
}
