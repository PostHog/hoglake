package com.posthog.hoglake

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.compaction.CompactionService
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Path

@Tag("integration")
class MaintenanceServiceIntegrationTest {
    @AfterEach
    fun unbind() = Metrics.clear()

    // Metrics consumes an existing generation in CatalogMetricsWiringIntegrationTest.
    @ParameterizedTest
    @EnumSource(MaintenanceService::class, mode = EnumSource.Mode.EXCLUDE, names = ["METRICS"])
    fun `the worker drives its selected sweep through the background lifecycle`(
        role: MaintenanceService,
        @TempDir spillDir: Path,
    ) {
        PgTestSupport.freshDatabase().use { db ->
            val catalogs = CatalogService(db.jdbi)
            catalogs.createCatalog("worker", "s3://worker")
            if (role == MaintenanceService.HYDRATOR) {
                // A hydrator records only claimed files. Exceed the fallback cap so no S3 call is needed.
                catalogs.createNamespace("worker", "ns")
                catalogs.createTable("worker", "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
                val file = FileRegistration("s3://worker/a.parquet", 10, 100)
                val append = TableAppend("ns", "t", listOf(file))
                CommitService(db.jdbi).commit("worker", CommitRequest(appends = listOf(append)))
            }
            val cfg =
                Config(
                    maintenanceService = role,
                    compactionSpillDir = spillDir.toString(),
                    hydratorMaxWholeObjectBytes = 50,
                    compactionIntervalMs = if (role == MaintenanceService.COMPACTION) 60_000 else 0,
                    retirementIntervalMs = if (role == MaintenanceService.RETIREMENT) 60_000 else 0,
                    reindexIntervalMs = if (role == MaintenanceService.REINDEX) 60_000 else 0,
                )
            App.build(cfg, db.jdbi).use { app ->
                val spill = app.meterRegistry.find("hoglake_compaction_spill_dir_bytes").gauge()
                if (role == MaintenanceService.COMPACTION) {
                    assertThat(spill).isNotNull()
                    assertThat(role.jitter(app)).isEqualTo(
                        BackgroundLoops.Jitter(0.25, CompactionService.identitySeed(app.plannerIdentity)),
                    )
                } else {
                    assertThat(spill).isNull()
                    assertThat(role.jitter(app)).isNull()
                }

                fun effects() =
                    db.jdbi.withHandleUnchecked { h ->
                        h.createQuery(
                            """
                            SELECT CASE WHEN status = 'ok' THEN task ELSE error END FROM hog_maintenance_run
                            WHERE run_trigger = 'loop'
                            UNION ALL
                            SELECT 'maintenance_summary' FROM hog_maintenance_summary WHERE published_generation > 0
                            """,
                        ).mapTo(String::class.java).list()
                    }
                app.startBackground().use {
                    app.startBackground()
                    await().untilAsserted { assertThat(effects()).containsExactly(role.loopName) }
                }
                assertThat(effects()).containsExactly(role.loopName)
            }
        }
    }
}
