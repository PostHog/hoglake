package com.posthog.hoglake.hoglite

import com.posthog.hoglake.Config
import com.posthog.hoglake.auth.Routing
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.store.BackendKind
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.MetadataDbCatalogStore
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

/**
 * End-to-end live `hoglited` verification of [CatalogStoreSelector] wired to
 * [MetadataDbCatalogStore] + [HogliteCatalogLifecycle] + transparent
 * [HogliteMigrations.ensureMigrated] auto-migration.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteSelectorConvergedIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    private fun selectorConfig(
        dir: Path,
        backendId: UUID,
    ): Config {
        val file = dir.resolve("backends-${UUID.randomUUID().toString().take(8)}.json")
        Files.writeString(
            file,
            """{"backends":[{"id":"$backendId","kind":"hoglite","url":"${engine.baseUrl}","auth":"none"}]}""",
        )
        return Config(
            defaultBackend = "none",
            backendsFile = file.toString(),
            authMode = "enforce",
            hogliteDataPathTemplate = "s3://${HogliteConformanceEngine.DATA_BUCKET}/{catalog}",
        )
    }

    @Test
    fun `selector creates fresh catalogs directly on converged schema and supports full lifecycle`(
        @TempDir dir: Path,
    ) {
        val backendId = UUID.randomUUID()
        val cfg = selectorConfig(dir, backendId)
        val selector = CatalogStoreSelector(postgres = null, cfg = cfg)

        val catalog = "sel-fresh-${UUID.randomUUID().toString().take(8)}"
        val tenant = "t-$catalog"
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"
        val routing = Routing(catalog, BackendKind.HOGLITE, backendId, tenant)

        val store = selector.forPlacement(routing)
        assertThat(store).isInstanceOf(MetadataDbCatalogStore::class.java)

        val created = store.createCatalog(catalog, dataPath, author = "test", message = "boot")
        assertThat(created.name).isEqualTo(catalog)
        assertThat(created.dataPath).isEqualTo(dataPath)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))

        // Duplicate create is refused.
        assertThatThrownBy { store.createCatalog(catalog, dataPath, author = "test", message = "dup") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)

        // Full namespace, table, commit, scan, list, and drop cycle.
        store.createNamespace(catalog, "analytics", author = "test", message = "ns")
        val tbl =
            store.createTable(
                catalog,
                "analytics",
                "events",
                listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                author = "test",
                message = "tbl",
            )
        val committed =
            store.commit(
                catalog,
                CommitRequest(
                    readSnapshot = store.getCatalog(catalog).headSnapshotId,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                expectedTableUuid = tbl.tableUuid,
                                files =
                                    listOf(
                                        FileRegistration(
                                            path = "$dataPath/data/analytics/events/f1.parquet",
                                            recordCount = 12,
                                            fileSizeBytes = 512,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        assertThat(committed.snapshotId).isGreaterThan(0L)
        assertThat(store.planScan(catalog, "analytics", "events")).hasSize(1)
        assertThat(store.listCatalogs(setOf(catalog)).map { it.name }).containsExactly(catalog)

        // Non-empty drop refused with LIVE_NAMESPACES.
        assertThatThrownBy { store.dropCatalog(catalog, author = "test", message = "drop") }
            .isInstanceOf(HoglakeException.CatalogNotEmpty::class.java)

        // Fresh empty catalog drops cleanly.
        val emptyCat = "sel-empty-${UUID.randomUUID().toString().take(8)}"
        val emptyTenant = "t-$emptyCat"
        val emptyStore = selector.forPlacement(Routing(emptyCat, BackendKind.HOGLITE, backendId, emptyTenant))
        emptyStore.createCatalog(
            emptyCat,
            "s3://${HogliteConformanceEngine.DATA_BUCKET}/$emptyCat",
            author = "test",
            message = "init",
        )
        val dropped = emptyStore.dropCatalog(emptyCat, author = "test", message = "drop empty")
        assertThat(dropped.name).isEqualTo(emptyCat)
        assertThatThrownBy { emptyStore.getCatalog(emptyCat) }
            .isInstanceOf(HoglakeException.NotFound::class.java)
    }

    @Test
    fun `selector transparently auto-migrates a pre-existing legacy tenant on first access`(
        @TempDir dir: Path,
    ) {
        val catalog = "sel-legacy-${UUID.randomUUID().toString().take(8)}"
        val tenant = "t-$catalog"
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$catalog"

        // Seed a legacy 22-table tenant using legacy HogliteCatalogStore.
        val legacyStore =
            HogliteCatalogStore(
                engine.client,
                HogliteTenantResolver { if (it == catalog) tenant else throw HoglakeException.NotFound(it) },
                dataPathTemplate = "s3://${HogliteConformanceEngine.DATA_BUCKET}/{catalog}",
            )
        legacyStore.createCatalog(catalog, dataPath, author = "legacy", message = "legacy init")
        legacyStore.createNamespace(catalog, "app", author = "legacy", message = "ns")
        val legacyTable =
            legacyStore.createTable(
                catalog,
                "app",
                "metrics",
                listOf(ColumnDef("k", ColType.STRING, nullable = false)),
                author = "legacy",
                message = "tbl",
            )
        legacyStore.commit(
            catalog,
            CommitRequest(
                readSnapshot = legacyStore.getCatalog(catalog).headSnapshotId,
                appends =
                    listOf(
                        TableAppend(
                            namespace = "app",
                            table = "metrics",
                            expectedTableUuid = legacyTable.tableUuid,
                            files =
                                listOf(
                                    FileRegistration(
                                        path = "$dataPath/data/app/metrics/part0.parquet",
                                        recordCount = 7,
                                        fileSizeBytes = 256,
                                    ),
                                ),
                        ),
                    ),
            ),
        )
        assertThat(HogliteMigrations.inspectState(engine.client, tenant)).isEqualTo(TenantSchemaState.Legacy)

        // First access through CatalogStoreSelector auto-migrates transparently and serves all legacy data.
        val backendId = UUID.randomUUID()
        val selector = CatalogStoreSelector(postgres = null, cfg = selectorConfig(dir, backendId))
        val unified = selector.forPlacement(Routing(catalog, BackendKind.HOGLITE, backendId, tenant))
        val info = unified.getCatalog(catalog)
        assertThat(info.name).isEqualTo(catalog)
        assertThat(info.dataPath).isEqualTo(dataPath)
        assertThat(HogliteMigrations.inspectState(engine.client, tenant))
            .isEqualTo(TenantSchemaState.Current(HogliteMigrations.LATEST_VERSION))

        val scanned = unified.planScan(catalog, "app", "metrics")
        assertThat(scanned).hasSize(1)
        assertThat(scanned.single().dataFile.recordCount).isEqualTo(7L)

        // Subsequent writes on the auto-migrated tenant succeed cleanly.
        val nextCommit =
            unified.commit(
                catalog,
                CommitRequest(
                    readSnapshot = unified.getCatalog(catalog).headSnapshotId,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "app",
                                table = "metrics",
                                expectedTableUuid = legacyTable.tableUuid,
                                files =
                                    listOf(
                                        FileRegistration(
                                            path = "$dataPath/data/app/metrics/part1.parquet",
                                            recordCount = 9,
                                            fileSizeBytes = 384,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        assertThat(nextCommit.snapshotId).isGreaterThan(info.headSnapshotId)
        assertThat(unified.planScan(catalog, "app", "metrics")).hasSize(2)
    }
}
