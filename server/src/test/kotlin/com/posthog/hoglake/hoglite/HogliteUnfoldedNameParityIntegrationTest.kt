package com.posthog.hoglake.hoglite

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * Letter case in the names the case-insensitive name model leaves alone
 * (docs/identifier-case.md §Scope), the same scenario on both stores:
 * catalog names are lowercase only and looked up exactly, and consumer
 * ids are compared byte for byte. Namespace, table, view and column names
 * are HogliteNameCaseParityIntegrationTest's.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteUnfoldedNameParityIntegrationTest {
    private val db by lazy { PgTestSupport.freshDatabase().also { pgStarted = true } }
    private var pgStarted = false
    private val engine by lazy { HogliteConformanceEngine().also { engineStarted = true } }
    private var engineStarted = false
    private var counter = 0

    @AfterAll
    fun close() {
        if (pgStarted) db.close()
        if (engineStarted) engine.close()
    }

    private fun store(lite: Boolean): CatalogStore =
        if (lite) {
            engine.store
        } else {
            PostgresCatalogStore(CatalogService(db.jdbi), CommitService(db.jdbi), ScanService(db.jdbi))
        }

    private fun fixture(
        lite: Boolean,
        body: (CatalogStore, String) -> Unit,
    ) {
        val store = store(lite)
        val cat = "unfolded${counter++}"
        store.createCatalog(cat, "s3://hoglake-it/$cat")
        body(store, cat)
    }

    // ---- catalogs ---------------------------------------------------------

    @Test fun `PostgreSQL catalog names are lowercase only and looked up exactly`() = catalogs(false)

    @Test fun `hoglite catalog names are lowercase only and looked up exactly`() = catalogs(true)

    private fun catalogs(lite: Boolean) =
        fixture(lite) { store, cat ->
            assertThatThrownBy { store.createCatalog("Unfolded-Upper$counter", "s3://hoglake-it/upper$counter") }
                .isInstanceOf(HoglakeException.Validation::class.java)
                .hasMessageContaining("invalid catalog name")
            assertThat(store.getCatalog(cat).name).isEqualTo(cat)
            assertThatThrownBy { store.getCatalog(cat.uppercase()) }
                .isInstanceOf(HoglakeException.NotFound::class.java)
        }

    // ---- consumer ids -----------------------------------------------------

    @Test fun `PostgreSQL consumer ids differing only by case are distinct`() = consumers(false)

    @Test fun `hoglite consumer ids differing only by case are distinct`() = consumers(true)

    private fun consumers(lite: Boolean) =
        fixture(lite) { store, cat ->
            store.createNamespace(cat, "ns")
            val first = store.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
            // Table u exists only to move the catalog head past first's snapshot.
            store.createTable(cat, "ns", "u", listOf(ColumnDef("id", ColType.LONG)))
            val later = store.getCatalog(cat).headSnapshotId
            store.commitOffset(cat, "Reader", first.tableUuid, first.readSnapshotId)
            store.commitOffset(cat, "reader", first.tableUuid, later)
            assertThat(store.getOffset(cat, "Reader", first.tableUuid).committedSnapshot)
                .isEqualTo(first.readSnapshotId)
            assertThat(store.getOffset(cat, "reader", first.tableUuid).committedSnapshot).isEqualTo(later)
            assertThat(store.listOffsets(cat, "READER")).isEmpty()
            assertThat(store.listConsumers(cat).map { it.consumerId }.toSet())
                .containsExactlyInAnyOrder("Reader", "reader")
        }
}
