package com.posthog.hoglake.db

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.store.MetadataDbCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * Runs [MetadataDbCatalogStoreContractIntegrationTest] against real PostgreSQL
 * via [PostgresMetadataDb].
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresMetadataDbCatalogStoreIntegrationTest : MetadataDbCatalogStoreContractIntegrationTest() {
    private val pg = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(pg.jdbi)
    override val db: MetadataDb = PostgresMetadataDb(pg.jdbi)

    @AfterAll
    fun tearDown() = pg.close()

    override fun freshCatalog(prefix: String): Pair<String, String> {
        val name = "$prefix-pg-${UUID.randomUUID().toString().take(8)}"
        val dataPath = "s3://bucket/$name"
        catalogs.createCatalog(name, dataPath)
        return name to dataPath
    }

    @Test
    fun `default lifecycle enforces data_path validation, disjoint prefixes, and fenced catalog drop`() {
        val store = MetadataDbCatalogStore(db)
        val suffix = UUID.randomUUID().toString().take(8)
        val c1 = "lc-a-$suffix"
        val c2 = "lc-b-$suffix"
        val created = store.createCatalog(c1, "s3://bucket/$c1", author = "test", message = "init")
        assertThat(created.dataPath).isEqualTo("s3://bucket/$c1")
        assertThat(store.listCatalogs(setOf(c1)).map { it.name }).containsExactly(c1)

        // Invalid non-s3 path is rejected.
        assertThatThrownBy {
            store.createCatalog("lc-bad-$suffix", "/local/path", author = "test", message = "bad")
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Overlapping prefix in either direction is rejected.
        assertThatThrownBy {
            store.createCatalog(c2, "s3://bucket/$c1/sub", author = "test", message = "overlap")
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Non-empty catalog drop is refused under lock, then succeeds once emptied.
        store.createNamespace(c1, "ns1", author = "test", message = "ns")
        assertThatThrownBy {
            store.dropCatalog(c1, author = "test", message = "drop blocked")
        }.isInstanceOf(HoglakeException.CatalogNotEmpty::class.java)

        store.dropNamespace(c1, "ns1", author = "test", message = "drop ns")
        val dropped = store.dropCatalog(c1, author = "test", message = "drop ok")
        assertThat(dropped.name).isEqualTo(c1)
        assertThatThrownBy { store.getCatalog(c1) }.isInstanceOf(HoglakeException.NotFound::class.java)
    }
}
