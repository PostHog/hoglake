package com.posthog.hoglake.db

import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.testing.PgTestSupport
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * Runs [MetadataDbHydratorCompactionContractIntegrationTest] against real
 * PostgreSQL via [PostgresMetadataDb].
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresMetadataDbHydratorCompactionIntegrationTest : MetadataDbHydratorCompactionContractIntegrationTest() {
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
}
