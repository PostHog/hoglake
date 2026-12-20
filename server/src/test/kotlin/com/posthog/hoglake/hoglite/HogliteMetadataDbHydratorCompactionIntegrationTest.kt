package com.posthog.hoglake.hoglite

import com.posthog.hoglake.db.HogliteMetadataDb
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataDbHydratorCompactionContractIntegrationTest
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * Runs [MetadataDbHydratorCompactionContractIntegrationTest] against a real
 * converged Hoglite engine (`HogliteMigrations.bootstrapTx` -> [HogliteMetadataDb]).
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteMetadataDbHydratorCompactionIntegrationTest : MetadataDbHydratorCompactionContractIntegrationTest() {
    private lateinit var engine: HogliteConformanceEngine
    override lateinit var db: MetadataDb

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
        db = HogliteMetadataDb(engine.client, HogliteConformanceEngine.TENANTS)
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    override fun freshCatalog(prefix: String): Pair<String, String> {
        val name = "$prefix-hl-${UUID.randomUUID().toString().take(8)}"
        val tenant = HogliteConformanceEngine.TENANTS.tenantFor(name)
        val dataPath = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$name"
        engine.client.createTenant(tenant, dataPath)
        val (bootTx, _) = HogliteMigrations.bootstrapTx(name, dataPath, "test", "init")
        engine.client.tx(tenant, "boot-${UUID.randomUUID()}", null, bootTx.statements())
        return name to dataPath
    }
}
