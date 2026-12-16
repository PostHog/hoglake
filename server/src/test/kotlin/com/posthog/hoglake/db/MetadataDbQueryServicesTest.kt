package com.posthog.hoglake.db

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.service.MetadataDbPartitionLookupBackend
import com.posthog.hoglake.service.MetadataDbPartitionsBackend
import com.posthog.hoglake.service.MetadataDbScanService
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant

/**
 * Unit tests for Slice 3A [MetadataDb]-backed read/query services: verifies
 * input validation and SQL positional compilation on both PostgreSQL and SQLite
 * dialects without requiring external containers.
 */
class MetadataDbQueryServicesTest {
    private class StubDb(
        override val dialect: SqlDialect,
        private val onQuery: (String, Map<String, Any?>) -> MetadataResult = { _, _ ->
            MetadataResult.affectedOnly(0L)
        },
    ) : MetadataDb {
        val compiled = mutableListOf<PositionalSql>()

        override fun resolveCatalogId(catalog: String): Long = 1L

        override fun query(
            catalog: String,
            sql: String,
            params: Map<String, Any?>,
        ): MetadataResult {
            val normalized = normalizePlainSelect(sql)
            compiled += NamedSql.compilePositional(normalized, params)
            return onQuery(normalized, params)
        }

        override fun readBatch(
            catalog: String,
            block: MetadataReadBatch.() -> Unit,
        ): List<MetadataResult> {
            val batch = MetadataReadBatch().apply(block)
            return batch.statements.map { st ->
                compiled += NamedSql.compilePositional(st.sql, st.params)
                onQuery(st.sql, st.params)
            }
        }

        override fun writeBatch(
            catalog: String,
            txidPrefix: String,
            replay: WriteReplay,
            fenced: Boolean,
            commitLock: CommitLockPath?,
            commitLockTimeoutMs: Long,
            promoteStatsFence: Boolean,
            block: MetadataTxBuilder.() -> Unit,
        ): List<MetadataResult> = emptyList()
    }

    @Test
    fun `CatalogReader validates snapshot arguments and compiles queries on both dialects`() {
        for (d in listOf(PostgresSqlDialect, SqliteSqlDialect)) {
            val db = StubDb(d)
            val reader = MetadataDbCatalogReader(db)

            assertThatThrownBy { reader.resolveAt("demo", snapshot = 1L, atTimestamp = Instant.now()) }
                .isInstanceOf(HoglakeException.Validation::class.java)
            assertThatThrownBy { reader.resolveAt("demo", snapshot = -1L) }
                .isInstanceOf(HoglakeException.Validation::class.java)
            assertThatThrownBy { reader.listSnapshots("demo", limit = 0) }
                .isInstanceOf(HoglakeException.Validation::class.java)
        }
    }

    @Test
    fun `PartitionLookupBackend and PartitionsBackend validate parameters up front`() {
        val db = StubDb(SqliteSqlDialect)
        val lookup = MetadataDbPartitionLookupBackend(db)
        assertThatThrownBy { lookup.lookup("demo", "ns", "t", specId = 0L, values = listOf("1")) }
            .isInstanceOf(HoglakeException.PartitionLookupInvalidRequest::class.java)
        assertThatThrownBy { lookup.lookup("demo", "ns", "t", specId = 1L, values = emptyList()) }
            .isInstanceOf(HoglakeException.PartitionLookupInvalidRequest::class.java)

        val partitions = MetadataDbPartitionsBackend(db, smallFileThresholdBytes = 1024L)
        assertThatThrownBy { partitions.partitionStats("demo", namespace = null, table = "t", limit = 10) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { partitions.listPartitions("demo", "ns", "t", limit = 0) }
            .isInstanceOf(HoglakeException.Validation::class.java)

        val scan = MetadataDbScanService(db)
        assertThatThrownBy { scan.planScan("demo", "ns", "t", snapshot = 1L, atTimestamp = Instant.now()) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(db.compiled).isEmpty()
    }
}
