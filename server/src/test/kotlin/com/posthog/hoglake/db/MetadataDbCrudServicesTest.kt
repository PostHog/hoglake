package com.posthog.hoglake.db

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceRunStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.persistence.MetadataDbOffsetStore
import com.posthog.hoglake.service.MetadataDbMaintenanceStatusStorage
import com.posthog.hoglake.service.MetadataDbUploadBackend
import com.posthog.hoglake.service.MetadataDbViewBackend
import com.posthog.hoglake.service.OptionsService
import com.posthog.hoglake.service.PatchField
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

/**
 * Unit tests for Slice 2 [MetadataDb]-backed services: verifies validation,
 * hooks, and that every emitted SQL statement compiles cleanly via
 * [NamedSql.compilePositional] under both PostgreSQL and SQLite dialects.
 */
class MetadataDbCrudServicesTest {
    private class RecordingDb(
        override val dialect: SqlDialect,
        private val onQuery: (String, Map<String, Any?>) -> MetadataResult = { _, _ ->
            MetadataResult.affectedOnly(0L)
        },
        private val onWrite: (List<MetadataStatement>) -> List<MetadataResult> = { stmts ->
            stmts.map { MetadataResult.affectedOnly(1L) }
        },
    ) : MetadataDb {
        val compiledSql = mutableListOf<PositionalSql>()

        override fun resolveCatalogId(catalog: String): Long = 1L

        override fun query(
            catalog: String,
            sql: String,
            params: Map<String, Any?>,
        ): MetadataResult {
            val normalized = normalizePlainSelect(sql)
            compiledSql += NamedSql.compilePositional(normalized, params)
            return onQuery(normalized, params)
        }

        override fun readBatch(
            catalog: String,
            block: MetadataReadBatch.() -> Unit,
        ): List<MetadataResult> {
            val batch = MetadataReadBatch().apply(block)
            return batch.statements.map { st ->
                compiledSql += NamedSql.compilePositional(st.sql, st.params)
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
        ): List<MetadataResult> {
            val tx = MetadataTxBuilder().apply(block)
            for (st in tx.statements) {
                compiledSql += NamedSql.compilePositional(st.sql, st.params)
            }
            return onWrite(tx.statements)
        }
    }

    @Test
    fun `OptionsService validates retention and compiles SQL on both dialects`() {
        for (dialect in listOf(PostgresSqlDialect, SqliteSqlDialect)) {
            val db =
                RecordingDb(
                    dialect = dialect,
                    onWrite = { stmts ->
                        stmts.mapIndexed { idx, st ->
                            if (idx == stmts.lastIndex) {
                                MetadataResult.fromRaw(
                                    cols =
                                        listOf(
                                            "snapshot_retention_seconds",
                                            "consumer_floor",
                                            "earliest_snapshot_id",
                                        ),
                                    rawRows = listOf(listOf(3600L, dialect.bindBool(false), 0L)),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            } else {
                                MetadataResult.affectedOnly(1L)
                            }
                        }
                    },
                )
            val svc = OptionsService(db)
            assertThatThrownBy {
                svc.patch("demo", PatchField.Set(-5L), null, author = "alice", message = "bad")
            }.isInstanceOf(HoglakeException.Validation::class.java)

            val patched = svc.patch("demo", PatchField.Set(3600L), false, author = "alice", message = "set")
            assertThat(patched.snapshotRetentionSeconds).isEqualTo(3600L)
            assertThat(patched.consumerFloor).isFalse()
            assertThat(db.compiledSql).isNotEmpty()
        }
    }

    @Test
    fun `OffsetStore validates consumerId and compiles RETURNING queries on both dialects`() {
        val now = Instant.parse("2026-12-15T12:00:00.000Z")
        val uuid = UUID.randomUUID()
        for (dialect in listOf(PostgresSqlDialect, SqliteSqlDialect)) {
            val db =
                RecordingDb(
                    dialect = dialect,
                    onWrite = { stmts ->
                        stmts.map { st ->
                            if ("hog_consumer_offset" in st.sql && "INSERT INTO" in st.sql) {
                                MetadataResult.fromRaw(
                                    cols = listOf("consumer_id", "table_uuid", "committed_snapshot", "updated_at"),
                                    rawRows =
                                        listOf(
                                            listOf("c1", dialect.bindUuid(uuid), 5L, dialect.bindInstant(now)),
                                        ),
                                    affected = 1L,
                                    dialect = dialect,
                                )
                            } else {
                                MetadataResult.affectedOnly(0L)
                            }
                        }
                    },
                )
            val store = MetadataDbOffsetStore(db)
            assertThatThrownBy { store.upsert("demo", "", uuid, 1L) }
                .isInstanceOf(HoglakeException.Validation::class.java)
            assertThatThrownBy { store.upsert("demo", "x".repeat(129), uuid, 1L) }
                .isInstanceOf(HoglakeException.Validation::class.java)

            val res = store.upsertAndReleaseAncestors("demo", "c1", uuid, 5L)
            assertThat(res.committedSnapshot).isEqualTo(5L)
            store.releaseSupersededOffsets("demo")
            store.listAll("demo")
            // Every RETURNING statement must carry a leading space so Hoglite classifies it as a query.
            val returningStmts = db.compiledSql.filter { "returning" in it.sql.lowercase() }
            assertThat(returningStmts).isNotEmpty()
            assertThat(returningStmts).allSatisfy { assertThat(it.sql.lowercase()).contains(" returning ") }
        }
    }

    @Test
    fun `UploadBackend enforces validation and custom dataPath hooks on both dialects`() {
        val owner = UUID.randomUUID()
        val id = UUID.randomUUID()
        val now = Instant.parse("2026-12-15T12:00:00.000Z")
        for (dialect in listOf(PostgresSqlDialect, SqliteSqlDialect)) {
            val db =
                RecordingDb(
                    dialect = dialect,
                    onQuery = { sql, _ ->
                        if ("SELECT data_path" in sql) {
                            MetadataResult.fromRaw(
                                cols = listOf("data_path"),
                                rawRows = listOf(listOf("s3://bucket/demo")),
                                affected = 0L,
                                dialect = dialect,
                            )
                        } else {
                            MetadataResult.affectedOnly(0L)
                        }
                    },
                    onWrite = { stmts ->
                        stmts.mapIndexed { idx, _ ->
                            if (idx == stmts.lastIndex) {
                                MetadataResult.fromRaw(
                                    cols =
                                        listOf(
                                            "upload_id",
                                            "owner",
                                            "prefix",
                                            "path",
                                            "file_kind",
                                            "state",
                                            "expires_at",
                                        ),
                                    rawRows =
                                        listOf(
                                            listOf(
                                                dialect.bindUuid(id),
                                                dialect.bindUuid(owner),
                                                "s3://bucket/demo/p",
                                                "s3://bucket/demo/p/file.parquet",
                                                "data",
                                                "active",
                                                dialect.bindInstant(now),
                                            ),
                                        ),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            } else {
                                MetadataResult.affectedOnly(1L)
                            }
                        }
                    },
                )
            val rejectedByHook =
                MetadataDbUploadBackend(
                    db = db,
                    verifyClaimPath = { _, _, _ -> false },
                )
            assertThatThrownBy {
                rejectedByHook.claim("demo", id, owner, "s3://bucket/demo/p", "data", null)
            }.isInstanceOf(HoglakeException.CommitConflict::class.java)

            assertThatThrownBy {
                rejectedByHook.claim("demo", id, owner, "s3://bucket/demo/p", "bogus", null)
            }.isInstanceOf(HoglakeException.Validation::class.java)
            assertThatThrownBy {
                rejectedByHook.scheduleExpired("demo", limit = 0)
            }.isInstanceOf(HoglakeException.Validation::class.java)
        }
    }

    @Test
    fun `MaintenanceRunStore and MaintenanceStatusStorage compile all queries on both dialects`() {
        val now = Instant.parse("2026-12-15T12:00:00.000Z")
        for (dialect in listOf(PostgresSqlDialect, SqliteSqlDialect)) {
            val db =
                RecordingDb(
                    dialect = dialect,
                    onQuery = { sql, _ ->
                        when {
                            "snapshot_retention_seconds" in sql ->
                                MetadataResult.fromRaw(
                                    cols =
                                        listOf(
                                            "name",
                                            "snapshot_retention_seconds",
                                            "consumer_floor",
                                            "earliest_snapshot_id",
                                            "last_snapshot_id",
                                        ),
                                    rawRows = listOf(listOf("demo", 3600L, dialect.bindBool(true), 0L, 10L)),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            "pending_files" in sql ->
                                MetadataResult.fromRaw(
                                    cols = listOf("pending_files", "failed_files"),
                                    rawRows = listOf(listOf(2L, 1L)),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            "queued_removals" in sql ->
                                MetadataResult.fromRaw(
                                    cols = listOf("queued_removals", "oldest_queued_at"),
                                    rawRows = listOf(listOf(4L, dialect.bindInstant(now))),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            "small_files" in sql ->
                                MetadataResult.fromRaw(
                                    cols = listOf("small_files"),
                                    rawRows = listOf(listOf(7L)),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            "SELECT catalog_id" in sql ->
                                MetadataResult.fromRaw(
                                    cols = listOf("catalog_id"),
                                    rawRows = listOf(listOf(1L)),
                                    affected = 0L,
                                    dialect = dialect,
                                )
                            else -> MetadataResult.affectedOnly(0L)
                        }
                    },
                )
            val runStore = MetadataDbMaintenanceRunStore(db)
            runStore.record(
                "demo",
                MaintenanceTask.CLEANUP,
                MaintenanceTrigger.MANUAL,
                now,
                now.plusSeconds(1),
                MaintenanceRunStatus.OK,
                null,
                mapOf("ok" to true),
            )
            runStore.purge("demo", 3600L)
            val storage = MetadataDbMaintenanceStatusStorage(db)
            val snap = storage.readCatalogStatus("demo", 1024L)
            assertThat(snap.pendingFiles).isEqualTo(2L)
            assertThat(snap.failedFiles).isEqualTo(1L)
            assertThat(snap.queuedRemovals).isEqualTo(4L)
            assertThat(snap.smallFiles).isEqualTo(7L)
            assertThat(db.compiledSql).isNotEmpty()
        }
    }

    @Test
    fun `ViewBackend validates create, drop, and rename inputs up front`() {
        val db = RecordingDb(SqliteSqlDialect)
        val views = MetadataDbViewBackend(db)
        assertThatThrownBy { views.create("demo", "ns", "1bad", "SELECT 1") }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { views.create("demo", "ns", "v1", "") }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { views.drop("demo", "ns", "v1", author = null, message = null) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { views.rename("demo", "ns", "v1", "1bad") }
            .isInstanceOf(HoglakeException.Validation::class.java)
    }
}
