package com.posthog.hoglake.db

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PostgresMetadataDbIntegrationTest {
    private val pg = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(pg.jdbi)
    private val db = PostgresMetadataDb(pg.jdbi)

    @AfterAll
    fun tearDown() = pg.close()

    @Test
    fun `query, readBatch, and guarded writeBatch round-trip against PostgreSQL`() {
        val cat = catalogs.createCatalog("mdb_pg_demo", "s3://bucket/mdb_pg_demo")
        val catalogId = db.resolveCatalogId(cat.name)
        assertThat(catalogId).isEqualTo(cat.catalogId)

        val batch =
            db.readBatch(cat.name) {
                query(
                    "SELECT catalog_id, name, consumer_floor, earliest_snapshot_id " +
                        "FROM hog_catalog WHERE catalog_id = :cid",
                    mapOf("cid" to catalogId),
                )
                query(
                    "SELECT COUNT(*) AS n FROM hog_snapshot WHERE catalog_id = :cid",
                    mapOf("cid" to catalogId),
                )
            }
        assertThat(batch[0].singleRow().string("name")).isEqualTo(cat.name)
        assertThat(batch[0].singleRow().bool("consumer_floor")).isTrue()
        assertThat(batch[1].singleRow().long("n")).isEqualTo(1L)

        // Guarded update succeeds and returns readback.
        val writeRes =
            db.writeBatch(cat.name, "test-options") {
                expectOne(
                    "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :cid AND consumer_floor = true",
                    mapOf("cid" to catalogId),
                ) { HoglakeException.CommitConflict("unexpected consumer_floor") }
                affectOne(
                    "UPDATE hog_catalog SET consumer_floor = :floor, snapshot_retention_seconds = :ret " +
                        "WHERE catalog_id = :cid",
                    mapOf("floor" to false, "ret" to 3600L, "cid" to catalogId),
                ) { HoglakeException.NotFound("catalog missing") }
                query(
                    "SELECT consumer_floor, snapshot_retention_seconds FROM hog_catalog WHERE catalog_id = :cid",
                    mapOf("cid" to catalogId),
                )
            }
        assertThat(writeRes[2].singleRow().bool("consumer_floor")).isFalse()
        assertThat(writeRes[2].singleRow().longOrNull("snapshot_retention_seconds")).isEqualTo(3600L)

        // Guard failure rolls back earlier statements in the same writeBatch.
        assertThatThrownBy {
            db.writeBatch(cat.name, "test-rollback") {
                execute(
                    "UPDATE hog_catalog SET snapshot_retention_seconds = :ret WHERE catalog_id = :cid",
                    mapOf("ret" to TypedNull.BIGINT, "cid" to catalogId),
                )
                expectZero(
                    "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :cid",
                    mapOf("cid" to catalogId),
                ) { HoglakeException.CommitConflict("guard tripped") }
            }
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("guard tripped")

        val afterRollback =
            db.query(
                cat.name,
                "SELECT snapshot_retention_seconds FROM hog_catalog WHERE catalog_id = :cid",
                mapOf("cid" to catalogId),
            ).singleRow().longOrNull(0)
        assertThat(afterRollback).isEqualTo(3600L)
    }

    @Test
    fun `a scalar guard reads a boolean answer as 1 or 0, as SQLite returns it`() {
        val cat = catalogs.createCatalog("mdb_pg_bool_guard", "s3://bucket/mdb_pg_bool_guard")
        db.writeBatch(cat.name, "test-bool-guard") {
            expectOne(
                "SELECT EXISTS (SELECT 1 FROM hog_catalog WHERE catalog_id = :cid)",
                mapOf("cid" to cat.catalogId),
            ) { HoglakeException.CommitConflict("unexpected") }
            expectZero(
                "SELECT EXISTS (SELECT 1 FROM hog_catalog WHERE catalog_id = :cid AND name = 'nope')",
                mapOf("cid" to cat.catalogId),
            ) { HoglakeException.CommitConflict("unexpected") }
        }
        assertThatThrownBy {
            db.writeBatch(cat.name, "test-bool-guard-fails") {
                expectOne(
                    "SELECT EXISTS (SELECT 1 FROM hog_catalog WHERE catalog_id = :cid AND name = 'nope')",
                    mapOf("cid" to cat.catalogId),
                ) { HoglakeException.CommitConflict("false is 0") }
            }
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("false is 0")
    }
}
