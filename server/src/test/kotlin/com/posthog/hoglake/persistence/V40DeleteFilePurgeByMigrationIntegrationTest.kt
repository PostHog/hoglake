package com.posthog.hoglake.persistence

import com.posthog.hoglake.Database
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset

/**
 * V40 (`hog_delete_file.purge_by`) runs against a database seeded at V39 with
 * an existing live delete file: existing rows read NULL, the column arrives
 * nullable `timestamptz` with no default, new rows round-trip an instant, and
 * re-applying V40 is a no-op.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class V40DeleteFilePurgeByMigrationIntegrationTest {
    private val db = PgTestSupport.freshDatabaseAt("39")

    @AfterAll
    fun tearDown() = db.close()

    @Test
    fun `V40 adds nullable purge_by to hog_delete_file, preserves existing rows as null, and re-runs cleanly`() {
        val catalogId =
            db.jdbi.withHandleUnchecked { h ->
                val cid =
                    h.createQuery(
                        "INSERT INTO hog_catalog (name, data_path) VALUES ('v40', 's3://v40') RETURNING catalog_id",
                    ).mapTo(Long::class.java).one()
                h.execute(
                    "INSERT INTO hog_table (catalog_id, table_id, created_snapshot) VALUES (?, 1, 1)",
                    cid,
                )
                h.execute(
                    """
                    INSERT INTO hog_data_file
                        (catalog_id, data_file_id, table_id, begin_snapshot, path,
                         record_count, file_size_bytes, row_id_start)
                    VALUES (?, 10, 1, 1, 's3://v40/d1.parquet', 100, 1024, 0)
                    """,
                    cid,
                )
                h.execute(
                    """
                    INSERT INTO hog_delete_file
                        (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot,
                         path, delete_count, file_size_bytes)
                    VALUES (?, 11, 1, 10, 2, 's3://v40/dv1.puffin', 5, 64)
                    """,
                    cid,
                )
                cid
            }

        Database.migrate(db.dataSource)

        val colMeta =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                    SELECT data_type, is_nullable, column_default
                      FROM information_schema.columns
                     WHERE table_name = 'hog_delete_file' AND column_name = 'purge_by'
                    """,
                ).map { rs, _ -> Triple(rs.getString(1), rs.getString(2), rs.getString(3)) }.one()
            }
        assertThat(colMeta.first).isEqualTo("timestamp with time zone")
        assertThat(colMeta.second).isEqualTo("YES")
        assertThat(colMeta.third).isNull()

        val existingPurgeBy =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT purge_by FROM hog_delete_file WHERE catalog_id = :cid AND delete_file_id = 11",
                ).bind("cid", catalogId)
                    .map { rs, _ -> rs.getObject("purge_by", OffsetDateTime::class.java)?.toInstant() }
                    .one()
            }
        assertThat(existingPurgeBy).isNull()

        val deadline = Instant.parse("2027-03-01T12:30:00Z")
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_delete_file SET end_snapshot = 3 WHERE catalog_id = ? AND delete_file_id = 11",
                catalogId,
            )
            h.createUpdate(
                """
                INSERT INTO hog_delete_file
                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot,
                     path, delete_count, file_size_bytes, purge_by)
                VALUES (:cid, 12, 1, 10, 3, 's3://v40/dv2.puffin', 7, 96, :purgeBy)
                """,
            ).bind("cid", catalogId)
                .bind("purgeBy", OffsetDateTime.ofInstant(deadline, ZoneOffset.UTC))
                .execute()
        }

        val storedPurgeBy =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT purge_by FROM hog_delete_file WHERE catalog_id = :cid AND delete_file_id = 12",
                ).bind("cid", catalogId)
                    .map { rs, _ -> rs.getObject("purge_by", OffsetDateTime::class.java)?.toInstant() }
                    .one()
            }
        assertThat(storedPurgeBy).isEqualTo(deadline)

        // Idempotent re-run of V40 leaves existing data intact.
        db.jdbi.useHandleUnchecked { h ->
            h.execute("DELETE FROM flyway_schema_history WHERE version::numeric >= 40")
        }
        Database.migrate(db.dataSource)

        val afterRerun =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT purge_by FROM hog_delete_file WHERE catalog_id = :cid AND delete_file_id = 12",
                ).bind("cid", catalogId)
                    .map { rs, _ -> rs.getObject("purge_by", OffsetDateTime::class.java)?.toInstant() }
                    .one()
            }
        assertThat(afterRerun).isEqualTo(deadline)
    }
}
