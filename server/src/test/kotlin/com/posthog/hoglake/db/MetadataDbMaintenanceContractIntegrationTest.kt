package com.posthog.hoglake.db

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceRunStatus
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.persistence.MetadataDbMaintenanceRunStore
import com.posthog.hoglake.service.MetadataDbCleanupBackend
import com.posthog.hoglake.service.MetadataDbExpiryBackend
import com.posthog.hoglake.service.MetadataDbRetirementBackend
import com.posthog.hoglake.service.RemovalStore
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * Shared behavioral parity contract for Slice 4A maintenance backends
 * ([MetadataDbExpiryBackend], [MetadataDbRetirementBackend], and
 * [MetadataDbCleanupBackend]) on the converged `hog_*` schema.
 *
 * Subclassed once against real PostgreSQL and once against real converged
 * Hoglite so both engines prove identical SQL and maintenance semantics.
 */
abstract class MetadataDbMaintenanceContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private class FakeRemovalStore(existingPaths: Iterable<String>) :
        RemovalStore("http://127.0.0.1:1", "us-east-1", "k", "s", true) {
        val objects = existingPaths.toMutableSet()

        override fun deleteBatch(paths: Collection<String>): Map<String, String> {
            paths.forEach { objects.remove(it) }
            return emptyMap()
        }

        override fun deleteIfExists(pathUri: String): Outcome =
            if (objects.remove(pathUri)) Outcome.REMOVED else Outcome.MISSING
    }

    @Test
    fun `expiry, chained retirement, and cleanup drain work identically on both engines`() {
        val (catalog, dataPath) = freshCatalog("mnt")
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        val oldTableUuid = UUID.randomUUID()
        val newTableUuid = UUID.randomUUID()
        val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        val oldTime = now.minusSeconds(7_200)
        val midTime = now.minusSeconds(3_600)
        val freshTime = now.minusSeconds(10)

        val endedDataPath = "$dataPath/data/ns/t/ended.parquet"
        val endedDvPath = "$dataPath/data/ns/t/ended.puffin"
        val liveDataPath = "$dataPath/data/ns/t/live.parquet"
        val droppedDataPath = "$dataPath/data/ns/old/dropped.parquet"
        val droppedDvPath = "$dataPath/data/ns/old/dropped.puffin"
        val stagingReadyPath = "$dataPath/data/ns/t/staging_ready.parquet"
        val stagingFreshPath = "$dataPath/data/ns/t/staging_fresh.parquet"
        val sharedRefPath = "$dataPath/data/ns/t/shared.parquet"

        db.writeBatch(catalog, "seed-maint") {
            execute(
                """
                UPDATE hog_catalog
                   SET last_snapshot_id = 3, schema_version = 3,
                       next_namespace_id = 2, next_table_id = 3, next_file_id = 20,
                       snapshot_retention_seconds = 1800,
                       consumer_floor = ${d.boolLit(true)}
                 WHERE catalog_id = :cid
                """,
                mapOf("cid" to cid),
            )
            // Make snapshot 0 old so floor can advance past 0, 1, 2 to 3.
            execute(
                "UPDATE hog_snapshot SET snapshot_time = :ts WHERE catalog_id = :cid AND snapshot_id = 0",
                mapOf("cid" to cid, "ts" to oldTime.minusSeconds(60)),
            )
            for ((sid, ts) in listOf(1L to oldTime, 2L to midTime, 3L to freshTime)) {
                execute(
                    """
                    ${d.insertIgnorePrefix()} hog_snapshot
                        (catalog_id, snapshot_id, snapshot_time, schema_version, author)
                    VALUES (:cid, :sid, :ts, :sid, 'alice')
                    ${d.insertIgnoreSuffix("catalog_id, snapshot_id")}
                    """,
                    mapOf("cid" to cid, "sid" to sid, "ts" to ts),
                )
            }
            execute(
                """
                INSERT INTO hog_namespace (catalog_id, namespace_id, name, dropped, created_at)
                VALUES (:cid, 1, 'ns', ${d.boolLit(false)}, :ts)
                """,
                mapOf("cid" to cid, "ts" to oldTime),
            )
            // Table 1: dropped at snapshot 2 (eligible for retirement once floor >= 2).
            execute(
                """
                INSERT INTO hog_table
                    (catalog_id, table_id, table_uuid, created_snapshot, dropped_snapshot, next_field_id)
                VALUES (:cid, 1, :uuid, 1, 2, 2)
                """,
                mapOf("cid" to cid, "uuid" to d.bindUuid(oldTableUuid)),
            )
            // Table 2: replacement of Table 1 created at snapshot 2, still live.
            execute(
                """
                INSERT INTO hog_table
                    (catalog_id, table_id, table_uuid, created_snapshot, dropped_snapshot,
                     next_field_id, replaced_table_id)
                VALUES (:cid, 2, :uuid, 2, NULL, 2, 1)
                """,
                mapOf("cid" to cid, "uuid" to d.bindUuid(newTableUuid)),
            )
            execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, end_snapshot, namespace_id, name)
                VALUES (:cid, 1, 1, 2, 1, 't')
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_table_version
                    (catalog_id, table_id, begin_snapshot, end_snapshot, namespace_id, name)
                VALUES (:cid, 2, 2, NULL, 1, 't')
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_column
                    (catalog_id, table_id, field_id, begin_snapshot, end_snapshot, name, col_type, nullable, ordinal)
                VALUES (:cid, 2, 1, 2, NULL, 'id', :ct, ${d.boolLit(false)}, 0)
                """,
                mapOf("cid" to cid, "ct" to ColType.LONG.wire),
            )
            // Superseded consumer offset on old table (snap 1) + reconciled offset on replacement table (snap 3).
            // Expiry Phase A must release the old offset so floor can advance to 3!
            execute(
                """
                INSERT INTO hog_consumer_offset (catalog_id, consumer_id, table_uuid, committed_snapshot, updated_at)
                VALUES (:cid, 'c1', :oldUuid, 1, :ts)
                """,
                mapOf("cid" to cid, "oldUuid" to d.bindUuid(oldTableUuid), "ts" to oldTime),
            )
            execute(
                """
                INSERT INTO hog_consumer_offset (catalog_id, consumer_id, table_uuid, committed_snapshot, updated_at)
                VALUES (:cid, 'c1', :newUuid, 3, :ts)
                """,
                mapOf("cid" to cid, "newUuid" to d.bindUuid(newTableUuid), "ts" to freshTime),
            )

            // Dropped table 1 has 1 live data file + 1 live DV (must be retired by retirement!).
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (:cid, 1, 1, 1, NULL, :p, 10, 100, 0, 'provided')
                """,
                mapOf("cid" to cid, "p" to droppedDataPath),
            )
            execute(
                """
                INSERT INTO hog_delete_file
                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot, end_snapshot,
                     path, delete_count, file_size_bytes)
                VALUES (:cid, 10, 1, 1, 1, NULL, :p, 2, 32)
                """,
                mapOf("cid" to cid, "p" to droppedDvPath),
            )

            // Live table 2 has:
            //   - ended data file 2 (end=2) + riding DV 11
            //   - live data file 3 (live)
            //   - live data file 4 referencing sharedRefPath (to test referenced-path protection in cleanup)
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (:cid, 2, 2, 2, 3, :p, 20, 200, 0, 'provided')
                """,
                mapOf("cid" to cid, "p" to endedDataPath),
            )
            execute(
                """
                INSERT INTO hog_delete_file
                    (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot, end_snapshot,
                     path, delete_count, file_size_bytes)
                VALUES (:cid, 11, 2, 2, 2, 3, :p, 1, 16)
                """,
                mapOf("cid" to cid, "p" to endedDvPath),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (:cid, 3, 2, 3, NULL, :p, 30, 300, 20, 'provided')
                """,
                mapOf("cid" to cid, "p" to liveDataPath),
            )
            execute(
                """
                INSERT INTO hog_data_file
                    (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot, path,
                     record_count, file_size_bytes, row_id_start, stats_state)
                VALUES (:cid, 4, 2, 3, NULL, :p, 40, 400, 50, 'provided')
                """,
                mapOf("cid" to cid, "p" to sharedRefPath),
            )

            // Seed staging tickets (one past grace, one still fresh) + a removal row for sharedRefPath
            // + an old commit receipt to verify receipt purge.
            execute(
                """
                INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                VALUES (:cid, :p, 'data', 'compaction_staging', :ts)
                """,
                mapOf("cid" to cid, "p" to stagingReadyPath, "ts" to oldTime),
            )
            execute(
                """
                INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                VALUES (:cid, :p, 'data', 'compaction_staging', :ts)
                """,
                mapOf("cid" to cid, "p" to stagingFreshPath, "ts" to freshTime),
            )
            execute(
                """
                INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                VALUES (:cid, :p, 'data', 'snapshot_expiry', :ts)
                """,
                mapOf("cid" to cid, "p" to sharedRefPath, "ts" to oldTime),
            )
            execute(
                """
                INSERT INTO hog_commit_receipt
                    (catalog_id, idempotency_key, snapshot_id, schema_version, created_at)
                VALUES (:cid, :oldKey, 1, 1, :ts)
                """,
                mapOf(
                    "cid" to cid,
                    "oldKey" to d.bindUuid(UUID.randomUUID()),
                    "ts" to now.minusSeconds(10L * 24 * 60 * 60),
                ),
            )
        }

        // 1. Run Expiry with chained Retirement!
        val retirement = MetadataDbRetirementBackend(db)
        val expiry = MetadataDbExpiryBackend(db, retirement = retirement)
        val expRes = expiry.runOnce(catalog, batchSize = 100, trigger = MaintenanceTrigger.MANUAL)

        assertThat(expRes.offsetsReleased).isEqualTo(1L)
        assertThat(expRes.newEarliestSnapshotId).isEqualTo(3L)
        assertThat(expRes.snapshotsExpired).isEqualTo(3L) // snapshots 0, 1, 2
        assertThat(expRes.dataFilesQueued).isEqualTo(1L) // ended file 2
        assertThat(expRes.deleteFilesQueued).isEqualTo(1L) // ended DV 11
        assertThat(expRes.purgeFailures).isEqualTo(0L)

        // Verify chained retirement already retired dropped table 1's file + DV and recorded its run!
        val remainingDroppedFiles =
            db.query(
                catalog,
                "SELECT COUNT(*) FROM hog_data_file WHERE catalog_id = :cid AND table_id = 1",
                mapOf("cid" to cid),
            ).firstRow()!!.long(0)
        assertThat(remainingDroppedFiles).isEqualTo(0L)

        // 2. Run Cleanup against FakeRemovalStore!
        val objects =
            FakeRemovalStore(
                listOf(
                    endedDataPath,
                    endedDvPath,
                    droppedDataPath,
                    droppedDvPath,
                    stagingReadyPath,
                    stagingFreshPath,
                    sharedRefPath,
                    liveDataPath,
                ),
            )
        if (d.engine == DbEngine.SQLITE) {
            val unverified = MetadataDbCleanupBackend(db = db, removalStore = objects)
            assertThatThrownBy { unverified.runOnce(catalog, batchSize = 50, trigger = MaintenanceTrigger.MANUAL) }
                .isInstanceOf(HoglakeException.DataPathUnverified::class.java)
        }
        val cleanup =
            MetadataDbCleanupBackend(
                db = db,
                removalStore = objects,
                stagingGraceSeconds = 3_600L,
                receiptRetentionSeconds = 7L * 24 * 60 * 60,
                resolveExpectedDataPath = { _, cat -> cat.dataPath },
            )
        val clnRes = cleanup.runOnce(catalog, batchSize = 50, trigger = MaintenanceTrigger.MANUAL)

        // Deleted: endedDataPath, endedDvPath, droppedDataPath, droppedDvPath, stagingReadyPath = 5 objects!
        assertThat(clnRes.removed).isEqualTo(5L)
        assertThat(clnRes.objectsRemoved).isEqualTo(5L)
        // sharedRefPath is still referenced by live file 4 -> skipped, NOT deleted!
        assertThat(clnRes.stillReferenced).isEqualTo(1L)
        assertThat(objects.objects).containsExactlyInAnyOrder(liveDataPath, sharedRefPath, stagingFreshPath)
        // Old commit receipt purged!
        assertThat(clnRes.receiptsPurged).isEqualTo(1L)

        // Verify all 3 maintenance tasks recorded OK ledger rows!
        val runStore = MetadataDbMaintenanceRunStore(db)
        val runs = runStore.history(catalog, task = null, before = null, limit = 10)
        val okByTask = runs.filter { it.status == MaintenanceRunStatus.OK }.map { it.task }.toSet()
        assertThat(okByTask).contains(
            MaintenanceTask.EXPIRY,
            MaintenanceTask.RETIREMENT,
            MaintenanceTask.CLEANUP,
        )
    }
}
