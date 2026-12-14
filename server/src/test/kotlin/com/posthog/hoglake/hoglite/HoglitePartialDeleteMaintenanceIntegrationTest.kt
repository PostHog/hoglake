package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.ExpiryResult
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.service.PatchField
import com.posthog.hoglake.service.RemovalStore
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.model.NoSuchKeyException
import java.util.UUID

/**
 * A partial DELETE through the scheduled maintenance order on Hoglite:
 * expiry (with retirement, as the expire route runs it) and then
 * cleanup, against real objects in MinIO.
 *
 * A DELETE commits a deletion vector and never ends its data file, so
 * the file stays referenced: expiry must not queue it and cleanup must
 * not delete it, while a vector the next DELETE superseded is reclaimed.
 * The superseded vector is the positive control: a sweep that queued
 * nothing would pass the keep assertions without proving anything.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HoglitePartialDeleteMaintenanceIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine
    private lateinit var store: HogliteCatalogStore

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
        store = engine.store
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    @Test
    fun `expiry and cleanup keep a partially deleted file and its vector and reclaim only the superseded one`() {
        val c = table()
        val appended = store.commit(c, append(c, "multi.parquet", rows = 10)).snapshotId
        val file = store.listFiles(c, "ns", "t").single()
        val first = store.commit(c, vector(c, file.dataFileId, appended, "first.puffin", deleted = 1)).snapshotId
        store.commit(c, vector(c, file.dataFileId, first, "second.puffin", deleted = 3))
        put(c, "multi.parquet", "first.puffin", "second.puffin")

        shortRetention(c)
        ageSnapshots(c)
        val expired = expire(c)
        assertThat(expired.dataFilesQueued).isZero()
        assertThat(expired.deleteFilesQueued).isEqualTo(1)
        assertThat(queued(c)).containsExactly(uri(c, "first.puffin"))

        val cleaned = cleanup(c)
        assertThat(cleaned.objectsRemoved).isEqualTo(1)
        assertThat(cleaned.stillReferenced).isZero()
        assertThat(exists(c, "first.puffin")).isFalse()
        assertThat(exists(c, "multi.parquet")).isTrue()
        assertThat(exists(c, "second.puffin")).isTrue()
        assertLiveWithVector(c, "multi.parquet", "second.puffin", deleted = 3)
        assertThat(queued(c)).isEmpty()

        // A later cycle finds nothing more to reclaim on the live table.
        ageSnapshots(c)
        val again = expire(c)
        assertThat(again.dataFilesQueued + again.deleteFilesQueued).isZero()
        assertThat(queued(c)).isEmpty()
        assertThat(cleanup(c).objectsRemoved).isZero()
        assertThat(exists(c, "multi.parquet")).isTrue()
        assertThat(exists(c, "second.puffin")).isTrue()
        assertLiveWithVector(c, "multi.parquet", "second.puffin", deleted = 3)
    }

    @Test
    fun `a vector that deletes every row of a file leaves the file live, so expiry and cleanup keep its object`() {
        val c = table()
        val appended = store.commit(c, append(c, "all.parquet", rows = 4)).snapshotId
        val file = store.listFiles(c, "ns", "t").single()
        store.commit(c, vector(c, file.dataFileId, appended, "all.puffin", deleted = 4))
        put(c, "all.parquet", "all.puffin")

        shortRetention(c)
        ageSnapshots(c)
        val expired = expire(c)
        assertThat(expired.dataFilesQueued + expired.deleteFilesQueued).isZero()
        assertThat(queued(c)).isEmpty()
        assertThat(cleanup(c).objectsRemoved).isZero()

        // Phase 1 (expiry and cleanup) cannot reclaim these rows: the file
        // row stays live until compaction or a truncate ends it.
        assertThat(
            store.catalogOperation(c) {
                store.queryCatalog(c, "SELECT COUNT(*) FROM files WHERE end_snapshot IS NULL").firstRow()!![0].asLong()
            },
        ).isEqualTo(1)
        assertThat(exists(c, "all.parquet")).isTrue()
        assertThat(exists(c, "all.puffin")).isTrue()
        assertLiveWithVector(c, "all.parquet", "all.puffin", deleted = 4)
    }

    private fun table(): String {
        val c = "partial" + UUID.randomUUID().toString().replace("-", "")
        store.createCatalog(c, "s3://${HogliteConformanceEngine.DATA_BUCKET}/$c")
        store.createNamespace(c, "ns")
        store.createTable(c, "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
        return c
    }

    private fun uri(
        c: String,
        name: String,
    ) = "s3://${HogliteConformanceEngine.DATA_BUCKET}/$c/data/$name"

    private fun append(
        c: String,
        name: String,
        rows: Long,
    ) = CommitRequest(
        idempotencyKey = UUID.randomUUID(),
        appends = listOf(TableAppend("ns", "t", listOf(FileRegistration(uri(c, name), rows, 100, 50)))),
    )

    private fun vector(
        c: String,
        fileId: Long,
        read: Long,
        name: String,
        deleted: Long,
    ) = CommitRequest(
        readSnapshot = read,
        idempotencyKey = UUID.randomUUID(),
        deletes = listOf(TableDeletes("ns", "t", listOf(DeleteFileRegistration(fileId, uri(c, name), deleted, 10)))),
    )

    private fun put(
        c: String,
        vararg names: String,
    ) = engine.s3Client().use { s3 ->
        for (name in names) {
            s3.putObject(
                { it.bucket(HogliteConformanceEngine.DATA_BUCKET).key("$c/data/$name") },
                RequestBody.fromString(name),
            )
        }
    }

    private fun exists(
        c: String,
        name: String,
    ): Boolean =
        engine.s3Client().use { s3 ->
            try {
                s3.headObject { it.bucket(HogliteConformanceEngine.DATA_BUCKET).key("$c/data/$name") }
                true
            } catch (_: NoSuchKeyException) {
                false
            }
        }

    private fun queued(c: String): List<String> =
        store.catalogOperation(c) {
            store.queryCatalog(c, "SELECT path FROM removals WHERE drained_at IS NULL ORDER BY path").rows
                .map { it[0].toString() }
        }

    private fun assertLiveWithVector(
        c: String,
        data: String,
        delete: String,
        deleted: Long,
    ) {
        val scan = store.planScan(c, "ns", "t").single()
        assertThat(scan.dataFile.path).isEqualTo(uri(c, data))
        assertThat(scan.deleteFile?.path).isEqualTo(uri(c, delete))
        assertThat(scan.deleteFile?.deleteCount).isEqualTo(deleted)
    }

    private fun shortRetention(c: String) =
        HogliteOptions(store).patch(c, PatchField.Set(1L), consumerFloor = null, author = "test", message = "short")

    private fun ageSnapshots(c: String) =
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("age"),
                null,
                HogliteTx().apply { add("UPDATE snapshots SET ts = ? WHERE id >= 0", "2001-01-01T00:00:00.000Z") },
            )
        }

    /** The expire route's backend; each sweep must also record one successful retirement run. */
    private fun expire(c: String): ExpiryResult {
        val before = retirementRuns(c)
        val result = store.expiry.runOnce(c, 100, MaintenanceTrigger.MANUAL)
        // A failed or truncated purge returns normally; the zero-removal checks need a complete one.
        assertThat(result.purgeFailures).isZero()
        assertThat(result.purgeTruncated).isFalse()
        val after = retirementRuns(c)
        assertThat(after).hasSize(before.size + 1)
        assertThat(after.last()).isEqualTo("ok")
        return result
    }

    private fun retirementRuns(c: String): List<String> =
        store.catalogOperation(c) {
            store.queryCatalog(c, "SELECT status FROM maintenance_runs WHERE task = 'retirement' ORDER BY id").rows
                .map { it[0].toString() }
        }

    private fun cleanup(c: String) =
        RemovalStore(engine.config()).use { objects ->
            HogliteCleanup(engine.config(), store, objects).runOnce(c, 100, MaintenanceTrigger.MANUAL)
        }
}
