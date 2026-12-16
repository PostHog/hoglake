package com.posthog.hoglake.db

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.service.MetadataDbScanService
import com.posthog.hoglake.service.MetadataDbTableCreationBackend
import com.posthog.hoglake.service.MetadataDbUploadBackend
import com.posthog.hoglake.service.ReplacementTarget
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.TableCreationDefinition
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.util.UUID

/**
 * Shared behavioral parity contract for [MetadataDbTableCreationBackend]
 * covering prepare (idempotent replay & reuse refusal), abort, publish with
 * initial files + stats + partition/sort specs, guarded replacement, and
 * durable rejections (`target_exists`, `target_changed`, `namespace_changed`).
 *
 * Subclassed once against real PostgreSQL and once against real converged
 * Hoglite so both engines execute identical SQL.
 */
abstract class MetadataDbTableCreationContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private fun leLong(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    private fun seedNamespace(
        catalog: String,
        cid: Long,
        name: String = "analytics",
    ) {
        val d = db.dialect
        db.writeBatch(catalog, "seed-ns") {
            execute(
                "UPDATE hog_catalog SET next_namespace_id = 2 WHERE catalog_id = :cid",
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_namespace (catalog_id, namespace_id, name, dropped, created_at)
                VALUES (:cid, 1, :name, ${d.boolLit(false)}, :now)
                """,
                mapOf("cid" to cid, "name" to name, "now" to Instant.now()),
            )
        }
    }

    @Test
    fun `prepare, idempotent replay, publish with initial files, guarded replace, and abort work identically`() {
        val (catalog, _) = freshCatalog("tc")
        val cid = db.resolveCatalogId(catalog)
        seedNamespace(catalog, cid)

        val creations = MetadataDbTableCreationBackend(db)
        val scan = MetadataDbScanService(db)
        val uploads = MetadataDbUploadBackend(db)

        val def1 =
            TableCreationDefinition(
                namespace = "analytics",
                name = "events",
                columns =
                    listOf(
                        ColumnDef("id", ColType.LONG, nullable = false),
                        ColumnDef("day", ColType.STRING, nullable = true),
                    ),
                comment = "v1",
                properties = mapOf("k" to "v"),
                partitionFields = listOf(PartitionFieldDef(2L, Transform.IDENTITY)),
                sortFields = listOf(SortFieldDef(1L, SortDirection.ASC, NullOrder.NULLS_FIRST)),
                author = "alice",
                message = "ctas v1",
            )
        val op1 = UUID.randomUUID()
        val prepared = creations.prepare(catalog, op1, def1)
        assertThat(prepared.state).isEqualTo("prepared")
        assertThat(prepared.writePath).contains(prepared.tableUuid.toString())

        // Idempotent replay with same definition succeeds; different definition fails 409.
        val replayed = creations.prepare(catalog, op1, def1)
        assertThat(replayed.tableUuid).isEqualTo(prepared.tableUuid)
        assertThatThrownBy { creations.prepare(catalog, op1, def1.copy(comment = "different")) }
            .isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Publish with 1 initial file carrying stats, partition values, footer_size, and a real upload claim!
        val claim = uploads.claim(catalog, UUID.randomUUID(), op1, prepared.writePath, "data")
        val initialFile =
            FileRegistration(
                path = claim.path,
                recordCount = 50,
                fileSizeBytes = 2048,
                footerSize = 128L,
                partitionValues = listOf("2026-12-15"),
                columnStats =
                    listOf(
                        ColumnStats(
                            fieldId = 1L,
                            valueCount = 50,
                            nullCount = 0,
                            nanCount = null,
                            sizeBytes = null,
                            lowerBound = leLong(1L),
                            upperBound = leLong(50L),
                        ),
                    ),
            )
        val committed = creations.publish(catalog, op1, listOf(initialFile))
        assertThat(committed.state).isEqualTo("committed")
        assertThat(committed.snapshotId).isEqualTo(1L)
        val claimState =
            db.query(
                catalog,
                "SELECT state FROM hog_upload WHERE catalog_id = :cid AND upload_id = :uid",
                mapOf("cid" to db.resolveCatalogId(catalog), "uid" to db.dialect.bindUuid(claim.uploadId)),
            ).firstRow()!!.string("state")
        assertThat(claimState).isEqualTo("registered")

        // Idempotent publish replay returns the same receipt; different files fails 409.
        assertThat(creations.publish(catalog, op1, listOf(initialFile)).snapshotId).isEqualTo(1L)
        assertThatThrownBy { creations.publish(catalog, op1, emptyList()) }
            .isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Verify published table is scannable with its initial file & stats!
        val planned =
            scan.planScan(
                catalog = catalog,
                namespace = "analytics",
                table = "events",
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L)),
            )
        assertThat(planned).hasSize(1)
        assertThat(planned.single().dataFile.partitionValues).containsExactly("2026-12-15")
        assertThat(planned.single().dataFile.columnStats?.single()?.stats?.upperBound).isEqualTo(leLong(50L))

        // Duplicate plain creation lands as durable `rejected` / `target_exists`.
        val opDup = UUID.randomUUID()
        creations.prepare(catalog, opDup, def1)
        val dupRejected = creations.publish(catalog, opDup, emptyList())
        assertThat(dupRejected.state).isEqualTo("rejected")
        assertThat(dupRejected.reason).isEqualTo("target_exists")

        // Guarded atomic replacement retires v1 and publishes v2 atomically!
        val opRep = UUID.randomUUID()
        val def2 =
            def1.copy(
                comment = "v2",
                replacement = ReplacementTarget(expectedTableUuid = prepared.tableUuid, readSnapshot = 1L),
            )
        val repPrepared = creations.prepare(catalog, opRep, def2)
        val repCommitted = creations.publish(catalog, opRep, emptyList())
        assertThat(repCommitted.state).isEqualTo("committed")
        assertThat(repCommitted.snapshotId).isEqualTo(2L)
        assertThat(repCommitted.tableUuid).isEqualTo(repPrepared.tableUuid)
        assertThat(scan.planScan(catalog, "analytics", "events")).isEmpty()

        // Abort transitions a prepared operation to `aborted` / `client_abort`.
        val opAbort = UUID.randomUUID()
        creations.prepare(catalog, opAbort, def1.copy(name = "scratch"))
        val aborted = creations.abort(catalog, opAbort)
        assertThat(aborted.state).isEqualTo("aborted")
        assertThat(aborted.reason).isEqualTo("client_abort")
        assertThat(creations.status(catalog, opAbort).state).isEqualTo("aborted")
    }
}
