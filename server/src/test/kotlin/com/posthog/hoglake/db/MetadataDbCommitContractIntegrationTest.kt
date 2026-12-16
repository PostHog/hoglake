package com.posthog.hoglake.db

import com.posthog.hoglake.commit.MetadataDbCommitService
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.TableFileEnds
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.service.MetadataDbAlterBackend
import com.posthog.hoglake.service.MetadataDbScanService
import com.posthog.hoglake.service.MetadataDbTableCreationBackend
import com.posthog.hoglake.service.MetadataDbUploadBackend
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.TableCreationDefinition
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.UUID

/**
 * Shared behavioral parity contract for [MetadataDbCommitService] covering
 * appends, row-id lineage, idempotent receipts, deletion vectors (durable and
 * staged), atomic `file_ends` replacements (all_files + partition tuples with
 * NULL values + per-tuple conflict detection), upload-claim settlement,
 * optimistic conflict windows, and `tab` append-only table restrictions.
 */
abstract class MetadataDbCommitContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private fun leLong(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    private fun seedNamespace(
        catalog: String,
        name: String,
    ) {
        val cid = db.resolveCatalogId(catalog)
        val d = db.dialect
        db.writeBatch(catalog, "seed-ns") {
            execute(
                """
                UPDATE hog_catalog
                   SET next_namespace_id = next_namespace_id + 1
                 WHERE catalog_id = :cid
                """,
                mapOf("cid" to cid),
            )
            execute(
                """
                INSERT INTO hog_namespace (catalog_id, namespace_id, name, dropped, created_at)
                VALUES (
                    :cid,
                    (SELECT next_namespace_id - 1 FROM hog_catalog WHERE catalog_id = :cid),
                    :name,
                    ${d.boolLit(false)},
                    ${d.clockNowSql()}
                )
                """,
                mapOf("cid" to cid, "name" to name),
            )
        }
    }

    @Test
    fun `append, receipts, deletion vectors, staged deletes, and upload claims match across engines`() {
        val (catalog, dataPath) = freshCatalog("commit-core")
        seedNamespace(catalog, "analytics")
        val creations = MetadataDbTableCreationBackend(db)
        val commits = MetadataDbCommitService(db)
        val scan = MetadataDbScanService(db)
        val uploads = MetadataDbUploadBackend(db)

        val createOp = UUID.randomUUID()
        val created =
            creations.prepare(
                catalog,
                createOp,
                TableCreationDefinition(
                    namespace = "analytics",
                    name = "events",
                    columns =
                        listOf(
                            ColumnDef("id", ColType.LONG, nullable = false),
                            ColumnDef("payload", ColType.STRING, nullable = true),
                        ),
                ),
            )
        val published = creations.publish(catalog, createOp, emptyList())
        assertThat(published.state).isEqualTo("committed")
        val tableUuid = created.tableUuid

        // 1. Upload claim + idempotent append with stats & row-id lineage.
        val op1 = UUID.randomUUID()
        val claim1 = uploads.claim(catalog, UUID.randomUUID(), op1, "$dataPath/data/analytics/events/", "data")
        val path1 = claim1.path
        val req1 =
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            namespace = "analytics",
                            table = "events",
                            expectedTableUuid = tableUuid,
                            files =
                                listOf(
                                    FileRegistration(
                                        path = path1,
                                        recordCount = 100,
                                        fileSizeBytes = 4096,
                                        columnStats =
                                            listOf(
                                                ColumnStats(
                                                    fieldId = 1L,
                                                    valueCount = 100,
                                                    nullCount = 0,
                                                    nanCount = null,
                                                    sizeBytes = null,
                                                    lowerBound = leLong(1L),
                                                    upperBound = leLong(100L),
                                                ),
                                            ),
                                    ),
                                ),
                        ),
                    ),
                idempotencyKey = op1,
                author = "test",
                message = "append 1",
            )
        val res1 = commits.commit(catalog, req1)
        assertThat(res1.snapshotId).isEqualTo(2L)
        assertThat(res1.endedFiles).isNull()

        // Idempotent replay returns identical result; different payload fails 422; receipt matches.
        assertThat(commits.commit(catalog, req1)).isEqualTo(res1)
        assertThat(commits.receipt(catalog, op1)).isEqualTo(res1)
        assertThatThrownBy { commits.commit(catalog, req1.copy(message = "tampered")) }
            .isInstanceOf(HoglakeException.Validation::class.java)

        // Verify upload claim settled to 'registered'.
        val claimRow =
            db.query(
                catalog,
                "SELECT state FROM hog_upload WHERE catalog_id = :cid AND upload_id = :uid",
                mapOf("cid" to db.resolveCatalogId(catalog), "uid" to db.dialect.bindUuid(claim1.uploadId)),
            ).firstRow()!!
        assertThat(claimRow.string("state")).isEqualTo("registered")

        // Verify scan sees file with row_id_start = 0 and stats.
        val plan1 =
            scan.planScan(
                catalog = catalog,
                namespace = "analytics",
                table = "events",
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L)),
            )
        assertThat(plan1).hasSize(1)
        val file1Id = plan1.single().dataFile.dataFileId
        assertThat(plan1.single().dataFile.rowIdStart).isEqualTo(0L)
        assertThat(plan1.single().dataFile.columnStats?.single()?.stats?.upperBound).isEqualTo(leLong(100L))

        // 2. Durable deletion vector registration + growing supersession + shrinking refusal.
        val dv1Path = "$dataPath/data/analytics/events/dv-1.puffin"
        val resDv1 =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = res1.snapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "events",
                                expectedTableUuid = tableUuid,
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = file1Id,
                                            path = dv1Path,
                                            deleteCount = 10,
                                            fileSizeBytes = 256,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        assertThat(resDv1.snapshotId).isEqualTo(3L)

        // Shrinking delete_count is refused 422.
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = resDv1.snapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = file1Id,
                                            path = "$dataPath/data/analytics/events/dv-shrink.puffin",
                                            deleteCount = 5,
                                            fileSizeBytes = 128,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Stale read_snapshot after DV supersession fails 409 CommitConflict.
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = res1.snapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = file1Id,
                                            path = "$dataPath/data/analytics/events/dv-stale.puffin",
                                            deleteCount = 15,
                                            fileSizeBytes = 256,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Growing supersession at current read_snapshot succeeds and replaces live DV.
        val resDv2 =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = resDv1.snapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = file1Id,
                                            path = "$dataPath/data/analytics/events/dv-2.puffin",
                                            deleteCount = 25,
                                            fileSizeBytes = 300,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        assertThat(scan.planScan(catalog, "analytics", "events").single().deleteFile?.deleteCount).isEqualTo(25L)

        // 3. Staged/pending delete targeting same-commit append via `/commit/transaction`.
        val stagedPath = "$dataPath/data/analytics/events/part-2.parquet"
        val resTx =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = resDv2.snapshotId,
                    idempotencyKey = UUID.randomUUID(),
                    requireUnchangedTables = true,
                    allowPendingDeletes = true,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                expectedTableUuid = tableUuid,
                                files = listOf(FileRegistration(stagedPath, recordCount = 40, fileSizeBytes = 1024)),
                            ),
                        ),
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "events",
                                expectedTableUuid = tableUuid,
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = 0L,
                                            dataFilePath = stagedPath,
                                            path = "$dataPath/data/analytics/events/dv-staged.puffin",
                                            deleteCount = 4,
                                            fileSizeBytes = 64,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        assertThat(resTx.snapshotId).isEqualTo(5L)
        val planAfterTx = scan.planScan(catalog, "analytics", "events")
        assertThat(planAfterTx).hasSize(2)
        val file2 = planAfterTx.last()
        assertThat(file2.dataFile.rowIdStart).isEqualTo(100L)
        assertThat(file2.deleteFile?.deleteCount).isEqualTo(4L)

        // 4. `tab` append-only restriction: granted UUID succeeds, ungranted hides as 404, reused path fails 422.
        val tabPath = "$dataPath/data/analytics/events/part-tab.parquet"
        commits.commit(
            catalog,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            namespace = "analytics",
                            table = "events",
                            files = listOf(FileRegistration(tabPath, recordCount = 10, fileSizeBytes = 512)),
                        ),
                    ),
            ),
            allowedAppendTableUuids = setOf(tableUuid.toString()),
        )
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                files = listOf(FileRegistration(tabPath, recordCount = 10, fileSizeBytes = 512)),
                            ),
                        ),
                ),
                allowedAppendTableUuids = setOf(tableUuid.toString()),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        // Cross-table path and percent-encoded suffix are refused for `tab` tokens.
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        FileRegistration(
                                            "$dataPath/data/analytics/other_table/cross.parquet",
                                            recordCount = 5,
                                            fileSizeBytes = 128,
                                        ),
                                    ),
                            ),
                        ),
                ),
                allowedAppendTableUuids = setOf(tableUuid.toString()),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        FileRegistration(
                                            "$dataPath/data/analytics/events/part%20encoded.parquet",
                                            recordCount = 5,
                                            fileSizeBytes = 128,
                                        ),
                                    ),
                            ),
                        ),
                ),
                allowedAppendTableUuids = setOf(tableUuid.toString()),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        FileRegistration(
                                            "$dataPath/data/analytics/events/part-denied.parquet",
                                            recordCount = 5,
                                            fileSizeBytes = 128,
                                        ),
                                    ),
                            ),
                        ),
                ),
                allowedAppendTableUuids = setOf(UUID.randomUUID().toString()),
            )
        }.isInstanceOf(HoglakeException.NotFound::class.java)
    }

    @Test
    fun `file_ends partition tuple matching with NULLs, tuple conflicts, and DDL conflicts match across engines`() {
        val (catalog, dataPath) = freshCatalog("commit-ends")
        seedNamespace(catalog, "analytics")
        val creations = MetadataDbTableCreationBackend(db)
        val commits = MetadataDbCommitService(db)
        val alters = MetadataDbAlterBackend(db)
        val scan = MetadataDbScanService(db)

        val opCreate = UUID.randomUUID()
        val prep =
            creations.prepare(
                catalog,
                opCreate,
                TableCreationDefinition(
                    namespace = "analytics",
                    name = "metrics",
                    columns =
                        listOf(
                            ColumnDef("day", ColType.STRING, nullable = false),
                            ColumnDef("region", ColType.STRING, nullable = true),
                            ColumnDef("val", ColType.LONG, nullable = false),
                        ),
                    partitionFields =
                        listOf(
                            PartitionFieldDef(1L, Transform.IDENTITY),
                            PartitionFieldDef(2L, Transform.IDENTITY),
                        ),
                ),
            )
        creations.publish(catalog, opCreate, emptyList())
        val tableUuid = prep.tableUuid

        // Append 3 files across 3 partition tuples including one with NULL region and one with U+000B control char.
        val escapedDay = "2026\u000B12-15"
        val snap1 =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = 1L,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "metrics",
                                expectedTableUuid = tableUuid,
                                files =
                                    listOf(
                                        FileRegistration(
                                            "$dataPath/data/analytics/metrics/p1.parquet",
                                            recordCount = 10,
                                            fileSizeBytes = 100,
                                            partitionValues = listOf(escapedDay, null),
                                        ),
                                        FileRegistration(
                                            "$dataPath/data/analytics/metrics/p2.parquet",
                                            recordCount = 20,
                                            fileSizeBytes = 200,
                                            partitionValues = listOf("2026-12-15", "us"),
                                        ),
                                        FileRegistration(
                                            "$dataPath/data/analytics/metrics/p3.parquet",
                                            recordCount = 30,
                                            fileSizeBytes = 300,
                                            partitionValues = listOf("2026-12-16", "eu"),
                                        ),
                                    ),
                            ),
                        ),
                ),
            ).snapshotId

        // Concurrent append to a DIFFERENT partition ("2026-12-16", "eu") must NOT conflict
        // with a partition replacement targeting ("2026-12-15", null) read at snap1!
        val snapOther =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = snap1,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "metrics",
                                files =
                                    listOf(
                                        FileRegistration(
                                            "$dataPath/data/analytics/metrics/p4.parquet",
                                            recordCount = 5,
                                            fileSizeBytes = 50,
                                            partitionValues = listOf("2026-12-16", "eu"),
                                        ),
                                    ),
                            ),
                        ),
                ),
            ).snapshotId

        val replaceKey = UUID.randomUUID()
        val replaceReq =
            CommitRequest(
                readSnapshot = snap1,
                idempotencyKey = replaceKey,
                author = "test",
                message = "replace null region",
                fileEnds =
                    listOf(
                        TableFileEnds(
                            namespace = "analytics",
                            table = "metrics",
                            expectedTableUuid = tableUuid,
                            partitions = listOf(listOf(escapedDay, null)),
                        ),
                    ),
                appends =
                    listOf(
                        TableAppend(
                            namespace = "analytics",
                            table = "metrics",
                            expectedTableUuid = tableUuid,
                            files =
                                listOf(
                                    FileRegistration(
                                        "$dataPath/data/analytics/metrics/p1-new.parquet",
                                        recordCount = 12,
                                        fileSizeBytes = 120,
                                        partitionValues = listOf(escapedDay, null),
                                    ),
                                ),
                        ),
                    ),
            )
        val replaceRes = commits.commit(catalog, replaceReq)
        assertThat(replaceRes.endedFiles).isEqualTo(1L)
        assertThat(commits.commit(catalog, replaceReq)).isEqualTo(replaceRes)
        assertThat(commits.receipt(catalog, replaceKey)).isEqualTo(replaceRes)

        val livePaths = scan.planScan(catalog, "analytics", "metrics").map { it.dataFile.path }
        assertThat(livePaths).containsExactlyInAnyOrder(
            "$dataPath/data/analytics/metrics/p1-new.parquet",
            "$dataPath/data/analytics/metrics/p2.parquet",
            "$dataPath/data/analytics/metrics/p3.parquet",
            "$dataPath/data/analytics/metrics/p4.parquet",
        )

        // A replacement targeting ("2026-12-16", "eu") read at snap1 MUST conflict with snapOther!
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = snap1,
                    idempotencyKey = UUID.randomUUID(),
                    author = "test",
                    message = "stale tuple replace",
                    fileEnds =
                        listOf(
                            TableFileEnds(
                                namespace = "analytics",
                                table = "metrics",
                                expectedTableUuid = tableUuid,
                                partitions = listOf(listOf("2026-12-16", "eu")),
                            ),
                        ),
                ),
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Concurrent DDL since readSnapshot raises DdlSinceReadSnapshot.
        alters.alterTable(
            catalog = catalog,
            namespace = "analytics",
            table = "metrics",
            ops = listOf(AlterOp.SetTableComment("updated")),
            author = "test",
            message = "alter",
        )
        assertThatThrownBy {
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = snapOther,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "metrics",
                                files =
                                    listOf(
                                        FileRegistration(
                                            "$dataPath/data/analytics/metrics/p5.parquet",
                                            recordCount = 1,
                                            fileSizeBytes = 10,
                                            partitionValues = listOf("2026-12-16", "eu"),
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        }.isInstanceOf(HoglakeException.DdlSinceReadSnapshot::class.java)
    }
}
