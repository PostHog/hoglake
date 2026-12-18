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
import com.posthog.hoglake.service.ScanPaging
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

    @Test
    fun `delete file purge_by carries forward as minimum across replacements on both engines`() {
        val (catalog, dataPath) = freshCatalog("commit-purge-by")
        seedNamespace(catalog, "analytics")
        val creations = MetadataDbTableCreationBackend(db)
        val commits = MetadataDbCommitService(db)
        val scan = MetadataDbScanService(db)

        val createOp = UUID.randomUUID()
        val created =
            creations.prepare(
                catalog,
                createOp,
                TableCreationDefinition(
                    namespace = "analytics",
                    name = "records",
                    columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                ),
            )
        creations.publish(catalog, createOp, emptyList())
        val tableUuid = created.tableUuid

        val t1 = Instant.parse("2027-01-10T00:00:00Z")
        val t2 = Instant.parse("2027-01-20T00:00:00Z")
        val t3 = Instant.parse("2027-01-30T00:00:00Z")

        // Seed 5 data files to test each replacement combination independently.
        val appendRes =
            commits.commit(
                catalog,
                CommitRequest(
                    idempotencyKey = UUID.randomUUID(),
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "records",
                                expectedTableUuid = tableUuid,
                                files =
                                    (1..5).map { i ->
                                        FileRegistration(
                                            path = "$dataPath/data/analytics/records/f$i.parquet",
                                            recordCount = 100,
                                            fileSizeBytes = 1024,
                                        )
                                    },
                            ),
                        ),
                ),
            )
        val baseFiles = scan.planScan(catalog, "analytics", "records", appendRes.snapshotId)
        val byName = baseFiles.associateBy { it.dataFile.path.substringAfterLast('/') }
        val f1 = byName.getValue("f1.parquet").dataFile.dataFileId // null -> null -> T2
        val f2 = byName.getValue("f2.parquet").dataFile.dataFileId // T2 -> T1 (T1 < T2) -> T1
        val f3 = byName.getValue("f3.parquet").dataFile.dataFileId // T1 -> T2 (T2 > T1) -> T1
        val f4 = byName.getValue("f4.parquet").dataFile.dataFileId // T1 -> null -> T1
        val f5 = byName.getValue("f5.parquet").dataFile.dataFileId // 3-step: T2 -> T1 -> T3 -> null -> T1

        fun commitDvs(
            readSnap: Long,
            vararg entries: Triple<Long, Long, Instant?>,
            tag: String,
        ): Long =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = readSnap,
                    idempotencyKey = UUID.randomUUID(),
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "records",
                                expectedTableUuid = tableUuid,
                                files =
                                    entries.map { (fid, count, purgeBy) ->
                                        DeleteFileRegistration(
                                            dataFileId = fid,
                                            path = "$dataPath/data/analytics/records/dv-$tag-$fid.puffin",
                                            deleteCount = count,
                                            fileSizeBytes = 64,
                                            purgeBy = purgeBy,
                                        )
                                    },
                            ),
                        ),
                ),
            ).snapshotId

        // Step 1: initial DVs on all 5 files.
        val s1 =
            commitDvs(
                appendRes.snapshotId,
                Triple(f1, 1L, null),
                Triple(f2, 1L, t2),
                Triple(f3, 1L, t1),
                Triple(f4, 1L, t1),
                Triple(f5, 1L, t2),
                tag = "s1",
            )
        val plan1 = scan.planScan(catalog, "analytics", "records", s1).associateBy { it.dataFile.dataFileId }
        assertThat(plan1.getValue(f1).deleteFile?.purgeBy).isNull()
        assertThat(plan1.getValue(f2).deleteFile?.purgeBy).isEqualTo(t2)
        assertThat(plan1.getValue(f3).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(plan1.getValue(f4).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(plan1.getValue(f5).deleteFile?.purgeBy).isEqualTo(t2)

        // Step 2: supersede every DV (null->null, T2->T1, T1->T2, T1->null, chain T2->T1).
        val s2 =
            commitDvs(
                s1,
                Triple(f1, 2L, null),
                Triple(f2, 2L, t1),
                Triple(f3, 2L, t2),
                Triple(f4, 2L, null),
                Triple(f5, 2L, t1),
                tag = "s2",
            )
        val plan2 = scan.planScan(catalog, "analytics", "records", s2).associateBy { it.dataFile.dataFileId }
        assertThat(plan2.getValue(f1).deleteFile?.purgeBy).isNull()
        assertThat(plan2.getValue(f2).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(plan2.getValue(f3).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(plan2.getValue(f4).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(plan2.getValue(f5).deleteFile?.purgeBy).isEqualTo(t1)

        // Step 3: null -> T2 on f1, and chain step 3: T1 -> T3 on f5.
        val s3 =
            commitDvs(
                s2,
                Triple(f1, 3L, t2),
                Triple(f5, 3L, t3),
                tag = "s3",
            )
        val plan3 = scan.planScan(catalog, "analytics", "records", s3).associateBy { it.dataFile.dataFileId }
        assertThat(plan3.getValue(f1).deleteFile?.purgeBy).isEqualTo(t2)
        assertThat(plan3.getValue(f5).deleteFile?.purgeBy).isEqualTo(t1)

        // Step 4: chain step 4: T1 -> null on f5 must still retain T1.
        val s4 = commitDvs(s3, Triple(f5, 4L, null), tag = "s4")

        // Verify paged scan AND historical time-travel scan match.
        val paged =
            scan.planScanPage(
                catalog = catalog,
                namespace = "analytics",
                table = "records",
                snapshot = s4,
                atTimestamp = null,
                columnStats = null,
                splitOffsets = false,
                paging = ScanPaging(pageSize = 100, token = null),
            )
        val pagedById = paged.files.associateBy { it.dataFile.dataFileId }
        assertThat(pagedById.getValue(f1).deleteFile?.purgeBy).isEqualTo(t2)
        assertThat(pagedById.getValue(f2).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(pagedById.getValue(f3).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(pagedById.getValue(f4).deleteFile?.purgeBy).isEqualTo(t1)
        assertThat(pagedById.getValue(f5).deleteFile?.purgeBy).isEqualTo(t1)

        val historicalS1 = scan.planScan(catalog, "analytics", "records", s1).associateBy { it.dataFile.dataFileId }
        assertThat(historicalS1.getValue(f2).deleteFile?.purgeBy).isEqualTo(t2)
        assertThat(historicalS1.getValue(f1).deleteFile?.purgeBy).isNull()

        // Step 5: staged delete in same transaction carries purge_by and later supersession preserves min.
        val stagedPath = "$dataPath/data/analytics/records/f-staged.parquet"
        val s5 =
            commits.commit(
                catalog,
                CommitRequest(
                    readSnapshot = s4,
                    idempotencyKey = UUID.randomUUID(),
                    requireUnchangedTables = true,
                    allowPendingDeletes = true,
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "records",
                                expectedTableUuid = tableUuid,
                                files = listOf(FileRegistration(stagedPath, recordCount = 50, fileSizeBytes = 512)),
                            ),
                        ),
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "records",
                                expectedTableUuid = tableUuid,
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = 0L,
                                            dataFilePath = stagedPath,
                                            path = "$dataPath/data/analytics/records/dv-staged-1.puffin",
                                            deleteCount = 2L,
                                            fileSizeBytes = 64,
                                            purgeBy = t2,
                                        ),
                                    ),
                            ),
                        ),
                ),
            ).snapshotId
        val stagedFile =
            scan.planScan(catalog, "analytics", "records", s5)
                .single { it.dataFile.path == stagedPath }
        assertThat(stagedFile.deleteFile?.purgeBy).isEqualTo(t2)
        val s6 = commitDvs(s5, Triple(stagedFile.dataFile.dataFileId, 3L, t3), tag = "staged-later")
        val afterLater =
            scan.planScan(catalog, "analytics", "records", s6)
                .single { it.dataFile.dataFileId == stagedFile.dataFile.dataFileId }
        assertThat(afterLater.deleteFile?.purgeBy).isEqualTo(t2)

        // Out-of-range purge_by is refused with 422 Validation.
        assertThatThrownBy {
            commitDvs(s6, Triple(f1, 4L, Instant.parse("+10000-01-01T00:00:00Z")), tag = "bad-year")
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("purge_by")
    }
}
