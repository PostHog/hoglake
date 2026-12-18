package com.posthog.hoglake.db

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileOrderingBounds
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.store.MetadataDbCatalogStore
import com.posthog.hoglake.store.NamespaceContainmentFilter
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.UUID

/**
 * Shared behavioral parity contract for [MetadataDbCatalogStore] across
 * PostgreSQL and live converged Hoglite.
 */
abstract class MetadataDbCatalogStoreContractIntegrationTest {
    protected abstract val db: MetadataDb

    protected abstract fun freshCatalog(prefix: String): Pair<String, String>

    private fun leLong(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    @Test
    fun `namespace, table, file, stats, changefeed, snapshot, and sub-backend operations match across engines`() {
        val (catalog, dataPath) = freshCatalog("store-parity")
        val store = MetadataDbCatalogStore(db)
        val exactStore = MetadataDbCatalogStore(db, useExactHeadTotals = true)

        assertThat(store.getCatalog(catalog).name).isEqualTo(catalog)
        assertThat(store.storageUsage(catalog).trackedBytes).isEqualTo(0L)

        // 1. Namespaces + containment + keyset pagination with containmentFilter.
        val nsAnalytics = store.createNamespace(catalog, "analytics", author = "test", message = "ns1")
        val nsTeam =
            store.createNamespace(
                catalog,
                "team_42",
                author = "test",
                message = "ns2",
                containment = NamespaceContainment("team_id", 42L),
            )
        assertThat(store.getNamespace(catalog, "analytics").namespaceId).isEqualTo(nsAnalytics.namespaceId)
        assertThat(store.liveContainment(catalog, "team_42")).isEqualTo(NamespaceContainment("team_id", 42L))
        assertThat(store.liveContainedNamespace(catalog, "team_42")?.name).isEqualTo("team_42")
        assertThat(store.liveContainedFor(catalog, "team_id", 42L)?.first).isEqualTo("team_42")

        val (filteredPage, hasMore) =
            store.listNamespacesPage(
                catalog,
                after = null,
                limit = 10,
                containmentFilter =
                    NamespaceContainmentFilter(
                        includeUncontained = false,
                        allowedFieldValues = mapOf("team_id" to setOf(42L)),
                    ),
            )
        assertThat(filteredPage.map { it.name }).containsExactly("team_42")
        assertThat(hasMore).isFalse()

        // Mark and clear containment on an empty namespace.
        val nsScratch = store.createNamespace(catalog, "scratch", author = "test", message = "ns3")
        val marked =
            store.setNamespaceContainment(catalog, "scratch", NamespaceContainment("team_id", 99L), author = "test")
        assertThat(marked.containment).isEqualTo(NamespaceContainment("team_id", 99L))
        val cleared = store.setNamespaceContainment(catalog, "scratch", null, author = "test")
        assertThat(cleared.containment).isNull()
        assertThat(
            store.dropNamespace(
                catalog,
                "scratch",
                nsScratch.namespaceId,
                author = "test",
                message = "drop",
            ).snapshotId,
        )
            .isGreaterThan(0L)

        // 2. Table create, partition spec via altersBackend, commit with stats, listFiles, partitionValues, fileStats.
        val created =
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "analytics",
                name = "events",
                columns =
                    listOf(
                        ColumnDef("id", ColType.LONG, nullable = false),
                        ColumnDef("day", ColType.STRING, nullable = false),
                    ),
                comment = "initial events",
                author = "test",
                message = "create events",
            )
        assertThat(created.comment).isEqualTo("initial events")
        val snapAfterCreate = created.readSnapshotId

        store.altersBackend().alterTable(
            catalog = catalog,
            namespace = "analytics",
            table = "events",
            ops = listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(2L, Transform.IDENTITY)))),
            author = "test",
            message = "add partition spec",
        )

        val commitRes =
            store.commit(
                catalog,
                CommitRequest(
                    readSnapshot = store.getCatalog(catalog).headSnapshotId,
                    idempotencyKey = UUID.randomUUID(),
                    appends =
                        listOf(
                            TableAppend(
                                namespace = "analytics",
                                table = "events",
                                expectedTableUuid = created.tableUuid,
                                files =
                                    listOf(
                                        FileRegistration(
                                            path = "$dataPath/data/analytics/events/f1.parquet",
                                            recordCount = 25,
                                            fileSizeBytes = 2048,
                                            partitionValues = listOf("2026-12-15"),
                                            columnStats =
                                                listOf(
                                                    ColumnStats(
                                                        fieldId = 1L,
                                                        valueCount = 25,
                                                        nullCount = 0,
                                                        nanCount = null,
                                                        sizeBytes = null,
                                                        lowerBound = leLong(1L),
                                                        upperBound = leLong(25L),
                                                    ),
                                                ),
                                        ),
                                        FileRegistration(
                                            path = "$dataPath/data/analytics/events/f2.parquet",
                                            recordCount = 15,
                                            fileSizeBytes = 1024,
                                            partitionValues = listOf("2026-12-16"),
                                        ),
                                    ),
                            ),
                        ),
                ),
            )

        assertThat(store.storageUsage(catalog).trackedBytes).isEqualTo(3072L)
        // Default getTable(totals = true) must succeed on both PG (published sampler) and SQLite (exact).
        val defaultHead = store.getTable(catalog, "analytics", "events", totals = true)
        assertThat(defaultHead.tableUuid).isEqualTo(created.tableUuid)
        val tableHead = exactStore.getTable(catalog, "analytics", "events", totals = true)
        assertThat(tableHead.recordCount).isEqualTo(40L)
        assertThat(tableHead.fileCount).isEqualTo(2L)
        assertThat(tableHead.fileSizeBytes).isEqualTo(3072L)

        // Time-travel getTable before commit sees 0 files.
        val tableOld = store.getTable(catalog, "analytics", "events", snapshot = snapAfterCreate, totals = true)
        assertThat(tableOld.fileCount).isEqualTo(0L)

        // listTables & listTablesPage.
        val summaries = store.listTables(catalog, "analytics")
        assertThat(summaries).hasSize(1)
        assertThat(summaries.single().recordCount).isEqualTo(40L)
        assertThat(store.listTablesPage(catalog, "analytics", limit = 10).first.map { it.name })
            .containsExactly("events")

        // listFiles with sorting, partition filter, and row-id ordering bounds.
        val allFiles = store.listFiles(catalog, "analytics", "events", sort = FileRepo.FileSortColumn.SIZE, desc = true)
        assertThat(allFiles).hasSize(2)
        assertThat(allFiles.first().fileSizeBytes).isEqualTo(2048L)
        assertThat(allFiles.first().orderingBounds).isEqualTo(FileOrderingBounds.RowIds(0L, 24L))
        val filteredFiles =
            store.listFiles(catalog, "analytics", "events", partitionFilter = mapOf(0 to "2026-12-16"))
        assertThat(filteredFiles).hasSize(1)
        assertThat(filteredFiles.single().path).endsWith("f2.parquet")

        // partitionValues & fileStats.
        val pv = store.partitionValues(catalog, "analytics", "events")
        assertThat(pv.fields.single().values).containsExactly("2026-12-15", "2026-12-16")
        val stats = store.fileStats(catalog, "analytics", "events", allFiles.first().dataFileId)
        assertThat(stats.columns.single().stats.upperBound).isEqualTo(leLong(25L))

        // 3. Changefeed (append + DV, then truncate triggers ReconciliationRequired).
        val dvRes =
            store.commit(
                catalog,
                CommitRequest(
                    readSnapshot = commitRes.snapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                namespace = "analytics",
                                table = "events",
                                files =
                                    listOf(
                                        DeleteFileRegistration(
                                            dataFileId = allFiles.first().dataFileId,
                                            path = "$dataPath/data/analytics/events/dv1.puffin",
                                            deleteCount = 3,
                                            fileSizeBytes = 128,
                                        ),
                                    ),
                            ),
                        ),
                ),
            )
        val changes =
            store.changes(
                catalog,
                "analytics",
                "events",
                fromSnapshot = snapAfterCreate,
                toSnapshot = dvRes.snapshotId,
            )
        assertThat(changes.files).hasSize(2)
        assertThat(changes.deleteFiles).hasSize(1)

        // Consumer offset delegation (including OffsetRegression refusal).
        store.commitOffset(catalog, "consumer-a", created.tableUuid, dvRes.snapshotId)
        assertThat(
            store.getOffset(catalog, "consumer-a", created.tableUuid).committedSnapshot,
        ).isEqualTo(dvRes.snapshotId)
        assertThatThrownBy {
            store.commitOffset(catalog, "consumer-a", created.tableUuid, snapAfterCreate)
        }.isInstanceOf(HoglakeException.OffsetRegression::class.java)

        // Snapshots listing (ascending skips snapshot 0; descending includes snapshot 0) & resolveSnapshot.
        val (snapsAsc, _) = store.listSnapshots(catalog, after = 0L, limit = 20)
        val (snapsDesc, _) = store.listSnapshots(catalog, after = 0L, limit = 20, before = dvRes.snapshotId + 1)
        assertThat(snapsAsc.map { it.snapshotId }).isEqualTo(
            snapsDesc.map { it.snapshotId }.filter { it > 0L }.reversed(),
        )
        assertThat(snapsDesc.last().snapshotId).isEqualTo(0L)
        assertThat(snapsAsc.any { it.changes.isNotEmpty() }).isTrue()
        assertThat(store.resolveSnapshot(catalog, snapsAsc.last().snapshotTime.plusSeconds(1)).snapshotId)
            .isEqualTo(dvRes.snapshotId)

        // Truncate table triggers ReconciliationRequired on changefeed across the truncate snapshot.
        val truncRes =
            store.truncateTable(
                catalog,
                "analytics",
                "events",
                created.tableUuid,
                author = "test",
                message = "trunc",
            )
        assertThat(store.listFiles(catalog, "analytics", "events")).isEmpty()
        assertThatThrownBy {
            store.changes(
                catalog,
                "analytics",
                "events",
                fromSnapshot = snapAfterCreate,
                toSnapshot = truncRes.snapshotId,
            )
        }.isInstanceOf(HoglakeException.ReconciliationRequired::class.java)
            .extracting { (it as HoglakeException.ReconciliationRequired).barrierSnapshot }
            .isEqualTo(truncRes.snapshotId)

        // Non-empty namespace drop refused; dropTable succeeds and frees namespace.
        assertThatThrownBy {
            store.dropNamespace(catalog, "analytics", author = "test", message = "try drop")
        }.isInstanceOf(HoglakeException.NamespaceNotEmpty::class.java)
        val dropRes =
            store.dropTable(
                catalog,
                "analytics",
                "events",
                created.tableUuid,
                author = "test",
                message = "drop tbl",
            )
        assertThat(dropRes.droppedObjectUuid).isEqualTo(created.tableUuid)
        store.dropNamespace(catalog, "analytics", author = "test", message = "drop empty ns")
        assertThat(store.listNamespaces(catalog).map { it.name }).containsExactly("team_42")
        assertThat(
            MetadataDbCatalogStore.readDropBlockers(db, catalog, db.resolveCatalogId(catalog)).failing(),
        ).isNotEmpty()
    }

    @Test
    fun `create and replace table validate initial files, containment, receipt counts, and replacement barrier`() {
        val (catalog, dataPath) = freshCatalog("store-replace")
        val store = MetadataDbCatalogStore(db)
        store.createNamespace(catalog, "ns_open", author = "test", message = "open")
        store.createNamespace(
            catalog,
            "ns_team",
            author = "test",
            message = "contained",
            containment = NamespaceContainment("team_id", 77L),
        )

        // expectedTableUuid is rejected when replace=false.
        assertThatThrownBy {
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns_open",
                name = "bad",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                replace = false,
                expectedTableUuid = UUID.randomUUID(),
                author = "test",
                message = "bad",
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Uncontained namespace cannot register initial file inside a contained namespace's prefix.
        assertThatThrownBy {
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns_open",
                name = "steal",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                initialFiles =
                    listOf(
                        FileRegistration(
                            path = "$dataPath/data/ns_team/stolen.parquet",
                            recordCount = 5,
                            fileSizeBytes = 100,
                        ),
                    ),
                author = "test",
                message = "steal",
            )
        }.isInstanceOf(HoglakeException.ContainmentViolation::class.java)

        // Create with initial file populates snapshotId and exact receipt counts on both PG and SQLite.
        val first =
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns_open",
                name = "items",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                initialFiles =
                    listOf(
                        FileRegistration(
                            path = "$dataPath/data/ns_open/items/init1.parquet",
                            recordCount = 10,
                            fileSizeBytes = 512,
                        ),
                    ),
                author = "test",
                message = "create with file",
            )
        assertThat(first.snapshotId).isEqualTo(first.readSnapshotId)
        assertThat(first.recordCount).isEqualTo(10L)
        assertThat(first.fileCount).isEqualTo(1L)
        assertThat(first.fileSizeBytes).isEqualTo(512L)

        // Reusing an already-registered path on another create is refused.
        assertThatThrownBy {
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns_open",
                name = "other",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                initialFiles =
                    listOf(
                        FileRegistration(
                            path = "$dataPath/data/ns_open/items/init1.parquet",
                            recordCount = 10,
                            fileSizeBytes = 512,
                        ),
                    ),
                author = "test",
                message = "dup path",
            )
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)

        // Replace emits a reconciliation barrier on the new table incarnation.
        val replaced =
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = "ns_open",
                name = "items",
                columns = listOf(ColumnDef("id", ColType.LONG, nullable = false)),
                replace = true,
                expectedTableUuid = first.tableUuid,
                initialFiles =
                    listOf(
                        FileRegistration(
                            path = "$dataPath/data/ns_open/items/init2.parquet",
                            recordCount = 20,
                            fileSizeBytes = 1024,
                        ),
                    ),
                author = "test",
                message = "replace items",
            )
        assertThat(replaced.tableUuid).isNotEqualTo(first.tableUuid)
        assertThatThrownBy {
            store.changes(
                catalog = catalog,
                namespace = "ns_open",
                table = "items",
                fromSnapshot = first.readSnapshotId,
                toSnapshot = replaced.readSnapshotId,
            )
        }.isInstanceOf(HoglakeException.ReconciliationRequired::class.java)
            .extracting { (it as HoglakeException.ReconciliationRequired).barrierSnapshot }
            .isEqualTo(replaced.readSnapshotId)
    }
}
