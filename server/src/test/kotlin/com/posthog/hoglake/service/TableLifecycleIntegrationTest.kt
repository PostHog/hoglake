package com.posthog.hoglake.service

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.testing.tableWithExactTotals
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TableLifecycleIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val alter = AlterService(db.jdbi)
    private val commits = CommitService(db.jdbi)
    private val counter = AtomicInteger()

    @AfterAll
    fun close() = db.close()

    private fun fixture(): String {
        val cat = "lifecycle-${counter.incrementAndGet()}"
        catalogs.createCatalog(cat, "s3://bucket/$cat")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
        return cat
    }

    private fun append(
        cat: String,
        path: String = "data.parquet",
        snapshot: Long? = null,
    ): CommitRequest =
        CommitRequest(
            readSnapshot = snapshot,
            idempotencyKey = UUID.randomUUID(),
            appends =
                listOf(
                    TableAppend(
                        "ns",
                        "t",
                        listOf(FileRegistration("s3://bucket/$cat/$path", 10, 100)),
                        expectedTableUuid = catalogs.getTable(cat, "ns", "t").tableUuid,
                    ),
                ),
        )

    @Test
    fun `truncate preserves identity metadata history and row allocation and ends DVs`() {
        val cat = fixture()
        val request = append(cat)
        val receipt = commits.commit(cat, request)
        val file = catalogs.listFiles(cat, "ns", "t").single()
        commits.commit(
            cat,
            CommitRequest(
                readSnapshot = receipt.snapshotId,
                deletes =
                    listOf(
                        TableDeletes(
                            "ns",
                            "t",
                            listOf(DeleteFileRegistration(file.dataFileId, "s3://bucket/$cat/dv", 2, 16)),
                        ),
                    ),
            ),
        )
        alter.alterTable(
            cat,
            "ns",
            "t",
            listOf(
                AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY))),
                AlterOp.SetSortOrder(listOf(SortFieldDef(1, SortDirection.ASC, NullOrder.NULLS_LAST))),
            ),
        )
        val before = catalogs.tableWithExactTotals(cat, "ns", "t")
        val beforeFiles = catalogs.listFiles(cat, "ns", "t")
        val beforeSnapshot = catalogs.getCatalog(cat).headSnapshotId
        val result =
            catalogs.truncateTable(
                cat,
                "ns",
                "t",
                before.tableUuid,
                author = "integration-test",
                message = "truncate table fixture",
            )
        // `readSnapshotId` is the one field that legitimately differs
        // between two head reads taken either side of a commit — it is
        // the snapshot the read resolved at, and the truncate moved head
        // (#232). Naming the truncate's own snapshot here asserts that
        // too, rather than excusing the difference.
        assertThat(
            catalogs.tableWithExactTotals(cat, "ns", "t"),
        ).isEqualTo(
            before.copy(
                recordCount = 0,
                fileCount = 0,
                fileSizeBytes = 0,
                readSnapshotId = result.snapshotId,
            ),
        )
        assertThat(catalogs.getTable(cat, "ns", "t", beforeSnapshot)).isEqualTo(before)
        assertThat(catalogs.listFiles(cat, "ns", "t")).isEmpty()
        assertThat(catalogs.listFiles(cat, "ns", "t", beforeSnapshot)).containsExactlyElementsOf(beforeFiles)
        db.jdbi.withHandleUnchecked { h ->
            assertThat(
                h.createQuery("SELECT end_snapshot FROM hog_delete_file WHERE path = :path")
                    .bind("path", "s3://bucket/$cat/dv").mapTo(Long::class.java).one(),
            ).isEqualTo(result.snapshotId)
            assertThat(
                h.createQuery("SELECT count(*) FROM hog_file_removal WHERE catalog_id = :id")
                    .bind("id", catalogs.getCatalog(cat).catalogId).mapTo(Long::class.java).one(),
            ).isZero()
        }
        assertThat(commits.commit(cat, request)).isEqualTo(receipt)
        assertThat(catalogs.listFiles(cat, "ns", "t")).isEmpty()
        // Reset specs only to make this append fixture valid; allocation survives truncate.
        alter.alterTable(
            cat,
            "ns",
            "t",
            listOf(AlterOp.SetPartitionSpec(emptyList()), AlterOp.SetSortOrder(emptyList())),
        )
        commits.commit(cat, append(cat, "next.parquet"))
        assertThat(catalogs.listFiles(cat, "ns", "t").single().rowIdStart).isEqualTo(10)
    }

    @Test
    fun `rename and drop preserve receipts and history and stale UUID cannot affect reused names`() {
        val cat = fixture()
        val original = catalogs.tableWithExactTotals(cat, "ns", "t")
        val request = append(cat)
        val receipt = commits.commit(cat, request)
        val renamed = alter.alterTable(cat, "ns", "t", listOf(AlterOp.RenameTable("renamed")), original.tableUuid)
        assertThat(renamed.tableUuid).isEqualTo(original.tableUuid)
        assertThat(renamed.columns).isEqualTo(original.columns)
        assertThat(catalogs.getTable(cat, "ns", "t", receipt.snapshotId).recordCount).isEqualTo(10)
        assertThat(commits.commit(cat, request)).isEqualTo(receipt)
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
        val replacement = catalogs.tableWithExactTotals(cat, "ns", "t")
        assertThatThrownBy {
            catalogs.dropTable(
                cat,
                "ns",
                "t",
                original.tableUuid,
                author = "integration-test",
                message = "drop table fixture",
            )
        }.isInstanceOf(HoglakeException.TableRecreated::class.java)
        assertThatThrownBy {
            catalogs.truncateTable(
                cat,
                "ns",
                "t",
                original.tableUuid,
                author = "integration-test",
                message = "truncate table fixture",
            )
        }.isInstanceOf(HoglakeException.TableRecreated::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, "ns", "t", listOf(AlterOp.RenameTable("wrong")), original.tableUuid)
        }.isInstanceOf(HoglakeException.TableRecreated::class.java)
        assertThat(catalogs.tableWithExactTotals(cat, "ns", "t")).isEqualTo(replacement)
        catalogs.dropTable(
            cat,
            "ns",
            "renamed",
            original.tableUuid,
            author = "integration-test",
            message = "drop table fixture",
        )
        assertThat(commits.commit(cat, request)).isEqualTo(receipt)
        // The drop above moved head, so a head read now resolves one
        // snapshot later. `readSnapshotId` is the field that says so
        // (#232); everything else about the replacement is unchanged,
        // which is what this assertion is for.
        assertThat(catalogs.tableWithExactTotals(cat, "ns", "t"))
            .isEqualTo(replacement.copy(readSnapshotId = catalogs.getCatalog(cat).headSnapshotId))
        assertThat(catalogs.getTable(cat, "ns", "t", receipt.snapshotId).recordCount).isEqualTo(10)
    }

    @Test
    fun `concurrent insert either precedes truncate or conflicts without publishing`() {
        repeat(5) {
            val cat = fixture()
            val uuid = catalogs.getTable(cat, "ns", "t").tableUuid
            val request = append(cat, snapshot = catalogs.getCatalog(cat).headSnapshotId)
            val start = CountDownLatch(1)
            val pool = Executors.newFixedThreadPool(2)
            try {
                val insert =
                    pool.submit<Boolean> {
                        start.await()
                        try {
                            commits.commit(cat, request)
                            true
                            // TRUNCATE emits DDL, so the loser's refusal
                            // is the typed one; CommitConflict is kept
                            // alongside it because the race can also be
                            // lost on the read-set arm.
                        } catch (_: HoglakeException.DdlSinceReadSnapshot) {
                            false
                        } catch (_: HoglakeException.CommitConflict) {
                            false
                        }
                    }
                val truncate =
                    pool.submit<Long> {
                        start.await()
                        catalogs.truncateTable(
                            cat,
                            "ns",
                            "t",
                            uuid,
                            author = "integration-test",
                            message = "truncate table fixture",
                        ).snapshotId
                    }
                start.countDown()
                insert.get(10, TimeUnit.SECONDS)
                truncate.get(10, TimeUnit.SECONDS)
                assertThat(catalogs.listFiles(cat, "ns", "t")).isEmpty()
                val fresh = append(cat, "fresh.parquet", catalogs.getCatalog(cat).headSnapshotId)
                commits.commit(cat, fresh)
                assertThat(catalogs.tableWithExactTotals(cat, "ns", "t").recordCount).isEqualTo(10)
            } finally {
                pool.shutdownNow()
            }
        }
    }

    @Test
    fun `insert planned before truncate conflicts and blind insert after truncate follows commit order`() {
        val cat = fixture()
        val old = append(cat, snapshot = catalogs.getCatalog(cat).headSnapshotId)
        val uuid = catalogs.getTable(cat, "ns", "t").tableUuid
        catalogs.truncateTable(cat, "ns", "t", uuid, author = "integration-test", message = "truncate table fixture")
        val refused = catchThrowable { commits.commit(cat, old) }
        assertThat(refused).isInstanceOf(HoglakeException.DdlSinceReadSnapshot::class.java)
        // The EXACT class, separately, because `isInstanceOf` alone
        // cannot tell these two apart any more: DdlSinceReadSnapshot is a
        // subclass of CommitConflict (so an isinstance-ladder client keeps
        // working). This catches the assertion above being WEAKENED to the
        // base class — but not this whole block being replaced by one, and
        // no assertion can.
        //
        // What guards the contract across a bad merge is in other files,
        // and it is the THROW SITE that they cover (measured by
        // downgrading it to CommitConflict): ApiIntegrationTest, which
        // asserts the wire code over HTTP, plus AuditIntegrationTest and
        // ObservabilityIntegrationTest, which assert the audit outcome and
        // the metric's `result` label. CommitConflictSpecParityTest is NOT
        // among them: it guards the mapping from exception to code, not
        // which exception `checkConflicts` throws, so it stays green.
        assertThat(refused!!::class.java).isEqualTo(HoglakeException.DdlSinceReadSnapshot::class.java)
        commits.commit(cat, append(cat, "blind.parquet"))
        assertThat(catalogs.tableWithExactTotals(cat, "ns", "t").recordCount).isEqualTo(10)
    }

    @Test
    fun `changefeed refuses windows crossing truncate but allows reconciled and historical windows`() {
        val cat = fixture()
        val before = commits.commit(cat, append(cat)).snapshotId
        val uuid = catalogs.getTable(cat, "ns", "t").tableUuid
        val truncated =
            catalogs.truncateTable(
                cat,
                "ns",
                "t",
                uuid,
                author = "integration-test",
                message = "truncate table fixture",
            ).snapshotId
        val after = commits.commit(cat, append(cat, "after.parquet")).snapshotId
        for ((from, to) in listOf(before to truncated, 0L to after, before to after)) {
            assertThatThrownBy { catalogs.changes(cat, "ns", "t", from, to) }
                .isInstanceOf(HoglakeException.ReconciliationRequired::class.java)
                .hasMessageContaining("Reconcile")
                .extracting { (it as HoglakeException.ReconciliationRequired).barrierSnapshot }
                .isEqualTo(truncated)
        }
        assertThat(catalogs.changes(cat, "ns", "t", 0, before).files).hasSize(1)
        assertThat(catalogs.changes(cat, "ns", "t", truncated, truncated).files).isEmpty()
        assertThat(catalogs.changes(cat, "ns", "t", truncated, after).files).hasSize(1)
        // Ordinary DDL is not a truncate barrier, and barriers belong to table identity.
        alter.alterTable(cat, "ns", "t", listOf(AlterOp.RenameTable("renamed")))
        assertThatThrownBy { catalogs.changes(cat, "ns", "renamed", before) }
            .isInstanceOf(HoglakeException.ReconciliationRequired::class.java)
            .extracting { (it as HoglakeException.ReconciliationRequired).barrierSnapshot }
            .isEqualTo(truncated)
        assertThat(catalogs.changes(cat, "ns", "renamed", after).files).isEmpty()
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
        assertThat(catalogs.changes(cat, "ns", "t", before).files).isEmpty()
    }

    @Test
    fun `failed truncate publication rolls back files DVs and snapshot`() {
        val cat = fixture()
        val appended = commits.commit(cat, append(cat))
        val file = catalogs.listFiles(cat, "ns", "t").single()
        commits.commit(
            cat,
            CommitRequest(
                readSnapshot = appended.snapshotId,
                deletes =
                    listOf(
                        TableDeletes(
                            "ns",
                            "t",
                            listOf(DeleteFileRegistration(file.dataFileId, "s3://bucket/$cat/dv", 2, 16)),
                        ),
                    ),
            ),
        )
        val before = catalogs.tableWithExactTotals(cat, "ns", "t")
        val head = catalogs.getCatalog(cat).headSnapshotId
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                """
                CREATE FUNCTION reject_lifecycle_end() RETURNS trigger LANGUAGE plpgsql AS
                'BEGIN RAISE EXCEPTION ''publication failure''; END'
                """,
            )
            h.execute(
                """
                CREATE TRIGGER reject_lifecycle_end BEFORE UPDATE ON hog_data_file
                FOR EACH ROW EXECUTE FUNCTION reject_lifecycle_end()
                """,
            )
        }
        try {
            assertThatThrownBy {
                catalogs.truncateTable(
                    cat,
                    "ns",
                    "t",
                    before.tableUuid,
                    author = "integration-test",
                    message = "truncate table fixture",
                )
            }.hasMessageContaining("publication failure")
            assertThat(catalogs.getCatalog(cat).headSnapshotId).isEqualTo(head)
            assertThat(catalogs.tableWithExactTotals(cat, "ns", "t")).isEqualTo(before)
            db.jdbi.withHandleUnchecked { h ->
                assertThat(
                    h.createQuery("SELECT count(*) FROM hog_delete_file WHERE path = :path AND end_snapshot IS NULL")
                        .bind("path", "s3://bucket/$cat/dv").mapTo(Long::class.java).one(),
                ).isEqualTo(1)
            }
        } finally {
            db.jdbi.useHandleUnchecked {
                    h ->
                h.execute("DROP TRIGGER reject_lifecycle_end ON hog_data_file")
                h.execute("DROP FUNCTION reject_lifecycle_end()")
            }
        }
    }
}
