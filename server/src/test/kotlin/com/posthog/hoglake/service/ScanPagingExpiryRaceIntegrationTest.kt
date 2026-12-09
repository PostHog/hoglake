package com.posthog.hoglake.service

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.jdbi.v3.core.statement.SqlLogger
import org.jdbi.v3.core.statement.StatementContext
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * A paged scan on PostgreSQL while the real expiry sweep (floor advance
 * and file purge) and retirement run between its pages, and while the
 * table's files are ended and replaced after the pin: every scan either
 * completes with exactly the plan at its snapshot or ends in a 410, never
 * a short union. A sweep between pages is refused by the snapshot check
 * before the page; one inside a page, after the snapshot resolved, only
 * by the floor read after it.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ScanPagingExpiryRaceIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val scans = ScanService(db.jdbi)
    private val store = PostgresCatalogStore(CatalogService(db.jdbi), CommitService(db.jdbi), scans)
    private val expiry = ExpiryService(db.jdbi)
    private val retirement = RetirementService(db.jdbi, pauseMs = 0)

    @AfterAll
    fun close() = db.close()

    private fun append(
        cat: String,
        table: String,
        names: List<String>,
    ) = store.commit(
        cat,
        CommitRequest(
            appends =
                listOf(
                    TableAppend("ns", table, names.map { FileRegistration("s3://race/$cat/$it.parquet", 10, 100, 50) }),
                ),
        ),
    )

    private fun page(
        cat: String,
        pin: Long,
        token: ScanPageToken?,
    ): ScanPage = store.planScanPage(cat, "ns", "t", pin, null, null, false, ScanPaging(2, token))

    /** Every snapshot below [below] aged past a one-hour retention, so the next sweep raises the floor to [below]. */
    private fun ageBelow(
        cat: String,
        below: Long,
    ) = db.jdbi.useHandleUnchecked { h ->
        h.execute(
            "UPDATE hog_catalog SET snapshot_retention_seconds = 3600, consumer_floor = false WHERE name = ?",
            cat,
        )
        h.execute(
            """
            UPDATE hog_snapshot SET snapshot_time = now() - interval '2 days'
             WHERE catalog_id = (SELECT catalog_id FROM hog_catalog WHERE name = ?) AND snapshot_id < ?
            """,
            cat,
            below,
        )
    }

    private fun rowsOf(path: String): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery("SELECT count(*) FROM hog_data_file WHERE path LIKE :p")
                .bind("p", "$path%").mapTo(Long::class.java).one()
        }

    /**
     * Six files in `t`, a dropped sibling `s` for retirement, the pin, and
     * then, after it, every file of `t` ended and two new ones appended.
     */
    private fun fixture(): Pair<String, Long> {
        val cat = "race-${UUID.randomUUID().toString().take(8)}"
        store.createCatalog(cat, "s3://race/$cat")
        store.createNamespace(cat, "ns")
        for (name in listOf("t", "s")) store.createTable(cat, "ns", name, listOf(ColumnDef("c1", ColType.LONG)))
        append(cat, "t", (1..6).map { "a$it" })
        append(cat, "s", (1..3).map { "s$it" })
        store.dropTable(cat, "ns", "s", author = "test", message = "drop")
        return cat to store.getCatalog(cat).headSnapshotId
    }

    /** After the first page: the table's files ended and replaced above the pin. */
    private fun rewriteAfterPin(cat: String) {
        store.truncateTable(
            cat,
            "ns",
            "t",
            store.getTable(cat, "ns", "t").tableUuid,
            author = "test",
            message = "rewrite",
        )
        append(cat, "t", listOf("b1", "b2"))
    }

    @Test
    fun `sweeps that keep the floor at the pin leave the remaining pages exactly the plan`() {
        val (cat, pin) = fixture()
        val plan = store.planScan(cat, "ns", "t", pin)
        assertThat(plan).hasSize(6)
        val pages = mutableListOf(page(cat, pin, null))
        rewriteAfterPin(cat)
        ageBelow(cat, pin)
        var token = pages.last().nextPageToken?.let(ScanPageToken::parse)
        while (token != null) {
            // between every page: expiry to the pin, and retirement of the dropped sibling
            expiry.runOnce(cat, 1_000)
            retirement.runOnce(cat, MaintenanceTrigger.MANUAL)
            pages += page(cat, pin, token)
            token = pages.last().nextPageToken?.let(ScanPageToken::parse)
        }
        assertThat(store.getCatalog(cat).earliestSnapshotId).isEqualTo(pin)
        // the sweeps did their work: the sibling's rows are retired, the rewrite's ended rows are kept
        assertThat(rowsOf("s3://race/$cat/s")).isZero()
        assertThat(rowsOf("s3://race/$cat/a")).isEqualTo(6L)
        assertThat(pages.map { it.files.size }).containsExactly(2, 2, 2)
        assertThat(pages.flatMap { it.files }).isEqualTo(plan)
    }

    @Test
    fun `a sweep that raises the floor past the pin and purges its files is a 410, never a short page`() {
        val (cat, pin) = fixture()
        val first = page(cat, pin, null)
        assertThat(first.files).hasSize(2)
        rewriteAfterPin(cat)
        val head = store.getCatalog(cat).headSnapshotId
        ageBelow(cat, head)
        expiry.runOnce(cat, 1_000)
        assertThat(store.getCatalog(cat).earliestSnapshotId).isEqualTo(head)
        // the files the pin saw, ended by the rewrite, are purged
        assertThat(rowsOf("s3://race/$cat/a")).isZero()
        // refused by the snapshot check before the page, not by the floor read after it
        assertThatThrownBy { page(cat, pin, ScanPageToken.parse(first.nextPageToken!!)) }
            .isInstanceOf(HoglakeException.Expired::class.java)
            .hasMessageContaining("is below the expiry floor")
    }

    @Test
    fun `a sweep that purges the pin's files inside a page is a 410, not an empty last page`() {
        val (cat, pin) = fixture()
        val first = page(cat, pin, null)
        rewriteAfterPin(cat)
        val head = store.getCatalog(cat).headSnapshotId
        var fired = false
        // After the page resolved its snapshot, before its page statement: the statement then finds
        // none of the pin's files, and only the floor read after the page can refuse.
        db.jdbi.setSqlLogger(
            object : SqlLogger {
                override fun logBeforeExecution(context: StatementContext) {
                    if (!fired && "WITH win AS MATERIALIZED" in (context.renderedSql ?: context.rawSql ?: "")) {
                        fired = true
                        ageBelow(cat, head)
                        expiry.runOnce(cat, 1_000)
                    }
                }
            },
        )
        val result =
            try {
                runCatching { page(cat, pin, ScanPageToken.parse(first.nextPageToken!!)) }
            } finally {
                db.jdbi.setSqlLogger(SqlLogger.NOP_SQL_LOGGER)
            }
        assertThat(fired).isTrue()
        assertThat(store.getCatalog(cat).earliestSnapshotId).isEqualTo(head)
        assertThat(rowsOf("s3://race/$cat/a")).isZero()
        assertThat(result.exceptionOrNull())
            .isInstanceOf(HoglakeException.Expired::class.java)
            .hasMessageContaining("plan again")
    }

    @Test
    fun `a table dropped after the pin whose version expiry purges mid-request is a 410, not a 404`() {
        // a continuation, and a first page pinned to the snapshot, take the same path
        for (continuation in listOf(true, false)) droppedAndPurgedMidRequest(continuation)
    }

    private fun droppedAndPurgedMidRequest(continuation: Boolean) {
        val (cat, pin) = fixture()
        val token = if (continuation) ScanPageToken.parse(page(cat, pin, null).nextPageToken!!) else null
        store.dropTable(cat, "ns", "t", author = "test", message = "drop")
        val head = store.getCatalog(cat).headSnapshotId
        var fired = false
        // After the continuation's floor check passed, before the table is resolved at the pin:
        // the sweep raises the floor past the drop and purges the version row the pin resolves.
        db.jdbi.setSqlLogger(
            object : SqlLogger {
                override fun logBeforeExecution(context: StatementContext) {
                    if (!fired && context.rawSql == TableRepo.FIND_AT_SQL) {
                        fired = true
                        ageBelow(cat, head)
                        expiry.runOnce(cat, 1_000)
                    }
                }
            },
        )
        val result =
            try {
                runCatching { page(cat, pin, token) }
            } finally {
                db.jdbi.setSqlLogger(SqlLogger.NOP_SQL_LOGGER)
            }
        assertThat(fired).describedAs("continuation=$continuation").isTrue()
        assertThat(store.getCatalog(cat).earliestSnapshotId).isEqualTo(head)
        // the version row the pin resolved is gone, so the table is not found at the pin
        assertThat(
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT count(*) FROM hog_table_version WHERE catalog_id = " +
                        "(SELECT catalog_id FROM hog_catalog WHERE name = :c) AND name = 't'",
                ).bind("c", cat).mapTo(Long::class.java).one()
            },
        ).isZero()
        assertThat(result.exceptionOrNull())
            .describedAs("continuation=$continuation")
            .isInstanceOf(HoglakeException.Expired::class.java)
            .hasMessageContaining("plan again")
    }
}
