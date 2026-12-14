package com.posthog.hoglake.hoglite

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.ScanPageBudget
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanPageToken
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.jdbi.v3.core.statement.SqlLogger
import org.jdbi.v3.core.statement.StatementContext
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.util.concurrent.TimeUnit

/**
 * GET .../scan/pages on both backends: the pages of a scan concatenate to
 * planScan's plan at the same snapshot, close at the same files on both,
 * and refuse a token minted for another request or an expired snapshot.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
// A separate thread, so a page loop that never ends fails the test rather than hanging it.
@Timeout(value = 10, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ScanPagesParityIntegrationTest {
    enum class Backend { POSTGRES, HOGLITE }

    private var pg: PgTestSupport.TestDb? = null
    private var live: HogliteConformanceEngine? = null

    @AfterAll
    fun close() {
        pg?.close()
        live?.close()
    }

    private fun store(
        backend: Backend,
        limits: ScanPageLimits,
    ): CatalogStore =
        when (backend) {
            Backend.POSTGRES -> {
                val db = pg ?: PgTestSupport.freshDatabase().also { pg = it }
                PostgresCatalogStore(CatalogService(db.jdbi), CommitService(db.jdbi), ScanService(db.jdbi, limits))
            }
            Backend.HOGLITE -> {
                val engine = live ?: HogliteConformanceEngine().also { live = it }
                HogliteCatalogStore(
                    engine.client,
                    HogliteConformanceEngine.TENANTS,
                    scanPageLimits = limits,
                    dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                )
            }
        }

    /** A fresh catalog with table `ns.t` of [columns] long columns. */
    private fun fixture(
        backend: Backend,
        limits: ScanPageLimits = ScanPageLimits(),
        columns: Int = 3,
    ): Pair<CatalogStore, String> {
        val store = store(backend, limits)
        val cat = HogliteConformanceEngine.uniqueName("pages")
        store.createCatalog(cat, "s3://hoglake-it/$cat")
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "t", (1..columns).map { ColumnDef("c$it", ColType.LONG) })
        return store to cat
    }

    /** One commit appending a file per name to `ns.[table]`, each with statistics for [columns] columns unless not [stats]. */
    private fun append(
        store: CatalogStore,
        cat: String,
        names: List<String>,
        columns: Int = 3,
        table: String = "t",
        splitOffsets: List<Long>? = null,
        stats: Boolean = true,
    ) {
        val bound = IcebergSingleValue.encode(ColType.LONG, 7L)
        val provided = (1..columns).map { ColumnStats(it.toLong(), 1, 0, null, null, bound, bound) }
        store.commit(
            cat,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            table,
                            names.map {
                                FileRegistration(
                                    "s3://hoglake-it/$cat/$it.parquet",
                                    10,
                                    1000,
                                    50,
                                    // none: the file registers pending, and its plan entry carries no statistics
                                    columnStats = provided.takeIf { stats },
                                    splitOffsets = splitOffsets,
                                )
                            },
                        ),
                    ),
            ),
        )
    }

    /** [block]'s result, and the by-id split-offset reads PostgreSQL ran for it. */
    private fun <T> byIdReads(block: () -> T): Pair<T, List<String>> {
        val byId = mutableListOf<String>()
        pg?.jdbi?.setSqlLogger(
            object : SqlLogger {
                override fun logAfterExecution(context: StatementContext) {
                    if ("SELECT data_file_id, split_offsets FROM hog_data_file" in context.renderedSql) {
                        byId += context.renderedSql
                    }
                }
            },
        )
        return try {
            block() to byId
        } finally {
            pg?.jdbi?.setSqlLogger(SqlLogger.NOP_SQL_LOGGER)
        }
    }

    /** A DV on [dataFileId], superseding the one it has. */
    private fun addDv(
        store: CatalogStore,
        cat: String,
        dataFileId: Long,
        name: String,
    ) = store.commit(
        cat,
        CommitRequest(
            readSnapshot = store.getCatalog(cat).headSnapshotId,
            deletes =
                listOf(
                    TableDeletes(
                        "ns",
                        "t",
                        listOf(DeleteFileRegistration(dataFileId, "s3://hoglake-it/$cat/$name.puffin", 1, 40)),
                    ),
                ),
        ),
    )

    private fun page(
        store: CatalogStore,
        cat: String,
        paging: ScanPaging,
        snapshot: Long? = null,
        columnStats: ScanService.ColumnStatsRequest? = ScanService.ColumnStatsRequest(),
        splitOffsets: Boolean = true,
        table: String = "t",
    ): ScanPage =
        store.planScanPage(
            cat,
            "ns",
            table,
            paging.token?.snapshot ?: snapshot,
            null,
            columnStats,
            splitOffsets,
            paging,
        )

    /** Every page of one scan, following `next_page_token` to null. */
    private fun pages(
        store: CatalogStore,
        cat: String,
        pageSize: Int?,
        snapshot: Long? = null,
        columnStats: ScanService.ColumnStatsRequest? = ScanService.ColumnStatsRequest(),
        between: (Int) -> Unit = {},
        table: String = "t",
    ): List<ScanPage> {
        val out = mutableListOf<ScanPage>()
        var token: ScanPageToken? = null
        do {
            check(out.size < 10_000) { "the scan does not end" }
            val p = page(store, cat, ScanPaging(pageSize, token), snapshot, columnStats, table = table)
            out += p
            between(out.size)
            token = p.nextPageToken?.let(ScanPageToken::parse)
        } while (token != null)
        return out
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `the pages concatenate to the unpaged plan at one snapshot, across a commit between pages`(backend: Backend) {
        // inline split offsets capped at 2, so PostgreSQL reads f3's 5 by id
        val (store, cat) = fixture(backend, ScanPageLimits(inlineSplitOffsets = 2))
        append(store, cat, (1..10).map { "a$it" })
        append(store, cat, listOf("f3"), splitOffsets = listOf(4L, 100L, 200L, 300L, 400L))
        append(store, cat, (11..24).map { "a$it" })
        append(store, cat, listOf("p1", "p2"), stats = false)
        val files = store.planScan(cat, "ns", "t").associateBy { it.dataFile.path.substringAfterLast('/') }
        // a12 is on the second page of 7, a20 on the third
        val dvTarget = files.getValue("a12.parquet")
        val later = files.getValue("a20.parquet")
        addDv(store, cat, dvTarget.dataFile.dataFileId, "dv")
        val pinned = store.getCatalog(cat).headSnapshotId
        val unpaged =
            store.planScan(cat, "ns", "t", pinned, null, ScanService.ColumnStatsRequest(), splitOffsets = true)
        assertThat(unpaged).hasSize(27)

        // A head scan: the first page pins head; a commit after it is not seen.
        val (paged, byId) =
            byIdReads {
                pages(store, cat, 7, between = {
                    if (it == 1) {
                        // After the pin: a file, a DV superseding a12's, and a20's first DV.
                        append(store, cat, listOf("late"))
                        addDv(store, cat, dvTarget.dataFile.dataFileId, "dv2")
                        addDv(store, cat, later.dataFile.dataFileId, "dv3")
                    }
                })
            }
        // PostgreSQL selects only f3's list, past the inline length, by id
        if (backend == Backend.POSTGRES) assertThat(byId).hasSize(1)
        assertThat(paged.map { it.files.size }).containsExactly(7, 7, 7, 6)
        assertThat(paged.map { it.snapshotId }.toSet()).containsExactly(pinned)
        assertThat(paged.dropLast(1).map { it.nextPageToken }).doesNotContainNull()
        assertThat(paged.last().nextPageToken).isNull()
        assertThat(paged.flatMap { it.files }).isEqualTo(unpaged)
        val f3 = paged.flatMap { it.files }.single { it.dataFile.path.endsWith("/f3.parquet") }
        assertThat(f3.dataFile.splitOffsets).containsExactly(4L, 100L, 200L, 300L, 400L)
        // the DV at the pin, not the one superseding it, and none on a20
        val withDv = paged.flatMap { it.files }.single { it.deleteFile != null }
        assertThat(withDv.dataFile.dataFileId).isEqualTo(dvTarget.dataFile.dataFileId)
        assertThat(withDv.deleteFile!!.path).endsWith("/dv.puffin")
        assertThat(paged.flatMap { it.files }.mapNotNull { it.dataFile.columnStats?.size }.toSet()).containsExactly(3)
        // the pending files carry no statistics, as in the unpaged plan
        assertThat(paged.flatMap { it.files }.filter { it.dataFile.columnStats == null }.map { it.dataFile.path })
            .hasSize(2)
            .allSatisfy { assertThat(it).matches(".*/p[12]\\.parquet") }

        // One file read back per statement at first: f3's long list, accepted in an earlier
        // statement than the page's last, still arrives (read by id after the walk).
        val chunked = store(backend, ScanPageLimits(inlineSplitOffsets = 2, readBackChunk = 1))
        assertThat(pages(chunked, cat, 28, snapshot = pinned)).singleElement()
            .satisfies({ assertThat(it.files).isEqualTo(unpaged) })

        // a page of exactly the remaining files still ends the scan
        val exact = pages(store, cat, 28)
        assertThat(exact.map { it.files.size }).containsExactly(28)
        assertThat(exact.single().nextPageToken).isNull()
        // at head, after the supersession: a12's newest DV, not the one it ended, and a20's first
        val head = exact.single().files
        assertThat(head).isEqualTo(store.planScan(cat, "ns", "t", null, null, ScanService.ColumnStatsRequest(), true))
        assertThat(head.filter { it.deleteFile != null }.associate { it.dataFile.dataFileId to it.deleteFile!!.path })
            .hasSize(2)
            .hasEntrySatisfying(dvTarget.dataFile.dataFileId) { assertThat(it).endsWith("/dv2.puffin") }
            .hasEntrySatisfying(later.dataFile.dataFileId) { assertThat(it).endsWith("/dv3.puffin") }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `page sizes at and past one Hoglite statement's 256 rows`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..258).map { "f$it" })
        val unpaged = store.planScan(cat, "ns", "t", null, null, ScanService.ColumnStatsRequest(), true)
        for ((size, expected) in listOf(256 to listOf(256, 2), 257 to listOf(257, 1), 258 to listOf(258))) {
            val paged = pages(store, cat, size)
            assertThat(paged.map { it.files.size }).describedAs("page_size $size").isEqualTo(expected)
            assertThat(paged.flatMap { it.files }).describedAs("page_size $size").isEqualTo(unpaged)
        }
        val ones = mutableListOf<ScanPage>()
        var token: ScanPageToken? = null
        repeat(3) {
            ones += page(store, cat, ScanPaging(1, token)).also { token = ScanPageToken.parse(it.nextPageToken!!) }
        }
        assertThat(ones.flatMap { it.files }).isEqualTo(unpaged.take(3))

        // A page that fills on a full 256-row statement at the end of the table is the last.
        val (full, fullCat) = fixture(backend)
        append(full, fullCat, (1..256).map { "f$it" })
        val one = pages(full, fullCat, 256)
        assertThat(one.map { it.files.size }).containsExactly(256)
        assertThat(one.single().nextPageToken).isNull()
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `an empty table is one empty last page`(backend: Backend) {
        val (store, cat) = fixture(backend)
        val only = pages(store, cat, 5)
        assertThat(only.map { it.files.size }).containsExactly(0)
        assertThat(only.single().nextPageToken).isNull()
        assertThat(only.single().snapshotId).isEqualTo(store.getCatalog(cat).headSnapshotId)
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `a table dropped and recreated between pages is still paged at its pinned incarnation`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..5).map { "f$it" })
        val pinned = store.getCatalog(cat).headSnapshotId
        val unpaged = store.planScan(cat, "ns", "t", pinned, null, ScanService.ColumnStatsRequest(), true)
        val paged =
            pages(store, cat, 2, between = {
                if (it == 1) {
                    store.dropTable(cat, "ns", "t", author = "test", message = "recreate")
                    store.createTable(cat, "ns", "t", (1..3).map { ColumnDef("c$it", ColType.LONG) })
                    append(store, cat, listOf("g1"))
                }
            })
        assertThat(paged.map { it.snapshotId }.toSet()).containsExactly(pinned)
        assertThat(paged.flatMap { it.files }).isEqualTo(unpaged)
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `the byte target closes a page at the same files on both backends`(backend: Backend) {
        val names = (1..30).map { "f$it" + "x".repeat(it * 37 % 200) }

        // Each file in its own commit, with a split_offsets list of its own length, most of
        // them past PostgreSQL's inline length of 2 below, which are read by id and charged
        // from their length.
        fun seed(
            store: CatalogStore,
            cat: String,
        ) = names.forEachIndexed { i, name ->
            append(store, cat, listOf(name), splitOffsets = List(i * 7 % 40 + 1) { 4L + it * 20 })
        }
        val (probeStore, probeCat) = fixture(backend)
        seed(probeStore, probeCat)
        val unpaged = probeStore.planScan(probeCat, "ns", "t", null, null, ScanService.ColumnStatsRequest(), true)
        val target = unpaged.take(3).sumOf { ScanPageBudget.estimate(it) } + 1
        // What the budget closes at, walked independently of either backend's loop.
        val expected = mutableListOf<Int>()
        var budget = ScanPageBudget(target)
        var size = 0
        for (file in unpaged) {
            if (!budget.tryAdd(ScanPageBudget.estimate(file))) {
                expected += size
                budget = ScanPageBudget(target).also { it.tryAdd(ScanPageBudget.estimate(file)) }
                size = 0
            }
            size++
        }
        expected += size
        assertThat(expected.size).isGreaterThan(5)

        val (store, cat) = fixture(backend, ScanPageLimits(pageTargetBytes = target, inlineSplitOffsets = 2))
        seed(store, cat)
        val paged = pages(store, cat, null)
        assertThat(paged.map { it.files.size }).isEqualTo(expected)
        assertThat(
            paged.flatMap {
                it.files
            }.map { it.dataFile.path },
        ).isEqualTo(unpaged.map { it.dataFile.path.replace(probeCat, cat) })
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `statistics clamp a page to the entry limit over requested visible leaf columns`(backend: Backend) {
        val (store, cat) = fixture(backend, ScanPageLimits(pageStatsEntries = 10), columns = 3)
        append(store, cat, (1..8).map { "f$it" })
        // 10 entries / 3 columns = 3 files per page
        assertThat(pages(store, cat, 50).map { it.files.size }).containsExactly(3, 3, 2)
        // one visible field id (999 names nothing): 10 / 1, capped by the 4 asked
        val narrowed = ScanService.ColumnStatsRequest(setOf(1, 999))
        assertThat(pages(store, cat, 4, columnStats = narrowed).map { it.files.size }).containsExactly(4, 4)
        // no statistics, no clamp
        assertThat(pages(store, cat, 50, columnStats = null).map { it.files.size }).containsExactly(8)
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `a token is refused for any other request`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..4).map { "f$it" })
        store.createTable(cat, "ns", "u", listOf(ColumnDef("c1", ColType.LONG)))
        append(store, cat, listOf("u1", "u2"), columns = 1, table = "u")
        val token = ScanPageToken.parse(page(store, cat, ScanPaging(2, null)).nextPageToken!!)
        // the same request continues
        assertThat(page(store, cat, ScanPaging(null, token)).files).hasSize(2)
        assertThat(page(store, cat, ScanPaging(2, token)).files).hasSize(2)

        val others: List<Pair<String, () -> ScanPage>> =
            listOf(
                "page_size" to { page(store, cat, ScanPaging(3, token)) },
                "include" to { page(store, cat, ScanPaging(null, token), splitOffsets = false) },
                "no stats" to { page(store, cat, ScanPaging(null, token), columnStats = null) },
                "stats_fields" to {
                    page(store, cat, ScanPaging(null, token), columnStats = ScanService.ColumnStatsRequest(setOf(1)))
                },
                "table" to { page(store, cat, ScanPaging(null, token), table = "u") },
            )
        for ((name, request) in others) {
            assertThatThrownBy { request() }
                .describedAs(name)
                .isInstanceOfSatisfying(HoglakeException.ScanPageTokenInvalid::class.java) {
                    assertThat(it.reason).isEqualTo("mismatch")
                }
        }
        // a recreated table of the same name is another incarnation
        store.dropTable(cat, "ns", "t", author = "test", message = "recreate")
        store.createTable(cat, "ns", "t", (1..3).map { ColumnDef("c$it", ColType.LONG) })
        append(store, cat, (1..4).map { "g$it" })
        val head = store.getCatalog(cat).headSnapshotId
        val forged = token.copy(snapshot = head)
        assertThatThrownBy { page(store, cat, ScanPaging(null, forged)) }
            .isInstanceOf(HoglakeException.ScanPageTokenInvalid::class.java)
        // a snapshot past head is a token this catalog did not mint, not a 422
        assertThatThrownBy { page(store, cat, ScanPaging(null, token.copy(snapshot = head + 5))) }
            .isInstanceOfSatisfying(HoglakeException.ScanPageTokenInvalid::class.java) {
                assertThat(it.reason).isEqualTo("mismatch")
            }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `a lowered maximum shrinks the pages of a scan in progress`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..12).map { "f$it" })
        val first = page(store, cat, ScanPaging(5, null))
        assertThat(first.files).hasSize(5)
        val lowered = store(backend, ScanPageLimits(maxPageSize = 3))
        val token = ScanPageToken.parse(first.nextPageToken!!)
        val second = page(lowered, cat, ScanPaging(null, token))
        assertThat(second.files).hasSize(3)
        // the token keeps the page size asked for, so the full-size server continues it
        val third = page(store, cat, ScanPaging(null, ScanPageToken.parse(second.nextPageToken!!)))
        assertThat(third.files).hasSize(4)
        assertThat((first.files + second.files + third.files).map { it.dataFile.dataFileId })
            .isEqualTo(store.planScan(cat, "ns", "t").map { it.dataFile.dataFileId })
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `rows not visible at a pinned snapshot are paged past, never returned`(backend: Backend) {
        val (store, cat) = fixture(backend, ScanPageLimits(skipAllowance = 2))
        append(store, cat, (1..3).map { "old$it" })
        val pinned = store.getCatalog(cat).headSnapshotId
        repeat(4) { append(store, cat, (1..3).map { n -> "new${it}_$n" }) }
        val unpaged = store.planScan(cat, "ns", "t", pinned, null, ScanService.ColumnStatsRequest(), true)
        val paged = pages(store, cat, 2, snapshot = pinned)
        assertThat(paged.flatMap { it.files }).isEqualTo(unpaged)
        assertThat(paged.map { it.snapshotId }.toSet()).containsExactly(pinned)
        if (backend == Backend.POSTGRES) {
            // 12 later rows past windows of page size + 2 = 4 entries: old1-2 | old3 + 3 later |
            // 4 later | 4 later | the last later row, a short page and empty pages that still continue
            assertThat(paged.map { it.files.size }).containsExactly(2, 1, 0, 0, 0)
            assertThat(paged.dropLast(1).map { it.nextPageToken }).doesNotContainNull()
            // Statements reading back one file at a time, each examining at most one more key,
            // count the allowance across the page: old1-2 | old3 + 1 later, 2 later, past 2 |
            // 4 later | 4 later | the last later row, the end
            val chunked = store(backend, ScanPageLimits(skipAllowance = 2, readBackChunk = 1))
            val walked = pages(chunked, cat, 2, snapshot = pinned)
            assertThat(walked.map { it.files.size }).containsExactly(2, 1, 0, 0, 0)
            assertThat(walked.flatMap { it.files }).isEqualTo(unpaged)
        } else {
            // Each statement examines at most the rows it wants (the page's rest and a
            // look-ahead) plus the allowance left, so the 12 later rows are passed over
            // in bounded windows too: old3 + 4 later | 5 later | the last 3, the end
            assertThat(paged.map { it.files.size }).containsExactly(2, 1, 0, 0)
            assertThat(paged.dropLast(1).map { it.nextPageToken }).doesNotContainNull()
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `files ended at or before the pinned snapshot are never returned`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..3).map { "old$it" })
        val uuid = store.getTable(cat, "ns", "t").tableUuid
        store.truncateTable(cat, "ns", "t", uuid, author = "test", message = "truncate")
        val truncated = store.getCatalog(cat).headSnapshotId
        append(store, cat, (1..3).map { "new$it" })
        // at the truncate the old files have just ended; after it, the new ones are there too
        for ((pin, expected) in listOf(
            truncated to emptyList(),
            store.getCatalog(cat).headSnapshotId to listOf(1, 2, 3),
        )) {
            val paged = pages(store, cat, 2, snapshot = pin)
            val paths = paged.flatMap { it.files }.map { it.dataFile.path.substringAfterLast('/') }
            assertThat(paths).describedAs("pin $pin").isEqualTo(expected.map { "new$it.parquet" })
            assertThat(paged.flatMap { it.files })
                .isEqualTo(store.planScan(cat, "ns", "t", pin, null, ScanService.ColumnStatsRequest(), true))
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `files ended and replaced after the pin, between pages, are still paged as the pin saw them`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..5).map { "f$it" })
        val pinned = store.getCatalog(cat).headSnapshotId
        val unpaged = store.planScan(cat, "ns", "t", pinned, null, ScanService.ColumnStatsRequest(), true)
        val paged =
            pages(store, cat, 2, between = {
                if (it == 1) {
                    // a rewrite: every live file ended, new ones appended, as a compaction does
                    val uuid = store.getTable(cat, "ns", "t").tableUuid
                    store.truncateTable(cat, "ns", "t", uuid, author = "test", message = "rewrite")
                    append(store, cat, listOf("g1", "g2"))
                }
            })
        assertThat(paged.map { it.snapshotId }.toSet()).containsExactly(pinned)
        assertThat(paged.flatMap { it.files }).isEqualTo(unpaged)
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `a snapshot expired since the first page is a 410 on the next`(backend: Backend) {
        val (store, cat) = fixture(backend)
        append(store, cat, (1..4).map { "f$it" })
        val token = ScanPageToken.parse(page(store, cat, ScanPaging(2, null)).nextPageToken!!)
        append(store, cat, listOf("later"))
        // a floor at the token's snapshot still retains it
        raiseFloor(backend, store, cat, token.snapshot)
        assertThat(page(store, cat, ScanPaging(null, token)).files).hasSize(2)
        val head = store.getCatalog(cat).headSnapshotId
        raiseFloor(backend, store, cat, head)
        assertThatThrownBy { page(store, cat, ScanPaging(null, token)) }
            .isInstanceOf(HoglakeException.Expired::class.java)
    }

    @Test
    fun `on PostgreSQL a page of many files keeps its inline split offsets within the byte target`() {
        // A page of 7 at a 168-byte target selects lists of at most 168 / (8 x 7) = 3 entries inline,
        // however long the configured inline length; each file is a page of its own at this target.
        val (store, cat) = fixture(Backend.POSTGRES, ScanPageLimits(pageTargetBytes = 168))
        append(store, cat, listOf("three"), splitOffsets = listOf(4L, 100L, 200L))
        append(store, cat, listOf("four"), splitOffsets = listOf(4L, 100L, 200L, 300L))
        val (paged, byId) = byIdReads { pages(store, cat, 7) }
        assertThat(byId).hasSize(1)
        assertThat(paged.flatMap { it.files }).isEqualTo(
            store.planScan(cat, "ns", "t", null, null, ScanService.ColumnStatsRequest(), splitOffsets = true),
        )
    }

    /**
     * [block]'s result, and the id arrays each statistics statement PostgreSQL
     * ran for it was bound to, in order: (sizes?, file ids, field ids), read
     * from the executed statement's rendering.
     */
    private fun <T> statsReads(block: () -> T): Pair<T, List<Triple<Boolean, List<Long>, List<Long>>>> {
        val reads = mutableListOf<Triple<Boolean, List<Long>, List<Long>>>()
        pg?.jdbi?.setSqlLogger(
            object : SqlLogger {
                override fun logAfterExecution(context: StatementContext) {
                    if ("FROM hog_file_column_stats s" !in context.renderedSql) return
                    val arrays =
                        Regex("""'\{([0-9",]*)\}'""").findAll(context.statement.toString()).map { m ->
                            m.groupValues[1].split(',').filter { it.isNotEmpty() }.map { it.trim('"').toLong() }
                        }.toList()
                    check(arrays.size == 2) { "expected file and field id arrays in ${context.statement}" }
                    // A sizes read selects the bounds' lengths and never the bounds themselves.
                    val lengthsOnly = context.renderedSql.replace(Regex("""octet_length\([^)]*\)"""), "")
                    val sizes =
                        "octet_length" in context.renderedSql &&
                            "lower_bound" !in lengthsOnly && "upper_bound" !in lengthsOnly && '*' !in lengthsOnly
                    reads += Triple(sizes, arrays[0], arrays[1])
                }
            },
        )
        return try {
            block() to reads
        } finally {
            pg?.jdbi?.setSqlLogger(SqlLogger.NOP_SQL_LOGGER)
        }
    }

    /** [block]'s result, and the read-back bound (`:limit`) of each page statement PostgreSQL ran for it. */
    private fun <T> readBacks(block: () -> T): Pair<T, List<Int>> {
        val limits = mutableListOf<Int>()
        pg?.jdbi?.setSqlLogger(
            object : SqlLogger {
                override fun logAfterExecution(context: StatementContext) {
                    if ("WITH win AS MATERIALIZED" !in context.renderedSql) return
                    val bound = Regex("""visible_rank <= \('?(\d+)'?""").find(context.statement.toString())
                    checkNotNull(bound) { "no read-back bound in ${context.statement}" }
                    limits += bound.groupValues[1].toInt()
                }
            },
        )
        return try {
            block() to limits
        } finally {
            pg?.jdbi?.setSqlLogger(SqlLogger.NOP_SQL_LOGGER)
        }
    }

    @Test
    fun `on PostgreSQL a page the byte target closes early reads back about the files it returns`() {
        // Eight files fill the byte target, and the page asks for 50: its statements read back
        // 2 files, then 4, then 8 (each twice the last), not 50; the last page ends in its second.
        val probe = fixture(Backend.POSTGRES)
        append(probe.first, probe.second, (1..30).map { "f%02d".format(it) }, stats = false)
        val each =
            probe.first.planScan(probe.second, "ns", "t").map { ScanPageBudget.estimate(it) }.distinct().single()
        val (store, cat) = fixture(Backend.POSTGRES, ScanPageLimits(pageTargetBytes = each * 8, readBackChunk = 2))
        append(store, cat, (1..30).map { "f%02d".format(it) }, stats = false)
        val perPage = mutableListOf<List<Int>>()
        val paged = mutableListOf<ScanPage>()
        var token: ScanPageToken? = null
        do {
            val (p, limits) =
                readBacks {
                    page(
                        store,
                        cat,
                        ScanPaging(50, token),
                        columnStats = null,
                        splitOffsets = false,
                    )
                }
            paged += p
            perPage += limits
            token = p.nextPageToken?.let(ScanPageToken::parse)
        } while (token != null)
        assertThat(paged.map { it.files.size }).containsExactly(8, 8, 8, 6)
        assertThat(paged.flatMap { it.files }).isEqualTo(store.planScan(cat, "ns", "t"))
        assertThat(perPage).containsExactly(listOf(2, 4, 8), listOf(2, 4, 8), listOf(2, 4, 8), listOf(2, 4))
    }

    @Test
    fun `on PostgreSQL a page reads the bounds of only the files it can hold`() {
        // Large valid string bounds close each page at five files of twelve, exactly
        // at the byte target; the statistics of a file past that are measured, never read.
        val (store, cat) = fixture(Backend.POSTGRES)
        store.createTable(cat, "ns", "s", listOf(ColumnDef("c1", ColType.STRING)))
        val bound = IcebergSingleValue.encodeString("b".repeat(32 * 1024))
        store.commit(
            cat,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ns",
                            "s",
                            (1..12).map {
                                FileRegistration(
                                    "s3://hoglake-it/$cat/s${"%02d".format(it)}.parquet",
                                    10,
                                    1_000_000,
                                    50,
                                    columnStats = listOf(ColumnStats(1, 1, 0, null, null, bound, bound)),
                                    // Read by id at this page size and charged from its length (80 KB, more
                                    // than the bounds), so a floor without that charge reads past the page.
                                    splitOffsets = (1..4_000L).map { o -> o * 100 },
                                )
                            },
                        ),
                    ),
            ),
        )
        val unpaged = store.planScan(cat, "ns", "s", null, null, ScanService.ColumnStatsRequest(), true)
        val each = unpaged.map { ScanPageBudget.estimate(it) }.distinct().single()
        val target = each * 5
        val (paged, reads) =
            statsReads {
                pages(
                    PostgresCatalogStore(
                        CatalogService(pg!!.jdbi),
                        CommitService(pg!!.jdbi),
                        ScanService(pg!!.jdbi, ScanPageLimits(pageTargetBytes = target)),
                    ),
                    cat,
                    null,
                    table = "s",
                )
            }
        assertThat(paged.map { it.files.size }).containsExactly(5, 5, 2)
        assertThat(paged.flatMap { it.files }).isEqualTo(unpaged)
        // per page: the read-back files measured, then only the page's own read
        val read = reads.filter { !it.first }.map { it.second }
        assertThat(read).isEqualTo(paged.map { p -> p.files.map { it.dataFile.dataFileId } })
        assertThat(reads.filter { it.first }.map { it.second.size }).containsExactly(12, 7, 2)
        // Statements reading back 2, then 4 files: a later statement measures against what the
        // page already holds, so each file's bounds are still read once, and only for its page,
        // including when the page is full before the later statement's first file (2 per page).
        for ((perPage, sizes) in listOf(5 to listOf(5, 5, 2), 2 to List(6) { 2 })) {
            val (chunked, chunkedReads) =
                statsReads {
                    pages(
                        store(Backend.POSTGRES, ScanPageLimits(pageTargetBytes = each * perPage, readBackChunk = 2)),
                        cat,
                        null,
                        table = "s",
                    )
                }
            assertThat(chunked.map { it.files.size }).describedAs("$perPage per page").isEqualTo(sizes)
            assertThat(chunked.flatMap { it.files }).describedAs("$perPage per page").isEqualTo(unpaged)
            assertThat(chunkedReads.filter { !it.first }.flatMap { it.second })
                .describedAs("$perPage per page")
                .isEqualTo(unpaged.map { it.dataFile.dataFileId })
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `a page continues past a full window while its allowance lasts, and ends only below zero`(backend: Backend) {
        // Eight rows ended before the pin, then six visible. With an allowance of 10, a page of 5
        // on PostgreSQL passes a statement holding fewer files than it wants and continues (2 + 2,
        // then 4 + 2 keys); Hoglite's one window holds all 14 keys. The allowance left is 2.
        val (store, cat) = fixture(backend, ScanPageLimits(skipAllowance = 10, readBackChunk = 2))
        append(store, cat, (1..8).map { "a$it" }, stats = false)
        store.truncateTable(cat, "ns", "t", store.getTable(cat, "ns", "t").tableUuid, author = "test", message = "end")
        append(store, cat, (1..6).map { "b$it" }, stats = false)
        val sparse = pages(store, cat, 5, columnStats = null)
        assertThat(sparse.map { it.files.size }).containsExactly(5, 1)
        assertThat(sparse.flatMap { it.files }).isEqualTo(store.planScan(cat, "ns", "t"))
        // No allowance at all: a table the snapshot sees whole still fills each page, across
        // PostgreSQL's chunks of 2 and 3 and Hoglite's 6-key windows; reaching 0 ends nothing.
        val (whole, wholeCat) = fixture(backend, ScanPageLimits(skipAllowance = 0, readBackChunk = 2))
        append(whole, wholeCat, (1..12).map { "f$it" }, stats = false)
        val dense = pages(whole, wholeCat, 5, columnStats = null)
        assertThat(dense.map { it.files.size }).containsExactly(5, 5, 2)
        assertThat(dense.flatMap { it.files }).isEqualTo(whole.planScan(wholeCat, "ns", "t"))
        if (backend == Backend.HOGLITE) {
            // A Hoglite window looks past the rows it wants by at most 256 keys of the allowance:
            // 265 rows ended before the pin, then six visible, an allowance of 262. The first
            // window, 6 + 256 keys, all ended, leaves exactly 0, so the page goes on: 6 keys,
            // 3 ended and 3 files, and the allowance is below zero. The next page finds the rest.
            val (deep, deepCat) = fixture(backend, ScanPageLimits(skipAllowance = 262))
            append(deep, deepCat, (1..265).map { "a%03d".format(it) }, stats = false)
            deep.truncateTable(
                deepCat,
                "ns",
                "t",
                deep.getTable(deepCat, "ns", "t").tableUuid,
                author = "test",
                message = "end",
            )
            append(deep, deepCat, (1..6).map { "b$it" }, stats = false)
            val crossed = pages(deep, deepCat, 5, columnStats = null)
            assertThat(crossed.map { it.files.size }).containsExactly(3, 3)
            assertThat(crossed.flatMap { it.files }).isEqualTo(deep.planScan(deepCat, "ns", "t"))
        }
    }

    @Test
    fun `on Hoglite a page's window statement walks files_scan from the key`() {
        // The statement enters the keyset on the index and reads no other row of the
        // table; the window of `examine` keys is the most it can examine.
        val (store, cat) = fixture(Backend.HOGLITE)
        append(store, cat, (1..20).map { "f$it" })
        val hoglite = store as HogliteCatalogStore
        val t = store.getTable(cat, "ns", "t")
        val at = store.getCatalog(cat).headSnapshotId
        hoglite.catalogOperation(cat) {
            for (stats in listOf(null, ScanService.ColumnStatsRequest(), ScanService.ColumnStatsRequest(setOf(1)))) {
                val reader = HogliteScanReader(hoglite, cat, t.tableId, at, stats, splitOffsets = true)
                val wanted = stats?.fieldIds?.let { arrayOf<Any?>(hoglite.json.writeValueAsString(it)) } ?: emptyArray()
                val args = arrayOf(*wanted, at, at, t.tableId, -1L, -1L, 8L, 4, at, at, at, at)
                val plan = hoglite.queryCatalog(cat, "EXPLAIN QUERY PLAN ${reader.windowSql()}", *args)
                val text = plan.rows.joinToString { it.last().asString() }
                assertThat(text)
                    .describedAs("stats %s: %s", stats, text)
                    .containsPattern(
                        """SEARCH f USING (COVERING )?INDEX files_scan \(table_id=\? AND row_id_start>\?\)""",
                    )
                    .doesNotContain("SCAN f")
                // and it answers: four files of the eight keys after the start, at positions 1..4,
                // with the window's eighth key; the table's 20 keys when it ends inside the window;
                // no file and no last key past the table's end
                val all = store.planScan(cat, "ns", "t", at).map { it.dataFile }
                val first = reader.window(-1L, -1L, 4, 8L)
                assertThat(first.rows.map { it.pos }).containsExactly(1L, 2L, 3L, 4L)
                assertThat(first.rows.map { it.fileId }).isEqualTo(all.take(4).map { it.dataFileId })
                assertThat(first.examined to (first.lastRow to first.lastId))
                    .isEqualTo(8L to (all[7].rowIdStart to all[7].dataFileId))
                assertThat(reader.window(-1L, -1L, 4, 30L).examined).isEqualTo(20L)
                val past = reader.window(all.last().rowIdStart, all.last().dataFileId, 4, 8L)
                assertThat(past.rows).isEmpty()
                assertThat(listOf(past.examined, past.lastRow, past.lastId)).containsExactly(0L, null, null)
            }
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(Backend::class)
    fun `a page counts the rows it passes across its statements`(backend: Backend) {
        // Three files ended before the pin ahead of 258 visible ones, and 50 appended after it:
        // a page of 300 is two Hoglite statements, and the allowance of 3 the first spends on the
        // ended files is not the second's. The page ends after the window of its last statement.
        fun passed(
            limits: ScanPageLimits,
            sizes: List<Int>,
        ): Int {
            val (store, cat) = fixture(backend, limits)
            append(store, cat, (1..3).map { "a$it" }, stats = false)
            store.truncateTable(
                cat,
                "ns",
                "t",
                store.getTable(cat, "ns", "t").tableUuid,
                author = "test",
                message = "end",
            )
            append(store, cat, (1..258).map { "b%03d".format(it) }, stats = false)
            val pinned = store.getCatalog(cat).headSnapshotId
            append(store, cat, (1..50).map { "n%02d".format(it) }, stats = false)
            val later = store.planScan(cat, "ns", "t").filter { "/n" in it.dataFile.path }
            assertThat(later).hasSize(50)
            val paged = pages(store, cat, 300, snapshot = pinned, columnStats = null)
            assertThat(paged.flatMap { it.files }).isEqualTo(store.planScan(cat, "ns", "t", pinned))
            assertThat(paged.map { it.files.size }).isEqualTo(sizes)
            // later files passed by the first page
            val token = ScanPageToken.parse(paged.first().nextPageToken!!)
            return later.count { f ->
                val r = f.dataFile.rowIdStart
                r < token.afterRow || (r == token.afterRow && f.dataFile.dataFileId <= token.afterId)
            }
        }
        // PostgreSQL: one window of 300 + 3 keys after the start; Hoglite: 255 files, then a
        // window of the 46 rows it still wants (45 and a look-ahead) with nothing left to skip
        assertThat(
            passed(ScanPageLimits(skipAllowance = 3), listOf(258, 0)),
        ).isEqualTo(if (backend == Backend.POSTGRES) 42 else 43)
        if (backend == Backend.POSTGRES) {
            // Chunks of 2: the first statement spends the allowance (2 + 2 keys), the next ones
            // read 4, 8, ... 128 files, and the last 5 files and the 42 later rows that fill
            // its window of 47; the allowance is then below zero. Each later page examines 2 + 2
            // of the 8 later rows left, and the last finds the end.
            val chunked = ScanPageLimits(skipAllowance = 3, readBackChunk = 2)
            assertThat(passed(chunked, listOf(258, 0, 0, 0))).isEqualTo(42)
        }
    }

    @Test
    fun `on PostgreSQL a page reads statistics of visible leaf columns only`() {
        val (store, cat) = fixture(Backend.POSTGRES)
        append(store, cat, (1..3).map { "f$it" })
        AlterService(pg!!.jdbi).alterTable(cat, "ns", "t", listOf(AlterOp.DropColumn("c3")))
        val (paged, reads) = statsReads { pages(store, cat, null) }
        assertThat(paged.flatMap { it.files }).isEqualTo(
            store.planScan(cat, "ns", "t", null, null, ScanService.ColumnStatsRequest(), splitOffsets = true),
        )
        assertThat(paged.single().files).allSatisfy { f ->
            assertThat(f.dataFile.columnStats!!.map { it.fieldId }).containsExactly(1L, 2L)
        }
        // both statements, unnarrowed: the visible leaves, never the dropped column's stored rows
        assertThat(reads).hasSize(2)
        assertThat(reads).allSatisfy { assertThat(it.third).containsExactlyInAnyOrder(1L, 2L) }
        // narrowed to a dropped and a visible column: the visible one alone
        val (narrowedPages, narrowed) =
            statsReads { pages(store, cat, null, columnStats = ScanService.ColumnStatsRequest(setOf(1, 3))) }
        assertThat(narrowed).hasSize(2).allSatisfy { assertThat(it.third).containsExactly(1L) }
        assertThat(narrowedPages.single().files).hasSize(3).allSatisfy { f ->
            assertThat(f.dataFile.columnStats!!.map { it.fieldId }).containsExactly(1L)
        }
        // narrowed to the dropped column alone: no statistics statement
        val (onlyDropped, none) =
            statsReads { pages(store, cat, null, columnStats = ScanService.ColumnStatsRequest(setOf(3))) }
        assertThat(none).isEmpty()
        assertThat(onlyDropped.single().files).allSatisfy { assertThat(it.dataFile.columnStats).isEmpty() }
    }

    @Test
    fun `on PostgreSQL the floor read after the page catches an expiry that raced it`() {
        val (store, cat) = fixture(Backend.POSTGRES)
        append(store, cat, (1..4).map { "f$it" })
        val token = ScanPageToken.parse(page(store, cat, ScanPaging(2, null)).nextPageToken!!)
        append(store, cat, listOf("later"))
        val head = store.getCatalog(cat).headSnapshotId
        val db = pg!!
        var raised = false
        db.jdbi.setSqlLogger(
            object : SqlLogger {
                override fun logAfterExecution(context: StatementContext) {
                    // after the page statement, before the floor probe
                    if (!raised && "WITH win AS MATERIALIZED" in context.renderedSql) {
                        raised = true
                        raiseFloor(Backend.POSTGRES, store, cat, head)
                    }
                }
            },
        )
        try {
            assertThatThrownBy { page(store, cat, ScanPaging(null, token)) }
                .isInstanceOf(HoglakeException.Expired::class.java)
                .hasMessageContaining("plan again")
            assertThat(raised).isTrue()
        } finally {
            db.jdbi.setSqlLogger(SqlLogger.NOP_SQL_LOGGER)
        }
    }

    private fun raiseFloor(
        backend: Backend,
        store: CatalogStore,
        cat: String,
        floor: Long,
    ) {
        if (backend == Backend.POSTGRES) {
            pg!!.jdbi.useHandle<Exception> {
                it.createUpdate("UPDATE hog_catalog SET earliest_snapshot_id = :f WHERE name = :c")
                    .bind("f", floor)
                    .bind("c", cat)
                    .execute()
            }
        } else {
            val hg = store as HogliteCatalogStore
            hg.catalogOperation(cat) {
                hg.runTx(
                    cat,
                    HogliteCatalogStore.freshTxid("floor"),
                    null,
                    HogliteTx().apply { add("UPDATE meta SET earliest_snapshot_id = ? WHERE id = 1", floor) },
                )
            }
        }
    }
}
