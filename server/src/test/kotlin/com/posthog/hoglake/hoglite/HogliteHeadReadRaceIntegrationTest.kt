package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.service.PartitionListingService
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * Head reads of the hoglite adapter while commits land, against the live
 * engine (#537).
 *
 * `table_totals` and the head (`meta.next_snapshot`) are the only state
 * that no begin/end snapshot pins: both are exact at head only. A head
 * `getTable`/`listTables` that reads the head in one engine snapshot and
 * `table_totals` in a later one sees totals of a snapshot it does not
 * return. The aggregate over `files` that repairs this is O(files of a
 * table) per table and crosses the engine's 5 s query timeout on a large
 * table, at a race that ~1.7 commits/s makes common.
 *
 * Each test lands a commit through [HogliteInterposer] just before the
 * operation's `table_totals` read reaches the engine. The read must then
 * still come from one snapshot with the head it returns, with no
 * aggregate over `files`.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteHeadReadRaceIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine
    private lateinit var proxy: HogliteInterposer

    /** Straight to the engine: the hooks commit through it, and the pinned references read through it. */
    private val store get() = engine.store

    /** Through the interposer. */
    private val pstore get() = proxy.store

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
        proxy = HogliteInterposer(engine.url())
    }

    @AfterAll
    fun stop() {
        if (::proxy.isInitialized) proxy.close()
        if (::engine.isInitialized) engine.close()
    }

    // ---- helpers ------------------------------------------------------

    private fun setup(vararg tables: String): Pair<String, List<TableInfo>> {
        val c = HogliteConformanceEngine.uniqueName("headread")
        store.createCatalog(c, "s3://hoglake-it/$c", null, null)
        store.createNamespace(c, "ns", null, null)
        return c to tables.map { store.createTable(c, "ns", it, listOf(ColumnDef("id", ColType.LONG)), null, null) }
    }

    private fun append(
        c: String,
        table: String,
        path: String,
        rows: Long,
    ) = store.commit(
        c,
        CommitRequest(
            idempotencyKey = UUID.randomUUID(),
            appends =
                listOf(
                    TableAppend(
                        "ns",
                        table,
                        listOf(FileRegistration("s3://hoglake-it/$c/data/$path", rows, rows * 10, 50)),
                    ),
                ),
        ),
        null,
    )

    /** Before the first read whose body names `table_totals`, run [action]. */
    private fun beforeTotalsRead(action: () -> Unit) =
        proxy.hook({ m, _, b -> m == "POST" && "table_totals" in b }, action)

    /**
     * The request bodies since [from] that aggregate the manifest per
     * table: the pinned getTable's and the pinned listing's
     * `SUM(r.record_count)`, and the alter receipt's `FROM files WHERE
     * table_id = ?`.
     */
    private fun aggregateReads(from: Int) =
        proxy.requests.drop(from).filter { "FROM files WHERE table_id = ?" in it || "SUM(r.record_count)" in it }

    private fun TableInfo.totals() = listOf(recordCount, fileCount, fileSizeBytes)

    // ---- getTable -----------------------------------------------------

    @Test
    fun `a commit before the head totals read never forces the getTable aggregate`() {
        val (c, _) = setup("t")
        append(c, "t", "a.parquet", 10)
        var landed = -1L
        val hook = beforeTotalsRead { landed = append(c, "t", "b.parquet", 7).snapshotId }
        val from = proxy.requests.size

        val info = pstore.getTable(c, "ns", "t", null, null, totals = true)

        assertThat(hook.fired).isTrue()
        assertThat(landed).isPositive()
        // The totals read came from the snapshot the head was read in, so
        // nothing had to re-derive them from the files.
        assertThat(aggregateReads(from)).isEmpty()
        val pinned = store.getTable(c, "ns", "t", info.readSnapshotId, null, totals = true)
        assertThat(info.totals()).isEqualTo(pinned.totals())
    }

    // ---- listTables ---------------------------------------------------

    @Test
    fun `a truncate before the head listing never forces the listTables aggregate`() {
        val (c, tables) = setup("a", "b")
        append(c, "a", "a.parquet", 10)
        append(c, "b", "b.parquet", 20)
        val before = store.getCatalog(c).headSnapshotId
        var landed = -1L
        val hook =
            beforeTotalsRead {
                landed = store.truncateTable(c, "ns", "a", tables[0].tableUuid, "test", "race").snapshotId
            }
        val from = proxy.requests.size

        val listing = pstore.listTables(c, "ns", null, null)

        assertThat(hook.fired).isTrue()
        assertThat(landed).isGreaterThan(before)
        assertThat(aggregateReads(from)).isEmpty()
        // A listing returns no snapshot id, so it must equal the pinned
        // listing at one of the two heads: never a mix of both.
        assertThat(listing).isIn(store.listTables(c, "ns", before, null), store.listTables(c, "ns", landed, null))
    }

    // ---- paged head listings (#686) -----------------------------------

    /**
     * [count] namespaces `n0001`.. and [count] tables `a0001`.. in `ns`,
     * written as rows: more than a listing page of each, fast.
     */
    private fun fillers(
        c: String,
        count: Int,
    ) {
        val ns = store.getNamespace(c, "ns")
        val head = store.getCatalog(c).headSnapshotId
        val n = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < ?) "
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("listing-fixture"),
                null,
                HogliteTx().apply {
                    add(
                        n + "INSERT INTO namespaces(id, name, created_snapshot) " +
                            "SELECT 1000000 + i, printf('n%04d', i), ? FROM n",
                        count,
                        head,
                    )
                    add(
                        n + "INSERT INTO tables(id, namespace_id, namespace, name, table_uuid, created_snapshot) " +
                            "SELECT 1000000 + i, ?, 'ns', printf('a%04d', i), " +
                            "printf('00000000-0000-4000-8000-%012d', i), ? FROM n",
                        count,
                        ns.namespaceId,
                        head,
                    )
                    add(
                        n + "INSERT INTO table_versions(table_id, namespace_id, namespace, name, begin_snapshot) " +
                            "SELECT 1000000 + i, ?, 'ns', printf('a%04d', i), ? FROM n",
                        count,
                        ns.namespaceId,
                        head,
                    )
                },
            )
        }
    }

    @Test
    fun `commits between head listing pages never mix two heads`() {
        val (c, tables) = setup("z1", "z2", "z4", "z5")
        fillers(c, HogliteCatalogStore.LISTING_PAGE_SIZE + 200)
        append(c, "z1", "a.parquet", 10)
        append(c, "z2", "b.parquet", 20)
        val before = store.getCatalog(c).headSnapshotId
        // The z tables are on the second page: an append, a truncate, a
        // create, a drop, and a file that begins and ends (z5) land
        // between the pages.
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && LATER_TABLE_PAGE in b }) {
                append(c, "z1", "c.parquet", 7)
                store.truncateTable(c, "ns", "z2", tables[1].tableUuid, "test", "race")
                store.createTable(c, "ns", "z3", listOf(ColumnDef("id", ColType.LONG)), null, null)
                store.dropTable(c, "ns", "z4", tables[2].tableUuid, "test", "race")
                append(c, "z5", "d.parquet", 6)
                store.truncateTable(c, "ns", "z5", tables[3].tableUuid, "test", "race")
            }

        val listing = pstore.listTables(c, "ns", null, null)

        assertThat(hook.fired).isTrue()
        assertThat(store.getCatalog(c).headSnapshotId).isGreaterThan(before)
        assertThat(listing).isEqualTo(store.listTables(c, "ns", before, null))
        assertThat(listing.filter { it.name.startsWith("z") }.map { listOf(it.name, it.recordCount, it.fileCount) })
            .containsExactly(
                listOf("z1", 10L, 1L),
                listOf("z2", 20L, 1L),
                listOf("z4", 0L, 0L),
                listOf("z5", 0L, 0L),
            )
    }

    @Test
    fun `a later head listing page reads only its own tables' files ended since the first page`() {
        val (c, _) = setup("z1")
        fillers(c, HogliteCatalogStore.TABLE_PAGE_SIZE + 200)
        append(c, "z1", "a.parquet", 10)
        val from = proxy.requests.size

        pstore.listTables(c, "ns", null, null)

        // A seek per table of the page: a truncate of another table never
        // reaches this page, and files_table's begin_snapshot range (every
        // file the table had) is never walked.
        val plan = plans(c, from, LATER_TABLE_PAGE).single()
        assertThat(plan).anyMatch {
            it.startsWith("SEARCH f USING INDEX files_table_ended (table_id=? AND end_snapshot>?)")
        }
        assertThat(plan).noneMatch { "files_ended" in it || it.startsWith("SCAN f") }
    }

    @Test
    fun `a namespace created or dropped between head listing pages is listed as at the first page`() {
        val (c, _) = setup()
        fillers(c, HogliteCatalogStore.LISTING_PAGE_SIZE + 200)
        val before = store.getCatalog(c).headSnapshotId
        // n0005 is on the first page and n1100 on the second, so one is
        // dropped after its page and one before.
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && LIVE_NAMESPACE_PAGE in b && "AND name > ?" in b }) {
                store.createNamespace(c, "zz", null, null)
                store.dropNamespace(c, "n0005", null, "test", "race")
                store.dropNamespace(c, "n1100", null, "test", "race")
            }

        val listing = pstore.listNamespaces(c, null, null)

        assertThat(hook.fired).isTrue()
        assertThat(listing).isEqualTo(store.listNamespaces(c, before, null))
        assertThat(listing.map { it.name }).containsOnlyOnce("n0005", "n1100").doesNotContain("zz")
    }

    @Test
    fun `a pinned namespace listing walks the drops since its snapshot in drop order`() {
        val (c, _) = setup()
        fillers(c, HogliteCatalogStore.LISTING_PAGE_SIZE + 200)
        val at = store.getCatalog(c).headSnapshotId
        // n0002.. dropped at one snapshot and n0001 at a later one, so the
        // walk's drop order is not name order.
        store.createNamespace(c, "zz", null, null)
        val later = store.getCatalog(c).headSnapshotId
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add("UPDATE namespaces SET dropped_snapshot = ? WHERE id > 1000001", later)
                },
            )
        }
        store.dropNamespace(c, "n0001", null, "test", "drop")
        val from = proxy.requests.size

        val listing = pstore.listNamespaces(c, at, null)

        assertThat(listing.map { it.name })
            .hasSize(HogliteCatalogStore.LISTING_PAGE_SIZE + 201)
            .contains("ns", "n0001", "n1200")
            .doesNotContain("zz")
            .isSorted()
        val pages = plans(c, from, DROPPED_NAMESPACE_PAGE)
        assertThat(pages).hasSize(2).allSatisfy { plan ->
            assertThat(plan).anyMatch { "namespaces USING INDEX namespaces_dropped" in it }
            assertThat(plan).noneMatch { it.startsWith("SCAN") || "TEMP B-TREE" in it }
        }
        assertThat(pages[1]).anyMatch { "((dropped_snapshot,name)>(?,?))" in it }
    }

    @Test
    fun `a table renamed between consumer listing pages is listed once`() {
        val (c, tables) = setup("a", "b", "c", "zz")
        for (t in tables) store.commitOffset(c, "reader", t.tableUuid, t.readSnapshotId)
        val from = proxy.requests.size
        // Pages of two: zz, renamed after the first page to sort before
        // it, is still read once.
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && "FROM offsets o LEFT JOIN" in b && ") > (?" in b }) {
                store.alters.alterTable(c, "ns", "zz", listOf(AlterOp.RenameTable("aa")))
            }
        pstore.offsetPageSize = 2

        val listing =
            try {
                pstore.listConsumers(c)
            } finally {
                pstore.offsetPageSize = HogliteCatalogStore.LISTING_PAGE_SIZE
            }

        assertThat(hook.fired).isTrue()
        assertThat(listing.map { it.tableUuid }).containsExactlyInAnyOrderElementsOf(tables.map { it.tableUuid })
        assertThat(listing.map { it.tableName }).isSorted()
        // Each page walks the primary key, with no sort of the consumer's offsets.
        val pagePlans = plans(c, from, "FROM offsets o LEFT JOIN")
        assertThat(pagePlans).hasSize(3).allSatisfy { plan ->
            assertThat(plan).noneMatch { "TEMP B-TREE" in it }
        }
        // Pages after the first seek on the primary key, not a scan from its start.
        assertThat(pagePlans.drop(1)).allSatisfy { plan ->
            assertThat(plan).anyMatch { "(consumer_id,table_uuid)>(?,?)" in it }
        }
    }

    /** The plans of the requests since [from] whose body has [marker], each run through EXPLAIN QUERY PLAN. */
    private fun plans(
        c: String,
        from: Int,
        marker: String,
    ): List<List<String>> =
        proxy.requests.drop(from).filter { marker in it }.map { body ->
            val read = store.json.readTree(body)
            store.catalogOperation(c) {
                store.queryCatalog(
                    c,
                    "EXPLAIN QUERY PLAN ${read["sql"].asText()}",
                    *read["args"].map { store.json.convertValue(it, Any::class.java) }.toTypedArray(),
                ).rows.map { it.last().asString() }
            }
        }

    @Test
    fun `a head namespace listing walks namespaces_live`() {
        val (c, _) = setup()
        fillers(c, HogliteCatalogStore.LISTING_PAGE_SIZE + 200)
        val from = proxy.requests.size

        pstore.listNamespaces(c, null, null)

        val pages = plans(c, from, LIVE_NAMESPACE_PAGE)
        assertThat(pages).hasSize(2).allSatisfy { plan ->
            assertThat(plan).anyMatch { "namespaces USING INDEX namespaces_live" in it }
            assertThat(plan).noneMatch { "TEMP B-TREE" in it }
        }
        assertThat(pages[1]).anyMatch { "(name>?)" in it }
    }

    @Test
    fun `a head listing reads again from the new head when expiry passes the first page's head`() {
        val (c, _) = setup("z1")
        fillers(c, HogliteCatalogStore.LISTING_PAGE_SIZE + 200)
        append(c, "z1", "a.parquet", 10)

        // A commit, then an expiry sweep whose floor passes the first
        // page's head, between that page and the next.
        fun expireTo(path: String): Long {
            append(c, "z1", path, 7)
            val head = store.getCatalog(c).headSnapshotId
            store.catalogOperation(c) {
                store.runTx(
                    c,
                    HogliteCatalogStore.freshTxid("test"),
                    null,
                    HogliteTx().apply { add("UPDATE meta SET earliest_snapshot_id = ? WHERE id = 1", head) },
                )
            }
            return head
        }
        var tablesHead = 0L
        val tables =
            proxy.hook({ m, _, b -> m == "POST" && LATER_TABLE_PAGE in b }) {
                tablesHead = expireTo("b.parquet")
            }

        val listing = pstore.listTables(c, "ns", null, null)

        assertThat(tables.fired).isTrue()
        assertThat(listing).isEqualTo(store.listTables(c, "ns", tablesHead, null))
        assertThat(listing.single { it.name == "z1" }.recordCount).isEqualTo(17L)

        var namespacesHead = 0L
        val namespaces =
            proxy.hook({ m, _, b -> m == "POST" && LIVE_NAMESPACE_PAGE in b && "AND name > ?" in b }) {
                namespacesHead = expireTo("c.parquet")
                store.createNamespace(c, "zz", null, null)
            }

        val names = pstore.listNamespaces(c, null, null)

        assertThat(namespaces.fired).isTrue()
        assertThat(names).isEqualTo(store.listNamespaces(c, namespacesHead + 1, null))
        assertThat(names.map { it.name }).contains("zz")
    }

    @Test
    fun `pinned totals ranges seek inside a snapshot's files`() {
        val (c, tables) = setup("z1")
        val at = store.getCatalog(c).headSnapshotId
        // 2,500 files in one snapshot: ranges of 1,000 end inside it.
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2500) " +
                            "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                            "row_id_start, stats_state, path) SELECT 1000000 + i, ?, ?, 1, 10, i, 'pending', " +
                            "'s3://hoglake-it/$c/f' || i FROM n",
                        tables[0].tableId,
                        at,
                    )
                },
            )
        }
        val from = proxy.requests.size
        pstore.totalsRangeSize = 1000

        val info =
            try {
                pstore.getTable(c, "ns", "z1", at)
            } finally {
                pstore.totalsRangeSize = HogliteCatalogStore.TOTALS_RANGE_SIZE
            }

        assertThat(listOf(info.recordCount, info.fileCount, info.fileSizeBytes)).containsExactly(2500L, 2500L, 25000L)
        // Each range-end read and each sum: rowid seeks inside the
        // snapshot's files, no scan, no sort of the files.
        val reads = plans(c, from, "FROM files f").flatten()
        assertThat(reads).anyMatch { "begin_snapshot=? AND rowid>?" in it }
        assertThat(reads).anyMatch { "begin_snapshot=? AND rowid>? AND rowid<?" in it }
        assertThat(reads).noneMatch { it.startsWith("SCAN f") || "TEMP B-TREE FOR ORDER BY" in it }
    }

    @Test
    fun `storage usage reads ranges of rows, not of ids`() {
        val (c, tables) = setup("z1")
        val at = store.getCatalog(c).headSnapshotId
        // 2,500 files and 1,200 DVs, their ids 100 apart: the id space a
        // long life of expiry leaves, mostly empty.
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2500) " +
                            "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                            "row_id_start, stats_state, path) SELECT 100 * i, ?, ?, 1, 10, i, 'pending', " +
                            "'s3://hoglake-it/$c/f' || i FROM n",
                        tables[0].tableId,
                        at,
                    )
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 1200) " +
                            "INSERT INTO dvs(rowid, delete_file_id, data_file_id, table_id, path, delete_count, " +
                            "file_size_bytes, begin_snapshot, epoch) SELECT 100 * i, i, 100 * i, ?, " +
                            "'s3://hoglake-it/$c/dv' || i, 1, 3, ?, 1 FROM n",
                        tables[0].tableId,
                        at,
                    )
                    // 3,000 removals: every third drained, the rest split
                    // between the staging queue (i odd) and the other.
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 3000) " +
                            "INSERT INTO removals(path, file_kind, reason, queued_snapshot, queued_at, " +
                            "drained_at, drained_outcome) SELECT 's3://hoglake-it/$c/r' || i, 'data', " +
                            "CASE WHEN i % 2 = 1 THEN 'compaction_staging' ELSE 'snapshot_expiry' END, 0, ?, " +
                            "CASE WHEN i % 3 = 0 THEN ? END, CASE WHEN i % 3 = 0 THEN 'deleted' END FROM n",
                        HogliteSchema.now(),
                        HogliteSchema.now(),
                    )
                },
            )
        }
        val from = proxy.requests.size
        pstore.storageRangeSize = 1000

        val usage =
            try {
                pstore.storageUsage(c)
            } finally {
                pstore.storageRangeSize = HogliteCatalogStore.STORAGE_RANGE_SIZE
            }

        assertThat(usage.trackedBytes).isEqualTo(2500L * 10 + 1200L * 3)
        // 1,000 staging and 1,000 other removals undrained, read beside
        // the files and DVs: 1,000 of each queue in the first range.
        assertThat(usage.pendingDeleteFiles).isEqualTo(2000L)
        // 1,000, 1,000 and 500 files, with 1,000 and 200 DVs beside the
        // first two: three statements, where ranges of ids are 250.
        assertThat(proxy.requests.drop(from).count { "FROM dvs WHERE delete_file_id > ?" in it }).isEqualTo(3)
        val reads = plans(c, from, "FROM dvs WHERE delete_file_id > ?").flatten()
        assertThat(reads)
            .anyMatch { "dvs USING COVERING INDEX dvs_delete_file" in it || "dvs USING INDEX dvs_delete_file" in it }
            .anyMatch { "SEARCH removals USING INDEX removals_staging_queue (id>?)" in it }
            .anyMatch { "SEARCH removals USING INDEX removals_bulk_queue (id>?)" in it }
            .noneMatch { "TEMP B-TREE" in it || it.startsWith("SCAN removals") }
    }

    @Test
    fun `storage usage counts a DV whose row reuses a rowid a range already read`() {
        val (c, tables) = setup("z1")
        val at = store.getCatalog(c).headSnapshotId
        // 1,500 files with a DV each, rowids 1.. in delete_file_id order.
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 1500) " +
                            "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                            "row_id_start, stats_state, path) SELECT 1000000 + i, ?, ?, 1, 10, i, 'pending', " +
                            "'s3://hoglake-it/$c/f' || i FROM n",
                        tables[0].tableId,
                        at,
                    )
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 1500) " +
                            "INSERT INTO dvs(rowid, delete_file_id, data_file_id, table_id, path, delete_count, " +
                            "file_size_bytes, begin_snapshot, epoch) SELECT i, 2000000 + i, 1000000 + i, ?, " +
                            "'s3://hoglake-it/$c/dv' || i, 1, 3, ?, 1 FROM n",
                        tables[0].tableId,
                        at,
                    )
                },
            )
        }
        // Between the first range and the second, the DVs from rowid 501
        // go (as expiry deletes them) and a commit adds one: SQLite gives
        // it rowid 501, inside the first range, and delete_file_id
        // 3000000, past it.
        var ranges = 0
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && "file_size_bytes AS b FROM dvs" in b && ++ranges == 2 }) {
                store.catalogOperation(c) {
                    store.runTx(
                        c,
                        HogliteCatalogStore.freshTxid("test"),
                        null,
                        HogliteTx().apply {
                            add("DELETE FROM dvs WHERE rowid > 500")
                            add(
                                "INSERT INTO dvs(delete_file_id, data_file_id, table_id, path, delete_count, " +
                                    "file_size_bytes, begin_snapshot, epoch) VALUES (3000000, 1001500, ?, " +
                                    "'s3://hoglake-it/$c/dv-new', 1, 7, ?, 1)",
                                tables[0].tableId,
                                at,
                            )
                        },
                    )
                }
            }
        pstore.storageRangeSize = 1000

        val usage =
            try {
                pstore.storageUsage(c)
            } finally {
                pstore.storageRangeSize = HogliteCatalogStore.STORAGE_RANGE_SIZE
            }

        assertThat(hook.fired).isTrue()
        val reused =
            store.catalogOperation(c) {
                store.queryCatalog(c, "SELECT rowid FROM dvs WHERE delete_file_id = 3000000").firstRow()!![0].asLong()
            }
        assertThat(reused).isEqualTo(501L)
        // Every file, the first range's 1,000 DVs, and the new one.
        assertThat(usage.trackedBytes).isEqualTo(1500L * 10 + 1000L * 3 + 7)
    }

    /**
     * Table [name] in `ns`, partitioned by identity on `a` and `b`, with
     * [count] files written as rows at its spec's snapshot, file i's
     * values [values] (SQL over `i`).
     */
    private fun partitioned(
        c: String,
        name: String,
        count: Int,
        values: String,
    ): TableInfo {
        store.createTable(c, "ns", name, listOf(ColumnDef("a", ColType.LONG), ColumnDef("b", ColType.LONG)))
        val spec = listOf(PartitionFieldDef(1, Transform.IDENTITY), PartitionFieldDef(2, Transform.IDENTITY))
        val table = store.alters.alterTable(c, "ns", name, listOf(AlterOp.SetPartitionSpec(spec)))
        store.catalogOperation(c) {
            for (from in 1..count step 5000) {
                store.runTx(
                    c,
                    HogliteCatalogStore.freshTxid("test"),
                    null,
                    HogliteTx().apply {
                        add(
                            "WITH RECURSIVE n(i) AS (VALUES(?) UNION ALL SELECT i+1 FROM n WHERE i < ?) " +
                                "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                                "row_id_start, stats_state, path, spec_id, partition_values_json) " +
                                "SELECT 1000000 * ? + i, ?, ?, 1, 10, i, 'pending', " +
                                "'s3://hoglake-it/$c/$name/f' || i, ?, $values FROM n",
                            from,
                            minOf(from + 4999, count),
                            table.tableId,
                            table.tableId,
                            table.readSnapshotId,
                            table.partitionSpec!!.specId,
                        )
                    },
                )
            }
        }
        return table
    }

    /** The single statement partitionValues replaced, per field: the values in order, one past the cap. */
    private fun valuesOracle(
        c: String,
        table: TableInfo,
    ): List<List<String?>> =
        store.catalogOperation(c) {
            (0..1).map { key ->
                store.queryCatalog(
                    c,
                    "SELECT pv.value, COUNT(*) AS n FROM files f, json_each(f.partition_values_json) pv " +
                        "WHERE f.table_id = ? AND f.end_snapshot IS NULL AND pv.key = ? " +
                        "GROUP BY pv.value ORDER BY n DESC, pv.value LIMIT ?",
                    table.tableId,
                    key,
                    PartitionValues.PARTITION_VALUES_CAP + 1,
                ).rows.map { it[0] as String? }
            }
        }

    @Test
    fun `partition values rank every file's values when a field's values outgrow the held bytes`() {
        val (c, _) = setup()
        // 2,500 files: a's values are all distinct but for "zz", the
        // greatest value and the most frequent, which only the last 600
        // files hold; b has three values.
        val table =
            partitioned(
                c,
                "p",
                2500,
                "json_array(CASE WHEN i > 1900 THEN 'zz' ELSE printf('a%04d', i) END, 'b' || (i % 3))",
            )
        val from = proxy.requests.size
        pstore.partitionRangeSize = 1000
        // About 200 of a's values held at once: about ten walks of a.
        pstore.partitionValuesHeldBytes = 40_000

        val values =
            try {
                pstore.partitionValues(c, "ns", "p", null, null)
            } finally {
                pstore.partitionRangeSize = HogliteCatalogStore.PARTITION_RANGE_SIZE
                pstore.partitionValuesHeldBytes = HogliteCatalogStore.PARTITION_VALUES_HELD_BYTES
            }

        val expected = valuesOracle(c, table)
        assertThat(expected[0].first()).isEqualTo("zz")
        assertThat(values.fields.map { it.values }).containsExactly(
            expected[0].take(PartitionValues.PARTITION_VALUES_CAP),
            expected[1],
        )
        assertThat(values.fields.map { it.truncated }).containsExactly(true, false)
        // Three ranges a walk, and more than one walk.
        assertThat(proxy.requests.drop(from).count { "json_each" in it }).isGreaterThan(6)
    }

    @Test
    fun `partition values hold each statement's reply within the held bytes before the next statement`() {
        val (c, _) = setup()
        // Eight partition fields, two statements a range, every value of
        // every field distinct: one range holds 8 x 2,000 values, about
        // 1.7 MB of counts.
        val fields = 8
        val columns = (1..fields).map { ColumnDef("c$it", ColType.LONG) }
        store.createTable(c, "ns", "w", columns)
        val spec = (1..fields).map { PartitionFieldDef(it.toLong(), Transform.IDENTITY) }
        val table = store.alters.alterTable(c, "ns", "w", listOf(AlterOp.SetPartitionSpec(spec)))
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2000) " +
                            "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                            "row_id_start, stats_state, path, spec_id, partition_values_json) " +
                            "SELECT 1000000 + i, ?, ?, 1, 10, i, 'pending', 's3://hoglake-it/$c/w/f' || i, ?, " +
                            "json_array(${(1..fields).joinToString { "printf('$it-%04d', i % (2001 - $it))" }}) " +
                            "FROM n",
                        table.tableId,
                        table.readSnapshotId,
                        table.partitionSpec!!.specId,
                    )
                },
            )
        }
        val budget = 400_000L
        var peak = 0L
        pstore.partitionValuesHeldBytes = budget
        pstore.partitionValuesHeld = { peak = maxOf(peak, it) }

        val values =
            try {
                pstore.partitionValues(c, "ns", "w", null, null)
            } finally {
                pstore.partitionValuesHeldBytes = HogliteCatalogStore.PARTITION_VALUES_HELD_BYTES
                pstore.partitionValuesHeld = null
            }

        assertThat(peak).isPositive().isLessThanOrEqualTo(budget)
        val expected =
            store.catalogOperation(c) {
                (0 until fields).map { key ->
                    store.queryCatalog(
                        c,
                        "SELECT pv.value, COUNT(*) AS n FROM files f, json_each(f.partition_values_json) pv " +
                            "WHERE f.table_id = ? AND pv.key = ? GROUP BY pv.value ORDER BY n DESC, pv.value LIMIT ?",
                        table.tableId,
                        key,
                        PartitionValues.PARTITION_VALUES_CAP + 1,
                    ).rows.map { it[0] as String? }
                }
            }
        assertThat(values.fields.map { it.values }).containsExactlyElementsOf(
            expected.map { it.take(PartitionValues.PARTITION_VALUES_CAP) },
        )
        assertThat(values.fields.map { it.truncated }).containsOnly(true)
    }

    @Test
    fun `partition values that run past the request's deadline refuse before the next range`() {
        val (c, _) = setup()
        partitioned(c, "p", 2500, "json_array(printf('a%04d', i), 'b' || (i % 3))")
        val from = proxy.requests.size
        pstore.partitionRangeSize = 1000
        // About ten walks of a, three ranges each.
        pstore.partitionValuesHeldBytes = 40_000
        // 500 ms for each of the two fields.
        pstore.partitionValuesFieldDeadlineMs = 500
        // The first range's counting outlasts the deadline.
        val slow = proxy.hook({ _, _, b -> "json_each" in b }) { Thread.sleep(1_500) }

        try {
            assertThatThrownBy { pstore.partitionValues(c, "ns", "p", null, null) }
                .isInstanceOf(HoglakeException.BackendQueryTimeout::class.java)
                .hasMessageContaining("'ns.p' did not finish counting within 1000 ms (walk 1 of the manifest)")
        } finally {
            pstore.partitionRangeSize = HogliteCatalogStore.PARTITION_RANGE_SIZE
            pstore.partitionValuesHeldBytes = HogliteCatalogStore.PARTITION_VALUES_HELD_BYTES
            pstore.partitionValuesFieldDeadlineMs = HogliteCatalogStore.PARTITION_VALUES_FIELD_DEADLINE_MS
        }

        assertThat(slow.fired).isTrue()
        // The slow range, and no range after it.
        assertThat(proxy.requests.drop(from).count { "json_each" in it }).isEqualTo(1)
    }

    @Test
    fun `partition values have the deadline of each partition field, as PostgreSQL's per-field aggregates do`() {
        val (c, _) = setup()
        partitioned(c, "p", 2500, "json_array(printf('a%04d', i), 'b' || (i % 3))")
        pstore.partitionRangeSize = 1000
        // 2 s for each of the two fields: 4 s for the request.
        pstore.partitionValuesFieldDeadlineMs = 2_000
        // The first range outlasts one field's deadline, not the request's.
        val slow = proxy.hook({ _, _, b -> "json_each" in b }) { Thread.sleep(2_500) }

        val values =
            try {
                pstore.partitionValues(c, "ns", "p", null, null)
            } finally {
                pstore.partitionRangeSize = HogliteCatalogStore.PARTITION_RANGE_SIZE
                pstore.partitionValuesFieldDeadlineMs = HogliteCatalogStore.PARTITION_VALUES_FIELD_DEADLINE_MS
            }

        assertThat(slow.fired).isTrue()
        assertThat(values.fields.map { it.values.size }).containsExactly(500, 3)
        assertThat(values.fields.map { it.truncated }).containsExactly(true, false)
    }

    @Test
    fun `a partition values range past the byte cap is read again at half the files`() {
        val (c, _) = setup()
        val table = partitioned(c, "p", 2400, "json_array('a' || (i % 7), NULL)")
        val from = proxy.requests.size
        pstore.partitionRangeSize = 1000
        val refused =
            proxy.refuse(
                { _, _, b -> "json_each" in b },
                413,
                """{"code":"result_too_large","error":"injected"}""",
            )

        val values =
            try {
                pstore.partitionValues(c, "ns", "p", null, null)
            } finally {
                pstore.partitionRangeSize = HogliteCatalogStore.PARTITION_RANGE_SIZE
            }

        assertThat(refused.fired).isTrue()
        assertThat(values.fields.map { it.values }).containsExactlyElementsOf(valuesOracle(c, table))
        // The refused range's end at 1,000 files, then ends at 500 from the
        // same start: four ranges of 500 and the last 400, after the
        // refused one.
        val reads = proxy.requests.drop(from)
        assertThat(reads.filter { "INDEXED BY files_table" in it }.map { it.substringAfter("OFFSET ").take(3) })
            .containsExactly("999", "499", "499", "499", "499", "499")
        assertThat(reads.count { "json_each" in it }).isEqualTo(6)
    }

    @Test
    fun `a view listing page past the byte cap is read again at half the views`() {
        val (c, _) = setup()
        val ns = store.getNamespace(c, "ns")
        val head = store.getCatalog(c).headSnapshotId
        val count = HogliteViews.VIEW_PAGE_SIZE + 20
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < ?) " +
                            "INSERT INTO views(id, namespace_id, namespace, name, view_uuid, dialect, sql_text, " +
                            "created_snapshot) SELECT 1000000 + i, ?, 'ns', printf('v%04d', i), " +
                            "printf('00000000-0000-4000-8000-%012d', i), 'duckdb', 'SELECT ' || i, ? FROM n",
                        count,
                        ns.namespaceId,
                        head,
                    )
                },
            )
        }
        val from = proxy.requests.size
        val refused =
            proxy.refuse(
                { _, _, b -> "FROM views INDEXED BY views_live" in b },
                413,
                """{"code":"result_too_large","error":"injected"}""",
            )

        val listed = pstore.views.list(c, "ns")

        assertThat(refused.fired).isTrue()
        assertThat(listed.map { it.name }).containsExactlyElementsOf((1..count).map { "v%04d".format(it) })
        assertThat(listed.map { it.sql }).containsExactlyElementsOf((1..count).map { "SELECT $it" })
        val limits =
            proxy.requests.drop(from).filter { "FROM views INDEXED BY views_live" in it }
                .map { it.substringAfter("LIMIT ").takeWhile(Char::isDigit) }
        assertThat(limits).containsExactly("100", "50", "50", "50")
    }

    @Test
    fun `a view listing refuses once its SQL passes the listing's characters, before reading further`() {
        val (c, _) = setup()
        val ns = store.getNamespace(c, "ns")
        val head = store.getCatalog(c).headSnapshotId
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < ?) " +
                            "INSERT INTO views(id, namespace_id, namespace, name, view_uuid, dialect, sql_text, " +
                            "created_snapshot) SELECT 1000000 + i, ?, 'ns', printf('v%04d', i), " +
                            "printf('00000000-0000-4000-8000-%012d', i), 'duckdb', 'SELECT ' || i, ? FROM n",
                        HogliteViews.VIEW_PAGE_SIZE * 3,
                        ns.namespaceId,
                        head,
                    )
                },
            )
        }
        val from = proxy.requests.size
        // The first page's SQL is 892 characters, the first two pages' 1,892.
        pstore.views.listSqlChars = 1_000

        try {
            assertThatThrownBy { pstore.views.list(c, "ns") }
                .isInstanceOf(HoglakeException.Validation::class.java)
                .hasMessageContaining("views of namespace 'ns' have more than 1000 characters of SQL")
        } finally {
            pstore.views.listSqlChars = HogliteViews.VIEW_LIST_SQL_CHARS
        }
        // The third page is never read.
        assertThat(proxy.requests.drop(from).count { "FROM views INDEXED BY views_live" in it }).isEqualTo(2)
    }

    @Test
    fun `an expiry floor that moves between head listing pages lists again from the new head`() {
        // a0000 sorts before the fillers, onto the first page.
        val (c, _) = setup("a0000")
        fillers(c, HogliteCatalogStore.TABLE_PAGE_SIZE + 200)
        append(c, "a0000", "a.parquet", 10)
        append(c, "a0000", "b.parquet", 10)
        val first = store.getCatalog(c).headSnapshotId
        // A sweep that raises the floor to the first page's head, which
        // keeps that head readable but deletes a0000's earlier changes.
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && LATER_TABLE_PAGE in b }) {
                store.catalogOperation(c) {
                    store.runTx(
                        c,
                        HogliteCatalogStore.freshTxid("test"),
                        null,
                        HogliteTx().apply {
                            add("UPDATE meta SET earliest_snapshot_id = ? WHERE id = 1", first)
                            add("DELETE FROM changes WHERE snapshot_id < ?", first)
                        },
                    )
                }
            }
        val from = proxy.requests.size

        val listing = pstore.listTables(c, "ns", null, null)

        assertThat(hook.fired).isTrue()
        assertThat(listing).isEqualTo(store.listTables(c, "ns", first, null))
        assertThat(listing.single { it.name == "a0000" }.snapshotCount).isEqualTo(1L)
        // The later page of both attempts.
        assertThat(proxy.requests.drop(from).count { LATER_TABLE_PAGE in it }).isEqualTo(2)
    }

    @Test
    fun `a partition listing retried after a drop and recreate decodes the new table with its own spec`() {
        val (c, _) = setup()
        val old = partitioned(c, "p", 3, "json_array('a' || i, 'b' || i)")
        // During the first attempt's file read: p is dropped, recreated
        // with one partition field, given a file, and an expiry passes
        // the first attempt's head.
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && "r.partition_values_json" in b }) {
                store.dropTable(c, "ns", "p", old.tableUuid, "test", "race")
                store.createTable(c, "ns", "p", listOf(ColumnDef("k", ColType.LONG)), null, null)
                val recreated =
                    store.alters.alterTable(
                        c,
                        "ns",
                        "p",
                        listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY)))),
                    )
                val head = store.getCatalog(c).headSnapshotId
                store.catalogOperation(c) {
                    store.runTx(
                        c,
                        HogliteCatalogStore.freshTxid("test"),
                        null,
                        HogliteTx().apply {
                            add(
                                "INSERT INTO files(id, table_id, begin_snapshot, record_count, file_size_bytes, " +
                                    "row_id_start, stats_state, path, spec_id, partition_values_json) " +
                                    "VALUES (5000000, ?, ?, 1, 10, 0, 'pending', 's3://hoglake-it/$c/p2/f', ?, " +
                                    "json_array('7'))",
                                recreated.tableId,
                                head,
                                recreated.partitionSpec!!.specId,
                            )
                            add("UPDATE meta SET earliest_snapshot_id = ? WHERE id = 1", head)
                        },
                    )
                }
            }

        val listing =
            pstore.partitions.listPartitions(
                c,
                "ns",
                "p",
                PartitionListingService.SortColumn.PARTITION,
                null,
                100,
                0,
                emptyList(),
            )

        assertThat(hook.fired).isTrue()
        assertThat(listing.spec!!.fields.map { it.field }).containsExactly("k")
        assertThat(listing.partitions.map { g -> g.values.map { it.field to it.raw } })
            .containsExactly(listOf("k" to "7"))
        assertThat(listing.staleSpecGroups).isZero()
    }

    @Test
    fun `a partition listing stops reading once it passes the group limit`() {
        val (c, _) = setup()
        partitioned(c, "p", 80_000, "json_array('a' || i, NULL)")
        val from = proxy.requests.size

        assertThatThrownBy {
            pstore.partitions.listPartitions(
                c,
                "ns",
                "p",
                PartitionListingService.SortColumn.PARTITION,
                null,
                100,
                0,
                emptyList(),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("more than ${PartitionListingService.MAX_GROUPS} partition groups")
        // Ranges of 10,000 files, each its own group: the 50,001st group is
        // in the sixth range, and the last two are never read.
        assertThat(proxy.requests.drop(from).count { "r.partition_values_json" in it }).isEqualTo(6)
    }

    @Test
    fun `an expiry floor that moves between pinned listing pages lists the snapshot again in the new window`() {
        val (c, _) = setup("a0000")
        fillers(c, HogliteCatalogStore.TABLE_PAGE_SIZE + 200)
        append(c, "a0000", "a.parquet", 10)
        append(c, "a0000", "b.parquet", 10)
        val at = store.getCatalog(c).headSnapshotId
        // A sweep that raises the floor to the pinned snapshot, which
        // keeps it readable but deletes a0000's earlier changes.
        val hook =
            proxy.hook({ m, _, b -> m == "POST" && LATER_PINNED_TABLE_PAGE in b }) {
                store.catalogOperation(c) {
                    store.runTx(
                        c,
                        HogliteCatalogStore.freshTxid("test"),
                        null,
                        HogliteTx().apply {
                            add("UPDATE meta SET earliest_snapshot_id = ? WHERE id = 1", at)
                            add("DELETE FROM changes WHERE snapshot_id < ?", at)
                        },
                    )
                }
            }
        val from = proxy.requests.size

        val listing = pstore.listTables(c, "ns", at, null)

        assertThat(hook.fired).isTrue()
        assertThat(listing).isEqualTo(store.listTables(c, "ns", at, null))
        assertThat(listing.single { it.name == "a0000" }.snapshotCount).isEqualTo(1L)
        // The later page of both attempts.
        assertThat(proxy.requests.drop(from).count { LATER_PINNED_TABLE_PAGE in it }).isEqualTo(2)
    }

    @Test
    fun `a partition report finds each file's DV at its head without walking the file's DV history`() {
        val (c, _) = setup()
        val table = partitioned(c, "p", 2, "json_array('a', 'b')")
        val at = table.readSnapshotId
        // File 1 has 300 epochs, only the newest live; file 2 has 300,
        // every one ended by `at`.
        store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    add(
                        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 600) " +
                            "INSERT INTO dvs(delete_file_id, data_file_id, table_id, path, delete_count, " +
                            "file_size_bytes, begin_snapshot, end_snapshot, epoch) " +
                            "SELECT 3000000 + i, ? + 1 + (i > 300), ?, 's3://hoglake-it/$c/dv' || i, 1, 3, " +
                            "? - 1, CASE WHEN i = 300 THEN NULL ELSE ? END, (i - 1) % 300 + 1 FROM n",
                        1_000_000L * table.tableId,
                        table.tableId,
                        at,
                        at,
                    )
                },
            )
        }
        val from = proxy.requests.size

        val group = pstore.partitions.partitionStats(c, "ns", "p", 1).partitions.single()

        assertThat(group.fileCount).isEqualTo(2L)
        assertThat(group.dvCount).isEqualTo(1L)
        // The newest epoch first, on the primary key: no sort, no scan.
        val plan = plans(c, from, "r.partition_values_json").single()
        assertThat(plan).anyMatch { "SEARCH d USING INDEX sqlite_autoindex_dvs_1 (data_file_id=?)" in it }
        assertThat(plan).noneMatch { "TEMP B-TREE" in it }
    }

    @Test
    fun `table- and namespace-scoped partition reports find their tables by id`() {
        val (c, _) = setup("a", "b")
        val from = proxy.requests.size

        pstore.partitions.partitionStats(c, "ns", "a", 10)
        pstore.partitions.partitionStats(c, "ns", null, 10)

        val (table, namespace) = plans(c, from, PARTITION_TABLES_PAGE)
        assertThat(table).anyMatch { "SEARCH t USING INTEGER PRIMARY KEY (rowid=?)" in it }
        assertThat(namespace).anyMatch { "USING INDEX table_versions_name (namespace_id=?" in it }
        assertThat(table + namespace).noneMatch { it.startsWith("SCAN") }
    }

    @Test
    fun `partition stats rank the top groups of the whole ranking`() {
        val (c, _) = setup()
        // 19 groups (the squares mod 37) of uneven file counts, so the debts differ.
        partitioned(c, "p", 3000, "json_array('a' || (i * i % 37), NULL)")

        val all = store.partitions.partitionStats(c, null, null, 500)
        val top = store.partitions.partitionStats(c, null, null, 5)

        assertThat(all.partitions).hasSize(19)
        assertThat(all.truncated).isFalse()
        assertThat(all.partitions.map { it.debtScore }.distinct()).hasSizeGreaterThan(1)
        assertThat(top.partitions).isEqualTo(all.partitions.take(5))
        assertThat(top.truncated).isTrue()
    }

    @Test
    fun `catalog-wide partition stats read head specs by page and labels only for the rows returned`() {
        val (c, _) = setup("a", "b", "c", "d", "e")
        for ((i, t) in listOf("a", "b", "c", "d", "e").withIndex()) {
            append(c, t, "$t.parquet", 10L + i)
        }
        // a's one group was written under the spec this replaces.
        store.alters.alterTable(
            c,
            "ns",
            "a",
            listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY)))),
        )
        val from = proxy.requests.size

        val report = pstore.partitions.partitionStats(c, null, null, 1)

        assertThat(report.partitions).hasSize(1)
        assertThat(report.truncated).isTrue()
        assertThat(report.staleSpecGroups).isEqualTo(1L)
        // The head specs come with the tables page; the labels, one spec
        // read and one column read, only for the one row returned.
        val reads = proxy.requests.drop(from)
        assertThat(reads.count { PER_TABLE_SPEC_READ in it }).isEqualTo(1)
        assertThat(reads.count { PER_TABLE_COLUMN_READ in it }).isEqualTo(1)
    }

    @Test
    fun `a partition report refuses once what it holds passes the held bytes, before reading further`() {
        val (c, _) = setup()
        partitioned(c, "p", 30_000, "json_array('a', 'b')")
        val from = proxy.requests.size
        pstore.partitionReportHeldBytes = 1_000_000
        try {
            assertThatThrownBy { pstore.partitions.partitionStats(c, null, null, 1) }
                .isInstanceOf(HoglakeException.Validation::class.java)
                .hasMessageContaining("partition report of catalog '$c' needs more than 1000000 bytes")
                .hasMessageContaining("Narrow it with 'namespace' or 'table'.")
            // One group and 64 bytes a small file: the 15,621st small file
            // is in the second range of 10,000, and the third is never read.
            assertThat(proxy.requests.drop(from).count { "r.partition_values_json" in it }).isEqualTo(2)

            // A file at the threshold is held as its sums alone.
            store.catalogOperation(c) {
                store.runTx(
                    c,
                    HogliteCatalogStore.freshTxid("test"),
                    null,
                    HogliteTx().apply { add("UPDATE files SET file_size_bytes = ?", store.smallFileThresholdBytes) },
                )
            }
            val group = pstore.partitions.partitionStats(c, "ns", "p", 1).partitions.single()
            assertThat(group.fileCount).isEqualTo(30_000L)
            assertThat(group.smallFileCount).isZero()
        } finally {
            pstore.partitionReportHeldBytes = HogliteCatalogStore.PARTITION_REPORT_HELD_BYTES
        }
    }

    private companion object {
        /** A request body's mark of a page of the live namespaces. */
        const val LIVE_NAMESPACE_PAGE = "FROM namespaces INDEXED BY namespaces_live"

        /** A request body's mark of a page of the namespaces dropped after a snapshot. */
        const val DROPPED_NAMESPACE_PAGE = "dropped_snapshot FROM namespaces WHERE dropped_snapshot"

        /** A request body's mark of a head listing page after the first. */
        const val LATER_TABLE_PAGE = "f.end_snapshot > ? AND +f.begin_snapshot <= ?"

        /** A request body's mark of a pinned listing page after the first. */
        const val LATER_PINNED_TABLE_PAGE = "AND (v.name, t.id) > (?, ?)"

        /** A request body's mark of a page of a partition report's tables. */
        const val PARTITION_TABLES_PAGE = "SELECT t.id, v.namespace, v.name, t.table_uuid, (SELECT s.spec_id"

        /** A request body's mark of a read of one table's partition specs. */
        const val PER_TABLE_SPEC_READ = "FROM partition_specs WHERE table_id = ?"

        /** A request body's mark of a read of one table's columns. */
        const val PER_TABLE_COLUMN_READ = "FROM columns WHERE table_id = ?"
    }
}
