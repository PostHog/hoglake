package com.posthog.hoglake.service

import com.fasterxml.jackson.databind.JsonNode
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.wireObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * [ScanService.pageSql], the paged scan's page statement, in its custom
 * and generic plans: a range of `hog_data_file_maintenance_scan` that
 * stops at `:examine` entries wherever the keyset starts and filters none
 * of them, with the payload read-back and the DV and partition-value
 * probes run once for each of the window's first `:limit` visible rows
 * and for no other row, never a scan of the table or of the catalog's
 * other tables.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ScanPagePlanIntegrationTest {
    private companion object {
        const val FILES = 120_000
        const val EXAMINE = 1_100

        /**
         * Shared buffers per page row: its read-back by primary key, its DV
         * probe and its partition-value probe. Measured 12.0 on this fixture
         * (4 + 3 + 5, two partition keys, [DV_HISTORY] superseded versions
         * behind each DV): 6,672 buffers for a page of 1,000 reading back the
         * 550 visible rows of an 1,100-entry window.
         */
        const val BUFFERS_PER_PAGE_ROW = 13

        /**
         * Shared buffers of the window's index range and heap visibility
         * checks for [EXAMINE] entries: measured 59, the fixture's heap being
         * in key order. Not a per-row figure for a table whose files were
         * committed out of key order.
         */
        const val WINDOW_BUFFERS = 120

        /** Superseded versions of each DV, every one begun before the snapshot. */
        const val DV_HISTORY = 40
    }

    private val db = PgTestSupport.freshDatabase(productionSession = true)
    private val json = wireObjectMapper()
    private val explain = "EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT JSON) "
    private var catalogId = 0L
    private var tableId = 0L
    private var beginSnapTableId = 0L
    private var snapshot = 0L

    @AfterAll
    fun close() = db.close()

    @BeforeAll
    fun seed() {
        val catalogs = CatalogService(db.jdbi)
        catalogs.createCatalog("plan", "s3://plan")
        catalogs.createNamespace("plan", "ns")
        for (name in listOf("t", "u", "b")) {
            catalogs.createTable("plan", "ns", name, listOf(ColumnDef("id", ColType.LONG)))
        }
        db.jdbi.useHandleUnchecked { h ->
            catalogId =
                h.createQuery("SELECT catalog_id FROM hog_catalog WHERE name = 'plan'").mapTo(Long::class.java).one()
            val tables =
                h.createQuery("SELECT name, table_id FROM hog_table_version WHERE catalog_id = ?")
                    .bind(0, catalogId)
                    .map { rs, _ -> rs.getString(1) to rs.getLong(2) }
                    .list()
                    .toMap()
            tableId = tables.getValue("t")
            beginSnapTableId = tables.getValue("b")
            snapshot = db.head("plan")
            assertThat(snapshot).isGreaterThanOrEqualTo(1L)
            // Half the subject's rows ended at the snapshot (not visible), interleaved;
            // a neighbour table of the same size; a DV on every 41st file, live from
            // snapshot 1, over DV_HISTORY superseded versions of it ended there.
            h.createUpdate(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot,
                    path, record_count, file_size_bytes, row_id_start)
                SELECT :c, g, CASE WHEN g % 2 = 0 THEN :t ELSE :u END, 0,
                    CASE WHEN g % 4 = 0 THEN :s END,
                    's3://plan/' || md5(g::text), 10, 100, g * 10
                FROM generate_series(1, :n) g
                """,
            ).bind("c", catalogId).bind("t", tableId).bind("u", tables.getValue("u"))
                .bind("s", snapshot).bind("n", FILES).execute()
            h.execute(
                """
                INSERT INTO hog_delete_file (catalog_id, delete_file_id, table_id, data_file_id,
                    begin_snapshot, path, delete_count, file_size_bytes)
                SELECT catalog_id, data_file_id, table_id, data_file_id, 1, 's3://plan/dv/' || data_file_id, 1, 1
                FROM hog_data_file WHERE catalog_id = ? AND data_file_id % 41 = 0
                """,
                catalogId,
            )
            h.execute(
                """
                INSERT INTO hog_delete_file (catalog_id, delete_file_id, table_id, data_file_id,
                    begin_snapshot, end_snapshot, path, delete_count, file_size_bytes)
                SELECT catalog_id, $FILES + data_file_id * $DV_HISTORY + k, table_id, data_file_id, 0, 1,
                    's3://plan/dv/' || data_file_id || '-' || k, 1, 1
                FROM hog_data_file CROSS JOIN generate_series(0, $DV_HISTORY - 1) k
                WHERE catalog_id = ? AND data_file_id % 41 = 0
                """,
                catalogId,
            )
            h.execute(
                """
                INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value)
                SELECT catalog_id, data_file_id, k, 'day-' || (data_file_id % 2000)
                FROM hog_data_file CROSS JOIN generate_series(0, 1) k WHERE catalog_id = ?
                """,
                catalogId,
            )
            h.createUpdate(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot,
                    path, record_count, file_size_bytes, row_id_start)
                SELECT :c, :offset + g, :b, ((g - 1) / 100) + 1,
                    CASE WHEN g % 4 = 0 AND g <= 99900 THEN 1000 END,
                    's3://plan/b/' || md5(g::text), 10, 100, g * 10
                FROM generate_series(1, 100000) g
                """,
            ).bind("c", catalogId).bind("offset", FILES.toLong()).bind("b", beginSnapTableId).execute()
            for (relation in listOf("hog_data_file", "hog_delete_file", "hog_file_partition_value")) {
                h.execute("VACUUM (ANALYZE) $relation")
            }
        }
    }

    private fun nodes(node: JsonNode): List<JsonNode> =
        listOf(node) + (node["Plans"]?.flatMap { nodes(it) } ?: emptyList())

    /** The rows of the window from the keyset start that the snapshot sees, counted apart from the statement. */
    private fun visibleInWindow(
        afterRow: Long,
        afterId: Long,
    ): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT count(*) FILTER (WHERE begin_snapshot <= :s AND (end_snapshot IS NULL OR :s < end_snapshot))
                  FROM (SELECT begin_snapshot, end_snapshot FROM hog_data_file
                         WHERE catalog_id = :c AND table_id = :t AND (row_id_start, data_file_id) > (:r, :i)
                         ORDER BY row_id_start, data_file_id LIMIT :n) w
                """,
            ).bind("s", snapshot).bind("c", catalogId).bind("t", tableId).bind("r", afterRow).bind("i", afterId)
                .bind("n", EXAMINE).mapTo(Long::class.java).one()
        }

    /** The DV-bearing files among the first [limit] visible rows of the window, counted apart from the statement. */
    private fun dvFilesInPage(
        afterRow: Long,
        afterId: Long,
        limit: Int,
    ): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT count(*) FILTER (WHERE data_file_id % 41 = 0)
                  FROM (SELECT data_file_id FROM (
                          SELECT data_file_id, row_id_start, begin_snapshot, end_snapshot FROM hog_data_file
                           WHERE catalog_id = :c AND table_id = :t AND (row_id_start, data_file_id) > (:r, :i)
                           ORDER BY row_id_start, data_file_id LIMIT :n) w
                         WHERE begin_snapshot <= :s AND (end_snapshot IS NULL OR :s < end_snapshot)
                         ORDER BY row_id_start, data_file_id LIMIT :limit) v
                """,
            ).bind("s", snapshot).bind("c", catalogId).bind("t", tableId).bind("r", afterRow).bind("i", afterId)
                .bind("n", EXAMINE).bind("limit", limit).mapTo(Long::class.java).one()
        }

    private fun plan(
        generic: Boolean,
        afterRow: Long,
        afterId: Long,
        limit: Int,
    ): JsonNode =
        db.jdbi.withHandleUnchecked { h ->
            h.begin()
            try {
                h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                val params =
                    linkedMapOf(
                        "catalogId" to ("bigint" to "$catalogId"),
                        "tableId" to ("bigint" to "$tableId"),
                        "snapshot" to ("bigint" to "$snapshot"),
                        "splitOffsets" to ("boolean" to "true"),
                        "inlineOffsets" to ("bigint" to "4096"),
                        "afterRow" to ("bigint" to "$afterRow"),
                        "afterId" to ("bigint" to "$afterId"),
                        "examine" to ("bigint" to "$EXAMINE"),
                        "limit" to ("integer" to "$limit"),
                    )
                val text =
                    if (generic) {
                        h.execute("SET LOCAL plan_cache_mode = force_generic_plan")
                        val positional =
                            params.keys.foldIndexed(ScanService.pageSql()) { i, sql, name ->
                                sql.replace(Regex(":$name\\b"), "\\$${i + 1}")
                            }
                        h.execute("PREPARE page_plan(${params.values.joinToString(",") { it.first }}) AS $positional")
                        try {
                            h.createQuery(
                                "${explain}EXECUTE page_plan(${params.values.joinToString(",") { it.second }})",
                            )
                                .mapTo(String::class.java)
                                .one()
                        } finally {
                            h.execute("DEALLOCATE page_plan")
                        }
                    } else {
                        h.createQuery(explain + ScanService.pageSql())
                            .bind("catalogId", catalogId)
                            .bind("tableId", tableId)
                            .bind("snapshot", snapshot)
                            .bind("splitOffsets", true)
                            .bind("inlineOffsets", 4096L)
                            .bind("afterRow", afterRow)
                            .bind("afterId", afterId)
                            .bind("examine", EXAMINE.toLong())
                            .bind("limit", limit)
                            .mapTo(String::class.java)
                            .one()
                    }
                json.readTree(text)[0]["Plan"]
            } finally {
                h.rollback()
            }
        }

    @Test
    fun `custom and generic plans read at most examine index entries and probe only the page's rows`() {
        // the first page, the middle of the table, and its end
        for ((afterRow, afterId) in listOf(
            -1L to -1L,
            (FILES / 2) * 10L to (FILES / 2).toLong(),
            FILES * 10L to FILES.toLong(),
        )) {
            val visible = visibleInWindow(afterRow, afterId)
            // A page larger than the window's visible rows, and one smaller: the read-back stops at the page.
            for (limit in listOf(EXAMINE - 100, 100)) {
                for (generic in listOf(false, true)) {
                    val label = "generic=$generic after=($afterRow, $afterId) limit=$limit"
                    val root = plan(generic, afterRow, afterId, limit)
                    val all = nodes(root)
                    val manifest = all.filter { it["Relation Name"]?.asText() == "hog_data_file" }
                    val window = manifest.filter { it["Index Name"]?.asText() == "hog_data_file_maintenance_scan" }
                    assertThat(window).describedAs(label).hasSize(1)
                    val scan = window.single()
                    assertThat(scan["Node Type"].asText()).describedAs(label).isEqualTo("Index Scan")
                    assertThat(scan["Index Cond"].asText()).describedAs(label).contains("row_id_start", "data_file_id")
                    val examined = scan["Actual Rows"].asLong() * scan["Actual Loops"].asLong()
                    assertThat(examined).describedAs(label).isLessThanOrEqualTo(EXAMINE.toLong())
                    // Visibility is selected, not filtered: every examined entry is a row of the answer.
                    assertThat(scan["Rows Removed by Filter"]?.asLong() ?: 0L).describedAs(label).isZero()
                    // The payload read-back and each probe run once per page row, entered by its key.
                    val expected = minOf(visible, limit.toLong())
                    val readBack = manifest.filter { it !== scan }
                    assertThat(readBack).describedAs(label).hasSize(1)
                    assertThat(
                        readBack.single()["Index Name"].asText(),
                    ).describedAs(label).isEqualTo("hog_data_file_pkey")
                    val probed = setOf("hog_delete_file", "hog_file_partition_value")
                    val probes = all.filter { it["Relation Name"]?.asText() in probed }
                    assertThat(probes.map { it["Relation Name"].asText() }.toSet()).describedAs(label).isEqualTo(probed)
                    // The DV probe seeks the newest version begun at the snapshot and reads
                    // that one: none of the file's superseded history is examined.
                    val dv = probes.single { it["Relation Name"].asText() == "hog_delete_file" }
                    assertThat(
                        dv["Index Name"].asText(),
                    ).describedAs(label).isEqualTo("hog_delete_file_snapshot_lookup")
                    assertThat(dv["Rows Removed by Filter"]?.asLong() ?: 0L).describedAs(label).isZero()
                    // One row per DV-bearing file in total, never a version of its history: the
                    // per-loop average is reported to two decimals, hence the rounding allowance.
                    val dvRows = dv["Actual Rows"].asDouble() * dv["Actual Loops"].asLong()
                    val dvFiles = dvFilesInPage(afterRow, afterId, limit)
                    // past the table's end the page holds no file, so no DV either
                    if (expected > 0) assertThat(dvFiles).describedAs(label).isPositive()
                    assertThat(dvRows).describedAs(label)
                        .isCloseTo(dvFiles.toDouble(), within(0.005 * dv["Actual Loops"].asLong() + 0.01))
                    for (probe in readBack + probes) {
                        val what = "$label ${probe["Relation Name"]}"
                        assertThat(probe["Node Type"].asText()).describedAs(what).doesNotContain("Seq Scan")
                        assertThat(probe["Actual Loops"].asLong()).describedAs(what).isEqualTo(expected)
                    }
                    val buffers = root["Shared Hit Blocks"].asLong() + root["Shared Read Blocks"].asLong()
                    val windowBuffers = scan["Shared Hit Blocks"].asLong() + scan["Shared Read Blocks"].asLong()
                    assertThat(windowBuffers).describedAs(label).isLessThanOrEqualTo(WINDOW_BUFFERS.toLong())
                    assertThat(
                        buffers,
                    ).describedAs(label).isLessThanOrEqualTo(windowBuffers + BUFFERS_PER_PAGE_ROW * expected)
                }
            }
        }
    }

    @Test
    fun `beginSnapshotPageSql uses hog_data_file_changefeed with bounded buffers in custom and generic plans`() {
        for (generic in listOf(false, true)) {
            val label = "beginSnapshotPageSql generic=$generic"
            val root =
                explainSql(
                    sql = ScanService.beginSnapshotPageSql(),
                    generic = generic,
                    params =
                        linkedMapOf(
                            "catalogId" to ("bigint" to "$catalogId"),
                            "tableId" to ("bigint" to "$beginSnapTableId"),
                            "snapshot" to ("bigint" to "1000"),
                            "startSnapshot" to ("bigint" to "950"),
                            "afterSnap" to ("bigint" to "949"),
                            "afterId" to ("bigint" to "-1"),
                            "splitOffsets" to ("boolean" to "true"),
                            "inlineOffsets" to ("bigint" to "4096"),
                            "examine" to ("bigint" to "$EXAMINE"),
                            "limit" to ("integer" to "100"),
                        ),
                )
            val all = nodes(root)
            val manifest = all.filter { it["Relation Name"]?.asText() == "hog_data_file" }
            assertThat(manifest.none { it["Node Type"].asText().contains("Seq Scan") }).describedAs(label).isTrue()
            val changefeed = manifest.filter { it["Index Name"]?.asText() == "hog_data_file_changefeed" }
            assertThat(changefeed).describedAs(label).hasSize(1)
            val scan = changefeed.single()
            val examined = scan["Actual Rows"].asLong() * scan["Actual Loops"].asLong()
            // Bounded by EXAMINE plus at most one snapshot group (100 files) for incremental sort.
            assertThat(examined).describedAs(label).isLessThanOrEqualTo(EXAMINE.toLong() + 100L)
            val readBack = manifest.filter { it["Index Name"]?.asText() == "hog_data_file_pkey" }
            assertThat(readBack).describedAs(label).hasSize(1)
            assertThat(readBack.single()["Actual Loops"].asLong()).describedAs(label).isEqualTo(100L)
            val buffers = root["Shared Hit Blocks"].asLong() + root["Shared Read Blocks"].asLong()
            assertThat(buffers).describedAs(label).isLessThanOrEqualTo(5_000L)
        }
    }

    @Test
    fun `partitionPageSql uses hog_file_partition_value_lookup in custom and generic plans`() {
        for (keyCount in listOf(1, 2)) {
            for (generic in listOf(false, true)) {
                val label = "partitionPageSql keys=$keyCount generic=$generic"
                val params =
                    linkedMapOf(
                        "catalogId" to ("bigint" to "$catalogId"),
                        "tableId" to ("bigint" to "$tableId"),
                        "snapshot" to ("bigint" to "$snapshot"),
                        "afterId" to ("bigint" to "-1"),
                        "probeLimit" to ("bigint" to "${EXAMINE + 1}"),
                        "examine" to ("bigint" to "$EXAMINE"),
                        "limit" to ("integer" to "100"),
                        "splitOffsets" to ("boolean" to "true"),
                        "inlineOffsets" to ("bigint" to "4096"),
                        "minBeginSnapshot" to ("bigint" to "0"),
                        "pk0" to ("integer" to "0"),
                        "pv0" to ("text" to "'day-42'"),
                    )
                if (keyCount == 2) {
                    params["pk1"] = "integer" to "1"
                    params["pv1"] = "text" to "'day-42'"
                }
                val root =
                    explainSql(
                        sql = ScanService.partitionPageSql(keyCount, hasMinBeginSnapshot = true),
                        generic = generic,
                        params = params,
                    )
                val all = nodes(root)
                val manifest = all.filter { it["Relation Name"]?.asText() == "hog_data_file" }
                assertThat(manifest.none { it["Node Type"].asText().contains("Seq Scan") }).describedAs(label).isTrue()
                assertThat(manifest.all { it["Index Name"]?.asText() == "hog_data_file_pkey" })
                    .describedAs(label)
                    .isTrue()
                val lookupNodes = all.filter { it["Index Name"]?.asText() == "hog_file_partition_value_lookup" }
                val expectedLookups = if (keyCount == 1) 1 else keyCount * 2
                assertThat(lookupNodes).describedAs(label).hasSize(expectedLookups)
                assertThat(lookupNodes.all { it["Node Type"].asText() == "Index Only Scan" })
                    .describedAs(label)
                    .isTrue()
                val buffers = root["Shared Hit Blocks"].asLong() + root["Shared Read Blocks"].asLong()
                assertThat(buffers).describedAs(label).isLessThanOrEqualTo(2_000L)
            }
        }
    }

    private fun explainSql(
        sql: String,
        generic: Boolean,
        params: LinkedHashMap<String, Pair<String, String>>,
    ): JsonNode =
        db.jdbi.withHandleUnchecked { h ->
            h.begin()
            try {
                h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                val positional =
                    params.keys.foldIndexed(sql) { i, acc, name ->
                        acc.replace(Regex(":$name\\b"), "\\$${i + 1}")
                    }
                val argTypes = params.values.joinToString(",") { it.first }
                val argVals = params.values.joinToString(",") { it.second }
                h.execute(
                    if (generic) {
                        "SET LOCAL plan_cache_mode = force_generic_plan"
                    } else {
                        "SET LOCAL plan_cache_mode = force_custom_plan"
                    },
                )
                h.execute("PREPARE filter_page_plan($argTypes) AS $positional")
                val text =
                    try {
                        h.createQuery("${explain}EXECUTE filter_page_plan($argVals)")
                            .mapTo(String::class.java)
                            .one()
                    } finally {
                        h.execute("DEALLOCATE filter_page_plan")
                    }
                json.readTree(text)[0]["Plan"]
            } finally {
                h.rollback()
            }
        }
}
