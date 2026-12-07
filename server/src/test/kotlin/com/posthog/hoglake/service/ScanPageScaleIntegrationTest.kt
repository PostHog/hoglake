package com.posthog.hoglake.service

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * A table of 1,200,000 files planned page by page on PostgreSQL, with
 * column statistics: the walk returns every visible file once, in key
 * order, where `/scan` refuses the same request at its 1M-entry cap.
 *
 * At the pinned snapshot 1,080,000 files are visible (every 10th has
 * ended), 90,000 of them with statistics rows, 12,000 with a deletion
 * vector, all with two partition values. Measured: 23 pages, one more
 * than 50,000-file pages would need, as the page budgets close some
 * early; the walk about 19 to 23 s (re-measured with the page's
 * statistics sizes read first).
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ScanPageScaleIntegrationTest {
    private companion object {
        const val FILES = 1_200_000L
        const val COLUMNS = 5
        const val PAGE_SIZE = 50_000
    }

    private val db = PgTestSupport.freshDatabase(productionSession = true)
    private val catalogs = CatalogService(db.jdbi)
    private val scans = ScanService(db.jdbi)
    private var snapshot = 0L

    @AfterAll
    fun close() = db.close()

    @BeforeAll
    fun seed() {
        catalogs.createCatalog("scale", "s3://scale")
        catalogs.createNamespace("scale", "ns")
        catalogs.createTable("scale", "ns", "t", (1..COLUMNS).map { ColumnDef("c$it", ColType.LONG) })
        val begun = db.head("scale")
        // A later snapshot, at which every 10th file has ended.
        catalogs.createTable("scale", "ns", "u", listOf(ColumnDef("c1", ColType.LONG)))
        snapshot = db.head("scale")
        db.jdbi.useHandleUnchecked { h ->
            val catalogId =
                h.createQuery("SELECT catalog_id FROM hog_catalog WHERE name = 'scale'").mapTo(Long::class.java).one()
            val tableId =
                h.createQuery("SELECT table_id FROM hog_table_version WHERE catalog_id = :c AND name = 't'")
                    .bind("c", catalogId).mapTo(Long::class.java).one()
            for (lo in 1..FILES step 200_000) {
                val hi = lo + 199_999
                h.createUpdate(
                    """
                    INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot,
                                               path, record_count, file_size_bytes, row_id_start)
                    SELECT :c, g, :t, :b, CASE WHEN g % 10 = 3 THEN :s END,
                           's3://scale/data/' || g || '.parquet', 10, 1000, g * 10
                      FROM generate_series(:lo::bigint, :hi::bigint) g
                    """,
                ).bind("c", catalogId).bind("t", tableId).bind("b", begun).bind("s", snapshot)
                    .bind("lo", lo).bind("hi", hi).execute()
                h.createUpdate(
                    """
                    INSERT INTO hog_file_partition_value (catalog_id, data_file_id, key_index, value)
                    SELECT :c, g, k, 'day-' || (g % 1000)
                      FROM generate_series(:lo::bigint, :hi::bigint) g CROSS JOIN generate_series(0, 1) k
                    """,
                ).bind("c", catalogId).bind("lo", lo).bind("hi", hi).execute()
            }
            h.createUpdate(
                """
                INSERT INTO hog_delete_file (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot,
                                             path, delete_count, file_size_bytes)
                SELECT :c, g, :t, g, :b, 's3://scale/dv/' || g, 1, 40
                  FROM generate_series(1, :n) g WHERE g % 100 = 7
                """,
            ).bind("c", catalogId).bind("t", tableId).bind("b", begun).bind("n", FILES).execute()
            // Statistics rows for the first 100,000 files; every file is `provided`.
            h.createUpdate(
                """
                INSERT INTO hog_file_column_stats (catalog_id, data_file_id, field_id, value_count, null_count)
                SELECT :c, g, f, 10, 0
                  FROM generate_series(1, 100000) g CROSS JOIN generate_series(1, :cols) f
                """,
            ).bind("c", catalogId).bind("cols", COLUMNS).execute()
            for (relation in listOf(
                "hog_data_file",
                "hog_file_partition_value",
                "hog_delete_file",
                "hog_file_column_stats",
            )) {
                h.execute("VACUUM (ANALYZE) $relation")
            }
        }
    }

    @Test
    fun `a 1,200,000-file table is planned page by page with statistics, where the unpaged scan is refused`() {
        val stats = ScanService.ColumnStatsRequest()
        assertThatThrownBy { scans.planScan("scale", "ns", "t", snapshot, null, stats) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("column_stats would carry up to 5400000 entries")
        // HOGLAKE_SCAN_UNPAGED_MAX_FILES at 1,000,000: refused after reading one file past it
        assertThatThrownBy { ScanService(db.jdbi, unpagedMaxFiles = 1_000_000).planScan("scale", "ns", "t", snapshot) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("exceeds maximum 1000000 files")

        val visible = FILES - FILES / 10
        var token: ScanPageToken? = null
        var pages = 0
        var files = 0L
        var withStats = 0L
        var withDv = 0L
        var lastKey = -1L
        val started = System.nanoTime()
        do {
            val page =
                scans.planScanPage("scale", "ns", "t", snapshot, null, stats, false, ScanPaging(PAGE_SIZE, token))
            pages++
            check(pages <= 1_000) { "the scan does not end" }
            assertThat(page.snapshotId).isEqualTo(snapshot)
            assertThat(page.files.size).isLessThanOrEqualTo(PAGE_SIZE)
            for (file in page.files) {
                val id = file.dataFile.dataFileId
                // ids follow row_id_start here, so key order is id order: strictly increasing means no file twice
                assertThat(id).isGreaterThan(lastKey)
                assertThat(id % 10).isNotEqualTo(3L)
                lastKey = id
                files++
                if (file.dataFile.columnStats?.size == COLUMNS) withStats++
                if (file.deleteFile != null) withDv++
                assertThat(file.dataFile.partitionValues).hasSize(2)
            }
            token = page.nextPageToken?.let(ScanPageToken::parse)
        } while (token != null)
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        println("ScanPageScaleIntegrationTest: $files files in $pages pages, $elapsedMs ms")

        assertThat(files).isEqualTo(visible)
        assertThat(lastKey).isEqualTo(FILES)
        // the first 100,000 files that are visible, 9 in 10
        assertThat(withStats).isEqualTo(90_000L)
        // a DV on every file with g % 100 = 7; none of them ended (7 % 10 != 3)
        assertThat(withDv).isEqualTo(FILES / 100)
        // deterministic for this fixture; a regression to many small pages fails here
        assertThat(pages).isEqualTo(23)
        assertThat(
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT count(*) FROM hog_data_file WHERE path LIKE 's3://scale/%'",
                ).mapTo(Long::class.java).one()
            },
        ).isEqualTo(FILES)
    }
}
