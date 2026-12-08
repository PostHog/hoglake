package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.service.ScanPageToken
import com.posthog.hoglake.service.ScanPaging
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * A Hoglite table one file past the unpaged scan's 1,000,000-file cap
 * (#686), planned page by page: every file once, in key order, through
 * hoglited's per-query row limit, where `/scan` refuses it with a 422.
 *
 * 1,000,001 files, no statistics. Measured: 21 pages, 20 of 50,000 files
 * and one of 1; the walk about 27 s (17 s before each statement
 * examined a bounded window of keys and returned where it ends), about
 * 61 s for the class.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteScanPageScaleIntegrationTest {
    private companion object {
        const val FILES = HogliteCatalogStore.SCAN_MAX_FILES + 1
        const val PAGE_SIZE = 50_000
    }

    private lateinit var engine: HogliteConformanceEngine
    private val store get() = engine.store

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
    }

    @AfterAll
    fun close() {
        if (::engine.isInitialized) engine.close()
    }

    @Test
    fun `a table past the unpaged file cap is planned page by page`() {
        val cat = HogliteConformanceEngine.uniqueName("pagescale")
        store.createCatalog(cat, "s3://hoglake-it/$cat")
        store.createNamespace(cat, "ns")
        val table = store.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG)))
        val at = table.readSnapshotId
        store.catalogOperation(cat) {
            for (first in 1..FILES step 5000) {
                val last = minOf(first + 4999, FILES)
                store.runTx(
                    cat,
                    HogliteCatalogStore.freshTxid("page-scale-fixture"),
                    null,
                    HogliteTx().apply {
                        add(
                            """WITH RECURSIVE n(i) AS (VALUES(?) UNION ALL SELECT i+1 FROM n WHERE i < ?)
                            INSERT INTO files(id,table_id,path,record_count,file_size_bytes,row_id_start,
                                              stats_state,begin_snapshot)
                            SELECT i,?,'s3://hoglake-it/$cat/'||i,2,100,i*2,'pending',? FROM n""",
                            first,
                            last,
                            table.tableId,
                            at,
                        )
                    },
                )
            }
        }
        assertThatThrownBy { store.planScan(cat, "ns", "t", at, null, null, false) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("exceeds maximum")

        var token: ScanPageToken? = null
        var pages = 0
        var files = 0L
        var lastId = 0L
        val started = System.nanoTime()
        do {
            val page = store.planScanPage(cat, "ns", "t", at, null, null, false, ScanPaging(PAGE_SIZE, token))
            pages++
            check(pages <= 1_000) { "the scan does not end" }
            assertThat(page.snapshotId).isEqualTo(at)
            assertThat(page.files.size).isLessThanOrEqualTo(PAGE_SIZE)
            for (file in page.files) {
                // ids follow row_id_start, so key order is id order: each file once, none skipped
                assertThat(file.dataFile.dataFileId).isEqualTo(lastId + 1)
                lastId = file.dataFile.dataFileId
                files++
            }
            token = page.nextPageToken?.let(ScanPageToken::parse)
        } while (token != null)
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        println("HogliteScanPageScaleIntegrationTest: $files files in $pages pages, $elapsedMs ms")
        assertThat(files).isEqualTo(FILES.toLong())
        assertThat(pages).isEqualTo(FILES / PAGE_SIZE + 1)
    }
}
