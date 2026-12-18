package com.posthog.hoglake.api

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.hoglite.HogliteScanPagesFilterParityIntegrationTest
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.net.URLEncoder

/**
 * GET .../scan/pages through the route: the wire shape, a table past the
 * unpaged plan's column_stats cap planned page by page, and the parameter
 * refusals.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ScanPagesApiTest {
    private val db = PgTestSupport.freshDatabase()
    private val app = App.build(Config(hydratorIntervalMs = 0), db.jdbi)
    private val json = ObjectMapper()

    private val catalog = "scanpages"
    private val tablesUrl = "/v1/catalogs/$catalog/namespaces/ns/tables"

    private companion object {
        const val COLUMNS = 100

        /** One file past the unpaged plan's 1,000,000-entry cap at [COLUMNS] columns. */
        const val OVER_CAP = 10_001
    }

    @AfterAll
    fun tearDown() = db.close()

    @BeforeAll
    fun seed() =
        api { client ->
            client.postJson("/v1/catalogs", """{"name": "$catalog", "data_path": "s3://b/$catalog"}""")
            client.postJson("/v1/catalogs/$catalog/namespaces", """{"name": "ns"}""")
            val columns = (1..COLUMNS).joinToString(",") { """{"name": "c$it", "type": "long"}""" }
            for (table in listOf("small", "wide", "growing")) {
                val created = client.postJson(tablesUrl, """{"name": "$table", "columns": [$columns]}""")
                assertThat(created.status).isEqualTo(HttpStatusCode.Created)
            }
            db.jdbi.useHandleUnchecked { h ->
                val catalogId =
                    h.createQuery("SELECT catalog_id FROM hog_catalog WHERE name = :n")
                        .bind("n", catalog).mapTo(Long::class.java).one()

                fun tableId(name: String) =
                    h.createQuery("SELECT table_id FROM hog_table_version WHERE catalog_id = :c AND name = :n")
                        .bind("c", catalogId).bind("n", name).mapTo(Long::class.java).one()
                // Ids far above the data-file id sequence, which the commits of `growing` draw from.
                var base = 1_000_000L
                for ((table, files) in listOf("small" to 5, "wide" to OVER_CAP)) {
                    h.createUpdate(
                        """
                        INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                                                   path, record_count, file_size_bytes, row_id_start)
                        SELECT :c, :base + g, :t, 1, 's3://b/$catalog/$table/' || g || '.parquet', 1, 1024,
                               (:base + g) * 10
                        FROM generate_series(1, :n) g
                        """,
                    ).bind("c", catalogId).bind("base", base).bind("t", tableId(table)).bind("n", files).execute()
                    base += files
                }
            }
            // `growing` takes commits in its tests, so its files are committed too.
            client.commitTo("growing", (1..3).map { "s3://b/$catalog/growing/$it.parquet" })
        }

    private suspend fun HttpClient.commitTo(
        table: String,
        paths: List<String>,
    ) {
        val files = paths.joinToString(",") { """{"path":"$it","record_count":1,"file_size_bytes":10}""" }
        val response =
            postJson(
                "/v1/catalogs/$catalog/commit",
                """{"appends":[{"namespace":"ns","table":"$table","files":[$files]}]}""",
            )
        assertThat(response.status).describedAs(response.bodyAsText()).isEqualTo(HttpStatusCode.OK)
    }

    private suspend fun HttpClient.pages(
        table: String,
        query: String,
    ): List<JsonNode> {
        val out = mutableListOf<JsonNode>()
        var token: String? = null
        do {
            check(out.size < 1_000) { "the scan does not end" }
            val tokenParam = token?.let { "&page_token=" + URLEncoder.encode(it, Charsets.UTF_8) } ?: ""
            val response = get("$tablesUrl/$table/scan/pages?$query$tokenParam")
            assertThat(response.status).describedAs(response.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val page = json.readTree(response.bodyAsText())
            out.add(page)
            token = page["next_page_token"].takeUnless { it.isNull }?.asText()
        } while (token != null)
        return out
    }

    @Test
    fun `the pages concatenate to the unpaged plan, and the last page carries an explicit null token`() =
        api { client ->
            val pages = client.pages("small", "page_size=2")
            assertThat(pages.map { it["files"].size() }).containsExactly(2, 2, 1)
            for (page in pages) {
                assertThat(page.fieldNames().asSequence().toList())
                    .containsExactlyInAnyOrder("snapshot_id", "table_uuid", "files", "next_page_token")
            }
            assertThat(pages.last()["next_page_token"].isNull).isTrue()
            assertThat(pages.map { it["snapshot_id"].asLong() }.toSet()).hasSize(1)
            val unpaged = json.readTree(client.get("$tablesUrl/small/scan").bodyAsText())
            assertThat(pages.flatMap { it["files"].toList() }).isEqualTo(unpaged.toList())
        }

    @Test
    fun `a table past the unpaged column_stats cap is planned page by page`() =
        api { client ->
            assertThat(client.get("$tablesUrl/wide/scan?include=column_stats").status)
                .isEqualTo(HttpStatusCode.UnprocessableEntity)
            // 250,000 entries per page / 100 columns = 2,500 files per page
            val pages = client.pages("wide", "include=column_stats")
            assertThat(pages.map { it["files"].size() }).containsExactly(2_500, 2_500, 2_500, 2_500, 1)
            assertThat(pages.flatMap { it["files"].toList() }.map { it["data_file"]["data_file_id"].asLong() })
                .doesNotHaveDuplicates()
                .hasSize(OVER_CAP)
        }

    @Test
    fun `malformed, repeated or mismatched paging parameters are a 400`() =
        api { client ->
            val first = json.readTree(client.get("$tablesUrl/small/scan/pages?page_size=2").bodyAsText())
            val token = URLEncoder.encode(first["next_page_token"].asText(), Charsets.UTF_8)
            val snapshot = first["snapshot_id"].asLong()
            val refused =
                listOf(
                    "page_size=0",
                    "page_size=50001",
                    "page_size=x",
                    "page_size=%2B2",
                    "page_size=%202",
                    "page_size=%D9%A2",
                    "page_size=2&page_size=2",
                    "page_token=$token&page_token=$token",
                    "page_token=AAAA",
                    "page_token=$token&at_timestamp=2026-01-01T00:00:00Z",
                    "page_token=$token&snapshot=${snapshot - 1}",
                    "page_token=$token&page_size=3",
                    "page_token=$token&include=split_offsets",
                )
            for (query in refused) {
                val response = client.get("$tablesUrl/small/scan/pages?$query")
                assertThat(response.status).describedAs(query).isEqualTo(HttpStatusCode.BadRequest)
                assertThat(
                    json.readTree(response.bodyAsText())["error"].asText(),
                ).describedAs(query).isEqualTo("bad_request")
            }
            // at_timestamp is refused by name, not as a token the snapshot resolver cannot read
            val withTimestamp =
                client.get(
                    "$tablesUrl/small/scan/pages?page_token=$token&at_timestamp=2026-01-01T00:00:00Z",
                )
            assertThat(withTimestamp.bodyAsText()).contains("at_timestamp cannot be sent with page_token")
            // the same request continues, with or without its page_size and snapshot
            for (query in listOf("page_token=$token", "page_token=$token&page_size=2&snapshot=$snapshot")) {
                assertThat(client.get("$tablesUrl/small/scan/pages?$query").status)
                    .describedAs(query)
                    .isEqualTo(HttpStatusCode.OK)
            }
            // the bounds of page_size
            for (query in listOf("page_size=1", "page_size=50000")) {
                assertThat(client.get("$tablesUrl/small/scan/pages?$query").status)
                    .describedAs(query)
                    .isEqualTo(HttpStatusCode.OK)
            }
        }

    @Test
    fun `a commit between pages is not seen, every page being at the first page snapshot`() =
        api { client ->
            val late = "s3://b/$catalog/growing/late.parquet"
            var committed = false
            val pages = mutableListOf<JsonNode>()
            var token: String? = null
            do {
                val tokenParam = token?.let { "&page_token=" + URLEncoder.encode(it, Charsets.UTF_8) } ?: ""
                val page =
                    json.readTree(
                        client.get("$tablesUrl/growing/scan/pages?page_size=1$tokenParam").bodyAsText(),
                    )
                pages.add(page)
                if (!committed) {
                    committed = true
                    client.commitTo("growing", listOf(late))
                }
                token = page["next_page_token"].takeUnless { it.isNull }?.asText()
            } while (token != null)
            val pinned = pages.map { it["snapshot_id"].asLong() }.toSet().single()
            val paths = pages.flatMap { it["files"].toList() }.map { it["data_file"]["path"].asText() }
            val atPin = json.readTree(client.get("$tablesUrl/growing/scan?snapshot=$pinned").bodyAsText())
            assertThat(paths).isEqualTo(atPin.map { it["data_file"]["path"].asText() }).hasSizeGreaterThanOrEqualTo(3)
            assertThat(paths).doesNotContain(late)
            // the head plan, unpaged, has it
            val head = json.readTree(client.get("$tablesUrl/growing/scan").bodyAsText())
            assertThat(head.map { it["data_file"]["path"].asText() }).contains(late)
        }

    @Test
    fun `each scan is counted by mode, and each refused token by reason`() {
        val registry = SimpleMeterRegistry().also { Metrics.bind(it) }

        fun served(mode: String) =
            registry.find("hoglake_scan_requests_total").tag("mode", mode).counter()?.count() ?: 0.0

        fun files(mode: String) = registry.find("hoglake_scan_files").tag("mode", mode).summary()?.totalAmount() ?: 0.0

        fun refused(reason: String) =
            registry.find("hoglake_scan_page_token_refusals_total").tag("reason", reason).counter()?.count() ?: 0.0
        try {
            api { client ->
                client.get("$tablesUrl/small/scan")
                val first = json.readTree(client.get("$tablesUrl/small/scan/pages?page_size=2").bodyAsText())
                val token = URLEncoder.encode(first["next_page_token"].asText(), Charsets.UTF_8)
                val snapshot = first["snapshot_id"].asLong()
                // pages of 2, 2 and 1 files: one first page, two continuations
                val second = json.readTree(client.get("$tablesUrl/small/scan/pages?page_token=$token").bodyAsText())
                val third = URLEncoder.encode(second["next_page_token"].asText(), Charsets.UTF_8)
                client.get("$tablesUrl/small/scan/pages?page_token=$third")
                val requests = listOf(served("unpaged"), served("first"), served("continuation"))
                assertThat(requests).containsExactly(1.0, 1.0, 2.0)
                assertThat(listOf(files("unpaged"), files("first"), files("continuation")))
                    .containsExactly(5.0, 2.0, 3.0)
                client.get("$tablesUrl/small/scan/pages?page_token=AAAA")
                client.get("$tablesUrl/small/scan/pages?page_token=$token&page_size=3")
                client.get("$tablesUrl/small/scan/pages?page_token=$token&snapshot=${snapshot - 1}")
                assertThat(refused("malformed") to refused("mismatch")).isEqualTo(1.0 to 2.0)
                // a snapshot expired since the first page
                client.commitTo("growing", listOf("s3://b/$catalog/growing/m.parquet"))
                val floor = floor()
                setFloor(snapshot + 1)
                try {
                    val expired = client.get("$tablesUrl/small/scan/pages?page_token=$token")
                    assertThat(expired.status).isEqualTo(HttpStatusCode.Gone)
                } finally {
                    setFloor(floor)
                }
                assertThat(refused("expired")).isEqualTo(1.0)
                // a refusal serves nothing
                assertThat(listOf(served("unpaged"), served("first"), served("continuation")))
                    .containsExactly(1.0, 1.0, 2.0)
            }
        } finally {
            Metrics.clear()
        }
    }

    @Test
    fun `HOGLAKE_SCAN_UNPAGED_MAX_FILES refuses a larger unpaged plan and names the paged one`() {
        val capped = App.build(Config(hydratorIntervalMs = 0, scanUnpagedMaxFiles = 4), db.jdbi)
        testApplication {
            application { capped.module(this) }
            val refused = client.get("$tablesUrl/small/scan")
            assertThat(refused.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            assertThat(refused.bodyAsText())
                .contains("exceeds maximum 4 files")
                .contains("HOGLAKE_SCAN_UNPAGED_MAX_FILES")
                .contains("GET .../scan/pages")
            val pages = client.pages("small", "page_size=50")
            assertThat(pages.single()["files"].size()).isEqualTo(5)
        }
    }

    @Test
    fun `partition and min_begin_snapshot filters work end to end on PostgreSQL`() {
        val suite = HogliteScanPagesFilterParityIntegrationTest()
        PgTestSupport.freshDatabase().use { fresh ->
            val store =
                PostgresCatalogStore(
                    CatalogService(fresh.jdbi),
                    CommitService(fresh.jdbi),
                    ScanService(fresh.jdbi),
                )
            suite.runFilterSuite(store, AlterService(fresh.jdbi))
        }
        val tinyLimits = ScanPageLimits(skipAllowance = 2, readBackChunk = 2)
        PgTestSupport.freshDatabase().use { fresh ->
            val store =
                PostgresCatalogStore(
                    CatalogService(fresh.jdbi),
                    CommitService(fresh.jdbi),
                    ScanService(fresh.jdbi, pageLimits = tinyLimits),
                )
            assertThat(suite.runSiblingSkipTest(store, AlterService(fresh.jdbi)))
                .containsExactly("target-1.parquet", "target-2.parquet")
        }
    }

    private fun floor(): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery("SELECT earliest_snapshot_id FROM hog_catalog WHERE name = :n")
                .bind("n", catalog).mapTo(Long::class.java).one()
        }

    private fun setFloor(floor: Long) =
        db.jdbi.useHandleUnchecked { h ->
            h.createUpdate("UPDATE hog_catalog SET earliest_snapshot_id = :f WHERE name = :n")
                .bind("f", floor).bind("n", catalog).execute()
        }

    private fun api(block: suspend ApplicationTestBuilder.(HttpClient) -> Unit) =
        testApplication {
            application { app.module(this) }
            block(client)
        }

    private suspend fun HttpClient.postJson(
        url: String,
        body: String,
    ): HttpResponse =
        post(url) {
            contentType(ContentType.Application.Json)
            setBody(body)
        }
}
