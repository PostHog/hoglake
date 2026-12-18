package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.databind.JsonNode
import com.posthog.hoglake.api.installAlterRoutes
import com.posthog.hoglake.api.installApiRoutes
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installScanRoutes
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.MetadataDbScanService
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.MetadataDbCatalogStore
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.OpenApiResponseAssertions.bodyMatchingSpec
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.wireObjectMapper
import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertAll
import java.net.URLEncoder

/**
 * `GET .../scan/pages` with `partition` and `min_begin_snapshot` filters on
 * BOTH PostgreSQL and Hoglite: exact wire parity, live deletion vector
 * preservation, inclusive `begin_snapshot >= min_begin_snapshot` boundary,
 * combined multi-page keyset pagination, continuation token validation,
 * sibling-table isolation, and 400/422 refusals.
 */
@Tag("integration")
class HogliteScanPagesFilterParityIntegrationTest {
    private val json = wireObjectMapper()

    @Test
    fun `scan page filters agree across PostgreSQL and Hoglite`() {
        HogliteConformanceEngine().use { engine ->
            PgTestSupport.freshDatabase().use { db ->
                val postgres =
                    PostgresCatalogStore(
                        CatalogService(db.jdbi),
                        CommitService(db.jdbi),
                        ScanService(db.jdbi),
                    )
                val pg = runFilterSuite(postgres, AlterService(db.jdbi))
                val lite = runFilterSuite(engine.store, engine.store.altersBackend())
                assertAll(
                    pg.map { (name, expected) ->
                        { assertThat(lite.getValue(name)).describedAs(name).isEqualTo(expected) }
                    },
                )
            }
        }
    }

    @Test
    fun `partition filter skips sibling table files across pages without looping on both stores`() {
        val tinyLimits = ScanPageLimits(skipAllowance = 2, readBackChunk = 2)
        HogliteConformanceEngine().use { engine ->
            PgTestSupport.freshDatabase().use { db ->
                val postgres =
                    PostgresCatalogStore(
                        CatalogService(db.jdbi),
                        CommitService(db.jdbi),
                        ScanService(db.jdbi, pageLimits = tinyLimits),
                    )
                val liteStore =
                    MetadataDbCatalogStore(
                        db = engine.db,
                        lifecycle =
                            HogliteCatalogLifecycle(
                                db = engine.db,
                                dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                            ),
                        scan = MetadataDbScanService(engine.db, pageLimits = tinyLimits),
                    )
                val pg = runSiblingSkipTest(postgres, AlterService(db.jdbi))
                val lite = runSiblingSkipTest(liteStore, liteStore.altersBackend())
                assertThat(pg).containsExactly("target-1.parquet", "target-2.parquet")
                assertThat(lite).isEqualTo(pg)
            }
        }
    }

    internal fun runFilterSuite(
        store: CatalogStore,
        alter: AlterBackend,
    ): Map<String, JsonNode> {
        val catalog = "scanfilterparity"
        val path = "s3://hoglake-it/$catalog"
        val base = "/v1/catalogs/$catalog"
        val tableUrl = "$base/namespaces/ns/tables/events"
        val plainUrl = "$base/namespaces/ns/tables/plain"
        val results = linkedMapOf<String, JsonNode>()
        store.createCatalog(catalog, path)

        testApplication {
            application {
                val selector = CatalogStoreSelector(store)
                install(StatusPages) { installErrorMapping() }
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                installApiRoutes(selector)
                installScanRoutes(selector)
                installAlterRoutes(alter, selector)
            }

            client.postJson("$base/namespaces", """{"name":"ns"}""", status = HttpStatusCode.Created)
            val created =
                client.postJson(
                    "$base/namespaces/ns/tables",
                    """
                    {"name":"events","columns":[
                      {"name":"day","type":"string"},
                      {"name":"grp","type":"string"},
                      {"name":"id","type":"long"}]}
                    """.trimIndent(),
                    status = HttpStatusCode.Created,
                )
            val cols = created["columns"]
            val dayFieldId = cols[0]["field_id"].asLong()
            val grpFieldId = cols[1]["field_id"].asLong()
            val specSnap =
                client.postJson(
                    "$tableUrl/alter",
                    """
                    {"ops":[{"op":"set_partition_spec","fields":[
                      {"source_field_id":$dayFieldId,"transform":"identity"},
                      {"source_field_id":$grpFieldId,"transform":"identity"}]}]}
                    """.trimIndent(),
                )["snapshot_id"].asLong()

            // An unpartitioned table for out-of-range partition key validation.
            client.postJson(
                "$base/namespaces/ns/tables",
                """{"name":"plain","columns":[{"name":"id","type":"long"}]}""",
                status = HttpStatusCode.Created,
            )

            suspend fun appendPartitioned(
                readSnap: Long,
                files: List<Triple<String, String, String>>,
            ): Long {
                val fileJson =
                    files.joinToString(",") { (name, day, grp) ->
                        """{"path":"$path/$name","record_count":10,"file_size_bytes":100,""" +
                            """"partition_values":["$day","$grp"]}"""
                    }
                val body =
                    """{"read_snapshot":$readSnap,"appends":""" +
                        """[{"namespace":"ns","table":"events","files":[$fileJson]}]}"""
                return client.postJson("$base/commit", body)["snapshot_id"].asLong()
            }

            val s1 =
                appendPartitioned(
                    specSnap,
                    listOf(
                        Triple("d1-g1-s1.parquet", "20697", "g1"),
                        Triple("d1-g2-s1.parquet", "20697", "g2"),
                    ),
                )
            val s2 =
                appendPartitioned(
                    s1,
                    listOf(
                        Triple("d2-g1-s2.parquet", "20698", "g1"),
                        Triple("d2-g2-s2-a.parquet", "20698", "g2"),
                        Triple("d2-g2-s2-b.parquet", "20698", "g2"),
                    ),
                )
            val s3 =
                appendPartitioned(
                    s2,
                    listOf(
                        Triple("d2-g2-s3.parquet", "20698", "g2"),
                        Triple("d1-g2-s3.parquet", "20697", "g2"),
                    ),
                )

            // Attach live deletion vectors to one s1 file and one s2 file (both in g2).
            val allFiles = client.get("$tableUrl/scan?snapshot=$s3").jsonBody("planScan")
            val byName =
                allFiles.associateBy { it["data_file"]["path"].asText().substringAfterLast("/") }
            val s1DvTargetId = byName.getValue("d1-g2-s1.parquet")["data_file"]["data_file_id"].asLong()
            val s2DvTargetId = byName.getValue("d2-g2-s2-a.parquet")["data_file"]["data_file_id"].asLong()
            val dvSnap =
                client.postJson(
                    "$base/commit",
                    """
                    {"read_snapshot":$s3,"deletes":[{"namespace":"ns","table":"events","files":[
                      {"data_file_id":$s1DvTargetId,"path":"$path/dv-s1.puffin","delete_count":2,"file_size_bytes":32},
                      {"data_file_id":$s2DvTargetId,"path":"$path/dv-s2.puffin","delete_count":4,"file_size_bytes":64}]}]}
                    """.trimIndent(),
                )["snapshot_id"].asLong()

            suspend fun drainPages(
                url: String,
                query: String,
            ): List<JsonNode> {
                val pages = mutableListOf<JsonNode>()
                var token: String? = null
                do {
                    check(pages.size < 100) { "scan did not terminate for $query" }
                    val sep = if (query.isEmpty()) "" else "&"
                    val tokPart = token?.let { "${sep}page_token=" + URLEncoder.encode(it, Charsets.UTF_8) } ?: ""
                    val fullQuery = "$query$tokPart"
                    val res = client.get(if (fullQuery.isEmpty()) url else "$url?$fullQuery")
                    val page = res.jsonBody("planScanPages")
                    pages.add(page)
                    token = page["next_page_token"].takeUnless { it.isNull }?.asText()
                } while (token != null)
                return pages
            }

            fun fileNames(pages: List<JsonNode>): List<String> =
                pages.flatMap { it["files"].toList() }.map {
                    it["data_file"]["path"].asText().substringAfterLast("/")
                }

            fun dvPaths(pages: List<JsonNode>): Map<String, String?> =
                pages.flatMap { it["files"].toList() }.associate { entry ->
                    entry["data_file"]["path"].asText().substringAfterLast("/") to
                        entry["delete_file"]?.takeUnless { it.isNull }?.get("path")?.asText()?.substringAfterLast("/")
                }

            fun concatFiles(pages: List<JsonNode>): JsonNode =
                json.createArrayNode().apply { pages.flatMap { it["files"].toList() }.forEach(::add) }

            // 1. Single-key partition filter with live DV preserved.
            val day2Pages = drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&page_size=2&partition=0:20698")
            assertThat(fileNames(day2Pages))
                .containsExactly("d2-g1-s2.parquet", "d2-g2-s2-a.parquet", "d2-g2-s2-b.parquet", "d2-g2-s3.parquet")
            assertThat(dvPaths(day2Pages)).isEqualTo(
                mapOf(
                    "d2-g1-s2.parquet" to null,
                    "d2-g2-s2-a.parquet" to "dv-s2.puffin",
                    "d2-g2-s2-b.parquet" to null,
                    "d2-g2-s3.parquet" to null,
                ),
            )
            results["partition single key"] = concatFiles(day2Pages)

            // 2. Multi-key partition filter ANDed across multiple pages with live DV preserved.
            val multiKeyPages =
                drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&page_size=1&partition=0:20698&partition=1:g2")
            assertThat(multiKeyPages.map { it["files"].size() }).containsExactly(1, 1, 1)
            assertThat(fileNames(multiKeyPages))
                .containsExactly("d2-g2-s2-a.parquet", "d2-g2-s2-b.parquet", "d2-g2-s3.parquet")
            assertThat(dvPaths(multiKeyPages)["d2-g2-s2-a.parquet"]).isEqualTo("dv-s2.puffin")
            results["partition multi key"] = concatFiles(multiKeyPages)

            // 3. No-match partition filter returns empty page with null next_page_token.
            val noMatch = drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&partition=1:nobody")
            assertThat(noMatch).hasSize(1)
            assertThat(noMatch.single()["files"]).isEmpty()
            assertThat(noMatch.single()["next_page_token"].isNull).isTrue()
            results["partition no match"] = concatFiles(noMatch)

            // 4. min_begin_snapshot boundary test: == s2 included, < s2 (s1) excluded, > s2 (s3) included, DV preserved.
            val minS2Pages =
                drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&page_size=2&min_begin_snapshot=$s2")
            assertThat(fileNames(minS2Pages)).containsExactly(
                "d2-g1-s2.parquet",
                "d2-g2-s2-a.parquet",
                "d2-g2-s2-b.parquet",
                "d2-g2-s3.parquet",
                "d1-g2-s3.parquet",
            )
            assertThat(dvPaths(minS2Pages)["d2-g2-s2-a.parquet"]).isEqualTo("dv-s2.puffin")
            // Boundary s3: excludes s1 and s2, includes exact s3.
            val minS3Pages =
                drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&page_size=1&min_begin_snapshot=$s3")
            assertThat(fileNames(minS3Pages)).containsExactly("d2-g2-s3.parquet", "d1-g2-s3.parquet")
            // min_begin_snapshot=0 includes every visible file (including s1 and its DV).
            val minZeroPages =
                drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&page_size=3&min_begin_snapshot=0")
            assertThat(fileNames(minZeroPages)).hasSize(7)
            assertThat(dvPaths(minZeroPages)["d1-g2-s1.parquet"]).isEqualTo("dv-s1.puffin")
            assertThat(dvPaths(minZeroPages)["d2-g2-s2-a.parquet"]).isEqualTo("dv-s2.puffin")
            // min_begin_snapshot > snapshot returns an empty page (200 OK).
            val minFuturePages =
                drainPages("$tableUrl/scan/pages", "snapshot=$dvSnap&min_begin_snapshot=${dvSnap + 10}")
            assertThat(minFuturePages).hasSize(1)
            assertThat(minFuturePages.single()["files"]).isEmpty()
            assertThat(minFuturePages.single()["next_page_token"].isNull).isTrue()
            results["min_begin_snapshot s2"] = concatFiles(minS2Pages)
            results["min_begin_snapshot s3"] = concatFiles(minS3Pages)
            results["min_begin_snapshot zero"] = concatFiles(minZeroPages)

            // 5. Combined partition + min_begin_snapshot across multiple pages, with live DV preserved.
            val combinedPages =
                drainPages(
                    "$tableUrl/scan/pages",
                    "snapshot=$dvSnap&page_size=1&partition=1:g2&min_begin_snapshot=$s2",
                )
            assertThat(fileNames(combinedPages))
                .containsExactly("d2-g2-s2-a.parquet", "d2-g2-s2-b.parquet", "d2-g2-s3.parquet", "d1-g2-s3.parquet")
            assertThat(dvPaths(combinedPages)["d2-g2-s2-a.parquet"]).isEqualTo("dv-s2.puffin")
            assertThat(fileNames(combinedPages)).doesNotContain("d1-g2-s1.parquet")
            results["combined partition and min_begin_snapshot"] = concatFiles(combinedPages)

            // 6. Continuation key-order independence: page 1 sends 0 then 1, page 2 sends 1 then 0.
            val p1 =
                client.get("$tableUrl/scan/pages?snapshot=$dvSnap&page_size=1&partition=0:20698&partition=1:g2")
                    .jsonBody("planScanPages")
            val tok = URLEncoder.encode(p1["next_page_token"].asText(), Charsets.UTF_8)
            val p2Reordered =
                client.get("$tableUrl/scan/pages?page_token=$tok&partition=1:g2&partition=0:20698")
                    .jsonBody("planScanPages")
            assertThat(p2Reordered["files"]).hasSize(1)
            assertThat(p2Reordered["files"][0]["data_file"]["path"].asText())
                .endsWith("d2-g2-s2-b.parquet")

            // 7. Continuation mismatch refusals -> 400 bad_request.
            val minP1 =
                client.get("$tableUrl/scan/pages?snapshot=$dvSnap&page_size=1&min_begin_snapshot=$s2")
                    .jsonBody("planScanPages")
            val minTok = URLEncoder.encode(minP1["next_page_token"].asText(), Charsets.UTF_8)
            val unfilteredP1 =
                client.get("$tableUrl/scan/pages?snapshot=$dvSnap&page_size=1")
                    .jsonBody("planScanPages")
            val unfilteredTok = URLEncoder.encode(unfilteredP1["next_page_token"].asText(), Charsets.UTF_8)
            val mismatched =
                listOf(
                    // omitted partition
                    "page_token=$tok",
                    // dropped second key
                    "page_token=$tok&partition=0:20698",
                    // changed partition value
                    "page_token=$tok&partition=0:20698&partition=1:g1",
                    // added min_begin_snapshot
                    "page_token=$tok&partition=0:20698&partition=1:g2&min_begin_snapshot=$s2",
                    // omitted min_begin_snapshot
                    "page_token=$minTok",
                    // changed min_begin_snapshot
                    "page_token=$minTok&min_begin_snapshot=$s3",
                    // added partition
                    "page_token=$minTok&min_begin_snapshot=$s2&partition=0:20698",
                    // added partition to unfiltered token
                    "page_token=$unfilteredTok&partition=0:20698",
                    // added min_begin_snapshot to unfiltered token
                    "page_token=$unfilteredTok&min_begin_snapshot=$s2",
                )
            for (q in mismatched) {
                val resp = client.get("$tableUrl/scan/pages?$q")
                assertThat(resp.status).describedAs(q).isEqualTo(HttpStatusCode.BadRequest)
                assertThat(json.readTree(resp.bodyAsText())["error"].asText())
                    .describedAs(q)
                    .isEqualTo("bad_request")
            }

            // 8. Malformed / duplicate query params -> 400 bad_request.
            val bad400 =
                listOf(
                    "min_begin_snapshot=-1",
                    "min_begin_snapshot=abc",
                    "min_begin_snapshot=",
                    "min_begin_snapshot=%2B1",
                    "min_begin_snapshot=%201",
                    "min_begin_snapshot=9223372036854775808",
                    "min_begin_snapshot=1&min_begin_snapshot=1",
                    "partition=notanumber",
                    "partition=abc:20698",
                    "partition=-1:20698",
                    "partition=%2B0:20698",
                    "partition=0:20697&partition=0:20698",
                )
            for (q in bad400) {
                val resp = client.get("$tableUrl/scan/pages?$q")
                assertThat(resp.status).describedAs(q).isEqualTo(HttpStatusCode.BadRequest)
                assertThat(json.readTree(resp.bodyAsText())["error"].asText())
                    .describedAs(q)
                    .isEqualTo("bad_request")
            }

            // 9. Out-of-range partition key_index (and unpartitioned table) -> 422.
            val outOfRange = client.get("$tableUrl/scan/pages?partition=5:20698")
            assertThat(outOfRange.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
            val unpartitioned = client.get("$plainUrl/scan/pages?partition=0:20698")
            assertThat(unpartitioned.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
        }
        return results
    }

    internal fun runSiblingSkipTest(
        store: CatalogStore,
        alter: AlterBackend,
    ): List<String> {
        val catalog = "siblingskip"
        val path = "s3://hoglake-it/$catalog"
        val base = "/v1/catalogs/$catalog"
        store.createCatalog(catalog, path)
        val collected = mutableListOf<String>()

        testApplication {
            application {
                val selector = CatalogStoreSelector(store)
                install(StatusPages) { installErrorMapping() }
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                installApiRoutes(selector)
                installScanRoutes(selector)
                installAlterRoutes(alter, selector)
            }

            client.postJson("$base/namespaces", """{"name":"ns"}""", status = HttpStatusCode.Created)
            var head = 0L
            for (name in listOf("sibling", "target")) {
                val created =
                    client.postJson(
                        "$base/namespaces/ns/tables",
                        """{"name":"$name","columns":[{"name":"day","type":"string"}]}""",
                        status = HttpStatusCode.Created,
                    )
                val fid = created["columns"][0]["field_id"].asLong()
                head =
                    client.postJson(
                        "$base/namespaces/ns/tables/$name/alter",
                        """{"ops":[{"op":"set_partition_spec",""" +
                            """"fields":[{"source_field_id":$fid,"transform":"identity"}]}]}""",
                    )["snapshot_id"].asLong()
            }
            // Seed 6 files into `sibling` with key 0 = "shared" BEFORE `target`'s 2 files, so
            // `sibling`'s data_file_ids precede `target`'s in hog_file_partition_value_lookup and
            // force empty skip-allowance pages on `target`.
            val sibFiles =
                (1..6).joinToString(",") { i ->
                    """{"path":"$path/sib-$i.parquet","record_count":1,""" +
                        """"file_size_bytes":10,"partition_values":["shared"]}"""
                }
            head =
                client.postJson(
                    "$base/commit",
                    """{"read_snapshot":$head,"appends":""" +
                        """[{"namespace":"ns","table":"sibling","files":[$sibFiles]}]}""",
                )["snapshot_id"].asLong()
            val targetFiles =
                (1..2).joinToString(",") { i ->
                    """{"path":"$path/target-$i.parquet","record_count":1,""" +
                        """"file_size_bytes":10,"partition_values":["shared"]}"""
                }
            head =
                client.postJson(
                    "$base/commit",
                    """{"read_snapshot":$head,"appends":""" +
                        """[{"namespace":"ns","table":"target","files":[$targetFiles]}]}""",
                )["snapshot_id"].asLong()

            var token: String? = null
            var pages = 0
            var sawEmptyIntermediate = false
            do {
                check(pages++ < 50) { "paging loop did not terminate" }
                val tokPart = token?.let { "&page_token=" + URLEncoder.encode(it, Charsets.UTF_8) } ?: ""
                val url =
                    "$base/namespaces/ns/tables/target/scan/pages" +
                        "?snapshot=$head&page_size=2&partition=0:shared$tokPart"
                val page = client.get(url).jsonBody("planScanPages")
                val next = page["next_page_token"].takeUnless { it.isNull }?.asText()
                if (page["files"].isEmpty && next != null) sawEmptyIntermediate = true
                page["files"].forEach { collected += it["data_file"]["path"].asText().substringAfterLast("/") }
                token = next
            } while (token != null)
            assertThat(sawEmptyIntermediate).isTrue()
        }
        return collected
    }

    private suspend fun HttpClient.postJson(
        url: String,
        body: String,
        status: HttpStatusCode = HttpStatusCode.OK,
    ): JsonNode {
        val response =
            post(url) {
                contentType(ContentType.Application.Json)
                setBody(body)
            }
        assertThat(response.status).describedAs(response.bodyAsText()).isEqualTo(status)
        return json.readTree(response.bodyAsText())
    }

    private suspend fun HttpResponse.jsonBody(operationId: String): JsonNode {
        assertThat(status).describedAs(bodyAsText()).isEqualTo(HttpStatusCode.OK)
        return json.readTree(bodyMatchingSpec(operationId))
    }
}
