package com.posthog.hoglake.commit

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.testing.OpenApiResponseAssertions.bodyMatchingSpec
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
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.time.Instant
import java.util.UUID

/**
 * End-to-end PostgreSQL fast-path (`CommitService` + `CommitTail` + `ScanService`
 * + `DeleteFileReadRepo`) and HTTP/OpenAPI wire tests for `purge_by` on deletion
 * vectors across `/commit/deletes/prepared`, `/commit/prepared`, `/scan`,
 * `/scan/pages`, and `/changes`.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DeleteFilePurgeByIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val app = App.build(Config(hydratorIntervalMs = 0), db.jdbi)
    private val json = ObjectMapper()

    private val catalog = "purgeby"
    private val baseUrl = "/v1/catalogs/$catalog"
    private val tablesUrl = "$baseUrl/namespaces/ns/tables"

    private val t1 = Instant.parse("2027-01-10T00:00:00Z")
    private val t2 = Instant.parse("2027-01-20T00:00:00Z")
    private val t3 = Instant.parse("2027-01-30T00:00:00Z")

    @BeforeAll
    fun seed() =
        api { client ->
            val catResp =
                client.postJson("/v1/catalogs", """{"name": "$catalog", "data_path": "s3://b/$catalog"}""")
            assertThat(catResp.status).isEqualTo(HttpStatusCode.Created)
            val nsResp = client.postJson("$baseUrl/namespaces", """{"name": "ns"}""")
            assertThat(nsResp.status).isEqualTo(HttpStatusCode.Created)
        }

    @AfterAll
    fun tearDown() = db.close()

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

    private suspend fun body(response: HttpResponse): JsonNode = json.readTree(response.bodyAsText())

    private suspend fun createTable(
        client: HttpClient,
        name: String,
    ): String {
        val resp =
            client.postJson(
                tablesUrl,
                """{"name": "$name", "columns": [{"name": "id", "type": "long"}]}""",
            )
        assertThat(resp.status).describedAs(resp.bodyAsText()).isEqualTo(HttpStatusCode.Created)
        return body(resp)["table_uuid"].asText()
    }

    private suspend fun scanByFileId(
        client: HttpClient,
        table: String,
        snapshot: Long? = null,
    ): Map<Long, JsonNode> {
        val q = snapshot?.let { "?snapshot=$it" } ?: ""
        val node = json.readTree(client.get("$tablesUrl/$table/scan$q").bodyMatchingSpec("planScan"))
        return node.associateBy { it["data_file"]["data_file_id"].asLong() }
    }

    @Test
    fun `commit deletes prepared carries forward minimum purge_by and exposes it on scan and changes`() =
        api { client ->
            val table = "events_dvs"
            val tableUuid = createTable(client, table)

            val appendResp =
                client.postJson(
                    "$baseUrl/commit/prepared",
                    """
                    {
                      "idempotency_key": "${UUID.randomUUID()}",
                      "appends": [{
                        "namespace": "ns",
                        "table": "$table",
                        "expected_table_uuid": "$tableUuid",
                        "files": [
                          {"path": "s3://b/$catalog/data/ns/$table/f1.parquet", "record_count": 100, "file_size_bytes": 1000},
                          {"path": "s3://b/$catalog/data/ns/$table/f2.parquet", "record_count": 100, "file_size_bytes": 1000},
                          {"path": "s3://b/$catalog/data/ns/$table/f3.parquet", "record_count": 100, "file_size_bytes": 1000},
                          {"path": "s3://b/$catalog/data/ns/$table/f4.parquet", "record_count": 100, "file_size_bytes": 1000},
                          {"path": "s3://b/$catalog/data/ns/$table/f5.parquet", "record_count": 100, "file_size_bytes": 1000}
                        ]
                      }]
                    }
                    """.trimIndent(),
                )
            assertThat(appendResp.status).describedAs(appendResp.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val baseSnap = body(appendResp)["snapshot_id"].asLong()

            val byName =
                scanByFileId(client, table, baseSnap).values.associateBy {
                    it["data_file"]["path"].asText().substringAfterLast('/')
                }
            val f1 = byName.getValue("f1.parquet")["data_file"]["data_file_id"].asLong()
            val f2 = byName.getValue("f2.parquet")["data_file"]["data_file_id"].asLong()
            val f3 = byName.getValue("f3.parquet")["data_file"]["data_file_id"].asLong()
            val f4 = byName.getValue("f4.parquet")["data_file"]["data_file_id"].asLong()
            val f5 = byName.getValue("f5.parquet")["data_file"]["data_file_id"].asLong()

            suspend fun deleteCommit(
                readSnap: Long,
                filesJson: String,
                key: UUID = UUID.randomUUID(),
            ): HttpResponse =
                client.postJson(
                    "$baseUrl/commit/deletes/prepared",
                    """
                    {
                      "read_snapshot": $readSnap,
                      "idempotency_key": "$key",
                      "deletes": [{
                        "namespace": "ns",
                        "table": "$table",
                        "expected_table_uuid": "$tableUuid",
                        "files": [$filesJson]
                      }]
                    }
                    """.trimIndent(),
                )

            fun dvJson(
                fid: Long,
                tag: String,
                count: Long,
                purgeByWire: String? = null,
            ): String {
                val purgeField = purgeByWire?.let { """, "purge_by": "$it"""" } ?: ""
                val path = "s3://b/$catalog/data/ns/$table/dv-$tag-$fid.puffin"
                return """{"data_file_id": $fid, "path": "$path", "delete_count": $count, """ +
                    """"file_size_bytes": 64$purgeField}"""
            }

            // Round 1: initial DVs (includes non-UTC offset normalization on f3).
            val r1Key = UUID.randomUUID()
            val r1 =
                deleteCommit(
                    baseSnap,
                    listOf(
                        dvJson(f1, "r1", 1, null),
                        dvJson(f2, "r1", 1, t2.toString()),
                        dvJson(f3, "r1", 1, "2027-01-10T02:00:00+02:00"),
                        dvJson(f4, "r1", 1, t1.toString()),
                        dvJson(f5, "r1", 1, t2.toString()),
                    ).joinToString(","),
                    key = r1Key,
                )
            assertThat(r1.status).describedAs(r1.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val s1 = body(r1)["snapshot_id"].asLong()

            // Verify omitted on wire when null, normalized to UTC when set.
            val scan1 = scanByFileId(client, table, s1)
            assertThat(scan1.getValue(f1)["delete_file"].has("purge_by")).isFalse()
            assertThat(Instant.parse(scan1.getValue(f2)["delete_file"]["purge_by"].asText())).isEqualTo(t2)
            assertThat(Instant.parse(scan1.getValue(f3)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(scan1.getValue(f4)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(scan1.getValue(f5)["delete_file"]["purge_by"].asText())).isEqualTo(t2)

            // Idempotency key reuse with a different purge_by is refused with 422.
            val badReplay =
                deleteCommit(
                    baseSnap,
                    listOf(
                        dvJson(f1, "r1", 1, t3.toString()),
                        dvJson(f2, "r1", 1, t2.toString()),
                        dvJson(f3, "r1", 1, "2027-01-10T02:00:00+02:00"),
                        dvJson(f4, "r1", 1, t1.toString()),
                        dvJson(f5, "r1", 1, t2.toString()),
                    ).joinToString(","),
                    key = r1Key,
                )
            assertThat(badReplay.status).isEqualTo(HttpStatusCode.UnprocessableEntity)

            // Round 2: all four replacement cases + chain step 2.
            val r2 =
                deleteCommit(
                    s1,
                    listOf(
                        // null -> null => omitted
                        dvJson(f1, "r2", 2, null),
                        // T2 -> T1 (earlier wins) => T1
                        dvJson(f2, "r2", 2, t1.toString()),
                        // T1 -> T2 (earlier retained) => T1
                        dvJson(f3, "r2", 2, t2.toString()),
                        // T1 -> null (never cleared) => T1
                        dvJson(f4, "r2", 2, null),
                        // chain step 2: T2 -> T1 => T1
                        dvJson(f5, "r2", 2, t1.toString()),
                    ).joinToString(","),
                )
            assertThat(r2.status).describedAs(r2.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val s2 = body(r2)["snapshot_id"].asLong()

            val scan2 = scanByFileId(client, table, s2)
            assertThat(scan2.getValue(f1)["delete_file"].has("purge_by")).isFalse()
            assertThat(Instant.parse(scan2.getValue(f2)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(scan2.getValue(f3)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(scan2.getValue(f4)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(scan2.getValue(f5)["delete_file"]["purge_by"].asText())).isEqualTo(t1)

            // Round 3: null -> T2 on f1, and chain step 3: T1 -> T3 on f5.
            val r3 =
                deleteCommit(
                    s2,
                    listOf(
                        dvJson(f1, "r3", 3, t2.toString()),
                        dvJson(f5, "r3", 3, t3.toString()),
                    ).joinToString(","),
                )
            assertThat(r3.status).describedAs(r3.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val s3 = body(r3)["snapshot_id"].asLong()

            // Round 4: chain step 4: T1 -> null on f5 retains T1.
            val r4 = deleteCommit(s3, dvJson(f5, "r4", 4, null))
            assertThat(r4.status).describedAs(r4.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val s4 = body(r4)["snapshot_id"].asLong()

            // Validate /scan/pages against OpenAPI spec.
            val pageNode =
                json.readTree(
                    client.get("$tablesUrl/$table/scan/pages?snapshot=$s4").bodyMatchingSpec("planScanPages"),
                )
            val pageById = pageNode["files"].associateBy { it["data_file"]["data_file_id"].asLong() }
            assertThat(Instant.parse(pageById.getValue(f1)["delete_file"]["purge_by"].asText())).isEqualTo(t2)
            assertThat(Instant.parse(pageById.getValue(f2)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(pageById.getValue(f3)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(pageById.getValue(f4)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
            assertThat(Instant.parse(pageById.getValue(f5)["delete_file"]["purge_by"].asText())).isEqualTo(t1)

            // Validate /changes against OpenAPI spec and verify each DV registration carries its effective purge_by.
            val changesNode =
                json.readTree(
                    client.get("$tablesUrl/$table/changes?from_snapshot=$baseSnap&to_snapshot=$s4")
                        .bodyMatchingSpec("getChanges"),
                )
            val dvChangesByPath =
                changesNode["delete_files"].associateBy { it["path"].asText().substringAfterLast('/') }
            assertThat(dvChangesByPath.getValue("dv-r1-$f1.puffin").has("purge_by")).isFalse()
            assertThat(Instant.parse(dvChangesByPath.getValue("dv-r3-$f1.puffin")["purge_by"].asText()))
                .isEqualTo(t2)
            assertThat(Instant.parse(dvChangesByPath.getValue("dv-r1-$f2.puffin")["purge_by"].asText()))
                .isEqualTo(t2)
            assertThat(Instant.parse(dvChangesByPath.getValue("dv-r2-$f2.puffin")["purge_by"].asText()))
                .isEqualTo(t1)
            assertThat(Instant.parse(dvChangesByPath.getValue("dv-r2-$f4.puffin")["purge_by"].asText()))
                .isEqualTo(t1)
            assertThat(Instant.parse(dvChangesByPath.getValue("dv-r4-$f5.puffin")["purge_by"].asText()))
                .isEqualTo(t1)

            // Out-of-range purge_by returns 422.
            val outOfRange = deleteCommit(s4, dvJson(f1, "bad", 4, "+10000-01-01T00:00:00Z"))
            assertThat(outOfRange.status).isEqualTo(HttpStatusCode.UnprocessableEntity)
        }

    @Test
    fun `commit prepared append plus full-file DV honours purge_by and carries forward minimum`() =
        api { client ->
            val table = "events_prepared_fallback"
            val tableUuid = createTable(client, table)

            val r0 =
                client.postJson(
                    "$baseUrl/commit/prepared",
                    """
                    {
                      "idempotency_key": "${UUID.randomUUID()}",
                      "appends": [{
                        "namespace": "ns",
                        "table": "$table",
                        "expected_table_uuid": "$tableUuid",
                        "files": [
                          {"path": "s3://b/$catalog/data/ns/$table/orig.parquet", "record_count": 50, "file_size_bytes": 500}
                        ]
                      }]
                    }
                    """.trimIndent(),
                )
            assertThat(r0.status).isEqualTo(HttpStatusCode.OK)
            val s0 = body(r0)["snapshot_id"].asLong()
            val origFileId = scanByFileId(client, table, s0).keys.single()

            // First partial DV sets purge_by = t1.
            val r1 =
                client.postJson(
                    "$baseUrl/commit/deletes/prepared",
                    """
                    {
                      "read_snapshot": $s0,
                      "idempotency_key": "${UUID.randomUUID()}",
                      "deletes": [{
                        "namespace": "ns",
                        "table": "$table",
                        "expected_table_uuid": "$tableUuid",
                        "files": [{
                          "data_file_id": $origFileId,
                          "path": "s3://b/$catalog/data/ns/$table/dv-partial.puffin",
                          "delete_count": 10,
                          "file_size_bytes": 64,
                          "purge_by": "$t1"
                        }]
                      }]
                    }
                    """.trimIndent(),
                )
            assertThat(r1.status).isEqualTo(HttpStatusCode.OK)
            val s1 = body(r1)["snapshot_id"].asLong()

            // Fallback rewrite via /commit/prepared: append replacement + full-file DV with later purge_by (t3)
            // must carry forward the earlier deadline t1.
            val r2 =
                client.postJson(
                    "$baseUrl/commit/prepared",
                    """
                    {
                      "read_snapshot": $s1,
                      "idempotency_key": "${UUID.randomUUID()}",
                      "appends": [{
                        "namespace": "ns",
                        "table": "$table",
                        "expected_table_uuid": "$tableUuid",
                        "files": [
                          {"path": "s3://b/$catalog/data/ns/$table/rewritten.parquet", "record_count": 40, "file_size_bytes": 400}
                        ]
                      }],
                      "deletes": [{
                        "namespace": "ns",
                        "table": "$table",
                        "expected_table_uuid": "$tableUuid",
                        "files": [{
                          "data_file_id": $origFileId,
                          "path": "s3://b/$catalog/data/ns/$table/dv-full.puffin",
                          "delete_count": 50,
                          "file_size_bytes": 128,
                          "purge_by": "$t3"
                        }]
                      }]
                    }
                    """.trimIndent(),
                )
            assertThat(r2.status).describedAs(r2.bodyAsText()).isEqualTo(HttpStatusCode.OK)
            val s2 = body(r2)["snapshot_id"].asLong()

            val scan2 = scanByFileId(client, table, s2)
            assertThat(Instant.parse(scan2.getValue(origFileId)["delete_file"]["purge_by"].asText())).isEqualTo(t1)
        }
}
