package com.posthog.hoglake.observability

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.App
import com.posthog.hoglake.Config
import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.testing.JsonLogCapture
import com.posthog.hoglake.testing.PgTestSupport
import io.ktor.client.request.HttpRequestBuilder
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.engine.connector
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondOutputStream
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.Socket
import java.security.interfaces.ECPublicKey
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * One request's records, joined on `(pod_uid, server_request_id)` through the
 * real `App.module`: the access line, the operation line that names the table,
 * and the audit line that says whether a commit published or was replayed.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RequestTraceIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val app =
        App.build(
            Config(
                hydratorIntervalMs = 0,
                metricsIntervalMs = 0,
                maintenanceSummaryIntervalMs = 0,
                podUid = POD_UID,
            ),
            db.jdbi,
        )
    private val json = ObjectMapper()
    private val pair = TestTokens.keyPair()
    private val token = TestTokens.mint(pair, TestTokens.tenantClaims())
    private val enforce =
        AuthService(
            AuthMode.ENFORCE,
            JwtVerifier(
                TestTokens.ISSUER,
                TestTokens.AUDIENCE,
                StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                predicateFields = setOf("team_id"),
            ) { 1_700_000_100L },
        )
    private val access = JsonLogCapture(ACCESS_LOGGER_NAME)
    private val operations = JsonLogCapture(OPERATION_LOGGER_NAME)
    private val audit = JsonLogCapture(Audit.LOGGER_NAME)
    private val streams = listOf(access, operations, audit)
    private lateinit var tableUuid: UUID

    @BeforeAll
    fun seed() {
        val catalogs = CatalogService(db.jdbi)
        catalogs.createCatalog("lake", "s3://bucket/lake")
        catalogs.createNamespace("lake", "ns")
        tableUuid = catalogs.createTable("lake", "ns", "events", listOf(ColumnDef("id", ColType.LONG))).tableUuid
    }

    @BeforeEach
    fun clear() = streams.forEach { it.clear() }

    @AfterAll
    fun close() {
        streams.forEach { it.close() }
        app.close()
        db.close()
    }

    private fun api(block: suspend ApplicationTestBuilder.() -> Unit) =
        testApplication {
            application { app.module(this, enforce) }
            block()
        }

    private fun HttpRequestBuilder.asCaller() {
        header(HttpHeaders.Authorization, "Bearer $token")
        header(REQUEST_ID_HEADER, CALLER_ID)
        // Not a header this server reads: a caller cannot choose the server's id.
        header("X-Server-Request-Id", CALLER_ID)
    }

    private suspend fun ApplicationTestBuilder.append(
        key: UUID,
        path: String,
        files: Int = 1,
    ): HttpResponse =
        client.post("/v1/catalogs/lake/commit/prepared") {
            asCaller()
            contentType(ContentType.Application.Json)
            setBody(
                (1..files).joinToString(
                    ",",
                    """{"idempotency_key": "$key", "appends": [{"namespace": "ns", "table": "events",
                        "expected_table_uuid": "$tableUuid", "files": [""",
                    "]}]}",
                ) { """{"path": "$path-$it.parquet", "record_count": 5, "file_size_bytes": 100}""" },
            )
        }

    /** The access lines, awaited: each is written after its response. */
    private fun accessLines(count: Int): List<JsonNode> {
        await().atMost(Duration.ofSeconds(10)).until { access.lines().size >= count }
        return access.lines()
    }

    private fun JsonNode.key(): Pair<String?, String?> =
        this["pod_uid"]?.asText() to this["server_request_id"]?.asText()

    private fun JsonLogCapture.joining(accessLine: JsonNode) = lines().filter { it.key() == accessLine.key() }

    @Test
    fun `a GET, an append and its retry share a caller id and are three requests, one publication and one replay`() =
        api {
            val key = UUID.randomUUID()
            val path = "s3://bucket/lake/data/ns/events/trace"

            val read = client.get("/v1/catalogs/lake/namespaces/ns/tables/events") { asCaller() }
            val published = append(key, path, files = 2)
            val retried = append(key, path, files = 2)

            assertThat(listOf(read, published, retried).map { it.status }).containsOnly(HttpStatusCode.OK)
            // The caller cannot tell the two commits apart, which is why the log has to.
            assertThat(retried.bodyAsText()).isEqualTo(published.bodyAsText())
            val snapshot = json.readTree(published.bodyAsText())["snapshot_id"].asLong()

            // Three requests under one caller id: one access line per server id.
            val lines = accessLines(3)
            assertThat(lines).hasSize(3)
            assertThat(lines.map { it["request_id"].asText() }).containsOnly(CALLER_ID)
            assertThat(lines.map { it["pod_uid"].asText() }).containsOnly(POD_UID)
            assertThat(lines.map { it["server_request_id"].asText() })
                .doesNotHaveDuplicates()
                .doesNotContain(CALLER_ID)
                .allSatisfy { assertThat(UUID.fromString(it).version()).isEqualTo(4) }
            val (getLine, publishLine, replayLine) = lines

            // The GET: the concrete table, and no commit of any kind.
            val get = operations.joining(getLine).single()
            assertThat(get["operation"].asText()).isEqualTo("table_get")
            assertThat(get["catalog"].asText()).isEqualTo("lake")
            assertThat(get["namespace"].asText()).isEqualTo("ns")
            assertThat(get["table"].asText()).isEqualTo("events")
            assertThat(get["table_uuid"].asText()).isEqualTo("$tableUuid")
            assertThat(get["snapshot_id"].asLong()).isEqualTo(snapshot - 1)
            assertThat(audit.joining(getLine)).isEmpty()

            // The append: one publication, with its files, on the expected table.
            val publication = audit.joining(publishLine).single()
            assertThat(publication["action"].asText()).isEqualTo("commit")
            assertThat(publication["outcome"].asText()).isEqualTo("committed")
            assertThat(publication["snapshot_id"].asLong()).isEqualTo(snapshot)
            assertThat(publication["files_added"].asInt()).isEqualTo(2)
            val append = operations.joining(publishLine).single()
            assertThat(append["operation"].asText()).isEqualTo("append")
            assertThat(append["outcome"].asText()).isEqualTo("committed")
            assertThat(append["table_uuid"].asText()).isEqualTo("$tableUuid")
            assertThat(append["expected_table_uuid"].asText()).isEqualTo("$tableUuid")
            assertThat(append["snapshot_id"].asLong()).isEqualTo(snapshot)
            assertThat(append["files_added"].asInt()).isEqualTo(2)

            // The retry: a replay of that snapshot, never a second publication.
            val replay = audit.joining(replayLine).single()
            assertThat(replay["action"].asText()).isEqualTo("commit")
            assertThat(replay["outcome"].asText()).isEqualTo("replayed")
            assertThat(replay["snapshot_id"].asLong()).isEqualTo(snapshot)
            assertThat(replay["files_added"].asInt()).isZero()
            assertThat(replay["detail"].asText()).isEqualTo("snapshot=$snapshot files=0 deletes=0")
            val replayed = operations.joining(replayLine).single()
            assertThat(replayed["operation"].asText()).isEqualTo("append")
            assertThat(replayed["outcome"].asText()).isEqualTo("replayed")
            assertThat(replayed["expected_table_uuid"].asText()).isEqualTo("$tableUuid")
            assertThat(replayed["files_added"].asInt()).isZero()
            // Nothing was resolved, so nothing claims a resolved table.
            assertThat(replayed.has("table_uuid")).isFalse()

            // Nothing left over: every line belongs to one of the three.
            assertThat(audit.lines()).hasSize(2)
            assertThat(operations.lines()).hasSize(3)

            assertThat(streams.flatMap { it.raw() }).noneMatch { line ->
                listOf(token, "Bearer", path, ".parquet", "$key").any { it in line }
            }
        }

    @Test
    fun `a commit to two tables is one publication and one operation line per table, under the stored names`() =
        api {
            val other =
                CatalogService(
                    db.jdbi,
                ).createTable("lake", "ns", "Other", listOf(ColumnDef("id", ColType.LONG)))

            fun file(name: String) =
                """[{"path": "s3://bucket/lake/data/ns/$name.parquet", "record_count": 1, "file_size_bytes": 100}]"""
            val r =
                client.post("/v1/catalogs/lake/commit") {
                    asCaller()
                    contentType(ContentType.Application.Json)
                    setBody(
                        """{"appends": [
                            {"namespace": "ns", "table": "events", "files": ${file("two-a")}},
                            {"namespace": "ns", "table": "other", "files": ${file("two-b")}},
                            {"namespace": "ns", "table": "EVENTS", "expected_table_uuid": "$tableUuid",
                             "files": ${file("two-c")}}]}""",
                    )
                }
            assertThat(r.status).isEqualTo(HttpStatusCode.OK)

            val line = accessLines(1).single()
            assertThat(audit.joining(line).single()["files_added"].asInt()).isEqualTo(3)
            val byTable = operations.joining(line).associateBy { it["table"].asText() }
            assertThat(byTable.keys).containsExactly("events", "Other")
            assertThat(byTable.getValue("events")["files_added"].asInt()).isEqualTo(2)
            assertThat(byTable.getValue("events")["expected_table_uuid"].asText()).isEqualTo("$tableUuid")
            assertThat(byTable.getValue("Other")["files_added"].asInt()).isEqualTo(1)
            assertThat(byTable.getValue("Other")["table_uuid"].asText()).isEqualTo("${other.tableUuid}")
            assertThat(byTable.getValue("Other").has("expected_table_uuid")).isFalse()
        }

    @Test
    fun `a refused request joins its access line to one refusal, and to no operation`() =
        api {
            val refused =
                client.get("/v1/catalogs/lake/namespaces/ns/tables/events") { header(REQUEST_ID_HEADER, CALLER_ID) }
            assertThat(refused.status).isEqualTo(HttpStatusCode.Unauthorized)

            val line = accessLines(1).single()
            assertThat(line["status"].asInt()).isEqualTo(401)
            val refusal = audit.lines().single()
            assertThat(refusal["action"].asText()).isEqualTo("auth_refused")
            assertThat(refusal["outcome"].asText()).isEqualTo("refused")
            assertThat(refusal.key()).isEqualTo(line.key())
            assertThat(refusal["pod_uid"].asText()).isEqualTo(POD_UID)
            assertThat(refusal["request_id"].asText()).isEqualTo(CALLER_ID)
            assertThat(operations.lines()).isEmpty()
        }

    @Test
    fun `a commit refused after a publication under its key is neither a publication nor a replay`() =
        api {
            val key = UUID.randomUUID()
            assertThat(append(key, "s3://bucket/lake/data/ns/events/reuse-a").status).isEqualTo(HttpStatusCode.OK)
            val reused = append(key, "s3://bucket/lake/data/ns/events/reuse-b")
            assertThat(reused.status).isEqualTo(HttpStatusCode.UnprocessableEntity)

            val line = accessLines(2).last()
            assertThat(audit.joining(line).single()["outcome"].asText()).isEqualTo("validation")
            assertThat(operations.joining(line)).isEmpty()
            assertThat(audit.raw() + operations.raw()).noneMatch { "$key" in it }
        }

    @Test
    fun `a commit the database fails says so without the row Postgres quotes`() =
        api {
            val probe = "ADD CONSTRAINT trace_probe CHECK (file_size_bytes <> 100) NOT VALID"
            db.jdbi.useHandleUnchecked { it.execute("ALTER TABLE hog_data_file $probe") }
            val path = "s3://bucket/lake/data/ns/events/failing"
            try {
                assertThat(append(UUID.randomUUID(), path).status).isEqualTo(HttpStatusCode.InternalServerError)
            } finally {
                db.jdbi.useHandleUnchecked { it.execute("ALTER TABLE hog_data_file DROP CONSTRAINT trace_probe") }
            }

            val line = accessLines(1).single()
            val failure = audit.joining(line).single()
            assertThat(failure["outcome"].asText()).isEqualTo("error")
            assertThat(failure["detail"].asText()).isEqualTo("UnableToExecuteStatementException (SQLSTATE 23514)")
            assertThat(operations.joining(line)).isEmpty()
            assertThat(streams.flatMap { it.raw() }).noneMatch { path in it }
        }

    @ParameterizedTest
    @ValueSource(strings = ["small", "streamed"])
    fun `a request whose caller hangs up still has exactly one access line`(answer: String) {
        val entered = CountDownLatch(1)
        val hungUp = CountDownLatch(1)
        val server =
            embeddedServer(Netty, configure = { connector { port = 0 } }) {
                app.module(this, AuthService(AuthMode.OFF, null))
                routing {
                    get("/test/slow") {
                        entered.countDown()
                        hungUp.await(10, TimeUnit.SECONDS)
                        Thread.sleep(300)
                        if (answer == "small") {
                            call.respondText("done")
                        } else {
                            call.respondOutputStream { repeat(64) { write(ByteArray(1 shl 20)) } }
                        }
                    }
                }
            }.start(wait = false)
        try {
            val port = runBlocking { server.engine.resolvedConnectors().first().port }
            Socket("127.0.0.1", port).use { socket ->
                socket.setSoLinger(true, 0)
                socket.getOutputStream().apply {
                    write("GET /test/slow HTTP/1.1\r\nHost: x\r\n$REQUEST_ID_HEADER: $CALLER_ID\r\n\r\n".toByteArray())
                    flush()
                }
                assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue()
            }
            hungUp.countDown()
            val line = accessLines(1).single()
            assertThat(line["request_id"].asText()).isEqualTo(CALLER_ID)
            Thread.sleep(500)
            assertThat(access.lines()).hasSize(1)
        } finally {
            server.stop(0, 1, TimeUnit.SECONDS)
        }
    }

    private companion object {
        const val CALLER_ID = "caller-7"
        const val POD_UID = "3b0f6a51-9d0e-4a52-8f4e-0d3c1f1f2a77"
    }
}
