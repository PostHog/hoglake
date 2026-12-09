package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.api.errorBody
import com.posthog.hoglake.model.HoglakeException
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.ktor.http.HttpStatusCode
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.net.InetSocketAddress
import java.util.Base64
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/** These fixtures exercise only the outbound protocol, not JWT verification or route authorization. */
class HogliteScopedNamespaceClientTest {
    private val servers = mutableListOf<HttpServer>()
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val json = jacksonObjectMapper()

    @AfterEach
    fun stop() {
        servers.forEach { it.stop(0) }
        executor.shutdownNow()
    }

    private fun serve(handler: (HttpExchange) -> Unit): HttpServer {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.executor = executor
        server.createContext("/") { exchange ->
            exchange.use { handler(it) }
        }
        server.start()
        servers += server
        return server
    }

    private fun url(server: HttpServer) = "http://127.0.0.1:${server.address.port}"

    private fun reply(
        exchange: HttpExchange,
        body: ByteArray,
        status: Int = 200,
        chunked: Boolean = false,
    ) {
        exchange.responseHeaders.set("Content-Type", "application/json")
        exchange.sendResponseHeaders(status, if (chunked) 0 else body.size.toLong())
        exchange.responseBody.write(body)
    }

    private fun validBody(namespace: String = "reports"): String =
        """{"namespace_id":17,"name":${json.writeValueAsString(
            namespace,
        )},"containment":{"field":"account_id","value":42}}"""

    private fun expectUnavailable(
        client: HogliteClient,
        tenant: String = "tenant",
        catalog: String = "catalog",
        namespace: String = "reports",
    ) {
        assertThatThrownBy { client.readScopedNamespace(tenant, catalog, namespace) }
            .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessage("hoglite scoped namespace read unavailable")
            .hasNoCause()
    }

    @Test
    fun `the typed GET preserves the token and canonically encodes each segment`() {
        val calls = AtomicInteger()
        val namespace = "reports +?雪😀"
        val server =
            serve { exchange ->
                calls.incrementAndGet()
                assertThat(exchange.requestMethod).isEqualTo("GET")
                assertThat(exchange.requestURI.rawPath).isEqualTo(
                    "/v1/t/tenant_1/metadata/v1/catalogs/lake/namespaces/reports%20%2B%3F%E9%9B%AA%F0%9F%98%80",
                )
                assertThat(exchange.requestURI.rawQuery).isNull()
                assertThat(exchange.requestBody.readBytes()).isEmpty()
                assertThat(exchange.requestHeaders.getFirst("Authorization")).isEqualTo("Bearer $TOKEN")
                assertThat(exchange.requestHeaders.getFirst("Accept")).isEqualTo("application/json")
                assertThat(exchange.requestHeaders.getFirst("x-hw-noproxy")).isNull()
                reply(exchange, validBody(namespace).toByteArray())
            }
        HogliteClient(url(server)).use { base ->
            val result = base.forRequest(TOKEN).readScopedNamespace("tenant_1", "lake", namespace)!!
            assertThat(result.namespaceId).isEqualTo(17L)
            assertThat(result.name).isEqualTo(namespace)
            assertThat(result.containment?.field).isEqualTo("account_id")
            assertThat(result.containment?.value).isEqualTo(42L)
            assertThat(result.containment?.org).isNull()
            assertThat(result.remote).isNull()
        }
        assertThat(calls.get()).isEqualTo(1)
    }

    @Test
    fun `a strict success accepts the positive signed 64-bit boundary`() {
        val body = validBody().replace(":17", ":9223372036854775807").replace(":42", ":9223372036854775807")
        val server = serve { reply(it, body.toByteArray()) }
        HogliteClient(url(server)).use { base ->
            val result = base.forRequest(TOKEN).readScopedNamespace("tenant", "catalog", "reports")!!
            assertThat(result.namespaceId).isEqualTo(Long.MAX_VALUE)
            assertThat(result.containment?.value).isEqualTo(Long.MAX_VALUE)
        }
    }

    @Test
    fun `only the exact not_found object means absence`() {
        val bodies =
            listOf(
                """{"code":"not_found"}""",
                """  {"code":"not_found"}  """,
                """{"code":"unavailable"}""",
                """{"code":"not_found","owner":"private-peer"}""",
                """{"code":"not_found","code":"not_found"}""",
                """{"code":"not_found"}{}""",
                """{"code":null}""",
                """{"error":"not_found"}""",
                "null",
                "[]",
                "",
            )
        for ((index, body) in bodies.withIndex()) {
            val calls = AtomicInteger()
            val server =
                serve {
                    calls.incrementAndGet()
                    reply(it, body.toByteArray(), 404, chunked = body.isEmpty())
                }
            HogliteClient(url(server)).use { base ->
                val client = base.forRequest(TOKEN)
                if (index < 2) {
                    assertThat(client.readScopedNamespace("tenant", "catalog", "reports")).isNull()
                } else {
                    expectUnavailable(client)
                }
            }
            assertThat(calls.get()).isEqualTo(1)
        }
    }

    @Test
    fun `unexpected statuses never disclose bodies retry or follow redirects`() {
        val redirectedCalls = AtomicInteger()
        val redirected =
            serve {
                redirectedCalls.incrementAndGet()
                reply(it, validBody().toByteArray())
            }
        for (status in listOf(201, 301, 302, 307, 308, 400, 401, 403, 405, 410, 421, 429, 500, 503, 504)) {
            val calls = AtomicInteger()
            val server =
                serve {
                    calls.incrementAndGet()
                    it.responseHeaders.set("Location", url(redirected) + "/private-owner")
                    reply(it, """{"code":"not_found","detail":"$TOKEN private-peer"}""".toByteArray(), status)
                }
            HogliteClient(url(server), retryBudgetMs = 50, sleeper = { error("unexpected retry") }).use { base ->
                expectUnavailable(base.forRequest(TOKEN))
            }
            assertThat(calls.get()).isEqualTo(1)
        }
        assertThat(redirectedCalls.get()).isZero()
    }

    /**
     * hoglite's 401 on a typed read is its own verifier refusing the token
     * (#681): not an outage, a re-mint only for a token whose `exp` has
     * passed, and a delayed retry only for one issued more than hoglite's
     * 60 s ahead of the clock.
     */
    @Test
    fun `an unauthorized refusal on every typed read is the caller's authority answer, not unavailable`() {
        val tableUuid = UUID.fromString("11111111-1111-4111-8111-111111111111")
        val calls = AtomicInteger()
        val server =
            serve {
                calls.incrementAndGet()
                reply(it, """{"code":"unauthorized"}""".toByteArray(), 401)
            }
        val now = System.currentTimeMillis() / 1000
        HogliteClient(url(server), retryBudgetMs = 50, sleeper = { error("unexpected retry") }).use { base ->
            for ((token, expected) in listOf(
                tokenExpiring(now + 3600) to HoglakeException.BackendRefusedAuthority::class.java,
                TOKEN to HoglakeException.BackendRefusedAuthority::class.java,
                tokenExpiring(now - 1) to HoglakeException.Unauthenticated::class.java,
                // An outage's wire code, with the wait for hoglite's clock in place of its one second.
                tokenIssuedAt(now + 600) to HoglakeException.BackendTokenNotYetValid::class.java,
                // Inside hoglite's leeway: another rule refused it.
                tokenIssuedAt(now + 30) to HoglakeException.BackendRefusedAuthority::class.java,
            )) {
                val client = base.forRequest(token)
                val reads =
                    listOf<() -> Any?>(
                        { client.readScopedNamespace("tenant_1", "lake", "reports") },
                        { client.readScopedTable("tenant_1", "lake", "reports", "metrics") },
                        { client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid) },
                    )
                for (read in reads) {
                    val failure = catchThrowable { read() }
                    assertThat(failure).isExactlyInstanceOf(expected).hasNoCause()
                    if (failure is HoglakeException.BackendTokenNotYetValid) {
                        assertThat(failure.retryAfterSeconds).isBetween(1L, 540L)
                    }
                }
            }
        }
        assertThat(calls.get()).isEqualTo(15)
    }

    /** A typed read measures a token issued ahead from hoglite's `Date`, not hoglake's clock (review of #724). */
    @Test
    fun `an unauthorized refusal on every typed read waits by hoglite's clock`() {
        val tableUuid = UUID.fromString("11111111-1111-4111-8111-111111111111")
        val wall = System.currentTimeMillis() / 1000
        HogliteRawAnswer(401, HogliteRawAnswer.httpDate(wall - 30), """{"code":"unauthorized"}""").use { hoglite ->
            HogliteClient(hoglite.url, retryBudgetMs = 50, sleeper = { error("unexpected retry") }).use { base ->
                val client = base.forRequest(tokenIssuedAt(wall + 65))
                val reads =
                    listOf<() -> Any?>(
                        { client.readScopedNamespace("tenant_1", "lake", "reports") },
                        { client.readScopedTable("tenant_1", "lake", "reports", "metrics") },
                        { client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid) },
                    )
                for (read in reads) {
                    val failure = catchThrowable { read() }
                    assertThat(failure).isExactlyInstanceOf(HoglakeException.BackendTokenNotYetValid::class.java)
                    // 95 s ahead of hoglite's Date, so 35 s; hoglake's clock alone would say 5.
                    assertThat((failure as HoglakeException.BackendTokenNotYetValid).retryAfterSeconds)
                        .isEqualTo(35L)
                }
            }
            assertThat(hoglite.calls.get()).isEqualTo(3)
        }
    }

    /**
     * The local-only list and mutation routes forward to the owner, and
     * the owner's 401 there maps as on the typed reads: a re-mint only for
     * an expired token, a delayed retry only for one issued ahead, never
     * the outage's fixed 503 (#681).
     */
    @Test
    fun `an unauthorized refusal on every forwarded metadata route is the caller's authority answer`() {
        val wall = System.currentTimeMillis() / 1000
        HogliteRawAnswer(401, HogliteRawAnswer.httpDate(wall), """{"code":"unauthorized"}""").use { hoglite ->
            HogliteClient(hoglite.url, retryBudgetMs = 50, sleeper = { error("unexpected retry") }).use { base ->
                for ((token, expected) in listOf(
                    tokenExpiring(wall - 1) to (HttpStatusCode.Unauthorized to "token_expired"),
                    tokenIssuedAt(wall + 600) to (HttpStatusCode.ServiceUnavailable to "backend_unavailable"),
                    tokenExpiring(wall + 3600) to (HttpStatusCode.Forbidden to "backend_refused_authority"),
                )) {
                    val client = base.forRequest(token)
                    val forwards =
                        listOf(
                            Triple("GET", "/namespaces", null),
                            Triple("POST", "/namespaces", """{"name":"reports"}""".toByteArray()),
                            Triple("DELETE", "/namespaces/reports/tables/metrics", null),
                        )
                    for ((method, subpath, body) in forwards) {
                        val failure =
                            catchThrowable {
                                client.forwardScopedMetadata(method, "tenant_1", "lake", subpath, null, body)
                            }
                        assertThat(failure).describedAs("$method $subpath").isInstanceOf(HoglakeException::class.java)
                        val (status, error) = errorBody(failure as HoglakeException)
                        assertThat(status to error.error).describedAs("$method $subpath").isEqualTo(expected)
                        if (expected.first == HttpStatusCode.ServiceUnavailable) {
                            // The wait installErrorMapping sends as Retry-After.
                            val wait = failure as HoglakeException.BackendTokenNotYetValid
                            assertThat(wait.retryAfterSeconds).isBetween(1L, 540L)
                        }
                    }
                }
            }
            assertThat(hoglite.calls.get()).isEqualTo(9)
        }
    }

    @Test
    fun `success requires exactly the fixed DTO fields and types`() {
        val good = validBody()
        val bodies =
            listOf(
                "{}",
                "null",
                "[]",
                "[$good]",
                "$good $good",
                good.dropLast(1),
                good.replace("\"namespace_id\":17", "\"namespace_id\":17,\"namespace_id\":17"),
                good.replace("\"field\":\"account_id\"", "\"field\":\"account_id\",\"field\":\"account_id\""),
                good.replace("\"namespace_id\":17,", ""),
                good.replace("\"name\":\"reports\",", ""),
                good.replace(",\"containment\":{\"field\":\"account_id\",\"value\":42}", ""),
                good.replace("\"name\":\"reports\"", "\"name\":\"other\""),
                good.replace("\"name\":\"reports\"", "\"name\":42"),
                good.replace("\"name\":\"reports\"", "\"name\":null"),
                good.replace("\"containment\":{\"field\":\"account_id\",\"value\":42}", "\"containment\":{}"),
                good.replace("\"field\":\"account_id\",", ""),
                good.replace("\"field\":\"account_id\"", "\"field\":42"),
                good.replace("\"field\":\"account_id\"", "\"field\":null"),
                good.replace("\"field\":\"account_id\"", "\"field\":\"\""),
                good.replace(",\"value\":42", ""),
                good.replace("\"value\":42", "\"value\":42,\"org\":null"),
                good.replace("\"value\":42", "\"value\":42,\"extra\":\"private-metadata\""),
                good.dropLast(1) + ""","remote":true}""",
                good.dropLast(1) + ""","extra":"private-metadata"}""",
            ) +
                listOf("\"17\"", "17.0", "1e1", "0", "-1", "true", "null", "9223372036854775808").flatMap {
                    listOf(
                        good.replace("\"namespace_id\":17", "\"namespace_id\":$it"),
                        good.replace("\"value\":42", "\"value\":$it"),
                    )
                }
        val next = AtomicInteger()
        val server = serve { reply(it, bodies[next.getAndIncrement()].toByteArray()) }
        HogliteClient(url(server)).use { base ->
            val client = base.forRequest(TOKEN)
            repeat(bodies.size) { expectUnavailable(client) }
        }
        assertThat(next.get()).isEqualTo(bodies.size)
    }

    @Test
    fun `uncontained org-scoped namespace decodes null containment`() {
        val body =
            validBody().replace(
                "\"containment\":{\"field\":\"account_id\",\"value\":42}",
                "\"containment\":null",
            )
        val server = serve { reply(it, body.toByteArray()) }
        HogliteClient(url(server)).use { base ->
            val dto = base.forRequest(TOKEN).readScopedNamespace("tenant", "catalog", "reports")
            assertThat(dto).isNotNull
            assertThat(dto!!.name).isEqualTo("reports")
            assertThat(dto.namespaceId).isEqualTo(17L)
            assertThat(dto.containment).isNull()
        }
    }

    @Test
    fun `responses require valid UTF-8 JSON`() {
        val bodies =
            listOf(
                validBody().toByteArray(Charsets.UTF_16),
                byteArrayOf(0xEF.toByte(), 0xBB.toByte(), 0xBF.toByte()) + validBody().toByteArray(),
                validBody().replace("reports", "\u0000").toByteArray(),
                validBody().toByteArray().let { it.copyOf().apply { this[0] = 0xFF.toByte() } },
                validBody().replace("\"value\":42", "\"value\":[[42]]").toByteArray(),
            )
        val next = AtomicInteger()
        val server = serve { reply(it, bodies[next.getAndIncrement()]) }
        HogliteClient(url(server)).use { base ->
            repeat(bodies.size) { expectUnavailable(base.forRequest(TOKEN)) }
        }
    }

    @Test
    fun `the response byte ceiling applies to declared and chunked bodies before parsing`() {
        val good = validBody()
        for (chunked in listOf(false, true)) {
            for (length in listOf(4096, 4097)) {
                val body = good.padEnd(length, ' ').toByteArray()
                val server = serve { reply(it, body, chunked = chunked) }
                HogliteClient(url(server)).use { base ->
                    val client = base.forRequest(TOKEN)
                    if (length == 4096) {
                        assertThat(
                            client.readScopedNamespace("tenant", "catalog", "reports")?.namespaceId,
                        ).isEqualTo(17L)
                    } else {
                        expectUnavailable(client)
                    }
                }
            }
        }
    }

    @Test
    fun `an oversized declared response fails before the body arrives`() {
        val release = CountDownLatch(1)
        val server =
            serve {
                it.sendResponseHeaders(200, Long.MAX_VALUE)
                it.responseBody.flush()
                release.await(5, TimeUnit.SECONDS)
            }
        try {
            HogliteClient(url(server), readTimeoutMs = 3_000).use { base ->
                val start = System.nanoTime()
                expectUnavailable(base.forRequest(TOKEN))
                assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isLessThan(2_000L)
            }
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `ambiguous segments and oversized tokens fail without dispatch`() {
        val calls = AtomicInteger()
        val server =
            serve {
                calls.incrementAndGet()
                reply(it, validBody().toByteArray())
            }
        HogliteClient(url(server)).use { base ->
            expectUnavailable(base)
            for (token in listOf("", "not-compact", "$TOKEN\r\nX-Test: value", "a".repeat(65533) + ".b.c")) {
                expectUnavailable(base.forRequest(token))
            }
            expectUnavailable(base.forRequest(null))
            val client = base.forRequest(TOKEN)
            val invalidSegments =
                listOf(
                    "", ".", "..", "a/b", "a\\b", "a%b", "a\u0000", "a\u001F", "a\u007F", "a\u0085", "\uD800", "\uDC00",
                )
            for (segment in invalidSegments) {
                expectUnavailable(client, tenant = segment)
                expectUnavailable(client, catalog = segment)
                expectUnavailable(client, namespace = segment)
            }
            expectUnavailable(client, namespace = "a".repeat(4097))
            expectUnavailable(client, namespace = "雪".repeat(1000))
        }
        assertThat(calls.get()).isZero()
    }

    @Test
    fun `the target and compact token ceilings accept the exact byte boundary`() {
        val prefix = "/v1/t/tenant/metadata/v1/catalogs/catalog/namespaces/"
        val namespace = "n".repeat(4096 - prefix.length)
        val observed = ConcurrentLinkedQueue<String>()
        val server =
            serve {
                observed.add(it.requestHeaders.getFirst("Authorization"))
                assertThat(it.requestURI.rawPath.length).isEqualTo(4096)
                reply(it, """{"code":"not_found"}""".toByteArray(), 404)
            }
        val token = "a".repeat(65532) + ".b.c"
        HogliteClient(url(server)).use { base ->
            assertThat(base.forRequest(token).readScopedNamespace("tenant", "catalog", namespace)).isNull()
            expectUnavailable(base.forRequest(TOKEN), namespace = namespace + "n")
        }
        assertThat(observed).containsExactly("Bearer $token")
    }

    @Test
    fun `the operation honors owner and whale pins`() {
        for (whale in listOf(false, true)) {
            val paths = ConcurrentLinkedQueue<String>()
            val server =
                serve {
                    val path = it.requestURI.rawPath
                    paths.add(path)
                    when {
                        path == "/standard/v1/t/tenant/query" ->
                            reply(
                                it,
                                (if (whale) """{"class":"whale"}""" else """{"owner":"pod-a"}""").toByteArray(),
                                421,
                            )
                        path.endsWith(
                            "/query",
                        ) -> reply(it, """{"cols":["x"],"rows":[[1]],"affected":0}""".toByteArray())
                        else -> reply(it, validBody().toByteArray())
                    }
                }
            HogliteClient(
                standardUrl = url(server) + "/standard",
                whaleUrl = url(server) + "/whale",
                ownerUrlPattern = url(server) + "/owner/{owner}",
                sleeper = {},
            ).use { base ->
                val client = base.forRequest(TOKEN)
                client.query("tenant", "SELECT 1")
                assertThat(client.readScopedNamespace("tenant", "catalog", "reports")?.namespaceId).isEqualTo(17L)
            }
            val prefix = if (whale) "/whale" else "/owner/pod-a"
            assertThat(paths.last()).isEqualTo("$prefix/v1/t/tenant/metadata/v1/catalogs/catalog/namespaces/reports")
            assertThat(paths).hasSize(3)
        }
    }

    @Test
    fun `the single budget covers response headers and the entire body`() {
        for (phase in listOf("headers", "declared-body", "chunked-body")) {
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val calls = AtomicInteger()
            val server =
                serve {
                    calls.incrementAndGet()
                    if (phase != "headers") {
                        it.sendResponseHeaders(200, if (phase == "chunked-body") 0 else 4096)
                        it.responseBody.write('{'.code)
                        it.responseBody.flush()
                    }
                    entered.countDown()
                    release.await(5, TimeUnit.SECONDS)
                }
            try {
                HogliteClient(url(server), readTimeoutMs = 150, retryBudgetMs = 10_000).use { base ->
                    val start = System.nanoTime()
                    expectUnavailable(base.forRequest(TOKEN))
                    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isLessThan(2_000L)
                }
                assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue()
                assertThat(calls.get()).isEqualTo(1)
            } finally {
                release.countDown()
            }
        }
    }

    @Test
    fun `interruption cancels the read and preserves the interrupt flag`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val failure = AtomicReference<Throwable>()
        val interrupted = AtomicBoolean()
        val server =
            serve {
                it.sendResponseHeaders(200, 0)
                it.responseBody.write('{'.code)
                it.responseBody.flush()
                entered.countDown()
                release.await(5, TimeUnit.SECONDS)
            }
        val client = HogliteClient(url(server)).forRequest(TOKEN)
        val caller =
            Thread {
                try {
                    client.readScopedNamespace("tenant", "catalog", "reports")
                } catch (error: Throwable) {
                    failure.set(error)
                    interrupted.set(Thread.currentThread().isInterrupted)
                }
            }
        try {
            caller.start()
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue()
            caller.interrupt()
            caller.join(2_000)
            assertThat(caller.isAlive).isFalse()
            assertThat(failure.get()).isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            assertThat(interrupted.get()).isTrue()
        } finally {
            caller.interrupt()
            release.countDown()
        }
    }

    @Test
    fun `concurrent request wrappers preserve separate original tokens without caching results`() {
        val entered = CountDownLatch(2)
        val observed = ConcurrentLinkedQueue<String>()
        val server =
            serve {
                observed.add(it.requestHeaders.getFirst("Authorization"))
                entered.countDown()
                check(entered.await(2, TimeUnit.SECONDS))
                reply(it, validBody().toByteArray())
            }
        HogliteClient(url(server)).use { base ->
            val first = executor.submit { base.forRequest(TOKEN).readScopedNamespace("tenant", "catalog", "reports") }
            val second =
                executor.submit {
                    base.forRequest(
                        OTHER_TOKEN,
                    ).readScopedNamespace("tenant", "catalog", "reports")
                }
            first.get(3, TimeUnit.SECONDS)
            second.get(3, TimeUnit.SECONDS)
            assertThat(observed).containsExactlyInAnyOrder("Bearer $TOKEN", "Bearer $OTHER_TOKEN")
        }
    }

    @Test
    fun `table read enforces 256 KiB cap exact error codes and nested columns`() {
        val tableUuid = UUID.fromString("11111111-1111-4111-8111-111111111111")
        val nested =
            """
            {
              "namespace_id": 17,
              "namespace": "reports",
              "containment": {"field": "team_id", "value": 42},
              "table_id": 101,
              "table_uuid": "$tableUuid",
              "name": "metrics",
              "read_snapshot_id": 5,
              "columns": [
                {
                  "field_id": 1,
                  "ordinal": 0,
                  "name": "payload",
                  "type": "struct",
                  "nullable": true,
                  "children": [
                    {"field_id": 2, "ordinal": 0, "name": "k", "type": "string", "nullable": false}
                  ]
                }
              ]
            }
            """.trimIndent()
        val atCap = nested.padEnd(256 * 1024, ' ').toByteArray()
        val overCap = nested.padEnd(256 * 1024 + 1, ' ').toByteArray()
        val responses =
            listOf(
                200 to atCap,
                200 to overCap,
                404 to """{"code":"not_found"}""".toByteArray(),
                403 to """{"code":"forbidden"}""".toByteArray(),
                403 to """{"code":"other"}""".toByteArray(),
            )
        val index = AtomicInteger()
        val server =
            serve {
                val (code, payload) = responses[index.getAndIncrement()]
                reply(it, payload, code)
            }
        HogliteClient(url(server)).use { base ->
            val client = base.forRequest(TOKEN)
            val found = client.readScopedTable("tenant_1", "lake", "reports", "metrics")
            assertThat(found).isInstanceOf(ScopedReadOutcome.Found::class.java)
            val table = (found as ScopedReadOutcome.Found).value.table
            assertThat(table.columns.single().children?.single()?.name).isEqualTo("k")
            assertThat(table.remote).isFalse()

            assertThatThrownBy { client.readScopedTable("tenant_1", "lake", "reports", "metrics") }
                .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessage("hoglite scoped table read unavailable")
                .hasNoCause()
            assertThat(client.readScopedTable("tenant_1", "lake", "reports", "metrics"))
                .isEqualTo(ScopedReadOutcome.NotFound)
            assertThat(client.readScopedTable("tenant_1", "lake", "reports", "metrics"))
                .isEqualTo(ScopedReadOutcome.Forbidden)
            assertThatThrownBy { client.readScopedTable("tenant_1", "lake", "reports", "metrics") }
                .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
        }
    }

    @Test
    fun `scan read enforces 1 MiB cap exact query and file count limit`() {
        val tableUuid = UUID.fromString("11111111-1111-4111-8111-111111111111")
        val empty =
            """{"namespace_id":17,"namespace":"reports","table_uuid":"$tableUuid","read_snapshot_id":5,"files":[]}"""
        val atCap = empty.padEnd(1024 * 1024, ' ').toByteArray()
        val overCap = empty.padEnd(1024 * 1024 + 1, ' ').toByteArray()
        val oneFile =
            """{"data_file":{"data_file_id":1,"path":"s3://b/k","file_format":"parquet","record_count":1,""" +
                """"file_size_bytes":10,"row_id_start":0,"stats_state":"none","begin_snapshot":1,""" +
                """"explicit_row_ids":false}}"""
        val tooManyFiles =
            (
                """{"namespace_id":17,"namespace":"reports","table_uuid":"$tableUuid","read_snapshot_id":5,""" +
                    """"files":[${List(1001) { oneFile }.joinToString(",")}]}"""
            ).toByteArray()
        val badDvDataFileId =
            (
                """{"namespace_id":17,"namespace":"reports","table_uuid":"$tableUuid","read_snapshot_id":5,""" +
                    """"files":[{"data_file":{"data_file_id":1,"path":"s3://b/k","file_format":"parquet",""" +
                    """"record_count":1,"file_size_bytes":10,"row_id_start":0,"stats_state":"none",""" +
                    """"begin_snapshot":1,"explicit_row_ids":false},"delete_file":{"delete_file_id":2,""" +
                    """"data_file_id":99,"path":"s3://b/d","delete_count":1,"file_size_bytes":10,""" +
                    """"begin_snapshot":1}}]}"""
            ).toByteArray()
        val responses =
            listOf(
                200 to atCap,
                200 to overCap,
                200 to tooManyFiles,
                200 to badDvDataFileId,
                404 to """{"code":"not_found"}""".toByteArray(),
                403 to """{"code":"forbidden"}""".toByteArray(),
            )
        val index = AtomicInteger()
        val server =
            serve {
                assertThat(it.requestURI.rawQuery).isEqualTo("snapshot=5&table_uuid=$tableUuid")
                val (code, payload) = responses[index.getAndIncrement()]
                reply(it, payload, code)
            }
        HogliteClient(url(server)).use { base ->
            val client = base.forRequest(TOKEN)
            val found = client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid)
            assertThat(found).isEqualTo(ScopedReadOutcome.Found(emptyList<Any>()))

            repeat(3) {
                assertThatThrownBy {
                    client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid)
                }.isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                    .hasMessage("hoglite scoped scan read unavailable")
                    .hasNoCause()
            }
            assertThat(client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid))
                .isEqualTo(ScopedReadOutcome.NotFound)
            assertThat(client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid))
                .isEqualTo(ScopedReadOutcome.Forbidden)
            assertThatThrownBy {
                client.readScopedScan("tenant_1", "lake", "reports", "metrics", -1L, tableUuid)
            }.isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
        }
        assertThat(index.get()).isEqualTo(responses.size)
    }

    @Test
    fun `scan read preserves explicit_row_ids for compacted files and rejects missing or invalid flags`() {
        val tableUuid = UUID.fromString("11111111-1111-4111-8111-111111111111")

        fun payload(explicitField: String): ByteArray =
            (
                """{"namespace_id":17,"namespace":"reports","table_uuid":"$tableUuid","read_snapshot_id":5,""" +
                    """"files":[{"data_file":{"data_file_id":1,"path":"s3://b/compacted.parquet",""" +
                    """"file_format":"parquet","record_count":10,"file_size_bytes":1024,"row_id_start":100,""" +
                    """"stats_state":"none","begin_snapshot":4$explicitField}}]}"""
            ).toByteArray()

        val responses =
            listOf(
                payload(""","explicit_row_ids":true"""),
                payload(""","explicit_row_ids":false"""),
                payload(""),
                payload(""","explicit_row_ids":null"""),
                payload(""","explicit_row_ids":"true""""),
                payload(""","explicit_row_ids":1"""),
            )
        val index = AtomicInteger()
        val server = serve { reply(it, responses[index.getAndIncrement()]) }
        HogliteClient(url(server)).use { base ->
            val client = base.forRequest(TOKEN)
            val compacted =
                client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid) as
                    ScopedReadOutcome.Found
            assertThat(compacted.value.single().dataFile.explicitRowIds).isTrue()

            val positional =
                client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid) as
                    ScopedReadOutcome.Found
            assertThat(positional.value.single().dataFile.explicitRowIds).isFalse()

            repeat(4) {
                assertThatThrownBy {
                    client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid)
                }.isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                    .hasMessage("hoglite scoped scan read unavailable")
                    .hasNoCause()
            }
        }
        assertThat(index.get()).isEqualTo(responses.size)
    }

    @Test
    fun `scan read serves a deletion vector as puffin-dv and refuses any other format`() {
        val tableUuid = UUID.fromString("11111111-1111-4111-8111-111111111111")

        fun payload(formatField: String): ByteArray =
            (
                """{"namespace_id":17,"namespace":"reports","table_uuid":"$tableUuid","read_snapshot_id":5,""" +
                    """"files":[{"data_file":{"data_file_id":1,"path":"s3://b/k","file_format":"parquet",""" +
                    """"record_count":1,"file_size_bytes":10,"row_id_start":0,"stats_state":"none",""" +
                    """"begin_snapshot":1,"explicit_row_ids":false},"delete_file":{"delete_file_id":2,""" +
                    """"path":"s3://b/d","delete_count":1,"file_size_bytes":10,"begin_snapshot":1$formatField}}]}"""
            ).toByteArray()

        val responses =
            listOf(
                // hoglite#37 and later
                payload(""","file_format":"puffin-dv""""),
                // before hoglite#37
                payload(""),
                payload(""","file_format":"puffin""""),
                payload(""","file_format":"PUFFIN-DV""""),
                payload(""","file_format":"""""),
                payload(""","file_format":1"""),
            )
        val index = AtomicInteger()
        val server = serve { reply(it, responses[index.getAndIncrement()]) }
        HogliteClient(url(server)).use { base ->
            val client = base.forRequest(TOKEN)
            repeat(2) {
                val found =
                    client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid) as
                        ScopedReadOutcome.Found
                assertThat(found.value.single().deleteFile!!.fileFormat).isEqualTo("puffin-dv")
            }

            repeat(4) {
                assertThatThrownBy {
                    client.readScopedScan("tenant_1", "lake", "reports", "metrics", 5L, tableUuid)
                }.isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                    .hasMessage("hoglite scoped scan read unavailable")
                    .hasNoCause()
            }
        }
        assertThat(index.get()).isEqualTo(responses.size)
    }

    @Test
    fun `transport failure remains sanitized unavailable`() {
        val server = serve { reply(it, validBody().toByteArray()) }
        server.stop(0)
        HogliteClient(url(server), connectTimeoutMs = 100, readTimeoutMs = 150).use { base ->
            expectUnavailable(base.forRequest(TOKEN))
        }
    }

    @Test
    fun `scoped read and forward pin owner pod on 421 and skip service on next call`() {
        val standardHits = AtomicInteger()
        val ownerHits = AtomicInteger()
        val owner =
            serve { ex ->
                ownerHits.incrementAndGet()
                if (ex.requestMethod == "POST") {
                    reply(ex, """{"name":"staging","namespace_id":19,"containment":null}""".toByteArray(), status = 201)
                } else {
                    reply(ex, validBody().toByteArray())
                }
            }
        val ownerPort = owner.address.port
        val standardLocal =
            serve { ex ->
                standardHits.incrementAndGet()
                reply(ex, """{"error":"not owner","owner":"localhost.boot1"}""".toByteArray(), status = 421)
            }
        HogliteClient(
            standardUrl = url(standardLocal),
            ownerUrlPattern = "http://{owner}:$ownerPort",
        ).use { base ->
            val client = base.forRequest(TOKEN)
            val ns = client.readScopedNamespace("tenant_1", "lake", "reports")
            assertThat(ns?.name).isEqualTo("reports")
            assertThat(standardHits.get()).isEqualTo(1)
            assertThat(ownerHits.get()).isEqualTo(1)

            // Next call (POST mutation) goes straight to the pinned owner pod with zero standard hits.
            val created =
                client.forwardScopedMetadata(
                    method = "POST",
                    tenant = "tenant_1",
                    catalog = "lake",
                    subpath = "/namespaces",
                    query = null,
                    requestBody = """{"name":"staging"}""".toByteArray(),
                )
            assertThat(created.statusCode).isEqualTo(201)
            assertThat(standardHits.get()).isEqualTo(1)
            assertThat(ownerHits.get()).isEqualTo(2)
        }
        // When ownerUrlPattern is blank, a 421 owner hint does not loop and fails as unavailable.
        standardHits.set(0)
        HogliteClient(standardUrl = url(standardLocal)).use { base ->
            expectUnavailable(base.forRequest(TOKEN))
            assertThat(standardHits.get()).isEqualTo(1)
        }
        // Whale class hint pins Route.Whale even without ownerUrlPattern.
        val whaleHits = AtomicInteger()
        val whale =
            serve { ex ->
                whaleHits.incrementAndGet()
                reply(ex, validBody().toByteArray())
            }
        val standardToWhale =
            serve { ex ->
                reply(ex, """{"error":"not owner","owner":"whale-0","class":"whale"}""".toByteArray(), status = 421)
            }
        HogliteClient(standardUrl = url(standardToWhale), whaleUrl = url(whale)).use { base ->
            val ns = base.forRequest(TOKEN).readScopedNamespace("tenant_whale", "lake", "reports")
            assertThat(ns?.name).isEqualTo("reports")
            assertThat(whaleHits.get()).isEqualTo(1)
        }
    }

    @Test
    fun `stale owner pin clears on failure and retries GET once via standard service`() {
        val owner = serve { reply(it, validBody().toByteArray()) }
        val ownerPort = owner.address.port
        val standardHits = AtomicInteger()
        val standard =
            serve { ex ->
                val n = standardHits.incrementAndGet()
                if (n == 1) {
                    reply(ex, """{"error":"not owner","owner":"localhost"}""".toByteArray(), status = 421)
                } else {
                    reply(ex, validBody().toByteArray())
                }
            }
        HogliteClient(
            standardUrl = url(standard),
            ownerUrlPattern = "http://{owner}:$ownerPort",
            connectTimeoutMs = 200,
            readTimeoutMs = 500,
        ).use { base ->
            val client = base.forRequest(TOKEN)
            assertThat(client.readScopedNamespace("tenant_stale", "lake", "reports")?.name).isEqualTo("reports")
            assertThat(standardHits.get()).isEqualTo(1)

            // Owner pod stops: GET clears stale pin and falls back to standardUrl once.
            owner.stop(0)
            assertThat(client.readScopedNamespace("tenant_stale", "lake", "reports")?.name).isEqualTo("reports")
            assertThat(standardHits.get()).isEqualTo(2)
        }
    }

    @Test
    fun `cold-pin POST replays on 421 and pinned-owner POST failure does not retry`() {
        val ownerMethods = ConcurrentLinkedQueue<String>()
        val ownerBodies = ConcurrentLinkedQueue<String>()
        val owner =
            serve { ex ->
                ownerMethods.add(ex.requestMethod)
                ownerBodies.add(String(ex.requestBody.readAllBytes()))
                reply(ex, """{"name":"staging","namespace_id":21,"containment":null}""".toByteArray(), status = 201)
            }
        val ownerPort = owner.address.port
        val standardHits = AtomicInteger()
        val standard =
            serve { ex ->
                standardHits.incrementAndGet()
                reply(ex, """{"error":"not owner","owner":"localhost"}""".toByteArray(), status = 421)
            }
        HogliteClient(
            standardUrl = url(standard),
            ownerUrlPattern = "http://{owner}:$ownerPort",
            connectTimeoutMs = 200,
            readTimeoutMs = 500,
        ).use { base ->
            val client = base.forRequest(TOKEN)
            val payload = """{"name":"staging"}"""
            // Cold-pin POST gets 421 from standard service and replays identically to the named owner.
            val created =
                client.forwardScopedMetadata(
                    method = "POST",
                    tenant = "tenant_post",
                    catalog = "lake",
                    subpath = "/namespaces",
                    query = null,
                    requestBody = payload.toByteArray(),
                )
            assertThat(created.statusCode).isEqualTo(201)
            assertThat(standardHits.get()).isEqualTo(1)
            assertThat(ownerMethods).containsExactly("POST")
            assertThat(ownerBodies).containsExactly(payload)

            // Owner pod stops: pinned-owner POST fails ambiguously, clears pin, and must NOT retry to standard.
            owner.stop(0)
            assertThatThrownBy {
                client.forwardScopedMetadata(
                    method = "POST",
                    tenant = "tenant_post",
                    catalog = "lake",
                    subpath = "/namespaces",
                    query = null,
                    requestBody = payload.toByteArray(),
                )
            }.isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            assertThat(standardHits.get()).isEqualTo(1)
        }
    }

    @Test
    fun `whale 421 pins direct whale owner pod when whaleOwnerUrlPattern is configured`() {
        val whaleOwnerHits = AtomicInteger()
        val whaleOwner =
            serve { ex ->
                whaleOwnerHits.incrementAndGet()
                reply(ex, validBody().toByteArray())
            }
        val whaleServiceHits = AtomicInteger()
        val whaleService =
            serve { ex ->
                whaleServiceHits.incrementAndGet()
                reply(ex, """{"error":"not owner","owner":"localhost","class":"whale"}""".toByteArray(), status = 421)
            }
        val standard =
            serve { ex ->
                reply(ex, """{"error":"not owner","class":"whale"}""".toByteArray(), status = 421)
            }
        HogliteClient(
            standardUrl = url(standard),
            whaleUrl = url(whaleService),
            whaleOwnerUrlPattern = "http://{owner}:${whaleOwner.address.port}",
        ).use { base ->
            val client = base.forRequest(TOKEN)
            val ns = client.readScopedNamespace("tenant_whale_multi", "lake", "reports")
            assertThat(ns?.name).isEqualTo("reports")
            assertThat(whaleServiceHits.get()).isEqualTo(1)
            assertThat(whaleOwnerHits.get()).isEqualTo(1)
        }
    }

    @Test
    fun `interrupted scoped GET keeps healthy owner pin and does not retry`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val ownerHits = AtomicInteger()
        val owner =
            serve { ex ->
                val n = ownerHits.incrementAndGet()
                if (n == 2) {
                    entered.countDown()
                    release.await(5, TimeUnit.SECONDS)
                }
                reply(ex, validBody().toByteArray())
            }
        val standardHits = AtomicInteger()
        val standard =
            serve { ex ->
                standardHits.incrementAndGet()
                reply(ex, """{"error":"not owner","owner":"localhost"}""".toByteArray(), status = 421)
            }
        try {
            HogliteClient(
                standardUrl = url(standard),
                ownerUrlPattern = "http://{owner}:${owner.address.port}",
                readTimeoutMs = 2_000,
            ).use { base ->
                val client = base.forRequest(TOKEN)
                assertThat(client.readScopedNamespace("tenant_int", "lake", "reports")?.name).isEqualTo("reports")
                assertThat(standardHits.get()).isEqualTo(1)

                val err = AtomicReference<Throwable?>()
                val worker =
                    Thread {
                        try {
                            client.readScopedNamespace("tenant_int", "lake", "reports")
                        } catch (t: Throwable) {
                            err.set(t)
                        }
                    }
                worker.start()
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue()
                worker.interrupt()
                worker.join(5_000)
                assertThat(err.get()).isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
                // Pin was NOT evicted and standard service was NOT hit again.
                assertThat(standardHits.get()).isEqualTo(1)
                release.countDown()
                assertThat(client.readScopedNamespace("tenant_int", "lake", "reports")?.name).isEqualTo("reports")
                assertThat(standardHits.get()).isEqualTo(1)
            }
        } finally {
            release.countDown()
        }
    }

    /** A compact token whose only claim is [exp]; the client reads it, nothing verifies it. */
    private fun tokenExpiring(exp: Long): String = tokenWith("""{"exp":$exp}""")

    /** An unexpired compact token issued at [iat]; the client reads it, nothing verifies it. */
    private fun tokenIssuedAt(iat: Long): String = tokenWith("""{"exp":${iat + 3600},"iat":$iat}""")

    private fun tokenWith(claims: String): String {
        val enc = Base64.getUrlEncoder().withoutPadding()
        return enc.encodeToString("""{"alg":"ES256"}""".toByteArray()) + "." +
            enc.encodeToString(claims.toByteArray()) + "." + enc.encodeToString("sig".toByteArray())
    }

    companion object {
        // Synthetic compact values stand in for authority that the caller already verifies.
        private const val TOKEN = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlLW9uZSJ9.c2ln"
        private const val OTHER_TOKEN = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlLXR3byJ9.c2ln"
    }
}
