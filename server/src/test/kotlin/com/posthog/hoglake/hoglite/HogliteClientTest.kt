package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.RequestAdmission
import com.posthog.hoglake.api.RequestDispatcher
import com.posthog.hoglake.model.HoglakeException
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatCode
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.io.IOException
import java.net.InetSocketAddress
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * HogliteClient's retry taxonomy and circuit breaker, against a scripted
 * HTTP server: the 421 re-pin, the 503 retry, the transport-failure
 * breaker, the retry-budget cap, and the dedup arm (a retried tx reuses
 * the caller's txid verbatim).
 *
 * Not a live-engine suite — hoglite itself is faked — so this runs in
 * the unit phase, no HOGLITE_BINARY needed.
 */
class HogliteClientTest {
    private val servers = mutableListOf<HttpServer>()

    /** The production dispatcher, so [underRequest] carries the admission the way the seam does. */
    private val requests = RequestDispatcher(threads = 4, threadNamePrefix = "test-request")

    /** The executors of the concurrent fixtures ([concurrently]): shut down with the servers. */
    private val executors = mutableListOf<ExecutorService>()

    @AfterEach
    fun stop() {
        servers.forEach { it.stop(0) }
        executors.forEach { it.shutdownNow() }
        requests.close()
    }

    /** Serve [server]'s exchanges concurrently, on an executor [stop] shuts down. */
    private fun concurrently(server: HttpServer) {
        server.executor = Executors.newCachedThreadPool().also { executors += it }
    }

    /**
     * A scripted endpoint: each call consumes one [Step] (status + body + headers), then repeats the last.
     * A negative status drops the connection unanswered: a transport failure.
     */
    private class Step(val status: Int, val body: String = "", val headers: Map<String, String> = emptyMap())

    private val servedBodies = ConcurrentLinkedQueue<String>()

    private fun serve(vararg steps: Step): Pair<HttpServer, AtomicInteger> {
        val calls = AtomicInteger()
        val bodies = servedBodies
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            val i = calls.getAndIncrement()
            bodies += ex.requestBody.readBytes().decodeToString()
            val step = steps[minOf(i, steps.size - 1)]
            // HttpServer closes the connection on a handler's exception.
            if (step.status < 0) throw IllegalStateException("scripted connection drop")
            step.headers.forEach { (name, value) -> ex.responseHeaders.add(name, value) }
            ex.sendResponseHeaders(step.status, step.body.toByteArray().size.toLong())
            ex.responseBody.use { it.write(step.body.toByteArray()) }
        }
        server.start()
        servers += server
        return server to calls
    }

    private val sleeps = ConcurrentLinkedQueue<Long>()

    private fun client(
        url: String,
        threshold: Int = 10,
        budgetMs: Long = 2_000,
        ownerUrlPattern: String = "",
    ) = HogliteClient(
        standardUrl = url,
        ownerUrlPattern = ownerUrlPattern,
        retryBudgetMs = budgetMs,
        circuitFailureThreshold = threshold,
        circuitOpenMs = 250,
        sleeper = { sleeps += it },
    )

    private fun txOne(client: HogliteClient): List<HogliteQueryResult> =
        client.tx(
            "t",
            "tx-" + UUID.randomUUID(),
            null,
            listOf(HogliteStatement("SELECT 1", emptyList())),
        )

    @Test
    fun `a 421 re-pins to the hinted owner and retries with the body byte-identical`() {
        val (ownerServer, ownerCalls) =
            serve(
                Step(200, "{\"results\":[{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":1}]}"),
            )
        val ownerPort = ownerServer.address.port
        // The 421 hint names the owner; the chart's headless-name
        // pattern turns it into a routable URL (here: the port IS the
        // "pod name", so the pattern reconstructs the second server).
        val (entryServer, entryCalls) =
            serve(Step(421, "{\"error\":\"misdirected\",\"owner\":\"$ownerPort\"}"))
        val c =
            client(
                "http://127.0.0.1:${entryServer.address.port}",
                ownerUrlPattern = "http://127.0.0.1:{owner}",
            )
        assertThat(txOne(c).single().rows.single().single()).isEqualTo(1)
        assertThat(entryCalls.get()).isEqualTo(1)
        assertThat(ownerCalls.get()).isEqualTo(1)
        // The retry re-sends the SAME bytes (same txid: at-most-once
        // depends on it) and backed off 200ms rather than spinning.
        assertThat(servedBodies.toList()).hasSize(2)
        assertThat(servedBodies.first()).isEqualTo(servedBodies.last())
        assertThat(sleeps).containsExactly(200L)
        // And the pin sticks: the next call goes straight to the owner.
        servedBodies.clear()
        txOne(c)
        assertThat(entryCalls.get()).isEqualTo(1)
        assertThat(ownerCalls.get()).isEqualTo(2)
    }

    @Test
    fun `a 503 retries within the budget and does not feed the breaker`() {
        val (server, calls) =
            serve(
                Step(503, "owner lost"),
                Step(200, "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}"),
            )
        val c = client("http://127.0.0.1:${server.address.port}", threshold = 1)
        txOne(c)
        assertThat(calls.get()).isEqualTo(2)
        // Breaker threshold 1: had the 503 counted, the NEXT call would
        // fail fast. It must not.
        txOne(c)
        assertThat(calls.get()).isEqualTo(3)
    }

    @Test
    fun `a 503 past the budget is the typed 503`() {
        val (server, _) = serve(Step(503, "owner lost"))
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 300)
        assertThatThrownBy { txOne(c) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
    }

    @Test
    fun `transport failures trip the breaker and an open breaker fails fast`() {
        val (server, calls) = serve(Step(200, "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}"))
        val port = server.address.port
        server.stop(0)
        val c = client("http://127.0.0.1:$port", threshold = 2, budgetMs = 400)
        // Threshold 2: two calls whose attempts all fail open it.
        assertThatThrownBy { txOne(c) }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThatThrownBy { txOne(c) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("circuit is open")
    }

    @Test
    fun `a transport failure against an owner pin clears the pin and does not feed the pool breaker`() {
        // The service hints an owner, the owner is dead, and the service
        // answers the re-routed retry itself. Threshold 1: ONE counted
        // transport failure opens the standard breaker, so if the dead
        // owner counted, the retry through the service would be refused
        // "circuit is open" — one dead pod failing every tenant (#679).
        //
        // MUTATION: call `breaker.onFailure()` for an owner pin too and
        // the first assertion reds with the open-circuit refusal.
        val (dead, _) = serve(Step(200, writeAnswer))
        val deadPort = dead.address.port
        dead.stop(0)
        val (entry, entryCalls) =
            serve(
                Step(421, "{\"error\":\"misdirected\",\"owner\":\"$deadPort\"}"),
                Step(200, writeAnswer),
            )
        val c = client(url(entry), threshold = 1, ownerUrlPattern = "http://127.0.0.1:{owner}")
        assertThat(txOne(c).single().rows.single().single()).isEqualTo(1)
        assertThat(entryCalls.get()).isEqualTo(2)
        // The pin was cleared: the next call goes to the service, not
        // back to the dead owner.
        txOne(c)
        assertThat(entryCalls.get()).isEqualTo(3)
    }

    @Test
    fun `a dead owner pin does not spend the half-open trial`() {
        // Tenant t is pinned to a live owner, the owner dies, and the
        // service's own silence opens the standard breaker (threshold
        // 1). Past the open window the half-open trial belongs to the
        // service: the dead pin's failure reports nothing, so had it
        // spent the trial the breaker would re-open on the cleared
        // pin's retry and refuse it without the service ever being
        // tried.
        //
        // MUTATION: `admit(fullTimeout = !cutShort)` in place of
        // `admit(trial = pin !is Route.Owner, ...)` and the last call
        // reds with "circuit is open".
        val (owner, ownerCalls) = serve(Step(200, writeAnswer))
        val (entry, entryCalls) =
            serve(
                Step(421, "{\"error\":\"misdirected\",\"owner\":\"${owner.address.port}\"}"),
                Step(-1),
                Step(200, writeAnswer),
            )
        val c = client(url(entry), threshold = 1, ownerUrlPattern = "http://127.0.0.1:{owner}")
        txOne(c)
        assertThat(ownerCalls.get()).isEqualTo(1)
        owner.stop(0)
        assertThatThrownBy {
            c.tx("u", "tx-" + UUID.randomUUID(), null, listOf(HogliteStatement("SELECT 1", emptyList())))
        }.isInstanceOf(HoglakeException.BackendUnavailable::class.java).hasMessageContaining("circuit is open")
        Thread.sleep(300) // past circuitOpenMs (250)
        assertThat(txOne(c).single().rows.single().single()).isEqualTo(1)
        assertThat(entryCalls.get()).isEqualTo(3)
    }

    @Test
    fun `an owner's answer neither closes the breaker nor takes the service's half-open trial`() {
        // Tenant t is pinned to a live owner; the service itself is dead
        // (every call after the 421 drops), and two transport failures
        // of tenant u's open the standard breaker (threshold 2). Past the
        // open window t's owner answers 200: that proves one pod, not
        // the service, so the breaker stays open and u's next call takes
        // the half-open trial, fails it, and is refused after ONE attempt
        // at the service. Had the owner's answer closed the breaker, u
        // would find it closed with the count at zero and spend TWO
        // attempts re-opening it — and with live owners answering often
        // enough, a dead service would never trip it at all (#679).
        //
        // MUTATION: call `breaker.onSuccess()` for an owner's answer too
        // and the last count reds at 5.
        val (owner, ownerCalls) = serve(Step(200, writeAnswer))
        val (entry, entryCalls) =
            serve(
                Step(421, "{\"error\":\"misdirected\",\"owner\":\"${owner.address.port}\"}"),
                Step(-1),
            )
        val c = client(url(entry), threshold = 2, ownerUrlPattern = "http://127.0.0.1:{owner}")

        fun txU() =
            catchThrowable {
                c.tx("u", "tx-" + UUID.randomUUID(), null, listOf(HogliteStatement("SELECT 1", emptyList())))
            }

        txOne(c)
        assertThat(ownerCalls.get()).isEqualTo(1)
        assertThat(txU()).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("circuit is open")
        assertThat(entryCalls.get()).describedAs("the 421, then the two failures that opened it").isEqualTo(3)
        Thread.sleep(300) // past circuitOpenMs (250)
        assertThat(txOne(c).single().rows.single().single()).isEqualTo(1)
        assertThat(ownerCalls.get()).isEqualTo(2)
        assertThat(txU()).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("circuit is open")
        assertThat(entryCalls.get()).describedAs("u's call was the service's one half-open trial").isEqualTo(4)
    }

    @Test
    fun `a call that will not send does not spend the half-open trial`() {
        // The service's silence opens the standard breaker (threshold 1).
        // Past the open window tenant t's call goes to its dead owner pin
        // (not a trial), clears the pin and backs off past its budget, so
        // its next iteration routes to the service with nothing left. That
        // iteration is refused for the budget without sending; had it
        // asked the half-open breaker first, it would have spent the one
        // trial with nothing to report, and u's call right after would be
        // refused "circuit is open" for another window with the service
        // never tried.
        //
        // MUTATION: ask `breaker.admit` before the budget check and the
        // last call reds with "circuit is open".
        val (owner, ownerCalls) = serve(Step(200, writeAnswer))
        val (entry, entryCalls) =
            serve(
                Step(421, "{\"error\":\"misdirected\",\"owner\":\"${owner.address.port}\"}"),
                Step(-1),
                Step(200, writeAnswer),
            )
        val drain = AtomicBoolean(false)
        val c =
            HogliteClient(
                standardUrl = url(entry),
                ownerUrlPattern = "http://127.0.0.1:{owner}",
                retryBudgetMs = 400,
                circuitFailureThreshold = 1,
                circuitOpenMs = 250,
                sleeper = { if (drain.get()) Thread.sleep(450) },
            )

        fun txU() = c.tx("u", "tx-" + UUID.randomUUID(), null, listOf(HogliteStatement("SELECT 1", emptyList())))

        txOne(c)
        assertThat(ownerCalls.get()).isEqualTo(1)
        owner.stop(0)
        assertThatThrownBy { txU() }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("circuit is open")
        assertThat(entryCalls.get()).describedAs("the 421, then the failure that opened it").isEqualTo(2)
        Thread.sleep(300) // past circuitOpenMs (250)
        drain.set(true)
        assertThatThrownBy { txOne(c) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("did not answer")
        assertThat(entryCalls.get()).describedAs("t's call sent nothing to the service").isEqualTo(2)
        assertThat(txU().single().affected).isEqualTo(1)
        assertThat(entryCalls.get()).describedAs("u's call was the service's half-open trial").isEqualTo(3)
    }

    @Test
    fun `a request's call budget is capped at what it has left of its admission bound`() {
        // A SLOW engine (answers 200 after 3 s) and a 10 s retry budget,
        // read on behalf of a request that queued 4 s of its 5 s
        // admission bound: the call has 1 s, not 10, so its one attempt
        // times out after ~1 s and the exhaustion names the capped
        // budget. Without the cap the attempt waits out the 3 s and the
        // call SUCCEEDS — for a caller the dispatcher had already
        // charged 4 s, holding a request thread the whole time (#679).
        // (A `tx` is not capped: the next test.)
        //
        // MUTATION: set `deadline` from `retryBudgetMs` alone and this
        // reds: no throw, after 3 s.
        val server = slowServer(3_000)
        val c = client(url(server), budgetMs = 10_000)
        val started = System.nanoTime()
        val thrown = underRequest(budgetMs = 5_000, queuedMs = 4_000) { catchThrowable { c.query("t", "SELECT 1") } }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        assertThat(thrown)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("1000ms retry budget")
            .hasMessageContaining("capped")
        assertThat(elapsedMs).isLessThan(2_500)
        // The typed scoped reads are capped the same way: 1 s of their
        // 5 s, so each gives up before the engine's 3 s answer.
        //
        // MUTATION: pass `readTimeoutMs` instead of the capped budget to
        // `HogliteScopedNamespaceRead.read`, `readTable` or `readScan`
        // (or bypass `scopedRead`) and that read reds at ~3 s.
        for ((name, read) in scopedReads(c.forRequest("a.b.c"))) {
            val scopedStarted = System.nanoTime()
            val scoped = underRequest(budgetMs = 5_000, queuedMs = 4_000) { catchThrowable { read() } }
            assertThat(scoped).describedAs(name).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            assertThat((System.nanoTime() - scopedStarted) / 1_000_000).describedAs(name).isLessThan(2_500)
        }
        // A forwarded local-only list is capped as those reads are; a
        // forwarded create or delete is not, for the write tx's reason
        // (cut short after it was sent, its outcome is unknown), so it
        // waits out the engine's 3 s and is answered.
        //
        // MUTATION: pass `capped = true` for every method in
        // `forwardScopedMetadata` and POST and DELETE red on a throw
        // after ~1 s; `capped = false` and GET reds at ~3 s.
        for ((method, forward) in scopedForwards(c.forRequest("a.b.c"))) {
            val forwardStarted = System.nanoTime()
            val forwarded = underRequest(budgetMs = 5_000, queuedMs = 4_000) { catchThrowable { forward() } }
            val forwardMs = (System.nanoTime() - forwardStarted) / 1_000_000
            if (method == "GET") {
                assertThat(forwarded).describedAs(method).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                assertThat(forwardMs).describedAs(method).isLessThan(2_500)
            } else {
                assertThat(forwarded).describedAs(method).isNull()
                assertThat(forwardMs).describedAs(method).isGreaterThanOrEqualTo(3_000)
            }
        }
        // Outside a request the configured budget is the budget, so the
        // same slow engine is waited for and answers.
        assertThat(c.query("t", "SELECT 1").rows.single().single()).isEqualTo(1)
    }

    @Test
    fun `a tx is not capped by its request's admission bound, so its attempt is never cut short`() {
        // The same late request (4 s of its 5 s bound queued, 1 s left)
        // and slow engine, for a `tx`. Capped, its one attempt would be
        // cut to 1 s after it was sent and time out as COMMIT OUTCOME
        // UNKNOWN; refused before sending instead, every write the cap
        // engages for would 503, where PostgreSQL still tries the same
        // late commit. So a tx runs on the configured retry budget and
        // the engine's 3 s answer commits.
        //
        // MUTATION: cap a tx's budget like a read's (drop `takeIf {
        // txid == null }`) and this reds: CommitOutcomeUnknown after ~1 s.
        val server = slowServer(3_000)
        val c = client(url(server), budgetMs = 10_000)
        assertThat(underRequest(budgetMs = 5_000, queuedMs = 4_000) { txOne(c) }.single().affected).isEqualTo(1)
    }

    @Test
    fun `late requests whose capped attempts time out do not open the breaker over a healthy service`() {
        // A service that answers every call in 2 s, and two LATE reads
        // (4 s of a 5 s admission bound queued): each one's single
        // attempt gets the 1 s the cap leaves and times out. Threshold 2:
        // had those timeouts counted as the pool's transport failures,
        // the breaker would be open and a FRESH request, which has the
        // full 5 s read timeout and would be answered, refused fast. The
        // timeout is the late request's, not the pool's.
        //
        // MUTATION: call `breaker.onFailure()` for a cut-short timeout
        // too (drop the `!(cutShort && timedOut(e))` test) and the fresh
        // request reds with "circuit is open". Drop the `retryFits` check
        // in `backoff` and `sleeps` reds with two 200 ms backoffs that no
        // retry could follow.
        val server = slowServer(2_000)
        val c = client(url(server), threshold = 2, budgetMs = 10_000)
        repeat(2) {
            assertThat(underRequest(budgetMs = 5_000, queuedMs = 4_000) { catchThrowable { c.query("t", "SELECT 1") } })
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("1000ms retry budget")
                .hasMessageContaining("timed out")
        }
        assertThat(sleeps).describedAs("no backoff after the last attempt that could fit").isEmpty()
        assertThat(underRequest(budgetMs = 5_000, queuedMs = 0) { c.query("t", "SELECT 1") }.rows.single().single())
            .isEqualTo(1)
    }

    @Test
    fun `a late request does not take the half-open trial, so a fresh one reaches the recovered service`() {
        // One dropped connection opens the standard breaker (threshold
        // 1); the service then recovers, answering in 2 s. Past the open
        // window a LATE read arrives first: its attempt would get the
        // 1 s floor and time out against a healthy service, so it is
        // refused as while open, having sent nothing, and the half-open
        // trial goes to the fresh read after it, which is answered.
        //
        // MUTATION: let `admit` spend the trial whatever `fullTimeout`
        // says and the late read is sent, times out after ~1 s, and reds
        // on "circuit is open".
        val dropping = AtomicBoolean(true)
        val arrived = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            arrived.incrementAndGet()
            // HttpServer closes the connection on a handler's exception.
            if (dropping.get()) throw IllegalStateException("scripted connection drop")
            Thread.sleep(2_000)
            ex.sendResponseHeaders(200, queryAnswer.length.toLong())
            ex.responseBody.use { it.write(queryAnswer.toByteArray()) }
        }
        concurrently(server)
        server.start()
        servers += server
        val c = client(url(server), threshold = 1, budgetMs = 10_000)
        assertThat(underRequest(budgetMs = 5_000, queuedMs = 0) { catchThrowable { c.query("u", "SELECT 1") } })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("circuit is open")
        assertThat(arrived.get()).isEqualTo(1)
        dropping.set(false)
        Thread.sleep(300) // past circuitOpenMs (250)

        val started = System.nanoTime()
        assertThat(underRequest(budgetMs = 5_000, queuedMs = 4_000) { catchThrowable { c.query("t", "SELECT 1") } })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("circuit is open")
        assertThat((System.nanoTime() - started) / 1_000_000).isLessThan(500)
        assertThat(arrived.get()).describedAs("the late read sent nothing").isEqualTo(1)
        assertThat(underRequest(budgetMs = 5_000, queuedMs = 0) { c.query("t", "SELECT 1") }.rows.single().single())
            .isEqualTo(1)
        assertThat(arrived.get()).isEqualTo(2)
    }

    /** Each typed scoped read on [c], by the name its bulkhead refusal gives it. */
    private fun scopedReads(c: HogliteClient): List<Pair<String, () -> Any?>> =
        listOf(
            "namespace" to { c.readScopedNamespace("t", "lake", "reports") },
            "table" to { c.readScopedTable("t", "lake", "reports", "metrics") },
            "scan" to { c.readScopedScan("t", "lake", "reports", "metrics", 5L, UUID.randomUUID()) },
        )

    /** Each local-only metadata forward on [c], by its method. */
    private fun scopedForwards(c: HogliteClient): List<Pair<String, () -> Any?>> =
        listOf(
            "GET" to { c.forwardScopedMetadata("GET", "t", "lake", "/namespaces", null, null) },
            "POST" to {
                c.forwardScopedMetadata(
                    "POST",
                    "t",
                    "lake",
                    "/namespaces",
                    null,
                    "{\"namespace\":[\"reports\"]}".toByteArray(),
                )
            },
            "DELETE" to { c.forwardScopedMetadata("DELETE", "t", "lake", "/namespaces/reports", null, null) },
        )

    @Test
    fun `a scoped read's permit wait is charged against its capped timeout`() {
        // One permit, held by another request. A late read (1 s of its
        // capped budget left) waits ~150 ms for it, then reads from an
        // engine that answers in 3 s: the read is handed what is left of
        // the 1 s, ~850 ms, so it gives up ~1 s after it started, not
        // 1 s after the permit came.
        //
        // MUTATION: hand the read the pre-wait `budgetMs` in `scopedRead`
        // and this reds at ~1150 ms.
        val server = slowServer(3_000)
        val root =
            HogliteClient(standardUrl = url(server), retryBudgetMs = 10_000, maxConcurrentCalls = 1, sleeper = {})
        val holder = RequestAdmission(System.nanoTime(), 30_000)
        assertThat(root.takeRequestPermit(holder, System.nanoTime() + TimeUnit.SECONDS.toNanos(30), "holder"))
            .isTrue()
        val releaser =
            Thread {
                await(5_000) { root.permitQueueLength == 1 }
                Thread.sleep(150)
                root.releaseRequestPermit(holder)
            }
        releaser.start()
        val started = System.nanoTime()
        val thrown =
            underRequest(budgetMs = 5_000, queuedMs = 4_000) {
                catchThrowable { root.forRequest("a.b.c").readScopedNamespace("t", "lake", "reports") }
            }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        releaser.join(5_000)
        assertThat(thrown).isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThat(elapsedMs).describedAs("the wait and the read share the 1 s").isBetween(950L, 1_100L)
        assertThat(root.callsInFlight).isEqualTo(0)
    }

    /** An engine that answers every call 200 after [delayMs]: a query's answer on `/query`, a write's on `/tx`. */
    private fun slowServer(delayMs: Long): HttpServer {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            servedBodies += ex.requestBody.readBytes().decodeToString()
            Thread.sleep(delayMs)
            val answer = if (ex.requestURI.path.endsWith("/query")) queryAnswer else writeAnswer
            ex.sendResponseHeaders(200, answer.length.toLong())
            ex.responseBody.use { it.write(answer.toByteArray()) }
        }
        // Concurrently: an abandoned slow exchange must not queue the next.
        concurrently(server)
        server.start()
        servers += server
        return server
    }

    @Test
    fun `the permit is per request, so an operation's later calls run under its first`() {
        // One permit, one request, several calls: the operation takes the
        // permit once (`underRequestPermit`, as the store does around
        // `catalogOperation`) and every call inside runs under it rather
        // than queueing for a second one it could only get from itself.
        // A bare call outside an operation takes and returns its own.
        //
        // MUTATION: drop the `holders.add` check in `takeRequestPermit`
        // and the first call inside the operation waits 200 ms for the
        // permit the operation holds, then is refused.
        val (server, calls) = serve(Step(200, writeAnswer))
        val root =
            HogliteClient(
                standardUrl = url(server),
                retryBudgetMs = 10_000,
                maxConcurrentCalls = 1,
                sleeper = {},
            )
        underRequest(budgetMs = 30_000, queuedMs = 0) {
            root.underRequestPermit("a two-call operation") {
                assertThat(root.callsInFlight).isEqualTo(1)
                txOne(root)
                assertThat(root.callsInFlight).describedAs("the call ran under the operation's permit").isEqualTo(1)
                txOne(root.forRequest("tok"))
            }
            assertThat(root.callsInFlight).describedAs("the operation returned its permit").isEqualTo(0)
            txOne(root)
            assertThat(root.callsInFlight).isEqualTo(0)
        }
        assertThat(calls.get()).isEqualTo(3)
    }

    @Test
    fun `the bulkhead refuses a request's call past max_concurrent_calls and lets background work through`() {
        // One permit. A request's call parks on the engine (a latch the
        // test holds); a second request's call is refused within the
        // bulkhead wait, having sent nothing; a call with no ambient
        // request — a background loop's — is not gated and reaches the
        // engine. Releasing the latch returns the permit.
        //
        // MUTATION: drop the `admit` call (or `gate?.release()`) and the
        // refusal assertion reds (or the final call after release does).
        val release = CountDownLatch(1)
        val arrived = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            arrived.incrementAndGet()
            release.await(10, TimeUnit.SECONDS)
            ex.sendResponseHeaders(200, writeAnswer.length.toLong())
            ex.responseBody.use { it.write(writeAnswer.toByteArray()) }
        }
        // The default executor serves one exchange at a time, which would
        // make the engine the bulkhead.
        concurrently(server)
        server.start()
        servers += server
        val root =
            HogliteClient(
                standardUrl = url(server),
                retryBudgetMs = 10_000,
                maxConcurrentCalls = 1,
                sleeper = {},
            )
        // A per-request clone shares its root's bulkhead.
        val holder = Thread { underRequest(budgetMs = 30_000, queuedMs = 0) { txOne(root.forRequest("tok")) } }
        holder.start()
        await(5_000) { arrived.get() == 1 }
        assertThat(root.callsInFlight).isEqualTo(1)

        val started = System.nanoTime()
        val refused = underRequest(budgetMs = 30_000, queuedMs = 0) { catchThrowable { txOne(root) } }
        val waitedMs = (System.nanoTime() - started) / 1_000_000
        assertThat(refused)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("max_concurrent_calls")
        assertThat(waitedMs).isBetween(HogliteClient.BULKHEAD_WAIT_MS - 50, 2_000L)
        assertThat(arrived.get()).describedAs("a refused call sends nothing").isEqualTo(1)
        // The typed scoped reads hold the request thread too, so each
        // takes the same permit and is refused the same way.
        //
        // MUTATION: bypass `scopedRead` in `readScopedTable` or
        // `readScopedScan` and that read reaches the parked engine.
        for ((name, read) in scopedReads(root.forRequest("a.b.c"))) {
            assertThat(underRequest(budgetMs = 30_000, queuedMs = 0) { catchThrowable { read() } })
                .describedAs(name)
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("max_concurrent_calls")
                .hasMessageContaining("GET scoped $name read")
            assertThat(arrived.get()).describedAs(name).isEqualTo(1)
        }
        // So does every local-only metadata forward, a mutation included.
        //
        // MUTATION: call `HogliteScopedNamespaceRead.forwardMetadata`
        // bare in `forwardScopedMetadata` and each forward reaches the
        // parked engine.
        for ((method, forward) in scopedForwards(root.forRequest("a.b.c"))) {
            assertThat(underRequest(budgetMs = 30_000, queuedMs = 0) { catchThrowable { forward() } })
                .describedAs(method)
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("max_concurrent_calls")
                .hasMessageContaining("$method scoped metadata forward")
            assertThat(arrived.get()).describedAs(method).isEqualTo(1)
        }

        val background = Thread { txOne(root) }
        background.start()
        await(5_000) { arrived.get() == 2 }
        assertThat(root.callsInFlight).describedAs("background work holds no permit").isEqualTo(1)

        release.countDown()
        holder.join(10_000)
        background.join(10_000)
        assertThat(root.callsInFlight).isEqualTo(0)
        assertThat(underRequest(budgetMs = 30_000, queuedMs = 0) { txOne(root) }.single().affected).isEqualTo(1)
    }

    @Test
    fun `a full backend lets one request wait and refuses the next at once`() {
        // One permit, held by a request parked on the engine. A second
        // request waits for it (BULKHEAD_MAX_WAITERS); a third finds the
        // backend full AND the waiter there, and is refused without
        // waiting, so its request thread goes straight back to the
        // dispatcher. Were every arrival let wait 200 ms, a stall would
        // cost the other backends a thread per arrival (#679).
        //
        // MUTATION: drop the `waiting.incrementAndGet() >
        // BULKHEAD_MAX_WAITERS` branch (always wait) and the third
        // refusal reds on its elapsed time and message.
        val release = CountDownLatch(1)
        val arrived = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            arrived.incrementAndGet()
            release.await(10, TimeUnit.SECONDS)
            ex.sendResponseHeaders(200, writeAnswer.length.toLong())
            ex.responseBody.use { it.write(writeAnswer.toByteArray()) }
        }
        concurrently(server)
        server.start()
        servers += server
        val root =
            HogliteClient(
                standardUrl = url(server),
                retryBudgetMs = 10_000,
                maxConcurrentCalls = 1,
                sleeper = {},
            )
        val holder = Thread { underRequest(budgetMs = 30_000, queuedMs = 0) { txOne(root) } }
        holder.start()
        await(5_000) { arrived.get() == 1 }
        val waiterRefusal = AtomicReference<Throwable?>()
        val waiter =
            Thread {
                waiterRefusal.set(underRequest(budgetMs = 30_000, queuedMs = 0) { catchThrowable { txOne(root) } })
            }
        try {
            waiter.start()
            await(5_000) { root.permitWaiters == 1 }

            val started = System.nanoTime()
            val refused = underRequest(budgetMs = 30_000, queuedMs = 0) { catchThrowable { txOne(root) } }
            val waitedMs = (System.nanoTime() - started) / 1_000_000
            assertThat(refused)
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("max_concurrent_calls")
                .hasMessageContaining("already waiting")
            assertThat(waitedMs).isLessThan(HogliteClient.BULKHEAD_WAIT_MS / 2)
            waiter.join(5_000)
            assertThat(waiterRefusal.get())
                .describedAs("the one waiter waited out its 200 ms")
                .hasMessageContaining("none freed within")
            assertThat(root.permitWaiters).isEqualTo(0)
            assertThat(arrived.get()).describedAs("neither refused request sent anything").isEqualTo(1)
        } finally {
            release.countDown()
            holder.join(10_000)
            waiter.join(10_000)
        }
        assertThat(root.callsInFlight).isEqualTo(0)
    }

    @Test
    fun `a permit given back goes to the request already waiting, not to one that arrives after`() {
        // One permit, held; a waiter parked for it in the fair queue. The
        // holder gives it back and, on the same thread, before the waiter
        // can wake, a third request asks: the free permit is the
        // waiter's, so the late arrival is refused and the waiter
        // admitted. The zero-timeout first take respects the queue; a
        // barging one would grab the permit the release just freed, and
        // the waiter that arrived first would be refused at the end of
        // its 200 ms.
        //
        // MUTATION: make the first take `gate.tryAcquire()` and this reds:
        // the late arrival is admitted and the waiter refused.
        val root = HogliteClient(standardUrl = "http://127.0.0.1:1", maxConcurrentCalls = 1, sleeper = {})
        val far = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        val holder = RequestAdmission(System.nanoTime(), 30_000)
        assertThat(root.takeRequestPermit(holder, far, "holder")).isTrue()
        val waiter = RequestAdmission(System.nanoTime(), 30_000)
        val waited = AtomicReference<Any?>()
        val waiting =
            Thread { waited.set(runCatching { root.takeRequestPermit(waiter, far, "waiter") }.fold({ it }, { it })) }
        waiting.start()
        try {
            // In the semaphore's own queue, not just counted by
            // `permitWaiters` on its way there: from here the free
            // permit is the waiter's.
            await(5_000) { root.permitQueueLength == 1 }

            // Nothing between the release and the late take that could
            // load a class (a `catchThrowable` lambda's, the first time)
            // and give the waiter time to wake: the window a barging take
            // would win in is microseconds.
            val lateArrival = RequestAdmission(System.nanoTime(), 30_000)
            root.releaseRequestPermit(holder)
            val lateTake = runCatching { root.takeRequestPermit(lateArrival, far, "late") }
            waiting.join(5_000)
            if (lateTake.getOrNull() == true) root.releaseRequestPermit(lateArrival)
            val late = lateTake.exceptionOrNull()

            assertThat(late)
                .describedAs("the late arrival is refused")
                .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
                .hasMessageContaining("max_concurrent_calls")
            assertThat(waited.get()).describedAs("the waiter took the permit").isEqualTo(true)
            assertThat(root.callsInFlight).isEqualTo(1)
        } finally {
            waiting.join(5_000)
        }
        if (waited.get() == true) root.releaseRequestPermit(waiter)
        assertThat(root.callsInFlight).isEqualTo(0)
    }

    /**
     * Run [block] as a dispatched request would: on a request thread of
     * [requests], under the admission context element the seam installs
     * (`installBlockingDispatch`), for an admission that queued
     * [queuedMs] of [budgetMs]. Through the real carrier rather than a
     * bare `holder.set`, so what the client reads in `call` is what a
     * handler's call reads.
     */
    private fun <T> underRequest(
        budgetMs: Long,
        queuedMs: Long,
        block: () -> T,
    ): T {
        val admission = RequestAdmission(System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(queuedMs), budgetMs)
        return runBlocking {
            withContext(requests.dispatcher + RequestAdmission.element(admission)) {
                admission.admit(System.nanoTime())
                block()
            }
        }
    }

    private fun await(
        timeoutMs: Long,
        condition: () -> Boolean,
    ) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "condition not met within ${timeoutMs}ms" }
            Thread.sleep(10)
        }
    }

    @Test
    fun `a deterministic refusal surfaces on first sight`() {
        val (server, calls) =
            serve(Step(422, "{\"error\":\"syntax error\",\"code\":\"refused\"}"))
        val c = client("http://127.0.0.1:${server.address.port}")
        assertThatThrownBy { txOne(c) }.isInstanceOf(HogliteRejected::class.java)
        assertThat(calls.get()).isEqualTo(1)
    }

    @Test
    fun `a tx or readTx body over the engine cap is refused before it is sent`() {
        val (server, calls) = serve(Step(200, "{\"results\":[{\"cols\":[],\"rows\":[],\"affected\":1}]}"))
        val c = client("http://127.0.0.1:${server.address.port}")
        val over = listOf(HogliteStatement("SELECT ?", listOf("x".repeat(HogliteClient.MAX_TX_BODY_BYTES))))
        assertThatThrownBy { c.tx("t", "tx-big", null, over) }
            .isExactlyInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("over hoglited's 67108864-byte /tx limit")
        assertThatThrownBy { c.readTx("t", over) }
            .isExactlyInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("over hoglited's 67108864-byte /tx limit")
        assertThat(calls.get()).isZero()
        assertThat(sleeps).isEmpty()
    }

    @Test
    fun `malformed successful write arrays are unknown with the original txid`() {
        for (body in listOf(
            "{}", "{\"results\":null}", "{\"results\":[]}", "not-json",
            "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]} {}",
            "{\"results\":[{}]}", "{\"results\":[null]}", "{\"results\":[1]}",
            "{\"results\":[{\"cols\":[1],\"rows\":[],\"affected\":0}]}",
            "{\"results\":[{\"cols\":[\"a\"],\"rows\":[[1,2]],\"affected\":0}]}",
            "{\"results\":[{\"cols\":[],\"rows\":[1],\"affected\":0}]}",
            "{\"results\":[{\"cols\":[],\"rows\":[],\"affected\":0.5}]}",
            "{\"results\":[{\"cols\":[],\"rows\":[],\"affected\":9223372036854775808}]}",
            "{\"results\":[{\"cols\":[],\"rows\":[],\"affected\":0},{\"cols\":[],\"rows\":[],\"affected\":0}]}",
        )) {
            val (server, calls) = serve(Step(200, body))
            val thrown = catchThrowable { txFixed(client("http://127.0.0.1:${server.address.port}"), "codec-tx") }
            assertThat(thrown).describedAs(body).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            assertThat((thrown as HoglakeException.CommitOutcomeUnknown).txid).isEqualTo("codec-tx")
            assertThat(calls.get()).isEqualTo(1)
        }
    }

    @Test
    fun `a duplicate successful write decodes the complete original result array`() {
        val (server, calls) =
            serve(
                Step(
                    200,
                    "{\"dup\":true,\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}," +
                        "{\"cols\":[\"snapshot\",\"schema\"],\"rows\":[[7,3]],\"affected\":0}]}",
                ),
            )
        val result =
            client("http://127.0.0.1:${server.address.port}").tx(
                "t",
                "full-dup",
                "full-fp",
                listOf(HogliteStatement("UPDATE kv SET v=1"), HogliteStatement("SELECT 7,3")),
            )
        assertThat(result).hasSize(2)
        assertThat(result[0].affected).isEqualTo(1)
        assertThat(result[1].rows).containsExactly(listOf(7, 3))
        assertThat(calls.get()).isEqualTo(1)
    }

    // ---- the trusted data_path -------------------------------------------

    private val dataPath = mapOf(HogliteClient.DATA_PATH_HEADER to "s3://b/cat")

    @Test
    fun `a tenant create sends the data_path and returns the one hoglite stored`() {
        val (server, _) = serve(Step(200, "{\"tenant\":\"t\",\"owner\":\"o\",\"data_path\":\"s3://b/cat\"}", dataPath))
        val answer = client("http://127.0.0.1:${server.address.port}").createTenant("t", "s3://b/cat")
        assertThat(answer.dataPath).isEqualTo("s3://b/cat")
        // One JSON object, the field always a string, nothing after it:
        // hoglite refuses `"data_path": null` and trailing content.
        assertThat(servedBodies.single()).isEqualTo("{\"data_path\":\"s3://b/cat\"}")
    }

    @Test
    fun `a tenant create on an engine without the header returns null and an existing tenant its stored path`() {
        val (old, _) = serve(Step(200, "{\"tenant\":\"t\",\"owner\":\"o\"}"))
        val onOld = client("http://127.0.0.1:${old.address.port}").createTenant("t", "s3://b/cat")
        assertThat(onOld.dataPath).isNull()
        // `existing: true` or not, the answer carries the stored path and
        // nothing else the client reads: it says nothing about who made it.
        val (existing, _) = serve(Step(200, "{\"tenant\":\"t\",\"owner\":\"o\",\"existing\":true}", dataPath))
        val found = client("http://127.0.0.1:${existing.address.port}").createTenant("t", "s3://b/cat")
        assertThat(found.dataPath).isEqualTo("s3://b/cat")
    }

    @Test
    fun `a data_path mismatch or overlap is a final 409 and any other 409 still means the tenant exists`() {
        for (code in listOf("data_path_mismatch", "data_path_overlap")) {
            val (refusing, calls) =
                serve(Step(409, "{\"error\":\"tenant t2 holds s3://b/other\",\"code\":\"$code\"}"))
            val thrown =
                catchThrowable { client("http://127.0.0.1:${refusing.address.port}").createTenant("t", "s3://b/cat") }
            assertThat(thrown).describedAs(code).isInstanceOf(HogliteRejected::class.java)
            assertThat((thrown as HogliteRejected).status).isEqualTo(409)
            assertThat(thrown.body).contains(code)
            assertThat(calls.get()).describedAs("final: no retry").isEqualTo(1)
        }

        val (racing, _) = serve(Step(409, "{\"error\":\"create raced\"}", dataPath))
        val raced = client("http://127.0.0.1:${racing.address.port}").createTenant("t", "s3://b/cat")
        assertThat(raced.dataPath).isEqualTo("s3://b/cat")

        val (invalid, _) = serve(Step(400, "{\"error\":\"bad\",\"code\":\"invalid_data_path\"}"))
        assertThatThrownBy { client("http://127.0.0.1:${invalid.address.port}").createTenant("t", "s3:///") }
            .isInstanceOf(HogliteRejected::class.java)

        // hoglite's overlap scan not finishing is a 503: retried like any
        // other, and the retry's answer stands.
        val (scanFailed, scanCalls) =
            serve(
                Step(503, "{\"error\":\"data_path overlap check did not finish: list failed; retry\"}"),
                Step(200, "{\"tenant\":\"t\",\"owner\":\"o\"}", dataPath),
            )
        assertThat(client("http://127.0.0.1:${scanFailed.address.port}").createTenant("t", "s3://b/cat").dataPath)
            .isEqualTo("s3://b/cat")
        assertThat(scanCalls.get()).isEqualTo(2)
    }

    @Test
    fun `clients cloned for requests share one create lock per backend`() {
        // Production builds a store per request on a per-request clone, so a
        // lock owned by the store or the clone would serialize nothing.
        val root = client("http://127.0.0.1:9")
        val a = root.forRequest("token-a")
        val b = a.forRequest("token-b")
        assertThat(a.createLock).isSameAs(root.createLock)
        assertThat(b.createLock).isSameAs(root.createLock)
        assertThat(client("http://127.0.0.1:9").createLock).describedAs("another backend").isNotSameAs(root.createLock)
    }

    @Test
    fun `every result carries the data_path hoglite served beside it`() {
        val (txServer, _) =
            serve(
                Step(
                    200,
                    "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}," +
                        "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}]}",
                    dataPath,
                ),
            )
        val tx =
            client("http://127.0.0.1:${txServer.address.port}").tx(
                "t",
                "tx-dp",
                null,
                listOf(HogliteStatement("UPDATE kv SET v=1"), HogliteStatement("SELECT 1")),
            )
        assertThat(tx.map { it.dataPath }).containsExactly("s3://b/cat", "s3://b/cat")

        val (querySrv, _) = serve(Step(200, "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}", dataPath))
        assertThat(
            client("http://127.0.0.1:${querySrv.address.port}").query("t", "SELECT 1").dataPath,
        ).isEqualTo("s3://b/cat")

        val (readSrv, _) =
            serve(
                Step(200, "{\"results\":[{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}]}", dataPath),
            )
        assertThat(
            client(
                "http://127.0.0.1:${readSrv.address.port}",
            ).readTx("t", listOf(HogliteStatement("SELECT 1"))).single().dataPath,
        ).isEqualTo("s3://b/cat")

        // A legacy tenant: no header, no value, never an empty string.
        val (legacy, _) = serve(Step(200, "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}"))
        assertThat(client("http://127.0.0.1:${legacy.address.port}").query("t", "SELECT 1").dataPath).isNull()
    }

    @Test
    fun `a batch answer carries each item's own data_path and not the batch header`() {
        val (server, _) =
            serve(
                Step(
                    200,
                    "{\"results\":[" +
                        "{\"status\":200,\"body\":{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}," +
                        "\"data_path\":\"s3://b/one\"}," +
                        "{\"status\":200,\"body\":{\"cols\":[\"x\"],\"rows\":[[2]],\"affected\":0}}," +
                        "{\"status\":404,\"body\":{\"error\":\"tenant does not exist\"}}]}",
                    mapOf(HogliteClient.DATA_PATH_HEADER to "s3://b/wrong"),
                ),
            )
        val answers =
            client("http://127.0.0.1:${server.address.port}").queryBatch(
                listOf("one", "two", "gone").map { HogliteClient.BatchRead(it, "SELECT 1") },
            )!!
        assertThat(answers.map { it.result?.dataPath }).containsExactly("s3://b/one", null, null)
    }

    @Test
    fun `two differing data_path headers on one answer are refused, as unknown on an applied write`() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, "s3://b/one")
            ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, "s3://b/two")
            val body =
                if (ex.requestURI.path.endsWith("/tx")) {
                    "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}"
                } else {
                    "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}"
                }.toByteArray()
            ex.sendResponseHeaders(200, body.size.toLong())
            ex.responseBody.use { it.write(body) }
        }
        server.start()
        servers += server
        val c = client("http://127.0.0.1:${server.address.port}")
        // A read: retryable, the next answer settles it.
        assertThatThrownBy { c.query("t", "SELECT 1") }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("differing")
        // A write that answered 200 APPLIED: never a 500 over a durable
        // write, but the outcome the caller retries with its txid.
        assertThatThrownBy { c.tx("t", "tx-two-headers", null, listOf(HogliteStatement("UPDATE kv SET v=1"))) }
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("differing")
    }

    @Test
    fun `differing data_path headers never change a tenant DELETE's or a failed tx's outcome`() {
        // Every answer carries two differing values; DELETE answers 200 and
        // /tx answers 500 (which may follow an apply).
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, "s3://b/one")
            ex.responseHeaders.add(HogliteClient.DATA_PATH_HEADER, "s3://b/two")
            val (status, body) =
                if (ex.requestMethod == "DELETE") {
                    200 to "{\"ok\":true}"
                } else {
                    500 to "{\"error\":\"engine failed after the apply\"}"
                }
            val bytes = body.toByteArray()
            ex.sendResponseHeaders(status, bytes.size.toLong())
            ex.responseBody.use { it.write(bytes) }
        }
        server.start()
        servers += server
        val c = client("http://127.0.0.1:${server.address.port}")
        // The deletion uses no data_path: its 200 is the tenant gone, not a
        // retryable 503 that would invite a DELETE of a replacement.
        c.deleteTenant("t")
        // A tx's 500 stays the tx's unknown outcome (no Retry-After replay),
        // whatever its headers say.
        assertThatThrownBy { c.tx("t", "tx-500", null, listOf(HogliteStatement("UPDATE kv SET v=1"))) }
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("hoglite answered 500")
    }

    @Test
    fun `a tenant that served a data_path is never read as legacy because one answer lacked it`() {
        val query = "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}"
        // Served once, then absent: the absence is the anomaly, not a legacy
        // tenant. (One scripted step per call, in call order.)
        val (read, _) =
            serve(
                Step(200, query, dataPath),
                Step(200, query),
                Step(200, query),
                Step(200, query),
                Step(200, query, dataPath),
            )
        val c = client("http://127.0.0.1:${read.address.port}")
        assertThat(c.query("t", "SELECT 1").dataPath).isEqualTo("s3://b/cat")
        assertThatThrownBy { c.query("t", "SELECT 1") }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("served as 's3://b/cat' before")
        // The memory is per tenant, shared with the per-request clients,
        // and does not block another tenant's legacy reading.
        assertThatThrownBy { c.forRequest("tok").query("t", "SELECT 1") }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThat(c.query("other", "SELECT 1").dataPath).isNull()
        // The next answer that carries it settles the tenant again.
        assertThat(c.query("t", "SELECT 1").dataPath).isEqualTo("s3://b/cat")

        // On a write tx the 200 applied: unknown, not a 500.
        val tx = "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}"
        val (write, _) = serve(Step(200, tx, dataPath), Step(200, tx))
        val w = client("http://127.0.0.1:${write.address.port}")
        w.tx("t", "tx-1", null, listOf(HogliteStatement("UPDATE kv SET v=1")))
        assertThatThrownBy { w.tx("t", "tx-2", null, listOf(HogliteStatement("UPDATE kv SET v=2"))) }
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("without ${HogliteClient.DATA_PATH_HEADER}")

        // A 404 forgets the tenant (its id may be created again), and a
        // different value replaces the remembered one (dropped and
        // created again under another prefix): neither is an anomaly.
        val (recreated, _) =
            serve(
                Step(200, query, dataPath),
                Step(404, "{\"error\":\"tenant does not exist\"}"),
                Step(200, query),
                Step(200, query, mapOf(HogliteClient.DATA_PATH_HEADER to "s3://b/moved")),
            )
        val r = client("http://127.0.0.1:${recreated.address.port}")
        assertThat(r.query("t", "SELECT 1").dataPath).isEqualTo("s3://b/cat")
        assertThatThrownBy { r.query("t", "SELECT 1") }.isInstanceOf(HogliteRejected::class.java)
        assertThat(r.query("t", "SELECT 1").dataPath).isNull()
        assertThat(r.query("t", "SELECT 1").dataPath).isEqualTo("s3://b/moved")
    }

    @Test
    fun `a batch item without a data_path for a tenant that served one fails the batch`() {
        val item = "{\"status\":200,\"body\":{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}"
        val (server, _) =
            serve(
                Step(200, "{\"results\":[$item,\"data_path\":\"s3://b/one\"}]}"),
                Step(200, "{\"results\":[$item}]}"),
            )
        val c = client("http://127.0.0.1:${server.address.port}")
        val reads = listOf(HogliteClient.BatchRead("one", "SELECT 1"))
        assertThat(c.queryBatch(reads)!!.single().result?.dataPath).isEqualTo("s3://b/one")
        assertThatThrownBy { c.queryBatch(reads) }
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("'one'")
    }

    // ---- the outcome taxonomy: committed, not committed, unknown ----------

    private val outcomeUnknown =
        "{\"error\":\"commit outcome unknown (applied locally, durability unconfirmed): " +
            "pod lease write deadline passed\",\"code\":\"outcome_unknown\"}"

    private fun txFixed(
        client: HogliteClient,
        txid: String,
    ) = client.tx("t", txid, null, listOf(HogliteStatement("INSERT INTO kv VALUES (1)", emptyList())))

    @Test
    fun `a 504 outcome_unknown retries with the same txid and returns the commit`() {
        val (server, calls) =
            serve(
                Step(504, outcomeUnknown),
                Step(200, "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}],\"dup\":true}"),
            )
        val c = client("http://127.0.0.1:${server.address.port}")
        txFixed(c, "tx-fixed")
        assertThat(calls.get()).isEqualTo(2)
        assertThat(servedBodies.toList()).hasSize(2)
        assertThat(servedBodies.first()).isEqualTo(servedBodies.last()).contains("\"txid\":\"tx-fixed\"")
    }

    @Test
    fun `a 504 past the budget is outcome unknown, retryable and never a refusal`() {
        val (server, _) = serve(Step(504, outcomeUnknown))
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 300)
        val thrown = catchThrowable { txFixed(c, "tx-504") }
        assertThat(thrown)
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HogliteRejected::class.java)
        assertThat((thrown as HoglakeException.CommitOutcomeUnknown).txid).isEqualTo("tx-504")
    }

    @Test
    fun `once an attempt may have applied the call cannot end as not committed`() {
        // 504 first, then not_applied until the budget runs out: the later
        // answers say nothing about the first attempt
        val (server, _) =
            serve(Step(504, outcomeUnknown), Step(503, "{\"error\":\"lease lost\",\"code\":\"not_applied\"}"))
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 300)
        assertThatThrownBy { txFixed(c, "tx-sticky") }.isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    @Test
    fun `sticky ambiguity prevents later final refusals from erasing an earlier attempt`() {
        val refusals =
            listOf(
                Step(409, "{\"error\":\"expect_failed\",\"guard_index\":2}"),
                Step(422, "{\"code\":\"refused\"}"),
                Step(400, "{}"),
                Step(404, "{}"),
                Step(413, "{\"code\":\"result_too_large\"}"),
                Step(504, "{\"code\":\"query_timeout\"}"),
                Step(507, "{\"code\":\"out_of_memory\"}"),
            )
        for (first in listOf(Step(504, outcomeUnknown), Step(503, "ambiguous gateway"))) {
            for (refusal in refusals) {
                servedBodies.clear()
                val (server, calls) = serve(first, Step(503, "{\"code\":\"not_applied\"}"), refusal)
                val c = client("http://127.0.0.1:${server.address.port}")
                val error = catchThrowable { txFixed(c, "sticky-final") }
                assertThat(error).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
                assertThat((error as HoglakeException.CommitOutcomeUnknown).txid).isEqualTo("sticky-final")
                assertThat(calls.get()).isEqualTo(3)
                assertThat(servedBodies.distinct()).hasSize(1)
            }
        }
    }

    @Test
    fun `sticky ambiguity survives owner repinning while known rollback and full success remain distinct`() {
        for (ambiguous in listOf(false, true)) {
            for (success in listOf(false, true)) {
                servedBodies.clear()
                val final =
                    if (success) {
                        Step(
                            200,
                            "{\"dup\":true,\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}," +
                                "{\"cols\":[\"snapshot\",\"schema\"],\"rows\":[[7,3]],\"affected\":0}]}",
                        )
                    } else {
                        Step(409, "{\"error\":\"expect_failed\",\"guard_index\":2}")
                    }
                val (owner, ownerCalls) = serve(Step(503, "{\"code\":\"not_applied\"}"), final)
                val first = if (ambiguous) Step(504, outcomeUnknown) else Step(503, "{\"code\":\"not_applied\"}")
                val (entry, entryCalls) =
                    serve(
                        first,
                        Step(421, "{\"error\":\"misdirected\",\"owner\":\"${owner.address.port}\"}"),
                    )
                val c = client("http://127.0.0.1:${entry.address.port}", ownerUrlPattern = "http://127.0.0.1:{owner}")
                val result =
                    runCatching {
                        c.tx(
                            "t",
                            "sticky-owner",
                            "sticky-fingerprint",
                            listOf(HogliteStatement("UPDATE kv SET v=1"), HogliteStatement("SELECT 7,3")),
                        )
                    }
                if (success) {
                    assertThat(result.exceptionOrNull()).isNull()
                    assertThat(result.getOrThrow()).hasSize(2)
                    assertThat(result.getOrThrow()[0].affected).isEqualTo(1)
                    assertThat(result.getOrThrow()[1].rows).containsExactly(listOf(7, 3))
                } else if (ambiguous) {
                    assertThat(
                        result.exceptionOrNull(),
                    ).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
                    assertThat(
                        (result.exceptionOrNull() as HoglakeException.CommitOutcomeUnknown).txid,
                    ).isEqualTo("sticky-owner")
                } else {
                    assertThat(result.exceptionOrNull()).isInstanceOf(HogliteGuardFailure::class.java)
                }
                assertThat(entryCalls.get()).isEqualTo(2)
                assertThat(ownerCalls.get()).isEqualTo(2)
                assertThat(servedBodies).hasSize(4)
                assertThat(servedBodies.distinct()).hasSize(1)
                assertThat(servedBodies.first()).contains("\"txid\":\"sticky-owner\"", "\"fp\":\"sticky-fingerprint\"")
            }
        }
    }

    @Test
    fun `sticky write classification does not change query or read transaction refusals`() {
        val (query, _) = serve(Step(504, outcomeUnknown), Step(409, "{\"code\":\"refused\"}"))
        val q = catchThrowable { client("http://127.0.0.1:${query.address.port}").query("t", "SELECT 1") }
        assertThat(q).isInstanceOf(HogliteRejected::class.java)
        assertThat((q as HogliteRejected).status).isEqualTo(409)
        val (batch, _) = serve(Step(504, outcomeUnknown), Step(422, "{\"code\":\"refused\"}"))
        val r =
            catchThrowable {
                client(
                    "http://127.0.0.1:${batch.address.port}",
                ).readTx("t", listOf(HogliteStatement("SELECT 1")))
            }
        assertThat(r).isInstanceOf(HogliteRejected::class.java)
        assertThat((r as HogliteRejected).status).isEqualTo(409)
    }

    @Test
    fun `a budget spent on not_applied 503s is unavailable but not unknown`() {
        val (server, _) = serve(Step(503, "{\"error\":\"lease lost\",\"code\":\"not_applied\"}"))
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 300)
        assertThat(catchThrowable { txFixed(c, "tx-na") })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    @Test
    fun `no retry is squeezed into the budget's last milliseconds`() {
        // A slow not_applied 503 and a backoff that lands the loop ~25ms
        // before the deadline: a retry started there could only time out,
        // and a tx attempt that timed out after being sent is unknown.
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            Thread.sleep(100)
            val body = "{\"error\":\"lease lost\",\"code\":\"not_applied\"}".toByteArray()
            ex.sendResponseHeaders(503, body.size.toLong())
            ex.responseBody.use { it.write(body) }
        }
        server.start()
        servers += server
        val budgetMs = 1_000L
        var start = 0L
        val c =
            HogliteClient(
                standardUrl = "http://127.0.0.1:${server.address.port}",
                retryBudgetMs = budgetMs,
                sleeper = { Thread.sleep(maxOf(0, start + budgetMs - 25 - System.currentTimeMillis())) },
            )
        start = System.currentTimeMillis()
        // MUTATION: drop the MIN_RETRY_ATTEMPT_MS floor and the last
        // attempt times out after being sent, so this is unknown.
        assertThat(catchThrowable { txFixed(c, "tx-floor") })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    @Test
    fun `a caller deadline bounds a call before the retry budget does`() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            runCatching { Thread.sleep(3_000) }
            ex.sendResponseHeaders(200, -1)
            ex.close()
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        val c =
            HogliteClient(
                standardUrl = "http://127.0.0.1:${server.address.port}",
                retryBudgetMs = 8_000,
                sleeper = {},
            )
        val started = System.nanoTime()
        // The later inner deadline does not extend the outer one.
        val failure =
            catchThrowable {
                HogliteClient.withDeadline(started + 300_000_000) {
                    HogliteClient.withDeadline(started + 60_000_000_000) { c.query("t", "SELECT 1") }
                }
            }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        // MUTATION: ignore the caller deadline and the attempt waits out the 5 s read timeout.
        assertThat(failure)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .hasMessageContaining("before the caller's deadline")
        assertThat(elapsedMs).isLessThan(2_000)
    }

    @Test
    fun `a caller deadline too close for an attempt refuses the first one unsent`() {
        val calls = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            calls.incrementAndGet()
            ex.requestBody.readBytes()
            runCatching { Thread.sleep(200) }
            val body = "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}".toByteArray()
            runCatching {
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        val c = client("http://127.0.0.1:${server.address.port}")
        // A warm connection, so a sent attempt would reach the server inside the deadline.
        txOne(c)
        calls.set(0)
        // MUTATION: drop the first-attempt floor and the tx is sent with a few ms, then times out unknown.
        val failure = catchThrowable { HogliteClient.withDeadline(System.nanoTime() + 20_000_000) { txOne(c) } }
        assertThat(failure)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("before the caller's deadline")
        assertThat(calls.get()).isZero()
    }

    @Test
    fun `a timeout the caller deadline cut short does not feed the breaker`() {
        val stalled = AtomicBoolean(true)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            if (stalled.get()) runCatching { Thread.sleep(3_000) }
            val body = "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}".toByteArray()
            runCatching {
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        val c = client("http://127.0.0.1:${server.address.port}", threshold = 1)
        repeat(2) {
            assertThatThrownBy { HogliteClient.withDeadline(System.nanoTime() + 200_000_000) { txOne(c) } }
                .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        }
        stalled.set(false)
        // MUTATION: count the cut-short timeouts and threshold 1 has opened the circuit.
        assertThat(txOne(c).single().affected).isEqualTo(1L)
    }

    /** A client whose breaker opens on one counted failure and stays open, under a caller deadline 3 s out. */
    private fun guardedByBreaker(url: String) =
        HogliteClient(
            standardUrl = url,
            connectTimeoutMs = 100,
            readTimeoutMs = 150,
            circuitFailureThreshold = 1,
            circuitOpenMs = 60_000,
            sleeper = {},
        )

    @Test
    fun `a read timeout the caller deadline did not cut short still feeds the breaker`() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            runCatching { Thread.sleep(2_000) }
            ex.close()
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        val c = guardedByBreaker("http://127.0.0.1:${server.address.port}")
        // The deadline binds (before the 8 s budget) but leaves far more than the 150 ms read timeout.
        val failure =
            catchThrowable {
                HogliteClient.withDeadline(
                    System.nanoTime() + 3_000_000_000,
                ) { c.query("t", "SELECT 1") }
            }
        // MUTATION: exempt every read timeout under a binding deadline and the call retries until it.
        assertThat(failure).hasMessageContaining("circuit is open")
        assertThatThrownBy { c.query("t", "SELECT 1") }.hasMessageContaining("circuit is open")
    }

    @Test
    fun `a connect timeout the caller deadline did not cut short still feeds the breaker`() {
        // A listener that never accepts: once its backlog is full, a connect times out.
        val listener = java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))
        val held = mutableListOf<java.net.Socket>()
        try {
            while (held.size < 4_096) {
                val s = java.net.Socket()
                held += s
                val connected = runCatching { s.connect(InetSocketAddress("127.0.0.1", listener.localPort), 100) }
                if (connected.isFailure) break
            }
            val c = guardedByBreaker("http://127.0.0.1:${listener.localPort}")
            val failure = catchThrowable { HogliteClient.withDeadline(System.nanoTime() + 3_000_000_000) { txOne(c) } }
            // MUTATION: exempt every connect timeout under a binding deadline and the call retries until it.
            assertThat(failure).hasMessageContaining("circuit is open")
            assertThatThrownBy { txOne(c) }.hasMessageContaining("circuit is open")
        } finally {
            held.forEach { runCatching { it.close() } }
            listener.close()
        }
    }

    @Test
    fun `a call the caller deadline cuts short ends at the deadline, not a backoff after it`() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            runCatching { Thread.sleep(2_000) }
            ex.close()
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        // The production sleeper: the backoff is a real 200 ms pause.
        val c = HogliteClient(standardUrl = "http://127.0.0.1:${server.address.port}")
        val deadline = System.nanoTime() + 300_000_000
        val failure = catchThrowable { HogliteClient.withDeadline(deadline) { txOne(c) } }
        val pastMs = (System.nanoTime() - deadline) / 1_000_000
        // MUTATION: pause before checking the deadline and the call ends ~200 ms past it.
        assertThat(failure)
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("before the caller's deadline")
        assertThat(pastMs).isLessThan(100)
    }

    @Test
    fun `a refusal before the caller deadline is not waited out`() {
        val (server, calls) = serve(Step(503, "{\"code\":\"not_applied\"}"))
        val c = HogliteClient(standardUrl = "http://127.0.0.1:${server.address.port}")
        val started = System.nanoTime()
        val failure = catchThrowable { HogliteClient.withDeadline(started + 200_000_000) { txOne(c) } }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        // MUTATION: pause before checking the deadline and the call ends after the 200 ms pause.
        assertThat(failure)
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("before the caller's deadline")
        assertThat(calls.get()).isEqualTo(1)
        assertThat(elapsedMs).isLessThan(150)
    }

    /** A pool whose `tx` answer, once [stalled], stalls 3 s after its headers and first 4 body bytes. */
    private fun stallingBody(stalled: AtomicBoolean): String {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            val body = "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}".toByteArray()
            runCatching {
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.write(body, 0, 4)
                ex.responseBody.flush()
                if (stalled.get()) Thread.sleep(3_000)
                ex.responseBody.use { it.write(body, 4, body.size - 4) }
            }
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        return "http://127.0.0.1:${server.address.port}"
    }

    @Test
    fun `a body that stalls after its headers ends by the caller deadline`() {
        val stalled = AtomicBoolean(false)
        val c = HogliteClient(standardUrl = stallingBody(stalled), sleeper = {})
        // Warm, so the deadline below is spent on the stalled body, not on the first call's setup.
        txOne(c)
        stalled.set(true)
        val started = System.nanoTime()
        val failure = catchThrowable { HogliteClient.withDeadline(started + 300_000_000) { txOne(c) } }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        // MUTATION: send blocking, as before, and JDK 25's request timeout stops at the headers: the
        // call waits out the 3 s stall and succeeds.
        assertThat(failure)
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("before the caller's deadline")
        assertThat(elapsedMs).isLessThan(1_000)
    }

    @Test
    fun `a body that stalls after its headers ends by the retry budget under a later caller deadline`() {
        val stalled = AtomicBoolean(false)
        val c = HogliteClient(standardUrl = stallingBody(stalled), retryBudgetMs = 500, sleeper = {})
        txOne(c)
        stalled.set(true)
        val started = System.nanoTime()
        // The 500 ms budget binds, not the 1.5 s deadline.
        val failure = catchThrowable { HogliteClient.withDeadline(started + 1_500_000_000) { txOne(c) } }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        // MUTATION: bound the exchange only when the deadline binds and the call waits out the 3 s
        // stall, past both the budget and the deadline, and succeeds.
        assertThat(failure)
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("within the 500ms retry budget")
        assertThat(elapsedMs).isLessThan(1_000)
    }

    @Test
    fun `a body the caller deadline cut short does not feed the breaker`() {
        val stalled = AtomicBoolean(false)
        val c =
            HogliteClient(
                standardUrl = stallingBody(stalled),
                commitTimeoutMs = 150,
                circuitFailureThreshold = 1,
                circuitOpenMs = 60_000,
                sleeper = {},
            )
        txOne(c)
        stalled.set(true)
        // The deadline binds and leaves more than the 150 ms header timeout, which the prompt headers meet:
        // only the whole-exchange bound fires.
        assertThatThrownBy { HogliteClient.withDeadline(System.nanoTime() + 400_000_000) { txOne(c) } }
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("before the caller's deadline")
        stalled.set(false)
        // MUTATION: judge the exchange timeout by the header timeout and threshold 1 has opened the circuit.
        assertThat(txOne(c).single().affected).isEqualTo(1L)
    }

    @Test
    fun `a retry budget that ends first under a caller deadline is not paused past`() {
        val stalled = AtomicBoolean(false)
        // The production sleeper: the backoff is a real 200 ms pause.
        val c = HogliteClient(standardUrl = stallingBody(stalled), retryBudgetMs = 500)
        txOne(c)
        stalled.set(true)
        val started = System.nanoTime()
        val failure = catchThrowable { HogliteClient.withDeadline(started + 550_000_000) { txOne(c) } }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        // MUTATION: check the pause only when the caller deadline binds and the call ends ~200 ms after the budget.
        assertThat(failure)
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .hasMessageContaining("within the 500ms retry budget")
        assertThat(elapsedMs).isLessThan(650)
    }

    /** A client whose breaker opens on one counted failure, for [openMs], over a pool that can stall. */
    private fun probing(
        stalled: AtomicBoolean,
        openMs: Long,
    ): HogliteClient {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            if (stalled.get()) runCatching { Thread.sleep(2_000) }
            val body = "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}".toByteArray()
            runCatching {
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
        }
        server.executor = java.util.concurrent.Executors.newCachedThreadPool()
        server.start()
        servers += server
        val c =
            HogliteClient(
                standardUrl = "http://127.0.0.1:${server.address.port}",
                readTimeoutMs = 150,
                circuitFailureThreshold = 1,
                circuitOpenMs = openMs,
                sleeper = {},
            )
        // One full read timeout opens the circuit.
        assertThatThrownBy { c.query("t", "SELECT 1") }.hasMessageContaining("circuit is open")
        return c
    }

    @Test
    fun `a call the caller deadline refuses does not take the half-open trial`() {
        val stalled = AtomicBoolean(true)
        val c = probing(stalled, openMs = 300)
        stalled.set(false)
        Thread.sleep(400)
        assertThatThrownBy { HogliteClient.withDeadline(System.nanoTime() + 20_000_000) { c.query("t", "SELECT 1") } }
            .hasMessageContaining("before the caller's deadline")
        // MUTATION: admit before the deadline check and the refused call took the trial: this one meets
        // an open circuit for another 300 ms.
        assertThat(c.query("t", "SELECT 1").rows).containsExactly(listOf(1))
    }

    @Test
    fun `a call the caller deadline cuts short does not take the half-open trial`() {
        val stalled = AtomicBoolean(true)
        val c = probing(stalled, openMs = 300)
        Thread.sleep(400)
        // The attempt would get 60 ms of its 150 ms read timeout: too short to be the trial.
        val started = System.nanoTime()
        assertThatThrownBy { HogliteClient.withDeadline(started + 60_000_000) { c.query("t", "SELECT 1") } }
            .hasMessageContaining("circuit is open")
        stalled.set(false)
        // MUTATION: admit it as the trial (`fullTimeout = true`) and its cut-short timeout starts a fresh
        // open window: this call meets an open circuit for another 300 ms.
        assertThat(c.query("t", "SELECT 1").rows).containsExactly(listOf(1))
    }

    @Test
    fun `an unlabelled 503 on a tx may have applied`() {
        // an engine that predates the labels answered 503 for segment and
        // checkpoint failures after apply
        val (server, _) = serve(Step(503, "{\"error\":\"segment put: SlowDown\"}"))
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 300)
        assertThatThrownBy { txFixed(c, "tx-old503") }.isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    @Test
    fun `an unlabelled 422 on a tx is unknown on first sight, not a refusal`() {
        val (server, calls) = serve(Step(422, "{\"error\":\"pod lease write deadline passed\"}"))
        val c = client("http://127.0.0.1:${server.address.port}")
        assertThatThrownBy { txFixed(c, "tx-old422") }
            .isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            .isNotInstanceOf(HogliteRejected::class.java)
        assertThat(calls.get()).isEqualTo(1)
    }

    @Test
    fun `a 500 or 502 on a tx is unknown, not a refusal`() {
        for (status in listOf(500, 502)) {
            val (server, _) = serve(Step(status, "bad gateway"))
            val c = client("http://127.0.0.1:${server.address.port}")
            assertThatThrownBy {
                txFixed(
                    c,
                    "tx-$status",
                )
            }.isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        }
    }

    @Test
    fun `a refused connection never sent the tx, so exhaustion is not unknown`() {
        val (server, _) = serve(Step(200, "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}"))
        val port = server.address.port
        server.stop(0)
        val c = client("http://127.0.0.1:$port", budgetMs = 300)
        assertThat(catchThrowable { txFixed(c, "tx-refused") })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    @Test
    fun `a read timeout after the tx was sent is unknown`() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            ex.requestBody.readBytes()
            Thread.sleep(1_000)
            ex.sendResponseHeaders(200, 2)
            ex.responseBody.use { it.write(byteArrayOf(123, 125)) }
        }
        server.start()
        servers += server
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 200)
        assertThatThrownBy { txFixed(c, "tx-timeout") }.isInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    /**
     * The health probe bounds the body, not only the headers (#767): a
     * pool that sends headers and then stalls reads unreachable at
     * `connectTimeoutMs` twice over, and its exchange is cancelled, not
     * left holding the caller. JDK 25's request timeout stops at the
     * headers, so a blocking `send` would wait for the body until the
     * peer closed the connection. Once the probe has returned, the pool
     * resumes its body: a cancelled exchange has closed the connection,
     * so its writes fail.
     *
     * MUTATION: revert `reachable()` to the blocking `send` and the call
     * does not return — the bounded `get` throws a TimeoutException.
     *
     * MUTATION: drop `pending?.cancel(true)` in `reachable()`'s `finally`
     * and the client keeps reading the resumed body — no write fails and
     * the `aborted` await reds.
     */
    @Test
    fun `the health probe reads unreachable when the pool stalls its body after the headers`() {
        val returned = CountDownLatch(1)
        val aborted = CountDownLatch(1)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        concurrently(server)
        server.createContext("/v1/healthz") { ex ->
            // Chunked: headers out, then a body that never ends.
            ex.sendResponseHeaders(200, 0)
            ex.responseBody.flush()
            returned.await()
            val until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
            try {
                while (System.nanoTime() < until) {
                    ex.responseBody.write('x'.code)
                    ex.responseBody.flush()
                    Thread.sleep(20)
                }
            } catch (_: IOException) {
                aborted.countDown()
            } finally {
                ex.close()
            }
        }
        server.start()
        servers += server
        val probing = Executors.newSingleThreadExecutor().also { executors += it }
        try {
            val c = HogliteClient(standardUrl = "http://127.0.0.1:${server.address.port}", connectTimeoutMs = 200)
            val started = System.nanoTime()
            val reachable = probing.submit<Boolean> { c.reachable() }.get(5, TimeUnit.SECONDS)
            val elapsedMs = (System.nanoTime() - started) / 1_000_000
            assertThat(reachable).isFalse()
            assertThat(elapsedMs).isGreaterThanOrEqualTo(400).isLessThan(2_000)
            returned.countDown()
            assertThat(aborted.await(4, TimeUnit.SECONDS)).describedAs("the stalled exchange was aborted").isTrue()
        } finally {
            returned.countDown()
        }
    }

    @Test
    fun `a labelled query guard refusal on a tx is final, whatever its status`() {
        // hoglite's guard refusals rolled back and wrote no receipt; 504
        // query_timeout shares its status with outcome_unknown, so only
        // the label separates "retry this" from "this will never fit".
        for ((status, code) in listOf(504 to "query_timeout", 413 to "result_too_large", 507 to "out_of_memory")) {
            val (server, calls) = serve(Step(status, "{\"error\":\"guard\",\"code\":\"$code\"}"))
            val c = client("http://127.0.0.1:${server.address.port}")
            assertThat(catchThrowable { txFixed(c, "tx-$code") })
                .describedAs(code)
                .isInstanceOf(HogliteRejected::class.java)
                .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
            assertThat(calls.get()).describedAs(code).isEqualTo(1)
        }
    }

    @Test
    fun `a query_timeout on a query is final, and a preempted read retries`() {
        val (server, calls) = serve(Step(504, "{\"error\":\"query timeout\",\"code\":\"query_timeout\"}"))
        val c = client("http://127.0.0.1:${server.address.port}")
        assertThatThrownBy { c.query("t", "SELECT 1") }.isInstanceOf(HogliteRejected::class.java)
        assertThat(calls.get()).isEqualTo(1)
        // upstream's ErrReadPreempted: an unlabelled 503, retried
        val (preempted, calls2) =
            serve(
                Step(503, "{\"error\":\"read canceled by checkpoint; retry\"}"),
                Step(200, "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":1}"),
            )
        val c2 = client("http://127.0.0.1:${preempted.address.port}")
        assertThat(c2.query("t", "SELECT 1").rows.single().single()).isEqualTo(1)
        assertThat(calls2.get()).isEqualTo(2)
    }

    @Test
    fun `a query is never unknown, and its 503 and 504 retry`() {
        val (server, calls) =
            serve(
                Step(503, "{\"error\":\"context canceled\",\"code\":\"not_applied\"}"),
                Step(504, "gateway timeout"),
                Step(200, "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":1}"),
            )
        val c = client("http://127.0.0.1:${server.address.port}")
        assertThat(c.query("t", "SELECT 1").rows.single().single()).isEqualTo(1)
        assertThat(calls.get()).isEqualTo(3)
        val (down, _) = serve(Step(504, "gateway timeout"))
        val c2 = client("http://127.0.0.1:${down.address.port}", budgetMs = 300)
        assertThat(catchThrowable { c2.query("t", "SELECT 1") })
            .isInstanceOf(HoglakeException.BackendUnavailable::class.java)
            .isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
    }

    @Test
    fun `a query result string past Jackson's default 20M-char cap decodes`() {
        // One stored payload read alone by a scan arrives as one string (#685).
        val payload = " ".repeat(21 * 1024 * 1024) + "[1]"
        val (server, _) = serve(Step(200, "{\"cols\":[\"x\"],\"rows\":[[\"$payload\"]],\"affected\":0}"))
        val c = client("http://127.0.0.1:${server.address.port}")
        assertThat(c.query("t", "SELECT 1").rows.single().single()).isEqualTo(payload)
    }

    @Test
    fun `a guard failure decodes the 1-based guard_index`() {
        val (server, _) =
            serve(Step(409, "{\"error\":\"expect_failed\",\"guard_index\":2}"))
        val c = client("http://127.0.0.1:${server.address.port}")
        assertThatThrownBy { txOne(c) }
            .isInstanceOf(HogliteGuardFailure::class.java)
            .satisfies({ e -> assertThat((e as HogliteGuardFailure).statementIndex).isEqualTo(1) })
    }

    @Test
    fun `the per-attempt timeout is capped to the remaining retry budget`() {
        // A SLOW server (answers after 2s) and a 150ms retry budget: the
        // attempt's own timeout is capped to the budget remainder, so the
        // call fails in hundreds of milliseconds, not after the full
        // (10s) attempt timeout the commit path configures.
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            Thread.sleep(2_000)
            ex.sendResponseHeaders(200, 2)
            ex.responseBody.use { it.write(byteArrayOf(123, 125)) }
        }
        server.start()
        servers += server
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 150)
        val started = System.nanoTime()
        assertThatThrownBy { txOne(c) }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        val elapsedMs = (System.nanoTime() - started) / 1_000_000
        assertThat(elapsedMs).isLessThan(2_000)
    }

    @Test
    fun `the retry loop never starts an attempt past the budget`() {
        // Budget already spent before the first attempt: the client must
        // not begin it at all (the remaining <= 0 check at the top of
        // the loop).
        val (server, calls) = serve(Step(200, "{\"results\":[{\"cols\":null,\"rows\":null,\"affected\":1}]}"))
        val c = client("http://127.0.0.1:${server.address.port}", budgetMs = 1)
        Thread.sleep(5) // let wall time pass; the deadline starts inside the call
        assertThatThrownBy { txOne(c) }.isInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThat(calls.get()).isLessThan(50)
    }

    // ---- read-only transactions (a commit's batched planning reads) ------

    /**
     * Each case is one engine failure, as `/query` and as a read-only `/tx`
     * answer it. The batch must reject exactly as the single read it
     * replaces, so a caller's mapping of [HogliteRejected] (and retry
     * exhaustion) is unchanged: same class, same status.
     */
    @Test
    fun `a failed read transaction rejects exactly as the failed query it replaces`() {
        fun err(code: String) = "{\"error\":\"x\",\"code\":\"$code\"}"
        val cases =
            listOf(
                // A statement error: /query answers 409, a read-only /tx 422, both `refused`.
                Step(409, err("refused")) to Step(422, err("refused")),
                // Query guard refusals: final, same status on both endpoints.
                Step(504, err("query_timeout")) to Step(504, err("query_timeout")),
                Step(413, err("result_too_large")) to Step(413, err("result_too_large")),
                Step(507, err("out_of_memory")) to Step(507, err("out_of_memory")),
                // The tenant is gone; a malformed request; an unlabelled 422.
                Step(404, "{}") to Step(404, "{}"),
                Step(400, "{}") to Step(400, "{}"),
                Step(422, "{}") to Step(422, "{}"),
                // Transient until the budget runs out: unavailable, never "outcome unknown".
                Step(503, "{}") to Step(503, "{}"),
                Step(504, "{}") to Step(504, "{}"),
            )

        fun shape(t: Throwable?) = t?.javaClass to (t as? HogliteRejected)?.status

        // The budget also caps each attempt's timeout. At 50 ms, a final
        // answer that a loaded runner delivers late times out, and the call
        // ends as BackendUnavailable instead of the rejection under test.
        val budgetMs = 500L
        for ((asQuery, asTx) in cases) {
            val (qs, _) = serve(asQuery)
            val (ts, _) = serve(asTx)
            val single =
                catchThrowable {
                    client(
                        "http://127.0.0.1:${qs.address.port}",
                        budgetMs = budgetMs,
                    ).query("t", "SELECT 1")
                }
            val batch =
                catchThrowable {
                    client("http://127.0.0.1:${ts.address.port}", budgetMs = budgetMs)
                        .readTx("t", listOf(HogliteStatement("SELECT 1", emptyList())))
                }
            assertThat(single).describedAs("query ${asQuery.status} ${asQuery.body}").isNotNull()
            assertThat(shape(batch)).describedAs("read tx ${asTx.status} ${asTx.body}").isEqualTo(shape(single))
            assertThat(batch).isNotInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        }
    }

    @Test
    fun `a read transaction carries plain SELECTs under a read txid and returns one result per statement`() {
        val (server, calls) =
            serve(
                Step(
                    200,
                    "{\"results\":[{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":1}," +
                        "{\"cols\":[\"y\"],\"rows\":[],\"affected\":0}]}",
                ),
            )
        val c = client("http://127.0.0.1:${server.address.port}")
        val r =
            c.readTx(
                "t",
                listOf(HogliteStatement("SELECT 1", emptyList()), HogliteStatement("SELECT 2 WHERE 0", emptyList())),
            )
        assertThat(r.map { it.rows }).containsExactly(listOf(listOf(1)), emptyList())
        assertThat(calls.get()).isEqualTo(1)
        assertThat(servedBodies.single()).contains("\"txid\":\"${HogliteClient.READ_TXID_PREFIX}")
        // A write or a guard would leave the engine's reader path: refused before sending.
        assertThatThrownBy { c.readTx("t", listOf(HogliteStatement("UPDATE meta SET head = 1", emptyList()))) }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy {
            c.readTx("t", listOf(HogliteStatement("SELECT 1", emptyList(), expectScalarInt = 1L)))
        }.isInstanceOf(IllegalArgumentException::class.java)
        // A short answer is a broken engine, not a silently missing read.
        val (short, _) = serve(Step(200, "{\"results\":[{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":1}]}"))
        assertThatThrownBy {
            client("http://127.0.0.1:${short.address.port}").readTx(
                "t",
                listOf(HogliteStatement("SELECT 1", emptyList()), HogliteStatement("SELECT 2", emptyList())),
            )
        }.isInstanceOf(IllegalStateException::class.java)
        assertThat(calls.get()).isEqualTo(1)
    }

    /**
     * Capture the worker flag before clearing it; never interrupt the JUnit thread.
     * [deleteMayHaveApplied] expects a [HogliteDeleteOutcomeUnknown] instead.
     */
    private fun interruptedCall(
        unknown: Boolean = false,
        txid: String? = null,
        deleteMayHaveApplied: Boolean = false,
        action: () -> Unit,
    ): Throwable {
        val failure = AtomicReference<Throwable>()
        val interrupted = AtomicBoolean()
        val worker =
            Thread {
                try {
                    failure.set(catchThrowable { action() })
                    interrupted.set(Thread.currentThread().isInterrupted)
                } finally {
                    Thread.interrupted()
                }
            }
        worker.start()
        try {
            worker.join(10_000)
            assertThat(worker.isAlive).isFalse()
            assertAll(
                { assertThat(interrupted.get()).describedAs("worker interrupt flag restored").isTrue() },
                {
                    assertThat(failure.get()).isExactlyInstanceOf(
                        if (unknown) {
                            HoglakeException.CommitOutcomeUnknown::class.java
                        } else if (deleteMayHaveApplied) {
                            HogliteDeleteOutcomeUnknown::class.java
                        } else {
                            HoglakeException.BackendUnavailable::class.java
                        },
                    )
                },
                {
                    if (unknown) {
                        assertThat(
                            (failure.get() as? HoglakeException.CommitOutcomeUnknown)?.txid,
                        ).isEqualTo(txid)
                    }
                },
            )
            return checkNotNull(failure.get()) { "interrupted call falsely succeeded" }
        } finally {
            worker.interrupt()
            worker.join(10_000)
        }
    }

    private fun assertInterruptedWrite(
        unknown: Boolean,
        interruptAt: Int = 1,
        vararg steps: Step,
    ) {
        val (server, calls) = serve(*steps, Step(200, writeAnswer))
        val backoffs = AtomicInteger()
        val materializations = AtomicInteger()
        val statements =
            object : AbstractList<HogliteStatement>() {
                override val size = 1

                override fun get(index: Int): HogliteStatement {
                    materializations.incrementAndGet()
                    return HogliteStatement("UPDATE meta SET head = ?", listOf(7), expectAffected = 1)
                }
            }
        val c =
            HogliteClient(
                standardUrl = url(server),
                sleeper = { if (backoffs.incrementAndGet() == interruptAt) throw InterruptedException("backoff hook") },
            )
        val error =
            interruptedCall(unknown, "interrupted-tx") { c.tx("t", "interrupted-tx", "interrupted-fp", statements) }
        assertThat(error).hasMessageContaining("interrupted")
        assertThat(calls.get()).isEqualTo(interruptAt)
        assertThat(backoffs.get()).isEqualTo(interruptAt)
        assertThat(materializations.get()).isEqualTo(1)
        val bodies = servedBodies.toList().takeLast(interruptAt)
        assertThat(bodies.distinct()).hasSize(1)
        assertThat(bodies.first()).contains("\"txid\":\"interrupted-tx\"", "\"fp\":\"interrupted-fp\"")
    }

    @Test
    fun `interrupted 503 backoff retains unknown or known not applied classification`() {
        assertInterruptedWrite(true, steps = arrayOf(Step(503, "unlabelled")))
        assertInterruptedWrite(false, steps = arrayOf(Step(503, "{\"code\":\"not_applied\"}")))
    }

    @Test
    fun `interrupted 504 backoff retains original unknown txid`() {
        assertInterruptedWrite(true, steps = arrayOf(Step(504, "{\"code\":\"outcome_unknown\"}")))
    }

    @Test
    fun `interrupted 421 backoff is known not applied without another send`() {
        assertInterruptedWrite(false, steps = arrayOf(Step(421, "{\"owner\":\"unused.nonce\"}")))
    }

    @Test
    fun `interruption after a later not applied or 421 cannot erase write ambiguity`() {
        for (first in listOf(Step(504, "{\"code\":\"outcome_unknown\"}"), Step(503, "unlabelled"))) {
            for (last in listOf(Step(503, "{\"code\":\"not_applied\"}"), Step(421, "{}"))) {
                assertInterruptedWrite(true, 2, first, last)
            }
        }
    }

    @Test
    fun `interrupted refused connect backoff stays unavailable and leaves genuine breaker failure intact`() {
        val (server, calls) = serve(Step(200, writeAnswer))
        server.stop(0)
        val backoffs = AtomicInteger()
        val c =
            HogliteClient(
                standardUrl = url(server),
                circuitFailureThreshold = 1,
                circuitOpenMs = 60_000,
                sleeper = {
                    backoffs.incrementAndGet()
                    throw InterruptedException("connect backoff")
                },
            )
        assertThat(interruptedCall { txFixed(c, "never-sent") })
            .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThat(backoffs.get()).isEqualTo(1)
        assertThat(calls.get()).isZero()
        assertThatThrownBy { txFixed(c, "another") }.hasMessageContaining("circuit is open")
        assertThat(backoffs.get()).isEqualTo(1)
    }

    @Test
    fun `interrupted transport backoff after owner repin preserves earlier ambiguity`() {
        val (owner, ownerCalls) = serve(Step(200, writeAnswer))
        owner.stop(0)
        val (entry, entryCalls) =
            serve(
                Step(504, "{\"code\":\"outcome_unknown\"}"),
                Step(421, "{\"owner\":\"${owner.address.port}.nonce\"}"),
                Step(200, writeAnswer),
            )
        val backoffs = AtomicInteger()
        val c =
            HogliteClient(
                standardUrl = url(entry),
                ownerUrlPattern = "http://127.0.0.1:{owner}",
                sleeper = { if (backoffs.incrementAndGet() == 3) throw InterruptedException("owner connect") },
            )
        val error = interruptedCall(true, "owner-interrupted") { txFixed(c, "owner-interrupted") }
        assertThat(error).isExactlyInstanceOf(HoglakeException.CommitOutcomeUnknown::class.java)
        assertThat((error as HoglakeException.CommitOutcomeUnknown).txid).isEqualTo("owner-interrupted")
        assertThat(entryCalls.get()).isEqualTo(2)
        assertThat(ownerCalls.get()).isZero()
        assertThat(servedBodies.toList().distinct()).hasSize(1)
        // Transport failure evicted the dead owner pin; interruption neither resets nor invents routing.
        txFixed(c, "next")
        assertThat(entryCalls.get()).isEqualTo(3)
    }

    /**
     * A tenant DELETE is the exception: an unlabelled 503 or a 504 may have
     * deleted the tenant, so the same ending is a [HogliteDeleteOutcomeUnknown]
     * around it, never a commit outcome; a 421 applied nothing.
     */
    @ParameterizedTest
    @ValueSource(strings = ["query", "readTx", "batch", "create", "delete", "release"])
    fun `interrupted backoffs never invent a read or lifecycle commit`(operation: String) {
        for (step in listOf(Step(503, "unlabelled"), Step(504, "{\"code\":\"outcome_unknown\"}"), Step(421, "{}"))) {
            val (server, calls) = serve(step, Step(200, writeAnswer))
            val c = HogliteClient(standardUrl = url(server), sleeper = { throw InterruptedException("read backoff") })
            val mayHaveDeleted = operation == "delete" && step.status != 421
            val failure = interruptedCall(deleteMayHaveApplied = mayHaveDeleted) { invoke(c, operation, "t") }
            if (mayHaveDeleted) {
                assertThat((failure as HogliteDeleteOutcomeUnknown).failure)
                    .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            } else {
                assertThat(failure).isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            }
            assertThat(calls.get()).isEqualTo(1)
        }
    }

    @Test
    fun `latch interruption stops an owner backoff before any owner request`() {
        val (owner, ownerCalls) = serve(Step(200, writeAnswer))
        val (entry, entryCalls) = serve(Step(421, "{\"owner\":\"${owner.address.port}.nonce\"}"))
        val entered = CountDownLatch(1)
        val wait = CountDownLatch(1)
        val flag = AtomicBoolean()
        val failure = AtomicReference<Throwable>()
        val c =
            HogliteClient(
                standardUrl = url(entry),
                ownerUrlPattern = "http://127.0.0.1:{owner}",
                sleeper = {
                    entered.countDown()
                    wait.await()
                },
            )
        val worker =
            Thread {
                try {
                    failure.set(catchThrowable { txFixed(c, "latch-tx") })
                    flag.set(Thread.currentThread().isInterrupted)
                } finally {
                    Thread.interrupted()
                }
            }
        worker.start()
        try {
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue()
            worker.interrupt()
            worker.join(10_000)
            assertThat(worker.isAlive).isFalse()
            assertThat(flag.get()).isTrue()
            assertThat(failure.get()).isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
            assertThat(entryCalls.get()).isEqualTo(1)
            assertThat(ownerCalls.get()).isZero()
        } finally {
            wait.countDown()
            worker.interrupt()
            worker.join(10_000)
        }
    }

    @Test
    fun `backoff interruption is not a pool failure and non interruption hooks are not reclassified`() {
        val (server, calls) = serve(Step(503, "{\"code\":\"not_applied\"}"), Step(200, writeAnswer))
        val c =
            HogliteClient(
                standardUrl = url(server),
                circuitFailureThreshold = 1,
                circuitOpenMs = 60_000,
                sleeper = { throw InterruptedException("backoff") },
            )
        assertThat(interruptedCall { txFixed(c, "not-applied") })
            .isExactlyInstanceOf(HoglakeException.BackendUnavailable::class.java)
        assertThatCode { txFixed(c, "after") }.doesNotThrowAnyException()
        assertThat(calls.get()).isEqualTo(2)
        val sentinel = IllegalStateException("sentinel")
        val (other, otherCalls) = serve(Step(503, "{}"), Step(200, writeAnswer))
        val nonInterrupting = HogliteClient(standardUrl = url(other), sleeper = { throw sentinel })
        assertThat(catchThrowable { txFixed(nonInterrupting, "sentinel") }).isSameAs(sentinel)
        assertThat(otherCalls.get()).isEqualTo(1)
    }

    private val writeAnswer = "{\"results\":[{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":1}]}"
    private val queryAnswer = "{\"cols\":[\"x\"],\"rows\":[[1]],\"affected\":0}"

    private fun url(server: HttpServer) = "http://127.0.0.1:${server.address.port}"

    private data class RawRequest(val method: String, val path: String, val query: String?, val body: String)

    /** A strict endpoint: wrong components are rejected, never hidden by a redirect. */
    private fun strictServer(
        expectedPath: String,
        expectedQuery: String? = null,
        answer: String = writeAnswer,
        status: Int = 200,
        steps: List<Step> = emptyList(),
        nextPaths: List<String> = emptyList(),
    ): Pair<HttpServer, ConcurrentLinkedQueue<RawRequest>> {
        val requests = ConcurrentLinkedQueue<RawRequest>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { ex ->
            val request =
                RawRequest(
                    ex.requestMethod,
                    ex.requestURI.rawPath,
                    ex.requestURI.rawQuery,
                    ex.requestBody.readBytes().decodeToString(),
                )
            requests += request
            val index = requests.size - 1
            val path = if (nextPaths.isEmpty()) expectedPath else nextPaths[minOf(index, nextPaths.lastIndex)]
            val step = if (steps.isEmpty()) Step(status, answer) else steps[minOf(index, steps.lastIndex)]
            val correct = request.path == path && request.query == expectedQuery
            val body = (if (correct) step.body else "{\"code\":\"bad_path\"}").toByteArray()
            ex.sendResponseHeaders(if (correct) step.status else 400, body.size.toLong())
            ex.responseBody.use { it.write(body) }
        }
        server.start()
        servers += server
        return server to requests
    }

    private fun invoke(
        c: HogliteClient,
        operation: String,
        tenant: String,
    ) {
        when (operation) {
            "tx" -> c.tx(tenant, "url-tx", "url-fp", listOf(HogliteStatement("SELECT ?", listOf("a/b?#%"))))
            "query" -> c.query(tenant, "SELECT ?", listOf("a/b?#%"))
            "readTx" -> c.readTx(tenant, listOf(HogliteStatement("SELECT ?", listOf("a/b?#%"))))
            "create" -> c.createTenant(tenant, "s3://b/t")
            "delete" -> c.deleteTenant(tenant)
            "release" -> c.release(tenant, "whale")
            "batch" -> c.queryBatch(listOf(HogliteClient.BatchRead(tenant, "SELECT 1")))
            else -> error(operation)
        }
    }

    private fun endpoint(
        operation: String,
        segment: String,
    ): String =
        when (operation) {
            "tx", "readTx" -> "/v1/t/$segment/tx"
            "query" -> "/v1/t/$segment/query"
            "create", "delete" -> "/v1/tenants/$segment"
            "release" -> "/v1/t/$segment/release"
            else -> error(operation)
        }

    @ParameterizedTest
    @ValueSource(strings = ["tx", "query", "readTx", "create", "delete", "release"])
    fun `every tenant endpoint joins root and prefixed bases without changing components`(operation: String) {
        for (prefix in listOf("", "/proxy/hoglite", "/proxy//hog%20lite")) {
            for (suffix in listOf("", "/", "///")) {
                val path = prefix + endpoint(operation, "valid_A-9.z")
                val (server, requests) =
                    strictServer(
                        path,
                        if (operation == "release") "class=whale" else null,
                        if (operation == "query") queryAnswer else writeAnswer,
                    )
                val c = HogliteClient(standardUrl = url(server) + prefix + suffix)
                val failure = catchThrowable { invoke(c, operation, "valid_A-9.z") }
                assertThat(requests.map { it.path }).containsExactly(path)
                assertThat(failure).isNull()
                val expectedMethod =
                    when (operation) {
                        "create" -> "PUT"
                        "delete" -> "DELETE"
                        else -> "POST"
                    }
                assertThat(requests.single().method).isEqualTo(expectedMethod)
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["tx", "query", "readTx", "create", "delete", "release"])
    fun `tenant segments encode transport literals once but leave valid engine IDs unchanged`(operation: String) {
        // Reserved/Unicode literals test the client boundary, NOT an expansion of engine grammar.
        val tenants =
            mapOf(
                "valid_A-9.z" to "valid_A-9.z",
                "a b+c%/d?e#é" to "a%20b%2Bc%25%2Fd%3Fe%23%C3%A9",
                "a/b" to "a%2Fb",
                "a%2Fb" to "a%252Fb",
                "a~b" to "a~b",
            )
        for ((tenant, segment) in tenants) {
            val path = endpoint(operation, segment)
            val (server, requests) =
                strictServer(
                    path,
                    if (operation == "release") "class=whale" else null,
                    if (operation == "query") queryAnswer else writeAnswer,
                )
            val failure = catchThrowable { invoke(HogliteClient(standardUrl = url(server)), operation, tenant) }
            assertThat(requests.map { it.path }).containsExactly(path)
            assertThat(failure).isNull()
            val request = requests.single()
            val method =
                when (operation) {
                    "create" -> "PUT"
                    "delete" -> "DELETE"
                    else -> "POST"
                }
            assertThat(request.method).isEqualTo(method)
            assertThat(request.query).isEqualTo(if (operation == "release") "class=whale" else null)
            if (operation in listOf("tx", "query", "readTx")) {
                val json = jacksonObjectMapper().readTree(request.body)
                val expected =
                    when (operation) {
                        "query" -> "{\"sql\":\"SELECT ?\",\"args\":[\"a/b?#%\"]}"
                        "tx" ->
                            "{\"client\":\"hoglake\",\"txid\":\"url-tx\",\"fp\":\"url-fp\"," +
                                "\"statements\":[{\"sql\":\"SELECT ?\",\"args\":[\"a/b?#%\"]}]}"
                        else ->
                            "{\"client\":\"hoglake\",\"txid\":\"${json["txid"].asText()}\"," +
                                "\"statements\":[{\"sql\":\"SELECT ?\",\"args\":[\"a/b?#%\"]}]}"
                    }
                assertThat(request.body).isEqualTo(expected)
                if (operation != "query") {
                    assertThat(json["client"].asText()).isEqualTo("hoglake")
                    assertThat(json["txid"].asText()).startsWith(if (operation == "readTx") "read:" else "url-tx")
                }
            }
        }
    }

    @Test
    fun `batch and health use the same slash join and batch retains original tenant literals`() {
        val tenant = "a/b%?#é"
        val (batch, requests) =
            strictServer(
                "/proxy/v1/query-batch",
                answer = "{\"results\":[{\"status\":200,\"body\":$queryAnswer}]}",
            )
        val c = HogliteClient(standardUrl = url(batch) + "/proxy///")
        val failure =
            catchThrowable {
                val answers = c.queryBatch(listOf(HogliteClient.BatchRead(tenant, "SELECT 1")))
                assertThat(answers).hasSize(1)
                assertThat(answers!!.single().status).isEqualTo(200)
                assertThat(answers.single().result!!.rows).containsExactly(listOf(1))
            }
        assertThat(requests.map { it.path }).containsExactly("/proxy/v1/query-batch")
        assertThat(failure).isNull()
        assertThat(
            jacksonObjectMapper().readTree(requests.single().body)["queries"][0]["tenant"].asText(),
        ).isEqualTo(tenant)
        val (health, healthRequests) = strictServer("/proxy/v1/healthz", answer = "{}")
        assertThat(HogliteClient(standardUrl = url(health) + "/proxy///").reachable()).isTrue()
        assertThat(healthRequests.single().method).isEqualTo("GET")
    }

    @Test
    fun `configured owner URL prefix and stable name remain pinned under segment encoding`() {
        val (owner, ownerRequests) = strictServer("/owner/v1/t/a%2Fb/tx")
        val (entry, entryCalls) =
            serve(
                Step(421, "{\"owner\":\"${owner.address.port}.nonce\"}"),
                Step(200, writeAnswer),
            )
        val c =
            HogliteClient(
                standardUrl = url(entry) + "/",
                ownerUrlPattern = "http://127.0.0.1:{owner}/owner///",
                sleeper = {},
            )
        val failure = catchThrowable { invoke(c, "tx", "a/b") }
        assertThat(ownerRequests.map { it.path }).containsExactly("/owner/v1/t/a%2Fb/tx")
        assertThat(failure).isNull()
        invoke(c, "tx", "a/b")
        invoke(c, "tx", "a%2Fb") // an independent literal route key, not the encoded key of a/b
        assertThat(entryCalls.get()).isEqualTo(2)
        assertThat(ownerRequests).hasSize(2)
        assertThat(ownerRequests.map { it.body }.distinct()).containsExactly(servedBodies.first())
    }

    @Test
    fun `whale hint still wins over owner and blank whale still falls back to standard`() {
        val (whale, whaleRequests) = strictServer("/whale/v1/t/t/tx")
        val (entry, entryCalls) =
            serve(
                Step(421, "{\"class\":\"whale\",\"owner\":\"wrong.nonce\"}"),
                Step(200, writeAnswer),
            )
        val c =
            HogliteClient(
                standardUrl = url(entry) + "/",
                whaleUrl = url(whale) + "/whale/",
                ownerUrlPattern = "http://127.0.0.1:1/{owner}",
                sleeper = {},
            )
        val failure = catchThrowable { txFixed(c, "whale") }
        assertThat(whaleRequests.map { it.path }).containsExactly("/whale/v1/t/t/tx")
        assertThat(failure).isNull()
        txFixed(c, "pinned")
        assertThat(entryCalls.get()).isEqualTo(1)
        assertThat(whaleRequests).hasSize(2)
        val (fallback, fallbackRequests) =
            strictServer(
                "/v1/t/t/tx",
                steps = listOf(Step(421, "{\"class\":\"whale\"}"), Step(200, writeAnswer)),
            )
        val fallbackFailure =
            catchThrowable {
                txFixed(HogliteClient(standardUrl = url(fallback) + "/", whaleUrl = "", sleeper = {}), "fallback")
            }
        assertThat(fallbackRequests.map { it.path }).containsExactly("/v1/t/t/tx", "/v1/t/t/tx")
        assertThat(fallbackFailure).isNull()
    }

    @ParameterizedTest
    @ValueSource(strings = ["connectTimeoutMs", "readTimeoutMs", "commitTimeoutMs", "retryBudgetMs"])
    fun `direct transport construction rejects each nonpositive duration without imposing timeout relationships`(
        parameter: String,
    ) {
        fun construct(value: Long) =
            HogliteClient(
                standardUrl = "http://127.0.0.1:1",
                connectTimeoutMs = if (parameter == "connectTimeoutMs") value else 2_000,
                readTimeoutMs = if (parameter == "readTimeoutMs") value else 5_000,
                commitTimeoutMs = if (parameter == "commitTimeoutMs") value else 10_000,
                retryBudgetMs = if (parameter == "retryBudgetMs") value else 8_000,
            )
        for (value in listOf(0L, -1L)) {
            assertThatThrownBy { construct(value) }.isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining(parameter).hasMessageContaining(value.toString())
        }
        assertThatCode { construct(1).close() }.doesNotThrowAnyException()
        assertThatCode {
            HogliteClient(standardUrl = "http://127.0.0.1:1", commitTimeoutMs = 1, retryBudgetMs = 10_000).close()
        }.doesNotThrowAnyException()
    }

    @Test
    fun `read transaction retry retains its body and generated id with an encoded path`() {
        val (server, requests) =
            strictServer(
                "/v1/t/a%2Fb/tx",
                steps = listOf(Step(503, "{\"code\":\"not_applied\"}"), Step(200, writeAnswer)),
            )
        val c = HogliteClient(standardUrl = url(server), sleeper = {})
        val failure = catchThrowable { invoke(c, "readTx", "a/b") }
        assertThat(requests.map { it.path }).containsExactly("/v1/t/a%2Fb/tx", "/v1/t/a%2Fb/tx")
        assertThat(failure).isNull()
        assertThat(requests.map { it.body }.distinct()).hasSize(1)
        assertThat(jacksonObjectMapper().readTree(requests.first().body)["txid"].asText()).startsWith("read:")
    }

    @Test
    fun `unsupported batch preserves literal JSON tenant before caller single query fallback`() {
        val (server, requests) =
            strictServer(
                "/v1/query-batch",
                steps = listOf(Step(404, "404 page not found"), Step(200, queryAnswer)),
                nextPaths = listOf("/v1/query-batch", "/v1/t/a%252Fb/query"),
            )
        val c = HogliteClient(standardUrl = url(server) + "/")
        assertThat(c.queryBatch(listOf(HogliteClient.BatchRead("a%2Fb", "SELECT 1")))).isNull()
        val failure = catchThrowable { c.query("a%2Fb", "SELECT 1") }
        assertThat(requests.map { it.path }).containsExactly("/v1/query-batch", "/v1/t/a%252Fb/query")
        assertThat(failure).isNull()
        assertThat(
            jacksonObjectMapper().readTree(requests.first().body)["queries"][0]["tenant"].asText(),
        ).isEqualTo("a%2Fb")
    }

    @Test
    fun `failed configured owner pin returns to service within the same exact write`() {
        val (owner, ownerRequests) =
            strictServer(
                "/owner/v1/t/a%2Fb/tx",
                status = 503,
                answer = "{\"code\":\"not_applied\"}",
            )
        val (entry, entryRequests) =
            strictServer(
                "/service/v1/t/a%2Fb/tx",
                steps =
                    listOf(
                        Step(421, "{\"owner\":\"${owner.address.port}.nonce\"}"),
                        Step(200, writeAnswer),
                    ),
            )
        val backoffs = AtomicInteger()
        val c =
            HogliteClient(
                standardUrl = url(entry) + "/service/",
                ownerUrlPattern = "http://127.0.0.1:{owner}/owner/",
                sleeper = { if (backoffs.incrementAndGet() == 2) owner.stop(0) },
            )
        val failure = catchThrowable { invoke(c, "tx", "a/b") }
        assertThat(entryRequests.map { it.path }).containsExactly("/service/v1/t/a%2Fb/tx", "/service/v1/t/a%2Fb/tx")
        assertThat(ownerRequests.map { it.path }).containsExactly("/owner/v1/t/a%2Fb/tx")
        assertThat(failure).isNull()
        assertThat((entryRequests + ownerRequests).map { it.body }.distinct()).hasSize(1)
        assertThat(backoffs.get()).isEqualTo(3)
    }
}
