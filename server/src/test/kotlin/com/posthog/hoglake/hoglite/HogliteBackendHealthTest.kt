package com.posthog.hoglake.hoglite

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.sun.net.httpserver.HttpServer
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress
import java.time.Duration
import java.util.UUID
import java.util.concurrent.AbstractExecutorService
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * The sampler's control flow against probes that hang, throw and answer
 * (#678). No engine and no Docker: the hang is the fixture, as in
 * `HealthProbeDeadlineTest`, whose single-flight, age-bound and cap
 * this class carries over to the hoglite backends, and one test runs
 * the real probe against an in-process HTTP stub.
 */
class HogliteBackendHealthTest {
    private val a = UUID.fromString("0a0a0a0a-0000-4000-8000-00000000000a")
    private val b = UUID.fromString("0b0b0b0b-0000-4000-8000-00000000000b")

    /**
     * A probe that blocks until released, and does NOT unwind when the
     * sampler cancels it: the call below the client's bounds that the
     * cap is the fallback for, so these tests park attempts on purpose.
     * Every test that hangs a probe releases it before closing the
     * sampler, so no test pays the sampler's shutdown wait for a thread
     * it parked on purpose.
     */
    private class Gate {
        val latch = CountDownLatch(1)
        val entered = AtomicInteger()

        fun hang(): Boolean {
            entered.incrementAndGet()
            var interrupted = false
            while (true) {
                try {
                    latch.await()
                    break
                } catch (_: InterruptedException) {
                    interrupted = true
                }
            }
            if (interrupted) Thread.currentThread().interrupt()
            return true
        }
    }

    /**
     * THE PROPERTY THE ISSUE IS ABOUT: the caller of
     * [HogliteBackendHealth.sample] must not wait for a backend. A probe
     * that hangs costs the caller nothing; the answer lands later.
     *
     * MUTATION: make `sample` wait on the task (`task.get()`) and the
     * elapsed assertion reds — the hang reaches the caller.
     *
     * MUTATION: publish 0.0 instead of NaN before the first answer and
     * the first assertion on `reachable` reds: a pod that has not
     * probed yet must not read as a backend outage.
     */
    @Test
    fun `sample returns at once while the probe hangs and the answer lands when it does not`() {
        val gate = Gate()
        HogliteBackendHealth(mapOf(a to 1_000L)) { gate.hang() }.use { health ->
            try {
                val started = System.nanoTime()
                health.sample()
                val elapsedMs = (System.nanoTime() - started) / 1_000_000

                assertThat(elapsedMs).isLessThan(500)
                assertThat(health.reachable(a)).isNaN()
                await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 1 }

                gate.latch.countDown()
                await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * A probe that throws reads as unreachable, and nothing escapes to
     * the caller.
     *
     * MUTATION: drop the `runCatching` in `probeQuietly` and the task
     * dies with the exception — the series never leaves NaN.
     */
    @Test
    fun `a throwing probe reads unreachable and the sampler keeps answering`() {
        HogliteBackendHealth(mapOf(a to 1_000L)) { throw IllegalStateException("no route") }.use { health ->
            health.sample()
            await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 0.0 }
            assertThat(health.outstandingAttempts).isZero()
        }
    }

    /**
     * Single flight: ticks that arrive while an attempt is in flight and
     * still YOUNG start nothing — one attempt for three ticks, which is
     * what keeps a slow backend from accumulating one probe per tick.
     *
     * MUTATION: drop the `!current.task.isDone` join branch (always
     * launch) and the count is 2, the cap, not 1.
     */
    @Test
    fun `ticks arriving while an attempt is young start nothing`() {
        val gate = Gate()
        HogliteBackendHealth(mapOf(a to 5_000L)) { gate.hang() }.use { health ->
            try {
                repeat(3) { health.sample() }
                assertThat(health.launchedProbes(a)).isEqualTo(1L)
                assertThat(health.outstandingAttempts).isEqualTo(1)
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * The production deadline, which no other test exercises: twice the
     * backend's `connect_timeout_ms`, the bound `HogliteClient.reachable()`
     * applies to the connect and then to the request. Built through
     * [HogliteBackendHealth.deadlines] as `App` does, a probe slower
     * than the tick spacing but inside that deadline is JOINED by every
     * tick until it answers, and the answer lands.
     *
     * MUTATION: make `deadlines` return 0 (or anything below the probe's
     * duration) and every tick abandons a healthy in-flight attempt —
     * `launchedProbes` is 2, the cap, not 1.
     */
    @Test
    fun `deadlines is twice the connect timeout and a probe slower than the tick but inside it is joined`() {
        val backend = HogliteBackend(id = a, url = "http://hoglite.invalid", connectTimeoutMs = 700)
        val deadlines = HogliteBackendHealth.deadlines(mapOf(a to backend))
        assertThat(deadlines).isEqualTo(mapOf(a to 1_400L))

        val slow: (UUID) -> Boolean = {
            Thread.sleep(400)
            true
        }
        HogliteBackendHealth(deadlines, slow).use { health ->
            repeat(3) {
                health.sample()
                Thread.sleep(100)
            }
            assertThat(health.launchedProbes(a)).isEqualTo(1L)
            await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }
        }
    }

    /**
     * The age bound: an attempt hung past its deadline is abandoned and
     * the next tick launches a fresh one, whose answer lands even though
     * the first never returns. Without it a single hung attempt would
     * pin the series at its last value for the rest of the pod's life.
     *
     * MUTATION: drop the `ageMs <= deadlineMs` check (join on `isDone`
     * alone) and the second tick launches nothing — `reachable` stays
     * NaN and the await times out.
     */
    @Test
    fun `a hung attempt is abandoned past its deadline and the fresh one answers`() {
        val gate = Gate()
        val calls = AtomicInteger()
        val probe: (UUID) -> Boolean = { if (calls.incrementAndGet() == 1) gate.hang() else true }
        HogliteBackendHealth(mapOf(a to 100L), probe).use { health ->
            try {
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 1 }
                Thread.sleep(250)

                health.sample()

                assertThat(health.launchedProbes(a)).isEqualTo(2L)
                await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }
                // The abandoned attempt is still parked; the answer did not wait for it.
                assertThat(health.outstandingAttempts).isEqualTo(1)
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * A backend whose probes hang READS UNREACHABLE, not whatever its
     * last completed probe said: an attempt past its deadline reads 0,
     * and so does the cap's refusal. The series is the only hoglite health
     * signal (#678), so a backend that answered once and then hung must
     * not show 1 until the pod restarts, which is what `HealthProbe`'s
     * `refuse()` answering false comes to.
     *
     * MUTATION: drop the overdue check in `reachable` and the
     * `backend.reachable = 0.0` in the abandon branch and the first
     * assertion reads 1.0; drop those and the one in the cap branch and
     * the second does.
     */
    @Test
    fun `a backend whose probes hang past their deadline reads unreachable`() {
        val gate = Gate()
        val calls = AtomicInteger()
        val probe: (UUID) -> Boolean = { if (calls.incrementAndGet() == 1) true else gate.hang() }
        HogliteBackendHealth(mapOf(a to 100L), probe).use { health ->
            try {
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }

                // The second attempt hangs; the third tick abandons it.
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 1 }
                Thread.sleep(250)
                health.sample()
                assertThat(health.reachable(a)).isEqualTo(0.0)
                assertThat(health.launchedProbes(a)).isEqualTo(3L)

                // The replacement hangs too; the fourth tick hits the cap.
                await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 2 }
                Thread.sleep(250)
                health.sample()
                assertThat(health.reachable(a)).isEqualTo(0.0)
                assertThat(health.launchedProbes(a)).isEqualTo(3L)
                assertThat(health.outstandingAttempts(a)).isEqualTo(HogliteBackendHealth.MAX_CONCURRENT_PROBES)
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * Only the attempt in flight publishes. An abandoned attempt that
     * finishes late — here with false, the answer a timed-out probe
     * gives — must not overwrite the fresh attempt's true; the series
     * carries the newest attempt's result until the next tick.
     *
     * MUTATION: drop the `backend.inFlight === attempt` check and the
     * stale false lands over the fresh true — the last assertion reads
     * 0.0.
     */
    @Test
    fun `a superseded attempt that finishes late does not publish`() {
        val gate = Gate()
        val calls = AtomicInteger()
        val probe: (UUID) -> Boolean = { if (calls.incrementAndGet() == 1) !gate.hang() else true }
        HogliteBackendHealth(mapOf(a to 100L), probe).use { health ->
            try {
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 1 }
                Thread.sleep(250)
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }

                // The abandoned attempt returns false, after the fresh one answered true.
                gate.latch.countDown()
                await().atMost(Duration.ofSeconds(5)).until { health.outstandingAttempts == 0 }
                assertThat(health.reachable(a)).isEqualTo(1.0)
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * The deadline holds when no tick checks it. The default sampling
     * interval (10 s) is longer than a default deadline (4 s), so a probe
     * that answers after its deadline but before the next tick is the
     * ordinary late case: it is a failed probe, and publishes 0 even
     * though it said reachable and nothing replaced it.
     *
     * MUTATION: publish `answer` without the `late` check and the series
     * reads 1.0.
     */
    @Test
    fun `an attempt that answers reachable past its deadline publishes unreachable`() {
        val slow: (UUID) -> Boolean = {
            Thread.sleep(300)
            true
        }
        HogliteBackendHealth(mapOf(a to 100L), slow).use { health ->
            health.sample()
            await().atMost(Duration.ofSeconds(5)).until { health.outstandingAttempts == 0 }
            assertThat(health.reachable(a)).isEqualTo(0.0)
            assertThat(health.launchedProbes(a)).isEqualTo(1L)
        }
    }

    /**
     * And the series shows the expiry when the attempt crosses its
     * deadline, not at the next tick: a backend that answered once and
     * whose next probe hangs reads 0 with no further [sample] call.
     *
     * MUTATION: drop the overdue check in `reachable` and it reads the
     * first probe's 1.0 until a tick abandons the attempt.
     */
    @Test
    fun `an attempt past its deadline reads unreachable before the next tick`() {
        val gate = Gate()
        val calls = AtomicInteger()
        val probe: (UUID) -> Boolean = { if (calls.incrementAndGet() == 1) true else gate.hang() }
        HogliteBackendHealth(mapOf(a to 1_000L), probe).use { health ->
            try {
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }

                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 1 }
                assertThat(health.reachable(a)).isEqualTo(1.0)
                Thread.sleep(1_200)

                assertThat(health.reachable(a)).isEqualTo(0.0)
                assertThat(health.launchedProbes(a)).isEqualTo(2L)
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * A stall at the cap is logged once, when the cap is reached, and the
     * recovery once, when a parked attempt has returned and an attempt
     * starts again: a backend hung for an hour must not log the refusal
     * and an "abandoning ... launching" line that launches nothing on
     * every tick of it.
     *
     * MUTATION: drop the `if (backend.capped) return` and the refusal is
     * logged on each of the four capped ticks; move the abandon warning
     * back above the cap branch and it is logged on each of them too.
     */
    @Test
    fun `a stall at the cap logs the refusal and the recovery once each`() {
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(HogliteBackendHealth::class.java) as Logger
        logger.addAppender(capture)
        val gate = Gate()
        val calls = AtomicInteger()
        val probe: (UUID) -> Boolean = { if (calls.incrementAndGet() <= 2) gate.hang() else true }
        try {
            HogliteBackendHealth(mapOf(a to 50L), probe).use { health ->
                try {
                    repeat(6) {
                        health.sample()
                        Thread.sleep(120)
                    }
                    assertThat(health.launchedProbes(a)).isEqualTo(HogliteBackendHealth.MAX_CONCURRENT_PROBES.toLong())
                    assertThat(capture.list.count { it.level == Level.ERROR }).isEqualTo(1)
                    assertThat(capture.list.count { it.formattedMessage.startsWith("abandoning ") }).isEqualTo(1)

                    gate.latch.countDown()
                    await().atMost(Duration.ofSeconds(5)).until { health.outstandingAttempts == 0 }
                    health.sample()
                    await().atMost(Duration.ofSeconds(5)).until { health.reachable(a) == 1.0 }
                    assertThat(capture.list.count { it.formattedMessage.contains("sampling resumes") }).isEqualTo(1)
                    assertThat(capture.list.count { it.level == Level.ERROR }).isEqualTo(1)
                } finally {
                    gate.latch.countDown()
                }
            }
        } finally {
            logger.detachAppender(capture)
        }
    }

    /**
     * An attempt that answers is uncounted in the same step as its answer
     * is taken. With one abandoned attempt parked, a tick that found the
     * answer taken but the attempt still counted would read two
     * outstanding, take the cap branch, overwrite the fresh 1 with 0 and
     * log the restart ERROR for a backend that just answered. The window
     * is microseconds wide, so ticks spin against replacements that
     * answer at once: every launch is another chance to land in it. The
     * deadline is long only so a replacement stalled by a GC pause or a
     * busy CI box is not abandoned too, which would legitimately park a
     * second attempt; the window does not depend on it. The ticks run
     * to a fixed number of launches, not for a fixed time, so a slow
     * runner takes longer rather than failing; they stop early once the
     * ERROR is logged, since the cap branch launches nothing more.
     *
     * MUTATION: move `running.decrementAndGet()` out of the
     * `synchronized(backend)` block, after it, and the ERROR is logged.
     */
    @Test
    fun `a tick right after an answer does not take the cap branch while one attempt is parked`() {
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(HogliteBackendHealth::class.java) as Logger
        logger.addAppender(capture)
        val gate = Gate()
        val calls = AtomicInteger()
        val probe: (UUID) -> Boolean = { if (calls.incrementAndGet() == 1) gate.hang() else true }
        try {
            HogliteBackendHealth(mapOf(a to 2_000L), probe).use { health ->
                try {
                    health.sample()
                    await().atMost(Duration.ofSeconds(5)).until { gate.entered.get() == 1 }
                    Thread.sleep(2_200)

                    val until = System.nanoTime() + Duration.ofSeconds(30).toNanos()
                    while (
                        health.launchedProbes(a) < RACE_LAUNCHES &&
                        capture.list.none { it.level == Level.ERROR } &&
                        System.nanoTime() < until
                    ) {
                        health.sample()
                    }

                    assertThat(capture.list.filter { it.level == Level.ERROR }).isEmpty()
                    assertThat(health.launchedProbes(a)).isGreaterThanOrEqualTo(RACE_LAUNCHES)
                } finally {
                    gate.latch.countDown()
                }
            }
        } finally {
            logger.detachAppender(capture)
        }
    }

    /**
     * THE REVIEW'S P1: two attempts that stall (on their response
     * bodies, in production) fill both slots, and the backend then
     * answers again. Each overdue attempt is cancelled when a tick
     * abandons it, unwinds and frees its slot, so the series returns to
     * 1 without a restart. The stalls here unwind on interrupt, as
     * `HogliteClient.reachable()`'s `sendAsync` wait does.
     *
     * MUTATION: drop `current?.task?.cancel(true)` in `launch` and both
     * stalled attempts stay parked, the third tick hits the cap and the
     * series stays 0 — the await times out.
     */
    @Test
    fun `two stalled attempts are cancelled and the series recovers without a restart`() {
        val stall = CountDownLatch(1)
        val calls = AtomicInteger()
        val unwound = AtomicInteger()
        val probe: (UUID) -> Boolean = {
            if (calls.incrementAndGet() <= 2) {
                try {
                    stall.await()
                } catch (e: InterruptedException) {
                    unwound.incrementAndGet()
                    throw e
                }
            }
            true
        }
        HogliteBackendHealth(mapOf(a to 50L), probe).use { health ->
            try {
                await().atMost(Duration.ofSeconds(5)).pollInterval(Duration.ofMillis(120)).until {
                    health.sample()
                    health.reachable(a) == 1.0
                }
                assertThat(unwound.get()).isEqualTo(2)
                assertThat(health.launchedProbes(a)).isGreaterThanOrEqualTo(3L)
                await().atMost(Duration.ofSeconds(5)).until { health.outstandingAttempts == 0 }
            } finally {
                stall.countDown()
            }
        }
    }

    /**
     * Runs nothing until the test says so: every submitted task waits in
     * [tasks], as one does on a pool thread that starts late (a throttled
     * CPU, a GC pause).
     */
    private class HeldExecutor : AbstractExecutorService() {
        val tasks = ConcurrentLinkedQueue<Runnable>()

        @Volatile
        private var shut = false

        override fun execute(command: Runnable) {
            tasks += command
        }

        fun runAll() {
            while (true) (tasks.poll() ?: return).run()
        }

        override fun shutdown() {
            shut = true
        }

        override fun shutdownNow(): MutableList<Runnable> {
            shut = true
            return tasks.toMutableList().also { tasks.clear() }
        }

        override fun isShutdown() = shut

        override fun isTerminated() = shut

        override fun awaitTermination(
            timeout: Long,
            unit: TimeUnit,
        ) = true
    }

    /**
     * An attempt cancelled before its task started frees its slot. A
     * queued `FutureTask` that is cancelled never runs its body, so the
     * decrement in the body's `finally` never runs either; the launch
     * that cancels it frees the slot instead. Two such attempts would
     * otherwise hold the cap for the life of the pod.
     *
     * MUTATION: drop the canceller's `claimed` decrement in `launch` and
     * the third tick finds both cancelled attempts still counted, takes
     * the cap branch and launches nothing — the launch count reds at 2.
     */
    @Test
    fun `an attempt cancelled before its task starts frees its slot`() {
        val held = HeldExecutor()
        val bodies = AtomicInteger()
        HogliteBackendHealth(mapOf(a to 50L), held) {
            bodies.incrementAndGet()
            true
        }.use { health ->
            health.sample()
            Thread.sleep(80)
            health.sample()
            Thread.sleep(80)
            health.sample()

            assertThat(health.launchedProbes(a)).isEqualTo(3L)
            assertThat(health.outstandingAttempts(a)).isEqualTo(1)
            held.runAll()
            assertThat(bodies.get()).describedAs("only the attempt not cancelled runs its body").isEqualTo(1)
            assertThat(health.outstandingAttempts(a)).isZero()
        }
    }

    /**
     * The same recovery end to end, through the real probe: a
     * `HogliteClient` against a pool whose first two `/v1/healthz`
     * answers send headers and then stall their bodies, and whose later
     * ones answer. The series reaches 1 on the same sampler, and neither
     * stalled exchange is left holding a probe thread.
     *
     * MUTATION: revert `HogliteClient.reachable()` to the blocking
     * `send` AND drop the sampler's `cancel(true)`, and the two stalled
     * attempts hold the cap — the await times out. Either fix alone
     * passes: the client bounds the body, and the cancel interrupts the
     * blocking `send`, which aborts its exchange on JDK 25.
     */
    @Test
    fun `a pool that stalls two health bodies and then answers reads reachable again`() {
        val stall = CountDownLatch(1)
        val requests = AtomicInteger()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        val serving = Executors.newCachedThreadPool()
        server.executor = serving
        server.createContext("/v1/healthz") { ex ->
            if (requests.incrementAndGet() <= 2) {
                // Headers out, the promised body never.
                ex.sendResponseHeaders(200, 64)
                ex.responseBody.flush()
                stall.await()
                ex.close()
            } else {
                ex.sendResponseHeaders(200, 2)
                ex.responseBody.use { it.write("{}".toByteArray()) }
            }
        }
        server.start()
        try {
            val client = HogliteClient(standardUrl = "http://127.0.0.1:${server.address.port}", connectTimeoutMs = 200)
            HogliteBackendHealth(mapOf(a to 400L)) { client.reachable() }.use { health ->
                await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(250)).until {
                    health.sample()
                    health.reachable(a) == 1.0
                }
                assertThat(requests.get()).isGreaterThanOrEqualTo(3)
                await().atMost(Duration.ofSeconds(5)).until { health.outstandingAttempts == 0 }
            }
        } finally {
            stall.countDown()
            server.stop(0)
            serving.shutdownNow()
        }
    }

    /**
     * The cap: a permanently hung backend parks
     * [HogliteBackendHealth.MAX_CONCURRENT_PROBES] attempts and no more,
     * however many ticks age them past their deadline.
     *
     * MUTATION: remove the `running.get() >= MAX_CONCURRENT_PROBES`
     * branch and six ticks launch six attempts — a thread per tick for
     * the length of the outage.
     */
    @Test
    fun `a permanent hang parks a bounded number of attempts and no more`() {
        val gate = Gate()
        HogliteBackendHealth(mapOf(a to 50L)) { gate.hang() }.use { health ->
            try {
                repeat(6) {
                    health.sample()
                    Thread.sleep(120)
                }
                assertThat(health.launchedProbes(a)).isEqualTo(HogliteBackendHealth.MAX_CONCURRENT_PROBES.toLong())
                assertThat(health.outstandingAttempts(a)).isEqualTo(HogliteBackendHealth.MAX_CONCURRENT_PROBES)
                assertThat(health.outstandingAttempts).isEqualTo(HogliteBackendHealth.MAX_CONCURRENT_PROBES)
            } finally {
                gate.latch.countDown()
            }
        }
    }

    /**
     * Backends are sampled independently: one that hangs does not delay
     * another's answer. This is the issue's shape at the sampler level —
     * the old serial `all {}` would have reached the second backend only
     * after the first timed out.
     *
     * MUTATION: probe the backends serially on one thread (submit a
     * single task looping over the map) and `b` stays NaN while `a`
     * hangs.
     */
    @Test
    fun `a hung backend does not delay another backend's answer`() {
        val gate = Gate()
        HogliteBackendHealth(mapOf(a to 5_000L, b to 5_000L)) { if (it == a) gate.hang() else true }.use { health ->
            try {
                health.sample()
                await().atMost(Duration.ofSeconds(5)).until { health.reachable(b) == 1.0 }
                assertThat(health.reachable(a)).isNaN()
                assertThat(health.outstandingAttempts(a)).isEqualTo(1)
                assertThat(health.outstandingAttempts(b)).isZero()
            } finally {
                gate.latch.countDown()
            }
        }
    }

    private companion object {
        /** Launches the race test drives: each is another chance at the window. */
        const val RACE_LAUNCHES = 200L
    }
}
