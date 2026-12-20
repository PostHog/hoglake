package com.posthog.hoglake

import com.posthog.hoglake.observability.metricsListener
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.server.engine.connector
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.netty.NettyApplicationEngine

private val log = KotlinLogging.logger {}

/**
 * Grace for in-flight requests when a SIGTERM arrives, in milliseconds,
 * and then the hard cap. The kubelet's default
 * `terminationGracePeriodSeconds` is 30 s, and these have to fit inside
 * it with room for the loops and the pools that close afterwards.
 */
private const val SHUTDOWN_GRACE_MS = 3_000L
private const val SHUTDOWN_TIMEOUT_MS = 10_000L

/**
 * The most bytes of request headers a listener reads (docs/auth.md). A caller
 * token grows with the grants it carries, and Netty's 8 KiB default refused a
 * read session token for more than a few teams with a 400 that no handler sees.
 * 32 KiB keeps every forwarded token under hoglite's 32 KiB token limit.
 */
internal const val MAX_REQUEST_HEADER_BYTES = 32 * 1024

internal fun NettyApplicationEngine.Configuration.configureApiListener(cfg: Config) {
    connector { port = cfg.port }
    callGroupSize = cfg.nettyCallGroupSize
    maxHeaderSize = MAX_REQUEST_HEADER_BYTES
}

fun main(args: Array<String>) {
    // `hoglake token keygen|mint`: the same binary, no server. Decided on the
    // first argument alone, before Config.fromEnv(), so a shell that holds
    // HOGLAKE_AUTH_SIGNING_KEY and nothing else can mint without a database.
    if (args.firstOrNull() == "token") {
        kotlin.system.exitProcess(com.posthog.hoglake.auth.TokenCommand.main(args.drop(1)))
    }
    val cfg = Config.fromEnv()
    val app = App.build(cfg)
    val background = app.startBackground()
    val server =
        embeddedServer(
            Netty,
            // DEFENCE IN DEPTH, not the fix (#218). The fix is that
            // handlers no longer block this group at all
            // (api/BlockingDispatch.kt). Ktor sizes the CALL group at
            // availableProcessors, which on the one-CPU production pod
            // is a single thread — `eventLoopGroupProxy-4-1`, the
            // thread every request in the incident log ran on — so a
            // floor under it keeps a probe's dispatch, and a /metrics
            // scrape, from queueing behind another call. The WORKER
            // group keeps Ktor's own default on purpose; see
            // Config.nettyCallGroupSize.
            configure = {
                configureApiListener(cfg)
            },
        ) { app.module(this) }
    // The public API listener (HOGLAKE_PUBLIC_PORT): every route, always
    // under `enforce`, tenant tokens only (AuthService.forPublicListener), so
    // an internet-facing load balancer can front it while the in-cluster
    // callers on HOGLAKE_PORT still migrate under `warn`. Same App, same
    // dispatcher and pools: it is a second door, not a second server.
    val publicServer =
        cfg.publicPort.takeIf { cfg.apiEnabled && it > 0 }?.let { publicPort ->
            embeddedServer(
                Netty,
                configure = {
                    connector { port = publicPort }
                    callGroupSize = cfg.nettyCallGroupSize
                    maxHeaderSize = MAX_REQUEST_HEADER_BYTES
                },
            ) { app.module(this, app.auth.forPublicListener()) }
        }
    val metricsServer =
        cfg.metricsPort.takeIf { it > 0 }?.let { metricsPort ->
            embeddedServer(Netty, configure = { connector { port = metricsPort } }) {
                metricsListener(app.meterRegistry)
            }
        }

    // ORDER IS THE POINT, and what it buys is narrower than "nothing is
    // interrupted". Stopping the ENGINE first stops new calls arriving
    // and gives the ones already running the grace window to finish;
    // only then do the loops and the pools close. A commit still parked
    // on the catalog lock when the grace window expires IS interrupted
    // — `RequestDispatcher.close()` falls back to `shutdownNow()` after
    // its own bounded wait, and a daemon thread dies with the JVM
    // regardless — but it is interrupted LATE, after the pod stopped
    // accepting, rather than while Netty was still handing it work.
    // Closing the dispatcher first would interrupt commits the pod was
    // simultaneously accepting more of, which is the behaviour #218
    // complains about, and would leave `/healthz` answering from a
    // cancelled probe scope while the Service still routed to it.
    Runtime.getRuntime().addShutdownHook(
        Thread({
            // The two API engines drain in parallel, so the public listener
            // does not double the time before the pools close (the pod's
            // grace period is 30 s).
            val publicStop =
                publicServer?.let { ps ->
                    Thread({
                        runCatching { ps.stop(SHUTDOWN_GRACE_MS, SHUTDOWN_TIMEOUT_MS) }
                            .onFailure { log.warn(it) { "public listener shutdown failed; closing the rest anyway" } }
                    }, "hoglake-shutdown-public").apply { start() }
                }
            runCatching { server.stop(SHUTDOWN_GRACE_MS, SHUTDOWN_TIMEOUT_MS) }
                .onFailure { log.warn(it) { "engine shutdown failed; closing the rest anyway" } }
            publicStop?.join()
            runCatching { metricsServer?.stop(0, SHUTDOWN_TIMEOUT_MS) }
                .onFailure { log.warn(it) { "metrics listener shutdown failed" } }
            background.close()
            app.close()
        }, "hoglake-shutdown"),
    )
    metricsServer?.let {
        it.start(wait = false)
        log.info { "hoglake metrics listener on :${cfg.metricsPort}" }
    }
    publicServer?.let {
        it.start(wait = false)
        log.info { "hoglake public listener on :${cfg.publicPort} (enforce, tenant tokens only)" }
    }
    log.info {
        if (cfg.apiEnabled) {
            "hoglake listening on :${cfg.port}"
        } else {
            val service = cfg.maintenanceService?.loopName ?: "combined"
            "hoglake worker-only listener on :${cfg.port} (API routes disabled, service=$service)"
        }
    }
    server.start(wait = true)
}
