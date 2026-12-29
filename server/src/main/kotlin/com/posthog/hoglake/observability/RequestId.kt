package com.posthog.hoglake.observability

import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.createApplicationPlugin
import io.ktor.server.application.hooks.CallSetup
import io.ktor.util.AttributeKey
import java.util.UUID

/**
 * Request-id plugin. Every call gets TWO ids, and they answer different
 * questions:
 *
 * - `request_id` is the CALLER's correlation id: an incoming X-Request-Id
 *   is passed through (or a UUID generated), and it is echoed on the
 *   response. Retries of one operation usually share it, so it cannot say
 *   which HTTP request did something.
 * - `server_request_id` is THIS SERVER's identity for one HTTP request: a
 *   fresh UUID per call, generated without reading any header. With
 *   `pod_uid` ([RequestIdConfig.podUid]) it is the key that joins a
 *   request's access line, its operation lines and its audit lines.
 *
 * Both are minted at [CallSetup], before every other plugin: CallLogging's
 * `mdc(...)` providers (App.kt) are first read at `Monitoring`, and auth
 * refuses at `Plugins`, so ids minted at `Plugins` were missing from the
 * MDC while a refusal was being audited. The MDC propagation is
 * coroutine-safe, which a bare MDC.put here would not be.
 *
 * Hand-rolled rather than Ktor's CallId plugin: ktor-server-call-id is
 * not on the classpath and build.gradle.kts is frozen; this covers the
 * same generate + header-passthrough contract.
 */
private val RequestIdKey = AttributeKey<String>("HoglakeRequestId")
private val ServerRequestIdKey = AttributeKey<String>("HoglakeServerRequestId")
private val PodUidKey = AttributeKey<String>("HoglakePodUid")

const val REQUEST_ID_HEADER = "X-Request-Id"

/**
 * Allowlist for caller-supplied ids: the value lands in structured audit
 * lines and response headers, so control characters, separators, and
 * anything else outside this tame set means we regenerate instead.
 */
private val REQUEST_ID_SHAPE = Regex("^[A-Za-z0-9._-]{1,128}$")

class RequestIdConfig {
    /** The pod's UID (`Config.podUid`), or null when the deployment does not say. */
    var podUid: String? = null
}

val RequestId =
    createApplicationPlugin("HoglakeRequestId", ::RequestIdConfig) {
        val podUid = pluginConfig.podUid
        on(CallSetup) { call ->
            val incoming =
                call.request.headers[REQUEST_ID_HEADER]
                    ?.takeIf { REQUEST_ID_SHAPE.matches(it) }
            val id = incoming ?: UUID.randomUUID().toString()
            call.attributes.put(RequestIdKey, id)
            call.attributes.put(ServerRequestIdKey, UUID.randomUUID().toString())
            podUid?.let { call.attributes.put(PodUidKey, it) }
            call.response.headers.append(REQUEST_ID_HEADER, id)
        }
    }

/** The call's caller-facing request id, once [RequestId] has run. */
val ApplicationCall.requestId: String?
    get() = attributes.getOrNull(RequestIdKey)

/** The id this server gave this one HTTP request, once [RequestId] has run. Never the caller's. */
val ApplicationCall.serverRequestId: String?
    get() = attributes.getOrNull(ServerRequestIdKey)

/** The UID of the pod serving this call, when the deployment supplies one. */
val ApplicationCall.podUid: String?
    get() = attributes.getOrNull(PodUidKey)
