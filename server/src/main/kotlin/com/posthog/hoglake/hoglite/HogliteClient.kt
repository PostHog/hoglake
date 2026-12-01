package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.StreamReadConstraints
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.posthog.hoglake.api.NamespaceDto
import com.posthog.hoglake.api.ScanFileDto
import com.posthog.hoglake.auth.Jwt
import com.posthog.hoglake.auth.JwtViolation
import com.posthog.hoglake.model.HoglakeException
import io.github.oshai.kotlinlogging.KotlinLogging
import java.net.ConnectException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpHeaders
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/** One statement of a hoglite transaction (`/v1/t/{tid}/tx`), or the single statement of a `/query`. */
data class HogliteStatement(
    val sql: String,
    val args: List<Any?> = emptyList(),
    /** RowsAffected must equal this, or the whole transaction rolls back (409, `guard_index`). */
    val expectAffected: Long? = null,
    /** First column of the first row must equal this, or the whole transaction rolls back. */
    val expectScalarInt: Long? = null,
)

/** One statement's result: column names, rows, and the affected-row count. */
class HogliteQueryResult(
    val cols: List<String>,
    val rows: List<List<Any?>>,
    val affected: Long,
) {
    /** The one row a scalar query returns, or null. */
    fun firstRow(): List<Any?>? = rows.firstOrNull()
}

/** Long coercion for hoglite's JSON numbers (Jackson hands back Int/Long/Double by size). */
fun Any?.asLong(): Long =
    when (this) {
        null -> throw IllegalStateException("expected a number, got null")
        is Number -> toLong()
        else -> throw IllegalStateException("expected a number, got $this")
    }

/** Nullable variant of [asLong]. */
fun Any?.asLongOrNull(): Long? = (this as? Number)?.toLong()

fun Any?.asString(): String = this?.toString() ?: throw IllegalStateException("expected a string, got null")

/**
 * A transaction guard failed: hoglite answered 409 `expect_failed`.
 * [statementIndex] is 0-based (hoglite's `guard_index` is 1-based; the
 * subtraction happens at the boundary). Deterministic — retrying the
 * same statements can only fail the same guard again.
 */
class HogliteGuardFailure(
    val statementIndex: Int,
    detail: String,
) : RuntimeException(detail)

/**
 * hoglite refused the call deterministically and it is NOT a guard:
 * a 422 `refused` (SQL error — constraint violation, malformed
 * statement — rolled back), a 404 (unknown tenant), or a 409 from
 * `/query` (whose error channel has no guard index). Never retried by
 * the client; the store maps it to the typed hoglake refusal it means.
 * A `/tx` answer that is not KNOWN to be non-durable is never this:
 * see [HoglakeException.CommitOutcomeUnknown].
 */
class HogliteRejected(
    val status: Int,
    val body: String,
    /**
     * hoglite's clock when it answered, from the response's `Date`, in epoch
     * seconds; set on a 401 only, null when the answer carried none. It is
     * the verifier's clock unless a peer relayed the 401 (#681).
     */
    val backendClockSeconds: Long? = null,
) : RuntimeException("hoglite $status: $body")

/*
 * A `/tx` whose outcome the client could not learn surfaces as
 * [HoglakeException.CommitOutcomeUnknown]: raised when the retry budget
 * (or an open breaker, or an interrupt) ends a transaction after at least
 * one attempt that may have applied — a 504 `outcome_unknown`, a
 * transport failure after the request may have been sent, a 503 not
 * labelled `not_applied` — or at once for a 422 not labelled `refused`
 * or any other unlabelled error status (an engine that predates the
 * labels answered 422 for durable-but-unreported commits too).
 */

/**
 * The hoglite side of the hoglake backend: tenant lifecycle plus the
 * two-statement verbs (`tx`, `query`), with the routing and retry
 * contract hoglite's ownership model demands.
 *
 * ## Routing
 *
 * Every tenant has exactly one owner pod at a time. Calls go to the
 * standard pool's service and hoglite's owner-proxy forwards them; a
 * 421 answer carries a hint — `class: "whale"` pins the tenant to the
 * whale pool's service, `owner: <pod>` pins it to the pod directly
 * (through [ownerUrlPattern], when configured). A pin is a CACHE, not a
 * fact: a transport error against an owner pin clears it so the next
 * attempt re-resolves through the proxy. A whale class pin wins over an
 * owner pin, because a promoted tenant's owner lives in the whale pool
 * and the old standard-pool name would misroute.
 *
 * ## Retry taxonomy
 *
 * Only four outcomes retry: 421 (re-route), 503 (`not_applied`: owner
 * lost mid-flight, lease not yet expired, a read cancelled by a
 * checkpoint), 504 (`outcome_unknown`: a commit applied on an owner that
 * then failed before durability was confirmed), and transport errors
 * (dead pod under a stale pin). Each retry of a `tx` carries the SAME caller-fixed
 * `txid` and payload fingerprint, so a retry of a commit hoglite
 * already durably applied is answered from its dedup table —
 * exactly-once is hoglite's, the client just has to not change the key.
 * Everything else — 409 guard, 422 `refused`, 404, 400 — is
 * deterministic and surfaces on first sight; spending retry budget on an
 * impossible request just delays the caller's refusal.
 *
 * A `tx` keeps three outcomes apart end to end: committed (200),
 * definitely not committed (409 guard, 422 `refused`, 404, or a budget
 * spent only on attempts that cannot have applied, which is
 * [HoglakeException.BackendUnavailable]), and unknown
 * ([HoglakeException.CommitOutcomeUnknown], also a BackendUnavailable
 * but typed, with its own API code, so a caller can tell). An attempt may have applied when it got a 504, a 503
 * not labelled `not_applied`, or a transport failure other than a refused
 * or timed-out connect; once one has, the call can only end committed or
 * unknown.
 *
 * A caller can bound every call it makes on its thread by its own
 * deadline as well ([withDeadline]): an attempt is capped at whichever
 * of the retry budget and that deadline ends first. An attempt that
 * deadline would leave under [MIN_RETRY_ATTEMPT_MS] is not sent, nor
 * paused for, so the call ends at the deadline, not a backoff after it;
 * a timeout it cut short does not feed the breaker. Under a deadline,
 * whichever of it and the budget ends first bounds the whole exchange,
 * body included: on JDK 25 the request timeout ends at the response
 * headers, so a body that stalls after them would hold the call past
 * both. A call the deadline refuses is refused before the
 * breaker admits it, so it never takes the half-open trial.
 *
 * ## Request authority
 *
 * A client bound to one request ([forRequest]) forwards the caller's
 * token on every call, and hoglite verifies it on every call, where
 * PostgreSQL checks it once when the request starts. Once a `tx` of the
 * request has applied (or may have), a later 401 cannot mean "nothing
 * ran": it surfaces as [HoglakeException.CommitOutcomeUnknown] naming
 * that `tx` (marked [HoglakeException.CommitOutcomeUnknown.applied] when
 * it answered 200, and always
 * [HoglakeException.CommitOutcomeUnknown.tokenLapsed]), never as the
 * refusal a caller re-mints its token and replays the whole request on.
 * A 401 that ends a `tx` whose own attempt was ambiguous names that `tx`
 * instead, unless an earlier `tx` is known to have applied, which it
 * names, with the ambiguous one in the detail; marked tokenLapsed
 * whenever an earlier `tx` applied or may have. Only 401: hoglite
 * answers it for every token it cannot verify, an expired one included,
 * and 403 only for a verified token whose authority never covers the
 * call (a tenant mismatch, a non-operator on an operator route), which a
 * retry cannot change, so a 403 stays a refusal. This is the fallback: a long-running
 * route refuses up front a token with too little lifetime left
 * (`CatalogStoreSelector.requireTokenLifetime`), before anything is sent.
 *
 * ## Circuit breaking
 *
 * One breaker per POOL (standard, whale) — the pools fail
 * independently. Only TRANSPORT failures count toward tripping: a 503
 * is hoglite's per-tenant owner-loss signal, and folding it into a
 * pool-wide breaker would let one tenant's failover fail every OTHER
 * tenant fast for the open window. Any HTTP answer (2xx, 4xx, 421,
 * 503) proves the pool is up and resets the count. An open breaker
 * fails fast with [HoglakeException.BackendUnavailable] until
 * [circuitOpenMs] has passed, then lets one trial through (half-open:
 * success closes, failure re-opens; a trial whose timeout a caller's
 * deadline cut short hands the trial back with no new open window). This is what converts a down pool
 * into instant typed 503s instead of timeout convoys — hoglake's
 * Postgres path fails fast through Hikari's 5 s connectionTimeout, and
 * this is the hoglite equivalent of that contract.
 */
class HogliteClient(
    private val standardUrl: String,
    private val whaleUrl: String = "",
    private val ownerUrlPattern: String = "",
    private val connectTimeoutMs: Long = 2_000,
    private val readTimeoutMs: Long = 5_000,
    private val commitTimeoutMs: Long = 10_000,
    private val retryBudgetMs: Long = 8_000,
    private val circuitFailureThreshold: Int = 10,
    private val circuitOpenMs: Long = 5_000,
    /** Test hook: the retry sleep. Production sleeps the thread. */
    private val sleeper: (Long) -> Unit = { Thread.sleep(it) },
    private val shared: HogliteClient? = null,
    private val bearerToken: String? = null,
) : AutoCloseable {
    init {
        require(connectTimeoutMs > 0) { "connectTimeoutMs=$connectTimeoutMs must be positive" }
        require(readTimeoutMs > 0) { "readTimeoutMs=$readTimeoutMs must be positive" }
        require(commitTimeoutMs > 0) { "commitTimeoutMs=$commitTimeoutMs must be positive" }
        require(retryBudgetMs > 0) { "retryBudgetMs=$retryBudgetMs must be positive" }
    }

    private val log = KotlinLogging.logger {}

    private val http: HttpClient =
        shared?.http ?: HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(connectTimeoutMs))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build()

    /**
     * Reads engine responses, whose single string can be one whole stored
     * payload read alone by a scan: Jackson's default 20M-char string cap
     * would fail a legal one of ~21 MiB as a 500. Bounded by hoglited's
     * response cap instead; API request parsing keeps its own constraints.
     */
    private val json: ObjectMapper =
        shared?.json ?: ObjectMapper(
            JsonFactory.builder()
                .streamReadConstraints(
                    StreamReadConstraints.builder().maxStringLength(MAX_RESPONSE_STRING_CHARS).build(),
                ).build(),
        ).registerKotlinModule()

    /** Which pool a URL belongs to; breakers and metrics key on it. */
    enum class Pool { STANDARD, WHALE }

    /** A per-tenant routing pin learned from a 421 hint. */
    private sealed class Route {
        /** The tenant is whale-class: its owner lives in the whale pool. */
        data object Whale : Route()

        /** The tenant's owner pod, addressed directly (standard pool only). */
        data class Owner(val url: String) : Route()
    }

    private val tenantRoutes: ConcurrentHashMap<String, Route> = shared?.tenantRoutes ?: ConcurrentHashMap()

    private val breakers: Map<Pool, CircuitBreaker> =
        shared?.breakers ?: mapOf(
            Pool.STANDARD to CircuitBreaker(circuitFailureThreshold, circuitOpenMs),
            Pool.WHALE to CircuitBreaker(circuitFailureThreshold, circuitOpenMs),
        )

    /** A `tx` of this request that applied ([certain]) or may have applied. */
    private class RequestTx(
        val txid: String,
        val certain: Boolean,
    )

    /**
     * The last `tx` of this request that applied, else the last that may
     * have applied, null until one has. Not tracked on the shared client, which serves
     * every request. See "Request authority" in the class KDoc.
     */
    private val appliedTx: AtomicReference<RequestTx?>? = if (shared != null) AtomicReference(null) else null

    /** Bind immutable request authority. Share transport, routing pins, and breakers. */
    internal fun forRequest(token: String?): HogliteClient =
        HogliteClient(
            standardUrl, whaleUrl, ownerUrlPattern, connectTimeoutMs, readTimeoutMs,
            commitTimeoutMs, retryBudgetMs, circuitFailureThreshold, circuitOpenMs,
            sleeper, shared = shared ?: this, bearerToken = token,
        )

    /**
     * Whether the forwarded token's `exp` has passed by this pod's clock, or
     * by more than [HOGLITE_CLOCK_SKEW_SECONDS] on [backendClockSeconds],
     * where hoglite's exp rule refuses it. False with no token or no
     * readable `exp`: hoglake verified the token it forwards, so neither is
     * an expiry a re-mint would fix.
     */
    internal fun bearerExpired(
        nowSeconds: Long = System.currentTimeMillis() / 1000,
        backendClockSeconds: Long? = null,
    ): Boolean {
        val token = bearerToken ?: return false
        val exp = runCatching { Jwt.seconds(Jwt.parse(token).claims, "exp") }.getOrNull() ?: return false
        return nowSeconds >= exp ||
            (backendClockSeconds != null && backendClockSeconds - HOGLITE_CLOCK_SKEW_SECONDS > exp)
    }

    /**
     * The later of the forwarded token's integer `iat` and `nbf`, when it is
     * more than [HOGLITE_CLOCK_SKEW_SECONDS] ahead of [clockSeconds]; null
     * otherwise. hoglake admits such a token within
     * `HOGLAKE_AUTH_CLOCK_SKEW_SECONDS`, hoglite within its fixed leeway, so
     * only a token past that leeway by hoglite's clock is one its clock rule
     * refuses. A token ahead by less was refused for another rule.
     */
    internal fun bearerIssuedAhead(clockSeconds: Long = System.currentTimeMillis() / 1000): Long? {
        val token = bearerToken ?: return null
        val claims = runCatching { Jwt.parse(token).claims }.getOrNull() ?: return null
        return listOf("iat", "nbf")
            .mapNotNull { name -> claims.get(name)?.takeIf { it.isIntegralNumber }?.asLong() }
            .maxOrNull()
            ?.takeIf { it - clockSeconds > HOGLITE_CLOCK_SKEW_SECONDS }
    }

    /**
     * What hoglite's 401 for the forwarded token means to the caller. It does
     * not say which rule failed: a token past its `exp` is renewed by a
     * re-mint; a token issued beyond hoglite's leeway ahead of hoglite's
     * clock is retried, unchanged, once that clock admits it; any other
     * broke a rule hoglake does not apply, which a re-mint with the same
     * claims cannot satisfy (#681).
     *
     * [backendClockSeconds] is hoglite's clock from the refusal's `Date`
     * ([backendClock]). It is the clock of the pod that answered, which is
     * not always the one that verified: a pod that relays the owner's 401
     * stamps its own `Date`. Each rule is judged on the clock that reads it
     * more strictly, so that neither pod's verdict is missed. `exp` has
     * passed on either clock; `iat` and `nbf` lead the earlier of the two,
     * since a trailing verifier is the one that refuses an early token.
     * Measured from this pod's clock alone, a hoglite clock trailing it by a
     * second turned the retry into a 403 (review of #724); from the `Date`
     * alone, so did an owner behind the pod that relayed its 401. A wait
     * the earlier clock overstates shrinks to 0 on the retries, and the
     * answer then falls through to 403.
     */
    internal fun authorityRefusal(
        backendClockSeconds: Long? = null,
        nowSeconds: Long = System.currentTimeMillis() / 1000,
    ): HoglakeException {
        if (bearerExpired(nowSeconds, backendClockSeconds)) {
            return HoglakeException.Unauthenticated(
                JwtViolation.EXPIRED,
                "backend refused request authority: expired",
            )
        }
        val clock = minOf(backendClockSeconds ?: nowSeconds, nowSeconds)
        val ahead = bearerIssuedAhead(clock)
        if (ahead != null) {
            // At least 1: bearerIssuedAhead answers only past hoglite's leeway.
            val wait = (ahead - HOGLITE_CLOCK_SKEW_SECONDS - clock).coerceAtMost(MAX_NOT_YET_VALID_RETRY_SECONDS)
            val whose = if (clock < nowSeconds) "hoglite's" else "hoglake's"
            return HoglakeException.BackendTokenNotYetValid(
                "hoglite refused a token issued ${ahead - clock}s ahead of $whose clock; " +
                    "retry the same token after ${wait}s (docs/auth.md, Backends that verify the token themselves)",
                retryAfterSeconds = wait,
            )
        }
        return HoglakeException.BackendRefusedAuthority(
            "hoglite refused a token hoglake accepted; a token with the same claims is refused again " +
                "(docs/auth.md, Backends that verify the token themselves)",
        )
    }

    // ---- public API -------------------------------------------------------

    /**
     * Read one namespace through the typed metadata protocol.
     * The caller supplies verified request authority and a trusted local placement.
     * This operation does not use SQL, routing pins, retries, or circuit breakers.
     */
    internal fun readScopedNamespace(
        tenant: String,
        catalog: String,
        namespace: String,
    ): NamespaceDto? {
        val token = bearerToken
        if (shared == null || token == null) throw HogliteScopedNamespaceRead.unavailable()
        return HogliteScopedNamespaceRead.read(
            http,
            standardUrl,
            token,
            tenant,
            catalog,
            namespace,
            readTimeoutMs,
        ) { backendClock -> authorityRefusal(backendClock) }
    }

    /**
     * Read one table through the typed metadata protocol.
     * This operation does not use SQL, routing pins, retries, or circuit breakers.
     */
    internal fun readScopedTable(
        tenant: String,
        catalog: String,
        namespace: String,
        table: String,
    ): ScopedReadOutcome<ScopedTableResult> {
        val token = bearerToken
        if (shared == null || token == null) throw HogliteScopedNamespaceRead.tableUnavailable()
        return HogliteScopedNamespaceRead.readTable(
            http,
            standardUrl,
            token,
            tenant,
            catalog,
            namespace,
            table,
            readTimeoutMs,
        ) { backendClock -> authorityRefusal(backendClock) }
    }

    /**
     * Read one pinned scan through the typed metadata protocol.
     * This operation does not use SQL, routing pins, retries, or circuit breakers.
     */
    internal fun readScopedScan(
        tenant: String,
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long,
        tableUuid: UUID,
    ): ScopedReadOutcome<List<ScanFileDto>> {
        val token = bearerToken
        if (shared == null || token == null) throw HogliteScopedNamespaceRead.scanUnavailable()
        return HogliteScopedNamespaceRead.readScan(
            http,
            standardUrl,
            token,
            tenant,
            catalog,
            namespace,
            table,
            snapshot,
            tableUuid,
            readTimeoutMs,
        ) { backendClock -> authorityRefusal(backendClock) }
    }

    /** Forward one typed local-only metadata list or mutation to the Hoglite owner with the caller's token. */
    internal fun forwardScopedMetadata(
        method: String,
        tenant: String,
        catalog: String,
        subpath: String,
        query: String?,
        requestBody: ByteArray?,
    ): ScopedForwardResult {
        val token = bearerToken
        if (shared == null || token == null) throw HogliteScopedNamespaceRead.metadataUnavailable()
        return HogliteScopedNamespaceRead.forwardMetadata(
            http,
            standardUrl,
            token,
            method,
            tenant,
            catalog,
            subpath,
            query,
            requestBody,
            readTimeoutMs,
        ) { backendClock -> authorityRefusal(backendClock) }
    }

    /**
     * Run [statements] as one hoglite transaction on [tenant], exactly
     * once under retries: [txid] is caller-fixed and [fingerprint]
     * identifies the logical payload, so a replay is answered from
     * hoglite's dedup table and a key reused for a DIFFERENT payload is
     * a 422 rather than a silent second apply.
     *
     * Throws [HogliteGuardFailure] / [HogliteRejected] for deterministic
     * refusals and [HoglakeException.BackendUnavailable] when the retry
     * budget is exhausted or the pool's breaker is open. A body over
     * [MAX_TX_BODY_BYTES] is never sent: it throws
     * [HoglakeException.Validation].
     */
    fun tx(
        tenant: String,
        txid: String,
        fingerprint: String?,
        statements: List<HogliteStatement>,
    ): List<HogliteQueryResult> {
        require(statements.isNotEmpty()) { "a hoglite transaction needs at least one statement" }
        val materialized = statements.map { it.toWire() }
        val statementCount = materialized.size
        val body =
            json.writeValueAsBytes(
                buildMap {
                    put("client", CLIENT_NAME)
                    put("txid", txid)
                    if (fingerprint != null) put("fp", fingerprint)
                    put("statements", materialized)
                },
            )
        checkTxBodySize(body)
        try {
            return applyTx(tenant, txid, body, statementCount).also { appliedTx?.set(RequestTx(txid, certain = true)) }
        } catch (e: HoglakeException.CommitOutcomeUnknown) {
            // Only this tx's own unknown outcome: a 401 naming an earlier tx
            // records nothing new. Never downgrades a tx known to have applied.
            if (e.txid == txid && !e.applied) {
                appliedTx?.updateAndGet { earlier ->
                    earlier?.takeIf { it.certain } ?: RequestTx(txid, certain = false)
                }
            }
            throw e
        }
    }

    private fun applyTx(
        tenant: String,
        txid: String,
        body: ByteArray,
        statementCount: Int,
    ): List<HogliteQueryResult> {
        return call(tenant, "/v1/t/${tenantSegment(tenant)}/tx", body, commitTimeoutMs, txid = txid) { status, bytes ->
            when {
                status == 200 ->
                    try {
                        parseWriteTxResults(bytes, statementCount)
                    } catch (e: Exception) {
                        throw HoglakeException.CommitOutcomeUnknown(
                            txid,
                            "invalid hoglite write response: ${e.message}",
                        )
                    }
                status == 409 -> throw guardFailure(bytes)
                // A query guard refusal (504 query_timeout, 413
                // result_too_large, 507 out_of_memory): the statement
                // rolled back and wrote no dedup receipt. Final.
                errorCode(bytes) in GUARD_REFUSAL_CODES -> throw HogliteRejected(status, String(bytes))
                // Never applied: the tenant does not exist, or the request
                // was malformed before anything ran.
                status in setOf(400, 401, 403, 404) -> throw HogliteRejected(status, String(bytes))
                // 422 is a refusal only when the engine labels it one.
                status == 422 ->
                    if (errorCode(bytes) == CODE_REFUSED) {
                        throw HogliteRejected(status, String(bytes))
                    } else {
                        throw HoglakeException.CommitOutcomeUnknown(txid, "unlabelled 422: ${String(bytes)}")
                    }
                // Anything else (a 500 or 502 from the engine or a proxy in
                // front of it) may have followed an apply.
                else -> throw HoglakeException.CommitOutcomeUnknown(txid, "hoglite answered $status: ${String(bytes)}")
            }
        }
    }

    /** A read-only single-statement query against [tenant]. Same routing and retry rules as [tx]. */
    fun query(
        tenant: String,
        sql: String,
        args: List<Any?> = emptyList(),
    ): HogliteQueryResult {
        val body = json.writeValueAsBytes(mapOf("sql" to sql, "args" to args))
        return call(tenant, "/v1/t/${tenantSegment(tenant)}/query", body, readTimeoutMs) { status, bytes ->
            when (status) {
                200 -> parseQueryResult(bytes)
                // /query's error channel is a bare 409 with no guard index:
                // a SQL error, not a conflict a caller can re-prepare for.
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    /**
     * Several reads of [tenant] as ONE read-only hoglite transaction: one
     * reader slot, one pinned snapshot and one durability park for all of
     * them, where the same reads as [query] calls take one of each apiece.
     * hoglite sends a `/tx` whose statements all start with SELECT down
     * its reader path, with no dedup receipt, so this is a read in every
     * respect but the endpoint:
     *
     *  - every statement must be a plain, unguarded SELECT. Anything else
     *    would fail the engine's read-only classifier and go down the
     *    serial write path with a dedup receipt, so it is refused here;
     *  - no attempt can apply anything, so the call never tracks "may have
     *    applied" and never ends [HoglakeException.CommitOutcomeUnknown]:
     *    retry exhaustion is a plain [HoglakeException.BackendUnavailable],
     *    as for [query];
     *  - a statement error is final, as on `/query`, which reports it as a
     *    409 `refused`; a read-only `/tx` reports it as a 422 `refused`.
     *    This reports the `/query` status, so a caller mapping
     *    [HogliteRejected] treats a failed batch exactly like the failed
     *    single read it replaces. Every other final answer (404, 400, a
     *    query guard refusal) passes through with its status, as [query]
     *    passes it.
     *
     * The txid is a fresh `read:` id (the endpoint requires one; the
     * engine records nothing for a read-only transaction) and stays fixed
     * across the call's retries. A body over [MAX_TX_BODY_BYTES] is never
     * sent, as for [tx].
     */
    fun readTx(
        tenant: String,
        statements: List<HogliteStatement>,
    ): List<HogliteQueryResult> {
        require(statements.isNotEmpty()) { "a hoglite read transaction needs at least one statement" }
        for (st in statements) {
            require(st.expectAffected == null && st.expectScalarInt == null) {
                "a hoglite read transaction carries no guards: ${st.sql}"
            }
            require(st.sql.trimStart().startsWith("SELECT ", ignoreCase = true)) {
                "a hoglite read transaction holds plain SELECTs only: ${st.sql}"
            }
        }
        val body =
            json.writeValueAsBytes(
                buildMap {
                    put("client", CLIENT_NAME)
                    put("txid", READ_TXID_PREFIX + UUID.randomUUID())
                    put("statements", statements.map { it.toWire() })
                },
            )
        checkTxBodySize(body)
        return call(tenant, "/v1/t/${tenantSegment(tenant)}/tx", body, readTimeoutMs) { status, bytes ->
            when {
                status == 200 ->
                    parseTxResults(bytes).also {
                        check(it.size == statements.size) {
                            "hoglite answered ${it.size} results for a ${statements.size}-statement read"
                        }
                    }
                status == 422 && errorCode(bytes) == CODE_REFUSED -> throw HogliteRejected(409, String(bytes))
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    /**
     * hoglited refuses a `/tx` body over [MAX_TX_BODY_BYTES] only after
     * reading that much of it. Never sent, it is a deterministic
     * [HoglakeException.Validation], not an outcome to retry (#684).
     */
    private fun checkTxBodySize(body: ByteArray) {
        if (body.size > MAX_TX_BODY_BYTES) {
            throw HoglakeException.Validation(
                "the hoglite transaction is ${body.size} bytes, over hoglited's $MAX_TX_BODY_BYTES-byte /tx limit",
            )
        }
    }

    /** One item of [queryBatch]: a read-only statement against its own tenant. */
    data class BatchRead(
        val tenant: String,
        val sql: String,
        val args: List<Any?> = emptyList(),
    )

    /**
     * One item's answer from [queryBatch]: [result] when the engine
     * answered 200, otherwise the [status] and [body] that `/query`
     * would have answered for that tenant alone.
     */
    class BatchAnswer(
        val status: Int,
        val body: String,
        val result: HogliteQueryResult?,
    )

    /**
     * Many single-statement reads, each against its own tenant, in ONE
     * request: hoglite's `POST /v1/query-batch`. The engine routes each
     * item as `/query` would (local, one sub-batch per owning peer, or a
     * local acquire), and answers every item in request order with the
     * status and body `/query` would have sent. One item's failure (a
     * 404 for a dropped tenant, a 503 for an owner mid-move) is that
     * item's answer, never the call's.
     *
     * Returns null when the engine does not serve the endpoint (a build
     * that predates it answers the route 404 or 405); the caller then
     * sends the reads one by one. That answer is remembered for
     * [BATCH_UNSUPPORTED_RECHECK_MS], so a cluster mid-upgrade is probed
     * again rather than written off.
     *
     * The request is a read, so it retries like [query] (421, 503, 504,
     * transport) and never ends [HoglakeException.CommitOutcomeUnknown].
     */
    fun queryBatch(reads: List<BatchRead>): List<BatchAnswer>? {
        require(reads.size <= MAX_BATCH_READS) { "at most $MAX_BATCH_READS reads per batch, got ${reads.size}" }
        if (reads.isEmpty()) return emptyList()
        if (System.nanoTime() < batchUnsupportedUntilNanos.get()) return null
        val body =
            json.writeValueAsBytes(
                mapOf("queries" to reads.map { mapOf("tenant" to it.tenant, "sql" to it.sql, "args" to it.args) }),
            )
        return call(BATCH_ROUTE_KEY, "/v1/query-batch", body, readTimeoutMs) { status, bytes ->
            when {
                status == 200 -> {
                    val decoded = json.readValue<Map<String, Any?>>(bytes)

                    @Suppress("UNCHECKED_CAST")
                    val results = decoded["results"] as? List<Map<String, Any?>>
                    check(results != null && results.size == reads.size) {
                        "hoglite answered ${results?.size} results for a ${reads.size}-read batch"
                    }
                    results.map { r ->
                        val itemStatus = (r["status"] as Number).toInt()
                        val itemBody = r["body"]

                        @Suppress("UNCHECKED_CAST")
                        val parsed = if (itemStatus == 200) (itemBody as Map<String, Any?>).toQueryResult() else null
                        BatchAnswer(itemStatus, json.writeValueAsString(itemBody), parsed)
                    }
                }
                // The route itself is unknown: an engine without the endpoint.
                // hoglite's own 4xx bodies are JSON with an `error`; Go's
                // mux answers an unknown route with plain text.
                (status == 404 || status == 405) && errorCode(bytes) == null &&
                    runCatching { json.readValue<Map<String, Any?>>(bytes)["error"] }.getOrNull() == null -> {
                    batchUnsupportedUntilNanos.set(System.nanoTime() + BATCH_UNSUPPORTED_RECHECK_MS * 1_000_000)
                    log.info { "hoglite does not serve /v1/query-batch; reading tenants one by one" }
                    null
                }
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    private val batchUnsupportedUntilNanos: AtomicLong =
        shared?.batchUnsupportedUntilNanos ?: AtomicLong(Long.MIN_VALUE)

    /**
     * Create [tenant], idempotently: 200 is "created" and a 409/422
     * from a racing or replayed create on an existing tenant is success
     * too — the tenant exists either way, which is all the caller
     * needs. Anything else is transient and retries within the budget.
     */
    fun createTenant(tenant: String) {
        call(tenant, "/v1/tenants/${tenantSegment(tenant)}", null, readTimeoutMs, method = "PUT") { status, bytes ->
            when (status) {
                200, 409, 422 -> Unit
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    /**
     * Delete [tenant]'s durable state. hoglite routes the delete to the
     * live owner exactly like `/tx` (proxied, or 421 with the owner
     * hint, which the call loop follows) and the deletion executes AT
     * the owner — fence first ([release]) so nothing re-materializes it.
     * A 404 is success: the tenant is gone either way. (An old engine
     * still answers 409 for a live remote owner; callers tolerate and
     * retry it as transitional during rolling upgrades.)
     */
    fun deleteTenant(tenant: String) {
        call(tenant, "/v1/tenants/${tenantSegment(tenant)}", null, readTimeoutMs, method = "DELETE") { status, bytes ->
            when (status) {
                200, 404 -> Unit
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    /** Release [tenant]'s ownership (optionally reclassing it, e.g. `whale`); 409 means not owned here. */
    fun release(
        tenant: String,
        newClass: String? = null,
    ) {
        val query = if (newClass != null) "?class=$newClass" else ""
        call(tenant, "/v1/t/${tenantSegment(tenant)}/release$query", null, readTimeoutMs) { status, bytes ->
            when (status) {
                200, 409 -> Unit
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    /**
     * `/v1/healthz` of the standard pool, one attempt, no retry, and
     * PAST the breaker: the probe's job is to observe the pool, and a
     * tripped breaker over a recovered pool must read healthy. Never
     * throws — the readiness contract (HealthProbe) is a Boolean.
     */
    fun reachable(): Boolean =
        runCatching {
            val resp = send(standardUrl, "/v1/healthz", null, connectTimeoutMs, "GET")
            resp.statusCode() == 200
        }.getOrElse {
            log.warn(it) { "hoglite health probe failed: the standard pool did not answer" }
            false
        }

    // ---- the call loop ------------------------------------------------------

    /**
     * One logical call, retried per the taxonomy in the class KDoc.
     * [parse] turns a final HTTP answer into the result or the
     * deterministic exception it carries; the loop owns everything
     * retryable.
     */
    private fun <T> call(
        tenant: String,
        path: String,
        body: ByteArray?,
        timeoutMs: Long,
        method: String = "POST",
        /** Set for a `tx`: its attempts can apply, so the call tracks whether one may have. */
        txid: String? = null,
        parse: (Int, ByteArray) -> T,
    ): T {
        val budgetEnd = System.nanoTime() + retryBudgetMs * 1_000_000
        val callerEnd = callerDeadline.get()
        val callerBinds = callerEnd != null && callerEnd - budgetEnd < 0
        val deadline = if (callerBinds) callerEnd!! else budgetEnd
        val bound = if (callerBinds) "before the caller's deadline" else "within the ${retryBudgetMs}ms retry budget"
        var lastFailure: Throwable? = null
        // True once an attempt of a tx may have applied. From then on the
        // call ends committed or unknown, never "not committed".
        var mayHaveApplied = false

        // What the attempts met, so an exhausted budget says WHICH failure
        // spent it: timeouts (a slow or stalled engine) read differently
        // from 421s (a routing problem) or 503s (owner churn).
        val outcomes = AttemptOutcomes()

        fun unavailable(detail: String): HoglakeException.BackendUnavailable =
            if (txid != null && mayHaveApplied) {
                HoglakeException.CommitOutcomeUnknown(txid, detail)
            } else {
                HoglakeException.BackendUnavailable(detail)
            }

        // The refusal once the retry budget or the caller's deadline leaves no attempt.
        fun exhausted(): HoglakeException.BackendUnavailable =
            unavailable(
                "hoglite ${routeFor(tenantRoutes[tenant]).first.name.lowercase()} pool did not answer " +
                    "$method $path $bound ${outcomes.summary(ownerUrlPattern.isNotBlank())} " +
                    "(last failure: ${lastFailure?.message})",
            )

        fun backoff() {
            // Under a caller's deadline, a pause that would leave no retry
            // before it or the budget, whichever ends first, is refused now,
            // not after the pause: else the call ends that pause past the deadline.
            val leftMs = (deadline - System.nanoTime()) / 1_000_000
            if (callerEnd != null && leftMs - RETRY_BACKOFF_MS < MIN_RETRY_ATTEMPT_MS) {
                throw exhausted()
            }
            try {
                sleeper(RETRY_BACKOFF_MS)
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                // No new attempt was sent: retain the outcome of the
                // attempts already made, including any earlier ambiguity.
                throw unavailable("interrupted during hoglite retry backoff")
            }
        }

        fun finalAnswer(
            status: Int,
            bytes: ByteArray,
        ): T {
            // A later refusal cannot disprove an earlier ambiguous apply.
            // Only a complete successful answer can settle this exact request.
            val earlier = appliedTx?.get()
            if (txid != null && mayHaveApplied && status != 200) {
                // A tx known to have applied outranks this one's unknown outcome.
                if (status == 401 && earlier?.certain == true) {
                    throw HoglakeException.CommitOutcomeUnknown(
                        earlier.txid,
                        "hoglite refused the request's token (401), as it does once the token expires, " +
                            "after an ambiguous attempt of backend transaction '$txid'",
                        applied = true,
                        tokenLapsed = true,
                    )
                }
                throw HoglakeException.CommitOutcomeUnknown(
                    txid,
                    "hoglite answered $status after an ambiguous attempt",
                    // A 401 after an earlier tx of the request still ends a request that partly ran.
                    tokenLapsed = status == 401 && earlier != null,
                )
            }
            // Nor can a token that lapsed mid-request disprove an earlier tx of it.
            if (earlier != null && status == 401) {
                throw HoglakeException.CommitOutcomeUnknown(
                    earlier.txid,
                    "hoglite refused the request's token (401), as it does once the token expires",
                    applied = earlier.certain,
                    tokenLapsed = true,
                )
            }
            return parse(status, bytes)
        }
        while (true) {
            // Never START an attempt that cannot fit the budget: cap
            // the attempt's timeout at what is left so the worst case is
            // the budget, not budget + one full timeout.
            // A RETRY squeezed into the budget's last few milliseconds
            // can only time out, and a tx attempt that timed out after
            // being sent is outcome-unknown: it would turn a clean "not
            // applied" exhaustion into a spurious unknown. A caller's
            // deadline can leave even a first attempt only those
            // milliseconds, so it gets the same floor. Checked before the
            // breaker: a refused call must not take its half-open trial.
            val remainingMs = (deadline - System.nanoTime()) / 1_000_000
            if (remainingMs <= 0 || ((lastFailure != null || callerBinds) && remainingMs < MIN_RETRY_ATTEMPT_MS)) {
                throw exhausted()
            }
            val pin = tenantRoutes[tenant]
            val (pool, base) = routeFor(pin)
            val breaker = breakers.getValue(pool)
            val admission = breaker.admit()
            if (admission == CircuitBreaker.Admission.Refused) {
                throw unavailable(
                    "hoglite ${pool.name.lowercase()} pool circuit is open " +
                        "(${breaker.consecutiveFailures} consecutive failures); refusing fast for " +
                        "${breaker.openMs}ms rather than queueing behind timeouts" +
                        (
                            lastFailure?.let {
                                "; this call, ${outcomes.summary(ownerUrlPattern.isNotBlank())} " +
                                    "(last failure: ${it.message})"
                            } ?: ""
                        ),
                )
            }
            // Under any caller deadline, the whole exchange ends by the deadline or the budget,
            // whichever binds: a body that stalls after its headers must not hold the call past
            // the deadline even when the budget, ending first, is the bound.
            val exchangeMs = remainingMs.takeIf { callerEnd != null }
            val resp =
                try {
                    send(base, path, body, minOf(timeoutMs, remainingMs), method, exchangeMs)
                } catch (e: InterruptedException) {
                    // Shutdown, not a backend failure: restore the flag and
                    // stop retrying.
                    Thread.currentThread().interrupt()
                    // the interrupted attempt may have been sent
                    if (txid != null) mayHaveApplied = true
                    throw unavailable(
                        "interrupted while calling hoglite (${pool.name.lowercase()} pool)",
                    )
                } catch (e: Exception) {
                    // Transport failure. A stale OWNER pin (dead pod, moved
                    // tenant) must not pin forever: clear it so the next
                    // attempt re-resolves through the service proxy. Only
                    // THIS outcome feeds the breaker — a 503 is per-tenant
                    // owner loss, not a pool outage.
                    if (pin is Route.Owner) tenantRoutes.remove(tenant, pin)
                    // A timeout the caller's deadline cut short says nothing about the pool,
                    // so a trial it ended is handed back rather than re-opening the circuit.
                    if (!(callerBinds && cutShort(e, remainingMs, timeoutMs))) {
                        breaker.onFailure()
                    } else if (admission is CircuitBreaker.Admission.Trial) {
                        breaker.release(admission)
                    }
                    // Only a connect that never completed proves the
                    // request was not sent; a timeout or reset after that
                    // can follow a commit.
                    if (txid != null && !neverSent(e)) mayHaveApplied = true
                    outcomes.transport(e, minOf(timeoutMs, remainingMs))
                    lastFailure = e
                    backoff()
                    continue
                }
            // Any HTTP answer at all proves the pool is up: the breaker
            // only tracks transport silence.
            breaker.onSuccess()
            when (resp.statusCode()) {
                200 -> {
                    return finalAnswer(200, resp.body())
                }
                503 -> {
                    // Owner lost mid-flight / transient infra: retryable.
                    // hoglite labels a 503 it KNOWS did not apply; any
                    // other 503 (an older engine, a proxy) might have.
                    if (txid != null && errorCode(resp.body()) != CODE_NOT_APPLIED) mayHaveApplied = true
                    outcomes.status(503, errorCode(resp.body()))
                    lastFailure = HogliteRejected(503, String(resp.body()))
                    backoff()
                }
                504 -> {
                    // A 504 the engine labels a query guard refusal
                    // (query_timeout) is deterministic and rolled back:
                    // final, not retried. Only the label tells it apart
                    // from outcome_unknown or a gateway timeout.
                    if (errorCode(resp.body()) in GUARD_REFUSAL_CODES) return finalAnswer(504, resp.body())
                    // outcome_unknown: applied on an owner that then failed
                    // before durability was confirmed (or a gateway timeout
                    // in front of the engine). The same txid makes the
                    // retry exactly-once: it finds the commit or applies it.
                    if (txid != null) mayHaveApplied = true
                    outcomes.status(504, errorCode(resp.body()))
                    lastFailure = HogliteRejected(504, String(resp.body()))
                    backoff()
                }
                421 -> {
                    // Misdirected: re-pin from the hint and retry. Class wins
                    // over owner — a whale's owner lives in the whale pool.
                    // The hint can name a class or owner that is itself
                    // about to move (lease wait-out), so this arm backs off
                    // like the others instead of spinning hot.
                    outcomes.misdirected(repin(tenant, resp.body()))
                    lastFailure = HogliteRejected(421, "owner handoff")
                    backoff()
                }
                else -> {
                    // Surface other statuses without another transport attempt.
                    // Operation-specific classification distinguishes request
                    // refusals, unknown read failures, and ambiguous writes.
                    if (resp.statusCode() != 401) return finalAnswer(resp.statusCode(), resp.body())
                    // A 401 carries hoglite's clock, which authorityRefusal reads (#681).
                    try {
                        return finalAnswer(401, resp.body())
                    } catch (e: HogliteRejected) {
                        throw if (e.status == 401) HogliteRejected(401, e.body, backendClock(resp.headers())) else e
                    }
                }
            }
        }
    }

    /** The pool and base URL one attempt uses, given the tenant's pin. */
    private fun routeFor(pin: Route?): Pair<Pool, String> =
        when (pin) {
            null -> Pool.STANDARD to standardUrl
            is Route.Whale -> Pool.WHALE to (whaleUrl.ifBlank { standardUrl })
            is Route.Owner -> Pool.STANDARD to pin.url
        }

    /** Apply a 421 hint to the tenant's pin; returns the owner the hint named, if any. */
    private fun repin(
        tenant: String,
        body: ByteArray,
    ): String? {
        val hint =
            runCatching { json.readValue<Map<String, Any?>>(body) }.getOrNull()
        val hintClass = hint?.get("class") as? String
        val rawOwner = hint?.get("owner")
        // Accept a DNS label and an optional per-boot nonce, never URL syntax.
        val owner =
            (rawOwner as? String)?.takeIf {
                it.matches(Regex("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\\.[a-zA-Z0-9_-]{1,128})?"))
            }?.substringBefore('.')
        if (rawOwner != null && owner == null) {
            if (hintClass == "whale") tenantRoutes[tenant] = Route.Whale else tenantRoutes.remove(tenant)
            return null
        }
        when {
            hintClass == "whale" -> tenantRoutes[tenant] = Route.Whale
            // Owner-direct routing needs the chart's headless-name pattern;
            // without it the service proxy is the route and no pin is kept.
            !owner.isNullOrBlank() && ownerUrlPattern.isNotBlank() -> {
                // Per-boot ids carry a ".nonce" suffix; the stable pod name
                // is what the headless service resolves.
                tenantRoutes[tenant] = Route.Owner(ownerUrlPattern.replace("{owner}", owner))
            }
            else -> tenantRoutes.remove(tenant)
        }
        return owner
    }

    /**
     * The tally of one call's failed attempts, for the exhaustion message:
     * `after 3 attempts: 2 timed out (attempt timeout up to 5000ms), 1
     * misdirected (421); last 421 named owner 'hl-1'`. The counts are what tell a routing problem (421s,
     * or timeouts at a pod that is not the owner) from a slow engine
     * (timeouts everywhere) from owner churn (503s).
     */
    private class AttemptOutcomes {
        private companion object {
            const val TIMED_OUT = "timed out"
        }

        private val counts = LinkedHashMap<String, Int>()
        private var attempts = 0
        private var owner: String? = null
        private var timeoutMs = 0L

        private fun count(label: String) {
            attempts++
            counts.merge(label, 1, Int::plus)
        }

        fun transport(
            e: Throwable,
            attemptTimeoutMs: Long,
        ) = count(
            when {
                generateSequence(e) { it.cause }.take(8).any { it is HttpConnectTimeoutException } ->
                    "connect timed out"
                generateSequence(e) { it.cause }.take(8).any { it is ConnectException } -> "connect refused"
                generateSequence(e) { it.cause }.take(8).any { it is java.net.http.HttpTimeoutException } -> {
                    timeoutMs = maxOf(timeoutMs, attemptTimeoutMs)
                    TIMED_OUT
                }
                else -> "transport error (${e.javaClass.simpleName})"
            },
        )

        fun status(
            status: Int,
            code: String?,
        ) = count(if (code != null) "$status $code" else "$status unlabelled")

        fun misdirected(hintedOwner: String?) {
            if (hintedOwner != null) owner = hintedOwner
            count("misdirected (421)")
        }

        fun summary(ownerRouting: Boolean): String {
            if (attempts == 0) return "before any attempt"
            val parts =
                counts.entries.joinToString(", ") { (label, n) ->
                    if (label == TIMED_OUT) "$n $label (attempt timeout up to ${timeoutMs}ms)" else "$n $label"
                }
            val hint =
                owner?.let {
                    if (ownerRouting) {
                        "; last 421 named owner '$it'"
                    } else {
                        "; last 421 named owner '$it', but owner-direct routing is not configured " +
                            "(ownerUrlPattern), so its retries went back to the service"
                    }
                } ?: ""
            return "after $attempts attempt${if (attempts == 1) "" else "s"}: $parts$hint"
        }
    }

    /**
     * One attempt. [timeoutMs] is the request timeout, which on JDK 25
     * ends at the response headers; [exchangeMs], when set, bounds the
     * whole exchange, body included, so a body that stalls after its
     * headers ends as an [java.net.http.HttpTimeoutException] by then.
     */
    private fun send(
        base: String,
        path: String,
        body: ByteArray?,
        timeoutMs: Long,
        method: String,
        exchangeMs: Long? = null,
    ): HttpResponse<ByteArray> {
        val builder =
            HttpRequest.newBuilder(URI.create(base.trimEnd('/') + path))
                .timeout(Duration.ofMillis(timeoutMs))
                .header("Content-Type", "application/json")
        bearerToken?.let { builder.header("Authorization", "Bearer $it") }
        when (method) {
            "GET" -> builder.GET()
            "DELETE" -> builder.DELETE()
            "PUT" ->
                builder.PUT(
                    body?.let(HttpRequest.BodyPublishers::ofByteArray) ?: HttpRequest.BodyPublishers.noBody(),
                )
            else ->
                builder.POST(
                    body?.let(HttpRequest.BodyPublishers::ofByteArray) ?: HttpRequest.BodyPublishers.noBody(),
                )
        }
        if (exchangeMs == null) return http.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray())
        val headers = java.util.concurrent.atomic.AtomicBoolean()
        val pending =
            http.sendAsync(builder.build()) { info ->
                headers.set(true)
                HttpResponse.BodyHandlers.ofByteArray().apply(info)
            }
        try {
            return pending.get(exchangeMs, TimeUnit.MILLISECONDS)
        } catch (e: TimeoutException) {
            pending.cancel(true)
            throw ExchangeTimeout("response not complete within ${exchangeMs}ms", headers.get()).apply {
                initCause(e)
            }
        } catch (e: InterruptedException) {
            pending.cancel(true)
            throw e
        } catch (e: ExecutionException) {
            // The transport failure itself, as the blocking send throws it.
            throw e.cause ?: e
        }
    }

    // ---- wire codecs --------------------------------------------------------

    /** A single UTF-8 path component, not a change to the engine's tenant grammar. */
    private fun tenantSegment(tenant: String): String =
        buildString {
            val hex = "0123456789ABCDEF"
            for (byte in tenant.toByteArray(Charsets.UTF_8)) {
                val value = byte.toInt() and 0xff
                if (value in 65..90 || value in 97..122 || value in 48..57 || value.toChar() in "-._~") {
                    append(value.toChar())
                } else {
                    append('%')
                    append(hex[value ushr 4])
                    append(hex[value and 15])
                }
            }
        }

    /** The engine's outcome label (`code`) on an error answer, or null. */
    private fun errorCode(bytes: ByteArray): String? =
        runCatching { json.readValue<Map<String, Any?>>(bytes)["code"] as? String }.getOrNull()

    /**
     * [send]'s whole-exchange bound firing, not a transport timer: [afterHeaders] when the response
     * headers had arrived, so only the body was late.
     */
    private class ExchangeTimeout(message: String, val afterHeaders: Boolean) :
        java.net.http.HttpTimeoutException(message)

    /**
     * True when [e] is a timeout that only fired because the attempt was
     * given [remainingMs] rather than its full [timeoutMs]: a connect
     * timeout when that was below the connect timeout, any other timeout
     * when it was below [timeoutMs]. The whole-exchange bound, which is
     * [remainingMs], cut short any body that arrived headers first: no
     * transport timer covers the body, so its lateness says nothing about the pool.
     */
    private fun cutShort(
        e: Throwable,
        remainingMs: Long,
        timeoutMs: Long,
    ): Boolean {
        val chain = generateSequence(e) { it.cause }.take(8).toList()
        return when {
            chain.any { it is ExchangeTimeout && it.afterHeaders } -> true
            chain.any { it is HttpConnectTimeoutException } -> remainingMs < minOf(timeoutMs, connectTimeoutMs)
            chain.any { it is java.net.http.HttpTimeoutException } -> remainingMs < timeoutMs
            else -> false
        }
    }

    /** True when [e] proves the request never left: the connection itself failed. */
    private fun neverSent(e: Throwable): Boolean =
        generateSequence(e) { it.cause }.take(8).any {
            it is ConnectException || it is HttpConnectTimeoutException
        }

    private fun HogliteStatement.toWire(): Map<String, Any?> =
        buildMap {
            put("sql", sql)
            put("args", args)
            if (expectAffected != null) put("expect_affected", expectAffected)
            if (expectScalarInt != null) put("expect_scalar_int", expectScalarInt)
        }

    /** Validate every write result before the store removes its outer fence result. */
    private fun parseWriteTxResults(
        bytes: ByteArray,
        statementCount: Int,
    ): List<HogliteQueryResult> {
        val decoded = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes)
        val results = decoded?.get("results")
        check(results != null && results.isArray && results.size() == statementCount) {
            "expected $statementCount statement results"
        }
        return results.map { result ->
            check(result.isObject && result.has("cols") && result.has("rows")) { "invalid statement result" }
            val cols = result.get("cols")
            val rows = result.get("rows")
            val affected = result.get("affected")
            check(cols.isNull || (cols.isArray && cols.all { it.isTextual })) { "invalid result columns" }
            check(rows.isNull || rows.isArray) { "invalid result rows" }
            check(affected != null && affected.isIntegralNumber && affected.canConvertToLong()) {
                "invalid affected count"
            }
            val names = if (cols.isNull) emptyList() else cols.map { it.textValue() }
            val values =
                if (rows.isNull) {
                    emptyList()
                } else {
                    rows.map { row ->
                        check(row.isArray && row.size() == names.size) { "invalid result row width" }
                        row.map { json.treeToValue(it, Any::class.java) }
                    }
                }
            HogliteQueryResult(names, values, affected.longValue())
        }
    }

    private fun parseTxResults(bytes: ByteArray): List<HogliteQueryResult> {
        val decoded = json.readValue<Map<String, Any?>>(bytes)

        @Suppress("UNCHECKED_CAST")
        val results = decoded["results"] as? List<Map<String, Any?>> ?: emptyList()
        return results.map { it.toQueryResult() }
    }

    private fun parseQueryResult(bytes: ByteArray): HogliteQueryResult =
        json.readValue<Map<String, Any?>>(bytes).toQueryResult()

    private fun Map<String, Any?>.toQueryResult(): HogliteQueryResult {
        @Suppress("UNCHECKED_CAST")
        return HogliteQueryResult(
            cols = (this["cols"] as? List<String>) ?: emptyList(),
            rows = (this["rows"] as? List<List<Any?>>) ?: emptyList(),
            affected = this["affected"].asLongOrNull() ?: 0,
        )
    }

    /**
     * The 409 a failed guard arrives as. hoglite's `guard_index` is
     * 1-based and wins when present; the message parse
     * ("expectation failed at statement N", 0-based) is the fallback
     * for older builds.
     */
    private fun guardFailure(bytes: ByteArray): HogliteGuardFailure {
        val body = String(bytes)
        val decoded = runCatching { json.readValue<Map<String, Any?>>(bytes) }.getOrNull()
        val error = decoded?.get("error") as? String ?: body
        val fromField = (decoded?.get("guard_index") as? Number)?.toInt()
        if (fromField != null && fromField > 0 && error.contains("expect_failed")) {
            return HogliteGuardFailure(fromField - 1, error)
        }
        val m = STMT_INDEX_REGEX.find(body)
        return HogliteGuardFailure(m?.groupValues?.get(1)?.toInt() ?: -1, error)
    }

    override fun close() {
        // java.net.http.HttpClient owns daemon-managed resources; nothing
        // to close explicitly on this JDK.
    }

    /** Per-pool circuit breaker; see the class KDoc for the contract. */
    internal class CircuitBreaker(
        private val threshold: Int,
        val openMs: Long,
    ) {
        private var failures = 0
        private var openSinceNanos = 0L

        val consecutiveFailures: Int get() = failures

        /** What [admit] let through: nothing, a call past a closed breaker, or the half-open trial. */
        sealed interface Admission {
            data object Refused : Admission

            data object Closed : Admission

            /** The half-open trial: the open window it [replaced] and the one it [started]. */
            class Trial(val replaced: Long, val started: Long) : Admission
        }

        /** Whether a call may proceed. A tripped breaker re-admits one trial after [openMs]. */
        @Synchronized
        fun admit(): Admission {
            if (threshold <= 0 || failures < threshold) return Admission.Closed
            if (openSinceNanos == 0L) openSinceNanos = System.nanoTime()
            if ((System.nanoTime() - openSinceNanos) / 1_000_000 < openMs) return Admission.Refused
            // Half-open: let ONE trial through. A failure re-opens with a
            // fresh clock; a success closes in onSuccess.
            val replaced = openSinceNanos
            openSinceNanos = System.nanoTime()
            return Admission.Trial(replaced, openSinceNanos)
        }

        /**
         * Hand back [trial], which ended saying nothing about the pool: the
         * next call is the trial, with no new open window. Only while the
         * window is still the one [trial] started, whatever other calls
         * ended meanwhile: a success since then closed the circuit, and a
         * later trial owns the window it started.
         */
        @Synchronized
        fun release(trial: Admission.Trial) {
            if (openSinceNanos == trial.started) openSinceNanos = trial.replaced
        }

        @Synchronized
        fun onSuccess() {
            failures = 0
            openSinceNanos = 0L
        }

        @Synchronized
        fun onFailure() {
            failures++
            if (failures < threshold) openSinceNanos = 0L
        }
    }

    companion object {
        /** The [withDeadline] in force on this thread, as a `System.nanoTime()` instant. */
        private val callerDeadline = ThreadLocal<Long?>()

        /**
         * Bound every call [block] makes on this thread, through any
         * client, by [deadlineNanos] (a `System.nanoTime()` instant) as
         * well as by the retry budget. A call past the deadline is refused
         * before it sends, like one past its budget. Nested scopes keep the
         * earlier deadline. A thread-local, so work [block] hands to
         * another thread is not bounded by it.
         */
        internal fun <T> withDeadline(
            deadlineNanos: Long,
            block: () -> T,
        ): T {
            val outer = callerDeadline.get()
            callerDeadline.set(if (outer != null && outer - deadlineNanos < 0) outer else deadlineNanos)
            try {
                return block()
            } finally {
                if (outer == null) callerDeadline.remove() else callerDeadline.set(outer)
            }
        }

        /**
         * How long past its `exp` hoglited still accepts a token: hoglite's
         * fixed leeway, not configurable here. See "Request authority".
         */
        const val TOKEN_LEEWAY_SECONDS = 60L

        fun fromConfig(backend: HogliteBackend): HogliteClient =
            HogliteClient(
                standardUrl = backend.url,
                whaleUrl = backend.whaleUrl,
                ownerUrlPattern = backend.ownerUrlPattern,
                connectTimeoutMs = backend.connectTimeoutMs,
                readTimeoutMs = backend.readTimeoutMs,
                commitTimeoutMs = backend.commitTimeoutMs,
                retryBudgetMs = backend.retryBudgetMs,
                circuitFailureThreshold = backend.circuitFailureThreshold,
                circuitOpenMs = backend.circuitOpenMs,
            )

        /** hoglite's label for a deterministic refusal (422). */
        const val CODE_REFUSED = "refused"

        /**
         * hoglite's labels for a query guard refusal: deterministic for
         * the same request and data, rolled back, no dedup receipt.
         */
        val GUARD_REFUSAL_CODES = setOf("query_timeout", "result_too_large", "out_of_memory")

        /** hoglite's label for a failure it knows did not apply (503). */
        const val CODE_NOT_APPLIED = "not_applied"

        /** hoglite's fixed leeway on `iat`, `nbf` and `exp`; not configurable there. */
        const val HOGLITE_CLOCK_SKEW_SECONDS = 60L

        /**
         * The most [authorityRefusal] asks a caller to wait for a token issued
         * ahead of the clock. A longer wait is asked again on the retry.
         */
        const val MAX_NOT_YET_VALID_RETRY_SECONDS = 300L

        /**
         * hoglite's clock from an answer's `Date`, in epoch seconds; null when
         * it carries none or one that does not parse. hoglited's Go server
         * stamps every answer with it, at whole-second resolution.
         */
        internal fun backendClock(headers: HttpHeaders): Long? =
            headers.firstValue("Date").orElse(null)?.let { date ->
                runCatching { ZonedDateTime.parse(date, DateTimeFormatter.RFC_1123_DATE_TIME).toEpochSecond() }
                    .getOrNull()
            }

        /** The `client` half of hoglite's (client, txid) dedup key. */
        const val CLIENT_NAME = "hoglake"

        /** The txid prefix of a [readTx]: the engine keeps no receipt for it. */
        const val READ_TXID_PREFIX = "read:"

        /** Pause between retryable attempts, including 421 re-routing. */
        const val RETRY_BACKOFF_MS = 200L

        /** The least budget a retry, or a first attempt under a caller's deadline, is started with. */
        const val MIN_RETRY_ATTEMPT_MS = 50L

        /** The engine's bound on one `/v1/query-batch` request. */
        const val MAX_BATCH_READS = 1000

        /**
         * The longest string an engine response may carry: hoglited's 64 MiB
         * response cap, which no string of one response can exceed in chars.
         */
        const val MAX_RESPONSE_STRING_CHARS = 64 * 1024 * 1024

        /** hoglited's bound on one `/tx` request body (`handleTx`'s MaxBytesReader). */
        const val MAX_TX_BODY_BYTES = 64 shl 20

        /** How long an engine that lacks `/v1/query-batch` is believed before it is asked again. */
        const val BATCH_UNSUPPORTED_RECHECK_MS = 60_000L

        /**
         * The routing key of a batch: no tenant pin applies to a request
         * that names many tenants, so it always goes to the standard pool.
         * Not a valid tenant id, so it can never collide with one.
         */
        private const val BATCH_ROUTE_KEY = "\u0000batch"

        private val STMT_INDEX_REGEX = Regex("expectation failed at statement (\\d+)")
    }
}
