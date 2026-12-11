package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.StreamReadConstraints
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.posthog.hoglake.RequestAdmission
import com.posthog.hoglake.api.NamespaceDto
import com.posthog.hoglake.api.ScanFileDto
import com.posthog.hoglake.auth.Jwt
import com.posthog.hoglake.auth.JwtViolation
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Metrics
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
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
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

/**
 * One statement's result: column names, rows, and the affected-row count,
 * plus [dataPath], the tenant's trusted `data_path` as hoglite served it
 * beside this answer (`X-Hoglite-Data-Path`, or a `/query-batch` item's
 * `data_path`): the operator-set copy in the tenant manifest, which only
 * hoglite writes. Null when the tenant's manifest has none (a tenant
 * created before the field existed). It rides on the result rather than
 * in a per-tenant cache so a row and the prefix it is judged against
 * come from the same answer.
 */
class HogliteQueryResult(
    val cols: List<String>,
    val rows: List<List<Any?>>,
    val affected: Long,
    val dataPath: String? = null,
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

/**
 * A [HogliteClient.deleteTenant] that ended in [failure] after an attempt
 * that may have deleted the tenant: a timeout or transport failure after
 * the request was sent, a 504, a 503 not labelled `not_applied`, or a
 * 500 or 502 (an engine or proxy failure that may follow the delete, as
 * on `/tx`). The client retries the DELETE after any of these but a 500
 * or 502, which end the call at once, and a retry after one that applied
 * answers 404 (success); any other ending, a 401 or 403 included, cannot tell
 * whether the tenant is gone, so the caller must not read it as "nothing
 * was deleted". [failure] is what the call would have thrown.
 */
class HogliteDeleteOutcomeUnknown(
    val tenant: String,
    val failure: RuntimeException,
) : RuntimeException(
        "delete of hoglite tenant '$tenant' may have applied before the call failed: ${failure.message}",
        failure,
    )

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
 * of the retry budget (itself capped by the request's admission bound,
 * "Bulkhead") and that deadline ends first. An attempt that
 * deadline would leave under [MIN_RETRY_ATTEMPT_MS] is not sent, nor
 * paused for, so the call ends at the deadline, not a backoff after it;
 * an attempt it cut short is cut short as the admission cap's are
 * ("Circuit breaking"). Under a deadline,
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
 * independently. Only TRANSPORT failures AGAINST THE POOL'S SERVICE
 * count toward tripping: a 503 is hoglite's per-tenant owner-loss
 * signal, and folding it into a pool-wide breaker would let one
 * tenant's failover fail every OTHER tenant fast for the open window.
 * A transport failure against an OWNER pin is the same per-tenant
 * signal in another form (one dead pod, or a tenant that moved while
 * the pin said otherwise), so it clears the pin and is retried through
 * the service, and only the service's own silence feeds the breaker
 * (#679) — before that, one dead pod under enough stale pins opened
 * the standard breaker and failed every tenant for [circuitOpenMs].
 * Any HTTP answer from the service (2xx, 4xx, 421, 503) proves the pool
 * is up and resets the count; an owner's answer, like its silence, says
 * nothing to the breaker. An open breaker fails fast with
 * [HoglakeException.BackendUnavailable] until [circuitOpenMs] has
 * passed, then lets one trial through (half-open: success closes,
 * failure re-opens). An owner-pinned attempt is not that trial — its
 * failure cannot re-open the breaker nor its answer close it, so it
 * must not spend the trial the service's own attempt needs. Were an
 * owner's answer to reset the count, live owners of pinned tenants
 * would keep a dead service's breaker from ever tripping, and the
 * unpinned tenants would pay a full timeout per attempt. Nor does a
 * service attempt CUT SHORT by its request's budget cap ("Bulkhead",
 * below: a late request's attempt can get the 1 s floor) or by its
 * caller's deadline ([withDeadline]) count when it times out: that
 * timeout says the request ran out, not that the pool did, and a burst
 * of late requests would otherwise open the breaker over a service that
 * answers every fresh request in 2 s. A connect timeout counts unless
 * the cut reached the connect timeout too, and a body the whole-exchange
 * bound ended after its headers never counts: no transport timer covers
 * the body. A cut-short attempt is not the half-open trial either — it
 * is refused while the breaker is open, so the trial goes to an attempt
 * with the normal timeout. Its other transport failures (a refused
 * connect) count as any service attempt's do. This is what
 * converts a down pool into instant typed 503s instead of timeout
 * convoys — hoglake's Postgres path fails fast through Hikari's 5 s
 * connectionTimeout, and this is the hoglite equivalent of that
 * contract.
 *
 * ## Bulkhead
 *
 * Every route handler runs on one bounded dispatcher
 * (`api/BlockingDispatch.kt`, `HOGLAKE_REQUEST_THREADS` wide, sized to
 * the PostgreSQL pool), and a call here can hold its thread for the
 * whole [retryBudgetMs] while an operation makes several. Nothing in
 * the dispatcher knows which backend a request is for, so without a
 * bound here one stalled tenant, or an owner failover across many,
 * takes every thread and the PostgreSQL catalogs — whose database is
 * fine — stop being served (#679). [maxConcurrentCalls] is that bound:
 * a semaphore, shared by every per-request clone of this client, on
 * the REQUEST THREADS a backend may hold at once.
 *
 * The permit is PER REQUEST, not per call. A request takes one on its
 * first gated call and every further call it makes while holding it —
 * on its own thread, or on a fan-out worker [RequestAdmission.carrying]
 * its admission — runs under the same permit; the holder releases it
 * when what it was taken for ends. `HogliteCatalogStore` takes it for a
 * whole operation ([underRequestPermit] around `catalogOperation` and
 * the list), so a multi-step operation is refused before its first
 * step or not at all: a `createCatalog` that has committed its boot
 * transaction is never refused the `getCatalog` after it, and a drop
 * that has fenced is never refused its release (#683 is a transport
 * failure's to cause, not the bulkhead's). A call made outside any
 * operation takes and releases its own.
 *
 * Three things follow from "it bounds threads":
 *
 *  - it gates only work done under a dispatched request (an ambient
 *    [RequestAdmission]). A background loop, and a background sweep's
 *    compaction workers, hold no request thread, so there is nothing
 *    for it to protect, and refusing their calls would fail an
 *    iteration for nobody's benefit. A fan-out the request thread
 *    blocks on IS the request's work — the hoglite list reads its
 *    chunks and retries on a worker pool, and a manual sweep rewrites
 *    and publishes its groups on the executor's, while the request
 *    thread waits — so the admission is carried onto those workers,
 *    and they run under the request's permit and budget rather than as
 *    background;
 *  - a request that finds the backend full waits at most
 *    [BULKHEAD_WAIT_MS] — long enough that a burst of fast operations
 *    one over the cap is served rather than refused — and is then
 *    refused with a typed [HoglakeException.BackendUnavailable] (503,
 *    Retry-After), counted as `hoglake_hoglite_bulkhead_refusals_total`.
 *    No attempt was sent, so a refused `tx` is never outcome-unknown.
 *    A waiter holds a request thread too, and the dispatcher is FIFO
 *    and backend-blind: were every arrival let wait, each refusal would
 *    cost a thread 200 ms, and hoglite traffic above (threads left ÷
 *    0.2 s) during a stall would fill the dispatcher's queue and shed
 *    the PostgreSQL requests behind it. So at most
 *    [BULKHEAD_MAX_WAITERS] wait; one that arrives to find the backend
 *    full AND that many already waiting is refused at once. A backend
 *    holds at most [maxConcurrentCalls] + [BULKHEAD_MAX_WAITERS]
 *    request threads, whatever its arrival rate;
 *  - the permit is held for the operation's whole duration, retry
 *    loops and backoffs included, because that is how long the thread
 *    is held.
 *
 * Every path to the engine on a request's behalf goes through the gate:
 * [call] (and so `tx`, `query`, `queryBatch` and the tenant lifecycle),
 * the typed scoped reads ([readScopedNamespace], [readScopedTable],
 * [readScopedScan]) and the local-only metadata forwards
 * ([forwardScopedMetadata]), through [scopedRead]. [reachable] does
 * not; it is the readiness probe's, which bypasses the dispatcher.
 *
 * The budget a request's call runs under is also capped at what the
 * request has left of its admission bound
 * ([RequestAdmission.remainingBudgetMs]: `HOGLAKE_COMMIT_LOCK_TIMEOUT_MS`
 * less the QUEUE WAIT, frozen at admission and floored as the lock
 * bound is). The dispatcher sheds a request that queued PAST the bound;
 * one that queued for most of it used to arrive here and spend the
 * full retry budget on top, holding a thread for a caller that had
 * gone. It is not a bound on the request's total time — the handler's
 * own elapsed time is deliberately not charged, for the reason
 * [RequestAdmission.remainingBudgetMs] gives — so an operation of
 * several calls can still spend several retry budgets. The bulkhead is
 * what bounds the threads it holds while doing so. A write `tx` (one
 * with a txid) is not capped: it runs on the full [retryBudgetMs], as
 * before #679. Its attempt cut short after it was sent is
 * outcome-unknown, and refusing it before sending instead would refuse
 * every write the cap engages for (an uncapped attempt already gets no
 * more than the retry budget, below [commitTimeoutMs] at the
 * defaults), where PostgreSQL still tries the same late commit with a
 * shortened lock wait and never cuts the commit itself. The permit
 * still bounds the threads write calls hold, and [retryBudgetMs] how
 * long each holds one. The tenant lifecycle mutations a drop makes
 * after its fence has committed ([release], [deleteTenant]) are not
 * capped either: they carry no txid, but they are not reads, and one
 * cut to the 1 s floor would leave the catalog fenced against writes
 * until a retry of the drop got through, where the full budget would
 * have finished the cleanup. [createTenant] stays capped: it runs
 * before anything of the create has committed, and is idempotent. A
 * forwarded local-only metadata mutation ([forwardScopedMetadata]: a
 * namespace or table create, a table commit, a delete) is not capped
 * for the write `tx`'s reason; its list (GET) is.
 *
 * ## The trusted data_path
 *
 * [createTenant] sends the catalog's `data_path` in the PUT body, and
 * hoglite stores it in the tenant MANIFEST, which only hoglite writes
 * and only an operator can create; it is immutable after creation (a
 * create naming a different one is a 409 `data_path_mismatch`). Every
 * tenant-scoped answer then repeats it in [DATA_PATH_HEADER], served
 * from the owner's in-memory copy, and every [HogliteQueryResult] this
 * client builds carries it as [HogliteQueryResult.dataPath]. That value,
 * never the tenant's own `meta.data_path` row, is what hoglake's S3-acting
 * paths trust (#668): the row is writable by any tenant writer with raw
 * SQL; the manifest is not. An absent header is a tenant whose manifest
 * has no data_path (created before the field existed), never an empty
 * one.
 *
 * WHAT "KNOWN TO HAVE ONE" MEANS. The legacy reading of an absent header
 * is decided per TENANT, not per answer: this client remembers, per
 * tenant, the data_path the engine last served ([knownDataPaths], shared
 * across the per-request clients like the route pins), and a 200 for a
 * tenant that served one before and lacks the header now is an anomaly
 * (a proxy or engine defect), refused rather than read as "the tenant
 * has none" — [HoglakeException.BackendUnavailable] on a read, which
 * the next answer settles, and [HoglakeException.CommitOutcomeUnknown]
 * on a write `tx`, which applied. Two differing header values on one
 * answer are the same anomaly. The memory is a hint about the engine's
 * CONSISTENCY, never a source of the value: a header carrying a
 * different data_path replaces it (the catalog was dropped and created
 * again under another prefix), and a tenant that answers 404 or that
 * this client deletes is forgotten. A process that has not yet seen a
 * tenant's header still reads the first absent one as legacy: there is
 * no cheaper oracle (`/status` carries the manifest, but only for an
 * operator), and the legacy reading is fail-closed for storage anyway
 * (every S3-acting path refuses it).
 */
class HogliteClient(
    private val standardUrl: String,
    private val whaleUrl: String = "",
    private val ownerUrlPattern: String = "",
    private val whaleOwnerUrlPattern: String = "",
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
    /** The bulkhead's width (class KDoc); `0` is no bulkhead, for a client built outside `Config`. */
    private val maxConcurrentCalls: Int = 0,
) : AutoCloseable {
    init {
        require(connectTimeoutMs > 0) { "connectTimeoutMs=$connectTimeoutMs must be positive" }
        require(readTimeoutMs > 0) { "readTimeoutMs=$readTimeoutMs must be positive" }
        require(commitTimeoutMs > 0) { "commitTimeoutMs=$commitTimeoutMs must be positive" }
        require(retryBudgetMs > 0) { "retryBudgetMs=$retryBudgetMs must be positive" }
        require(maxConcurrentCalls >= 0) { "maxConcurrentCalls=$maxConcurrentCalls must not be negative" }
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

        /** The tenant's owner pod, addressed directly in its pool. */
        data class Owner(val url: String, val pool: Pool = Pool.STANDARD) : Route()
    }

    private val tenantRoutes: ConcurrentHashMap<String, Route> = shared?.tenantRoutes ?: ConcurrentHashMap()

    /**
     * The data_path the engine last served per tenant (class KDoc, "what
     * known means"): one entry per tenant this process has talked to,
     * the same population as [tenantRoutes].
     */
    private val knownDataPaths: ConcurrentHashMap<String, String> =
        shared?.knownDataPaths ?: ConcurrentHashMap()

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

    /**
     * The bulkhead (class KDoc): one per backend, so every per-request
     * clone shares its root's. Fair, so a waiter that arrived first is
     * served first — the dispatcher's own queue is FIFO and this is its
     * continuation. Null when [maxConcurrentCalls] is 0.
     */
    private val bulkhead: Semaphore? =
        shared?.bulkhead ?: maxConcurrentCalls.takeIf { it > 0 }?.let { Semaphore(it, true) }

    /**
     * The requests holding a permit right now, shared with [bulkhead]:
     * what makes the permit per request (class KDoc). A gated call whose
     * admission is already here runs under the permit that admission
     * holds, instead of waiting for a second one it could never get
     * from itself — the fan-out's workers, and every call of an
     * operation after its first.
     */
    private val holders: MutableSet<RequestAdmission> = shared?.holders ?: ConcurrentHashMap.newKeySet()

    /**
     * Requests waiting for a [bulkhead] permit right now, shared with it:
     * exact, unlike `Semaphore.getQueueLength`, because it is what
     * bounds the waiters at [BULKHEAD_MAX_WAITERS] (class KDoc).
     */
    private val waiting: AtomicInteger = shared?.waiting ?: AtomicInteger()

    /** Permits in use: request threads this backend holds right now. For tests and gauges. */
    internal val callsInFlight: Int get() = bulkhead?.let { maxConcurrentCalls - it.availablePermits() } ?: 0

    /** Requests waiting for a permit right now. For tests. */
    internal val permitWaiters: Int get() = waiting.get()

    /** Threads queued inside the [bulkhead] itself, past [permitWaiters]' count. For tests. */
    internal val permitQueueLength: Int get() = bulkhead?.queueLength ?: 0

    /** Bind immutable request authority. Share transport, routing pins, breakers and the bulkhead. */
    internal fun forRequest(token: String?): HogliteClient =
        HogliteClient(
            standardUrl, whaleUrl, ownerUrlPattern, whaleOwnerUrlPattern, connectTimeoutMs, readTimeoutMs,
            commitTimeoutMs, retryBudgetMs, circuitFailureThreshold, circuitOpenMs,
            sleeper, shared = shared ?: this, bearerToken = token, maxConcurrentCalls = maxConcurrentCalls,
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
     * Uses the per-tenant owner pin and re-routes on 421 hints inside [scopedRead].
     */
    internal fun readScopedNamespace(
        tenant: String,
        catalog: String,
        namespace: String,
    ): NamespaceDto? {
        val token = bearerToken
        if (shared == null || token == null) throw HogliteScopedNamespaceRead.unavailable()
        return scopedRouted(
            tenant = tenant,
            what = "GET scoped namespace read",
            capped = true,
            retryOnStalePin = true,
            onUnavailable = HogliteScopedNamespaceRead::unavailable,
        ) { baseUrl, budgetMs ->
            HogliteScopedNamespaceRead.read(
                http,
                baseUrl,
                token,
                tenant,
                catalog,
                namespace,
                budgetMs,
            ) { backendClock -> authorityRefusal(backendClock) }
        }
    }

    /**
     * Execute one typed scoped metadata call under [scopedRead], honoring
     * [tenantRoutes] pins and bounded 421 owner re-routing.
     *
     * A 421 answer proves the non-owner replica never applied the request,
     * so re-routing is safe for both reads and mutations. A failure on a
     * pinned [Route.Owner] clears the stale pin; only safe reads
     * ([retryOnStalePin]) retry once through [standardUrl].
     */
    private inline fun <T> scopedRouted(
        tenant: String,
        what: String,
        capped: Boolean,
        retryOnStalePin: Boolean,
        noinline onUnavailable: () -> HoglakeException.BackendUnavailable,
        block: (baseUrl: String, timeoutMs: Long) -> T,
    ): T =
        scopedRead(what, capped = capped) { budgetMs ->
            // Enforce the single 5s scoped ceiling once across all re-routes and retries.
            val totalBudgetMs = minOf(HogliteScopedNamespaceRead.BUDGET_MS, budgetMs)
            val deadline = System.nanoTime() + totalBudgetMs * 1_000_000
            var reroutes = 0
            var retriedStalePin = false
            while (true) {
                if (Thread.currentThread().isInterrupted) throw onUnavailable()
                val pin = tenantRoutes[tenant]
                val (_, baseUrl) = routeFor(pin)
                val remainingMs = (deadline - System.nanoTime()) / 1_000_000
                if (remainingMs <= 0) throw onUnavailable()
                try {
                    return@scopedRead block(baseUrl, remainingMs)
                } catch (e: HogliteScopedNamespaceRead.Misdirected) {
                    repin(tenant, e.body)
                    val (_, nextUrl) = routeFor(tenantRoutes[tenant])
                    if (reroutes >= MAX_SCOPED_REROUTES || nextUrl == baseUrl) {
                        throw onUnavailable()
                    }
                    reroutes++
                } catch (e: HoglakeException.BackendUnavailable) {
                    if (Thread.currentThread().isInterrupted) throw e
                    if (pin is Route.Owner) {
                        clearStaleOwnerPin(tenant, pin)
                        if (retryOnStalePin && !retriedStalePin) {
                            retriedStalePin = true
                            continue
                        }
                    }
                    throw e
                }
            }
            @Suppress("UNREACHABLE_CODE")
            throw onUnavailable()
        }

    private fun clearStaleOwnerPin(
        tenant: String,
        pin: Route.Owner,
    ) {
        if (pin.pool == Pool.WHALE) {
            tenantRoutes.replace(tenant, pin, Route.Whale)
        } else {
            tenantRoutes.remove(tenant, pin)
        }
    }

    /**
     * Run one typed scoped read, [read] given its timeout: under a
     * dispatched request it takes a bulkhead permit and its timeout is
     * [readTimeoutMs] capped at the request's remaining budget, like
     * every [call] (class KDoc, "Bulkhead"), less the permit wait, as a
     * call's attempts are. The scoped table and scan
     * handlers call these on the request dispatcher with no
     * `NamespaceGate` lookup before them, so this is the only bound on
     * the threads they hold. The refusal names [what], never the target.
     * A local-only metadata mutation forwarded through here is not
     * [capped]: it takes the permit, but keeps the full [readTimeoutMs]
     * less the permit wait, since one cut short after it was sent is
     * outcome-unknown, as a write `tx`'s attempt is (class KDoc).
     */
    private inline fun <T> scopedRead(
        what: String,
        capped: Boolean = true,
        read: (Long) -> T,
    ): T {
        val admission = RequestAdmission.current()
        val budgetMs =
            admission?.remainingBudgetMs()?.takeIf { capped }?.let { minOf(readTimeoutMs, it) } ?: readTimeoutMs
        val deadline = System.nanoTime() + budgetMs * 1_000_000
        val held = takeRequestPermit(admission, deadline, what)
        try {
            return read(maxOf(1L, (deadline - System.nanoTime()) / 1_000_000))
        } finally {
            if (held) releaseRequestPermit(admission)
        }
    }

    /**
     * Run [block] holding one bulkhead permit for the current request,
     * when there is one: the store's operation-level hold (class KDoc).
     * Every gated call inside runs under it, on this thread or on a
     * worker carrying the request's admission, and none is refused once
     * the operation has started. Refused before [block] runs when no
     * permit frees within [BULKHEAD_WAIT_MS]. Outside a dispatched
     * request, or with no bulkhead, it is [block].
     */
    internal inline fun <T> underRequestPermit(
        what: String,
        block: () -> T,
    ): T {
        val admission = RequestAdmission.current()
        val held = takeRequestPermit(admission, operationDeadline(admission), what)
        try {
            return block()
        } finally {
            if (held) releaseRequestPermit(admission)
        }
    }

    /** How long an operation's permit wait may run: the request's capped budget, as [call] computes it. */
    @PublishedApi
    internal fun operationDeadline(admission: RequestAdmission?): Long {
        val budgetMs = admission?.remainingBudgetMs()?.let { minOf(retryBudgetMs, it) } ?: retryBudgetMs
        return System.nanoTime() + budgetMs * 1_000_000
    }

    /**
     * Read one table through the typed metadata protocol.
     * Uses the per-tenant owner pin and re-routes on 421 hints inside [scopedRead].
     */
    internal fun readScopedTable(
        tenant: String,
        catalog: String,
        namespace: String,
        table: String,
        includeTotals: Boolean = false,
    ): ScopedReadOutcome<ScopedTableResult> {
        val token = bearerToken
        if (shared == null || token == null) throw HogliteScopedNamespaceRead.tableUnavailable()
        return scopedRouted(
            tenant = tenant,
            what = "GET scoped table read",
            capped = true,
            retryOnStalePin = true,
            onUnavailable = HogliteScopedNamespaceRead::tableUnavailable,
        ) { baseUrl, budgetMs ->
            HogliteScopedNamespaceRead.readTable(
                http,
                baseUrl,
                token,
                tenant,
                catalog,
                namespace,
                table,
                budgetMs,
                includeTotals,
            ) { backendClock -> authorityRefusal(backendClock) }
        }
    }

    /**
     * Read one pinned scan through the typed metadata protocol.
     * Uses the per-tenant owner pin and re-routes on 421 hints inside [scopedRead].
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
        return scopedRouted(
            tenant = tenant,
            what = "GET scoped scan read",
            capped = true,
            retryOnStalePin = true,
            onUnavailable = HogliteScopedNamespaceRead::scanUnavailable,
        ) { baseUrl, budgetMs ->
            HogliteScopedNamespaceRead.readScan(
                http,
                baseUrl,
                token,
                tenant,
                catalog,
                namespace,
                table,
                snapshot,
                tableUuid,
                budgetMs,
            ) { backendClock -> authorityRefusal(backendClock) }
        }
    }

    /**
     * Forward one typed local-only metadata list or mutation to the Hoglite owner with the caller's token.
     * It holds the request thread, so it runs under [scopedRead]: a list (GET) capped like the reads,
     * a create, commit or delete under the permit but not the cap. Uses per-tenant owner pins and
     * re-routes on 421 hints.
     */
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
        return scopedRouted(
            tenant = tenant,
            what = "$method scoped metadata forward",
            capped = method == "GET",
            retryOnStalePin = method == "GET",
            onUnavailable = HogliteScopedNamespaceRead::metadataUnavailable,
        ) { baseUrl, budgetMs ->
            HogliteScopedNamespaceRead.forwardMetadata(
                http,
                baseUrl,
                token,
                method,
                tenant,
                catalog,
                subpath,
                query,
                requestBody,
                budgetMs,
            ) { backendClock -> authorityRefusal(backendClock) }
        }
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
        return call(
            tenant,
            "/v1/t/${tenantSegment(tenant)}/tx",
            body,
            commitTimeoutMs,
            txid = txid,
        ) { status, bytes, dataPath ->
            when {
                status == 200 ->
                    try {
                        parseWriteTxResults(bytes, statementCount, dataPath)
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
        return call(tenant, "/v1/t/${tenantSegment(tenant)}/query", body, readTimeoutMs) { status, bytes, dataPath ->
            when (status) {
                200 -> parseQueryResult(bytes, dataPath)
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
        return call(tenant, "/v1/t/${tenantSegment(tenant)}/tx", body, readTimeoutMs) { status, bytes, dataPath ->
            when {
                status == 200 ->
                    parseTxResults(bytes, dataPath).also {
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
     * would have answered for that tenant alone. The item's `data_path`
     * (what `/query` would have sent in [DATA_PATH_HEADER]) rides on
     * [result].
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
        return call(BATCH_ROUTE_KEY, "/v1/query-batch", body, readTimeoutMs) { status, bytes, _ ->
            when {
                status == 200 -> {
                    val decoded = json.readValue<Map<String, Any?>>(bytes)

                    @Suppress("UNCHECKED_CAST")
                    val results = decoded["results"] as? List<Map<String, Any?>>
                    check(results != null && results.size == reads.size) {
                        "hoglite answered ${results?.size} results for a ${reads.size}-read batch"
                    }
                    results.mapIndexed { i, r ->
                        val itemStatus = (r["status"] as Number).toInt()
                        val itemBody = r["body"]
                        // Per item, never the batch header: a batch may name
                        // many tenants, and the header is set only when every
                        // item agrees. The same per-tenant consistency rule as
                        // a header (class KDoc); an anomaly fails the batch,
                        // as a failed single read would fail its item.
                        val itemDataPath =
                            try {
                                servedDataPath(
                                    reads[i].tenant,
                                    tenantScoped = true,
                                    itemStatus,
                                    (r["data_path"] as? String)?.takeIf { it.isNotEmpty() },
                                )
                            } catch (e: DataPathAnomaly) {
                                throw HoglakeException.BackendUnavailable(e.message ?: "data_path anomaly")
                            }

                        @Suppress("UNCHECKED_CAST")
                        val parsed =
                            if (itemStatus == 200) (itemBody as Map<String, Any?>).toQueryResult(itemDataPath) else null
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
     * What [createTenant] learned: [dataPath] is the one hoglite served
     * back ([DATA_PATH_HEADER]) — the stored value, or null from an engine
     * that predates the field, which the caller must treat as "not
     * recorded". NOT whether this call made the tenant: hoglite's body
     * says `existing: true` only when another pod holds it, and a pod
     * that holds the tenant itself, or takes it over from an expired
     * owner, answers a duplicate create exactly like a fresh one. A caller
     * that needs to know reads the tenant before and after (the store's
     * create does); nothing is inferred from the answer's shape.
     */
    class TenantCreate(
        val dataPath: String?,
    )

    /**
     * Create [tenant] with [dataPath] as its trusted prefix, idempotently:
     * 200 is "the tenant exists now" (made by this call, or found holding
     * this data_path), and a 409/422 from a racing or replayed create on
     * an existing tenant is success too — the tenant exists either way.
     * Returns what hoglite served as a [TenantCreate].
     *
     * Three 4xx answers are final, as [HogliteRejected]: a 409
     * `data_path_mismatch` (the tenant exists and holds a DIFFERENT
     * data_path, or none; the field is set at create or never, so the
     * caller cannot proceed), a 409 `data_path_overlap` (the tenant does
     * not exist, and another tenant of the backend owns a prefix that
     * contains, equals or lies under this one; nothing was created), and
     * a 400 `invalid_data_path` (hoglite's validation is CatalogService's,
     * so this is a bug, not a request to retry). A 503 is hoglite's
     * overlap scan not finishing (the tenant listing or a manifest read
     * failed): retried within the budget like any other 503. Anything
     * else is transient and retries within the budget.
     */
    fun createTenant(
        tenant: String,
        dataPath: String,
    ): TenantCreate {
        // Never `"data_path": null`: hoglite refuses a present non-string
        // (400 invalid_data_path), and only the absent field makes no
        // claim. The parameter is non-null, so the field is always a
        // string here; the body is one JSON object, nothing after it, and
        // no key but this one (hoglite answers 400 to a key it does not
        // know, `class` and `data_path` being the only ones).
        val body = json.writeValueAsBytes(mapOf("data_path" to dataPath))
        return call(
            tenant,
            "/v1/tenants/${tenantSegment(tenant)}",
            body,
            readTimeoutMs,
            method = "PUT",
        ) { status, bytes, served ->
            when {
                status == 200 -> TenantCreate(served)
                status == 409 && errorCode(bytes) in setOf(CODE_DATA_PATH_MISMATCH, CODE_DATA_PATH_OVERLAP) ->
                    throw HogliteRejected(status, String(bytes))
                status == 409 || status == 422 -> TenantCreate(served)
                else -> throw HogliteRejected(status, String(bytes))
            }
        }
    }

    /**
     * The monitor the store's catalog create holds, one per backend in
     * this process: shared by every client cloned from a backend's root
     * client ([forRequest]) and so by every per-request store built on
     * them, which is what makes it serialize anything (a store lives for
     * one request). It serializes creates within THIS PROCESS only;
     * across pods hoglite's own overlap check is the guard, with its
     * known race between two concurrent creates.
     */
    internal val createLock: Any = shared?.createLock ?: Any()

    /**
     * Delete [tenant]'s durable state. hoglite routes the delete to the
     * live owner exactly like `/tx` (proxied, or 421 with the owner
     * hint, which the call loop follows) and the deletion executes AT
     * the owner — fence first ([release]) so nothing re-materializes it.
     * A 404 is success: the tenant is gone either way. (An old engine
     * still answers 409 for a live remote owner; callers tolerate and
     * retry it as transitional during rolling upgrades.)
     *
     * A 500 or 502 is final (not retried) but may have followed the
     * delete, as on `/tx`. Any failure after an attempt that may have
     * applied is [HogliteDeleteOutcomeUnknown], whatever ended the call: a 401 or 403
     * on the retry of a DELETE whose first answer was lost cannot say the
     * tenant still exists.
     */
    fun deleteTenant(tenant: String) {
        val mayHaveDeleted = AtomicBoolean(false)
        try {
            call(
                tenant,
                "/v1/tenants/${tenantSegment(tenant)}",
                null,
                readTimeoutMs,
                method = "DELETE",
                lifecycle = true,
                mayHaveLanded = mayHaveDeleted,
            ) { status, bytes, _ ->
                when (status) {
                    // Gone: whatever is created under this id next is a new
                    // tenant, with its own data_path.
                    200, 404 -> knownDataPaths.remove(tenant)
                    // A 500 or 502 from the engine or a proxy in front of it
                    // may have followed the delete, as on `/tx`: final, not
                    // retried, but not "nothing was deleted" either.
                    500, 502 -> {
                        mayHaveDeleted.set(true)
                        throw HogliteRejected(status, String(bytes))
                    }
                    else -> throw HogliteRejected(status, String(bytes))
                }
            }
        } catch (e: RuntimeException) {
            if (mayHaveDeleted.get()) throw HogliteDeleteOutcomeUnknown(tenant, e)
            throw e
        }
    }

    /** Release [tenant]'s ownership (optionally reclassing it, e.g. `whale`); 409 means not owned here. */
    fun release(
        tenant: String,
        newClass: String? = null,
    ) {
        val query = if (newClass != null) "?class=$newClass" else ""
        val path = "/v1/t/${tenantSegment(tenant)}/release$query"
        call(tenant, path, null, readTimeoutMs, lifecycle = true) { status, bytes, _ ->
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
     *
     * Bounded end to end, body included, at `connectTimeoutMs` twice
     * over (the connect, then the request): JDK 25's request timeout
     * stops once headers arrive (#767), so a pool that sends headers and
     * stalls its body would otherwise hold the calling thread until the
     * peer closes the connection. Past the bound, or when the calling
     * thread is interrupted (`HogliteBackendHealth` cancelling an
     * overdue attempt), the exchange is cancelled and the probe reads
     * unreachable. The body is read and discarded, never buffered: the
     * probe needs only the status, and a time bound is not a size bound.
     */
    fun reachable(): Boolean {
        var pending: CompletableFuture<HttpResponse<Void>>? = null
        try {
            val exchange =
                http.sendAsync(
                    request(standardUrl, "/v1/healthz", null, connectTimeoutMs, "GET"),
                    HttpResponse.BodyHandlers.discarding(),
                )
            pending = exchange
            return exchange.get(connectTimeoutMs * 2, TimeUnit.MILLISECONDS).statusCode() == 200
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            log.warn { "hoglite health probe cancelled before the standard pool answered" }
            return false
        } catch (_: TimeoutException) {
            log.warn {
                "hoglite health probe failed: the standard pool did not answer within ${connectTimeoutMs * 2}ms"
            }
            return false
        } catch (e: Exception) {
            log.warn((e as? ExecutionException)?.cause ?: e) {
                "hoglite health probe failed: the standard pool did not answer"
            }
            return false
        } finally {
            // A no-op once answered; otherwise it aborts the exchange, so a
            // stalled body does not keep its connection open with nobody reading.
            pending?.cancel(true)
        }
    }

    // ---- the call loop ------------------------------------------------------

    /**
     * One logical call, retried per the taxonomy in the class KDoc.
     * [parse] turns a final HTTP answer — status, body and the tenant's
     * served data_path ([DATA_PATH_HEADER], null when absent) — into the
     * result or the deterministic exception it carries; the loop owns
     * everything retryable.
     *
     * Under a dispatched request the call first fits itself to the
     * request (class KDoc, "Bulkhead"): its budget is the retry budget
     * capped at what the request has left of its admission bound, and
     * it runs under the request's bulkhead permit — the one its
     * operation already holds, or one taken here for its own duration —
     * or is refused before any attempt when none frees in time. A write
     * `tx` and a [lifecycle] mutation take the permit but not the cap
     * (class KDoc).
     */
    private fun <T> call(
        tenant: String,
        path: String,
        body: ByteArray?,
        timeoutMs: Long,
        method: String = "POST",
        /** Set for a `tx`: its attempts can apply, so the call tracks whether one may have. */
        txid: String? = null,
        /** A drop's post-fence [release] or [deleteTenant]: not a read, so not capped (class KDoc). */
        lifecycle: Boolean = false,
        /** Set once an attempt may have applied, by the same rules as a `tx`'s; for a write with no txid. */
        mayHaveLanded: AtomicBoolean? = null,
        parse: (Int, ByteArray, String?) -> T,
    ): T {
        val admission = RequestAdmission.current()
        // A write tx is not capped: its attempt cut short after it was
        // sent is outcome-unknown (class KDoc). Nor is a lifecycle mutation.
        val budgetMs =
            admission?.remainingBudgetMs()?.takeIf { txid == null && !lifecycle }?.let { minOf(retryBudgetMs, it) }
                ?: retryBudgetMs
        val started = System.nanoTime()
        val budgetEnd = started + budgetMs * 1_000_000
        // A caller's deadline ([withDeadline]) that ends first binds instead.
        val callerEnd = callerDeadline.get()
        val deadline = if (callerEnd != null && callerEnd - budgetEnd < 0) callerEnd else budgetEnd
        val held = takeRequestPermit(admission, deadline, "$method $path")
        try {
            return attempts(
                tenant, path, body, timeoutMs, method, txid, budgetMs, deadline, callerEnd,
                started + retryBudgetMs * 1_000_000, mayHaveLanded, parse,
            )
        } finally {
            if (held) releaseRequestPermit(admission)
        }
    }

    /**
     * Take a bulkhead permit for [admission]'s request, or refuse
     * [what]. True when THIS caller took it and owes
     * [releaseRequestPermit]; false when there is nothing to take (no
     * bulkhead, or no dispatched request) or the request already holds
     * one, in which case the caller runs under that.
     *
     * The wait is the smaller of [BULKHEAD_WAIT_MS] and what is left
     * before [deadline], so a request already short of time is not kept
     * waiting for a permit it could not use, and there is no wait at all
     * when [BULKHEAD_MAX_WAITERS] requests are already waiting: the
     * refusal is immediate and the thread goes back to the dispatcher
     * (class KDoc). Nothing has been sent when
     * this throws, so the refusal is a plain
     * [HoglakeException.BackendUnavailable] for a `tx` too — never
     * outcome-unknown.
     */
    @PublishedApi
    internal fun takeRequestPermit(
        admission: RequestAdmission?,
        deadline: Long,
        what: String,
    ): Boolean {
        val gate = bulkhead
        if (admission == null || gate == null) return false
        // The request is registered BEFORE it has the permit, so a
        // worker that starts on its behalf while it is still waiting
        // sees the hold rather than queueing for a second permit; the
        // registration is undone when the wait fails.
        if (!holders.add(admission)) return false
        val waitMs = minOf(BULKHEAD_WAIT_MS, maxOf(0L, (deadline - System.nanoTime()) / 1_000_000))
        var queueFull = false
        val admitted =
            try {
                // A free permit is taken at once; the timed zero wait,
                // unlike `tryAcquire()`, does not barge past a waiter
                // the fair semaphore owes it to.
                gate.tryAcquire(0, TimeUnit.MILLISECONDS) ||
                    if (waiting.incrementAndGet() > BULKHEAD_MAX_WAITERS) {
                        waiting.decrementAndGet()
                        queueFull = true
                        false
                    } else {
                        try {
                            gate.tryAcquire(waitMs, TimeUnit.MILLISECONDS)
                        } finally {
                            waiting.decrementAndGet()
                        }
                    }
            } catch (e: InterruptedException) {
                holders.remove(admission)
                Thread.currentThread().interrupt()
                throw HoglakeException.BackendUnavailable("interrupted while waiting for a hoglite call permit")
            }
        if (!admitted) {
            holders.remove(admission)
            Metrics.hogliteBulkheadRefused()
            throw HoglakeException.BackendUnavailable(
                "hoglite backend is holding its $maxConcurrentCalls permitted request threads " +
                    "(max_concurrent_calls) and " +
                    (
                        if (queueFull) {
                            "$BULKHEAD_MAX_WAITERS more already waiting for one"
                        } else {
                            "none freed within ${waitMs}ms"
                        }
                    ) +
                    "; refusing $what rather than taking a thread from the other backends — retry",
            )
        }
        return true
    }

    /** Give back the permit [takeRequestPermit] returned true for. */
    @PublishedApi
    internal fun releaseRequestPermit(admission: RequestAdmission?) {
        if (admission != null) holders.remove(admission)
        bulkhead?.release()
    }

    /**
     * The retry loop of [call]; [deadline] is [callerEnd] when the
     * caller's deadline binds and else where [budgetMs] put it, for the
     * exhaustion message, and [uncappedDeadline] is where the full
     * [retryBudgetMs] would have put it, which tells an attempt the
     * request's cap or the caller's deadline cut short (class KDoc,
     * "Circuit breaking"). Any [callerEnd] bounds each whole exchange.
     */
    private fun <T> attempts(
        tenant: String,
        path: String,
        body: ByteArray?,
        timeoutMs: Long,
        method: String,
        txid: String?,
        budgetMs: Long,
        deadline: Long,
        callerEnd: Long?,
        uncappedDeadline: Long,
        mayHaveLanded: AtomicBoolean?,
        parse: (Int, ByteArray, String?) -> T,
    ): T {
        val callerBinds = callerEnd == deadline
        var lastFailure: Throwable? = null
        // True once an attempt of a tx may have applied. From then on the
        // call ends committed or unknown, never "not committed".
        var mayHaveApplied = false

        // An attempt was sent and may have applied: a tx's, or a write's
        // that reports it through [mayHaveLanded] (a tenant DELETE).
        fun attemptMayHaveApplied() {
            if (txid != null) mayHaveApplied = true
            mayHaveLanded?.set(true)
        }
        // False once a failed attempt left too little budget for a retry
        // after the backoff: the call ends without sleeping it.
        var retryFits = true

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

        fun backoff() {
            // A pause after which no retry could start holds the thread
            // for nothing, and under a caller's deadline would end the call
            // a pause past it: end the call now.
            if ((deadline - System.nanoTime()) / 1_000_000 - RETRY_BACKOFF_MS < MIN_RETRY_ATTEMPT_MS) {
                retryFits = false
                return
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

        fun finalAnswer(resp: HttpResponse<ByteArray>): T {
            val status = resp.statusCode()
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
            // The tenant's own deletion uses no data_path (its parse forgets
            // the tenant on a 200 or 404), so its answer's headers are never
            // judged: an anomaly there must not hide a delete that applied
            // (HogliteDeleteOutcomeUnknown is the parse's to raise).
            if (method == "DELETE") return parse(status, resp.body(), null)
            val served =
                try {
                    servedDataPath(tenant, path.startsWith(TENANT_ROUTE_PREFIX), status, dataPathOf(resp))
                } catch (e: DataPathAnomaly) {
                    // A 200 on a write tx APPLIED: the answer is the only
                    // thing in doubt, so the caller learns "unknown", never
                    // a 500 over a durable write. A read's next answer
                    // settles it; so does a write's retry with its txid.
                    if (txid != null && status == 200) {
                        throw HoglakeException.CommitOutcomeUnknown(txid, e.message ?: "data_path anomaly")
                    }
                    // Any other answer of a tx is classified as the tx's parse
                    // classifies it (a 500 or an unlabelled 422 may follow an
                    // apply: unknown, never a retryable 503), with no
                    // data_path: none of those arms reads one.
                    if (txid != null) return parse(status, resp.body(), null)
                    throw HoglakeException.BackendUnavailable(e.message ?: "data_path anomaly")
                }
            return parse(status, resp.body(), served)
        }
        while (true) {
            val pin = tenantRoutes[tenant]
            val (pool, base) = routeFor(pin)
            val breaker = breakers.getValue(pool)
            // Never START an attempt that cannot fit the budget: cap
            // the attempt's timeout at what is left so the worst case is
            // the budget, not budget + one full timeout.
            // A RETRY squeezed into the budget's last few milliseconds
            // can only time out, and a tx attempt that timed out after
            // being sent is outcome-unknown: it would turn a clean "not
            // applied" exhaustion into a spurious unknown. A caller's
            // deadline can leave even a first attempt only those
            // milliseconds, so it gets the same floor.
            // Checked BEFORE the breaker is asked: a half-open breaker's
            // admit spends its one trial, and an attempt that is then
            // not sent reports nothing, so the breaker would stay open
            // another full window without the service being tried.
            val now = System.nanoTime()
            val remainingMs = (deadline - now) / 1_000_000
            if (remainingMs <= 0 ||
                ((lastFailure != null || callerBinds) && (!retryFits || remainingMs < MIN_RETRY_ATTEMPT_MS))
            ) {
                val bound =
                    when {
                        callerBinds -> "before the caller's deadline"
                        budgetMs < retryBudgetMs ->
                            "within the ${budgetMs}ms retry budget (the ${retryBudgetMs}ms budget, capped at " +
                                "what the request had left of its admission bound)"
                        else -> "within the ${budgetMs}ms retry budget"
                    }
                throw unavailable(
                    "hoglite ${pool.name.lowercase()} pool did not answer $method $path $bound " +
                        "${outcomes.summary(ownerUrlPattern.isNotBlank())} (last failure: ${lastFailure?.message})",
                )
            }
            val attemptMs = minOf(timeoutMs, remainingMs)
            // What the full retry budget would have given it. Shorter by
            // more than the slack: the request's cap or the caller's
            // deadline, not the pool, sets when it times out.
            val fullMs = minOf(timeoutMs, (uncappedDeadline - now) / 1_000_000)
            val cutShort = fullMs - attemptMs > CUT_SHORT_SLACK_MS
            if (!breaker.admit(trial = pin !is Route.Owner, fullTimeout = !cutShort)) {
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
                    send(base, path, body, attemptMs, method, exchangeMs)
                } catch (e: InterruptedException) {
                    // Shutdown, not a backend failure: restore the flag and
                    // stop retrying.
                    Thread.currentThread().interrupt()
                    // the interrupted attempt may have been sent
                    attemptMayHaveApplied()
                    throw unavailable(
                        "interrupted while calling hoglite (${pool.name.lowercase()} pool)",
                    )
                } catch (e: Exception) {
                    // Transport failure. A stale OWNER pin (dead pod, moved
                    // tenant) must not pin forever: clear it so the next
                    // attempt re-resolves through the service proxy, and
                    // say nothing to the breaker — one pod's silence is
                    // this tenant's news, not the pool's (#679). Only the
                    // SERVICE's silence feeds the breaker, and only
                    // transport silence at that: a 503 is per-tenant owner
                    // loss, not a pool outage. A timeout of an attempt the
                    // request's cap or the caller's deadline cut short is
                    // the request's, not the pool's, and says nothing
                    // either (class KDoc).
                    if (pin is Route.Owner) {
                        clearStaleOwnerPin(tenant, pin)
                    } else if (!cutShortTimeout(e, attemptMs, fullMs)) {
                        breaker.onFailure()
                    }
                    // Only a connect that never completed proves the
                    // request was not sent; a timeout or reset after that
                    // can follow a commit.
                    if (!neverSent(e)) attemptMayHaveApplied()
                    outcomes.transport(e, attemptMs)
                    lastFailure = e
                    backoff()
                    continue
                }
            // Any HTTP answer from the SERVICE proves the pool is up: the
            // breaker only tracks transport silence. An owner's answer
            // proves that one pod is, and no more than its silence trips
            // the breaker does its answer close it — a half-open breaker
            // waits for the service's own trial (#679).
            if (pin !is Route.Owner) breaker.onSuccess()
            when (resp.statusCode()) {
                200 -> {
                    return finalAnswer(resp)
                }
                503 -> {
                    // Owner lost mid-flight / transient infra: retryable.
                    // hoglite labels a 503 it KNOWS did not apply; any
                    // other 503 (an older engine, a proxy) might have.
                    if (errorCode(resp.body()) != CODE_NOT_APPLIED) attemptMayHaveApplied()
                    outcomes.status(503, errorCode(resp.body()))
                    lastFailure = HogliteRejected(503, String(resp.body()))
                    backoff()
                }
                504 -> {
                    // A 504 the engine labels a query guard refusal
                    // (query_timeout) is deterministic and rolled back:
                    // final, not retried. Only the label tells it apart
                    // from outcome_unknown or a gateway timeout.
                    if (errorCode(resp.body()) in GUARD_REFUSAL_CODES) return finalAnswer(resp)
                    // outcome_unknown: applied on an owner that then failed
                    // before durability was confirmed (or a gateway timeout
                    // in front of the engine). The same txid makes the
                    // retry exactly-once: it finds the commit or applies it.
                    attemptMayHaveApplied()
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
                    if (resp.statusCode() != 401) return finalAnswer(resp)
                    // A 401 carries hoglite's clock, which authorityRefusal reads (#681).
                    try {
                        return finalAnswer(resp)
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
            is Route.Owner -> pin.pool to pin.url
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
            hintClass == "whale" && !owner.isNullOrBlank() && whaleOwnerUrlPattern.isNotBlank() -> {
                tenantRoutes[tenant] = Route.Owner(whaleOwnerUrlPattern.replace("{owner}", owner), Pool.WHALE)
            }
            hintClass == "whale" -> tenantRoutes[tenant] = Route.Whale
            // Owner-direct routing needs the chart's headless-name pattern;
            // without it the service proxy is the route and no pin is kept.
            !owner.isNullOrBlank() && ownerUrlPattern.isNotBlank() -> {
                // Per-boot ids carry a ".nonce" suffix; the stable pod name
                // is what the headless service resolves.
                tenantRoutes[tenant] = Route.Owner(ownerUrlPattern.replace("{owner}", owner), Pool.STANDARD)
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
        val request = request(base, path, body, timeoutMs, method)
        if (exchangeMs == null) return http.send(request, HttpResponse.BodyHandlers.ofByteArray())
        val headers = java.util.concurrent.atomic.AtomicBoolean()
        val pending =
            http.sendAsync(request) { info ->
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

    private fun request(
        base: String,
        path: String,
        body: ByteArray?,
        timeoutMs: Long,
        method: String,
    ): HttpRequest {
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
        return builder.build()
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
     * given [attemptMs] rather than the [fullMs] the full retry budget
     * would have given it (class KDoc, "Circuit breaking"): a connect
     * timeout when the cut reached below the connect timeout, any other
     * timeout when the cut is past [CUT_SHORT_SLACK_MS]. The
     * whole-exchange bound ended any body that arrived headers first: no
     * transport timer covers the body, so its lateness says nothing about the pool.
     */
    private fun cutShortTimeout(
        e: Throwable,
        attemptMs: Long,
        fullMs: Long,
    ): Boolean {
        val chain = generateSequence(e) { it.cause }.take(8).toList()
        return when {
            chain.any { it is ExchangeTimeout && it.afterHeaders } -> true
            chain.any { it is HttpConnectTimeoutException } ->
                minOf(fullMs, connectTimeoutMs) - minOf(attemptMs, connectTimeoutMs) > CUT_SHORT_SLACK_MS
            chain.any { it is java.net.http.HttpTimeoutException } -> fullMs - attemptMs > CUT_SHORT_SLACK_MS
            else -> false
        }
    }

    /**
     * A served data_path this client cannot take at its word (class KDoc,
     * "what known means"): two differing header values on one answer, or
     * none on a 200 for a tenant that served one before. Internal: the
     * call loop maps it to the caller's outcome vocabulary.
     */
    private class DataPathAnomaly(message: String) : RuntimeException(message)

    /**
     * The tenant's served data_path on [resp] ([DATA_PATH_HEADER]), or
     * null when absent. hoglite sends it exactly once and never empty;
     * two differing values are a proxy or engine defect, a
     * [DataPathAnomaly], and a prefix hoglake cannot trust is refused
     * rather than guessed.
     */
    private fun dataPathOf(resp: HttpResponse<ByteArray>): String? {
        val values = resp.headers().allValues(DATA_PATH_HEADER).distinct()
        if (values.size > 1) {
            throw DataPathAnomaly("hoglite answered with ${values.size} differing $DATA_PATH_HEADER values")
        }
        return values.singleOrNull()?.takeIf { it.isNotEmpty() }
    }

    /**
     * [served], the data_path an answer of [status] for [tenant] carried
     * (null when none), checked against and recorded in [knownDataPaths].
     * A value is remembered from any route; a 404 forgets the tenant,
     * whose id may be created again. Only a 200 on a TENANT-SCOPED route
     * ([tenantScoped]: `/v1/t/{tid}/...`, or a batch item) is judged for
     * absence: a refusal may legitimately carry no header (a 421, an
     * authority refusal), and so may the answer to the tenant's own
     * deletion (`DELETE /v1/tenants/{tid}`: nothing is left to serve it
     * from). A value replaces a remembered one (a drop and a create
     * under another prefix); an absence after a value is a
     * [DataPathAnomaly]. The batch route key is no tenant and is not
     * judged.
     */
    private fun servedDataPath(
        tenant: String,
        tenantScoped: Boolean,
        status: Int,
        served: String?,
    ): String? {
        if (tenant == BATCH_ROUTE_KEY) return served
        if (status == 404) {
            knownDataPaths.remove(tenant)
            return served
        }
        if (served != null) {
            knownDataPaths[tenant] = served
            return served
        }
        if (status != 200 || !tenantScoped) return null
        val known = knownDataPaths[tenant]
        if (known != null) {
            throw DataPathAnomaly(
                "hoglite answered for tenant '$tenant' without $DATA_PATH_HEADER, which it served as '$known' " +
                    "before; refusing to read the tenant as one without a data_path",
            )
        }
        return null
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
        dataPath: String?,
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
            HogliteQueryResult(names, values, affected.longValue(), dataPath)
        }
    }

    private fun parseTxResults(
        bytes: ByteArray,
        dataPath: String?,
    ): List<HogliteQueryResult> {
        val decoded = json.readValue<Map<String, Any?>>(bytes)

        @Suppress("UNCHECKED_CAST")
        val results = decoded["results"] as? List<Map<String, Any?>> ?: emptyList()
        return results.map { it.toQueryResult(dataPath) }
    }

    private fun parseQueryResult(
        bytes: ByteArray,
        dataPath: String?,
    ): HogliteQueryResult = json.readValue<Map<String, Any?>>(bytes).toQueryResult(dataPath)

    private fun Map<String, Any?>.toQueryResult(dataPath: String?): HogliteQueryResult {
        @Suppress("UNCHECKED_CAST")
        return HogliteQueryResult(
            cols = (this["cols"] as? List<String>) ?: emptyList(),
            rows = (this["rows"] as? List<List<Any?>>) ?: emptyList(),
            affected = this["affected"].asLongOrNull() ?: 0,
            dataPath = dataPath,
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

        /**
         * True when a call may proceed. A tripped breaker re-admits one
         * trial after [openMs]. An attempt that is not a [trial] (an
         * owner pin, whose failure and answer both report nothing) is
         * let through half-open without spending it: a dead pin would
         * otherwise re-open the breaker for a full window without the
         * service ever being tried (#679). A trial without the
         * [fullTimeout] (one its request's cap or its caller's deadline
         * cut short) is refused half-open, as while open: it could time
         * out against a healthy service, so the trial waits for an
         * attempt that could not.
         */
        @Synchronized
        fun admit(
            trial: Boolean = true,
            fullTimeout: Boolean = true,
        ): Boolean {
            if (threshold <= 0 || failures < threshold) return true
            if (openSinceNanos == 0L) openSinceNanos = System.nanoTime()
            if ((System.nanoTime() - openSinceNanos) / 1_000_000 < openMs) return false
            if (!trial) return true
            if (!fullTimeout) return false
            // Half-open: let ONE trial through. A failure re-opens with a
            // fresh clock; a success closes in onSuccess.
            openSinceNanos = System.nanoTime()
            return true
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
                whaleOwnerUrlPattern = backend.whaleOwnerUrlPattern,
                connectTimeoutMs = backend.connectTimeoutMs,
                readTimeoutMs = backend.readTimeoutMs,
                commitTimeoutMs = backend.commitTimeoutMs,
                retryBudgetMs = backend.retryBudgetMs,
                circuitFailureThreshold = backend.circuitFailureThreshold,
                circuitOpenMs = backend.circuitOpenMs,
                maxConcurrentCalls = backend.maxConcurrentCalls,
            )

        /**
         * How long a request waits for a bulkhead permit before it is
         * refused (class KDoc). The same 200 ms `PartitionLookupAdmission`
         * caps its wait at, for the same reason: a full backend answering
         * in milliseconds is a burst to absorb, one still full after this
         * long is a stall to stay out of.
         */
        const val BULKHEAD_WAIT_MS = 200L

        /**
         * How many requests may wait [BULKHEAD_WAIT_MS] for a full
         * backend's permit at once; the next is refused without waiting
         * (class KDoc). One: the burst one over the cap is served, and a
         * stall costs the other backends one thread more than the cap,
         * not one per arrival.
         */
        const val BULKHEAD_MAX_WAITERS = 1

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

        /**
         * The header every tenant-scoped hoglite answer carries when the
         * tenant's manifest holds a data_path: the trusted copy. Absent
         * for a tenant created before the field existed; never empty.
         */
        const val DATA_PATH_HEADER = "X-Hoglite-Data-Path"

        /**
         * hoglite's label on the 409 for a create that names a data_path
         * other than the one the existing tenant holds (or any, when it
         * holds none): final, the field is set at create or never.
         */
        const val CODE_DATA_PATH_MISMATCH = "data_path_mismatch"

        /**
         * hoglite's label on the 409 for a create whose data_path equals,
         * contains or lies under another tenant's on the same backend
         * (hoglite#666, option A): final, nothing was created. The same
         * rule CatalogService applies between PostgreSQL catalogs, so the
         * store maps it to the same 422.
         */
        const val CODE_DATA_PATH_OVERLAP = "data_path_overlap"

        /** hoglite's label on the 400 for a malformed data_path in a create. */
        const val CODE_INVALID_DATA_PATH = "invalid_data_path"

        /** The `client` half of hoglite's (client, txid) dedup key. */
        const val CLIENT_NAME = "hoglake"

        /** The routes a tenant answers for itself (`/v1/t/{tid}/...`), as opposed to its management (`/v1/tenants/{tid}`). */
        private const val TENANT_ROUTE_PREFIX = "/v1/t/"

        /** The txid prefix of a [readTx]: the engine keeps no receipt for it. */
        const val READ_TXID_PREFIX = "read:"

        /** Pause between retryable attempts, including 421 re-routing. */
        const val RETRY_BACKOFF_MS = 200L

        /** The least budget a retry, or a first attempt under a caller's deadline, is started with. */
        const val MIN_RETRY_ATTEMPT_MS = 50L

        /**
         * How much shorter than the full retry budget would make it an
         * attempt must be to count as cut short by its request's cap
         * (class KDoc, "Circuit breaking"). Not zero: a request whose
         * capped budget equals the attempt timeout loses the few
         * milliseconds since its call started, which no timeout turns on.
         */
        const val CUT_SHORT_SLACK_MS = 50L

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

        private const val MAX_SCOPED_REROUTES = 2

        private val STMT_INDEX_REGEX = Regex("expectation failed at statement (\\d+)")
    }
}
