package com.posthog.hoglake.auth

import com.posthog.hoglake.api.ApiErrorDto
import com.posthog.hoglake.api.errorBody
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.store.MountNames
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.createApplicationPlugin
import io.ktor.server.application.install
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.util.AttributeKey

/**
 * Everything the plugin needs, resolved once at boot.
 *
 * [verifier] is null exactly when [mode] is [AuthMode.OFF]: the two are decided
 * together in [fromConfig] so a half-configured instance (enforce with no key
 * source) cannot be constructed — it fails at boot, naming the variable, rather
 * than 401-ing every request in production.
 */
class AuthService(
    val mode: AuthMode,
    val verifier: JwtVerifier?,
    /**
     * Refuse an operator token even when it verifies, as though it had not
     * been sent. Set on the public listener only: an operator token is minted
     * in-cluster and never handed to a party outside it, so one arriving from
     * the internet is a leak, and the operator routes it would open
     * (maintenance, debug, /metrics) are not a public surface.
     */
    val tenantOnly: Boolean = false,
    /** The deployment's extra client classes (`HOGLAKE_AUTH_CLIENT_CLASSES`); see [clientClass]. */
    val clientClasses: Set<String> = emptySet(),
    /**
     * Under [AuthMode.LOCAL], the public JWKS document derived from
     * `HOGLAKE_AUTH_SIGNING_KEY`, served at `/.well-known/jwks.json` so a
     * backend or a sibling that verifies the same tokens can fetch the key the
     * way it would fetch any issuer's. Null in every other mode: the server
     * publishes no key it does not own.
     */
    val localJwks: String? = null,
    internal val readOnlyOperatorAudience: String? = verifier?.readOnlyOperatorAudience,
    internal val readWriteOperatorAudience: String? = verifier?.readWriteOperatorAudience,
) {
    /** This request's `client` label: [clientClass] with this deployment's extra classes. */
    fun clientClass(call: ApplicationCall): String = clientClass(call, clientClasses)

    /**
     * The `listener` label on hoglake_auth_requests_total: internet scanners
     * refused on the public listener must not land in the series the enforce
     * flip of the API port is judged by.
     */
    val listener: String get() = if (tenantOnly) "public" else "api"

    init {
        require(mode == AuthMode.OFF || verifier != null) {
            "auth mode '${mode.wire}' needs a verifier; HOGLAKE_AUTH_ISSUER plus a JWKS source are required"
        }
    }

    /**
     * The public listener's service (HOGLAKE_PUBLIC_PORT): this verifier, under
     * `enforce`, tenants only, whatever this instance's own mode is. Off has no
     * verifier, and the public listener cannot run without one.
     */
    fun forPublicListener(): AuthService {
        val v =
            requireNotNull(verifier) {
                "HOGLAKE_PUBLIC_PORT requires HOGLAKE_AUTH_MODE warn or enforce: the public listener always enforces"
            }
        return AuthService(AuthMode.ENFORCE, v, tenantOnly = true, clientClasses = clientClasses, localJwks = localJwks)
    }

    companion object {
        /**
         * Build from config. Every refusal here names the environment variable an
         * operator has to set — this is a boot path, and the message is the only
         * thing they will see.
         */
        fun fromConfig(cfg: com.posthog.hoglake.Config): AuthService {
            val mode = AuthMode.parse("HOGLAKE_AUTH_MODE", cfg.authMode)
            if (mode == AuthMode.OFF) {
                return AuthService(
                    mode,
                    null,
                    clientClasses = cfg.authClientClasses,
                    readOnlyOperatorAudience = cfg.authReadOnlyOperatorAudience.trim().ifEmpty { null },
                    readWriteOperatorAudience = cfg.authReadWriteOperatorAudience.trim().ifEmpty { null },
                )
            }
            if (mode == AuthMode.LOCAL) return local(cfg)

            val issuer = cfg.authIssuer.trim()
            require(issuer.isNotEmpty()) {
                "HOGLAKE_AUTH_MODE=${mode.wire} requires HOGLAKE_AUTH_ISSUER (this instance's issuer URL, " +
                    "e.g. https://hoglake-prod-us.internal)"
            }
            val audience = cfg.authAudience.trim()
            require(audience.isNotEmpty()) { "HOGLAKE_AUTH_AUDIENCE must not be blank" }

            val keys = signingKeys(cfg)
            // Boot already refused an empty source; the gauge is for the case boot
            // cannot see — a later rotation that never lands. Alert on 0.
            Metrics.authSigningKeys { keys.keyCount }
            return AuthService(
                mode = mode,
                clientClasses = cfg.authClientClasses,
                verifier =
                    JwtVerifier(
                        issuer = issuer,
                        audience = audience,
                        keys = keys,
                        skewSeconds = cfg.authClockSkewSeconds,
                        scopedMaxLifetimeSeconds = cfg.authScopedMaxLifetimeSeconds,
                        backends = cfg.backendKinds,
                        predicateFields =
                            cfg.authPredicateFields.split(',').map { it.trim() }.filter { it.isNotEmpty() }.toSet(),
                        sessionProfile = cfg.authSessionProfileEnabled,
                        ignoreUnknownScopedRouting = cfg.servedFamilies.isNotEmpty(),
                        readOnlyOperatorAudience = cfg.authReadOnlyOperatorAudience.trim().ifEmpty { null },
                        readWriteOperatorAudience = cfg.authReadWriteOperatorAudience.trim().ifEmpty { null },
                    ),
            )
        }

        /**
         * `local`: the key IS the configuration. The issuer defaults to
         * [LocalIssuer.DEFAULT_LOCAL_ISSUER] because a standalone install has
         * no second instance to keep a token from replaying at; an operator who
         * sets one anyway gets it. Config already refused a JWKS file or URL
         * beside the key, and a missing key, naming the variable.
         */
        private fun local(cfg: com.posthog.hoglake.Config): AuthService {
            val key =
                try {
                    LocalSigningKey.decode(cfg.authSigningKey.value)
                } catch (e: IllegalArgumentException) {
                    throw IllegalArgumentException("HOGLAKE_AUTH_MODE=local: ${e.message}", e)
                }
            val issuer = cfg.authIssuer.trim().ifEmpty { LocalIssuer.DEFAULT_LOCAL_ISSUER }
            val audience = cfg.authAudience.trim()
            require(audience.isNotEmpty()) { "HOGLAKE_AUTH_AUDIENCE must not be blank" }
            val keys = key.signingKeys()
            Metrics.authSigningKeys { keys.keyCount }
            return AuthService(
                mode = AuthMode.LOCAL,
                clientClasses = cfg.authClientClasses,
                localJwks = key.publicJwks(),
                verifier =
                    JwtVerifier(
                        issuer = issuer,
                        audience = audience,
                        keys = keys,
                        skewSeconds = cfg.authClockSkewSeconds,
                        scopedMaxLifetimeSeconds = cfg.authScopedMaxLifetimeSeconds,
                        backends = cfg.backendKinds,
                        predicateFields =
                            cfg.authPredicateFields.split(',').map { it.trim() }.filter { it.isNotEmpty() }.toSet(),
                        sessionProfile = cfg.authSessionProfileEnabled,
                        ignoreUnknownScopedRouting = cfg.servedFamilies.isNotEmpty(),
                        readOnlyOperatorAudience = cfg.authReadOnlyOperatorAudience.trim().ifEmpty { null },
                        readWriteOperatorAudience = cfg.authReadWriteOperatorAudience.trim().ifEmpty { null },
                    ),
            )
        }

        private fun signingKeys(cfg: com.posthog.hoglake.Config): SigningKeys {
            val file = cfg.authJwksFile.trim()
            val url = cfg.authJwksUrl.trim()
            require(file.isNotEmpty() || url.isNotEmpty()) {
                "HOGLAKE_AUTH_MODE=${cfg.authMode} requires a signing-key source: set " +
                    "HOGLAKE_AUTH_JWKS_FILE (a JWKS document on disk, re-read on a key miss) or " +
                    "HOGLAKE_AUTH_JWKS_URL"
            }
            // Both is a misconfiguration worth refusing, not a preference: the
            // file is what an in-cluster deployment rotates and the URL is what a
            // remote issuer publishes, and an operator who set both believes one
            // of them is in use that is not.
            require(!(file.isNotEmpty() && url.isNotEmpty())) {
                "set exactly one of HOGLAKE_AUTH_JWKS_FILE and HOGLAKE_AUTH_JWKS_URL, not both"
            }
            return if (file.isNotEmpty()) {
                JwksSigningKeys.fromFile(java.nio.file.Path.of(file))
            } else {
                JwksSigningKeys.fromUrl(java.net.URI.create(url))
            }
        }
    }
}

private val AuthStateKey = AttributeKey<AuthState>("HoglakeAuthState")
private val ReadSessionConfigKey = AttributeKey<ReadSessionConfig>("HoglakeReadSessionConfig")

/**
 * What the auth plugin concluded about this request.
 *
 * THREE STATES, NOT A NULLABLE CALLER, and the third one is the reason. "No
 * caller" is ambiguous between two situations that must behave differently:
 *
 * - [Off] — the plugin is not resolving callers ([AuthMode.OFF]). There is no
 *   notion of an anonymous caller here because there is no notion of a caller:
 *   the request is unauthenticated BY CONFIGURATION, and every surface must
 *   behave exactly as it did before auth existed.
 * - [Anonymous] — the plugin IS resolving callers, and this request presented no
 *   valid credential. It is entitled to nothing.
 *
 * Collapsing the two into `null` is a live bug rather than a hypothetical: the
 * first draft of `GET /v1/info` omitted its totals whenever the caller was null,
 * which under the DEFAULT `off` mode stripped the instance totals from every
 * response in production. The type exists so that every read site has to say
 * which of the two it means.
 */
sealed interface AuthState {
    /** The plugin is not resolving callers: `HOGLAKE_AUTH_MODE=off`. */
    data object Off : AuthState

    /** Resolved, and no valid credential was presented (or it did not verify). */
    data object Anonymous : AuthState

    /** Resolved, with a verified token. */
    data class Authenticated(
        val caller: Caller,
        internal val backendAuthority: VerifiedBackendAuthority? = null,
    ) : AuthState

    val callerOrNull: Caller?
        get() = (this as? Authenticated)?.caller

    /** The audit `actor`, when there is one to name. */
    val actorOrNull: String?
        get() = callerOrNull?.actor
}

/**
 * The request's auth state.
 *
 * [AuthState.Off] when the plugin is not installed at all, which is what a test
 * or a sub-application that only mounts a subset of the routes sees — and the
 * honest reading: no plugin means no authentication, so behave as though the
 * mode were `off` rather than inventing an anonymous caller.
 */
val ApplicationCall.hoglakeAuth: AuthState
    get() = attributes.getOrNull(AuthStateKey) ?: AuthState.Off

/** Only the auth plugin constructs this request-local, redacted credential holder. */
class VerifiedBackendAuthority internal constructor(
    internal val token: String,
    internal val storageGrants: ReadSessionStorageGrants? = null,
    /** When the token verified, in epoch seconds on the verifier's clock ([JwtVerifier.now]). */
    internal val verifiedAt: Long,
) {
    internal val isReadSession: Boolean
        get() = storageGrants != null

    override fun toString(): String = "VerifiedBackendAuthority(redacted)"
}

internal val ApplicationCall.verifiedBackendAuthority: VerifiedBackendAuthority?
    get() = (hoglakeAuth as? AuthState.Authenticated)?.backendAuthority

internal val ApplicationCall.verifiedBackendToken: String?
    get() = verifiedBackendAuthority?.takeIf { !it.isReadSession }?.token

/**
 * The audit `actor` for a request, or a refusal.
 *
 * This is the ONE place a caller-supplied author is adjudicated, and the choice
 * of `422` over a silent override is deliberate: a client that sends
 * `author: "etl-bot"` and is quietly recorded as `client:…` will keep believing
 * its attribution landed, and the discrepancy only surfaces during the incident
 * the audit trail exists for. Under [AuthMode.OFF] the caller's word is still
 * taken, so the pre-auth behaviour is unchanged.
 */
fun ApplicationCall.actorOrRefuse(claimed: String?): String? = resolveActor(hoglakeAuth, claimed)

/**
 * The adjudication itself, split out from the call so it is testable without a
 * Ktor request — the rule is small but it is the one that decides what the audit
 * trail says about who did something.
 */
internal fun resolveActor(
    auth: AuthState,
    claimed: String?,
): String? {
    // Auth off, or no credential on a route that got this far (only reachable in
    // `warn`, which passes everything through): the caller's word is what the
    // pre-auth server took, and taking it again keeps `off` byte-identical.
    val caller = auth.callerOrNull ?: return claimed
    // An operator may attribute an action to something else — that is what bulk
    // and backfill work by an operator IS. Their own identity is the default so
    // an unattributed operator action still lands as `operator:…` rather than
    // `anonymous`.
    if (caller.kind.hasOperatorWriteAccess()) return claimed ?: caller.actor
    if (claimed != null && claimed != caller.actor) {
        // A delegating client (a query engine) names the end user it runs for.
        // The token's own actor is kept beside the claim, so the record says
        // who vouched for it: `alice via client:trino-org1`, never bare `alice`.
        if (caller.delegates) return delegatedActor(claimed, caller)
        throw HoglakeException.Validation(
            "author '$claimed' is not permitted: a tenant token's actor is its own subject; " +
                "omit `author` to have it filled in",
        )
    }
    return caller.actor
}

private const val MAX_DELEGATED_AUTHOR_LENGTH = 200

private fun delegatedActor(
    claimed: String,
    caller: Caller,
): String {
    // The claim lands in snapshot history and audit lines verbatim, so it is
    // held to a printable, bounded shape, and it may not contain the separator:
    // `bob via client:x` claimed by `client:y` would otherwise read as a chain
    // `client:x` never vouched for.
    if (claimed.isBlank() || claimed.length > MAX_DELEGATED_AUTHOR_LENGTH ||
        claimed.any { it.isISOControl() } || claimed.contains(" via ")
    ) {
        throw HoglakeException.Validation(
            "author is not a valid delegated user: non-blank, at most $MAX_DELEGATED_AUTHOR_LENGTH printable " +
                "characters, and not containing ' via '",
        )
    }
    return "$claimed via ${caller.actor}"
}

/**
 * The auth plugin.
 *
 * Installed on the Application, before any `install*Routes`, so it sees every
 * request including the ones whose handlers know nothing about auth. It runs at
 * the `Plugins` phase, i.e. before routing and before any handler body, which is
 * what makes the deny-by-default in [AuthPolicy] real: there is no route whose
 * first line could have been forgotten.
 */
val HoglakeAuth =
    createApplicationPlugin("HoglakeAuth") {
        // Set by installAuth; the plugin object itself is stateless so a test can
        // install two applications with different services.
        // (Ktor's plugin config cannot hold a nullable field cleanly, so the
        // service arrives as a non-null attribute before install.)
        onCall { call ->
            val service =
                call.application.attributes.getOrNull(AuthServiceKey)
                    ?: throw IllegalStateException("HoglakeAuth installed without an AuthService: this is a wiring bug")

            val profiles = call.request.headers.getAll(ReadOnlyOperator.REQUEST_HEADER)
            val authorization = call.request.headers.getAll(HttpHeaders.Authorization)
            if (profiles != null ||
                authorization.orEmpty().any { header ->
                    bearerToken(header)?.let {
                        Jwt.declaresConsoleOperator(
                            it,
                            service.readOnlyOperatorAudience,
                            service.readWriteOperatorAudience,
                        )
                    } == true
                }
            ) {
                enforceConsoleOperator(call, service, profiles, authorization)
                return@onCall
            }

            val configured = call.application.attributes.getOrNull(ReadSessionConfigKey)
            // Before the mode check: a local-only path never reaches a handler without the read-session verifier.
            if (ReadSessionProfile.isLocalOnlyPath(call.request.path())) {
                selectLocalOnly(call, service, configured?.takeUnless { it.servedOnly })
                return@onCall
            }

            if (!service.mode.resolvesCallers) return@onCall

            val method = call.request.httpMethod
            val path = call.request.path()
            val match = AuthPolicy.match(method, path)
            // Kept for the store's check (StoreEntitlement.kt), which asks for what this route demands.
            match?.let { call.attributes.put(RouteMatchKey, it) }
            val readConfig =
                configured?.takeIf {
                    ReadSessionProfile.isServedRoute(method, match, it.serves) ||
                        (
                            !it.servedOnly &&
                                (
                                    ReadSessionProfile.isEligibleRoute(method, match, it.reservedNamespaces) ||
                                        ReadSessionProfile.isRelayRoute(method, match, it.relays)
                                )
                        )
                }
            val rawToken = bearerToken(call)
            val useReadSession =
                readConfig != null && rawToken != null && ReadSessionProfile.hasDedicatedAudience(rawToken)
            val token =
                rawToken?.takeIf {
                    !useReadSession || call.request.headers.getAll(HttpHeaders.Authorization)?.size == 1
                }

            var caller: Caller? = null
            var storageGrants: ReadSessionStorageGrants? = null
            var failure: HoglakeException? = null

            if (token != null) {
                try {
                    if (!useReadSession) {
                        caller = service.verifier!!.verify(token)
                    } else {
                        val (verifiedCaller, grants) =
                            service.verifier!!.verifyReadSessionWithGrants(token, readConfig.profile)
                        caller = verifiedCaller
                        storageGrants = grants
                    }
                } catch (v: JwtViolation) {
                    // Detail to the log, reason to the client; see JwtViolation.
                    AuthLog.debug(v) { "token refused for ${call.request.path()}" }
                    failure = HoglakeException.Unauthenticated(v.reason, "token refused")
                }
            }
            // The public listener: an operator token is dropped, so the request
            // is anonymous from here on. A PUBLIC route still answers; every
            // other one refuses it as it would any bad token.
            val kind = caller?.kind
            if (service.tenantOnly && (kind?.isOperator() == true || kind?.isConsoleOperator() == true)) {
                AuthLog.warn { "operator token presented on the public listener for ${call.request.path()}; refused" }
                caller = null
                failure = HoglakeException.Unauthenticated(JwtViolation.MALFORMED, "token refused")
            }

            // Recorded for BOTH outcomes: an anonymous request under `warn` or
            // `enforce` must be distinguishable from a request in `off`.
            call.attributes.put(
                AuthStateKey,
                caller?.let {
                    AuthState.Authenticated(
                        it,
                        token?.let { jwt ->
                            VerifiedBackendAuthority(jwt, storageGrants, service.verifier!!.now())
                        },
                    )
                } ?: AuthState.Anonymous,
            )

            // One decision, for every mode and every route shape. A PUBLIC route
            // answers Allow even for an anonymous caller, which is also what makes
            // it survive a stale credential: the parse above may have set
            // `failure`, and an Allow discards it. That is deliberate — a
            // liveness probe behind a session cookie or an expired console token
            // fetching /v1/info must not start 401-ing.
            val decision = AuthPolicy.authorize(caller, match)
            if (useReadSession &&
                (decision is AuthDecision.Allow || decision is AuthDecision.ByBody)
            ) {
                val refusal = HoglakeException.NotFound("namespace")
                countRefusal(service, service.clientClass(call), caller, match, refusal, enforced = true)
                call.respondRefusal(refusal)
                return@onCall
            }
            if (decision is AuthDecision.Allow) {
                // The token was still parsed, so a valid one still yields its
                // caller and its per-tenant totals.
                Metrics.authRequest(service.mode.wire, service.listener, "ok", service.clientClass(call))
                return@onCall
            }
            // A scoped caller on a namespaced route: decided by the gate, on
            // the request dispatcher, before routing (NamespaceGate.kt). With no
            // gate installed, nothing would decide it, so it is refused below.
            if (decision is AuthDecision.ByNamespace && call.application.attributes.contains(NamespaceGateKey)) {
                call.attributes.put(PendingNamespaceKey, decision)
                return@onCall
            }
            // A scoped caller on a route whose namespaces are in its body:
            // decided by the handler (ScopedWrites.kt), which needs the gate's
            // lookups. Without them it is refused below.
            if (decision is AuthDecision.ByBody && call.application.attributes.contains(ScopedLookupsKey)) {
                call.attributes.put(PendingBodyKey, decision)
                return@onCall
            }
            // A listed path asked with an unlisted method is a 405, whatever the
            // token: nothing would serve it, and answering 401 sent probes and
            // clients looking for a credential problem that did not exist. The
            // route table is public (it is /openapi.yaml), so the Allow header
            // discloses nothing.
            if (match == null) {
                val allowed = AuthPolicy.allowedMethods(path)
                if (allowed.isNotEmpty()) {
                    if (service.mode.isEnforcing) {
                        call.respondMethodNotAllowed(allowed)
                    } else {
                        Metrics.authRequest(service.mode.wire, service.listener, "unmapped", service.clientClass(call))
                    }
                    return@onCall
                }
            }

            // A failure already recorded against the token wins over the decision:
            // it names the actual violation (`expired`, a bad signature) where the
            // decision can only say that a token was required.
            failure = failure ?: failureFor(decision, match)
            val refusal = failure ?: return@onCall

            // Counted in BOTH modes: the warn numbers are the forecast and the
            // enforce numbers are the outcome, and a flip is judged by comparing
            // the two per client class.
            // A verified scoped token is refused in `warn` too. Warn exists to
            // forecast refusals of callers that predate auth; a scoped token is
            // new, and letting it through would hand a team-scoped credential
            // the whole catalog.
            val enforced = service.mode.isEnforcing || caller?.requiresEnforcement() == true
            countRefusal(service, service.clientClass(call), caller, match, refusal, enforced)
            if (enforced) {
                call.respondRefusal(refusal)
                return@onCall
            }
            // WARN: counted above, and let through. The caller (when the token
            // verified) is already attached, so the burn-in period produces the
            // attribution `enforce` will rely on.
            call.attributes.put(RefusalCountedKey, Unit)
            call.attributes.put(WarnRefusalKey, refusal)
        }
    }

/**
 * The request header identifies the profile even if the token is missing or malformed.
 * Neither the header nor the unverified payload confers authority.
 */
private suspend fun enforceConsoleOperator(
    call: ApplicationCall,
    service: AuthService,
    profiles: List<String>?,
    authorization: List<String>?,
) {
    val path = call.request.path()
    val match = AuthPolicy.match(call.request.httpMethod, path)
    val token = readOnlyOperatorBearer(authorization)
    val verifier = service.verifier
    val caller =
        try {
            val requestedProfile =
                if (profiles != null) {
                    profiles.singleOrNull()?.takeIf {
                        it == ReadOnlyOperator.KIND || it == ReadWriteOperator.KIND
                    } ?: throw JwtViolation(JwtViolation.MALFORMED, "invalid authentication profile header")
                } else {
                    null
                }
            if (authorization == null) throw JwtViolation(JwtViolation.NO_TOKEN, "a bearer token is required")
            if (token == null || token.length > ReadOnlyOperator.MAX_TOKEN_LENGTH ||
                verifier == null || !service.mode.resolvesCallers || service.tenantOnly
            ) {
                throw JwtViolation(JwtViolation.MALFORMED, "console operator token refused")
            }
            val verified = verifier.verify(token)
            val expectedKind =
                when (requestedProfile) {
                    ReadOnlyOperator.KIND -> Caller.Kind.OPERATOR_READ_ONLY
                    ReadWriteOperator.KIND -> Caller.Kind.OPERATOR_READ_WRITE
                    else -> null
                }
            if (expectedKind != null) {
                if (verified.kind != expectedKind) {
                    throw JwtViolation(JwtViolation.MALFORMED, "token kind does not match authentication profile")
                }
            } else if (!verified.kind.isConsoleOperator()) {
                throw JwtViolation(JwtViolation.MALFORMED, "a console operator token is required")
            }
            verified
        } catch (v: JwtViolation) {
            val refusal = HoglakeException.Unauthenticated(v.reason, "token refused")
            countRefusal(service, service.clientClass(call), null, match, refusal, enforced = true)
            call.respondRefusal(refusal)
            return
        }
    if (caller.kind == Caller.Kind.OPERATOR_READ_WRITE && match == null) {
        val allowed = AuthPolicy.allowedMethods(path)
        if (allowed.isNotEmpty()) {
            call.respondMethodNotAllowed(allowed)
            return
        }
    }
    if (AuthPolicy.authorize(caller, match) !is AuthDecision.Allow) {
        val refusal =
            if (caller.kind == Caller.Kind.OPERATOR_READ_ONLY) {
                ReadOnlyOperator.refusal("a read-only operator token cannot use this route")
            } else {
                ReadWriteOperator.refusal("a read-write operator token cannot use this route")
            }
        countRefusal(service, service.clientClass(call), caller, match, refusal, enforced = true)
        call.respondRefusal(refusal)
        return
    }
    match?.let { call.attributes.put(RouteMatchKey, it) }
    // Console operator profiles never supply downstream authority.
    call.attributes.put(AuthStateKey, AuthState.Authenticated(caller))
    Metrics.authRequest(service.mode.wire, service.listener, "ok", service.clientClass(call))
}

/**
 * Proof that the auth plugin selected this local-only request for [target]
 * with the read-session verifier. Only [selectLocalOnly] constructs it. A
 * local-only route serves nothing without it.
 */
internal class LocalOnlySelection private constructor(
    val target: ReadSessionTarget,
    val decision: AuthDecision.ByNamespace,
) {
    internal companion object {
        fun of(
            target: ReadSessionTarget,
            decision: AuthDecision.ByNamespace,
        ) = LocalOnlySelection(target, decision)
    }
}

private val LocalOnlySelectionKey = AttributeKey<LocalOnlySelection>("HoglakeLocalOnlySelection")

/** The plugin's selection of this local-only request, or null when it selected none. */
internal val ApplicationCall.localOnlySelection: LocalOnlySelection?
    get() = attributes.getOrNull(LocalOnlySelectionKey)

/**
 * Decide a request on a local-only path ([ReadSessionProfile.LOCAL_ONLY_PREFIX]).
 * It either answers the request or records a [LocalOnlySelection] for the
 * route. Every listener without a read-session profile answers 501, in every
 * auth mode. A path that is not one of the three read routes answers 422, and
 * another method answers 405. These answers do not carry the marker. Every
 * later answer carries [ReadSessionProfile.LOCAL_ONLY_MARKER]. A token
 * failure stays a 401. A verified session that names a reserved mount, an
 * operator-reserved namespace, or an unentitled catalog gets ordinary absence.
 */
private suspend fun selectLocalOnly(
    call: ApplicationCall,
    service: AuthService,
    configured: ReadSessionConfig?,
) {
    val profile = configured?.profile
    val verifier = service.verifier
    if (profile == null || !service.mode.resolvesCallers || verifier == null) {
        call.respondRefusal(HoglakeException.NotSupported("local-only reads are not configured on this listener"))
        return
    }
    // Match the raw local-only path to a known local-only route shape and check allowed methods.
    val canonical = ReadSessionProfile.canonicalLocalOnlyPath(call.request.path())
    val pathMatch = canonical?.let { ReadSessionProfile.matchLocalOnlyRoute(it) }
    val allowedMethods = pathMatch?.let { ReadSessionProfile.LOCAL_ONLY_ALLOWED_METHODS[it.pattern] }
    if (pathMatch == null || allowedMethods == null) {
        call.respondRefusal(HoglakeException.Validation("invalid local-only request"))
        return
    }
    if (call.request.httpMethod !in allowedMethods) {
        call.response.header(HttpHeaders.Allow, allowedMethods.joinToString(", ") { it.value })
        call.respond(
            HttpStatusCode.MethodNotAllowed,
            ApiErrorDto(
                error = "method_not_allowed",
                detail = "${call.request.httpMethod.value} is not served on this path",
            ),
        )
        return
    }
    val isMutation = ReadSessionProfile.isLocalOnlyMutation(call.request.httpMethod)
    val match =
        AuthPolicy.match(call.request.httpMethod, canonical)
            ?: RouteMatch(
                pattern = pathMatch.pattern,
                requirement = if (isMutation) Requirement.WRITE else Requirement.READ,
                catalog = pathMatch.catalog,
                namespace = pathMatch.namespace,
                table = pathMatch.table,
            )
    call.response.headers.append(
        ReadSessionProfile.LOCAL_ONLY_MARKER,
        ReadSessionProfile.LOCAL_ONLY_MARKER_VALUE,
    )
    call.attributes.put(RouteMatchKey, match)

    val token = bearerToken(call)?.takeIf { call.request.headers.getAll(HttpHeaders.Authorization)?.size == 1 }
    var caller: Caller? = null
    var grants: ReadSessionStorageGrants? = null
    var failure: HoglakeException? = null
    if (token != null) {
        try {
            val (verifiedCaller, verifiedGrants) = verifier.verifyReadSessionWithGrants(token, profile)
            caller = verifiedCaller
            grants = verifiedGrants
        } catch (v: JwtViolation) {
            AuthLog.debug(v) { "token refused for ${call.request.path()}" }
            failure = HoglakeException.Unauthenticated(v.reason, "token refused")
        }
    }
    if (caller == null || token == null || grants == null) {
        call.attributes.put(AuthStateKey, AuthState.Anonymous)
        val refusal =
            if (failure != null) {
                failure
            } else {
                HoglakeException.Unauthenticated(JwtViolation.NO_TOKEN, "a bearer token is required")
            }
        countRefusal(service, service.clientClass(call), null, match, refusal, enforced = true)
        call.respondRefusal(refusal)
        return
    }
    call.attributes.put(
        AuthStateKey,
        AuthState.Authenticated(caller, VerifiedBackendAuthority(token, grants, verifier.now())),
    )
    val catalog = pathMatch.catalog
    val namespace = pathMatch.namespace
    val table = pathMatch.table
    val target =
        if (!MountNames.isReserved(catalog) &&
            (namespace == null || !configured.reservedNamespaces.isReserved(namespace)) &&
            ReadSessionProfile.isCanonicalRoute(catalog, namespace, table)
        ) {
            ReadSessionTarget(catalog, namespace, table)
        } else {
            null
        }
    val requiredScope = if (isMutation) Scope.WRITE else Scope.READ
    if (target == null || !caller.catalogClaimAllows(catalog, Scope.READ)) {
        val refusal = HoglakeException.NotFound("namespace")
        countRefusal(service, service.clientClass(call), caller, match, refusal, enforced = true)
        call.respondRefusal(refusal)
        return
    }
    if (isMutation && (!grants.writable || !caller.catalogClaimAllows(catalog, Scope.WRITE))) {
        val refusal = HoglakeException.Forbidden("access denied")
        countRefusal(service, service.clientClass(call), caller, match, refusal, enforced = true)
        call.respondRefusal(refusal)
        return
    }
    val decision =
        AuthDecision.ByNamespace(
            catalog = catalog,
            namespace = namespace ?: "",
            required = requiredScope,
        )
    call.attributes.put(LocalOnlySelectionKey, LocalOnlySelection.of(target, decision))
}

internal suspend fun ApplicationCall.respondRefusal(failure: HoglakeException) {
    val (status, body) = errorBody(failure)
    if (failure is HoglakeException.Unauthenticated) {
        response.header(HttpHeaders.WWWAuthenticate, bearerChallenge(failure))
    }
    // respond() from a plugin's Plugins phase: the handler never runs, so the
    // refusal is the whole response. The detail stays in the log — the client
    // gets the reason code and nothing that describes the parser.
    AuthLog.info { "refusing ${request.httpMethod.value} ${request.path()}: ${failure.message}" }
    respond(status, body)
}

private suspend fun ApplicationCall.respondMethodNotAllowed(allowed: Set<HttpMethod>) {
    val methods = (allowed + if (HttpMethod.Get in allowed) setOf(HttpMethod.Head) else emptySet())
    response.header(HttpHeaders.Allow, methods.joinToString(", ") { it.value })
    respond(
        HttpStatusCode.MethodNotAllowed,
        ApiErrorDto(error = "method_not_allowed", detail = "${request.httpMethod.value} is not served on this path"),
    )
}

/**
 * Which kind of client sent a request, for the `client` metric label.
 *
 * The enforce flip is gated on zero refusals PER CLIENT CLASS — the Trino
 * connector, the SDKs, the console, the scrape, an issuer's provisioner — and
 * an unauthenticated request has no identity to label it by, so the class comes
 * from `User-Agent`. A closed set rather than the raw header: the header is
 * caller-chosen, and a free-text label is a cardinality attack. The set is the
 * built-in generic clients below plus the product tokens a deployment names in
 * `HOGLAKE_AUTH_CLIENT_CLASSES` ([extra]), each its own label, so an issuer's
 * own client (its provisioner, say) is counted by name without this code
 * knowing any issuer. Anything unrecognised is `other`, which is itself a
 * signal worth chasing before a flip.
 */
internal fun clientClass(
    call: ApplicationCall,
    extra: Set<String> = emptySet(),
): String = clientClass(call.request.headers[HttpHeaders.UserAgent], extra)

/** [clientClass] of a raw `User-Agent` value. */
internal fun clientClass(
    userAgent: String?,
    extra: Set<String> = emptySet(),
): String {
    val ua = userAgent?.trim()?.lowercase()?.takeIf { it.isNotEmpty() } ?: return "none"
    // The product token: `name/1.2 (comment)` names `name`.
    val product = ua.substringBefore(' ').substringBefore('/')
    if (product in extra) return product
    return CLIENT_CLASSES.firstOrNull { (prefix, _) -> ua.startsWith(prefix) }?.second ?: "other"
}

/** The labels [clientClass] reserves for itself; a configured class may not reuse them. */
internal val RESERVED_CLIENT_CLASSES = setOf("none", "other")

private val CLIENT_CLASSES =
    listOf(
        "trino" to "trino",
        "pyhoglake" to "pyhoglake",
        "python-requests" to "pyhoglake",
        "python-httpx" to "pyhoglake",
        "hedgerow" to "hedgerow",
        "duckdb" to "duckdb",
        // A mount Client forwarding a reader's request to its Host (store/MountHostClient.kt).
        "hoglake-server" to "hoglake",
        // Go's default client: a Go service that sets no User-Agent of its own.
        "go-http-client" to "go",
        "prometheus" to "prometheus",
        "kube-probe" to "probe",
        "mozilla" to "browser",
        "curl" to "curl",
    )

internal fun countRefusal(
    service: AuthService,
    client: String,
    caller: Caller?,
    match: RouteMatch?,
    failure: HoglakeException,
    /** Whether the refusal was answered, which `warn` does for scoped callers too: the audit says what happened. */
    enforced: Boolean,
    /** The catalog that was refused, when it is not the path's: the name a handler asked the store for. */
    catalog: String? = match?.catalog,
    /** Where it was decided, when not by the plugin or a gate (StoreEntitlement.kt's two checks). Audit detail only. */
    at: String? = null,
) {
    val outcome =
        when (failure) {
            is HoglakeException.Unauthenticated ->
                if (failure.reason == JwtViolation.NO_TOKEN) "missing" else "invalid"
            is HoglakeException.Forbidden, is HoglakeException.InsufficientScope -> "forbidden"
            is HoglakeException.NotFound -> "not_entitled"
            else -> "other"
        }
    Metrics.authRequest(service.mode.wire, service.listener, outcome, client)
    if (failure is HoglakeException.Forbidden || failure is HoglakeException.InsufficientScope) {
        Metrics.authDenial(catalog ?: "", match?.requirement?.wire() ?: "", outcome)
    }
    Audit.event(
        action = "auth_refused",
        catalog = catalog,
        obj = null,
        outcome = if (enforced) "refused" else "warn_allowed",
        detail =
            "${failure::class.simpleName}: ${failure.message} pattern=${match?.pattern} " +
                "listener=${service.listener}" + (at?.let { " at=$it" } ?: ""),
        actor = caller?.actor,
        tenant = caller?.orgId,
    )
}

/** Turn a denial into the exception whose status the wire contract documents. */
private fun failureFor(
    decision: AuthDecision,
    match: RouteMatch?,
): HoglakeException? =
    when (decision) {
        is AuthDecision.Allow -> null
        is AuthDecision.Unauthenticated -> HoglakeException.Unauthenticated(JwtViolation.NO_TOKEN, decision.reason)
        // 404, not 403: an unentitled tenant must not learn that the catalog exists.
        // The wording matches a genuinely missing catalog on purpose.
        is AuthDecision.UnknownCatalog -> unknownCatalog(decision.catalog)
        is AuthDecision.InsufficientScope -> insufficientScope(decision.catalog, decision.required, match)
        is AuthDecision.NotPredicated ->
            HoglakeException.Forbidden(
                "a scoped credential cannot use route ${decision.pattern} on '${decision.catalog}'",
            )
        // Only reached with no namespace gate installed: a wiring bug, refused.
        is AuthDecision.ByNamespace ->
            HoglakeException.Forbidden(
                "a scoped credential cannot use route ${match?.pattern ?: "?"} on '${decision.catalog}'",
            )
        is AuthDecision.ByBody ->
            HoglakeException.Forbidden(
                "a scoped credential cannot use route ${match?.pattern ?: "?"} on '${decision.catalog}'",
            )
    }

/** The one answer for a catalog the caller's token does not name, from the plugin and from the store. */
internal fun unknownCatalog(catalog: String): HoglakeException =
    HoglakeException.NotFound("catalog '$catalog' not found")

/** The one answer for a catalog the token names without the scope the route asks for, likewise. */
internal fun insufficientScope(
    catalog: String,
    required: Scope,
    match: RouteMatch?,
): HoglakeException =
    HoglakeException.Forbidden(
        "this credential does not hold '${required.wire}' on '$catalog' (route ${match?.pattern ?: "?"})",
    )

/**
 * Present on a call that went on after a refusal was counted for it: by the
 * plugin, which let it through under `warn`, or by the store's check. The
 * store counts a refusal only when this is absent, so a request adds at most
 * one.
 */
internal val RefusalCountedKey = AttributeKey<Unit>("HoglakeAuthRefusalCounted")

/**
 * The refusal recorded and allowed through under `warn` mode, so static-credential
 * backend paths (which do not forward the caller JWT to the database) can still
 * enforce the caller's scope before issuing a database-authority request.
 */
internal val WarnRefusalKey = AttributeKey<HoglakeException>("HoglakeAuthWarnRefusal")

/** The route table's match for this request's path, as the plugin decided on it. Absent for an unlisted path. */
internal val RouteMatchKey = AttributeKey<RouteMatch>("HoglakeAuthRouteMatch")

private fun Requirement.wire(): String = scopeOrNull()?.wire ?: name.lowercase()

/**
 * The bearer credential, per RFC 6749 §2.1: `Authorization: Bearer <token>`.
 *
 * The scheme is matched case-insensitively because the RFC says it is; the token
 * itself must contain no whitespace, which for a compact JWS is a free structural
 * check that rejects a header like `Bearer a b` before the parser sees it.
 */
private fun bearerToken(call: ApplicationCall): String? =
    call.request.headers[HttpHeaders.Authorization]?.let(::bearerToken)

internal fun readOnlyOperatorBearer(authorization: List<String>?): String? =
    authorization?.singleOrNull()?.let(::bearerToken)

private fun bearerToken(header: String): String? {
    val trimmed = header.trim()
    if (trimmed.length < 8) return null
    if (!trimmed.regionMatches(0, "bearer ", 0, 7, ignoreCase = true)) return null
    val token = trimmed.substring(7).trim()
    if (token.isEmpty() || token.any(Char::isWhitespace)) return null
    return token
}

/**
 * The RFC 6750 §3 challenge for a 401: the scheme and the closed reason code,
 * and no `error_description` — that field would put our prose in a header a
 * proxy may log. ONE builder for both 401 paths (this plugin and
 * ErrorMapping's), so adding `scope=` later changes both or neither.
 */
fun bearerChallenge(failure: HoglakeException.Unauthenticated): String = "Bearer error=\"${failure.reason}\""

internal val AuthServiceKey = AttributeKey<AuthService>("HoglakeAuthService")

/**
 * Install the plugin with [service] bound to the application.
 *
 * The service rides an application attribute rather than the plugin's own config
 * so the plugin stays a `val` — a single object, installed the same way twice,
 * holding no per-application state that a second test application could inherit.
 */
fun Application.installAuth(service: AuthService) = installAuth(service, null)

internal fun Application.installAuth(
    service: AuthService,
    readSessionConfig: ReadSessionConfig?,
) {
    if (readSessionConfig != null) {
        require(service.mode == AuthMode.ENFORCE && (!service.tenantOnly || readSessionConfig.servedOnly)) {
            "read session requires the enforcing API listener, or served routes only on the public listener"
        }
        attributes.put(ReadSessionConfigKey, readSessionConfig)
    }
    attributes.put(AuthServiceKey, service)
    install(HoglakeAuth)
}

private val AuthLog = KotlinLogging.logger("com.posthog.hoglake.auth")
