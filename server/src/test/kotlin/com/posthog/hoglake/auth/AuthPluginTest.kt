package com.posthog.hoglake.auth

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.observability.REQUEST_ID_HEADER
import com.posthog.hoglake.observability.RequestId
import io.ktor.client.request.get
import io.ktor.client.request.head
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.put
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.Application
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import java.security.KeyPair
import java.security.interfaces.ECPublicKey

/**
 * The plugin end to end, through Ktor's test host.
 *
 * The routes registered here are the REAL paths the policy table names, wired to
 * the thinnest possible handlers: the point is to observe what the pipeline does
 * BEFORE a handler runs, which is why several assertions are about a handler that
 * would have answered 200 having never been reached.
 */
class AuthPluginTest {
    private val pair: KeyPair = TestTokens.keyPair()
    private val now = 2_000_000_000L

    @AfterEach
    fun unbindMetrics() = Metrics.clear()

    private fun service(mode: AuthMode): AuthService =
        if (mode == AuthMode.OFF) {
            AuthService(mode, null)
        } else {
            AuthService(
                mode,
                JwtVerifier(
                    TestTokens.ISSUER,
                    TestTokens.AUDIENCE,
                    StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                ) { now },
            )
        }

    /**
     * A miniature server: the auth plugin, the wire JSON, and one handler per
     * interesting shape of route. `whoami` echoes the resolved actor so a test
     * can see whether a caller was attached at all.
     */
    private fun Application.harness(mode: AuthMode) = harness(service(mode))

    private fun Application.harness(service: AuthService) {
        installAuth(service)
        install(ContentNegotiation) { jackson { configureHoglakeWire() } }
        routing {
            get("/livez") { call.respondText("ok") }
            get("/v1/catalogs") { call.respondText(call.hoglakeAuth.actorOrNull ?: "anonymous") }
            // PUBLIC in the table, so it is reachable in every mode: echoes which
            // of the three states the plugin landed on.
            get("/v1/info") { call.respondText(call.hoglakeAuth::class.simpleName ?: "?") }
            get("/v1/catalogs/{catalog}") { call.respondText("catalog") }
            post("/v1/catalogs/{catalog}/commit") { call.respondText("committed") }
            post("/v1/catalogs/{catalog}/maintenance/compact") { call.respondText("compacted") }
            post("/v1/catalogs") { call.respondText("created") }
            get("/v1/database/health") { call.respondText("health") }
        }
    }

    private fun token(claims: String = TestTokens.tenantClaims()) = TestTokens.mint(pair, claims)

    // ---- scoped tokens ------------------------------------------------------

    private fun scopedService(mode: AuthMode) =
        AuthService(
            mode,
            JwtVerifier(
                TestTokens.ISSUER,
                TestTokens.AUDIENCE,
                StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                predicateFields = setOf("team_id"),
            ) { 1_700_000_100L },
        )

    @Test
    fun `a scoped token may list its catalogs but not open one, even under warn`() =
        testApplication {
            application { harness(scopedService(AuthMode.WARN)) }
            val scoped = "Bearer ${token(TestTokens.scopedClaims())}"
            val list = client.get("/v1/catalogs") { header(HttpHeaders.Authorization, scoped) }
            assertThat(list.status).isEqualTo(HttpStatusCode.OK)
            assertThat(list.bodyAsText()).isEqualTo("hlc_team")
            for (path in listOf("/v1/catalogs/lake")) {
                val r = client.get(path) { header(HttpHeaders.Authorization, scoped) }
                assertThat(r.status).describedAs(path).isEqualTo(HttpStatusCode.Forbidden)
                assertThat(r.bodyAsText()).contains("scoped credential")
            }
            // A body-scoped route with no namespace gate (so no lookups for its
            // handler) is refused by the plugin.
            val commit = client.post("/v1/catalogs/lake/commit") { header(HttpHeaders.Authorization, scoped) }
            assertThat(commit.status).isEqualTo(HttpStatusCode.Forbidden)
            // Another catalog is still a 404, as for a tenant.
            assertThat(client.get("/v1/catalogs/other") { header(HttpHeaders.Authorization, scoped) }.status)
                .isEqualTo(HttpStatusCode.NotFound)
            // An invalid scoped token is no caller at all: warn lets an
            // anonymous request through as it always has, enforce refuses it.
            val bad = "Bearer ${token(TestTokens.scopedClaims(prd = null))}"
            assertThat(client.get("/v1/catalogs/lake") { header(HttpHeaders.Authorization, bad) }.status)
                .isEqualTo(HttpStatusCode.OK)
        }

    @Test
    fun `a scoped refusal under warn is audited as refused, because it was`() {
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val audit =
            org.slf4j.LoggerFactory.getLogger(
                com.posthog.hoglake.observability.Audit.LOGGER_NAME,
            ) as ch.qos.logback.classic.Logger
        audit.addAppender(capture)
        try {
            testApplication {
                application {
                    installAuth(scopedService(AuthMode.WARN))
                    installNamespaceGate(containedNamespace = { _, _ -> null }) { _, _ -> null }
                    install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                    routing {
                        get("/v1/catalogs/{catalog}") { call.respondText("catalog") }
                        get("/v1/catalogs/{catalog}/namespaces/{namespace}") { call.respondText("served") }
                    }
                }
                val scoped = "Bearer ${token(TestTokens.scopedClaims())}"
                // Refused by the plugin (no predicate) and by the gate (404).
                for (path in listOf("/v1/catalogs/lake", "/v1/catalogs/lake/namespaces/team_9")) {
                    capture.list.clear()
                    client.get(path) { header(HttpHeaders.Authorization, scoped) }
                    val line = capture.list.single { it.formattedMessage.startsWith("auth_refused ") }
                    assertThat(line.formattedMessage).describedAs(path).isEqualTo("auth_refused refused")
                }
                // A tenant's refusal under warn is still let through, and says so.
                capture.list.clear()
                client.get("/v1/catalogs/other") { header(HttpHeaders.Authorization, "Bearer ${token()}") }
                assertThat(capture.list.single { it.formattedMessage.startsWith("auth_refused ") }.formattedMessage)
                    .isEqualTo("auth_refused warn_allowed")
            }
        } finally {
            audit.detachAppender(capture)
        }
    }

    @Test
    fun `with no namespace gate installed, a namespaced read is refused, not let through`() =
        testApplication {
            application {
                installAuth(scopedService(AuthMode.WARN))
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                routing { get("/v1/catalogs/{catalog}/namespaces/{namespace}") { call.respondText("served") } }
            }
            val r =
                client.get("/v1/catalogs/lake/namespaces/team_42") {
                    header(HttpHeaders.Authorization, "Bearer ${token(TestTokens.scopedClaims())}")
                }
            assertThat(r.status).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(r.bodyAsText()).doesNotContain("served")
        }

    @Test
    fun `the gate lets through only a namespace whose value the caller holds`() =
        testApplication {
            application {
                installAuth(scopedService(AuthMode.WARN))
                // No upload claim reaches these routes, so the claim lookup answers nothing.
                installNamespaceGate(containedNamespace = { _, _ -> null }) { _, ns ->
                    when (ns) {
                        "team_42" -> com.posthog.hoglake.model.NamespaceContainment("team_id", 42)
                        "team_9" -> com.posthog.hoglake.model.NamespaceContainment("team_id", 9)
                        else -> null
                    }
                }
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                routing { get("/v1/catalogs/{catalog}/namespaces/{namespace}") { call.respondText("served") } }
            }
            val scoped = "Bearer ${token(TestTokens.scopedClaims())}"
            val own = client.get("/v1/catalogs/lake/namespaces/team_42") { header(HttpHeaders.Authorization, scoped) }
            assertThat(own.bodyAsText()).isEqualTo("served")
            for (ns in listOf("team_9", "main")) {
                val r = client.get("/v1/catalogs/lake/namespaces/$ns") { header(HttpHeaders.Authorization, scoped) }
                assertThat(r.status).describedAs(ns).isEqualTo(HttpStatusCode.NotFound)
                assertThat(r.bodyAsText()).describedAs(ns).doesNotContain("served")
            }
        }

    @Test
    fun `under enforce a scoped token is refused the same way, and a bad one is a 401`() =
        testApplication {
            application { harness(scopedService(AuthMode.ENFORCE)) }
            val scoped = "Bearer ${token(TestTokens.scopedClaims())}"
            assertThat(client.get("/v1/catalogs/lake") { header(HttpHeaders.Authorization, scoped) }.status)
                .isEqualTo(HttpStatusCode.Forbidden)
            val bad =
                client.get("/v1/catalogs/lake") {
                    header(HttpHeaders.Authorization, "Bearer ${token(TestTokens.scopedClaims(prd = null))}")
                }
            assertThat(bad.status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(bad.headers[HttpHeaders.WWWAuthenticate]).contains(JwtViolation.INVALID_PREDICATE)
        }

    // ---- the public listener (HOGLAKE_PUBLIC_PORT) -------------------------

    @Test
    fun `the public listener enforces even where the instance only warns`() =
        testApplication {
            val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
            Metrics.bind(registry)
            // MUTATION: make forPublicListener keep the instance's own mode and
            // these anonymous calls are let through under warn.
            application { harness(service(AuthMode.WARN).forPublicListener()) }
            assertThat(client.get("/v1/catalogs").status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(client.post("/v1/catalogs/lake/commit").status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(client.post("/v1/catalogs").status).isEqualTo(HttpStatusCode.Unauthorized)
            val tenant =
                client.get("/v1/catalogs") { header(HttpHeaders.Authorization, "Bearer ${token()}") }
            assertThat(tenant.status).isEqualTo(HttpStatusCode.OK)
            assertThat(tenant.bodyAsText()).isEqualTo("client:hedgerow-prod")
            assertThat(client.get("/livez").status).isEqualTo(HttpStatusCode.OK)
            // Its refusals are counted apart from the API port's enforce gate.
            assertThat(registry.scrape()).contains("listener=\"public\"").doesNotContain("listener=\"api\"")
        }

    @Test
    fun `the public listener refuses an operator token that verifies`() =
        testApplication {
            application { harness(service(AuthMode.ENFORCE).forPublicListener()) }
            val operator = "Bearer ${token(TestTokens.operatorClaims())}"
            val compact =
                client.post(
                    "/v1/catalogs/lake/maintenance/compact",
                ) { header(HttpHeaders.Authorization, operator) }
            assertThat(compact.status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(compact.headers[HttpHeaders.WWWAuthenticate]).contains("invalid_token")
            assertThat(client.get("/v1/database/health") { header(HttpHeaders.Authorization, operator) }.status)
                .isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(client.get("/v1/catalogs") { header(HttpHeaders.Authorization, operator) }.status)
                .isEqualTo(HttpStatusCode.Unauthorized)
            // A PUBLIC route still answers, with no caller attached.
            assertThat(client.get("/v1/info") { header(HttpHeaders.Authorization, operator) }.bodyAsText())
                .isEqualTo("Anonymous")
        }

    @Test
    fun `the API listener still honours the operator token the public one refuses`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val operator = "Bearer ${token(TestTokens.operatorClaims())}"
            assertThat(
                client.post(
                    "/v1/catalogs/lake/maintenance/compact",
                ) { header(HttpHeaders.Authorization, operator) }.status,
            )
                .isEqualTo(HttpStatusCode.OK)
        }

    @Test
    fun `there is no public listener without a verifier`() {
        assertThatThrownBy { service(AuthMode.OFF).forPublicListener() }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("HOGLAKE_PUBLIC_PORT")
    }

    // ---- off -------------------------------------------------------------

    @Test
    fun `off mode resolves nothing, so every surface answers as it does today`() =
        testApplication {
            application { harness(AuthMode.OFF) }
            assertThat(client.get("/v1/catalogs").bodyAsText()).isEqualTo("anonymous")
            assertThat(client.get("/v1/database/health").status).isEqualTo(HttpStatusCode.OK)
            assertThat(client.post("/v1/catalogs").bodyAsText()).isEqualTo("created")
        }

    @Test
    fun `off is a state of its own, not an anonymous one`() =
        testApplication {
            application { harness(AuthMode.OFF) }
            // The distinction the /v1/info totals regression turned on: under
            // `off` the request is unauthenticated by configuration and every
            // surface must behave as it did before auth existed.
            assertThat(client.get("/v1/info").bodyAsText()).isEqualTo("Off")
        }

    // ---- enforce ---------------------------------------------------------

    @Test
    fun `a request with no token gets a 401 and a bearer challenge`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val response = client.get("/v1/catalogs")
            assertThat(response.status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(response.headers[HttpHeaders.WWWAuthenticate]).isEqualTo("Bearer error=\"invalid_request\"")
            assertThat(response.bodyAsText()).contains("invalid_request")
        }

    @Test
    fun `a refusal carries the request id that the server logged it against`() =
        testApplication {
            // RequestId is installed BEFORE auth in App.module, and this is why:
            // auth refuses by responding from inside its own interceptor, so a
            // plugin installed after it runs on a call whose response is already
            // built. Without the ordering, a customer reporting "I got a 401 at
            // 14:07" cannot be joined to the server's record of it.
            application {
                install(RequestId)
                harness(AuthMode.ENFORCE)
            }
            val refused = client.get("/v1/catalogs")
            assertThat(refused.status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(refused.headers[REQUEST_ID_HEADER]).isNotNull()

            // And a request that never reaches a handler is still attributable.
            val allowed =
                client.get("/v1/catalogs") {
                    header(HttpHeaders.Authorization, "Bearer ${token()}")
                }
            assertThat(allowed.status).isEqualTo(HttpStatusCode.OK)
            assertThat(allowed.headers[REQUEST_ID_HEADER]).isNotNull()
            assertThat(allowed.headers[REQUEST_ID_HEADER]).isNotEqualTo(refused.headers[REQUEST_ID_HEADER])
        }

    @Test
    fun `a token that does not verify gets a 401 naming the reason`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val response =
                client.get("/v1/catalogs") {
                    header(
                        HttpHeaders.Authorization,
                        "Bearer ${TestTokens.mint(TestTokens.keyPair(), TestTokens.tenantClaims())}",
                    )
                }
            assertThat(response.status).isEqualTo(HttpStatusCode.Unauthorized)
            assertThat(response.bodyAsText()).contains("invalid_signature")
        }

    @Test
    fun `a tenant reaches its own catalog and the actor is attached`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val response = client.get("/v1/catalogs") { header(HttpHeaders.Authorization, "Bearer ${token()}") }
            assertThat(response.status).isEqualTo(HttpStatusCode.OK)
            assertThat(response.bodyAsText()).isEqualTo("client:hedgerow-prod")
        }

    @Test
    fun `a tenant asking about another catalog gets 404, not 403`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val response =
                client.get("/v1/catalogs/their-lake") { header(HttpHeaders.Authorization, "Bearer ${token()}") }
            // Indistinguishable from a catalog that does not exist — that is the
            // property, not an accident of the fixture.
            assertThat(response.status).isEqualTo(HttpStatusCode.NotFound)
        }

    @Test
    fun `a reader cannot commit, and the 403 is a scope shortfall not a denial`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val auth = "Bearer ${token(TestTokens.tenantClaims(catalogs = mapOf("lake" to listOf("read"))))}"
            val response = client.post("/v1/catalogs/lake/commit") { header(HttpHeaders.Authorization, auth) }
            assertThat(response.status).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(response.bodyAsText()).contains("forbidden")
        }

    @Test
    fun `a writer commits but cannot compact`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val auth = "Bearer ${token(TestTokens.tenantClaims(catalogs = mapOf("lake" to listOf("write"))))}"
            assertThat(client.post("/v1/catalogs/lake/commit") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.OK)
            assertThat(
                client.post("/v1/catalogs/lake/maintenance/compact") { header(HttpHeaders.Authorization, auth) }.status,
            )
                .isEqualTo(HttpStatusCode.Forbidden)
        }

    @Test
    fun `a tenant cannot reach an operator-only surface even as admin`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val auth = "Bearer ${token(TestTokens.tenantClaims(catalogs = mapOf("lake" to listOf("admin"))))}"
            assertThat(client.get("/v1/database/health") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.Forbidden)
            assertThat(client.post("/v1/catalogs") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.Forbidden)
        }

    @Test
    fun `an operator reaches everything`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val auth = "Bearer ${token(TestTokens.operatorClaims())}"
            assertThat(client.get("/v1/database/health") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.OK)
            assertThat(client.get("/v1/catalogs/any-catalog") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.OK)
        }

    @Test
    fun `a catalog-bound operator is an operator on its catalog and a stranger everywhere else`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val claims = TestTokens.operatorClaims().dropLast(1) + ""","org":"org-1","cat":{"lake":["admin"]}}"""
            val auth = "Bearer ${token(claims)}"
            assertThat(client.get("/v1/catalogs/lake") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.OK)
            val compact =
                client.post("/v1/catalogs/lake/maintenance/compact") { header(HttpHeaders.Authorization, auth) }
            assertThat(compact.status).isEqualTo(HttpStatusCode.OK)
            // Another catalog is a 404, as it is for a tenant: not a 403 that confirms it exists.
            assertThat(client.get("/v1/catalogs/other") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.NotFound)
            // The fleet routes are closed to it.
            assertThat(client.get("/v1/database/health") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.Forbidden)
            // Provisioning reaches the handler, which holds the body's name to the binding (StoreEntitlementRoutesTest).
            assertThat(client.post("/v1/catalogs") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.OK)
        }

    @Test
    fun `public routes stay public, even with a stale credential attached`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            assertThat(client.get("/livez").status).isEqualTo(HttpStatusCode.OK)
            // A probe behind a browser cookie must not start failing.
            assertThat(client.get("/livez") { header(HttpHeaders.Authorization, "Bearer not-a-token") }.status)
                .isEqualTo(HttpStatusCode.OK)
        }

    @Test
    fun `a path with no rule is refused rather than served`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            // Nothing registered this path, so under `enforce` the plugin's
            // deny-by-default is what the caller meets — and that is the point:
            // adding a route without a table entry must fail closed.
            assertThat(client.get("/v1/invented").status).isEqualTo(HttpStatusCode.Unauthorized)
        }

    // ---- warn ------------------------------------------------------------

    @Test
    fun `warn mode refuses nothing but counts what enforce would have refused`() =
        testApplication {
            val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
            Metrics.bind(registry)
            application { harness(AuthMode.WARN) }

            assertThat(client.get("/v1/catalogs").status).isEqualTo(HttpStatusCode.OK)
            assertThat(client.get("/v1/catalogs").bodyAsText()).isEqualTo("anonymous")
            assertThat(client.get("/v1/info").bodyAsText()).isEqualTo("Anonymous")
            assertThat(client.post("/v1/catalogs/lake/maintenance/compact").status).isEqualTo(HttpStatusCode.OK)
            // A token that does not even parse — the other half of the burn-in
            // checklist, and a different counter value on purpose.
            assertThat(client.get("/v1/catalogs") { header(HttpHeaders.Authorization, "Bearer garbage") }.status)
                .isEqualTo(HttpStatusCode.OK)

            val counters = registry.scrape()
            assertThat(counters).contains("hoglake_auth_requests_total")
            assertThat(counters).contains("outcome=\"missing\"")
            assertThat(counters).contains("outcome=\"invalid\"")
            assertThat(counters).contains("listener=\"api\"")
        }

    @Test
    fun `warn mode still attaches a caller whose token verified`() =
        testApplication {
            application { harness(AuthMode.WARN) }
            val response = client.get("/v1/catalogs") { header(HttpHeaders.Authorization, "Bearer ${token()}") }
            // The burn-in period has to produce the attribution `enforce` will
            // rely on, so a good token is honoured even while refusals are not.
            assertThat(response.bodyAsText()).isEqualTo("client:hedgerow-prod")
        }

    // ---- the policy and the router agree -----------------------------------

    /**
     * The property normalisation exists for: on every request a handler serves,
     * the catalog the POLICY authorized is the catalog the ROUTER resolved. Both
     * are read server-side from the same request, so whatever the client or the
     * test host does to the path, the comparison is of what the server saw.
     */
    @Test
    fun `the policy authorizes exactly the catalog the router serves`() =
        testApplication {
            application {
                installAuth(service(AuthMode.OFF))
                routing {
                    val echo: suspend io.ktor.server.routing.RoutingContext.() -> Unit = {
                        val policy = AuthPolicy.match(call.request.httpMethod, call.request.path())?.catalog
                        call.respondText("${call.parameters["catalog"]}|$policy")
                    }
                    get("/v1/catalogs/{catalog}", echo)
                    get("/v1/catalogs/{catalog}/namespaces", echo)
                    post("/v1/catalogs/{catalog}/commit", echo)
                }
            }
            val paths =
                listOf(
                    "/v1/catalogs/lake",
                    "/v1/catalogs/lake/",
                    "/v1//catalogs//lake",
                    "/v1/catalogs/la%6Be",
                    "/v1/catalogs/lake%2Fx",
                    "/v1/catalogs/LAKE",
                    "/v1/catalogs/lake/namespaces",
                    "/v1/catalogs/lake/namespaces/",
                    "/v1/%63atalogs/lake",
                    "/v1/catalogs/lake/%6Eamespaces",
                    "/v1/catalogs/lake;x",
                )
            var served = 0
            for (path in paths) {
                val response = client.get(path)
                if (response.status != HttpStatusCode.OK) continue
                served++
                val (router, policy) = response.bodyAsText().split('|')
                assertThat(policy).describedAs("policy vs router on $path").isEqualTo(router)
            }
            val commit = client.post("/v1/catalogs/la%6Be/%63ommit")
            if (commit.status == HttpStatusCode.OK) {
                val (router, policy) = commit.bodyAsText().split('|')
                assertThat(policy).isEqualTo(router)
            }
            // Not vacuous: the plain path and at least one encoded variant served.
            assertThat(served).isGreaterThanOrEqualTo(2)
        }

    @Test
    fun `an encoded spelling of the caller's own catalog is served, and of another is 404`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val auth = "Bearer ${token()}"
            assertThat(client.get("/v1/catalogs/la%6Be") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.OK)
            assertThat(client.get("/v1/catalogs/their%2Dlake") { header(HttpHeaders.Authorization, auth) }.status)
                .isEqualTo(HttpStatusCode.NotFound)
        }

    @Test
    fun `a head probe is not refused as unauthenticated under enforce`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            assertThat(client.head("/livez").status).isNotEqualTo(HttpStatusCode.Unauthorized)
        }

    @Test
    fun `an unlisted method on a listed path is a 405 with an allow header, not a 401`() =
        testApplication {
            application { harness(AuthMode.ENFORCE) }
            val response = client.put("/livez")
            assertThat(response.status).isEqualTo(HttpStatusCode.MethodNotAllowed)
            assertThat(response.headers[HttpHeaders.Allow]).isEqualTo("GET, HEAD")
            assertThat(client.post("/v1/nothing-here").status).isEqualTo(HttpStatusCode.Unauthorized)
        }
}
