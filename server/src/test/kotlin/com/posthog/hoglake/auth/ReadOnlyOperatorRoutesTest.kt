package com.posthog.hoglake.auth

import com.posthog.hoglake.Config
import com.posthog.hoglake.SecretString
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.store.CatalogStoreSelector
import io.ktor.client.request.header
import io.ktor.client.request.request
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.response.respondText
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.security.interfaces.ECPublicKey

class ReadOnlyOperatorRoutesTest {
    private val keys = TestTokens.keyPair()
    private val profile = TestTokens.mint(keys, TestTokens.readOnlyOperatorClaims())
    private val verifier =
        JwtVerifier(
            TestTokens.ISSUER,
            TestTokens.AUDIENCE,
            StaticSigningKeys(TestTokens.KID, keys.public as ECPublicKey),
            predicateFields = setOf("team_id"),
            readOnlyOperatorAudience = TestTokens.CONSOLE_AUDIENCE,
        ) { 1_700_000_100L }

    @Test
    fun `multiple authorization fields cannot select a credential`() {
        assertThat(readOnlyOperatorBearer(listOf("Bearer $profile"))).isEqualTo(profile)
        assertThat(readOnlyOperatorBearer(listOf("Bearer $profile", "Bearer other"))).isNull()
    }

    @Test
    fun `new operator routes require explicit read-only approval`() {
        val caller = verifier.verify(profile)
        val route = RouteMatch(Requirement.OPERATOR, null, "/v1/new-operator-read", method = HttpMethod.Get)
        assertThat(AuthPolicy.authorize(caller, route)).isInstanceOf(AuthDecision.InsufficientScope::class.java)
    }

    @Test
    fun `the profile rejects multiple audiences and downstream claims`() {
        val base = TestTokens.readOnlyOperatorClaims()

        val unexpected =
            mapOf(
                "rtg" to "{}",
                "org" to "\"example\"",
                "dlg" to "false",
                "prd" to "{}",
                "storage" to "{}",
            )
        val extraClaims = unexpected.map { (key, value) -> base.dropLast(1) + ",\"$key\":$value}" }
        for (claims in extraClaims) {
            assertThatThrownBy { verifier.verify(TestTokens.mint(keys, claims)) }
                .isInstanceOfSatisfying(JwtViolation::class.java) {
                    assertThat(it.reason).isEqualTo(JwtViolation.MALFORMED)
                }
        }
    }

    @Test
    fun `only opted-in API targets accept the profile with the same issuer and key`(
        @TempDir dir: Path,
    ) {
        val key = LocalSigningKey.generate()
        val issuer = LocalIssuer(key, TestTokens.ISSUER)
        val jwks = Files.writeString(dir.resolve("jwks.json"), key.publicJwks()).toString()
        val profile = issuer.readOnlyOperator("user:123", "console", 60, TestTokens.CONSOLE_AUDIENCE)
        val machine = issuer.tenant("client", "org", mapOf("example" to Scope.READ), "sdk", 60)
        for (mode in AuthMode.entries) {
            for (optIn in listOf(false, true)) {
                val auth =
                    AuthService.fromConfig(
                        Config(
                            authMode = mode.wire,
                            authIssuer = TestTokens.ISSUER,
                            authJwksFile = if (mode == AuthMode.LOCAL) "" else jwks,
                            authSigningKey = SecretString(if (mode == AuthMode.LOCAL) key.encode() else ""),
                            authReadOnlyOperatorAudience = if (optIn) TestTokens.CONSOLE_AUDIENCE else "",
                        ),
                    )
                exercise(auth) {
                    val path = "/v1/catalogs/example"
                    for (marked in listOf(false, true)) {
                        val result =
                            client.request(path) {
                                if (marked) header(ReadOnlyOperator.REQUEST_HEADER, ReadOnlyOperator.KIND)
                                header(HttpHeaders.Authorization, "Bearer $profile")
                            }
                        val expected =
                            if (optIn && mode != AuthMode.OFF) HttpStatusCode.OK else HttpStatusCode.Unauthorized
                        assertThat(result.status).describedAs("$mode opt-in=$optIn marked=$marked").isEqualTo(expected)
                        if (!optIn && mode != AuthMode.OFF) {
                            assertThat(result.bodyAsText()).contains(JwtViolation.PROFILE_NOT_ENABLED)
                        }
                    }
                    val regular = client.request(path) { header(HttpHeaders.Authorization, "Bearer $machine") }
                    assertThat(regular.status).isEqualTo(HttpStatusCode.OK)
                    if (optIn) {
                        val incorrectKind =
                            issuer.tenant(
                                "client",
                                "org",
                                mapOf("example" to Scope.READ),
                                "sdk",
                                60,
                                audience = TestTokens.CONSOLE_AUDIENCE,
                            )
                        val result = client.request(path) { header(HttpHeaders.Authorization, "Bearer $incorrectKind") }
                        assertThat(result.status).isEqualTo(HttpStatusCode.Unauthorized)
                    }
                }
            }
        }
    }

    @Test
    fun `the dedicated audience never authorizes a machine token or a mixed audience`() =
        exercise(AuthService(AuthMode.WARN, verifier)) {
            val console = TestTokens.CONSOLE_AUDIENCE
            val base = TestTokens.readOnlyOperatorClaims()
            val wrongProfileForms =
                listOf(
                    TestTokens.readOnlyOperatorClaims(audience = TestTokens.AUDIENCE),
                    base.replace("\"$console\"", "[\"$console\"]"),
                    base.replace("\"$console\"", "[\"hoglake\",\"$console\"]"),
                )
            val operator = TestTokens.operatorClaims()
            val tenant = TestTokens.tenantClaims(catalogs = mapOf("example" to listOf("read")))
            val scoped = TestTokens.scopedClaims()
            val wrongKindForms =
                listOf(operator, tenant, scoped).flatMap { claims ->
                    listOf(
                        claims.replace(""""aud":"hoglake"""", """"aud":"$console""""),
                        claims.replace(""""aud":"hoglake"""", """"aud":["hoglake","$console"]"""),
                    ).onEach { assertThat(it).isNotEqualTo(claims) }
                }
            for (claims in wrongProfileForms + wrongKindForms) {
                val token = TestTokens.mint(keys, claims)
                assertThatThrownBy { verifier.verify(token) }
                    .isInstanceOfSatisfying(JwtViolation::class.java) {
                        assertThat(it.reason).isEqualTo(JwtViolation.WRONG_AUDIENCE)
                    }
                val result =
                    client.request("/v1/info") {
                        header(HttpHeaders.Authorization, "Bearer $token")
                    }
                assertThat(result.status).isEqualTo(HttpStatusCode.Unauthorized)
            }
        }

    @Test
    fun `configuration rejects audience collisions before auth starts`() {
        for (value in ReadSessionProfile.AUDIENCES + setOf("hoglake", "hoglite", "machine", "broker")) {
            assertThatThrownBy {
                Config(
                    authAudience = "machine",
                    storageBrokerAudience = "broker",
                    authReadOnlyOperatorAudience = " $value ",
                )
            }.isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining(ReadOnlyOperator.AUDIENCE_ENV)
        }
    }

    private fun exercise(
        auth: AuthService,
        assertions: suspend ApplicationTestBuilder.() -> Unit,
    ) = testApplication {
        application {
            installAuth(auth)
            install(ContentNegotiation) { jackson { configureHoglakeWire() } }
            routing {
                for (rule in AuthPolicy.rules) {
                    route(rule.pattern, rule.method) {
                        handle { call.respondText("handler") }
                    }
                }
            }
        }
        assertions()
    }

    @Test
    fun `the route table permits reads only in both warn and enforce`() {
        val readOperatorPaths =
            setOf("/metrics", "/v1/database/health", "/v1/maintenance/status", "/v1/maintenance/runs")
        for (mode in listOf(AuthMode.WARN, AuthMode.ENFORCE)) {
            exercise(AuthService(mode, verifier)) {
                for (rule in AuthPolicy.rules) {
                    val path = Regex("\\{[^}]+}").replace(rule.pattern, "example")
                    val allowed =
                        when (rule.requirement) {
                            Requirement.PUBLIC, Requirement.AUTHENTICATED -> true
                            Requirement.READ -> rule.pattern != "/v1/catalogs/{catalog}/table-creations/{operation}"
                            Requirement.OPERATOR -> rule.pattern in readOperatorPaths
                            else -> false
                        }
                    val response =
                        client.request(path) {
                            method = rule.method
                            header(HttpHeaders.Authorization, "Bearer $profile")
                        }
                    assertThat(response.status)
                        .describedAs("$mode ${rule.method} $path")
                        .isEqualTo(if (allowed) HttpStatusCode.OK else HttpStatusCode.Forbidden)
                    assertThat(response.bodyAsText()).contains(if (allowed) "handler" else "insufficient_scope")
                }
                val unmapped = client.request("/unmapped") { header(HttpHeaders.Authorization, "Bearer $profile") }
                assertThat(unmapped.status).isEqualTo(HttpStatusCode.Forbidden)
            }
        }
    }

    @Test
    fun `the profile header rejects missing and invalid credentials before public routes`() =
        exercise(AuthService(AuthMode.WARN, verifier)) {
            val expired = TestTokens.mint(keys, TestTokens.readOnlyOperatorClaims(exp = 1_700_000_000L))
            val wrongKey = TestTokens.mint(TestTokens.keyPair(), TestTokens.readOnlyOperatorClaims())
            val operator = TestTokens.mint(keys, TestTokens.operatorClaims())
            val scoped = TestTokens.mint(keys, TestTokens.scopedClaims())
            for (token in listOf(null, "not-a-token", expired, wrongKey, scoped, operator)) {
                val result =
                    client.request("/v1/info") {
                        header(ReadOnlyOperator.REQUEST_HEADER, ReadOnlyOperator.KIND)
                        token?.let { header(HttpHeaders.Authorization, "Bearer $it") }
                    }
                assertThat(result.status).isEqualTo(HttpStatusCode.Unauthorized)
                assertThat(result.bodyAsText()).doesNotContain("handler")
                if (token == null) assertThat(result.bodyAsText()).contains("invalid_request")
            }
            val duplicate =
                client.request("/v1/info") {
                    header(ReadOnlyOperator.REQUEST_HEADER, ReadOnlyOperator.KIND)
                    header(HttpHeaders.Authorization, "Bearer $profile")
                    header(HttpHeaders.Authorization, "Bearer $operator")
                }
            assertThat(duplicate.status).isEqualTo(HttpStatusCode.Unauthorized)

            val unmarkedExpired = client.request("/v1/info") { header(HttpHeaders.Authorization, "Bearer $expired") }
            assertThat(unmarkedExpired.status).isEqualTo(HttpStatusCode.Unauthorized)
            val unmarkedBad = client.request("/v1/info") { header(HttpHeaders.Authorization, "Bearer not-a-token") }
            assertThat(unmarkedBad.status).isEqualTo(HttpStatusCode.OK)
            assertThat(client.request("/v1/info").status).isEqualTo(HttpStatusCode.OK)
        }

    @Test
    fun `the public listener and off mode refuse the console profile`() {
        val api = AuthService(AuthMode.WARN, verifier)
        for (service in listOf(api.forPublicListener(), AuthService(AuthMode.OFF, null))) {
            exercise(service) {
                val result =
                    client.request("/v1/catalogs") {
                        header(ReadOnlyOperator.REQUEST_HEADER, ReadOnlyOperator.KIND)
                        header(HttpHeaders.Authorization, "Bearer $profile")
                    }
                assertThat(result.status).isEqualTo(HttpStatusCode.Unauthorized)
            }
        }
    }

    @Test
    fun `warn still admits ordinary tokens and missing credentials to legacy mutations`() =
        exercise(AuthService(AuthMode.WARN, verifier)) {
            val ordinary = TestTokens.mint(keys, TestTokens.tenantClaims(catalogs = mapOf("example" to listOf("read"))))
            for (token in listOf(null, ordinary, "unrelated-invalid")) {
                val result =
                    client.request("/v1/catalogs/example") {
                        method = HttpMethod.Delete
                        token?.let { header(HttpHeaders.Authorization, "Bearer $it") }
                    }
                assertThat(result.status).isEqualTo(HttpStatusCode.OK)
            }
        }

    @Test
    fun `a verified profile supplies no downstream token and refuses a missing PostgreSQL store`() =
        testApplication {
            application {
                installAuth(AuthService(AuthMode.WARN, verifier))
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                install(StatusPages) { installErrorMapping() }
                val selector = CatalogStoreSelector(null)
                routing {
                    route("/v1/catalogs/{catalog}", HttpMethod.Get) {
                        handle {
                            assertThat(call.hoglakeAuth.callerOrNull?.kind).isEqualTo(Caller.Kind.OPERATOR_READ_ONLY)
                            assertThat(call.verifiedBackendAuthority).isNull()
                            selector.forCatalog(call, "example")
                            call.respondText("handler")
                        }
                    }
                }
            }
            val result = client.request("/v1/catalogs/example") { header(HttpHeaders.Authorization, "Bearer $profile") }
            assertThat(result.status).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(result.bodyAsText()).contains("insufficient_scope", "requires PostgreSQL")
        }
}
