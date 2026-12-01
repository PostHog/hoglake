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

class ReadWriteOperatorRoutesTest {
    private val keys = TestTokens.keyPair()
    private val readOnlyProfile = TestTokens.mint(keys, TestTokens.readOnlyOperatorClaims())
    private val readWriteProfile = TestTokens.mint(keys, TestTokens.readWriteOperatorClaims())
    private val verifier =
        JwtVerifier(
            TestTokens.ISSUER,
            TestTokens.AUDIENCE,
            StaticSigningKeys(TestTokens.KID, keys.public as ECPublicKey),
            predicateFields = setOf("team_id"),
            readOnlyOperatorAudience = TestTokens.CONSOLE_AUDIENCE,
            readWriteOperatorAudience = TestTokens.CONSOLE_RW_AUDIENCE,
        ) { 1_700_000_100L }

    @Test
    fun `the read-write profile rejects unsupported claims and oversize tokens`() {
        val base = TestTokens.readWriteOperatorClaims()
        val unexpected =
            mapOf(
                "rtg" to "{}",
                "org" to "\"example\"",
                "dlg" to "false",
                "prd" to "{}",
                "storage" to "{}",
                "cat" to """{"example":["admin"]}""",
                "scope" to "\"hoglake:example:admin\"",
            )
        for ((key, value) in unexpected) {
            val claims = base.dropLast(1) + ",\"$key\":$value}"
            assertThatThrownBy { verifier.verify(TestTokens.mint(keys, claims)) }
                .isInstanceOfSatisfying(JwtViolation::class.java) {
                    assertThat(it.reason).isEqualTo(JwtViolation.MALFORMED)
                }
        }
        val oversizeClaims = base.dropLast(1) + ""","cli":"${"a".repeat(ReadWriteOperator.MAX_TOKEN_LENGTH)}"}"""
        assertThatThrownBy { verifier.verify(TestTokens.mint(keys, oversizeClaims)) }
            .isInstanceOfSatisfying(JwtViolation::class.java) {
                assertThat(it.reason).isEqualTo(JwtViolation.MALFORMED)
            }
    }

    @Test
    fun `only opted-in API targets accept the read-write profile with the same issuer and key`(
        @TempDir dir: Path,
    ) {
        val key = LocalSigningKey.generate()
        val issuer = LocalIssuer(key, TestTokens.ISSUER)
        val jwks = Files.writeString(dir.resolve("jwks.json"), key.publicJwks()).toString()
        val rwToken = issuer.readWriteOperator("user:123", "console", 60, TestTokens.CONSOLE_RW_AUDIENCE)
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
                            authReadWriteOperatorAudience = if (optIn) TestTokens.CONSOLE_RW_AUDIENCE else "",
                        ),
                    )
                exercise(auth) {
                    val path = "/v1/catalogs/example"
                    for (marked in listOf(false, true)) {
                        val result =
                            client.request(path) {
                                if (marked) header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                                header(HttpHeaders.Authorization, "Bearer $rwToken")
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
                                audience = TestTokens.CONSOLE_RW_AUDIENCE,
                            )
                        val result = client.request(path) { header(HttpHeaders.Authorization, "Bearer $incorrectKind") }
                        assertThat(result.status).isEqualTo(HttpStatusCode.Unauthorized)
                    }
                }
            }
        }
    }

    @Test
    fun `read-only and read-write audiences never cross-verify or authorize other token kinds`() =
        exercise(AuthService(AuthMode.WARN, verifier)) {
            val ro = TestTokens.CONSOLE_AUDIENCE
            val rw = TestTokens.CONSOLE_RW_AUDIENCE
            val rwBase = TestTokens.readWriteOperatorClaims()
            val wrongProfileForms =
                listOf(
                    TestTokens.readWriteOperatorClaims(audience = TestTokens.AUDIENCE),
                    TestTokens.readWriteOperatorClaims(audience = ro),
                    TestTokens.readOnlyOperatorClaims(audience = rw),
                    rwBase.replace("\"$rw\"", "[\"$rw\"]"),
                    rwBase.replace("\"$rw\"", "[\"hoglake\",\"$rw\"]"),
                    rwBase.replace("\"$rw\"", "[\"$ro\",\"$rw\"]"),
                )
            val operator = TestTokens.operatorClaims()
            val tenant = TestTokens.tenantClaims(catalogs = mapOf("example" to listOf("read")))
            val scoped = TestTokens.scopedClaims()
            val wrongKindForms =
                listOf(operator, tenant, scoped).flatMap { claims ->
                    listOf(
                        claims.replace(""""aud":"hoglake"""", """"aud":"$rw""""),
                        claims.replace(""""aud":"hoglake"""", """"aud":["hoglake","$rw"]"""),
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
    fun `configuration rejects read-write audience collisions before auth starts`() {
        for (value in ReadSessionProfile.AUDIENCES + setOf("hoglake", "hoglite", "machine", "broker", "ro-console")) {
            assertThatThrownBy {
                Config(
                    authAudience = "machine",
                    storageBrokerAudience = "broker",
                    authReadOnlyOperatorAudience = "ro-console",
                    authReadWriteOperatorAudience = " $value ",
                )
            }.isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining(ReadWriteOperator.AUDIENCE_ENV)
        }
        assertThatThrownBy {
            JwtVerifier(
                TestTokens.ISSUER,
                TestTokens.AUDIENCE,
                StaticSigningKeys(TestTokens.KID, keys.public as ECPublicKey),
                readOnlyOperatorAudience = "same-console",
                readWriteOperatorAudience = "same-console",
            )
        }.isInstanceOf(IllegalArgumentException::class.java)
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
    fun `the route table permits all local routes in both warn and enforce`() {
        for (mode in listOf(AuthMode.WARN, AuthMode.ENFORCE)) {
            exercise(AuthService(mode, verifier)) {
                for (rule in AuthPolicy.rules) {
                    val path = Regex("\\{[^}]+}").replace(rule.pattern, "example")
                    val response =
                        client.request(path) {
                            method = rule.method
                            header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                            header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                        }
                    assertThat(response.status)
                        .describedAs("$mode ${rule.method} $path")
                        .isEqualTo(HttpStatusCode.OK)
                    assertThat(response.bodyAsText()).contains("handler")
                }
                val unmapped =
                    client.request("/unmapped") {
                        header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                        header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                    }
                assertThat(unmapped.status).isEqualTo(HttpStatusCode.Forbidden)
                val wrongMethod =
                    client.request("/v1/info") {
                        method = HttpMethod.Delete
                        header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                        header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                    }
                assertThat(wrongMethod.status).isEqualTo(HttpStatusCode.MethodNotAllowed)
            }
        }
    }

    @Test
    fun `the read-write profile header enforces strictly in warn and rejects mismatched kinds`() =
        exercise(AuthService(AuthMode.WARN, verifier)) {
            val expired = TestTokens.mint(keys, TestTokens.readWriteOperatorClaims(exp = 1_700_000_000L))
            val wrongKey = TestTokens.mint(TestTokens.keyPair(), TestTokens.readWriteOperatorClaims())
            val operator = TestTokens.mint(keys, TestTokens.operatorClaims())
            val scoped = TestTokens.mint(keys, TestTokens.scopedClaims())
            for (token in listOf(null, "not-a-token", expired, wrongKey, scoped, operator, readOnlyProfile)) {
                val result =
                    client.request("/v1/info") {
                        header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                        token?.let { header(HttpHeaders.Authorization, "Bearer $it") }
                    }
                assertThat(result.status).describedAs("token=$token").isEqualTo(HttpStatusCode.Unauthorized)
                assertThat(result.bodyAsText()).doesNotContain("handler")
                if (token == null) assertThat(result.bodyAsText()).contains("invalid_request")
            }
            // Read-only header must reject a read-write token too.
            val crossHeader =
                client.request("/v1/info") {
                    header(ReadOnlyOperator.REQUEST_HEADER, ReadOnlyOperator.KIND)
                    header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                }
            assertThat(crossHeader.status).isEqualTo(HttpStatusCode.Unauthorized)

            // Unknown or duplicate profile headers are always rejected.
            val unknownHeader =
                client.request("/v1/info") {
                    header(ReadWriteOperator.REQUEST_HEADER, "operator_admin")
                    header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                }
            assertThat(unknownHeader.status).isEqualTo(HttpStatusCode.Unauthorized)

            val duplicateProfile =
                client.request("/v1/info") {
                    header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                    header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                    header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                }
            assertThat(duplicateProfile.status).isEqualTo(HttpStatusCode.Unauthorized)

            val unmarkedExpired = client.request("/v1/info") { header(HttpHeaders.Authorization, "Bearer $expired") }
            assertThat(unmarkedExpired.status).isEqualTo(HttpStatusCode.Unauthorized)
        }

    @Test
    fun `the public listener and off mode refuse the read-write profile`() {
        val api = AuthService(AuthMode.WARN, verifier)
        for (service in listOf(api.forPublicListener(), AuthService(AuthMode.OFF, null))) {
            exercise(service) {
                for (marked in listOf(false, true)) {
                    val result =
                        client.request("/v1/catalogs") {
                            if (marked) header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                            header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                        }
                    assertThat(result.status).isEqualTo(HttpStatusCode.Unauthorized)
                }
            }
        }
    }

    @Test
    fun `a verified read-write profile supplies no downstream token and refuses a missing PostgreSQL store`() =
        testApplication {
            application {
                installAuth(AuthService(AuthMode.WARN, verifier))
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                install(StatusPages) { installErrorMapping() }
                val selector = CatalogStoreSelector(null)
                routing {
                    route("/v1/catalogs/{catalog}", HttpMethod.Get) {
                        handle {
                            val caller = call.hoglakeAuth.callerOrNull
                            assertThat(caller?.kind).isEqualTo(Caller.Kind.OPERATOR_READ_WRITE)
                            assertThat(caller?.actor).isEqualTo("operator:user:123")
                            assertThat(caller?.fleetWide).isTrue()
                            assertThat(caller?.kind?.requiresEnforcement()).isTrue()
                            assertThat(call.verifiedBackendAuthority).isNull()
                            assertThat(call.verifiedBackendToken).isNull()
                            selector.forCatalog(call, "example")
                            call.respondText("handler")
                        }
                    }
                }
            }
            val result =
                client.request("/v1/catalogs/example") {
                    header(ReadWriteOperator.REQUEST_HEADER, ReadWriteOperator.KIND)
                    header(HttpHeaders.Authorization, "Bearer $readWriteProfile")
                }
            assertThat(result.status).isEqualTo(HttpStatusCode.Forbidden)
            assertThat(result.bodyAsText()).contains("insufficient_scope", "requires PostgreSQL")
        }

    @Test
    fun `resolveActor defaults to operator subject and permits explicit author`() {
        val caller = verifier.verify(readWriteProfile)
        assertThat(resolveActor(AuthState.Authenticated(caller), null)).isEqualTo("operator:user:123")
        assertThat(resolveActor(AuthState.Authenticated(caller), "alice")).isEqualTo("alice")
    }
}
