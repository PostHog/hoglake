package com.posthog.hoglake

import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.observability.metricsListener
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.security.interfaces.ECPublicKey

class WorkerOnlyApiModeTest {
    @Test
    fun `apiEnabled defaults to true and refuses publicPort when false`() {
        assertThat(Config().apiEnabled).isTrue()
        assertThatThrownBy { Config(apiEnabled = false, publicPort = 8443, authMode = "warn") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("HOGLAKE_PUBLIC_PORT")
            .hasMessageContaining("HOGLAKE_API_ENABLED")
    }

    @Test
    fun `worker-only mode mounts only probes and metrics when metricsPort is zero and omits API routes`() {
        val cfg =
            Config(
                defaultBackend = "none",
                apiEnabled = false,
                metricsPort = 0,
                authMode = "off",
                jdbcUrl = "jdbc:no-such-driver:must-not-open",
                dbUser = "",
                dbPassword = "",
            )
        App.build(cfg).use { app ->
            testApplication {
                application { app.module(this) }

                val livez = client.get("/livez")
                assertThat(livez.status).isEqualTo(HttpStatusCode.OK)
                assertThat(livez.bodyAsText()).isEqualTo("ok")

                val healthz = client.get("/healthz")
                assertThat(healthz.status).isEqualTo(HttpStatusCode.OK)
                assertThat(healthz.bodyAsText()).isEqualTo("ok")

                val metrics = client.get("/metrics")
                assertThat(metrics.status).isEqualTo(HttpStatusCode.OK)
                assertThat(metrics.bodyAsText()).contains("hoglake_")

                for (path in listOf(
                    "/v1/info",
                    "/v1/catalogs",
                    "/v1/database/health",
                    "/v1/maintenance/status",
                    "/openapi.yaml",
                    "/.well-known/jwks.json",
                )) {
                    assertThat(client.get(path).status)
                        .describedAs("GET $path")
                        .isEqualTo(HttpStatusCode.NotFound)
                }

                for (path in listOf(
                    "/v1/catalogs",
                    "/v1/debug/decode-bound",
                    "/v1/catalogs/demo/maintenance/compact",
                    "/v1/catalogs/demo/maintenance/cleanup",
                )) {
                    val response =
                        client.post(path) {
                            contentType(ContentType.Application.Json)
                            setBody("{}")
                        }
                    assertThat(response.status)
                        .describedAs("POST $path")
                        .isEqualTo(HttpStatusCode.NotFound)
                }
            }
        }
    }

    @Test
    fun `worker-only mode omits metrics from the main listener when metricsPort is set`() {
        val cfg =
            Config(
                defaultBackend = "none",
                apiEnabled = false,
                metricsPort = 9091,
                authMode = "off",
                jdbcUrl = "jdbc:no-such-driver:must-not-open",
                dbUser = "",
                dbPassword = "",
            )
        App.build(cfg).use { app ->
            testApplication {
                application { app.module(this) }
                assertThat(client.get("/livez").status).isEqualTo(HttpStatusCode.OK)
                assertThat(client.get("/healthz").status).isEqualTo(HttpStatusCode.OK)
                assertThat(client.get("/metrics").status).isEqualTo(HttpStatusCode.NotFound)
                assertThat(client.get("/v1/catalogs").status).isEqualTo(HttpStatusCode.NotFound)
            }
            testApplication {
                application { metricsListener(app.meterRegistry) }
                val metrics = client.get("/metrics")
                assertThat(metrics.status).isEqualTo(HttpStatusCode.OK)
                assertThat(metrics.bodyAsText()).contains("hoglake_")
                assertThat(client.get("/v1/catalogs").status).isEqualTo(HttpStatusCode.NotFound)
            }
        }
    }

    @Test
    fun `worker-only mode under enforce still answers probes publicly and keeps API routes unmounted`() {
        val pair = TestTokens.keyPair()
        val cfg =
            Config(
                defaultBackend = "none",
                apiEnabled = false,
                metricsPort = 0,
                authMode = "enforce",
                jdbcUrl = "jdbc:no-such-driver:must-not-open",
                dbUser = "",
                dbPassword = "",
            )
        val auth =
            AuthService(
                AuthMode.ENFORCE,
                JwtVerifier(
                    TestTokens.ISSUER,
                    TestTokens.AUDIENCE,
                    StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                ),
            )
        val operatorToken = TestTokens.mint(pair, TestTokens.operatorClaims())
        App.build(cfg).use { app ->
            testApplication {
                application { app.module(this, auth) }
                assertThat(client.get("/livez").status).isEqualTo(HttpStatusCode.OK)
                assertThat(client.get("/healthz").status).isEqualTo(HttpStatusCode.OK)
                assertThat(client.get("/metrics").status).isEqualTo(HttpStatusCode.Unauthorized)
                assertThat(
                    client.get("/metrics") {
                        header(HttpHeaders.Authorization, "Bearer $operatorToken")
                    }.status,
                ).isEqualTo(HttpStatusCode.OK)
                assertThat(
                    client.get("/v1/catalogs") {
                        header(HttpHeaders.Authorization, "Bearer $operatorToken")
                    }.status,
                ).isEqualTo(HttpStatusCode.NotFound)
            }
        }
    }
}
