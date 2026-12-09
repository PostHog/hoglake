package com.posthog.hoglake

import io.ktor.http.HttpStatusCode
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respond
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import kotlinx.coroutines.runBlocking
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse

class ListenerHeaderLimitTest {
    @Test
    fun `the api listener reads a large bearer token and refuses headers over its limit`() {
        val server =
            embeddedServer(Netty, configure = { configureApiListener(Config(port = 0, hydratorIntervalMs = 0)) }) {
                routing { get("/") { call.respond(HttpStatusCode.NoContent) } }
            }
        server.start(wait = false)
        val http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
        try {
            val port = runBlocking { server.engine.resolvedConnectors().first().port }

            fun status(tokenBytes: Int): Int =
                http.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port/"))
                        .header("Authorization", "Bearer " + "a".repeat(tokenBytes)).GET().build(),
                    HttpResponse.BodyHandlers.discarding(),
                ).statusCode()
            // A token of a read session for about 33 teams, well over Netty's 8 KiB default.
            assertThat(status(28 * 1024)).isEqualTo(204)
            assertThat(status(MAX_REQUEST_HEADER_BYTES)).isNotEqualTo(204)
        } finally {
            http.close()
            server.stop(0, 1000)
        }
    }
}
