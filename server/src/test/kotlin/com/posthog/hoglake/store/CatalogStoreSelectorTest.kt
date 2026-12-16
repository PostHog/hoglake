package com.posthog.hoglake.store

import com.posthog.hoglake.Config
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installMaintenanceRoutes
import com.posthog.hoglake.api.installPublicationRoutes
import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.Routing
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.auth.installAuth
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.db.HogliteMetadataDb
import com.posthog.hoglake.hoglite.HogliteClient
import com.posthog.hoglake.hoglite.HogliteDataPath
import com.posthog.hoglake.hydrator.MetadataDbHydratorBackend
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.service.MaintenanceStatusService
import com.posthog.hoglake.service.MetadataDbExpiryBackend
import com.posthog.hoglake.service.MetadataDbPartitionLookupBackend
import com.posthog.hoglake.service.MetadataDbPartitionsBackend
import com.posthog.hoglake.service.MetadataDbRetirementBackend
import com.posthog.hoglake.service.MetadataDbUploadBackend
import com.sun.net.httpserver.HttpServer
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.security.interfaces.ECPublicKey
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

class CatalogStoreSelectorTest {
    @TempDir
    lateinit var dir: Path
    private val id = UUID.fromString("5b0c6d0e-1f2a-4b3c-9d4e-5f6a7b8c9d0e")
    private val otherId = UUID.fromString("6b0c6d0e-1f2a-4b3c-9d4e-5f6a7b8c9d0e")
    private val pair = TestTokens.keyPair()
    private var backend: HttpServer? = null

    @AfterEach
    fun stopBackend() {
        backend?.stop(0)
    }

    private fun clientState(
        client: HogliteClient,
        field: String,
    ): Any? = HogliteClient::class.java.getDeclaredField(field).apply { isAccessible = true }.get(client)

    /** [handed] is the caller's view of [behind]: not the object itself, and it wraps it. */
    private fun assertView(
        handed: Any,
        behind: Any,
    ) {
        assertThat(handed).isNotSameAs(behind)
        assertThat(handed.plain()).isSameAs(behind)
    }

    private val postgres =
        Proxy.newProxyInstance(
            CatalogStore::class.java.classLoader,
            arrayOf(CatalogStore::class.java),
        ) { _, method, _ ->
            error("selection must not call PostgreSQL: ${method.name}")
        } as CatalogStore

    private fun config(
        default: String,
        backendIds: List<UUID> = listOf(id),
        backendUrl: String = "http://localhost:1",
    ): Config {
        val file = dir.resolve("backends.json")
        val entries = backendIds.joinToString(",") { """{"id":"$it","kind":"hoglite","url":"$backendUrl"}""" }
        Files.writeString(file, """{"backends":[$entries]}""")
        return Config(backendsFile = file.toString(), defaultBackend = default, authMode = "enforce")
    }

    private fun token(
        routed: Boolean = true,
        backendId: UUID = id,
        subject: String = "sa:selection",
    ): String {
        val placement = if (routed) """, "rtg":{"b":"hoglite","be":"$backendId","t":"opaque_1"}""" else ""
        val claims = TestTokens.operatorClaims(sub = subject).dropLast(1) + """, "cat":{"lake":["admin"]}$placement}"""
        return TestTokens.mint(pair, claims)
    }

    @Test
    fun `explicit placement uses the routed constructor without a request or fallback`() {
        val cfg = config("none").copy(removalLedgerRetentionSeconds = 12345)
        val selector = CatalogStoreSelector(postgres, cfg)
        val routing = Routing("lake", BackendKind.HOGLITE, id, "opaque_1")
        val first = selector.forPlacement(routing) as MetadataDbCatalogStore
        val second = selector.forPlacement(routing) as MetadataDbCatalogStore
        val firstDb = first.metadataDb as HogliteMetadataDb
        val secondDb = second.metadataDb as HogliteMetadataDb
        assertThat(first).isNotSameAs(second)
        assertThat(firstDb.hogliteClient).isSameAs(secondDb.hogliteClient)
        assertThat((first.partitionLookupBackend() as MetadataDbPartitionLookupBackend).admission)
            .isSameAs((second.partitionLookupBackend() as MetadataDbPartitionLookupBackend).admission)
        assertThat((first.uploadsBackend() as MetadataDbUploadBackend).ledgerRetentionSeconds).isEqualTo(12345)
        assertThat(firstDb.inOperation("lake", "test") { firstDb.resolveTenantId("lake") }).isEqualTo("opaque_1")
        assertThatThrownBy { firstDb.inOperation("other", "test") { firstDb.resolveTenantId("other") } }
            .isInstanceOf(com.posthog.hoglake.model.HoglakeException.NotFound::class.java)
        val pg = Routing("lake", BackendKind.POSTGRES, id, null)
        assertThat(selector.forPlacement(pg)).isSameAs(postgres)
        assertThatThrownBy { CatalogStoreSelector(null, cfg).forPlacement(pg) }
            .isInstanceOf(com.posthog.hoglake.model.HoglakeException.NotFound::class.java)
    }

    @Test
    fun `hoglite expiry hands retirement the configured ceiling and batch`() {
        val routing = Routing("lake", BackendKind.HOGLITE, id, "opaque_1")

        fun handOff(cfg: Config): MetadataDbRetirementBackend {
            val store = CatalogStoreSelector(postgres, cfg).forPlacement(routing) as MetadataDbCatalogStore
            val retirement = store.retirementBackend() as MetadataDbRetirementBackend
            val expiry = store.expiryBackend() as MetadataDbExpiryBackend
            assertThat(expiry.retirement).isSameAs(retirement)
            return retirement
        }
        val set = handOff(config("none").copy(retirementBatch = 250, retirementQueueCeiling = 777))
        assertThat(set.batchSize).isEqualTo(250)
        assertThat(set.queueCeiling).isEqualTo(777)
        // The PostgreSQL default of 8,000 is past one Hoglite transaction's batch, so it is capped there.
        val defaults = handOff(config("none"))
        assertThat(defaults.batchSize).isEqualTo(HogliteDataPath.DEFAULT_RETIREMENT_BATCH)
        assertThat(defaults.queueCeiling).isEqualTo(Config().retirementQueueCeiling)
    }

    @Test
    fun `a hoglite backend refuses a retirement ceiling or batch that would stop its hand-off`() {
        // No interval turns Hoglite retirement off, so a ceiling of 0 is "never run" and a batch
        // below 1 fails the expiry that builds it; both are refused at boot, not at the first expiry.
        val hoglite = config("none")
        for (ceiling in listOf(0L, -1L)) {
            assertThatThrownBy { hoglite.copy(retirementQueueCeiling = ceiling) }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("HOGLAKE_RETIREMENT_QUEUE_CEILING=$ceiling")
                .hasMessageContaining("HOGLAKE_BACKENDS_FILE")
        }
        for (batch in listOf(0, -1)) {
            assertThatThrownBy { hoglite.copy(retirementBatch = batch) }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("HOGLAKE_RETIREMENT_BATCH=$batch")
        }
        hoglite.copy(retirementQueueCeiling = 1, retirementBatch = 1)
        // Without a Hoglite backend the PostgreSQL loop's own pairing still decides.
        Config(retirementIntervalMs = 0, retirementQueueCeiling = 0, retirementBatch = 0)
    }

    @Test
    fun `verified placements share backend admission without sharing request scoped stores`() =
        testApplication {
            val observed = CopyOnWriteArrayList<String?>()
            val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
            backend = server
            server.createContext("/") { exchange ->
                exchange.requestBody.readBytes()
                observed.add(exchange.requestHeaders.getFirst("Authorization"))
                val body = """{"cols":["x"],"rows":[[1]],"affected":0}""".toByteArray()
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            server.start()
            val cfg =
                config("none", listOf(id, otherId), "http://127.0.0.1:${server.address.port}").copy(
                    removalLedgerRetentionSeconds = 12_345,
                    compactionTargetBytes = 64L * 1024 * 1024,
                    compactionMinInputFiles = 3,
                    compactionMaxInputFiles = 17,
                )
            val selector = CatalogStoreSelector(postgres, cfg)
            val stores = mutableListOf<CatalogStore>()
            application {
                installAuth(
                    AuthService(
                        AuthMode.ENFORCE,
                        JwtVerifier(
                            TestTokens.ISSUER,
                            TestTokens.AUDIENCE,
                            StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                            backends = cfg.backendKinds,
                            clock = { 1_700_000_001 },
                        ),
                    ),
                )
                install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                install(StatusPages) { installErrorMapping() }
                installPublicationRoutes(selector)
                routing {
                    get("/v1/catalogs") {
                        val listing = selector.forListing(call)
                        // Under auth a handler gets the caller's view of the store and of each backend.
                        // MUTATION: hand out a hoglite store or backend itself and its line fails.
                        val listed = listing.store!!.plain()
                        assertThat(listing.store).isNotSameAs(listed)
                        assertThat(listed).isInstanceOf(MetadataDbCatalogStore::class.java)
                        assertView(selector.forCatalog(call, "lake"), listed)
                        val hoglite = listed as MetadataDbCatalogStore
                        val uploads = hoglite.uploadsBackend() as MetadataDbUploadBackend
                        val partitions = hoglite.partitionStatsBackend() as MetadataDbPartitionsBackend
                        assertThat(uploads.ledgerRetentionSeconds).isEqualTo(cfg.removalLedgerRetentionSeconds)
                        assertThat(partitions.smallFileThresholdBytes).isEqualTo(cfg.compactionTargetBytes)
                        assertThat(partitions.minInputFiles).isEqualTo(cfg.compactionMinInputFiles)
                        assertThat(partitions.maxInputFiles).isEqualTo(cfg.compactionMaxInputFiles)
                        assertView(selector.uploads(call, "lake", uploads), uploads)
                        assertView(
                            selector.tableCreations(call, "lake", hoglite.tableCreationsBackend()),
                            hoglite.tableCreationsBackend(),
                        )
                        assertView(selector.alters(call, "lake", hoglite.altersBackend()), hoglite.altersBackend())
                        assertView(selector.views(call, "lake", hoglite.viewsBackend()), hoglite.viewsBackend())
                        assertView(selector.partitionStats(call, "lake", partitions), partitions)
                        assertView(selector.partitionListing(call, "lake", partitions), partitions)
                        assertView(
                            selector.partitionLookup(call, "lake", hoglite.partitionLookupBackend()),
                            hoglite.partitionLookupBackend(),
                        )
                        assertView(
                            selector.options(call, "lake") { error("must not construct PostgreSQL options") },
                            hoglite.optionsBackend(),
                        )
                        assertView(
                            selector.retirement(call, "lake") { error("must not construct PostgreSQL retirement") },
                            hoglite.retirementBackend(),
                        )
                        val hydrator =
                            selector.hydratorMaintenance(call, "lake") { error("must not build PostgreSQL hydrator") }
                        assertThat(hydrator).isNotSameAs(hydrator.plain())
                        assertThat(hydrator.plain()).isInstanceOf(MetadataDbHydratorBackend::class.java)
                        val status =
                            selector.maintenanceStatus(call, "lake") { error("must not build PostgreSQL status") }
                        assertThat(status).isNotSameAs(status.plain())
                        assertThat(status.plain()).isInstanceOf(MaintenanceStatusService::class.java)
                        stores.add(listed)
                        call.respondText(listing.catalogs!!.single())
                    }
                    get("/v1/catalogs/{catalog}") {
                        val selected = selector.forCatalog(call, call.parameters["catalog"]!!)
                        call.respondText(if (selected.plain() === postgres) "postgres" else "hoglite")
                    }
                }
            }
            val credentials = listOf(token(subject = "sa:first"), token(subject = "sa:second"))
            for (credential in credentials) {
                val listing = client.get("/v1/catalogs") { header(HttpHeaders.Authorization, "Bearer $credential") }
                assertThat(listing.status).isEqualTo(HttpStatusCode.OK)
                assertThat(listing.bodyAsText()).isEqualTo("lake")
            }
            assertThat(stores[0]).isNotSameAs(stores[1])
            val first = stores[0] as MetadataDbCatalogStore
            val second = stores[1] as MetadataDbCatalogStore
            val firstClient = (first.metadataDb as HogliteMetadataDb).hogliteClient
            val secondClient = (second.metadataDb as HogliteMetadataDb).hogliteClient
            assertThat(firstClient).isNotSameAs(secondClient)
            val sharedFields = listOf("http", "tenantRoutes", "breakers", "batchUnsupportedUntilNanos")
            for (field in sharedFields) {
                assertThat(clientState(firstClient, field)).isSameAs(clientState(secondClient, field))
            }
            val shared = clientState(firstClient, "shared") as HogliteClient
            assertThat(shared).isSameAs(clientState(secondClient, "shared"))
            firstClient.query("opaque_1", "SELECT 1")
            secondClient.query("opaque_1", "SELECT 1")
            firstClient.query("opaque_1", "SELECT 1")
            shared.query("opaque_1", "SELECT 1")
            // Dumb-DB mode (auth=none): caller JWTs are verified by Hoglake and never forwarded to Hoglite.
            assertThat(observed).containsExactly(null, null, null, null)
            assertThat((first.partitionLookupBackend() as MetadataDbPartitionLookupBackend).admission)
                .isSameAs((second.partitionLookupBackend() as MetadataDbPartitionLookupBackend).admission)
            val otherListing =
                client.get("/v1/catalogs") {
                    header(HttpHeaders.Authorization, "Bearer ${token(backendId = otherId)}")
                }
            assertThat(otherListing.status).isEqualTo(HttpStatusCode.OK)
            val other = stores[2] as MetadataDbCatalogStore
            val otherClient = (other.metadataDb as HogliteMetadataDb).hogliteClient
            assertThat(other).isNotSameAs(first)
            for (field in sharedFields) {
                assertThat(clientState(otherClient, field)).isNotSameAs(clientState(firstClient, field))
            }
            assertThat((other.partitionLookupBackend() as MetadataDbPartitionLookupBackend).admission)
                .isNotSameAs((first.partitionLookupBackend() as MetadataDbPartitionLookupBackend).admission)
            val publication =
                client.get("/v1/catalogs/lake/publications") {
                    header(HttpHeaders.Authorization, "Bearer ${token()}")
                }
            assertThat(publication.status).isEqualTo(HttpStatusCode.NotImplemented)
            assertThat(publication.bodyAsText()).contains("not_supported_on_backend")
            assertThat(publication.headers[HttpHeaders.RetryAfter]).isNull()
            assertThat(
                client.get("/v1/catalogs/other") { header(HttpHeaders.Authorization, "Bearer ${token()}") }.status,
            )
                .isEqualTo(HttpStatusCode.NotFound)
            assertThat(
                client.get("/v1/catalogs/lake") { header(HttpHeaders.Authorization, "Bearer ${token(false)}") }.status,
            )
                .isEqualTo(HttpStatusCode.NotFound)
            assertThat(
                client.get("/v1/catalogs/lake") {
                    header(HttpHeaders.Authorization, "Bearer ${token(backendId = UUID.randomUUID())}")
                }.status,
            )
                .isEqualTo(HttpStatusCode.Unauthorized)
        }

    @Test
    fun `a hoglite catalog's maintenance status is read from hoglite for every caller its token allows`() {
        val engine = CopyOnWriteArrayList<String>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        backend = server
        server.createContext("/") { exchange ->
            exchange.requestBody.readBytes()
            engine.add(exchange.requestURI.path)
            val body = """{"code":"refused","error":"engine-status-probe"}""".toByteArray()
            exchange.sendResponseHeaders(422, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        server.start()
        val cfg = config("postgres", backendUrl = "http://127.0.0.1:${server.address.port}")
        val placed = """"rtg":{"b":"hoglite","be":"$id","t":"opaque_1"}"""

        fun tenant(catalog: String) =
            TestTokens.mint(
                pair,
                TestTokens.tenantClaims(catalogs = mapOf(catalog to listOf("read"))).dropLast(1) + ",$placed}",
            )
        val scoped =
            TestTokens.mint(
                pair,
                TestTokens.scopedClaims(catalogs = """{"lake":["read"]}""", extra = ",$placed"),
            )
        val notUnderTest: () -> Nothing = { error("not under test") }
        for (mode in listOf(AuthMode.ENFORCE, AuthMode.WARN, AuthMode.OFF)) {
            testApplication {
                application {
                    val verifier =
                        JwtVerifier(
                            TestTokens.ISSUER,
                            TestTokens.AUDIENCE,
                            StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                            backends = cfg.backendKinds,
                            predicateFields = setOf("team_id"),
                            clock = { 1_700_000_001 },
                        )
                    installAuth(AuthService(mode, verifier.takeIf { mode != AuthMode.OFF }))
                    install(ContentNegotiation) { jackson { configureHoglakeWire() } }
                    install(StatusPages) { installErrorMapping() }
                    installMaintenanceRoutes(
                        notUnderTest,
                        notUnderTest,
                        notUnderTest,
                        notUnderTest,
                        notUnderTest,
                        // The PostgreSQL status: what a catalog that is not the token's hoglite placement reads.
                        { throw HoglakeException.NotFound("postgres-status-probe") },
                        notUnderTest,
                        CatalogStoreSelector(postgres, cfg),
                    )
                }
                for (read in listOf("status", "runs")) {
                    suspend fun ask(
                        catalog: String,
                        token: String,
                    ): String {
                        engine.clear()
                        val response =
                            client.get("/v1/catalogs/$catalog/maintenance/$read") {
                                header(HttpHeaders.Authorization, "Bearer $token")
                            }
                        val from = if (engine.isEmpty()) "" else " from the engine"
                        return "${response.status.value} ${response.bodyAsText()}$from"
                    }
                    val what = "$mode $read"
                    if (mode == AuthMode.OFF) {
                        // No caller, so no placement: the PostgreSQL default, as before.
                        assertThat(ask("lake", tenant("lake"))).describedAs(what).contains("postgres-status-probe")
                        assertThat(engine).isEmpty()
                        continue
                    }
                    // MUTATION: choose by casting forCatalog's answer to HogliteCatalogStore, which is
                    // a view under auth, and these read PostgreSQL's status.
                    for (caller in listOf(tenant("lake"), token())) {
                        assertThat(ask("lake", caller)).describedAs(what)
                            .startsWith("422 ").contains("engine-status-probe").endsWith(" from the engine")
                    }
                    // A token for another catalog: refused under enforce, let through to the default
                    // backend under warn, as before. The placement is not the request's.
                    val other = ask("lake", tenant("other"))
                    if (mode == AuthMode.ENFORCE) {
                        assertThat(other).describedAs(what).startsWith("404 ").doesNotContain("postgres-status-probe")
                    } else {
                        assertThat(other).describedAs(what).startsWith("404 ").contains("postgres-status-probe")
                    }
                    assertThat(engine).describedAs(what).isEmpty()
                    // A scoped caller: the route is not one of its routes.
                    assertThat(ask("lake", scoped)).describedAs(what).startsWith("403 ")
                    assertThat(engine).describedAs(what).isEmpty()
                }
            }
        }
    }

    @Test
    fun `unrouted and anonymous requests keep the configured PostgreSQL default`() =
        testApplication {
            val selector = CatalogStoreSelector(postgres, config("postgres"))
            application {
                routing {
                    get("/v1/catalogs/{catalog}") {
                        assertThat(selector.forCatalog(call, "lake")).isSameAs(postgres)
                        assertThat(selector.forListing(call).store).isSameAs(postgres)
                        call.respondText("postgres")
                    }
                }
            }
            assertThat(client.get("/v1/catalogs/lake").bodyAsText()).isEqualTo("postgres")
        }
}
