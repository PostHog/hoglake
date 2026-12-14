package com.posthog.hoglake.hoglite

import com.posthog.hoglake.api.installApiRoutes
import com.posthog.hoglake.api.installErrorMapping
import com.posthog.hoglake.api.installPartitionLookupRoutes
import com.posthog.hoglake.api.installUploadRoutes
import com.posthog.hoglake.auth.AuthMode
import com.posthog.hoglake.auth.AuthService
import com.posthog.hoglake.auth.JwtVerifier
import com.posthog.hoglake.auth.StaticSigningKeys
import com.posthog.hoglake.auth.TestTokens
import com.posthog.hoglake.auth.installAuth
import com.posthog.hoglake.auth.installNamespaceGate
import com.posthog.hoglake.auth.scopedClaimRefusal
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.configureHoglakeWire
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.PartitionLookupBackend
import com.posthog.hoglake.service.PartitionLookupCursor
import com.posthog.hoglake.service.PartitionLookupService
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.UploadBackend
import com.posthog.hoglake.service.UploadService
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.wireObjectMapper
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.put
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.contentType
import io.ktor.serialization.jackson.jackson
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.security.interfaces.ECPublicKey
import java.util.UUID

/**
 * Case-insensitive names for a scoped caller (docs/identifier-case.md,
 * "Authorization" and "Errors"), stated once for both catalog stores with
 * identical assertions: the scoped-caller rows HogliteNameCaseParityIntegrationTest
 * leaves out.
 *
 * THE SEAM is the request path a scoped caller takes in production: the
 * auth plugin, the namespace gate installed over a [CatalogStoreSelector]
 * (so every lookup goes through the caller's view of the store and its
 * grant), the real API and upload routes and the real error mapping, over a
 * real store: [PostgresCatalogStore] on one test database, or
 * [HogliteCatalogStore] on one live hoglited. The selector is built with
 * the store as its default backend and no configuration, which is how a
 * request without a placement reaches it; Hoglite's own routing by `rtg`
 * decides only which store, and nothing here depends on that.
 *
 * LEGACY PAIRS are made through the API with HOGLAKE_REFUSE_COLLIDING_NAMES
 * off ([CollidingNames.ACCEPT]), which accepts a fold-equal create and
 * counts it; HogliteNameCaseParityIntegrationTest covers that path.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteScopedNameCaseParityIntegrationTest {
    enum class Backend { POSTGRES, HOGLITE }

    private var pg: PgTestSupport.TestDb? = null
    private var live: HogliteConformanceEngine? = null
    private val pair = TestTokens.keyPair()
    private val json = wireObjectMapper()

    private lateinit var registry: SimpleMeterRegistry

    @BeforeEach
    fun bindMetrics() {
        registry = SimpleMeterRegistry()
        Metrics.bind(registry)
    }

    @AfterEach
    fun clearMetrics() {
        Metrics.clear()
        registry.close()
    }

    /** `hoglake_auth_requests_total` by outcome: each request's one auth outcome. */
    private fun outcomes(): Map<String, Double> =
        registry.find("hoglake_auth_requests_total").counters()
            .groupBy { it.id.getTag("outcome")!! }
            .mapValues { (_, counters) -> counters.sumOf { it.count() } }

    /** What [request] adds to [outcomes]. */
    private suspend fun counted(request: suspend () -> Unit): Map<String, Double> {
        val before = outcomes()
        request()
        return outcomes().mapValues { (outcome, n) -> n - (before[outcome] ?: 0.0) }.filterValues { it != 0.0 }
    }

    @AfterAll
    fun close() {
        pg?.close()
        live?.close()
    }

    /** One backend's store, its uploads and a fresh catalog in it. */
    private inner class Lake(backend: Backend) {
        val store: CatalogStore
        val uploads: () -> UploadBackend
        val lookups: () -> PartitionLookupBackend
        val cat: String
        val dataPath: String

        init {
            when (backend) {
                Backend.POSTGRES -> {
                    val db = pg ?: PgTestSupport.freshDatabase().also { pg = it }
                    store =
                        PostgresCatalogStore(
                            CatalogService(db.jdbi, CollidingNames.ACCEPT),
                            CommitService(db.jdbi),
                            ScanService(db.jdbi),
                        )
                    val service = UploadService(db.jdbi)
                    uploads = { service }
                    val lookup = PartitionLookupService(db.jdbi)
                    lookups = { lookup }
                }
                Backend.HOGLITE -> {
                    val engine = live ?: HogliteConformanceEngine().also { live = it }
                    store =
                        HogliteCatalogStore(
                            engine.client,
                            HogliteConformanceEngine.TENANTS,
                            collidingNames = CollidingNames.ACCEPT,
                            dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                        )
                    // The selector hands out the Hoglite store's own uploads.
                    uploads = { error("a Hoglite catalog's uploads are its store's") }
                    lookups = { error("a Hoglite catalog's partition lookup is its store's") }
                }
            }
            cat = "scase" + UUID.randomUUID().toString().replace("-", "").take(20)
            dataPath = "s3://hoglake-it/$cat"
            store.createCatalog(cat, dataPath)
        }

        fun contained(
            name: String,
            team: Long,
        ) {
            store.createNamespace(cat, name)
            store.setNamespaceContainment(cat, name, NamespaceContainment("team_id", team))
        }
    }

    private fun serve(
        lake: Lake,
        store: CatalogStore = lake.store,
        block: suspend ApplicationTestBuilder.() -> Unit,
    ) = testApplication {
        application {
            val selector = CatalogStoreSelector(store)
            install(StatusPages) { installErrorMapping() }
            install(ContentNegotiation) { jackson { configureHoglakeWire() } }
            installAuth(
                AuthService(
                    AuthMode.ENFORCE,
                    JwtVerifier(
                        TestTokens.ISSUER,
                        TestTokens.AUDIENCE,
                        StaticSigningKeys(TestTokens.KID, pair.public as ECPublicKey),
                        predicateFields = setOf("team_id"),
                        readOnlyOperatorAudience = TestTokens.CONSOLE_AUDIENCE,
                    ) { 1_700_000_100L },
                ),
            )
            installNamespaceGate(selector)
            installApiRoutes(selector)
            installUploadRoutes(lake.uploads, selector)
            installPartitionLookupRoutes(lake.lookups, selector)
        }
        block()
    }

    /** A scoped caller holding `write` on team 42 and team 5, and nothing else. */
    private fun scoped(cat: String) =
        "Bearer " +
            TestTokens.mint(
                pair,
                TestTokens.scopedClaims(
                    prd = """{"team_id":{"42":"write","5":"write"}}""",
                    catalogs = """{"$cat":["write"]}""",
                ),
            )

    /** A tenant: not scoped, so not held to namespaces. */
    private fun tenant(cat: String) =
        "Bearer " + TestTokens.mint(pair, TestTokens.tenantClaims(catalogs = mapOf(cat to listOf("read", "write"))))

    /** The console's read-only operator (#757): not scoped, and refused every write. */
    private fun readOnlyOperator() = "Bearer " + TestTokens.mint(pair, TestTokens.readOnlyOperatorClaims())

    private suspend fun ApplicationTestBuilder.namespace(
        lake: Lake,
        token: String,
        name: String,
    ) = client.get("/v1/catalogs/${lake.cat}/namespaces/$name") { header(HttpHeaders.Authorization, token) }

    /** A commit that names [namespace] in its body, with one file under [prefix]'s `t/`. */
    private suspend fun ApplicationTestBuilder.commit(
        lake: Lake,
        token: String,
        namespace: String,
        prefix: String = namespace,
    ) = client.post("/v1/catalogs/${lake.cat}/commit") {
        header(HttpHeaders.Authorization, token)
        contentType(ContentType.Application.Json)
        setBody(
            """{"appends":[{"namespace":"$namespace","table":"t","files":[{"path":""" +
                """"${lake.dataPath}/data/$prefix/t/${UUID.randomUUID()}.parquet",""" +
                """"record_count":1,"file_size_bytes":10}]}]}""",
        )
    }

    private suspend fun ApplicationTestBuilder.claim(
        lake: Lake,
        token: String,
        prefix: String,
    ) = client.put("/v1/catalogs/${lake.cat}/uploads/${UUID.randomUUID()}") {
        header(HttpHeaders.Authorization, token)
        contentType(ContentType.Application.Json)
        setBody("""{"owner":"${UUID.randomUUID()}","prefix":"${lake.dataPath}/$prefix","file_kind":"data"}""")
    }

    private suspend fun answer(response: HttpResponse) = response.status.value to json.readTree(response.bodyAsText())

    private fun body(
        status: Int,
        text: String,
    ) = status to json.readTree(text)

    /** What a scoped caller gets for a namespace that does not exist, spelled [name]: the body to match. */
    private fun missing(
        lake: Lake,
        name: String,
    ) = body(404, """{"error":"not_found","detail":"namespace '$name' in catalog '${lake.cat}'"}""")

    private fun name(body: String) = json.readTree(body)["name"].asText()

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a scoped caller reaches its own namespace through another spelling, and never another team's`(
        backend: Backend,
    ) {
        val lake = Lake(backend)
        lake.contained("Team_42", 42)
        lake.contained("Team_7", 7)
        lake.store.createTable(lake.cat, "Team_42", "t", listOf(ColumnDef("v", ColType.LONG)))
        lake.store.createTable(lake.cat, "Team_7", "t", listOf(ColumnDef("v", ColType.LONG)))
        val token = scoped(lake.cat)
        serve(lake) {
            // The gate authorizes the namespace the name resolves to, on its mark.
            for (spelling in listOf("Team_42", "team_42", "TEAM_42")) {
                val own = namespace(lake, token, spelling)
                assertThat(own.status.value).describedAs("%s: %s", spelling, own.bodyAsText()).isEqualTo(200)
                assertThat(name(own.bodyAsText())).describedAs(spelling).isEqualTo("Team_42")
                // A write that names its namespace in the body: the stored prefix is what the commit takes.
                val wrote = commit(lake, token, spelling, prefix = "Team_42")
                assertThat(wrote.status.value).describedAs("%s: %s", spelling, wrote.bodyAsText()).isEqualTo(200)
            }
            // Another team's namespace, in any spelling, is a namespace that does not exist.
            for (spelling in listOf("Team_7", "team_7", "TEAM_7")) {
                assertThat(answer(namespace(lake, token, spelling))).describedAs(spelling)
                    .isEqualTo(missing(lake, spelling))
                assertThat(answer(commit(lake, token, spelling))).describedAs(spelling)
                    .isEqualTo(missing(lake, spelling))
            }
            assertThat(answer(namespace(lake, token, "team_404"))).isEqualTo(missing(lake, "team_404"))
        }
    }

    /**
     * A scoped caller's own namespace, and a table in it, read through other
     * ASCII spellings: the stored spellings answer on both stores. This is the
     * store path. A Hoglite read session is the other path (the scoped read
     * forwarded to hoglited with the session's own token), and the owner
     * resolves its names; ScopedNamespaceDispatchTest pins what hoglake does
     * with each answer it can give, because no live read-session harness
     * exists (it needs an HTTPS object store and session credentials).
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a scoped caller reads its namespace and table through other spellings and gets the stored ones`(
        backend: Backend,
    ) {
        val lake = Lake(backend)
        lake.contained("Team_42", 42)
        lake.store.createTable(lake.cat, "Team_42", "Events", listOf(ColumnDef("v", ColType.LONG)))
        val token = scoped(lake.cat)
        serve(lake) {
            for (ns in listOf("Team_42", "team_42", "TEAM_42")) {
                for (t in listOf("Events", "events", "EVENTS")) {
                    val read = namespace(lake, token, "$ns/tables/$t")
                    assertThat(read.status.value).describedAs("%s.%s: %s", ns, t, read.bodyAsText()).isEqualTo(200)
                    val tree = json.readTree(read.bodyAsText())
                    assertThat(tree["namespace"].asText()).describedAs("%s.%s", ns, t).isEqualTo("Team_42")
                    assertThat(tree["name"].asText()).describedAs("%s.%s", ns, t).isEqualTo("Events")
                }
                // A table that does not exist: named in the namespace the grant authorized, by its stored name.
                assertThat(answer(namespace(lake, token, "$ns/tables/Absent"))).describedAs(ns).isEqualTo(
                    body(
                        404,
                        """{"error":"not_found",""" +
                            """"detail":"table 'Team_42.Absent' in catalog '${lake.cat}' at snapshot 2"}""",
                    ),
                )
            }
        }
    }

    /**
     * The grant resolves the namespace a scoped caller named, and the store
     * resolves it again for the operation. A fold-equal twin spelled exactly
     * as the request, created between the two (an admin may, while
     * HOGLAKE_REFUSE_COLLIDING_NAMES is off), would win the store's
     * resolution by exact match, and the table would land in a namespace
     * the caller was never authorized for. The store is handed the stored
     * name the grant authorized, which two live namespaces cannot share.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an operation uses the namespace the grant authorized, not a twin created after the check`(backend: Backend) {
        val lake = Lake(backend)
        lake.contained("team_5", 5)
        val twinned = java.util.concurrent.atomic.AtomicBoolean(false)
        // The twin appears right after the grant's lookup returns, before the operation runs.
        val hooked =
            object : CatalogStore by lake.store {
                override fun liveContainedNamespace(
                    catalog: String,
                    namespace: String,
                ): NamespaceInfo? =
                    lake.store.liveContainedNamespace(catalog, namespace).also {
                        if (namespace == "TEAM_5" && twinned.compareAndSet(false, true)) {
                            lake.store.createNamespace(catalog, "TEAM_5")
                        }
                    }
            }
        val token = scoped(lake.cat)
        serve(lake, hooked) {
            val created =
                client.post("/v1/catalogs/${lake.cat}/namespaces/TEAM_5/tables") {
                    header(HttpHeaders.Authorization, token)
                    contentType(ContentType.Application.Json)
                    setBody("""{"name":"t","columns":[{"name":"v","type":"long"}]}""")
                }
            assertThat(twinned.get()).isTrue()
            // MUTATION: hand the store the requested spelling and the table lands in the twin.
            assertThat(created.status.value).describedAs(created.bodyAsText()).isIn(200, 201)
            assertThat(json.readTree(created.bodyAsText())["namespace"].asText()).isEqualTo("team_5")
        }
        assertThat(lake.store.listTables(lake.cat, "team_5", null, null).map { it.name }).containsExactly("t")
        assertThat(lake.store.listTables(lake.cat, "TEAM_5", null, null)).isEmpty()
    }

    /**
     * A pinned read resolves the name again at its pin, where it may name
     * another namespace than the one the grant authorized at head. Every case
     * seeds a fold-equal twin `acme` that held `secrets` at snapshot S and was
     * dropped, so at head the scoped caller's `acme` resolves to its own
     * contained `Acme`:
     *  - (a) the twin was made after `Acme` was marked;
     *  - (b) the twin existed, empty, when `Acme` was marked (which
     *    PostgreSQL's mark rule allows even with HOGLAKE_REFUSE_COLLIDING_NAMES
     *    on, and Hoglite's refuses; seeded as (c) is);
     *  - (c) the twin held tables and was dropped BEFORE `Acme` existed, which
     *    the mark rule now refuses and `main`'s exact comparison let through:
     *    seeded by renaming a marked namespace in place.
     * In (a) and (b) `Acme` itself lived at S, so the pinned read is of
     * `Acme`, which never held `secrets`: the 404 of a table that does not
     * exist there, and a listing without it. In (c) the stored name `Acme`
     * named only the twin at S: the 404 of a missing namespace.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a pinned read acts on the namespace the grant authorized and never on a fold-equal twin`(backend: Backend) {
        val columns = listOf(ColumnDef("v", ColType.LONG))
        val token = { lake: Lake -> scoped(lake.cat) }

        fun Lake.twinHeldSecrets(): Long {
            val snapshot = store.createTable(cat, "acme", "secrets", columns).readSnapshotId
            store.dropTable(cat, "acme", "secrets", author = "admin", message = "drop")
            store.dropNamespace(cat, "acme", author = "admin", message = "drop")
            return snapshot
        }
        val ab = Lake(backend)
        // (b): the empty twin is there when `Acme` is marked. PostgreSQL's mark rule admits that; Hoglite's
        // refuses it, so both get the namespace by renaming a marked one in place.
        ab.store.createNamespace(ab.cat, "acme")
        ab.contained("zeta", 5)
        renameNamespace(ab, "zeta", "Acme")
        val b = ab.twinHeldSecrets()
        // (a): a twin made after the mark.
        ab.store.createNamespace(ab.cat, "acme")
        val a = ab.twinHeldSecrets()
        serve(ab) {
            suspend fun get(path: String) = answer(namespace(ab, token(ab), path))
            // At head the scoped caller's `acme` is its own `Acme`.
            assertThat(get("acme").first).isEqualTo(200)
            for ((seed, at) in listOf("a" to a, "b" to b)) {
                // MUTATION: hand the store the requested spelling and these read the twin's `secrets`.
                assertThat(get("acme/tables/secrets?snapshot=$at")).describedAs(seed).isEqualTo(
                    body(
                        404,
                        """{"error":"not_found",""" +
                            """"detail":"table 'Acme.secrets' in catalog '${ab.cat}' at snapshot $at"}""",
                    ),
                )
                val listed = get("acme/tables?snapshot=$at")
                assertThat(listed.first).describedAs("%s: %s", seed, listed.second).isEqualTo(200)
                assertThat(listed.second.map { it["name"].asText() }).describedAs(seed).isEmpty()
            }
        }

        val c = Lake(backend)
        c.store.createNamespace(c.cat, "acme")
        val at = c.twinHeldSecrets()
        c.contained("zeta", 5)
        renameNamespace(c, "zeta", "Acme")
        serve(c) {
            suspend fun get(path: String) = answer(namespace(c, token(c), path))
            assertThat(get("acme").first).isEqualTo(200)
            // MUTATION: drop the grant's id check at the pin and these read the twin's `secrets` and listing.
            // One auth outcome per request: the gate's, which authorized the name at head.
            // MUTATION: count the pin's answer as a refusal too and these read ok and not_entitled.
            for (path in listOf("acme/tables/secrets", "acme/tables")) {
                val outcomes =
                    counted { assertThat(get("$path?snapshot=$at")).describedAs(path).isEqualTo(missing(c, "acme")) }
                assertThat(outcomes).describedAs(path).isEqualTo(mapOf("ok" to 1.0))
            }
            // No namespace at the pin (before any `acme` existed) is the same answer.
            assertThat(get("acme/tables?snapshot=0")).isEqualTo(missing(c, "acme"))
            assertThat(get("Acme/tables?snapshot=$at")).isEqualTo(missing(c, "Acme"))
            // A continuation is pinned by its cursor's snapshot, which the caller writes: the cursor is
            // unsigned. One carrying the pin and no `snapshot` parameter is the same missing namespace, never
            // the lookup's answer at the pin (there, 400 `cursor does not match lookup`, because the twin held
            // `secrets`; a twin without it would be a missing table).
            // MUTATION: check only the `snapshot` parameter's pin and this is that 400.
            val cursor = PartitionLookupCursor(at, 0, 1_000, 100, "0".repeat(64)).encode()
            val lookup =
                answer(
                    client.post("/v1/catalogs/${c.cat}/namespaces/acme/tables/secrets/partitions/lookup") {
                        url.parameters.append("spec_id", "1")
                        url.parameters.append("cursor", cursor)
                        header(HttpHeaders.Authorization, token(c))
                        contentType(ContentType.Application.Json)
                        setBody("""["x"]""")
                    },
                )
            assertThat(lookup).isEqualTo(missing(c, "acme"))
            // At head it is still the caller's own, empty namespace.
            assertThat(get("acme/tables").first).isEqualTo(200)
        }
    }

    /** Rename the live namespace [from] to [to] in place, under the API: keeps its id and its mark. */
    private fun renameNamespace(
        lake: Lake,
        from: String,
        to: String,
    ) {
        when (val store = lake.store) {
            is HogliteCatalogStore ->
                store.catalogOperation(lake.cat) {
                    store.runTx(
                        lake.cat,
                        HogliteCatalogStore.freshTxid("fixture"),
                        null,
                        HogliteTx().apply {
                            add("UPDATE namespaces SET name = '$to' WHERE name = '$from' AND dropped_snapshot IS NULL")
                        },
                    )
                }
            else ->
                pg!!.jdbi.useHandle<Exception> { h ->
                    h.execute(
                        "UPDATE hog_namespace SET name = '$to' WHERE catalog_id = " +
                            "${store.getCatalog(lake.cat).catalogId} AND name = '$from' AND NOT dropped",
                    )
                }
        }
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a legacy pair is a missing namespace to a scoped caller and ambiguous_name to anyone else`(backend: Backend) {
        val lake = Lake(backend)
        // The caller's own namespace, and a fold-equal twin the staged rule still accepts.
        lake.contained("Team_5", 5)
        lake.store.createNamespace(lake.cat, "TEAM_5")
        val scoped = scoped(lake.cat)
        val tenant = tenant(lake.cat)
        val ambiguous =
            body(
                422,
                """{"error":"ambiguous_name","detail":"namespace name 'team_5' is ambiguous: it matches 'TEAM_5' """ +
                    "and 'Team_5', which differ only by case. Spell one of them exactly\"}",
            )
        serve(lake) {
            // MUTATION: let AmbiguousName escape the scoped lookups and these are the 422 naming both. Each
            // is the request's one auth outcome, a refusal, as an unauthorized namespace is.
            val paths = listOf("", "/tables", "/tables/x")
            for (path in paths) {
                val refused =
                    counted {
                        assertThat(answer(namespace(lake, scoped, "team_5$path"))).describedAs(path)
                            .isEqualTo(missing(lake, "team_5"))
                    }
                assertThat(refused).describedAs(path).isEqualTo(mapOf("not_entitled" to 1.0))
            }
            val wrote =
                counted {
                    assertThat(answer(commit(lake, scoped, "team_5", prefix = "Team_5")))
                        .isEqualTo(missing(lake, "team_5"))
                }
            assertThat(wrote).isEqualTo(mapOf("not_entitled" to 1.0))
            // An upload claim under the ambiguous spelling spells no namespace the caller has.
            val claimed =
                counted { assertThat(answer(claim(lake, scoped, "data/team_5/t"))).isEqualTo(missing(lake, "team_5")) }
            assertThat(claimed).isEqualTo(mapOf("not_entitled" to 1.0))
            // The exact spelling still resolves, to the caller's own namespace.
            val exact = namespace(lake, scoped, "Team_5")
            assertThat(exact.status.value).describedAs(exact.bodyAsText()).isEqualTo(200)
            assertThat(name(exact.bodyAsText())).isEqualTo("Team_5")
            // A caller that is not scoped is told why, naming both.
            assertThat(answer(namespace(lake, tenant, "team_5"))).isEqualTo(ambiguous)
            assertThat(answer(commit(lake, tenant, "team_5", prefix = "Team_5"))).isEqualTo(ambiguous)
        }
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an upload claim must spell the stored name of the caller's namespace`(backend: Backend) {
        val lake = Lake(backend)
        lake.contained("Team_42", 42)
        val token = scoped(lake.cat)
        val refused = body(403, """{"error":"forbidden","detail":"${scopedClaimRefusal(lake.dataPath)}"}""")
        serve(lake) {
            for (prefix in listOf("data/Team_42/t", "data/Team_42")) {
                val ok = claim(lake, token, prefix)
                assertThat(ok.status.value).describedAs("%s: %s", prefix, ok.bodyAsText()).isEqualTo(200)
            }
            // Prefixes are bytes: another spelling of the caller's own namespace is not its prefix.
            // MUTATION: drop the stored-name comparison and these are admitted.
            for (prefix in listOf("data/team_42/t", "data/TEAM_42", "data/team_42")) {
                assertThat(answer(claim(lake, token, prefix))).describedAs(prefix).isEqualTo(refused)
            }
            // A namespace that does not exist answers as before.
            assertThat(answer(claim(lake, token, "data/team_404/t"))).isEqualTo(missing(lake, "team_404"))
        }
    }

    /**
     * PostgreSQL only: the selector sends a read-only operator to the default
     * PostgreSQL store and refuses it everywhere else (#757), so there is no
     * Hoglite row to state.
     */
    @Test
    fun `a legacy pair is ambiguous_name to a read-only operator and a missing namespace to a scoped caller`() {
        val lake = Lake(Backend.POSTGRES)
        lake.contained("Team_5", 5)
        lake.store.createNamespace(lake.cat, "TEAM_5")
        val ambiguous =
            body(
                422,
                """{"error":"ambiguous_name","detail":"namespace name 'team_5' is ambiguous: it matches 'TEAM_5' """ +
                    "and 'Team_5', which differ only by case. Spell one of them exactly\"}",
            )
        serve(lake) {
            // It reads every namespace of the catalog, so naming both stored spellings tells it nothing new.
            // MUTATION: map AmbiguousName to a miss in the grant for every caller and these are the 404.
            for (path in listOf("", "/tables", "/tables/x")) {
                assertThat(answer(namespace(lake, readOnlyOperator(), "team_5$path"))).describedAs(path)
                    .isEqualTo(ambiguous)
                // The control: the same request from a scoped caller holding team 5.
                assertThat(answer(namespace(lake, scoped(lake.cat), "team_5$path"))).describedAs(path)
                    .isEqualTo(missing(lake, "team_5"))
            }
            // The exact spelling still resolves for it.
            val exact = namespace(lake, readOnlyOperator(), "Team_5")
            assertThat(exact.status.value).describedAs(exact.bodyAsText()).isEqualTo(200)
            assertThat(name(exact.bodyAsText())).isEqualTo("Team_5")
        }
    }
}
