package com.posthog.hoglake.hoglite

import com.posthog.hoglake.api.ApiErrorDto
import com.posthog.hoglake.api.errorBody
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.ReplacementTarget
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.TableCreationBackend
import com.posthog.hoglake.service.TableCreationDefinition
import com.posthog.hoglake.service.TableCreationService
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.service.ViewService
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.util.UUID

/**
 * Case-preserving, case-insensitive names (docs/identifier-case.md), stated
 * once for both catalog stores with identical assertions. Written from the
 * design, not from an implementation: at the contract commit nothing
 * resolves by fold, so the tests of new behaviour fail there and the tests
 * of behaviour that already exists (exact lookups, exact duplicates,
 * case-only renames, reuse after a drop) pass.
 *
 * THE SEAM is the stores and their ports, driven directly, as
 * [HogliteCommitParityIntegrationTest] does: [CatalogStore] for namespaces,
 * tables, commits and reads, [AlterBackend] for renames and columns,
 * [ViewBackend] for views. Not HTTP, because the routes add nothing to what
 * is compared here except the error mapping, and that is one shared
 * function: every refusal is rendered through `api.errorBody`, so each
 * expectation is the HTTP status and the whole error body a client reads,
 * on both backends.
 *
 * TWO PORT SETS per backend: [accept] with HOGLAKE_REFUSE_COLLIDING_NAMES
 * off ([CollidingNames.ACCEPT]) and [refuse] with it on. On PostgreSQL each
 * is a fresh `CatalogService`/`AlterService`/`ViewService` over the one
 * test database; on Hoglite each is its own [HogliteCatalogStore] over the
 * one live hoglited ([HogliteConformanceEngine.client] and
 * [HogliteConformanceEngine.TENANTS]), with `HogliteAlters`/`HogliteViews`
 * over it. Both sets see the same catalogs.
 *
 * LEGACY PAIRS (two live siblings that differ only by case) are seeded by
 * SQL: each pair's second member is created under another name and
 * renamed in place ([seedRename]), so the resolution tests do not depend
 * on the flag-off create path. Accepting a fold-equal create with the flag
 * off is asserted separately, through the API.
 *
 * NOT COVERED here: the scoped-caller rows (ambiguity answering 404 to a
 * scoped caller, a scoped caller reaching its namespace through another
 * spelling), which live in the route and authorization layer; a view read
 * at a past snapshot, which neither view port offers; renaming a namespace
 * or a view, which neither store offers; creating a namespace already
 * marked contained, which Hoglite refuses as PostgreSQL-only, so the
 * reused-name rule is driven through `setNamespaceContainment`; id-less
 * file binding, the plan tests and the fuzz corpus.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteNameCaseParityIntegrationTest {
    enum class Backend { POSTGRES, HOGLITE }

    /** One backend's ports, all built with one colliding-names policy. */
    class Ports(
        val store: CatalogStore,
        val alters: AlterBackend,
        val views: ViewBackend,
        val creations: TableCreationBackend,
    )

    private var pg: PgTestSupport.TestDb? = null
    private var live: HogliteConformanceEngine? = null
    private lateinit var selected: Backend

    /** HOGLAKE_REFUSE_COLLIDING_NAMES off. */
    private lateinit var accept: Ports

    /** HOGLAKE_REFUSE_COLLIDING_NAMES on. */
    private lateinit var refuse: Ports
    private lateinit var registry: SimpleMeterRegistry

    private fun select(backend: Backend) {
        selected = backend
        when (backend) {
            Backend.POSTGRES -> {
                val db = pg ?: PgTestSupport.freshDatabase().also { pg = it }

                fun ports(policy: CollidingNames): Ports {
                    val catalogs = CatalogService(db.jdbi, policy)
                    val commits = CommitService(db.jdbi)
                    return Ports(
                        PostgresCatalogStore(catalogs, commits, ScanService(db.jdbi)),
                        AlterService(db.jdbi, policy),
                        ViewService(db.jdbi, policy),
                        TableCreationService(db.jdbi, catalogs, commits),
                    )
                }
                accept = ports(CollidingNames.ACCEPT)
                refuse = ports(CollidingNames(refuse = true))
            }
            Backend.HOGLITE -> {
                val engine = live ?: HogliteConformanceEngine().also { live = it }

                fun ports(policy: CollidingNames): Ports {
                    val store =
                        HogliteCatalogStore(
                            engine.client,
                            HogliteConformanceEngine.TENANTS,
                            collidingNames = policy,
                            dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
                        )
                    return Ports(store, HogliteAlters(store), HogliteViews(store), store.tableCreations)
                }
                accept = ports(CollidingNames.ACCEPT)
                refuse = ports(CollidingNames(refuse = true))
            }
        }
    }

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

    @AfterAll
    fun close() {
        pg?.close()
        live?.close()
    }

    // ---- helpers ---------------------------------------------------------

    private val store get() = accept.store

    private fun catalog(): String {
        val cat = "case" + UUID.randomUUID().toString().replace("-", "")
        store.createCatalog(cat, "s3://hoglake-it/$cat")
        return cat
    }

    private fun head(cat: String) = store.getCatalog(cat).headSnapshotId

    private val long = ColType.LONG

    private fun col(
        name: String,
        type: ColType = long,
    ) = ColumnDef(name, type)

    private fun struct(
        name: String,
        vararg children: ColumnDef,
    ) = ColumnDef(name, ColType.STRUCT, children = children.toList())

    /** `hoglake_colliding_names_total{catalog,kind}`. */
    private fun counted(
        cat: String,
        kind: String,
    ): Double =
        registry.find("hoglake_colliding_names_total").tag("catalog", cat).tag("kind", kind).counter()?.count()
            ?: 0.0

    private fun countedAnyKind(cat: String): Double =
        listOf("namespace", "table", "view", "table_view", "column", "reserved_column").sumOf { counted(cat, it) }

    /**
     * What a request that must be refused answers: the HTTP status and the
     * whole error body, through the server's one error mapping. Fails when
     * the request succeeds or throws something that is not a
     * HoglakeException.
     */
    private fun answer(block: () -> Any?): Pair<Int, ApiErrorDto> {
        val e = catchThrowable { block() }
        assertThat(e).describedAs("expected the request to be refused").isInstanceOf(HoglakeException::class.java)
        val (status, body) = errorBody(e as HoglakeException)
        return status.value to body
    }

    /** 409 `already_exists`: the design's answer to a fold-equal namespace, table or view. */
    private fun exists(detail: String) = 409 to ApiErrorDto(error = "already_exists", detail = detail)

    /** 422 `validation`: the design's answer to a fold-equal column and the `_hog` prefix in any case. */
    private fun invalid(detail: String) = 422 to ApiErrorDto(error = "validation", detail = detail)

    /** 422 `ambiguous_name`: two candidates, neither exact. */
    private fun ambiguous(detail: String) = 422 to ApiErrorDto(error = "ambiguous_name", detail = detail)

    private fun reservedPrefix(qualified: String) =
        invalid(
            "column name '$qualified' uses the reserved prefix '_hog': names starting with it belong to " +
                "hoglake's own physical columns (compaction's _hog_row_id)",
        )

    private fun names(columns: List<Column>) = columns.map { it.def.name }

    private fun column(
        info: TableInfo,
        path: String,
    ): Column {
        var siblings = info.columns
        var found: Column? = null
        for (segment in path.split('.')) {
            found = siblings.single { it.def.name == segment }
            siblings = found.children
        }
        return found!!
    }

    private fun namespaces(cat: String) = store.listNamespaces(cat).map { it.name }

    private fun tables(
        cat: String,
        ns: String,
    ) = store.listTables(cat, ns).map { it.name }

    private fun views(
        cat: String,
        ns: String,
    ) = accept.views.list(cat, ns).map { it.name }

    private fun append(
        cat: String,
        ns: String,
        table: String,
        vararg files: FileRegistration,
    ) = CommitRequest(
        readSnapshot = head(cat),
        idempotencyKey = UUID.randomUUID(),
        appends = listOf(TableAppend(ns, table, files.toList())),
    )

    private fun file(
        path: String,
        partitionValues: List<String?>? = null,
    ) = FileRegistration(path, 10, 100, 50, partitionValues = partitionValues)

    private fun number(
        cat: String,
        lite: String,
        postgres: String,
    ): Long =
        when (selected) {
            Backend.POSTGRES ->
                pg!!.jdbi.withHandle<Long, Exception> { h ->
                    h.createQuery(postgres.replace(":catalog", store.getCatalog(cat).catalogId.toString()))
                        .mapTo(Long::class.java).one()
                }
            Backend.HOGLITE -> {
                val lite0 = store as HogliteCatalogStore
                lite0.catalogOperation(cat) { lite0.queryCatalog(cat, lite).firstRow()!![0].asLong() }
            }
        }

    private fun write(
        cat: String,
        lite: List<String>,
        postgres: String,
    ) {
        when (selected) {
            Backend.POSTGRES ->
                pg!!.jdbi.useHandle<Exception> { h ->
                    h.execute(postgres.replace(":catalog", store.getCatalog(cat).catalogId.toString()))
                }
            Backend.HOGLITE -> {
                val lite0 = store as HogliteCatalogStore
                lite0.catalogOperation(cat) {
                    lite0.runTx(
                        cat,
                        HogliteCatalogStore.freshTxid("fixture"),
                        null,
                        HogliteTx().apply { lite.forEach { add(it) } },
                    )
                }
            }
        }
    }

    /** The head snapshot and the number of data-file rows: what a refused commit must leave as it was. */
    private fun registered(cat: String) =
        head(cat) to
            number(cat, "SELECT COUNT(*) FROM files", "SELECT COUNT(*) FROM hog_data_file WHERE catalog_id = :catalog")

    /**
     * Rename one live [kind] row from [from] to [to] in place, under the
     * API: how a legacy pair is made. [from] is a name no other row of the
     * kind carries in the catalog. A namespace must be empty (Hoglite copies
     * the namespace's name onto its tables and views).
     */
    private fun seedRename(
        cat: String,
        kind: String,
        from: String,
        to: String,
    ) {
        when (kind) {
            "namespace" ->
                write(
                    cat,
                    listOf("UPDATE namespaces SET name = '$to' WHERE name = '$from' AND dropped_snapshot IS NULL"),
                    "UPDATE hog_namespace SET name = '$to' " +
                        "WHERE catalog_id = :catalog AND name = '$from' AND NOT dropped",
                )
            "table" ->
                write(
                    cat,
                    listOf(
                        "UPDATE tables SET name = '$to' WHERE name = '$from' AND dropped_snapshot IS NULL",
                        "UPDATE table_versions SET name = '$to' WHERE name = '$from' AND end_snapshot IS NULL",
                    ),
                    "UPDATE hog_table_version SET name = '$to' " +
                        "WHERE catalog_id = :catalog AND name = '$from' AND end_snapshot IS NULL",
                )
            "view" ->
                write(
                    cat,
                    listOf("UPDATE views SET name = '$to' WHERE name = '$from' AND dropped_snapshot IS NULL"),
                    "UPDATE hog_view SET name = '$to' " +
                        "WHERE catalog_id = :catalog AND name = '$from' AND end_snapshot IS NULL",
                )
            "column" ->
                write(
                    cat,
                    listOf("UPDATE columns SET name = '$to' WHERE name = '$from' AND end_snapshot IS NULL"),
                    "UPDATE hog_column SET name = '$to' " +
                        "WHERE catalog_id = :catalog AND name = '$from' AND end_snapshot IS NULL",
                )
            else -> error(kind)
        }
    }

    /**
     * A catalog holding one legacy pair of each kind, seeded by SQL:
     * namespaces `Sales`/`SALES`; in namespace `ns`, tables `Events`/`EVENTS`,
     * views `Daily`/`DAILY`, and table `t` with columns `Id`/`ID`. The
     * fixture checks its own seeding through exact listings, which work
     * today, so a broken seed fails here and not in an assertion about
     * resolution.
     */
    private fun legacyPairs(): String {
        val cat = catalog()
        store.createNamespace(cat, "Sales")
        store.createNamespace(cat, "sales_seed")
        seedRename(cat, "namespace", "sales_seed", "SALES")
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        store.createTable(cat, "ns", "events_seed", listOf(col("id")))
        seedRename(cat, "table", "events_seed", "EVENTS")
        accept.views.create(cat, "ns", "Daily", "SELECT 1")
        accept.views.create(cat, "ns", "daily_seed", "SELECT 2")
        seedRename(cat, "view", "daily_seed", "DAILY")
        store.createTable(cat, "ns", "t", listOf(col("Id"), col("id_seed")))
        seedRename(cat, "column", "id_seed", "ID")
        assertThat(namespaces(cat)).contains("Sales", "SALES")
        assertThat(tables(cat, "ns")).contains("Events", "EVENTS")
        assertThat(views(cat, "ns")).contains("Daily", "DAILY")
        assertThat(names(store.getTable(cat, "ns", "t").columns)).containsExactly("Id", "ID")
        return cat
    }

    // ---- lookup by another spelling ----------------------------------------

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a namespace is found through any spelling, at head and at a past snapshot, and answers its stored name`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        val created = store.createNamespace(cat, "Analytics")
        store.createTable(cat, "Analytics", "t", listOf(col("id")))
        val before = head(cat)
        store.createTable(cat, "Analytics", "u", listOf(col("id")))
        for (ports in listOf(accept, refuse)) {
            for (spelling in listOf("analytics", "ANALYTICS", "aNaLyTiCs")) {
                val ns = ports.store.getNamespace(cat, spelling)
                assertThat(ns.name to ns.namespaceId).isEqualTo("Analytics" to created.namespaceId)
                assertThat(ports.store.listTables(cat, spelling, snapshot = before).map { it.name })
                    .containsExactly("t")
                assertThat(ports.store.getTable(cat, spelling, "t", snapshot = before).namespace)
                    .isEqualTo("Analytics")
            }
        }
        // A create through another spelling of its namespace answers the stored one.
        assertThat(store.createTable(cat, "analytics", "v", listOf(col("id"))).namespace).isEqualTo("Analytics")
        assertThat(accept.views.create(cat, "ANALYTICS", "w", "SELECT 1").namespace).isEqualTo("Analytics")
        assertThat(namespaces(cat)).containsExactly("Analytics")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a table is found through any spelling, at head and at a past snapshot, and answers its stored names`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        val created = store.createTable(cat, "Analytics", "Events", listOf(col("id")))
        store.commit(cat, append(cat, "Analytics", "Events", file("s3://hoglake-it/$cat/a.parquet")))
        val before = head(cat)
        accept.alters.alterTable(cat, "Analytics", "Events", listOf(AlterOp.AddColumn(col("extra"))))
        for (ports in listOf(accept, refuse)) {
            for ((ns, table) in listOf("analytics" to "events", "ANALYTICS" to "EVENTS", "Analytics" to "eVeNtS")) {
                val now = ports.store.getTable(cat, ns, table)
                assertThat(listOf(now.name, now.namespace, now.tableUuid.toString(), names(now.columns)))
                    .isEqualTo(listOf("Events", "Analytics", created.tableUuid.toString(), listOf("id", "extra")))
                val then = ports.store.getTable(cat, ns, table, snapshot = before)
                assertThat(listOf(then.name, then.namespace, names(then.columns)))
                    .isEqualTo(listOf("Events", "Analytics", listOf("id")))
                assertThat(ports.store.listFiles(cat, ns, table).map { it.path })
                    .containsExactly("s3://hoglake-it/$cat/a.parquet")
                assertThat(ports.store.planScan(cat, ns, table, snapshot = before)).hasSize(1)
            }
        }
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `after a case-only rename a lookup answers the spelling stored at the snapshot it reads`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("UserId")))
        val before = head(cat)
        accept.alters.alterTable(
            cat,
            "ns",
            "Events",
            listOf(AlterOp.RenameTable("EVENTS"), AlterOp.RenameColumn("UserId", "USERID")),
        )
        val then = store.getTable(cat, "ns", "events", snapshot = before)
        assertThat(then.name to names(then.columns)).isEqualTo("Events" to listOf("UserId"))
        val now = store.getTable(cat, "ns", "events")
        assertThat(now.name to names(now.columns)).isEqualTo("EVENTS" to listOf("USERID"))
        assertThat(store.listTables(cat, "ns", snapshot = before).map { it.name }).containsExactly("Events")
        assertThat(tables(cat, "ns")).containsExactly("EVENTS")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a view is found through any spelling and answers its stored names`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        val created = accept.views.create(cat, "Analytics", "Daily", "SELECT 1")
        for (ports in listOf(accept, refuse)) {
            for ((ns, view) in listOf("analytics" to "daily", "ANALYTICS" to "DAILY", "Analytics" to "dAiLy")) {
                val found = ports.views.get(cat, ns, view)
                assertThat(listOf(found.name, found.namespace, found.viewUuid.toString(), found.sql))
                    .isEqualTo(listOf("Daily", "Analytics", created.viewUuid.toString(), "SELECT 1"))
                assertThat(ports.views.list(cat, ns).map { it.name }).containsExactly("Daily")
            }
        }
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a column is found through any spelling by every alter that names one`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(
            cat,
            "ns",
            "t",
            listOf(col("id"), col("UserId"), struct("Payload", col("Kind", ColType.STRING))),
        )
        val commented = refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("userid", "who")))
        assertThat(names(commented.columns)).containsExactly("id", "UserId", "Payload")
        assertThat(column(commented, "UserId").def.comment).isEqualTo("who")
        val nested = refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("PAYLOAD.KIND", "k")))
        assertThat(column(nested, "Payload.Kind").def.comment).isEqualTo("k")
        val added =
            refuse.alters.alterTable(
                cat,
                "ns",
                "t",
                listOf(AlterOp.AddColumn(col("Extra", ColType.STRING), parent = "payload")),
            )
        assertThat(names(column(added, "Payload").children)).containsExactly("Kind", "Extra")
        val renamed = refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("USERID", "user_key")))
        assertThat(names(renamed.columns)).containsExactly("id", "user_key", "Payload")
    }

    // ---- legacy pairs ----------------------------------------------------

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `legacy pairs - the exact spelling wins and listings show both members`(backend: Backend) {
        select(backend)
        val cat = legacyPairs()
        val snapshot = head(cat)
        store.createTable(cat, "ns", "later", listOf(col("id")))
        assertThat(store.getNamespace(cat, "Sales").name).isEqualTo("Sales")
        assertThat(store.getNamespace(cat, "SALES").name).isEqualTo("SALES")
        assertThat(
            store.getNamespace(cat, "Sales").namespaceId,
        ).isNotEqualTo(store.getNamespace(cat, "SALES").namespaceId)
        for (at in listOf(null, snapshot)) {
            assertThat(store.getTable(cat, "ns", "Events", snapshot = at).name).isEqualTo("Events")
            assertThat(store.getTable(cat, "ns", "EVENTS", snapshot = at).name).isEqualTo("EVENTS")
            assertThat(store.listTables(cat, "ns", snapshot = at).map { it.name }).contains("Events", "EVENTS")
        }
        assertThat(store.listNamespaces(cat, snapshot = snapshot).map { it.name }).contains("Sales", "SALES")
        assertThat(accept.views.get(cat, "ns", "Daily").sql).isEqualTo("SELECT 1")
        assertThat(accept.views.get(cat, "ns", "DAILY").sql).isEqualTo("SELECT 2")
        val commented = accept.alters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("ID", "upper")))
        assertThat(
            commented.columns.map { it.def.name to it.def.comment },
        ).containsExactly("Id" to null, "ID" to "upper")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `legacy namespace pair - a spelling neither member has is ambiguous_name naming both`(backend: Backend) {
        select(backend)
        val cat = legacyPairs()
        // The design fixes the code and that the two are named; the wording is
        // AmbiguousName's and the order is sorted by bytes (NameResolution).
        val expected =
            ambiguous(
                "namespace name 'sales' is ambiguous: it matches 'SALES' and 'Sales', which differ only by case. " +
                    "Spell one of them exactly",
            )
        for (ports in listOf(accept, refuse)) {
            assertThat(answer { ports.store.getNamespace(cat, "sales") }).isEqualTo(expected)
        }
        assertThat(namespaces(cat)).contains("Sales", "SALES")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `legacy table pair - a spelling neither member has is ambiguous_name, at head and at a snapshot`(
        backend: Backend,
    ) {
        select(backend)
        val cat = legacyPairs()
        val snapshot = head(cat)
        store.createTable(cat, "ns", "later", listOf(col("id")))
        val expected =
            ambiguous(
                "table name 'events' is ambiguous in namespace 'ns': it matches 'EVENTS' and 'Events', which " +
                    "differ only by case. Spell one of them exactly",
            )
        for (ports in listOf(accept, refuse)) {
            assertThat(answer { ports.store.getTable(cat, "ns", "events") }).isEqualTo(expected)
            assertThat(answer { ports.store.getTable(cat, "ns", "events", snapshot = snapshot) }).isEqualTo(expected)
            // Through the namespace's other spelling too: the namespace resolves, the table does not.
            assertThat(answer { ports.store.getTable(cat, "NS", "events") }).isEqualTo(expected)
        }
        // A destructive request through it acts on neither, and a commit registers nothing.
        val before = registered(cat)
        assertThat(
            answer { store.dropTable(cat, "ns", "events", author = "tester", message = "m") },
        ).isEqualTo(expected)
        assertThat(answer { store.commit(cat, append(cat, "ns", "events", file("s3://hoglake-it/$cat/x.parquet"))) })
            .isEqualTo(expected)
        assertThat(registered(cat)).isEqualTo(before)
        assertThat(tables(cat, "ns")).contains("Events", "EVENTS")

        // Of three fold-equal siblings, the exact one is read first and wins;
        // with none exact the two named are the first two by bytes. This
        // order is NameResolution's KDoc, not the design's.
        store.createNamespace(cat, "trio")
        store.createTable(cat, "trio", "Events", listOf(col("id")))
        store.createTable(cat, "trio", "trio_b", listOf(col("id")))
        store.createTable(cat, "trio", "trio_c", listOf(col("id")))
        seedRename(cat, "table", "trio_b", "EVENTS")
        seedRename(cat, "table", "trio_c", "events")
        assertThat(store.getTable(cat, "trio", "events").name).isEqualTo("events")
        assertThat(answer { store.getTable(cat, "trio", "eVeNtS") }).isEqualTo(
            ambiguous(
                "table name 'eVeNtS' is ambiguous in namespace 'trio': it matches 'EVENTS' and 'Events', which " +
                    "differ only by case. Spell one of them exactly",
            ),
        )
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `legacy view pair - a spelling neither member has is ambiguous_name naming both`(backend: Backend) {
        select(backend)
        val cat = legacyPairs()
        val expected =
            ambiguous(
                "view name 'daily' is ambiguous in namespace 'ns': it matches 'DAILY' and 'Daily', which differ " +
                    "only by case. Spell one of them exactly",
            )
        for (ports in listOf(accept, refuse)) {
            assertThat(answer { ports.views.get(cat, "ns", "daily") }).isEqualTo(expected)
        }
        assertThat(
            answer { accept.views.drop(cat, "ns", "daily", author = "tester", message = "m") },
        ).isEqualTo(expected)
        assertThat(views(cat, "ns")).contains("Daily", "DAILY")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `legacy column pair - a spelling neither member has is ambiguous_name naming both`(backend: Backend) {
        select(backend)
        val cat = legacyPairs()
        val expected =
            ambiguous(
                "column name 'id' is ambiguous in table 'ns.t': it matches 'ID' and 'Id', which differ only by " +
                    "case. Spell one of them exactly",
            )
        val before = head(cat)
        for (ports in listOf(accept, refuse)) {
            assertThat(answer { ports.alters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("id", "x"))) })
                .isEqualTo(expected)
            assertThat(answer { ports.alters.alterTable(cat, "ns", "t", listOf(AlterOp.DropColumn("id"))) })
                .isEqualTo(expected)
        }
        assertThat(head(cat)).isEqualTo(before)
        assertThat(names(store.getTable(cat, "ns", "t").columns)).containsExactly("Id", "ID")
    }

    // ---- creating and renaming into a fold-equal name ------------------------

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a namespace fold-equal to a live one is refused with the flag on and accepted and counted with it off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Sales")
        assertThat(answer { refuse.store.createNamespace(cat, "SALES") })
            .isEqualTo(exists("namespace 'Sales' already exists"))
        // Counted whether refused or accepted (CollidingNames / Metrics KDoc; the design says "counted").
        assertThat(counted(cat, "namespace")).isEqualTo(1.0)
        assertThat(namespaces(cat)).containsExactly("Sales")
        assertThat(accept.store.createNamespace(cat, "SALES").name).isEqualTo("SALES")
        assertThat(counted(cat, "namespace")).isEqualTo(2.0)
        assertThat(namespaces(cat)).containsExactlyInAnyOrder("Sales", "SALES")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a table created fold-equal to a live one is refused with the flag on and accepted and counted with it off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        store.createTable(cat, "Analytics", "Events", listOf(col("id")))
        assertThat(answer { refuse.store.createTable(cat, "Analytics", "EVENTS", listOf(col("id"))) })
            .isEqualTo(exists("table 'Events' already exists in namespace 'Analytics'"))
        // Through another spelling of the namespace the refusal names the STORED
        // namespace (CollidingNames: every name in a refusal is stored).
        assertThat(answer { refuse.store.createTable(cat, "analytics", "events", listOf(col("id"))) })
            .isEqualTo(exists("table 'Events' already exists in namespace 'Analytics'"))
        assertThat(counted(cat, "table")).isEqualTo(2.0)
        assertThat(tables(cat, "Analytics")).containsExactly("Events")
        val created = accept.store.createTable(cat, "analytics", "EVENTS", listOf(col("id")))
        assertThat(created.name to created.namespace).isEqualTo("EVENTS" to "Analytics")
        assertThat(counted(cat, "table")).isEqualTo(3.0)
        assertThat(tables(cat, "Analytics")).containsExactlyInAnyOrder("Events", "EVENTS")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a table renamed fold-equal to another is refused with the flag on and accepted and counted with it off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        store.createTable(cat, "ns", "other", listOf(col("id")))
        val before = head(cat)
        assertThat(answer { refuse.alters.alterTable(cat, "ns", "other", listOf(AlterOp.RenameTable("EVENTS"))) })
            .isEqualTo(exists("table 'Events' already exists in namespace 'ns'"))
        assertThat(counted(cat, "table")).isEqualTo(1.0)
        assertThat(head(cat)).isEqualTo(before)
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "other")
        assertThat(accept.alters.alterTable(cat, "ns", "other", listOf(AlterOp.RenameTable("EVENTS"))).name)
            .isEqualTo("EVENTS")
        assertThat(counted(cat, "table")).isEqualTo(2.0)
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a view fold-equal to a live one is refused with the flag on and accepted and counted with it off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        accept.views.create(cat, "ns", "Daily", "SELECT 1")
        assertThat(answer { refuse.views.create(cat, "ns", "DAILY", "SELECT 2") })
            .isEqualTo(exists("view 'Daily' already exists in namespace 'ns'"))
        assertThat(counted(cat, "view")).isEqualTo(1.0)
        assertThat(views(cat, "ns")).containsExactly("Daily")
        assertThat(accept.views.create(cat, "ns", "DAILY", "SELECT 2").name).isEqualTo("DAILY")
        assertThat(counted(cat, "view")).isEqualTo(2.0)
        assertThat(views(cat, "ns")).containsExactlyInAnyOrder("Daily", "DAILY")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a view named like a live table, in the same spelling or another case, is refused with the flag on`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        for ((i, view) in listOf("Events", "EVENTS").withIndex()) {
            val ns = "ns$i"
            store.createNamespace(cat, ns)
            store.createTable(cat, ns, "Events", listOf(col("id")))
            assertThat(answer { refuse.views.create(cat, ns, view, "SELECT 1") })
                .isEqualTo(exists("table 'Events' already exists in namespace '$ns'"))
            assertThat(views(cat, ns)).isEmpty()
            assertThat(accept.views.create(cat, ns, view, "SELECT 1").name).isEqualTo(view)
            assertThat(views(cat, ns)).containsExactly(view)
        }
        // One refused and one accepted per spelling; the same spelling is counted too.
        assertThat(counted(cat, "table_view")).isEqualTo(4.0)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a table named like a live view by create or rename, in any case, is refused with the flag on`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        for ((i, table) in listOf("Daily", "DAILY").withIndex()) {
            val ns = "ns$i"
            store.createNamespace(cat, ns)
            accept.views.create(cat, ns, "Daily", "SELECT 1")
            store.createTable(cat, ns, "other", listOf(col("id")))
            val refusal = exists("view 'Daily' already exists in namespace '$ns'")
            assertThat(answer { refuse.store.createTable(cat, ns, table, listOf(col("id"))) }).isEqualTo(refusal)
            assertThat(answer { refuse.alters.alterTable(cat, ns, "other", listOf(AlterOp.RenameTable(table))) })
                .isEqualTo(refusal)
            assertThat(tables(cat, ns)).containsExactly("other")
            assertThat(accept.store.createTable(cat, ns, table, listOf(col("id"))).name).isEqualTo(table)
            assertThat(tables(cat, ns)).containsExactlyInAnyOrder("other", table)
        }
        assertThat(counted(cat, "table_view")).isEqualTo(6.0)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a column added or renamed fold-equal to a sibling is refused with the flag on, accepted and counted off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(
            cat,
            "ns",
            "t",
            listOf(
                col("Id"),
                col("other"),
                struct("Payload", col("Kind", ColType.STRING), col("Note", ColType.STRING)),
            ),
        )
        val before = head(cat)
        // The design: "422 validation, as an exact duplicate answers today",
        // naming the stored sibling. Today's nested wording is ` of struct 'P'`.
        val top = invalid("column 'Id' already exists")
        val nested = invalid("column 'Kind' of struct 'Payload' already exists")
        assertThat(answer { refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.AddColumn(col("ID")))) })
            .isEqualTo(top)
        assertThat(
            answer {
                refuse.alters.alterTable(
                    cat,
                    "ns",
                    "t",
                    listOf(AlterOp.AddColumn(col("KIND", ColType.STRING), parent = "Payload")),
                )
            },
        ).isEqualTo(nested)
        assertThat(answer { refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("other", "ID"))) })
            .isEqualTo(top)
        assertThat(
            answer { refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("Payload.Note", "KIND"))) },
        ).isEqualTo(nested)
        assertThat(counted(cat, "column")).isEqualTo(4.0)
        assertThat(head(cat)).isEqualTo(before)

        // Each accepted request below collides with exactly one sibling.
        val renamed =
            accept.alters.alterTable(
                cat,
                "ns",
                "t",
                listOf(AlterOp.RenameColumn("other", "ID"), AlterOp.RenameColumn("Payload.Note", "KIND")),
            )
        assertThat(names(renamed.columns)).containsExactly("Id", "ID", "Payload")
        assertThat(names(column(renamed, "Payload").children)).containsExactly("Kind", "KIND")
        assertThat(counted(cat, "column")).isEqualTo(6.0)
        store.createTable(cat, "ns", "t2", listOf(col("Id"), struct("Payload", col("Kind", ColType.STRING))))
        val added =
            accept.alters.alterTable(
                cat,
                "ns",
                "t2",
                listOf(
                    AlterOp.AddColumn(col("ID")),
                    AlterOp.AddColumn(col("KIND", ColType.STRING), parent = "Payload"),
                ),
            )
        assertThat(names(added.columns)).containsExactly("Id", "Payload", "ID")
        assertThat(names(column(added, "Payload").children)).containsExactly("Kind", "KIND")
        assertThat(counted(cat, "column")).isEqualTo(8.0)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a definition with fold-equal sibling columns is refused with the flag on and accepted and counted with it off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        val flat = listOf(col("Id"), col("ID"))
        val nested = listOf(col("id"), struct("Payload", col("Kind", ColType.STRING), col("KIND", ColType.STRING)))
        // The design fixes 422 `validation`; this wording is the contract's
        // (ColumnTrees.validateSiblings), not the design's.
        assertThat(answer { refuse.store.createTable(cat, "ns", "flat", flat) }).isEqualTo(
            invalid(
                "duplicate column names: [[ID, Id]] differ only by case, and column names are compared ignoring " +
                    "ASCII case",
            ),
        )
        assertThat(answer { refuse.store.createTable(cat, "ns", "nested", nested) }).isEqualTo(
            invalid(
                "duplicate column names in 'Payload': [[KIND, Kind]] differ only by case, and column names are " +
                    "compared ignoring ASCII case",
            ),
        )
        assertThat(counted(cat, "column")).isEqualTo(2.0)
        assertThat(tables(cat, "ns")).isEmpty()
        assertThat(names(accept.store.createTable(cat, "ns", "flat", flat).columns)).containsExactly("Id", "ID")
        val created = accept.store.createTable(cat, "ns", "nested", nested)
        assertThat(names(column(created, "Payload").children)).containsExactly("Kind", "KIND")
        assertThat(counted(cat, "column")).isEqualTo(4.0)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a column starting with _hog in another case is refused with the flag on and accepted and counted with it off`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "t", listOf(col("id"), col("other")))
        val top = listOf(col("_HOG_ROW_ID"))
        val nested = listOf(col("id"), struct("Payload", col("_Hog_x")))
        assertThat(answer { refuse.store.createTable(cat, "ns", "top", top) }).isEqualTo(reservedPrefix("_HOG_ROW_ID"))
        assertThat(answer { refuse.store.createTable(cat, "ns", "nested", nested) })
            .isEqualTo(reservedPrefix("Payload._Hog_x"))
        assertThat(answer { refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.AddColumn(col("_Hog_y")))) })
            .isEqualTo(reservedPrefix("_Hog_y"))
        assertThat(answer { refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("other", "_HOG_z"))) })
            .isEqualTo(reservedPrefix("_HOG_z"))
        assertThat(counted(cat, "reserved_column")).isEqualTo(4.0)
        assertThat(tables(cat, "ns")).containsExactly("t")
        assertThat(names(accept.store.createTable(cat, "ns", "top", top).columns)).containsExactly("_HOG_ROW_ID")
        assertThat(names(column(accept.store.createTable(cat, "ns", "nested", nested), "Payload").children))
            .containsExactly("_Hog_x")
        val altered =
            accept.alters.alterTable(
                cat,
                "ns",
                "t",
                listOf(AlterOp.AddColumn(col("_Hog_y")), AlterOp.RenameColumn("other", "_HOG_z")),
            )
        assertThat(names(altered.columns)).containsExactly("id", "_HOG_z", "_Hog_y")
        assertThat(counted(cat, "reserved_column")).isEqualTo(8.0)
    }

    // ---- what is refused today and stays refused whatever the flag says ------

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an exact duplicate namespace, view, table rename or column is refused whatever the flag says, and not counted`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Sales")
        store.createNamespace(cat, "ns")
        store.createTable(
            cat,
            "ns",
            "Events",
            listOf(col("Id"), col("other"), struct("Payload", col("Kind"), col("Note"))),
        )
        store.createTable(cat, "ns", "spare", listOf(col("id")))
        accept.views.create(cat, "ns", "Daily", "SELECT 1")
        for (ports in listOf(accept, refuse)) {
            assertThat(answer { ports.store.createNamespace(cat, "Sales") })
                .isEqualTo(exists("namespace 'Sales' already exists"))
            assertThat(answer { ports.views.create(cat, "ns", "Daily", "SELECT 1") })
                .isEqualTo(exists("view 'Daily' already exists in namespace 'ns'"))
            assertThat(answer { ports.alters.alterTable(cat, "ns", "spare", listOf(AlterOp.RenameTable("Events"))) })
                .isEqualTo(exists("table 'Events' already exists in namespace 'ns'"))
            assertThat(answer { ports.alters.alterTable(cat, "ns", "Events", listOf(AlterOp.AddColumn(col("Id")))) })
                .isEqualTo(invalid("column 'Id' already exists"))
            assertThat(
                answer {
                    ports.alters.alterTable(
                        cat,
                        "ns",
                        "Events",
                        listOf(AlterOp.AddColumn(col("Kind"), parent = "Payload")),
                    )
                },
            ).isEqualTo(invalid("column 'Kind' of struct 'Payload' already exists"))
            assertThat(
                answer { ports.alters.alterTable(cat, "ns", "Events", listOf(AlterOp.RenameColumn("other", "Id"))) },
            )
                .isEqualTo(invalid("column 'Id' already exists"))
            assertThat(
                answer {
                    ports.alters.alterTable(cat, "ns", "Events", listOf(AlterOp.RenameColumn("Payload.Note", "Kind")))
                },
            ).isEqualTo(invalid("column 'Kind' of struct 'Payload' already exists"))
            assertThat(answer { ports.store.createTable(cat, "ns", "dup", listOf(col("id"), col("id"))) })
                .isEqualTo(invalid("duplicate column names: [id]"))
            assertThat(
                answer {
                    ports.store.createTable(
                        cat,
                        "ns",
                        "dup",
                        listOf(struct("Payload", col("Kind"), col("Kind"))),
                    )
                },
            ).isEqualTo(invalid("duplicate column names in 'Payload': [Kind]"))
            assertThat(answer { ports.store.createTable(cat, "ns", "dup", listOf(col("_hog_x"))) })
                .isEqualTo(reservedPrefix("_hog_x"))
            assertThat(answer { ports.store.createTable(cat, "ns", "dup", listOf(struct("Payload", col("_hog_x")))) })
                .isEqualTo(reservedPrefix("Payload._hog_x"))
            assertThat(answer { ports.alters.alterTable(cat, "ns", "spare", listOf(AlterOp.AddColumn(col("_hog_y")))) })
                .isEqualTo(reservedPrefix("_hog_y"))
        }
        assertThat(countedAnyKind(cat)).isEqualTo(0.0)
        assertThat(namespaces(cat)).containsExactlyInAnyOrder("Sales", "ns")
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "spare")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an exact duplicate table is refused whatever the flag says, naming the table and its namespace`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        // PostgreSQL's wording today, which CollidingNames.tableExists repeats;
        // Hoglite's exact duplicate answers `table 'ns.Events' already exists
        // in catalog '<cat>'` at the contract commit.
        for (ports in listOf(accept, refuse)) {
            assertThat(answer { ports.store.createTable(cat, "ns", "Events", listOf(col("id"))) })
                .isEqualTo(exists("table 'Events' already exists in namespace 'ns'"))
        }
        assertThat(countedAnyKind(cat)).isEqualTo(0.0)
    }

    // ---- the object's own name -----------------------------------------------

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a case-only rename of a table or a column is allowed with the flag on and not counted`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("Id"), struct("Payload", col("Kind"))))
        val table = refuse.alters.alterTable(cat, "ns", "Events", listOf(AlterOp.RenameTable("EVENTS")))
        assertThat(table.name).isEqualTo("EVENTS")
        val renamed =
            refuse.alters.alterTable(
                cat,
                "ns",
                "EVENTS",
                listOf(AlterOp.RenameColumn("Id", "ID"), AlterOp.RenameColumn("Payload.Kind", "KIND")),
            )
        assertThat(names(renamed.columns)).containsExactly("ID", "Payload")
        assertThat(names(column(renamed, "Payload").children)).containsExactly("KIND")
        assertThat(tables(cat, "ns")).containsExactly("EVENTS")
        assertThat(countedAnyKind(cat)).isEqualTo(0.0)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a dropped name is created again in another case with the flag on and not counted`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Sales")
        store.dropNamespace(cat, "Sales", author = "tester", message = "m")
        assertThat(refuse.store.createNamespace(cat, "sales").name).isEqualTo("sales")

        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("Id"), col("other")))
        store.dropTable(cat, "ns", "Events", author = "tester", message = "m")
        assertThat(refuse.store.createTable(cat, "ns", "events", listOf(col("id"))).name).isEqualTo("events")

        accept.views.create(cat, "ns", "Daily", "SELECT 1")
        accept.views.drop(cat, "ns", "Daily", author = "tester", message = "m")
        assertThat(refuse.views.create(cat, "ns", "daily", "SELECT 1").name).isEqualTo("daily")

        // A dropped table's name is free for a view and the other way round.
        store.createTable(cat, "ns", "Hourly", listOf(col("id")))
        store.dropTable(cat, "ns", "Hourly", author = "tester", message = "m")
        assertThat(refuse.views.create(cat, "ns", "HOURLY", "SELECT 1").name).isEqualTo("HOURLY")
        accept.views.create(cat, "ns", "Weekly", "SELECT 1")
        accept.views.drop(cat, "ns", "Weekly", author = "tester", message = "m")
        assertThat(refuse.store.createTable(cat, "ns", "WEEKLY", listOf(col("id"))).name).isEqualTo("WEEKLY")

        store.createTable(cat, "ns", "t", listOf(col("Id"), col("other")))
        accept.alters.alterTable(cat, "ns", "t", listOf(AlterOp.DropColumn("Id")))
        val added = refuse.alters.alterTable(cat, "ns", "t", listOf(AlterOp.AddColumn(col("id"))))
        assertThat(names(added.columns)).containsExactly("other", "id")

        assertThat(namespaces(cat)).containsExactlyInAnyOrder("sales", "ns")
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("events", "WEEKLY", "t")
        assertThat(views(cat, "ns")).containsExactlyInAnyOrder("daily", "HOURLY")
        assertThat(countedAnyKind(cat)).isEqualTo(0.0)
    }

    // ---- destructive requests through another spelling -------------------------

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `truncate and drop through another spelling reach the stored table`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        val uuid = store.createTable(cat, "Analytics", "Events", listOf(col("id"))).tableUuid
        store.commit(cat, append(cat, "Analytics", "Events", file("s3://hoglake-it/$cat/a.parquet")))
        // The refusals on the way name the table as stored, in the detail
        // and in the machine-read `tables`, whatever spelling was asked for.
        val stale = UUID.randomUUID()
        val recreated =
            409 to
                ApiErrorDto(
                    error = "table_recreated",
                    detail =
                        "table 'Analytics.Events' no longer has the expected UUID: it was recreated; " +
                            "re-read it before retrying",
                    tables = listOf("Analytics.Events"),
                    retry = "re-prepare",
                )
        assertThat(answer { store.truncateTable(cat, "ANALYTICS", "EVENTS", stale, author = "t", message = "m") })
            .isEqualTo(recreated)
        assertThat(answer { store.dropTable(cat, "analytics", "events", stale, author = "t", message = "m") })
            .isEqualTo(recreated)
        assertThat(
            answer {
                accept.alters.alterTable(
                    cat,
                    "analytics",
                    "EVENTS",
                    listOf(AlterOp.SetTableComment("c")),
                    expectedTableUuid = stale,
                )
            },
        ).isEqualTo(recreated)
        assertThat(answer { store.listFiles(cat, "analytics", "events", partitionFilter = mapOf(5 to "x")) })
            .isEqualTo(invalid("partition key_index 5 is out of range for table 'Analytics.Events' (0 partition keys)"))
        val beforeTruncate = head(cat)
        store.truncateTable(cat, "analytics", "events", uuid, author = "tester", message = "m")
        assertThat(store.listFiles(cat, "Analytics", "Events")).isEmpty()
        assertThat(answer { store.changes(cat, "ANALYTICS", "events", beforeTruncate) }).isEqualTo(
            409 to
                ApiErrorDto(
                    error = "reconciliation_required",
                    detail =
                        "table 'Analytics.Events' was truncated or replaced at snapshot ${beforeTruncate + 1}; " +
                            "changefeed window ($beforeTruncate, ${beforeTruncate + 1}] cannot represent this " +
                            "deletion. Reconcile the destination from a full snapshot before advancing its checkpoint.",
                ),
        )
        store.dropTable(cat, "ANALYTICS", "EVENTS", expectedTableUuid = uuid, author = "tester", message = "m")
        assertThat(tables(cat, "Analytics")).isEmpty()
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a drop through another spelling reaches the stored view`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        accept.views.create(cat, "Analytics", "Daily", "SELECT 1")
        accept.views.drop(cat, "analytics", "DAILY", author = "tester", message = "m")
        assertThat(views(cat, "Analytics")).isEmpty()
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a column drop through another spelling reaches the stored column`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "t", listOf(col("id"), col("UserId"), struct("Payload", col("Kind"), col("Note"))))
        val dropped =
            accept.alters.alterTable(
                cat,
                "ns",
                "T",
                listOf(AlterOp.DropColumn("userid"), AlterOp.DropColumn("PAYLOAD.KIND")),
            )
        assertThat(names(dropped.columns)).containsExactly("id", "Payload")
        assertThat(names(column(dropped, "Payload").children)).containsExactly("Note")
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a namespace drop through another spelling reaches the stored namespace`(backend: Backend) {
        select(backend)
        val cat = catalog()
        val id = store.createNamespace(cat, "Analytics").namespaceId
        store.createNamespace(cat, "other")
        // The refusals on the way name the namespace as stored.
        assertThat(answer { store.dropNamespace(cat, "ANALYTICS", id + 99, author = "t", message = "m") })
            .isEqualTo(conflict("namespace 'Analytics' no longer has the expected identity"))
        store.createTable(cat, "Analytics", "Events", listOf(col("id")))
        accept.views.create(cat, "Analytics", "Daily", "SELECT 1")
        assertThat(answer { store.dropNamespace(cat, "analytics", id, author = "t", message = "m") }).isEqualTo(
            409 to
                ApiErrorDto(
                    error = "namespace_not_empty",
                    detail = "namespace 'Analytics' in catalog '$cat' is not empty: 1 table(s) and 1 view(s) remain",
                ),
        )
        store.dropTable(cat, "Analytics", "Events", author = "t", message = "m")
        assertThat(answer { store.dropNamespace(cat, "analytics", id, author = "t", message = "m") }).isEqualTo(
            409 to
                ApiErrorDto(
                    error = "namespace_not_empty",
                    detail = "namespace 'Analytics' in catalog '$cat' is not empty: 1 view(s) remain",
                ),
        )
        accept.views.drop(cat, "Analytics", "Daily", author = "t", message = "m")
        store.dropNamespace(cat, "analytics", expectedNamespaceId = id, author = "tester", message = "m")
        assertThat(namespaces(cat)).containsExactly("other")
    }

    /** A contained namespace's refusals, requested in another spelling, name it as stored. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a contained namespace's refusals through another spelling name the stored namespace`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Acme")
        store.setNamespaceContainment(cat, "Acme", NamespaceContainment("team_id", 7))
        store.createTable(cat, "Acme", "t", listOf(col("id")))
        assertThat(answer { store.dropNamespace(cat, "ACME", author = "t", message = "m", mayDropContained = false) })
            .isEqualTo(
                403 to
                    ApiErrorDto(
                        error = "forbidden",
                        detail = "namespace 'Acme' is contained; only an operator may drop it",
                    ),
            )
        assertThat(answer { store.setNamespaceContainment(cat, "acme", null) }).isEqualTo(
            409 to
                ApiErrorDto(
                    error = "namespace_not_empty",
                    detail =
                        "namespace 'Acme' still holds tables or views; containment can only be cleared from an " +
                            "empty namespace",
                ),
        )
    }

    // ---- paths: a commit spelled otherwise registers under the stored spelling ----

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a commit naming a plain table in another spelling registers its files to the stored table`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        store.createTable(cat, "Analytics", "Events", listOf(col("id")))
        // No enforced prefix: files are found by their registered paths.
        store.commit(cat, append(cat, "analytics", "events", file("s3://hoglake-it/$cat/anywhere/a.parquet")))
        assertThat(store.listFiles(cat, "Analytics", "Events").map { it.path })
            .containsExactly("s3://hoglake-it/$cat/anywhere/a.parquet")
    }

    /** `Analytics.Events` (day, v), identity-partitioned on day with the object-prefix layout on it. */
    private fun objectPrefixTable(): String {
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        store.createTable(cat, "Analytics", "Events", listOf(col("day"), col("v")))
        accept.alters.alterTable(
            cat,
            "Analytics",
            "Events",
            listOf(
                AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY))),
                AlterOp.SetObjectPrefixField("day"),
            ),
        )
        return cat
    }

    /** The refusal of [path] on `Analytics.<table>`, every name in it stored. */
    private fun objectPrefixRefusal(
        cat: String,
        path: String,
        table: String = "Events",
    ): Pair<Int, ApiErrorDto> {
        val root = "s3://hoglake-it/$cat/data/Analytics/$table/"
        return 422 to
            ApiErrorDto(
                error = "object_prefix_violation",
                detail =
                    "1 file(s) registered to Analytics.$table break its object-prefix layout: $path " +
                        "(expected under ${root}day=20401/). Every data file and deletion vector of Analytics.$table " +
                        "lives under ${root}day=<value>/, <value> being the data file's identity partition value " +
                        "for 'day' (a DV's: its target's), with column stats proving every row holds it; re-read the " +
                        "table and re-prepare, replaying this request cannot succeed",
                tables = listOf("Analytics.$table"),
                retry = "re-prepare",
            )
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an object-prefix table spelled exactly refuses a file outside its stored prefix`(backend: Backend) {
        select(backend)
        val cat = objectPrefixTable()
        val before = registered(cat)
        val stray = "s3://hoglake-it/$cat/data/analytics/events/day=20401/a.parquet"
        assertThat(answer { store.commit(cat, append(cat, "Analytics", "Events", file(stray, listOf("20401")))) })
            .isEqualTo(objectPrefixRefusal(cat, stray))
        assertThat(registered(cat)).isEqualTo(before)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an object-prefix table named in another spelling takes paths under the stored spelling only`(
        backend: Backend,
    ) {
        select(backend)
        val cat = objectPrefixTable()
        val before = registered(cat)
        val stray = "s3://hoglake-it/$cat/data/analytics/events/day=20401/a.parquet"
        assertThat(answer { store.commit(cat, append(cat, "analytics", "events", file(stray, listOf("20401")))) })
            .isEqualTo(objectPrefixRefusal(cat, stray))
        assertThat(registered(cat)).isEqualTo(before)
        val good = "s3://hoglake-it/$cat/data/Analytics/Events/day=20401/b.parquet"
        store.commit(cat, append(cat, "ANALYTICS", "events", file(good, listOf("20401"))))
        assertThat(store.listFiles(cat, "Analytics", "Events").map { it.path }).containsExactly(good)
    }

    /**
     * A commit to one member of a legacy pair validates against THAT
     * table's layout and spec, not its twin's: the commit plan reads them
     * through the exact-first resolution. `Events` is created first, so a
     * read without the order would take it, and it has no layout.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a commit to a legacy pair member is checked against that member's object-prefix layout`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Analytics")
        store.createTable(cat, "Analytics", "Events", listOf(col("day"), col("v")))
        store.createTable(cat, "Analytics", "events", listOf(col("day"), col("v")))
        accept.alters.alterTable(
            cat,
            "Analytics",
            "events",
            listOf(
                AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY))),
                AlterOp.SetObjectPrefixField("day"),
            ),
        )
        val before = registered(cat)
        val stray = "s3://hoglake-it/$cat/data/Analytics/Events/day=20401/a.parquet"
        assertThat(answer { store.commit(cat, append(cat, "Analytics", "events", file(stray, listOf("20401")))) })
            .isEqualTo(objectPrefixRefusal(cat, stray, table = "events"))
        assertThat(registered(cat)).isEqualTo(before)
    }

    /** Namespace `Acme`, contained for team_id = 7, holding table `ev`. */
    private fun containedNamespace(): String {
        val cat = catalog()
        store.createNamespace(cat, "Acme")
        store.setNamespaceContainment(cat, "Acme", NamespaceContainment("team_id", 7))
        store.createTable(cat, "Acme", "ev", listOf(col("id")))
        return cat
    }

    private fun containmentRefusal(
        cat: String,
        path: String,
    ) = 422 to
        ApiErrorDto(
            error = "containment_violation",
            detail =
                "namespace 'Acme' is contained: its files must live under s3://hoglake-it/$cat/data/Acme/; " +
                    "refused Acme.ev path '$path'",
            tables = listOf("Acme.ev"),
            retry = "re-prepare",
        )

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a contained namespace spelled exactly refuses a file outside its stored prefix`(backend: Backend) {
        select(backend)
        val cat = containedNamespace()
        val before = registered(cat)
        val stray = "s3://hoglake-it/$cat/data/acme/ev/a.parquet"
        assertThat(answer { store.commit(cat, append(cat, "Acme", "ev", file(stray))) })
            .isEqualTo(containmentRefusal(cat, stray))
        assertThat(registered(cat)).isEqualTo(before)
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a contained namespace named in another spelling takes paths under the stored spelling only`(
        backend: Backend,
    ) {
        select(backend)
        val cat = containedNamespace()
        val before = registered(cat)
        val stray = "s3://hoglake-it/$cat/data/acme/ev/a.parquet"
        assertThat(answer { store.commit(cat, append(cat, "acme", "ev", file(stray))) })
            .isEqualTo(containmentRefusal(cat, stray))
        assertThat(registered(cat)).isEqualTo(before)
        val good = "s3://hoglake-it/$cat/data/Acme/ev/b.parquet"
        store.commit(cat, append(cat, "ACME", "ev", file(good)))
        assertThat(store.listFiles(cat, "Acme", "ev").map { it.path }).containsExactly(good)
    }

    // ---- the reused-name refusal for a contained namespace ----------------------

    /** A catalog where namespace [dropped] held a table and was dropped. */
    private fun droppedNamespaceThatHeldATable(dropped: String): String {
        val cat = catalog()
        store.createNamespace(cat, dropped)
        store.createTable(cat, dropped, "t", listOf(col("id")))
        store.dropTable(cat, dropped, "t", author = "tester", message = "m")
        store.dropNamespace(cat, dropped, author = "tester", message = "m")
        return cat
    }

    private fun reusedName(name: String) =
        409 to
            ApiErrorDto(
                error = "commit_conflict",
                detail =
                    "namespace name '$name' is held by another live namespace or has belonged to another, " +
                        "dropped namespace in this catalog; only a name no other namespace has had can be marked " +
                        "contained",
            )

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a contained mark is refused for a name a dropped namespace that held a table had`(backend: Backend) {
        select(backend)
        val marked = NamespaceContainment("team_id", 5)
        val cat = droppedNamespaceThatHeldATable("Acme")
        store.createNamespace(cat, "Acme")
        assertThat(answer { store.setNamespaceContainment(cat, "Acme", marked) }).isEqualTo(reusedName("Acme"))
        assertThat(store.getNamespace(cat, "Acme").containment).isNull()
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a contained mark is refused for a name fold-equal to one a dropped namespace that held a table had`(
        backend: Backend,
    ) {
        select(backend)
        val marked = NamespaceContainment("team_id", 5)
        val cat = droppedNamespaceThatHeldATable("Acme")
        store.createNamespace(cat, "acme")
        assertThat(answer { store.setNamespaceContainment(cat, "acme", marked) }).isEqualTo(reusedName("acme"))
        assertThat(store.getNamespace(cat, "acme").containment).isNull()
        // Through another spelling of the live namespace too: the refusal names the stored one.
        assertThat(answer { store.setNamespaceContainment(cat, "ACME", marked) }).isEqualTo(reusedName("acme"))
    }

    // ---- a name taken by both a table and a view; replacement targets -----

    /**
     * Fold-equal to a table AND a view: the refusal names the sibling of the
     * kind being created first (a table for a table create or rename, a view
     * for a view create), and only that collision is counted.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a name fold-equal to both a table and a view reports the sibling of its own kind first`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        accept.views.create(cat, "ns", "EVENTS", "SELECT 1")
        store.createTable(cat, "ns", "Other", listOf(col("id")))
        val before = listOf("table", "view", "table_view").map { counted(cat, it) }

        assertThat(answer { refuse.store.createTable(cat, "ns", "events", listOf(col("id"))) })
            .isEqualTo(exists("table 'Events' already exists in namespace 'ns'"))
        assertThat(answer { refuse.alters.alterTable(cat, "ns", "Other", listOf(AlterOp.RenameTable("events"))) })
            .isEqualTo(exists("table 'Events' already exists in namespace 'ns'"))
        assertThat(answer { refuse.views.create(cat, "ns", "events", "SELECT 1") })
            .isEqualTo(exists("view 'EVENTS' already exists in namespace 'ns'"))
        assertThat(listOf("table", "view", "table_view").map { counted(cat, it) })
            .isEqualTo(listOf(before[0] + 2, before[1] + 1, before[2]))
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "Other")
    }

    private fun conflict(detail: String) = 409 to ApiErrorDto(error = "commit_conflict", detail = detail)

    private fun creation(
        name: String,
        replacement: ReplacementTarget?,
    ) = TableCreationDefinition(
        "NS",
        name,
        listOf(col("id")),
        replacement = replacement,
        author = "test",
        message = "create",
    )

    private fun publish(
        ports: Ports,
        cat: String,
        definition: TableCreationDefinition,
    ): Pair<String, String?> {
        val op = UUID.randomUUID()
        val prepared = ports.creations.prepare(cat, op, definition)
        val published =
            ports.creations.publish(cat, op, listOf(FileRegistration(prepared.writePath + "a.parquet", 10, 100, 50)))
        return published.state to published.reason
    }

    /** A guarded replacement names its target, so the target resolves by fold. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a guarded replacement in another spelling replaces the stored table`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        val old = store.createTable(cat, "ns", "Events", listOf(col("id")))
        val read = head(cat)
        assertThat(publish(accept, cat, creation("EVENTS", ReplacementTarget(old.tableUuid, read))).first)
            .isEqualTo("committed")
        assertThat(tables(cat, "ns")).hasSize(1)
        assertThat(store.getTable(cat, "ns", "events").tableUuid).isNotEqualTo(old.tableUuid)
    }

    /** Replace-if-absent in another spelling: the target exists by fold at the read snapshot. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a replace-if-absent in another spelling finds the stored table and is refused at prepare`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        val read = head(cat)
        val absent = creation("EVENTS", ReplacementTarget(null, read))
        assertThat(answer { accept.creations.prepare(cat, UUID.randomUUID(), absent) })
            .isEqualTo(conflict("replacement target does not match read snapshot"))
        assertThat(tables(cat, "ns")).containsExactly("Events")
    }

    /**
     * A plain atomic creation TAKES its name (docs/identifier-case.md,
     * rollout step 3): only the exact spelling is an existing target, and a
     * fold-equal live table is a staged collision, as on `createTable`. With
     * the flag on it is the durable `rejected`/`target_exists`; with it off
     * the creation commits. Counted once either way.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a plain atomic creation in another spelling of a live table is staged`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        assertThat(publish(refuse, cat, creation("eVeNtS", null))).isEqualTo("rejected" to "target_exists")
        assertThat(tables(cat, "ns")).containsExactly("Events")
        assertThat(counted(cat, "table")).isEqualTo(1.0)
        assertThat(publish(accept, cat, creation("EVENTS", null))).isEqualTo("committed" to null)
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS")
        assertThat(counted(cat, "table")).isEqualTo(2.0)
        // The exact spelling is the target, durable whatever the flag says, and not counted.
        for (ports in listOf(accept, refuse)) {
            assertThat(publish(ports, cat, creation("Events", null))).isEqualTo("rejected" to "target_exists")
        }
        assertThat(countedAnyKind(cat)).isEqualTo(2.0)
    }

    /** A legacy pair is a collision to a plain creation, never `ambiguous_name`. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a plain atomic creation fold-equal to a legacy pair is staged, never ambiguous`(backend: Backend) {
        select(backend)
        val cat = legacyPairs()
        val before = counted(cat, "table")
        assertThat(publish(refuse, cat, creation("events", null))).isEqualTo("rejected" to "target_exists")
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS", "t")
        assertThat(counted(cat, "table")).isEqualTo(before + 1)
        assertThat(publish(accept, cat, creation("events", null))).isEqualTo("committed" to null)
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS", "events", "t")
        assertThat(counted(cat, "table")).isEqualTo(before + 2)
    }

    /** A view in any spelling holding the name: the same staged answer, counted as `table_view`. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a plain atomic creation fold-equal to a view is staged as table_view`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        accept.views.create(cat, "ns", "Daily", "SELECT 1")
        assertThat(publish(refuse, cat, creation("DAILY", null))).isEqualTo("rejected" to "target_exists")
        assertThat(tables(cat, "ns")).isEmpty()
        assertThat(counted(cat, "table_view")).isEqualTo(1.0)
        assertThat(publish(accept, cat, creation("DAILY", null))).isEqualTo("committed" to null)
        assertThat(tables(cat, "ns")).containsExactly("DAILY")
        assertThat(counted(cat, "table_view")).isEqualTo(2.0)
    }

    /**
     * Replace-if-absent read at S when nothing like `events` existed; `Events`
     * is created at S+1. Prepare (at S) passes; publish finds `Events` by fold,
     * as prepare would at head: `target_changed`, whatever the flag says.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a replace-if-absent raced by a create in another spelling is target_changed at publish`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        val read = head(cat)
        val ops = listOf(accept, refuse).map { it to UUID.randomUUID() }
        val prepared =
            ops.map {
                    (ports, op) ->
                ports.creations.prepare(cat, op, creation("events", ReplacementTarget(null, read)))
            }
        store.createTable(cat, "ns", "Events", listOf(col("id")))
        for ((i, pair) in ops.withIndex()) {
            val (ports, op) = pair
            val done =
                ports.creations.publish(
                    cat,
                    op,
                    listOf(FileRegistration(prepared[i].writePath + "a.parquet", 10, 100, 50)),
                )
            assertThat(done.state to done.reason).isEqualTo("rejected" to "target_changed")
        }
        assertThat(tables(cat, "ns")).containsExactly("Events")
    }

    /**
     * A guarded replacement prepared against `Events` (requested as `events`),
     * and then a twin `EVENTS` created: the target lookup is ambiguous at
     * publish, which is the durable `target_changed`, never a 422 that leaves
     * the receipt `prepared`.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a replacement whose target turned ambiguous after prepare is target_changed`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        val old = store.createTable(cat, "ns", "Events", listOf(col("id")))
        val op = UUID.randomUUID()
        val prepared =
            accept.creations.prepare(
                cat,
                op,
                creation("events", ReplacementTarget(old.tableUuid, head(cat))),
            )
        store.createTable(cat, "ns", "EVENTS", listOf(col("id")))
        val files = listOf(FileRegistration(prepared.writePath + "a.parquet", 10, 100, 50))
        val done = accept.creations.publish(cat, op, files)
        assertThat(done.state to done.reason).isEqualTo("rejected" to "target_changed")
        assertThat(accept.creations.status(cat, op).state).isEqualTo("rejected")
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS")
    }

    /** The namespace twin: prepared in `NS` (requested as `ns`), then `Ns` created: `namespace_changed`. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a creation whose namespace turned ambiguous after prepare is namespace_changed`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "NS")
        val op = UUID.randomUUID()
        val prepared =
            accept.creations.prepare(
                cat,
                op,
                TableCreationDefinition("ns", "events", listOf(col("id")), author = "test", message = "create"),
            )
        store.createNamespace(cat, "Ns")
        val files = listOf(FileRegistration(prepared.writePath + "a.parquet", 10, 100, 50))
        val done = accept.creations.publish(cat, op, files)
        assertThat(done.state to done.reason).isEqualTo("rejected" to "namespace_changed")
        assertThat(tables(cat, "NS")).isEmpty()
    }

    /**
     * Two fold-equal views live (`events`, `EVENTS`): a refused table names
     * the contract's first candidate, the exact spelling, else by bytes.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a refusal against a legacy group names the exact spelling first, then by bytes`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        accept.views.create(cat, "ns", "events", "SELECT 1")
        accept.views.create(cat, "ns", "EVENTS", "SELECT 2")
        assertThat(answer { refuse.store.createTable(cat, "ns", "events", listOf(col("id"))) })
            .isEqualTo(exists("view 'events' already exists in namespace 'ns'"))
        assertThat(answer { refuse.store.createTable(cat, "ns", "Events", listOf(col("id"))) })
            .isEqualTo(exists("view 'EVENTS' already exists in namespace 'ns'"))
    }

    /** A LIVE fold-equal twin that has held a table refuses the mark with the same text. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a contained mark is refused for a name a live fold-equal twin that holds a table has`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "Acme")
        store.createTable(cat, "Acme", "t", listOf(col("id")))
        store.createNamespace(cat, "ACME")
        assertThat(answer { store.setNamespaceContainment(cat, "ACME", NamespaceContainment("team_id", 5)) })
            .isEqualTo(reusedName("ACME"))
        assertThat(store.getNamespace(cat, "ACME").containment).isNull()
    }

    /**
     * Publishes [definition] twice with the same files: the second call is
     * the client's retry, and must answer the receipt the first left.
     */
    private fun publishTwice(
        ports: Ports,
        cat: String,
        definition: TableCreationDefinition,
    ): List<Pair<String, String?>> {
        val op = UUID.randomUUID()
        val prepared = ports.creations.prepare(cat, op, definition)
        val files = listOf(FileRegistration(prepared.writePath + "a.parquet", 10, 100, 50))
        return (1..2).map { ports.creations.publish(cat, op, files).let { it.state to it.reason } }
    }

    /**
     * A guarded replacement stages against relations fold-equal to its
     * target, as any creation does; the target itself is excluded by id.
     * With the flag on, a live twin `EVENTS` makes the replacement of
     * `Events` the durable `rejected`/`target_exists` a plain creation gets,
     * never a 409 that leaves the receipt `prepared`: the retry answers the
     * same receipt, and nothing is applied. With it off the replacement
     * commits. Counted once per publish that reached the staging (a retry of
     * a settled receipt does not).
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a guarded replacement of a legacy pair member is staged, durably rejected with the flag on`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        val old = store.createTable(cat, "ns", "Events", listOf(col("id")))
        val twin = store.createTable(cat, "ns", "EVENTS", listOf(col("id")))
        val before = counted(cat, "table")
        val replace = { creation("Events", ReplacementTarget(old.tableUuid, head(cat))) }
        assertThat(publishTwice(refuse, cat, replace())).containsExactly(
            "rejected" to "target_exists",
            "rejected" to "target_exists",
        )
        assertThat(store.getTable(cat, "ns", "Events").tableUuid).isEqualTo(old.tableUuid)
        assertThat(store.getTable(cat, "ns", "EVENTS").tableUuid).isEqualTo(twin.tableUuid)
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS")
        assertThat(counted(cat, "table")).isEqualTo(before + 1)

        assertThat(publishTwice(accept, cat, replace())).containsExactly("committed" to null, "committed" to null)
        assertThat(store.getTable(cat, "ns", "Events").tableUuid).isNotEqualTo(old.tableUuid)
        assertThat(store.getTable(cat, "ns", "EVENTS").tableUuid).isEqualTo(twin.tableUuid)
        assertThat(tables(cat, "ns")).containsExactlyInAnyOrder("Events", "EVENTS")
        assertThat(counted(cat, "table")).isEqualTo(before + 2)
    }

    /** The same for a target with a fold-equal view: one scope, counted as `table_view`. */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a guarded replacement whose target has a fold-equal view is staged, durably rejected with the flag on`(
        backend: Backend,
    ) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        val old = store.createTable(cat, "ns", "Events", listOf(col("id")))
        accept.views.create(cat, "ns", "EVENTS", "SELECT 1")
        val before = listOf("table", "table_view").map { counted(cat, it) }
        val replace = { creation("events", ReplacementTarget(old.tableUuid, head(cat))) }
        assertThat(publishTwice(refuse, cat, replace())).containsExactly(
            "rejected" to "target_exists",
            "rejected" to "target_exists",
        )
        assertThat(store.getTable(cat, "ns", "Events").tableUuid).isEqualTo(old.tableUuid)
        assertThat(tables(cat, "ns")).containsExactly("Events")
        assertThat(views(cat, "ns")).containsExactly("EVENTS")
        assertThat(listOf("table", "table_view").map { counted(cat, it) }).isEqualTo(listOf(before[0], before[1] + 1))

        assertThat(publishTwice(accept, cat, replace())).containsExactly("committed" to null, "committed" to null)
        assertThat(store.getTable(cat, "ns", "events").tableUuid).isNotEqualTo(old.tableUuid)
        assertThat(tables(cat, "ns")).containsExactly("events")
        assertThat(views(cat, "ns")).containsExactly("EVENTS")
        assertThat(listOf("table", "table_view").map { counted(cat, it) }).isEqualTo(listOf(before[0], before[1] + 2))
    }

    /**
     * Replace-if-absent reaches publish past a fold-equal VIEW (its prepare
     * reads tables only), and is staged there like any creation.
     */
    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a replace-if-absent fold-equal to a view is staged, durably rejected with the flag on`(backend: Backend) {
        select(backend)
        val cat = catalog()
        store.createNamespace(cat, "ns")
        accept.views.create(cat, "ns", "Daily", "SELECT 1")
        val before = counted(cat, "table_view")
        val absent = { creation("DAILY", ReplacementTarget(null, head(cat))) }
        assertThat(publishTwice(refuse, cat, absent())).containsExactly(
            "rejected" to "target_exists",
            "rejected" to "target_exists",
        )
        assertThat(tables(cat, "ns")).isEmpty()
        assertThat(views(cat, "ns")).containsExactly("Daily")
        assertThat(counted(cat, "table_view")).isEqualTo(before + 1)

        assertThat(publishTwice(accept, cat, absent())).containsExactly("committed" to null, "committed" to null)
        assertThat(tables(cat, "ns")).containsExactly("DAILY")
        assertThat(views(cat, "ns")).containsExactly("Daily")
        assertThat(counted(cat, "table_view")).isEqualTo(before + 2)
    }
}
