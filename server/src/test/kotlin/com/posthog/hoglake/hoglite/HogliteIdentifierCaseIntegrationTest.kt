package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.TableFileEnds
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.CollidingNames
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowableOfType
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * Case-insensitive names on the live engine (docs/identifier-case.md,
 * "Hoglite"): lookups resolve by fold at head and at a snapshot and
 * answer with stored names; creates and renames into a fold-equal name
 * are staged through the store's [CollidingNames] (counted with the flag
 * off, refused with it on); tables and views are one scope; and the
 * commit port checks paths against stored names. The status, code and
 * body parity with PostgreSQL is HogliteNameCaseParityIntegrationTest's.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteIdentifierCaseIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine

    /** The flag off ([CollidingNames.ACCEPT]): how legacy pairs are seeded. */
    private lateinit var accepting: HogliteCatalogStore

    /** The flag on, over the same engine and tenants. */
    private lateinit var refusing: HogliteCatalogStore

    private val registry = SimpleMeterRegistry()

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
        accepting =
            HogliteCatalogStore(
                engine.client,
                HogliteConformanceEngine.TENANTS,
                collidingNames = CollidingNames.ACCEPT,
                dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
            )
        refusing =
            HogliteCatalogStore(
                engine.client,
                HogliteConformanceEngine.TENANTS,
                collidingNames = CollidingNames(true),
                dataPathTemplate = HogliteConformanceEngine.DATA_PATH_TEMPLATE,
            )
    }

    @AfterAll
    fun stop() {
        if (::engine.isInitialized) engine.close()
    }

    @BeforeEach
    fun bind() = Metrics.bind(registry)

    @AfterEach
    fun unbind() = Metrics.clear()

    private fun counted(
        c: String,
        kind: CollidingNames.Kind,
    ): Double =
        registry.find("hoglake_colliding_names_total").tags("catalog", c, "kind", kind.wire).counter()?.count() ?: 0.0

    private fun catalog(): String {
        val c = HogliteConformanceEngine.uniqueName("case")
        accepting.createCatalog(c, "s3://hoglake-it/$c", null, null)
        return c
    }

    private fun long(name: String) = ColumnDef(name, ColType.LONG)

    private fun table(
        store: HogliteCatalogStore,
        c: String,
        ns: String,
        name: String,
        vararg cols: ColumnDef = arrayOf(long("id")),
    ) = store.createTable(c, ns, name, cols.toList(), null, null)

    private fun refusal(block: () -> Unit) = assertThatThrownBy(block)

    // ---- lookups ------------------------------------------------------------

    @Test
    fun `lookups resolve by fold at head and at a snapshot and answer with stored names`() {
        val c = catalog()
        accepting.createNamespace(c, "Sales", null, null)
        val created = table(accepting, c, "Sales", "Events", long("UserId"))
        assertThat(created.namespace).isEqualTo("Sales")

        val head = accepting.getTable(c, "SALES", "events")
        assertThat(head.tableId).isEqualTo(created.tableId)
        assertThat(head.namespace to head.name).isEqualTo("Sales" to "Events")
        assertThat(accepting.getNamespace(c, "sales").name).isEqualTo("Sales")

        // Renamed later; a read pinned before the rename finds the old name
        // by fold and answers with the name it HAD.
        val before = head.readSnapshotId
        accepting.alters.alterTable(c, "sales", "EVENTS", listOf(AlterOp.RenameTable("Clicks")))
        val pinned = accepting.getTable(c, "sAlEs", "eVeNtS", before, null)
        assertThat(pinned.namespace to pinned.name).isEqualTo("Sales" to "Events")
        assertThatThrownBy { accepting.getTable(c, "sales", "events") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThat(accepting.getTable(c, "sales", "CLICKS").name).isEqualTo("Clicks")
        assertThat(accepting.listTables(c, "SALES", null, null).map { it.name }).containsExactly("Clicks")

        // Columns resolve by fold too: drop through another spelling.
        table(accepting, c, "Sales", "Wide", long("id"), long("UserId"))
        val altered = accepting.alters.alterTable(c, "sales", "wide", listOf(AlterOp.DropColumn("userid")))
        assertThat(altered.columns.map { it.def.name }).containsExactly("id")
        assertThat(altered.namespace to altered.name).isEqualTo("Sales" to "Wide")

        // Views.
        accepting.views.create(c, "SALES", "Daily", "SELECT 1", "trino", null, null)
        val view = accepting.views.get(c, "sales", "DAILY")
        assertThat(view.namespace to view.name).isEqualTo("Sales" to "Daily")
    }

    /**
     * The lookup by fold at a snapshot (time travel, and the scan paths'
     * pinned reads) is one index search on a new tenant: NOCASE cannot use
     * `table_versions_name` past its namespace_id, so without
     * `table_versions_name_nocase` it reads the namespace's whole version
     * history and sorts it.
     */
    @Test
    fun `the table lookup at a snapshot searches the folded version index`() {
        val c = catalog()
        accepting.createNamespace(c, "ns", null, null)
        table(accepting, c, "ns", "Events")
        accepting.catalogOperation(c) {
            val ns = accepting.liveNamespace(c, "ns")
            val at = accepting.getCatalog(c).headSnapshotId
            val plan =
                accepting.queryCatalog(
                    c,
                    "EXPLAIN QUERY PLAN ${HogliteCatalogStore.TABLE_AT_SQL}",
                    ns.namespaceId,
                    "EVENTS",
                    at,
                    at,
                    at,
                    at,
                    "EVENTS",
                ).rows.joinToString("\n") { it.last().asString() }
            assertThat(plan).contains("USING INDEX table_versions_name_nocase (namespace_id=? AND name=?)")
            // At head the scan paths find the table by its head name.
            val head =
                accepting.queryCatalog(
                    c,
                    "EXPLAIN QUERY PLAN ${HogliteCatalogStore.TABLE_AT_HEAD_NAME_SQL}",
                    at,
                    at,
                    "ns",
                    "EVENTS",
                    ns.namespaceId,
                    at,
                    "EVENTS",
                    "EVENTS",
                ).rows.joinToString("\n") { it.last().asString() }
            assertThat(head).contains("USING INDEX tables_live_name_nocase (namespace=? AND name=?)")
            // And answers the stored table, as tableAt does.
            assertThat(accepting.tableForRead(c, ns, "NS", "events", at, headRead = true).name).isEqualTo("Events")
        }
    }

    @Test
    fun `a legacy pair resolves the exact spelling and refuses a fold-only one as ambiguous`() {
        val c = catalog()
        accepting.createNamespace(c, "ns", null, null)
        // Seeded with the flag off, which accepts (and counts) the pair.
        table(accepting, c, "ns", "Events")
        table(accepting, c, "ns", "EVENTS")
        assertThat(counted(c, CollidingNames.Kind.TABLE)).isEqualTo(1.0)

        assertThat(accepting.getTable(c, "ns", "Events").name).isEqualTo("Events")
        assertThat(accepting.getTable(c, "ns", "EVENTS").name).isEqualTo("EVENTS")
        assertThatThrownBy { accepting.getTable(c, "ns", "events") }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
            .hasMessage(
                "table name 'events' is ambiguous in namespace 'ns': it matches 'EVENTS' and 'Events', " +
                    "which differ only by case. Spell one of them exactly",
            )
        // The commit's resolution is the same rule.
        assertThatThrownBy {
            accepting.commit(
                c,
                CommitRequest(appends = listOf(TableAppend("ns", "events", listOf(file(c, "data/ns/x.parquet"))))),
            )
        }.isInstanceOf(HoglakeException.AmbiguousName::class.java)
        assertThat(accepting.listTables(c, "ns", null, null).map { it.name }).containsExactly("EVENTS", "Events")

        // A third spelling: the exact one still wins although two others sort
        // ahead of it by bytes, so the read must put the exact spelling first
        // to see it within CANDIDATE_LIMIT.
        val lower = table(accepting, c, "ns", "events")
        assertThat(accepting.getTable(c, "ns", "events").tableId).isEqualTo(lower.tableId)
        accepting.commit(
            c,
            CommitRequest(appends = listOf(TableAppend("ns", "events", listOf(file(c, "data/ns/y.parquet"))))),
        )
        assertThat(accepting.listFiles(c, "ns", "events", null, null, null, false, null, 0, emptyMap()))
            .hasSize(1)
        assertThat(accepting.listFiles(c, "ns", "Events", null, null, null, false, null, 0, emptyMap()))
            .isEmpty()

        // Namespaces too.
        accepting.createNamespace(c, "Team", null, null)
        accepting.createNamespace(c, "TEAM", null, null)
        assertThat(accepting.getNamespace(c, "Team").name).isEqualTo("Team")
        assertThatThrownBy { accepting.getNamespace(c, "team") }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
        assertThatThrownBy { accepting.getTable(c, "team", "x") }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
        // A third namespace spelling, exact-first as for tables: both the
        // candidate read and the namespace subselect of a table read.
        val third = accepting.createNamespace(c, "team", null, null)
        assertThat(accepting.getNamespace(c, "team").namespaceId).isEqualTo(third.namespaceId)
        table(accepting, c, "team", "x")
        assertThat(accepting.getTable(c, "team", "x").namespace).isEqualTo("team")
    }

    // ---- creates and renames ------------------------------------------------

    @Test
    fun `a fold-equal namespace, table or view is counted with the flag off and refused with it on`() {
        val c = catalog()
        refusing.createNamespace(c, "Sales", null, null)
        refusal { refusing.createNamespace(c, "SALES", null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("namespace 'Sales' already exists")
        assertThat(counted(c, CollidingNames.Kind.NAMESPACE)).isEqualTo(1.0)
        // The exact duplicate is refused whatever the flag says, and not
        // counted with either: its guard runs ahead of the fold check.
        for (store in listOf(accepting, refusing)) {
            refusal { store.createNamespace(c, "Sales", null, null) }
                .isInstanceOf(HoglakeException.AlreadyExists::class.java)
                .hasMessage("namespace 'Sales' already exists")
        }
        assertThat(counted(c, CollidingNames.Kind.NAMESPACE)).isEqualTo(1.0)

        table(refusing, c, "Sales", "Events")
        refusal { table(refusing, c, "sales", "events") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'Events' already exists in namespace 'Sales'")
        for (store in listOf(accepting, refusing)) {
            refusal { table(store, c, "sales", "Events") }
                .isInstanceOf(HoglakeException.AlreadyExists::class.java)
                .hasMessage("table 'Events' already exists in namespace 'Sales'")
        }
        assertThat(counted(c, CollidingNames.Kind.TABLE)).isEqualTo(1.0)

        refusing.views.create(c, "Sales", "Daily", "SELECT 1", "trino", null, null)
        refusal { refusing.views.create(c, "Sales", "DAILY", "SELECT 1", "trino", null, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("view 'Daily' already exists in namespace 'Sales'")
        for (store in listOf(accepting, refusing)) {
            refusal { store.views.create(c, "Sales", "Daily", "SELECT 1", "trino", null, null) }
                .isInstanceOf(HoglakeException.AlreadyExists::class.java)
                .hasMessage("view 'Daily' already exists in namespace 'Sales'")
        }
        assertThat(counted(c, CollidingNames.Kind.VIEW)).isEqualTo(1.0)

        // The flag off: the same requests are counted and land.
        val ns = accepting.createNamespace(c, "SALES", null, null)
        assertThat(ns.name).isEqualTo("SALES")
        assertThat(counted(c, CollidingNames.Kind.NAMESPACE)).isEqualTo(2.0)
        table(accepting, c, "Sales", "EVENTS")
        assertThat(counted(c, CollidingNames.Kind.TABLE)).isEqualTo(2.0)
        accepting.views.create(c, "Sales", "DAILY", "SELECT 1", "trino", null, null)
        assertThat(counted(c, CollidingNames.Kind.VIEW)).isEqualTo(2.0)
        // A refused write is not counted: an exact duplicate, flag off.
        refusal { table(accepting, c, "Sales", "Fresh", long("a"), long("a")) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(counted(c, CollidingNames.Kind.TABLE)).isEqualTo(2.0)
    }

    @Test
    fun `tables and views are one scope, in both orders, same spelling and another case`() {
        val c = catalog()
        refusing.createNamespace(c, "ns", null, null)
        table(refusing, c, "ns", "Events")
        refusing.views.create(c, "ns", "Daily", "SELECT 1", "trino", null, null)

        for (name in listOf("Events", "events")) {
            refusal { refusing.views.create(c, "ns", name, "SELECT 1", "trino", null, null) }
                .isInstanceOf(HoglakeException.AlreadyExists::class.java)
                .hasMessage("table 'Events' already exists in namespace 'ns'")
        }
        for (name in listOf("Daily", "DAILY")) {
            refusal { table(refusing, c, "ns", name) }
                .isInstanceOf(HoglakeException.AlreadyExists::class.java)
                .hasMessage("view 'Daily' already exists in namespace 'ns'")
        }
        refusal { refusing.alters.alterTable(c, "ns", "Events", listOf(AlterOp.RenameTable("daily"))) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("view 'Daily' already exists in namespace 'ns'")
        assertThat(counted(c, CollidingNames.Kind.TABLE_VIEW)).isEqualTo(5.0)

        // The flag off: both land, counted.
        accepting.views.create(c, "ns", "Events", "SELECT 1", "trino", null, null)
        table(accepting, c, "ns", "daily")
        assertThat(counted(c, CollidingNames.Kind.TABLE_VIEW)).isEqualTo(7.0)
        // Each route still reads its own kind.
        assertThat(accepting.getTable(c, "ns", "Events").name).isEqualTo("Events")
        assertThat(accepting.views.get(c, "ns", "Events").sql).isEqualTo("SELECT 1")
    }

    @Test
    fun `a case-only rename of the object itself is legal, and a rename onto a sibling is staged`() {
        val c = catalog()
        refusing.createNamespace(c, "ns", null, null)
        table(refusing, c, "ns", "events", long("id"), long("userid"))
        table(refusing, c, "ns", "Other")

        val renamed = refusing.alters.alterTable(c, "ns", "events", listOf(AlterOp.RenameTable("Events")))
        assertThat(renamed.name).isEqualTo("Events")
        refusal { refusing.alters.alterTable(c, "ns", "Events", listOf(AlterOp.RenameTable("OTHER"))) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'Other' already exists in namespace 'ns'")

        // Columns: a case-only rename of itself, then onto a sibling, then an add.
        val col = refusing.alters.alterTable(c, "ns", "events", listOf(AlterOp.RenameColumn("userid", "UserId")))
        assertThat(col.columns.map { it.def.name }).containsExactly("id", "UserId")
        refusal { refusing.alters.alterTable(c, "ns", "events", listOf(AlterOp.RenameColumn("UserId", "ID"))) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("column 'id' already exists")
        refusal { refusing.alters.alterTable(c, "ns", "events", listOf(AlterOp.AddColumn(long("USERID")))) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("column 'UserId' already exists")
        refusal { refusing.alters.alterTable(c, "ns", "events", listOf(AlterOp.AddColumn(long("_HOG_x")))) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(counted(c, CollidingNames.Kind.COLUMN)).isEqualTo(2.0)
        assertThat(counted(c, CollidingNames.Kind.RESERVED_COLUMN)).isEqualTo(1.0)
        // A create's own definition.
        refusal { table(refusing, c, "ns", "Pair", long("a"), long("A")) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(counted(c, CollidingNames.Kind.COLUMN)).isEqualTo(3.0)

        // The flag off: the add lands, counted once, after its commit.
        val added = accepting.alters.alterTable(c, "ns", "events", listOf(AlterOp.AddColumn(long("USERID"))))
        assertThat(added.columns.map { it.def.name }).containsExactly("id", "UserId", "USERID")
        assertThat(counted(c, CollidingNames.Kind.COLUMN)).isEqualTo(4.0)
    }

    @Test
    fun `dropping Events and then creating events works, with the flag on`() {
        val c = catalog()
        refusing.createNamespace(c, "Ns", null, null)
        table(refusing, c, "Ns", "Events")
        refusing.dropTable(c, "ns", "EVENTS", null, "me", "drop")
        assertThat(table(refusing, c, "ns", "events").name).isEqualTo("events")
        refusing.views.create(c, "Ns", "View", "SELECT 1", "trino", null, null)
        refusing.views.drop(c, "NS", "view", "me", "drop")
        refusing.views.create(c, "Ns", "VIEW", "SELECT 1", "trino", null, null)
        refusing.dropTable(c, "ns", "events", null, "me", "drop")
        refusing.views.drop(c, "ns", "VIEW", "me", "drop")
        refusing.dropNamespace(c, "NS", null, "me", "drop")
        assertThat(refusing.createNamespace(c, "ns", null, null).name).isEqualTo("ns")
        assertThat(counted(c, CollidingNames.Kind.NAMESPACE) + counted(c, CollidingNames.Kind.TABLE)).isZero()
    }

    // ---- the commit port's paths ------------------------------------------

    private fun file(
        c: String,
        rest: String,
        values: List<String?>? = null,
    ) = FileRegistration("s3://hoglake-it/$c/$rest", 10, 100, 50, null, values)

    @Test
    fun `an object-prefix table named in another spelling takes paths under its stored names only`() {
        val c = catalog()
        accepting.createNamespace(c, "Ns", null, null)
        table(accepting, c, "Ns", "Events")
        accepting.alters.alterTable(
            c,
            "ns",
            "events",
            listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY)))),
        )
        accepting.alters.alterTable(c, "NS", "EVENTS", listOf(AlterOp.SetObjectPrefixField("ID")))

        fun append(path: String) =
            accepting.commit(
                c,
                CommitRequest(
                    readSnapshot = accepting.getTable(c, "ns", "events").readSnapshotId,
                    appends = listOf(TableAppend("ns", "events", listOf(file(c, path, listOf("7"))))),
                ),
            )
        refusal { append("data/ns/events/id=7/a.parquet") }
            .isInstanceOf(HoglakeException.ObjectPrefixViolation::class.java)
            .hasMessageContaining("data/Ns/Events/id=<value>/")
        append("data/Ns/Events/id=7/b.parquet")
        assertThat(accepting.listFiles(c, "NS", "EVENTS", null, null, null, false, null, 0, emptyMap()).map { it.path })
            .containsExactly("s3://hoglake-it/$c/data/Ns/Events/id=7/b.parquet")

        // A blind partitioned append is counted under the stored names.
        accepting.commit(
            c,
            CommitRequest(
                appends =
                    listOf(TableAppend("ns", "events", listOf(file(c, "data/Ns/Events/id=7/c.parquet", listOf("7"))))),
            ),
        )
        val blind =
            registry.find("hoglake_blind_partitioned_appends_total")
                .tags("catalog", c, "namespace", "Ns", "table", "Events").counter()
        assertThat(blind?.count()).isEqualTo(1.0)
    }

    @Test
    fun `a contained namespace named in another spelling takes paths under its stored name only`() {
        val c = catalog()
        accepting.createNamespace(c, "Team_5", null, null)
        accepting.setNamespaceContainment(c, "team_5", NamespaceContainment("team_id", 5), "op")
        assertThat(accepting.liveContainment(c, "TEAM_5")).isEqualTo(NamespaceContainment("team_id", 5))
        table(accepting, c, "team_5", "t")

        fun append(path: String) =
            accepting.commit(c, CommitRequest(appends = listOf(TableAppend("TEAM_5", "T", listOf(file(c, path))))))
        refusal { append("data/team_5/t/a.parquet") }.isInstanceOf(HoglakeException.ContainmentViolation::class.java)
        refusal { append("data/TEAM_5/t/a.parquet") }.isInstanceOf(HoglakeException.ContainmentViolation::class.java)
        append("data/Team_5/t/b.parquet")
        append("data/Team_5/t/c.parquet")

        // Deletes in two spellings are one table too: the refusal reports
        // every refused path of that table, counted together.
        val files = accepting.listFiles(c, "Team_5", "t", null, null, null, false, null, 0, emptyMap())
        refusal {
            accepting.commit(
                c,
                CommitRequest(
                    readSnapshot = accepting.getTable(c, "team_5", "t").readSnapshotId,
                    deletes =
                        listOf(
                            TableDeletes(
                                "TEAM_5",
                                "T",
                                listOf(
                                    DeleteFileRegistration(
                                        files[0].dataFileId,
                                        path(c, "data/team_5/t/x.puffin"),
                                        1,
                                        10,
                                    ),
                                ),
                            ),
                            TableDeletes(
                                "team_5",
                                "t",
                                listOf(
                                    DeleteFileRegistration(
                                        files[1].dataFileId,
                                        path(c, "data/TEAM_5/t/y.puffin"),
                                        1,
                                        10,
                                    ),
                                ),
                            ),
                        ),
                ),
            )
        }.isInstanceOf(HoglakeException.ContainmentViolation::class.java)
            .hasMessageContaining("refused Team_5.t path '${path(c, "data/team_5/t/x.puffin")}' (+1 more)")
    }

    private fun path(
        c: String,
        rest: String,
    ) = "s3://hoglake-it/$c/$rest"

    @Test
    fun `the reused-name refusal of a containment mark compares folds`() {
        val c = catalog()
        accepting.createNamespace(c, "Team_5", null, null)
        accepting.dropNamespace(c, "team_5", null, "me", "drop")
        accepting.createNamespace(c, "team_5", null, null)
        // A foreign file under the new prefix too: the reused name is the
        // cheaper refusal and answers first, so the pre-read must fold as
        // the in-transaction guard does.
        accepting.createNamespace(c, "other", null, null)
        table(accepting, c, "other", "t")
        accepting.commit(
            c,
            CommitRequest(appends = listOf(TableAppend("other", "t", listOf(file(c, "data/team_5/x.parquet"))))),
        )
        refusal { accepting.setNamespaceContainment(c, "team_5", NamespaceContainment("team_id", 5), "op") }
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("has belonged to another, dropped namespace")
        // A name nothing else has had in any case is markable.
        accepting.createNamespace(c, "Team_6", null, null)
        accepting.setNamespaceContainment(c, "TEAM_6", NamespaceContainment("team_id", 6), "op")
    }

    @Test
    fun `a commit naming a table in another spelling still sees DDL since its read snapshot`() {
        val c = catalog()
        accepting.createNamespace(c, "Ns", null, null)
        table(accepting, c, "Ns", "Events")
        val read = accepting.getTable(c, "ns", "events").readSnapshotId
        // Partitioned since the read, so the file (no partition_values) is
        // also a 422 symptom: the pre-flight window must find the cause by
        // fold and answer first, as CommitService orders them.
        accepting.alters.alterTable(
            c,
            "Ns",
            "Events",
            listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY)))),
        )
        val ddl =
            catchThrowableOfType(HoglakeException.DdlSinceReadSnapshot::class.java) {
                accepting.commit(
                    c,
                    CommitRequest(
                        readSnapshot = read,
                        appends = listOf(TableAppend("ns", "events", listOf(file(c, "data/Ns/Events/a.parquet")))),
                    ),
                )
            }
        assertThat(ddl.tables).containsExactly("Ns.Events")
    }

    @Test
    fun `an atomic creation in a contained namespace spelled otherwise writes under the stored name`() {
        val c = catalog()
        accepting.createNamespace(c, "Team_5", null, null)
        accepting.setNamespaceContainment(c, "team_5", NamespaceContainment("team_id", 5), "op")
        val op = UUID.randomUUID()
        val prepared =
            accepting.tableCreations.prepare(
                c,
                op,
                com.posthog.hoglake.service.TableCreationDefinition("TEAM_5", "Events", listOf(long("id"))),
            )
        assertThat(prepared.writePath).startsWith("s3://hoglake-it/$c/data/Team_5/")
        val published =
            accepting.tableCreations.publish(
                c,
                op,
                listOf(FileRegistration(prepared.writePath + "a.parquet", 10, 100, 50)),
            )
        assertThat(published.state).isEqualTo("committed")
        val t = accepting.getTable(c, "team_5", "events")
        assertThat(t.namespace to t.name).isEqualTo("Team_5" to "Events")
        assertThat(accepting.listFiles(c, "Team_5", "Events", null, null, null, false, null, 0, emptyMap()))
            .hasSize(1)

        // A guarded replacement names its target, so the target resolves by
        // fold: replacing `EVENTS` retires `Events`.
        val replace = UUID.randomUUID()
        val replacing =
            accepting.tableCreations.prepare(
                c,
                replace,
                com.posthog.hoglake.service.TableCreationDefinition(
                    "team_5",
                    "EVENTS",
                    listOf(long("id")),
                    replacement = com.posthog.hoglake.service.ReplacementTarget(t.tableUuid, t.readSnapshotId),
                    author = "test",
                    message = "create or replace",
                ),
            )
        assertThat(
            accepting.tableCreations.publish(
                c,
                replace,
                listOf(FileRegistration(replacing.writePath + "b.parquet", 10, 100, 50)),
            ).state,
        ).isEqualTo("committed")
        val replaced = accepting.getTable(c, "team_5", "events")
        assertThat(replaced.tableUuid).isNotEqualTo(t.tableUuid)
        assertThat(accepting.listTables(c, "Team_5", null, null)).hasSize(1)
    }

    @Test
    fun `typed refusals name the table as stored, and a receipt replays only in its own spelling`() {
        val c = catalog()
        accepting.createNamespace(c, "Ns", null, null)
        table(accepting, c, "Ns", "Events")
        val recreated =
            catchThrowableOfType(HoglakeException.TableRecreated::class.java) {
                accepting.commit(
                    c,
                    CommitRequest(
                        appends =
                            listOf(
                                TableAppend(
                                    "ns",
                                    "events",
                                    listOf(file(c, "data/Ns/Events/a.parquet")),
                                    expectedTableUuid = UUID.randomUUID(),
                                ),
                            ),
                    ),
                )
            }
        assertThat(recreated.table).isEqualTo("Ns.Events")
        assertThat(recreated).hasMessageStartingWith("table 'Ns.Events' ")

        accepting.dropTable(c, "ns", "events", null, "me", "drop")
        refusal {
            accepting.commit(
                c,
                CommitRequest(
                    appends = listOf(TableAppend("NS", "EVENTS", listOf(file(c, "data/Ns/Events/b.parquet")))),
                ),
            )
        }.isInstanceOf(HoglakeException.TableDropped::class.java).hasMessageStartingWith("table 'Ns.Events' in catalog")

        table(accepting, c, "Ns", "Events")
        val key = UUID.randomUUID()

        fun appendAs(
            ns: String,
            t: String,
        ) = accepting.commit(
            c,
            CommitRequest(
                appends = listOf(TableAppend(ns, t, listOf(file(c, "data/Ns/Events/c.parquet")))),
                idempotencyKey = key,
            ),
        )
        val first = appendAs("ns", "events")
        assertThat(appendAs("ns", "events").snapshotId).isEqualTo(first.snapshotId)
        // The fingerprint is over the request as sent: another spelling is another payload.
        refusal { appendAs("Ns", "Events") }.isInstanceOf(HoglakeException.Validation::class.java)
    }

    @Test
    fun `one table named in two spellings is one table in the commit`() {
        val c = catalog()
        accepting.createNamespace(c, "ns", null, null)
        table(accepting, c, "ns", "Events")
        val head =
            accepting.commit(
                c,
                CommitRequest(
                    appends =
                        listOf(
                            TableAppend("ns", "Events", listOf(file(c, "data/ns/Events/a.parquet"))),
                            TableAppend("NS", "events", listOf(file(c, "data/ns/Events/b.parquet"))),
                        ),
                    idempotencyKey = UUID.randomUUID(),
                ),
            ).snapshotId
        val files = accepting.listFiles(c, "ns", "Events", null, null, null, false, null, 0, emptyMap())
        assertThat(files.map { it.path to it.rowIdStart }).containsExactly(
            "s3://hoglake-it/$c/data/ns/Events/a.parquet" to 0L,
            "s3://hoglake-it/$c/data/ns/Events/b.parquet" to 10L,
        )
        // One table: one change row for the commit, not one per spelling.
        val rows =
            accepting.catalogOperation(c) {
                accepting.queryCatalog(c, "SELECT COUNT(*) FROM changes WHERE snapshot_id = ?", head).firstRow()!![0]
            }
        assertThat(rows.asLong()).isEqualTo(1L)

        // Deletes merge the same way: one deletion vector per spelling, both
        // registered on the one table.
        accepting.commit(
            c,
            CommitRequest(
                readSnapshot = head,
                deletes =
                    listOf(
                        TableDeletes(
                            "ns",
                            "Events",
                            listOf(DeleteFileRegistration(files[0].dataFileId, dv(c, "a"), 1, 10)),
                        ),
                        TableDeletes(
                            "NS",
                            "EVENTS",
                            listOf(DeleteFileRegistration(files[1].dataFileId, dv(c, "b"), 1, 10)),
                        ),
                    ),
            ),
        )
        val dvs =
            accepting.catalogOperation(c) {
                accepting.queryCatalog(c, "SELECT COUNT(*) FROM dvs").firstRow()!![0]
            }
        assertThat(dvs.asLong()).isEqualTo(2L)

        // Two ends of one table in two spellings are the duplicate refusal,
        // named as stored.
        val t = accepting.getTable(c, "ns", "Events")
        refusal {
            accepting.commit(
                c,
                CommitRequest(
                    readSnapshot = t.readSnapshotId,
                    idempotencyKey = UUID.randomUUID(),
                    author = "test",
                    message = "replace",
                    appends = listOf(TableAppend("ns", "Events", listOf(file(c, "data/ns/Events/c.parquet")))),
                    fileEnds =
                        listOf(
                            TableFileEnds("ns", "events", t.tableUuid, allFiles = true),
                            TableFileEnds("NS", "EVENTS", t.tableUuid, allFiles = true),
                        ),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("file_ends names ns.Events more than once")
    }

    private fun dv(
        c: String,
        name: String,
    ) = "s3://hoglake-it/$c/data/ns/Events/$name.puffin"
}
