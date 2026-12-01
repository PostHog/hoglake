package com.posthog.hoglake.service

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.testing.PgTestSupport
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.concurrent.atomic.AtomicInteger

/**
 * Case-preserving, case-insensitive names on PostgreSQL
 * (docs/identifier-case.md): lookups resolve by fold at head and at a
 * snapshot, responses carry stored names, and a fold-equal create or
 * rename is staged through [CollidingNames].
 *
 * Two sets of services over one database: [refusing] has
 * HOGLAKE_REFUSE_COLLIDING_NAMES on, [accepting] has it off. The accepting
 * services are also how a legacy fold-equal pair is made: with the flag off
 * the request is counted and goes ahead, which is the state a database from
 * before the rule is in.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class NameCaseIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val refuse = CollidingNames(refuse = true)
    private val catalogs = CatalogService(db.jdbi, refuse)
    private val alters = AlterService(db.jdbi, refuse)
    private val views = ViewService(db.jdbi, refuse)
    private val lax = CatalogService(db.jdbi, CollidingNames(refuse = false))
    private val laxAlters = AlterService(db.jdbi, CollidingNames(refuse = false))
    private val laxViews = ViewService(db.jdbi, CollidingNames(refuse = false))
    private val registry = SimpleMeterRegistry()
    private val n = AtomicInteger()

    @AfterAll
    fun tearDown() = db.close()

    @BeforeEach
    fun bind() = Metrics.bind(registry)

    @AfterEach
    fun unbind() = Metrics.clear()

    private fun cols(vararg names: String) = names.map { ColumnDef(it, ColType.LONG) }

    /** A fresh catalog per test, so counters and timelines do not mix. */
    private fun catalog(): String {
        val name = "case-${n.incrementAndGet()}"
        catalogs.createCatalog(name, "s3://bucket/$name")
        return name
    }

    private fun collided(
        cat: String,
        kind: CollidingNames.Kind,
    ): Double =
        registry.find("hoglake_colliding_names_total").tag("catalog", cat).tag("kind", kind.wire)
            .counter()?.count() ?: 0.0

    // ---- resolution ---------------------------------------------------------

    @Test
    fun `a lookup in another case finds the object and answers its stored names, at head and at a snapshot`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "Sales")
        val created = catalogs.createTable(cat, "Sales", "Events", cols("id"))
        val at = created.snapshotId

        val head = catalogs.getTable(cat, "SALES", "events")
        assertThat(head.tableId).isEqualTo(created.tableId)
        assertThat(head.namespace).isEqualTo("Sales")
        assertThat(head.name).isEqualTo("Events")

        val pinned = catalogs.getTable(cat, "sales", "EVENTS", snapshot = at)
        assertThat(pinned.tableId).isEqualTo(created.tableId)
        assertThat(pinned.namespace).isEqualTo("Sales")
        assertThat(pinned.name).isEqualTo("Events")

        assertThat(catalogs.getNamespace(cat, "sAlEs").name).isEqualTo("Sales")
        assertThat(catalogs.listTables(cat, "sales").map { it.name }).containsExactly("Events")
        assertThat(catalogs.listTables(cat, "sales", snapshot = at).map { it.name }).containsExactly("Events")

        views.create(cat, "Sales", "Daily", "SELECT 1")
        val view = views.get(cat, "sales", "DAILY")
        assertThat(view.name).isEqualTo("Daily")
        assertThat(view.namespace).isEqualTo("Sales")
    }

    @Test
    fun `a destructive request through another spelling reaches the same object`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "ns")
        val t = catalogs.createTable(cat, "ns", "Events", cols("id"))
        assertThatThrownBy {
            catalogs.dropTable(cat, "NS", "events", expectedTableUuid = java.util.UUID.randomUUID(), "a", "m")
        }.isInstanceOf(HoglakeException.TableRecreated::class.java)
            // The refusal names the stored table, not the request's spelling.
            .hasMessageContaining("'ns.Events'")
        catalogs.dropTable(cat, "NS", "events", expectedTableUuid = t.tableUuid, author = "a", message = "m")
        assertThatThrownBy { catalogs.getTable(cat, "ns", "Events") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
    }

    @Test
    fun `a legacy pair resolves the exact spelling, refuses a fold-only one as ambiguous, and lists both`() {
        val cat = catalog()
        lax.createNamespace(cat, "ns")
        val a = lax.createTable(cat, "ns", "Pair", cols("id"))
        val b = lax.createTable(cat, "ns", "PAIR", cols("id"))
        assertThat(collided(cat, CollidingNames.Kind.TABLE)).isEqualTo(1.0)

        assertThat(catalogs.getTable(cat, "ns", "Pair").tableId).isEqualTo(a.tableId)
        assertThat(catalogs.getTable(cat, "ns", "PAIR").tableId).isEqualTo(b.tableId)
        assertThatThrownBy { catalogs.getTable(cat, "ns", "pair") }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
            .hasMessageContaining("'PAIR' and 'Pair'")
            .hasMessageContaining("in namespace 'ns'")
        // At a snapshot too: the pinned path is its own statement.
        val head = catalogs.getCatalog(cat).headSnapshotId
        assertThat(catalogs.getTable(cat, "ns", "Pair", snapshot = head).tableId).isEqualTo(a.tableId)
        assertThatThrownBy { catalogs.getTable(cat, "ns", "pair", snapshot = head) }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
        assertThat(catalogs.listTables(cat, "ns").map { it.name }).containsExactlyInAnyOrder("Pair", "PAIR")

        // Namespaces and views run the same rule.
        lax.createNamespace(cat, "Twin")
        lax.createNamespace(cat, "TWIN")
        assertThat(catalogs.getNamespace(cat, "Twin").name).isEqualTo("Twin")
        assertThatThrownBy { catalogs.getNamespace(cat, "twin") }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
        laxViews.create(cat, "ns", "V", "SELECT 1")
        laxViews.create(cat, "ns", "v", "SELECT 1")
        assertThat(views.get(cat, "ns", "v").name).isEqualTo("v")
        val later = catalogs.getCatalog(cat).headSnapshotId
        assertThatThrownBy { catalogs.getTable(cat, "twin", "x", snapshot = later) }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
    }

    @Test
    fun `a legacy pair of three reads the exact one among them`() {
        val cat = catalog()
        lax.createNamespace(cat, "ns")
        // Created in an order where the exact one sorts LAST by bytes, so an
        // unordered or byte-ordered LIMIT 2 would leave it unread.
        lax.createTable(cat, "ns", "AB", cols("id"))
        lax.createTable(cat, "ns", "Ab", cols("id"))
        val exact = lax.createTable(cat, "ns", "ab", cols("id"))
        assertThat(catalogs.getTable(cat, "ns", "ab").tableId).isEqualTo(exact.tableId)
        val head = catalogs.getCatalog(cat).headSnapshotId
        assertThat(catalogs.getTable(cat, "ns", "ab", snapshot = head).tableId).isEqualTo(exact.tableId)
    }

    // ---- uniqueness ---------------------------------------------------------

    @Test
    fun `creating a fold-equal namespace, table or view is refused with the flag on, naming the stored spelling`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "Sales")
        assertThatThrownBy { catalogs.createNamespace(cat, "sales") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("namespace 'Sales' already exists")
        catalogs.createTable(cat, "Sales", "Events", cols("id"))
        assertThatThrownBy { catalogs.createTable(cat, "sales", "EVENTS", cols("id")) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'Events' already exists in namespace 'Sales'")
        views.create(cat, "Sales", "Daily", "SELECT 1")
        assertThatThrownBy { views.create(cat, "sales", "daily", "SELECT 1") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("view 'Daily' already exists in namespace 'Sales'")
        // Containment marks its namespace in the same create: same rule.
        assertThatThrownBy {
            catalogs.createNamespace(cat, "SALES", containment = NamespaceContainment("team_id", 7))
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)
    }

    @Test
    fun `with the flag off a fold-equal create is counted and accepted, and an exact duplicate is still refused`() {
        val cat = catalog()
        lax.createNamespace(cat, "Sales")
        lax.createNamespace(cat, "sales")
        assertThat(collided(cat, CollidingNames.Kind.NAMESPACE)).isEqualTo(1.0)
        assertThatThrownBy { lax.createNamespace(cat, "Sales") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        lax.createTable(cat, "Sales", "t", cols("id"))
        assertThatThrownBy { lax.createTable(cat, "Sales", "t", cols("id")) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        laxViews.create(cat, "Sales", "v", "SELECT 1")
        assertThatThrownBy { laxViews.create(cat, "Sales", "v", "SELECT 1") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
    }

    @Test
    fun `tables and views are one scope, in both orders, same spelling and another case`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "Events", cols("id"))
        assertThatThrownBy { views.create(cat, "ns", "Events", "SELECT 1") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'Events' already exists in namespace 'ns'")
        assertThatThrownBy { views.create(cat, "ns", "events", "SELECT 1") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        views.create(cat, "ns", "Dash", "SELECT 1")
        assertThatThrownBy { catalogs.createTable(cat, "ns", "Dash", cols("id")) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("view 'Dash' already exists in namespace 'ns'")
        assertThatThrownBy { catalogs.createTable(cat, "ns", "DASH", cols("id")) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        catalogs.createTable(cat, "ns", "Other", cols("id"))
        assertThatThrownBy { alters.alterTable(cat, "ns", "Other", listOf(AlterOp.RenameTable("dash"))) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("view 'Dash' already exists in namespace 'ns'")

        // With the flag off the same-spelling pair is staged, not refused:
        // nothing refused it before.
        // Every collision counts, refused or not: five refused above, one accepted here.
        laxViews.create(cat, "ns", "Other", "SELECT 1")
        assertThat(collided(cat, CollidingNames.Kind.TABLE_VIEW)).isEqualTo(6.0)
    }

    @Test
    fun `a rename that changes only the table's own case passes, and into another table's fold is refused`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "ns")
        val t = catalogs.createTable(cat, "ns", "Events", cols("id"))
        val renamed = alters.alterTable(cat, "ns", "events", listOf(AlterOp.RenameTable("EVENTS")))
        assertThat(renamed.name).isEqualTo("EVENTS")
        assertThat(renamed.tableId).isEqualTo(t.tableId)
        assertThat(collided(cat, CollidingNames.Kind.TABLE)).isZero()

        catalogs.createTable(cat, "ns", "Other", cols("id"))
        assertThatThrownBy { alters.alterTable(cat, "ns", "Other", listOf(AlterOp.RenameTable("events"))) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'EVENTS' already exists in namespace 'ns'")
        assertThatThrownBy { alters.alterTable(cat, "ns", "Other", listOf(AlterOp.RenameTable("EVENTS"))) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
    }

    @Test
    fun `dropping Events then creating events works`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "Events", cols("id"))
        catalogs.dropTable(cat, "ns", "Events", author = "a", message = "m")
        val again = catalogs.createTable(cat, "ns", "events", cols("id"))
        assertThat(again.name).isEqualTo("events")
        assertThat(collided(cat, CollidingNames.Kind.TABLE)).isZero()

        views.create(cat, "ns", "Daily", "SELECT 1")
        views.drop(cat, "ns", "daily", author = "a", message = "m")
        assertThat(views.create(cat, "ns", "DAILY", "SELECT 1").name).isEqualTo("DAILY")
    }

    @Test
    fun `columns stage fold-equal siblings on add, rename and create, and a case-only rename of itself passes`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(
            cat,
            "ns",
            "t",
            listOf(
                ColumnDef("id", ColType.LONG),
                ColumnDef("x", ColType.LONG),
                ColumnDef("Payload", ColType.STRUCT, children = listOf(ColumnDef("UserId", ColType.LONG))),
            ),
        )
        assertThatThrownBy {
            alters.alterTable(
                cat,
                "ns",
                "t",
                listOf(AlterOp.AddColumn(ColumnDef("ID", ColType.LONG))),
            )
        }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("column 'id' already exists")
        assertThatThrownBy {
            alters.alterTable(cat, "ns", "t", listOf(AlterOp.AddColumn(ColumnDef("userid", ColType.LONG), "payload")))
        }.isInstanceOf(HoglakeException.Validation::class.java)
            // The parent as stored, whatever the request spelled.
            .hasMessage("column 'UserId' of struct 'Payload' already exists")
        assertThatThrownBy { alters.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("x", "Id"))) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("column 'id' already exists")
        assertThatThrownBy {
            alters.alterTable(cat, "ns", "t", listOf(AlterOp.AddColumn(ColumnDef("_HOG_x", ColType.LONG))))
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("reserved prefix")
        assertThatThrownBy { catalogs.createTable(cat, "ns", "u", cols("Id", "id")) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("differ only by case")

        // A case-only rename of the column itself, and paths resolved by fold.
        val renamed = alters.alterTable(cat, "ns", "t", listOf(AlterOp.RenameColumn("ID", "Id")))
        assertThat(renamed.columns.map { it.def.name }).containsExactly("Id", "x", "Payload")
        val commented = alters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("payload.USERID", "c")))
        assertThat(commented.columns.single { it.def.name == "Payload" }.children.single().def.comment).isEqualTo("c")
        assertThat(collided(cat, CollidingNames.Kind.COLUMN)).isEqualTo(4.0)
    }

    @Test
    fun `a legacy pair of columns resolves the exact one and refuses a fold-only path as ambiguous`() {
        val cat = catalog()
        lax.createNamespace(cat, "ns")
        lax.createTable(cat, "ns", "t", cols("Id", "ID"))
        val r = laxAlters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("ID", "c")))
        assertThat(r.columns.single { it.def.name == "ID" }.def.comment).isEqualTo("c")
        assertThatThrownBy { alters.alterTable(cat, "ns", "t", listOf(AlterOp.SetColumnComment("id", "c"))) }
            .isInstanceOf(HoglakeException.AmbiguousName::class.java)
            .hasMessageContaining("in table 'ns.t'")
    }

    @Test
    fun `the reused-name refusal folds - a dropped Team_5 that held a table blocks marking team_5`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "Team_5")
        catalogs.createTable(cat, "Team_5", "t", cols("id"))
        catalogs.dropTable(cat, "Team_5", "t", author = "a", message = "m")
        catalogs.dropNamespace(cat, "team_5", author = "a", message = "m")
        assertThatThrownBy {
            catalogs.createNamespace(cat, "team_5", containment = NamespaceContainment("team_id", 5))
        }.isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("has belonged to another, dropped namespace")
        // A name nobody else held marks fine, and its own other spelling resolves to it.
        catalogs.createNamespace(cat, "Team_6", containment = NamespaceContainment("team_id", 6))
        assertThat(catalogs.liveContainment(cat, "TEAM_6")).isEqualTo(NamespaceContainment("team_id", 6))
    }

    @Test
    fun `a replacement whose name resolves to another table names that table's stored spelling`() {
        val cat = catalog()
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "Events", cols("id"))
        val other = catalogs.createTable(cat, "ns", "Other", cols("id"))
        // Unreachable from publish, which compares the same lookup first;
        // driven here directly, as an older replica's receipt could.
        assertThatThrownBy {
            db.jdbi.inTransaction<Unit, Exception> { h ->
                catalogs.createTable(
                    h,
                    cat,
                    "NS",
                    "events",
                    cols("id"),
                    replacementTableId = other.tableId,
                    author = "a",
                    message = "m",
                )
            }
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'Events' already exists in namespace 'ns'")
    }
}
