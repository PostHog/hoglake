package com.posthog.hoglake.service

import com.posthog.hoglake.ConfigBootProbe
import com.posthog.hoglake.api.errorBody
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import io.ktor.http.HttpStatusCode
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.jdbi.v3.core.Jdbi
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit

/**
 * The contract both backends build on for identifier case
 * (docs/identifier-case.md): the collision refusal ([CollidingNames]),
 * on by default, the two checks every backend already shares
 * ([ColumnTrees.validate], [Identifiers.validateColumn]), the resolution
 * rule ([NameResolution]) and the typed `ambiguous_name`.
 */
class CollidingNamesTest {
    private val registry = SimpleMeterRegistry()

    @BeforeEach
    fun bind() = Metrics.bind(registry)

    @AfterEach
    fun unbind() = Metrics.clear()

    private fun counted(
        catalog: String,
        kind: CollidingNames.Kind,
    ): Double =
        registry.find("hoglake_colliding_names_total")
            .tags("catalog", catalog, "kind", kind.wire)
            .counter()?.count() ?: 0.0

    private val accepting = CollidingNames(refuse = false)
    private val refusing = CollidingNames(refuse = true)

    private fun long(name: String) = ColumnDef(name, ColType.LONG)

    // ---- the staging helper ---------------------------------------------

    @Test
    fun `with the flag off a collision is counted and the request goes ahead`() {
        var built = 0
        repeat(3) {
            accepting.at("cat_off", 7).found(CollidingNames.Kind.TABLE) {
                built++
                HoglakeException.AlreadyExists("table 'Events' already exists in namespace 'ns'")
            }
        }
        assertThat(counted("cat_off", CollidingNames.Kind.TABLE)).isEqualTo(3.0)
        assertThat(counted("cat_off", CollidingNames.Kind.VIEW)).isEqualTo(0.0)
        assertThat(built).describedAs("the refusal is built every time: the WARN quotes it").isEqualTo(3)
    }

    @Test
    fun `with the flag on the caller's refusal is thrown, and still counted`() {
        val refusal = HoglakeException.AlreadyExists("namespace 'Team_5' already exists")
        assertThatThrownBy {
            refusing.at("cat_on", null).found(CollidingNames.Kind.NAMESPACE) { refusal }
        }.isSameAs(refusal)
        assertThat(counted("cat_on", CollidingNames.Kind.NAMESPACE)).isEqualTo(1.0)
    }

    @Test
    fun `the default of every constructor refuses`() {
        // MUTATION: put `refuse: Boolean = false` back and this reds.
        assertThat(CollidingNames().refuse).isTrue()
        assertThat(CatalogService(Jdbi.create("jdbc:postgresql://unused")).collidingNames.refuse).isTrue()
        assertThat(AlterService(Jdbi.create("jdbc:postgresql://unused")).collidingNames.refuse).isTrue()
        assertThat(ViewService(Jdbi.create("jdbc:postgresql://unused")).collidingNames.refuse).isTrue()
        assertThat(CollidingNames.ACCEPT.refuse).isFalse()
    }

    /**
     * `Config` reads the real environment, so the env default and the
     * escape hatch are read in a child JVM that really has the variable
     * unset or set ([ConfigBootProbe], as `S3PathStyleEnvTest` does).
     */
    private fun bootRefuse(value: String?): String {
        val java = System.getProperty("java.home") + "/bin/java"
        val builder =
            ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), ConfigBootProbe::class.java.name)
                .redirectErrorStream(true)
        val env = builder.environment()
        if (value == null) {
            env.remove(
                "HOGLAKE_REFUSE_COLLIDING_NAMES",
            )
        } else {
            env["HOGLAKE_REFUSE_COLLIDING_NAMES"] = value
        }
        val process = builder.start()
        val output = process.inputStream.bufferedReader().readText()
        assertThat(process.waitFor(120, TimeUnit.SECONDS))
            .describedAs("the probe JVM did not exit; output so far:%n%s", output)
            .isTrue()
        assertThat(process.exitValue()).describedAs("probe output:%n%s", output).isZero()
        return output.lines().single { it.startsWith("refuseCollidingNames=") }
    }

    @Test
    fun `HOGLAKE_REFUSE_COLLIDING_NAMES defaults to on, and false still turns it off`() {
        // MUTATION: put `boolEnv("HOGLAKE_REFUSE_COLLIDING_NAMES", false)`
        // back in Config and the first assertion reds.
        assertThat(bootRefuse(null)).isEqualTo("refuseCollidingNames=true")
        assertThat(bootRefuse("false")).isEqualTo("refuseCollidingNames=false")
        assertThat(bootRefuse("true")).isEqualTo("refuseCollidingNames=true")
    }

    @Test
    fun `the kind label is a closed vocabulary`() {
        assertThat(CollidingNames.Kind.entries.map { it.wire })
            .containsExactly("namespace", "table", "view", "table_view", "column", "reserved_column")
    }

    @Test
    fun `the refusals name the stored spelling, in the words an exact duplicate gets`() {
        assertThat(CollidingNames.namespaceExists("Team_5"))
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("namespace 'Team_5' already exists")
        assertThat(CollidingNames.tableExists("Events", "Analytics"))
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("table 'Events' already exists in namespace 'Analytics'")
        assertThat(CollidingNames.viewExists("Daily", "Analytics"))
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
            .hasMessage("view 'Daily' already exists in namespace 'Analytics'")
        assertThat(CollidingNames.columnExists("UserId"))
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("column 'UserId' already exists")
        assertThat(
            CollidingNames.columnExists("A", " in 'payload'"),
        ).hasMessage("column 'A' in 'payload' already exists")
    }

    // ---- sibling columns in a definition --------------------------------

    @Test
    fun `fold-equal sibling columns are refused as a duplicate once the flag is on`() {
        assertThatThrownBy {
            ColumnTrees.validate(listOf(long("id"), long("UserId"), long("userid")), colliding = refusing.at("c", 1))
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("duplicate column names")
            .hasMessageContaining("[[UserId, userid]]")
        assertThat(counted("c", CollidingNames.Kind.COLUMN)).isEqualTo(1.0)
    }

    @Test
    fun `fold-equal sibling columns are counted and accepted while the flag is off`() {
        ColumnTrees.validate(listOf(long("UserId"), long("userid")), colliding = accepting.at("c_off", 1))
        assertThat(counted("c_off", CollidingNames.Kind.COLUMN)).isEqualTo(1.0)
    }

    @Test
    fun `the fold check reaches struct fields and names where they are`() {
        val nested =
            ColumnDef(
                "payload",
                ColType.STRUCT,
                children = listOf(long("A"), long("a")),
            )
        assertThatThrownBy {
            ColumnTrees.validate(listOf(long("id"), nested), colliding = refusing.at("c", 1))
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("in 'payload'")
            .hasMessageContaining("[[A, a]]")
    }

    @Test
    fun `the same name under different parents is not a collision`() {
        val nested = ColumnDef("payload", ColType.STRUCT, children = listOf(long("ID")))
        ColumnTrees.validate(listOf(long("id"), nested), colliding = refusing.at("c_parents", 1))
        assertThat(counted("c_parents", CollidingNames.Kind.COLUMN)).isEqualTo(0.0)
    }

    @Test
    fun `an exact duplicate is refused whatever the flag says, and is not counted as a fold collision`() {
        for (site in listOf(null, accepting.at("c_exact", 1), refusing.at("c_exact", 1))) {
            assertThatThrownBy {
                ColumnTrees.validate(listOf(long("id"), long("id")), colliding = site)
            }.isInstanceOf(HoglakeException.Validation::class.java)
                .hasMessageContaining("duplicate column names: [id]")
        }
        assertThat(counted("c_exact", CollidingNames.Kind.COLUMN)).isEqualTo(0.0)
    }

    @Test
    fun `without a site only exact names are checked`() {
        ColumnTrees.validate(listOf(long("UserId"), long("userid")))
        Identifiers.validateColumn("_HOG_ROW_ID")
    }

    // ---- the reserved prefix --------------------------------------------

    @Test
    fun `the reserved prefix in another case is staged`() {
        Identifiers.validateColumn("_Hog_row_id", colliding = accepting.at("p_off", 1))
        assertThat(counted("p_off", CollidingNames.Kind.RESERVED_COLUMN)).isEqualTo(1.0)

        assertThatThrownBy {
            ColumnTrees.validate(listOf(long("_HOG_ROW_ID")), colliding = refusing.at("p_on", 1))
        }.isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("uses the reserved prefix '_hog'")
        assertThat(counted("p_on", CollidingNames.Kind.RESERVED_COLUMN)).isEqualTo(1.0)
    }

    @Test
    fun `the reserved prefix as written is refused whatever the flag says`() {
        for (site in listOf(null, accepting.at("p_exact", 1), refusing.at("p_exact", 1))) {
            assertThatThrownBy { Identifiers.validateColumn("_hog_row_id", colliding = site) }
                .isInstanceOf(HoglakeException.Validation::class.java)
                .hasMessageContaining("uses the reserved prefix '_hog'")
        }
        assertThat(counted("p_exact", CollidingNames.Kind.RESERVED_COLUMN)).isEqualTo(0.0)
    }

    @Test
    fun `a name that only contains the prefix is not reserved`() {
        Identifiers.validateColumn("my_HOG", colliding = refusing.at("p_inner", 1))
        Identifiers.validateColumn("hog_id", colliding = refusing.at("p_inner", 1))
        assertThat(counted("p_inner", CollidingNames.Kind.RESERVED_COLUMN)).isEqualTo(0.0)
    }

    // ---- resolution ------------------------------------------------------

    private data class Row(val id: Long, val name: String)

    @Test
    fun `no candidate is not found and one candidate is the object, whatever its spelling`() {
        assertThat(NameResolution.resolve("table", "events", emptyList<Row>()) { it.name }).isNull()
        val stored = Row(1, "Events")
        assertThat(NameResolution.resolve("table", "events", listOf(stored)) { it.name }).isSameAs(stored)
    }

    @Test
    fun `of two candidates the exact one resolves, in either position`() {
        val upper = Row(1, "EVENTS")
        val exact = Row(2, "Events")
        assertThat(NameResolution.resolve("table", "Events", listOf(exact, upper)) { it.name }).isSameAs(exact)
        assertThat(NameResolution.resolve("table", "Events", listOf(upper, exact)) { it.name }).isSameAs(exact)
    }

    @Test
    fun `two candidates and neither exact is ambiguous, naming both and where`() {
        assertThatThrownBy {
            NameResolution.resolve(
                "table",
                "events",
                listOf(Row(1, "Events"), Row(2, "EVENTS")),
                where = " in namespace 'Analytics'",
            ) { it.name }
        }.isInstanceOfSatisfying(HoglakeException.AmbiguousName::class.java) { e ->
            assertThat(e.kind).isEqualTo("table")
            assertThat(e.requested).isEqualTo("events")
            // In byte order, whatever order the store returned them in.
            assertThat(e.candidates).containsExactly("EVENTS", "Events")
            assertThat(e.message).isEqualTo(
                "table name 'events' is ambiguous in namespace 'Analytics': it matches 'EVENTS' and 'Events', " +
                    "which differ only by case. Spell one of them exactly",
            )
        }
    }

    @Test
    fun `a candidate that is not fold-equal to the request is a store bug, not an answer`() {
        assertThatThrownBy {
            NameResolution.resolve("table", "events", listOf(Row(1, "orders"))) { it.name }
        }.isInstanceOf(IllegalStateException::class.java)
        // The Kelvin sign is what a store folding with a Unicode lowercase would hand back for `k`.
        assertThatThrownBy {
            NameResolution.resolve("table", "k", listOf(Row(1, "\u212A"))) { it.name }
        }.isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `an ambiguous name is a 422 with its own code, and audits as itself`() {
        val error = HoglakeException.AmbiguousName("namespace", "team_5", listOf("Team_5", "TEAM_5"))
        val (status, body) = errorBody(error)
        assertThat(status).isEqualTo(HttpStatusCode.UnprocessableEntity)
        assertThat(body.error).isEqualTo("ambiguous_name")
        assertThat(body.detail).isEqualTo(
            "namespace name 'team_5' is ambiguous: it matches 'Team_5' and 'TEAM_5', " +
                "which differ only by case. Spell one of them exactly",
        )
        assertThat(Audit.failureOutcome(error)).isEqualTo("ambiguous_name")
    }

    @Test
    fun `the requested name is capped in the refusal, the stored ones are not`() {
        val hostile = "z".repeat(5_000)
        val error = HoglakeException.AmbiguousName("table", hostile, listOf("Events", "EVENTS"))
        assertThat(error.message!!.length).isLessThan(250)
        assertThat(error.requested).isEqualTo(hostile)
    }
}
