package com.posthog.hoglake.service

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MAX_COLUMN_NESTING_DEPTH
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * AlterService: op semantics, in-order application, time travel,
 * partition-spec lifecycle, and the one-snapshot/one-change contract.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AlterServiceIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val alter = AlterService(db.jdbi)
    private val catalogs = CatalogService(db.jdbi)

    private val counter = AtomicInteger(0)

    private val idCol = ColumnDef("id", ColType.LONG, nullable = false)
    private val nameCol = ColumnDef("name", ColType.STRING)
    private val scoreCol = ColumnDef("score", ColType.FLOAT)
    private val countCol = ColumnDef("count", ColType.INT)
    private val tsCol = ColumnDef("ts", ColType.TIMESTAMPTZ)
    private val leafCol = ColumnDef("leaf_scalar_field", ColType.LONG)

    @AfterAll
    fun tearDown() = db.close()

    /** Fresh catalog + namespace + one table with the five stock columns. */
    private fun fixture(): Pair<String, String> {
        val cat = "alter-cat-${counter.incrementAndGet()}"
        catalogs.createCatalog(cat, "s3://bucket/$cat")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(idCol, nameCol, scoreCol, countCol, tsCol))
        return cat to "ns"
    }

    private fun head(cat: String) = catalogs.getCatalog(cat).headSnapshotId

    private fun catId(cat: String): Long = catalogs.getCatalog(cat).catalogId

    @Test
    fun `an alter 422 never echoes an unbounded caller path or segment`() {
        // The failing SEGMENT is by definition the part that matched
        // nothing, so it is unvalidated caller input — the path around
        // it was already capped, which is what made this easy to miss.
        // Measured before the fix: 5,092 characters across four op
        // kinds.
        val (cat, ns) = fixture()
        val huge = "q".repeat(5_000)
        // A real STRUCT parent, so the failing segment reaches the
        // "struct ... has no field" branch. Pointed at a SCALAR the walk
        // stops earlier, at "is not a struct", and the segment is never
        // quoted — which is how a first attempt at this test let the
        // mutation survive.
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.AddColumn(
                    ColumnDef("addr", ColType.STRUCT, children = listOf(ColumnDef("zip", ColType.LONG))),
                ),
            ),
        )
        // The add_column already-exists message caps the NEW name and
        // not the parent: `where` is non-empty only when
        // requireStructParent already resolved every segment against
        // stored names, so the parent is bounded by construction.
        // `addr` already has a `zip` from the fixture above.
        val dup =
            catchThrowable {
                alter.alterTable(
                    cat,
                    ns,
                    "t",
                    listOf(AlterOp.AddColumn(ColumnDef("zip", ColType.LONG), parent = "addr")),
                )
            }
        assertThat(dup).isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(dup.message!!).describedAs("the parent survives whole").contains("of struct 'addr'")

        val ops =
            listOf<AlterOp>(
                AlterOp.DropColumn("addr.$huge"),
                AlterOp.RenameColumn("addr.$huge", "other"),
                AlterOp.PromoteColumn("addr.$huge", ColType.STRING),
                AlterOp.AddColumn(ColumnDef("x", ColType.LONG), parent = "addr.$huge"),
                // And the path itself, unresolvable from its first
                // segment.
                AlterOp.DropColumn(huge),
                // A REQUIRED column whose name is unbounded (#446): the
                // no-defaults refusal quotes the path whole, which is
                // only safe because it runs after ColumnTrees.validate
                // has applied the identifier policy to every name. Moved
                // ahead of it, these two would echo 5,000 characters.
                AlterOp.AddColumn(ColumnDef(huge, ColType.LONG, nullable = false)),
                AlterOp.AddColumn(
                    ColumnDef("s", ColType.STRUCT, children = listOf(ColumnDef(huge, ColType.LONG, nullable = false))),
                ),
            )
        for (op in ops) {
            val thrown = catchThrowable { alter.alterTable(cat, ns, "t", listOf(op)) }
            assertThat(thrown)
                .describedAs("%s", op::class.simpleName)
                .isInstanceOf(HoglakeException::class.java)
            assertThat(thrown.message!!.length)
                .describedAs("%s message length", op::class.simpleName)
                .isLessThan(300)
            assertThat(thrown.message!!)
                .describedAs("%s answered by the earlier check", op::class.simpleName)
                .doesNotContain(noDefaults)
        }
    }

    @Test
    fun `an alter 422 keeps a legitimately deep path intact`() {
        // The other half of the rule: a path built from STORED names is
        // already bounded, and clipping it took away the half an
        // operator needs to find the column.
        //
        // LONGER THAN THE CAP, deliberately. A 46-character path against
        // a 64-character cap proves nothing — re-capping every site
        // leaves such a test green, so it discriminates the old 40-char
        // width from no cap at all rather than the un-cap decision. Four
        // struct levels of ~28 characters each is ~115, comfortably past
        // 64, and every segment is a stored catalog name.
        val (cat, ns) = fixture()
        val levels = listOf("outer_container_level_one", "second_container_level_two", "third_container_lvl")
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.AddColumn(
                    ColumnDef(
                        levels[0],
                        ColType.STRUCT,
                        children =
                            listOf(
                                ColumnDef(
                                    levels[1],
                                    ColType.STRUCT,
                                    children =
                                        listOf(
                                            ColumnDef(
                                                levels[2],
                                                ColType.STRUCT,
                                                children = listOf(ColumnDef("leaf_scalar_field", ColType.LONG)),
                                            ),
                                        ),
                                ),
                            ),
                    ),
                ),
            ),
        )
        val deep = levels.joinToString(".") + ".leaf_scalar_field"
        assertThat(deep.length).describedAs("the fixture must exceed the cap to prove anything")
            .isGreaterThan(64)

        // 1. A path that resolves to a SCALAR: the "not a struct"
        //    refusal quotes the container path, which is stored.
        val notAStruct =
            catchThrowable {
                alter.alterTable(
                    cat,
                    ns,
                    "t",
                    listOf(AlterOp.AddColumn(ColumnDef("x", ColType.LONG), parent = deep)),
                )
            }
        assertThat(notAStruct).isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(notAStruct.message!!).describedAs("resolvable path survives whole").contains(deep)

        // 2. The add_column ALREADY-EXISTS refusal, whose `where` is
        //    non-empty only when requireStructParent already resolved
        //    every segment — so the parent is bounded by construction
        //    and capping it is pure loss. A short parent proves nothing
        //    here; this one is over 64 characters.
        val deepStruct = levels.joinToString(".")
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(AlterOp.AddColumn(ColumnDef("added_leaf", ColType.LONG), parent = deepStruct)),
        )
        val dup =
            catchThrowable {
                alter.alterTable(
                    cat,
                    ns,
                    "t",
                    listOf(AlterOp.AddColumn(ColumnDef("added_leaf", ColType.LONG), parent = deepStruct)),
                )
            }
        assertThat(deepStruct.length).isGreaterThan(64)
        assertThat(dup).isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(dup.message!!)
            .describedAs("the resolved parent survives whole")
            .contains("of struct '$deepStruct'")

        // 3. The PARTITION-SOURCE refusal, which the un-capping was
        //    motivated by and which had no test at all. Its path is
        //    built by walking catalog names, so it is bounded by
        //    construction and must arrive whole.
        //
        //    Pointed at the INNERMOST struct, not the outer one: the
        //    outer container's path is its own 25-character name, which
        //    a 64-character cap leaves untouched, so the assertion would
        //    have been vacuous — verbatim the defect this test's own
        //    step 1 comment warns about.
        val innermost = leafOf(cat, ns, deepStruct)
        assertThat(deepStruct.length).describedAs("the quoted path must exceed the cap")
            .isGreaterThan(64)
        val nested =
            catchThrowable {
                alter.alterTable(
                    cat,
                    ns,
                    "t",
                    listOf(
                        AlterOp.SetPartitionSpec(
                            listOf(PartitionFieldDef(innermost.fieldId, Transform.IDENTITY)),
                        ),
                    ),
                )
            }
        assertThat(nested).isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(nested.message!!)
            .describedAs("the partition-source refusal names the whole path")
            .contains(deepStruct)
    }

    /** The column [path] names, resolved by walking the live tree. */
    private fun leafOf(
        cat: String,
        ns: String,
        path: String,
    ): com.posthog.hoglake.model.Column {
        var cols = catalogs.getTable(cat, ns, "t").columns
        var found: com.posthog.hoglake.model.Column? = null
        for (segment in path.split('.')) {
            found = cols.single { it.def.name == segment }
            cols = found.children
        }
        return found!!
    }

    @Test
    fun `every refusal quoting a stored path quotes it whole`() {
        // The remaining un-capped sites, each with a path well over the
        // 64-character cap. Every one of them is built by walking
        // CATALOG names, so it is bounded by construction — and a silent
        // re-cap would clip exactly the half an operator needs. A
        // re-cap on any of these passed the whole suite before this
        // test existed.
        val (cat, ns) = fixture()
        val a = "outer_container_level_one"
        val b = "second_container_level_two"
        val c = "third_container_lvl"
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.AddColumn(
                    ColumnDef(
                        a,
                        ColType.STRUCT,
                        children =
                            listOf(
                                ColumnDef(
                                    b,
                                    ColType.STRUCT,
                                    children =
                                        listOf(
                                            ColumnDef(
                                                c,
                                                ColType.STRUCT,
                                                // TWO fields: dropping one must
                                                // not be refused as "the last
                                                // field of struct", which fires
                                                // before the source check and
                                                // would mask it.
                                                children = listOf(leafCol, ColumnDef("sibling", ColType.LONG)),
                                            ),
                                            ColumnDef(
                                                "list_container_under_struct",
                                                ColType.LIST,
                                                children =
                                                    listOf(
                                                        ColumnDef(
                                                            "element",
                                                            ColType.STRUCT,
                                                            children = listOf(leafCol),
                                                        ),
                                                    ),
                                            ),
                                        ),
                                ),
                            ),
                    ),
                ),
            ),
        )
        val structPath = "$a.$b.$c"
        val listPath = "$a.$b.list_container_under_struct"
        val underList = "$listPath.element.leaf_scalar_field"
        for (p in listOf(structPath, listPath, underList)) {
            assertThat(p.length).describedAs("%s must exceed the cap", p).isGreaterThan(64)
        }

        // assertStructInterior's LIST/MAP branch.
        assertThat(
            catchThrowable {
                alter.alterTable(
                    cat,
                    ns,
                    "t",
                    listOf(AlterOp.AddColumn(ColumnDef("x", ColType.LONG), parent = listPath)),
                )
            }.message,
        ).describedAs("list/map interior refusal").contains(listPath)

        // requireSourceField's "sits under" branch.
        val underListCol = leafOf(cat, ns, underList)
        assertThat(
            catchThrowable {
                alter.alterTable(
                    cat,
                    ns,
                    "t",
                    listOf(
                        AlterOp.SetPartitionSpec(
                            listOf(PartitionFieldDef(underListCol.fieldId, Transform.IDENTITY)),
                        ),
                    ),
                )
            }.message,
        ).describedAs("sits-under-a-list refusal").contains(underList)

        // Both dropBlockedMessage arms: the source ITSELF, and a
        // container holding one.
        val leaf = leafOf(cat, ns, "$structPath.leaf_scalar_field")
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(leaf.fieldId, Transform.IDENTITY))),
            ),
        )
        assertThat(
            catchThrowable {
                alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("$structPath.leaf_scalar_field")))
            }.message,
        ).describedAs("drop the source itself")
            .contains("$structPath.leaf_scalar_field")
            .contains("it is a source")

        // And the LAST-FIELD refusal, found while fixing the above: it
        // quotes the same resolved path and fires before the source
        // check, so it needs the same guarantee. (Reached through a
        // STRUCT chain — a list interior is refused earlier, by the
        // branch tested above.)
        assertThat(
            catchThrowable {
                alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("$structPath.sibling")))
            },
        ).describedAs("dropping a non-source sibling is allowed").isNull()
        assertThat(
            catchThrowable {
                alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("$structPath.leaf_scalar_field")))
            }.message,
        ).describedAs("last field of a struct").contains("$structPath.leaf_scalar_field")
        assertThat(
            catchThrowable { alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn(structPath))) }.message,
        ).describedAs("drop a container holding the source").contains(structPath)
    }

    // ---- happy paths, one op each ----------------------------------------

    @Test
    fun `add column appends with fresh field_id and next ordinal`() {
        val (cat, ns) = fixture()
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("tags", ColType.STRING)),
                ),
            )
        val added = info.columns.single { it.def.name == "tags" }
        assertThat(added.fieldId).isEqualTo(6) // fields 1..5 existed
        assertThat(added.ordinal).isEqualTo(5)
        assertThat(info.columns).hasSize(6)
        assertThat(catalogs.getTable(cat, ns, "t").columns.map { it.def.name })
            .containsExactly("id", "name", "score", "count", "ts", "tags")
    }

    // ---- add_column: no required nodes (#446) ---------------------------
    //
    // hoglake has no column defaults, so a column added after files exist
    // reads NULL from every one of them; a schema calling it required
    // would lie. The refusal is UNCONDITIONAL: every fixture here has no
    // data files at all, and the add is still refused.

    private val noDefaults = "hoglake has no column defaults"

    private fun addRefused(
        cat: String,
        ns: String,
        def: ColumnDef,
        parent: String? = null,
    ): Throwable =
        catchThrowable {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.AddColumn(def, parent)))
        }.also { assertThat(it).isInstanceOf(HoglakeException.Validation::class.java) }

    @Test
    fun `add column refuses a required top-level column`() {
        val (cat, ns) = fixture()
        val err = addRefused(cat, ns, ColumnDef("team_id", ColType.INT, nullable = false))
        assertThat(err.message)
            .contains("cannot add column 'team_id'")
            .contains("declared required (nullable=false)")
            .contains(noDefaults)
            .contains("files written before the column read NULL")
        // Nothing landed, and no field id was burned: the next legal add
        // still gets 6.
        assertThat(catalogs.getTable(cat, ns, "t").columns).hasSize(5)
        val added =
            alter.alterTable(cat, ns, "t", listOf(AlterOp.AddColumn(ColumnDef("team_id", ColType.INT))))
                .columns.single { it.def.name == "team_id" }
        assertThat(added.fieldId).isEqualTo(6)
    }

    @Test
    fun `add column refuses a required field added into a struct parent`() {
        val (cat, ns) = fixture()
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.AddColumn(ColumnDef("addr", ColType.STRUCT, children = listOf(ColumnDef("zip", ColType.LONG)))),
            ),
        )
        val err = addRefused(cat, ns, ColumnDef("city", ColType.STRING, nullable = false), parent = "addr")
        // The path is the FULL one, parent included: that is the column
        // the operator has to find.
        assertThat(err.message).contains("cannot add column 'addr.city'").contains(noDefaults)
        assertThat(
            catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "addr" }.children.map { it.def.name },
        )
            .containsExactly("zip")
    }

    @Test
    fun `add column refuses an optional container whose nested child is required, naming the child`() {
        val (cat, ns) = fixture()
        // Optional struct, required leaf two levels down.
        val struct =
            ColumnDef(
                "prefs",
                ColType.STRUCT,
                children =
                    listOf(
                        ColumnDef(
                            "ui",
                            ColType.STRUCT,
                            children = listOf(ColumnDef("theme", ColType.STRING, nullable = false)),
                        ),
                    ),
            )
        assertThat(addRefused(cat, ns, struct).message)
            .contains("cannot add column 'prefs': 'prefs.ui.theme' inside it is declared required")
            .contains(noDefaults)
        // Optional list, required element.
        val list =
            ColumnDef("tags", ColType.LIST, children = listOf(ColumnDef("element", ColType.STRING, nullable = false)))
        assertThat(addRefused(cat, ns, list).message)
            .contains("cannot add column 'tags': 'tags.element' inside it is declared required")
        // Optional map, required VALUE (the key is required by the type
        // model and is exempt — next test).
        val map =
            ColumnDef(
                "attrs",
                ColType.MAP,
                children =
                    listOf(
                        ColumnDef("key", ColType.STRING, nullable = false),
                        ColumnDef("value", ColType.LONG, nullable = false),
                    ),
            )
        assertThat(addRefused(cat, ns, map).message)
            .contains("cannot add column 'attrs': 'attrs.value' inside it is declared required")
        // The refused container never went in, and the struct parent
        // case is the same walk one level down.
        assertThat(catalogs.getTable(cat, ns, "t").columns).hasSize(5)
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(AlterOp.AddColumn(ColumnDef("s", ColType.STRUCT, children = listOf(leafCol)))),
        )
        assertThat(addRefused(cat, ns, struct, parent = "s").message)
            .contains("cannot add column 's.prefs': 's.prefs.ui.theme' inside it is declared required")
        // The map-key exemption is the KEY NODE only: a struct-typed key
        // (required, as the type model demands) with a required field is
        // refused for that field.
        val structKey =
            ColumnDef(
                "by_point",
                ColType.MAP,
                children =
                    listOf(
                        ColumnDef(
                            "key",
                            ColType.STRUCT,
                            nullable = false,
                            children = listOf(ColumnDef("x", ColType.LONG, nullable = false)),
                        ),
                        ColumnDef("value", ColType.LONG),
                    ),
            )
        assertThat(addRefused(cat, ns, structKey).message)
            .contains("cannot add column 'by_point': 'by_point.key.x' inside it is declared required")
    }

    @Test
    fun `add column required refusal comes after shape checks and before the file-state guard`() {
        // The ORDER in addColumn is load-bearing (the quoted path is
        // bounded only because the identifier policy ran first), so each
        // earlier check is pinned as the one that answers, and the
        // id-less guard as the one that does not.
        val (cat, ns) = fixture()
        // Duplicate sibling name: "already exists" wins.
        assertThat(addRefused(cat, ns, ColumnDef("id", ColType.LONG, nullable = false)).message)
            .contains("already exists")
            .doesNotContain(noDefaults)
        // Identifier policy: the reserved prefix wins.
        assertThat(addRefused(cat, ns, ColumnDef("_hog_x", ColType.LONG, nullable = false)).message)
            .contains("reserved prefix")
            .doesNotContain(noDefaults)
        // Depth cap: one past MAX_COLUMN_NESTING_DEPTH, required leaf.
        var deep: ColumnDef = ColumnDef("leaf", ColType.LONG, nullable = false)
        for (i in 1..MAX_COLUMN_NESTING_DEPTH) deep = ColumnDef("l$i", ColType.STRUCT, children = listOf(deep))
        assertThat(addRefused(cat, ns, deep).message)
            .contains("exceeds the maximum $MAX_COLUMN_NESTING_DEPTH")
            .doesNotContain(noDefaults)
        // A LIVE id-less file: the field-id guard would answer 409 for a
        // nullable add, but a required one is a 422 before that query runs.
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                    path, record_count, file_size_bytes, row_id_start, missing_field_ids)
                VALUES (?, 1, ?, 2, 's3://bucket/idless.parquet', 10, 100, 0, true)
                """,
                catId(cat),
                catalogs.getTable(cat, ns, "t").tableId,
            )
        }
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.AddColumn(ColumnDef("ok", ColType.LONG))))
        }.isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
        assertThat(
            addRefused(cat, ns, ColumnDef("strict", ColType.LONG, nullable = false)).message,
        ).contains(noDefaults)
    }

    @Test
    fun `add column refuses a required column on a table with a committed live file`() {
        // The "unconditional" half with files present: the same refusal,
        // and a nullable add on the same table goes through.
        val (cat, ns) = fixture()
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                    path, record_count, file_size_bytes, row_id_start)
                VALUES (?, 1, ?, 2, 's3://bucket/live.parquet', 10, 100, 0)
                """,
                catId(cat),
                catalogs.getTable(cat, ns, "t").tableId,
            )
        }
        assertThat(addRefused(cat, ns, ColumnDef("strict", ColType.LONG, nullable = false)).message)
            .contains("cannot add column 'strict'")
            .contains(noDefaults)
        val info = alter.alterTable(cat, ns, "t", listOf(AlterOp.AddColumn(ColumnDef("loose", ColType.LONG))))
        assertThat(info.columns.map { it.def.name }).contains("loose").doesNotContain("strict")
    }

    @Test
    fun `add column accepts nullable true, nullable omitted, and a map whose key is required`() {
        val (cat, ns) = fixture()
        // ColumnTrees.validate REQUIRES a map key be nullable=false (Iceberg
        // map keys are non-nullable), so a map could never be added if the
        // key counted; it is structural, and only the value is checked.
        val map =
            ColumnDef(
                "attrs",
                ColType.MAP,
                children =
                    listOf(
                        ColumnDef("key", ColType.STRING, nullable = false),
                        ColumnDef("value", ColType.LONG),
                    ),
            )
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("explicit", ColType.STRING, nullable = true)),
                    AlterOp.AddColumn(ColumnDef("omitted", ColType.STRING)),
                    AlterOp.AddColumn(map),
                ),
            )
        val names = info.columns.map { it.def.name }
        assertThat(names).containsExactly("id", "name", "score", "count", "ts", "explicit", "omitted", "attrs")
        val attrs = info.columns.single { it.def.name == "attrs" }
        assertThat(attrs.children.map { it.def.name to it.def.nullable })
            .containsExactly("key" to false, "value" to true)
        // And the sanity check on the exemption's premise: a NULLABLE key
        // is refused by the type model, not by the no-defaults rule.
        val nullableKey =
            map.copy(
                name = "attrs2",
                children = listOf(ColumnDef("key", ColType.STRING), ColumnDef("value", ColType.LONG)),
            )
        assertThat(addRefused(cat, ns, nullableKey).message)
            .contains("must be required (nullable=false)")
            .doesNotContain(noDefaults)
    }

    @Test
    fun `create table still accepts a required column`() {
        // The rule is add_column's alone: at creation no earlier file exists.
        val (cat, ns) = fixture()
        val info =
            catalogs.createTable(
                cat,
                ns,
                "strict",
                listOf(
                    idCol,
                    ColumnDef("s", ColType.STRUCT, children = listOf(ColumnDef("n", ColType.LONG, nullable = false))),
                ),
            )
        assertThat(info.columns.map { it.def.nullable }).containsExactly(false, true)
        assertThat(info.columns[1].children.single().def.nullable).isFalse()
        // Re-read from hog_column, not the request echoed back: the flag
        // survives the DB round trip at both levels.
        val stored = catalogs.getTable(cat, ns, "strict").columns
        assertThat(stored[0].def.nullable).isFalse()
        assertThat(stored[1].def.nullable).isTrue()
        assertThat(stored[1].children.single().def.nullable).isFalse()
    }

    @Test
    fun `drop column removes it live but keeps it at the old snapshot`() {
        val (cat, ns) = fixture()
        val before = head(cat)
        val info = alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("name")))
        assertThat(info.columns.map { it.def.name })
            .containsExactly("id", "score", "count", "ts")
        assertThat(catalogs.getTable(cat, ns, "t", snapshot = before).columns.map { it.def.name })
            .containsExactly("id", "name", "score", "count", "ts")
    }

    @Test
    fun `rename column keeps field_id and ordinal, time travel shows old name`() {
        val (cat, ns) = fixture()
        val before = head(cat)
        val oldCol = catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "name" }

        val info = alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameColumn("name", "label")))
        val renamed = info.columns.single { it.def.name == "label" }
        assertThat(renamed.fieldId).isEqualTo(oldCol.fieldId)
        assertThat(renamed.ordinal).isEqualTo(oldCol.ordinal)
        assertThat(renamed.def.type).isEqualTo(ColType.STRING)

        val old =
            catalogs.getTable(cat, ns, "t", snapshot = before)
                .columns.single { it.fieldId == oldCol.fieldId }
        assertThat(old.def.name).isEqualTo("name")
    }

    @Test
    fun `rename column is refused while a live id-less data file exists`() {
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        // A LIVE file flagged missing_field_ids: it binds columns by name,
        // so a rename would silently NULL its history in readers.
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                    path, record_count, file_size_bytes, row_id_start, missing_field_ids)
                VALUES (?, 1, ?, 2, 's3://bucket/idless.parquet', 10, 100, 0, true)
                """,
                catId(cat),
                tableId,
            )
        }
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.AddColumn(ColumnDef("new_column", ColType.LONG))))
        }.isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameColumn("name", "label")))
        }
            .isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
            .hasMessageContaining("1 id-less")
            .hasMessageContaining("live data file(s)")
        // The refused request minted nothing: head unchanged, column intact.
        assertThat(catalogs.getTable(cat, ns, "t").columns.map { it.def.name }).contains("name")

        // RenameTable is unaffected — table binding rides table_uuid.
        alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameTable("t_renamed")))
        assertThat(catalogs.getTable(cat, ns, "t_renamed").tableId).isEqualTo(tableId)

        // Once the flagged file is retired (end-snapshotted), rename works.
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_data_file SET end_snapshot = 4 WHERE catalog_id = ? AND data_file_id = 1",
                catId(cat),
            )
        }
        val info = alter.alterTable(cat, ns, "t_renamed", listOf(AlterOp.RenameColumn("name", "label")))
        assertThat(info.columns.map { it.def.name }).contains("label")
    }

    @Test
    fun `rename column ignores flagged files that are not live`() {
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                    end_snapshot, path, record_count, file_size_bytes, row_id_start, missing_field_ids)
                VALUES (?, 1, ?, 2, 3, 's3://bucket/idless-historical.parquet', 10, 100, 0, true)
                """,
                catId(cat),
                tableId,
            )
        }
        val info = alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameColumn("name", "label")))
        assertThat(info.columns.map { it.def.name }).contains("label")
    }

    @Test
    fun `promote int to long and float to double`() {
        val (cat, ns) = fixture()
        val before = head(cat)
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.PromoteColumn("count", ColType.LONG),
                    AlterOp.PromoteColumn("score", ColType.DOUBLE),
                ),
            )
        assertThat(info.columns.single { it.def.name == "count" }.def.type)
            .isEqualTo(ColType.LONG)
        assertThat(info.columns.single { it.def.name == "score" }.def.type)
            .isEqualTo(ColType.DOUBLE)
        // Time travel: old types at the pre-alter snapshot, same field ids.
        val old = catalogs.getTable(cat, ns, "t", snapshot = before).columns
        assertThat(old.single { it.def.name == "count" }.def.type).isEqualTo(ColType.INT)
        assertThat(old.single { it.def.name == "score" }.def.type).isEqualTo(ColType.FLOAT)
    }

    /** One live file row on the fixture table; the defaults are CommitTail's (provided, unflagged). */
    private fun insertFile(
        cat: String,
        tableId: Long,
        dataFileId: Long,
        path: String,
        statsState: String = "provided",
        missingFieldIds: Boolean = false,
    ) {
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                    path, record_count, file_size_bytes, row_id_start, stats_state, missing_field_ids)
                VALUES (?, ?, ?, 2, ?, 10, 100, ?, ?, ?)
                """,
                catId(cat),
                dataFileId,
                tableId,
                path,
                dataFileId * 10,
                statsState,
                missingFieldIds,
            )
        }
    }

    @Test
    fun `add_column and rename_column succeed over a pending file and over one that failed before its footer read`() {
        // #445. Until then the guard refused while any live file was
        // `pending` or `failed`, reasoning that an unread footer leaves
        // the id state unknown. A file registered with inline stats is
        // never read either and was never refused, so the clause
        // verified only the deferred-stats path, and on a busy table
        // with deferred stats (a new pending file every flush, one sweep
        // per interval) it refused forever. The guard now trusts a file
        // until the hydrator PROVES it id-less. MUTATION: restore the
        // `stats_state IN ('pending', 'failed')` clause and every alter
        // here is refused.
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        insertFile(cat, tableId, 1, "s3://bucket/deferred.parquet", statsState = "pending")

        val pendingShape =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("added_while_pending", ColType.LONG)),
                    AlterOp.RenameColumn("name", "label"),
                ),
            ).columns.map { it.def.name }
        assertThat(pendingShape).contains("added_while_pending", "label").doesNotContain("name")

        // A failure BEFORE the footer parse (object missing, over the
        // whole-object cap): markFailed with a null verdict COALESCEs the
        // flag to its current value, so the file is unflagged and, like
        // every inline-stats file, unguarded.
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_data_file SET stats_state = 'failed' WHERE catalog_id = ? AND data_file_id = 1",
                catId(cat),
            )
        }
        val failedShape =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("added_while_failed", ColType.LONG)),
                    AlterOp.RenameColumn("label", "title"),
                ),
            ).columns.map { it.def.name }
        assertThat(failedShape).contains("added_while_failed", "title").doesNotContain("label")
    }

    @Test
    fun `a flagged file refuses both DDLs whatever its pending neighbours, and the message names only id-less files`() {
        // The 409 survives for a PROVEN id-less file, and the message no
        // longer has a "not-yet-hydrated" branch to mention: the pending
        // file beside it is neither counted nor named. MUTATION: drop
        // the `missing_field_ids` predicate from the count and both
        // alters go through.
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        insertFile(cat, tableId, 1, "s3://bucket/idless.parquet", missingFieldIds = true)
        insertFile(cat, tableId, 2, "s3://bucket/pending.parquet", statsState = "pending")
        insertFile(cat, tableId, 3, "s3://bucket/failed.parquet", statsState = "failed")

        val before = head(cat)
        for (op in listOf(
            AlterOp.AddColumn(ColumnDef("new_column", ColType.LONG)),
            AlterOp.RenameColumn("name", "label"),
        )) {
            assertThatThrownBy { alter.alterTable(cat, ns, "t", listOf(op)) }
                .describedAs("%s", op::class.simpleName)
                .isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
                .hasMessageContaining("1 id-less")
                .hasMessageContaining("live data file(s)")
                .satisfies({ assertThat(it.message).doesNotContain("not-yet-hydrated").doesNotContain("pending") })
        }
        assertThat(head(cat)).describedAs("a refused alter mints nothing").isEqualTo(before)
        assertThat(catalogs.getTable(cat, ns, "t").columns.map { it.def.name }).contains("name")
    }

    @Test
    fun `a failed verdict that parsed the footer keeps the flag and the refusal`() {
        // `failed` WITH a verdict: the footer parsed (the record count
        // contradicted the registration) and markFailed wrote the
        // id-less verdict with it. Trusting `failed` files (#445) does
        // not trust THIS one: the flag, not the state, is what the guard
        // reads. HydratorIntegrationTest carries the same file through a
        // rehydrate and a second sweep.
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        insertFile(cat, tableId, 1, "s3://bucket/idless-failed.parquet", statsState = "failed", missingFieldIds = true)
        for (op in listOf(
            AlterOp.AddColumn(ColumnDef("new_column", ColType.LONG)),
            AlterOp.RenameColumn("name", "label"),
        )) {
            assertThatThrownBy { alter.alterTable(cat, ns, "t", listOf(op)) }
                .describedAs("%s", op::class.simpleName)
                .isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
                .hasMessageContaining("1 id-less")
        }
    }

    @Test
    fun `drop_column is not guarded by a flagged file`() {
        // Dropping needs no binding at all: a name-bound file's column
        // simply stops being read. Only the two ops that give a name a
        // NEW meaning (add, rename) consult the flag.
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        insertFile(cat, tableId, 1, "s3://bucket/idless.parquet", missingFieldIds = true)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameColumn("name", "label")))
        }.isInstanceOf(HoglakeException.IdlessFilesPresent::class.java)
        val info = alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("score")))
        assertThat(info.columns.map { it.def.name }).doesNotContain("score").contains("name")
    }

    @Test
    fun `promote re-encodes existing 4-byte stats bounds to the new width, values preserved`() {
        // Pinned regression (bug hunt #5): int->long / float->double left
        // hog_file_column_stats bounds in the old 4-byte encoding, which
        // the live-typed decode (compaction bound-merge, readers) rejects.
        val (cat, ns) = fixture()
        val tableId = catalogs.getTable(cat, ns, "t").tableId
        val countField = catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "count" }.fieldId
        val scoreField = catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "score" }.fieldId
        db.jdbi.withHandleUnchecked { h ->
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                    path, record_count, file_size_bytes, row_id_start)
                VALUES (?, 1, ?, 2, 's3://bucket/promote.parquet', 10, 100, 0)
                """,
                catId(cat),
                tableId,
            )
            for ((field, lower, upper) in listOf(
                Triple(
                    countField,
                    com.posthog.hoglake.stats.IcebergSingleValue.encodeInt(-7),
                    com.posthog.hoglake.stats.IcebergSingleValue.encodeInt(123),
                ),
                Triple(
                    scoreField,
                    com.posthog.hoglake.stats.IcebergSingleValue.encodeFloat(1.5f),
                    com.posthog.hoglake.stats.IcebergSingleValue.encodeFloat(3.25f),
                ),
            )) {
                h.execute(
                    """
                    INSERT INTO hog_file_column_stats
                        (catalog_id, data_file_id, field_id, value_count, null_count, lower_bound, upper_bound)
                    VALUES (?, 1, ?, 10, 0, ?, ?)
                    """,
                    catId(cat),
                    field,
                    lower,
                    upper,
                )
            }
        }

        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.PromoteColumn("count", ColType.LONG),
                AlterOp.PromoteColumn("score", ColType.DOUBLE),
            ),
        )

        val bounds =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                    SELECT field_id, lower_bound, upper_bound FROM hog_file_column_stats
                    WHERE catalog_id = ? AND data_file_id = 1
                    """,
                ).bind(0, catId(cat))
                    .map { rs, _ ->
                        rs.getLong("field_id") to Pair(rs.getBytes("lower_bound"), rs.getBytes("upper_bound"))
                    }
                    .list().toMap()
            }
        // 8-byte encodings under the NEW types, values preserved exactly
        // (sign extension included — the negative int is the sharp edge).
        assertThat(bounds[countField]!!.first)
            .isEqualTo(com.posthog.hoglake.stats.IcebergSingleValue.encodeLong(-7L))
        assertThat(bounds[countField]!!.second)
            .isEqualTo(com.posthog.hoglake.stats.IcebergSingleValue.encodeLong(123L))
        assertThat(bounds[scoreField]!!.first)
            .isEqualTo(com.posthog.hoglake.stats.IcebergSingleValue.encodeDouble(1.5))
        assertThat(bounds[scoreField]!!.second)
            .isEqualTo(com.posthog.hoglake.stats.IcebergSingleValue.encodeDouble(3.25))
    }

    @Test
    fun `rename table resolves new name at head and old name at old snapshot`() {
        val (cat, ns) = fixture()
        val before = head(cat)
        val uuid = catalogs.getTable(cat, ns, "t").tableUuid

        val info = alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameTable("t2")))
        assertThat(info.name).isEqualTo("t2")
        assertThat(info.tableUuid).isEqualTo(uuid)

        assertThat(catalogs.getTable(cat, ns, "t2").tableUuid).isEqualTo(uuid)
        assertThatThrownBy { catalogs.getTable(cat, ns, "t") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThat(catalogs.getTable(cat, ns, "t", snapshot = before).tableUuid).isEqualTo(uuid)
    }

    @Test
    fun `set partition spec returns spec_id 1 with ordered fields`() {
        val (cat, ns) = fixture()
        val cols = catalogs.getTable(cat, ns, "t").columns.associateBy { it.def.name }
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(
                        listOf(
                            PartitionFieldDef(cols["ts"]!!.fieldId, Transform.DAY),
                            PartitionFieldDef(cols["id"]!!.fieldId, Transform.BUCKET, 16),
                            PartitionFieldDef(cols["name"]!!.fieldId, Transform.IDENTITY),
                        ),
                    ),
                ),
            )
        val spec = info.partitionSpec!!
        assertThat(spec.specId).isEqualTo(1)
        assertThat(spec.fields).containsExactly(
            PartitionFieldDef(cols["ts"]!!.fieldId, Transform.DAY),
            PartitionFieldDef(cols["id"]!!.fieldId, Transform.BUCKET, 16),
            PartitionFieldDef(cols["name"]!!.fieldId, Transform.IDENTITY),
        )
        // key_index mirrors list position in the DB.
        val keyed =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                SELECT key_index, source_field_id FROM hog_partition_field
                WHERE catalog_id = :c AND table_id = :t ORDER BY key_index
                """,
                ).bind("c", catId(cat)).bind("t", info.tableId).mapToMap().list()
            }
        assertThat(keyed.map { it["key_index"] }).containsExactly(0, 1, 2)
    }

    // ---- spec lifecycle --------------------------------------------------

    @Test
    fun `replacing the spec increments spec_id and ends the old spec`() {
        val (cat, ns) = fixture()
        val cols = catalogs.getTable(cat, ns, "t").columns.associateBy { it.def.name }
        val tsField = PartitionFieldDef(cols["ts"]!!.fieldId, Transform.DAY)
        val idField = PartitionFieldDef(cols["id"]!!.fieldId, Transform.IDENTITY)

        val first = alter.alterTable(cat, ns, "t", listOf(AlterOp.SetPartitionSpec(listOf(tsField))))
        assertThat(first.partitionSpec!!.specId).isEqualTo(1)

        val second = alter.alterTable(cat, ns, "t", listOf(AlterOp.SetPartitionSpec(listOf(idField))))
        assertThat(second.partitionSpec!!.specId).isEqualTo(2)
        assertThat(second.partitionSpec!!.fields).containsExactly(idField)

        val specs =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT spec_id, end_snapshot FROM hog_partition_spec " +
                        "WHERE catalog_id = :c AND table_id = :t ORDER BY spec_id",
                ).bind("c", catId(cat)).bind("t", second.tableId).mapToMap().list()
            }
        assertThat(specs).hasSize(2)
        assertThat(specs[0]["end_snapshot"]).isNotNull()
        assertThat(specs[1]["end_snapshot"]).isNull()

        // Clear back to unpartitioned: no live spec row remains.
        val cleared = alter.alterTable(cat, ns, "t", listOf(AlterOp.SetPartitionSpec(emptyList())))
        assertThat(cleared.partitionSpec).isNull()
        val live =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT count(*) FROM hog_partition_spec " +
                        "WHERE catalog_id = :c AND table_id = :t AND end_snapshot IS NULL",
                ).bind("c", catId(cat)).bind("t", second.tableId).mapTo(Long::class.javaObjectType).one()
            }
        assertThat(live).isEqualTo(0)
    }

    @Test
    fun `dropping a live spec source column is rejected`() {
        val (cat, ns) = fixture()
        val ts = catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "ts" }
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(ts.fieldId, Transform.DAY))),
            ),
        )
        assertThatThrownBy { alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("ts"))) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("partition spec")
        // Clearing the spec unblocks the drop.
        alter.alterTable(
            cat,
            ns,
            "t",
            listOf(
                AlterOp.SetPartitionSpec(emptyList()),
                AlterOp.DropColumn("ts"),
            ),
        )
        assertThat(catalogs.getTable(cat, ns, "t").columns.map { it.def.name })
            .doesNotContain("ts")
    }

    @Test
    fun `setting a spec on a column dropped earlier in the request is rejected`() {
        val (cat, ns) = fixture()
        val ts = catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "ts" }
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.DropColumn("ts"),
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(ts.fieldId, Transform.DAY))),
                ),
            )
        }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("not a live column")
        // Atomicity: the failed request left nothing behind, ts is intact.
        assertThat(catalogs.getTable(cat, ns, "t").columns.map { it.def.name }).contains("ts")
    }

    @Test
    fun `spec validation - transform types and params`() {
        val (cat, ns) = fixture()
        val cols = catalogs.getTable(cat, ns, "t").columns.associateBy { it.def.name }
        val nameId = cols["name"]!!.fieldId
        val tsId = cols["ts"]!!.fieldId

        // Temporal transform on a string column.
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(nameId, Transform.MONTH))),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Bucket without a param, bucket with param 0.
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(nameId, Transform.BUCKET))),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(nameId, Transform.BUCKET, 0))),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Param on a non-bucket transform.
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(tsId, Transform.DAY, 4))),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Unknown field id.
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(9999, Transform.IDENTITY))),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Bucket is legal on any type; year/month/day/hour on date/ts/tstz.
        val ok =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(
                        listOf(
                            PartitionFieldDef(nameId, Transform.BUCKET, 8),
                            PartitionFieldDef(tsId, Transform.HOUR),
                        ),
                    ),
                ),
            )
        assertThat(ok.partitionSpec!!.fields).hasSize(2)
    }

    // ---- in-order semantics ----------------------------------------------

    @Test
    fun `add then rename the new column in one request`() {
        val (cat, ns) = fixture()
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("tmp", ColType.STRING)),
                    AlterOp.RenameColumn("tmp", "final"),
                ),
            )
        assertThat(info.columns.map { it.def.name }).contains("final").doesNotContain("tmp")
        // Only one live row for the field; the tmp row was never visible.
        val fieldId = info.columns.single { it.def.name == "final" }.fieldId
        val rows =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT name FROM hog_column WHERE catalog_id = :c AND table_id = :t AND field_id = :f",
                ).bind("c", catId(cat)).bind("t", info.tableId).bind("f", fieldId)
                    .mapTo(String::class.java).list()
            }
        assertThat(rows).containsExactly("final")
    }

    @Test
    fun `drop then reference the dropped column fails`() {
        val (cat, ns) = fixture()
        assertThatThrownBy {
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.DropColumn("name"),
                    AlterOp.RenameColumn("name", "label"),
                ),
            )
        }.isInstanceOf(HoglakeException.Validation::class.java)
        // Rolled back: name is still there.
        assertThat(catalogs.getTable(cat, ns, "t").columns.map { it.def.name }).contains("name")
    }

    @Test
    fun `double rename in one request leaves one live row and clean history`() {
        val (cat, ns) = fixture()
        val before = head(cat)
        val fieldId = catalogs.getTable(cat, ns, "t").columns.single { it.def.name == "name" }.fieldId
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.RenameColumn("name", "mid"),
                    AlterOp.RenameColumn("mid", "end"),
                ),
            )
        assertThat(info.columns.map { it.def.name }).contains("end")
        val rows =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT name, end_snapshot FROM hog_column " +
                        "WHERE catalog_id = :c AND table_id = :t AND field_id = :f ORDER BY begin_snapshot",
                ).bind("c", catId(cat)).bind("t", info.tableId).bind("f", fieldId).mapToMap().list()
            }
        // "mid" never persisted: only the original (ended) and "end" (live).
        assertThat(rows.map { it["name"] }).containsExactly("name", "end")
        assertThat(
            catalogs.getTable(cat, ns, "t", snapshot = before)
                .columns.single { it.fieldId == fieldId }.def.name,
        ).isEqualTo("name")
    }

    @Test
    fun `add then drop the same column in one request leaves no trace`() {
        val (cat, ns) = fixture()
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("ghost", ColType.STRING)),
                    AlterOp.DropColumn("ghost"),
                ),
            )
        assertThat(info.columns.map { it.def.name }).doesNotContain("ghost")
        val count =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT count(*) FROM hog_column " +
                        "WHERE catalog_id = :c AND table_id = :t AND name = 'ghost'",
                ).bind("c", catId(cat)).bind("t", info.tableId).mapTo(Long::class.javaObjectType).one()
            }
        assertThat(count).isEqualTo(0)
    }

    @Test
    fun `set spec twice in one request keeps only the final spec`() {
        val (cat, ns) = fixture()
        val cols = catalogs.getTable(cat, ns, "t").columns.associateBy { it.def.name }
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(cols["ts"]!!.fieldId, Transform.DAY))),
                    AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(cols["id"]!!.fieldId, Transform.IDENTITY))),
                ),
            )
        assertThat(info.partitionSpec!!.fields)
            .containsExactly(PartitionFieldDef(cols["id"]!!.fieldId, Transform.IDENTITY))
        val specCount =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT count(*) FROM hog_partition_spec WHERE catalog_id = :c AND table_id = :t",
                ).bind("c", catId(cat)).bind("t", info.tableId).mapTo(Long::class.javaObjectType).one()
            }
        assertThat(specCount).isEqualTo(1)
    }

    // ---- rejections ------------------------------------------------------

    @Test
    fun `promotion lattice rejects everything but int-long and float-double`() {
        val (cat, ns) = fixture()
        val illegal =
            listOf(
                // int -> double
                "count" to ColType.DOUBLE,
                // no-op promotion
                "count" to ColType.INT,
                // narrowing long -> int
                "id" to ColType.INT,
                // float -> long
                "score" to ColType.LONG,
                // string -> anything
                "name" to ColType.LONG,
            )
        for ((col, target) in illegal) {
            assertThatThrownBy {
                alter.alterTable(cat, ns, "t", listOf(AlterOp.PromoteColumn(col, target)))
            }.isInstanceOf(HoglakeException.Validation::class.java)
        }
    }

    @Test
    fun `column op rejections - duplicate, missing, last column`() {
        val (cat, ns) = fixture()
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.AddColumn(ColumnDef("id", ColType.LONG))))
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.DropColumn("nope")))
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameColumn("nope", "x")))
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameColumn("name", "id")))
        }.isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.PromoteColumn("nope", ColType.LONG)))
        }.isInstanceOf(HoglakeException.Validation::class.java)

        // Last-column drop.
        catalogs.createTable(cat, ns, "solo", listOf(idCol))
        assertThatThrownBy {
            alter.alterTable(cat, ns, "solo", listOf(AlterOp.DropColumn("id")))
        }.isInstanceOf(HoglakeException.Validation::class.java)
    }

    @Test
    fun `rename table to an existing live name conflicts`() {
        val (cat, ns) = fixture()
        catalogs.createTable(cat, ns, "other", listOf(idCol))
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", listOf(AlterOp.RenameTable("other")))
        }.isInstanceOf(HoglakeException.AlreadyExists::class.java)
    }

    @Test
    fun `unknown catalog, namespace, table are NotFound and empty ops is Validation`() {
        val (cat, ns) = fixture()
        assertThatThrownBy {
            alter.alterTable("no-such", ns, "t", listOf(AlterOp.DropColumn("name")))
        }.isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, "no-such", "t", listOf(AlterOp.DropColumn("name")))
        }.isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "no-such", listOf(AlterOp.DropColumn("name")))
        }.isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy {
            alter.alterTable(cat, ns, "t", emptyList())
        }.isInstanceOf(HoglakeException.Validation::class.java)
    }

    // ---- commit bookkeeping ----------------------------------------------

    @Test
    fun `each alter bumps schema_version and records exactly one table_altered change`() {
        val (cat, ns) = fixture()
        val before = catalogs.getCatalog(cat)
        val info =
            alter.alterTable(
                cat,
                ns,
                "t",
                listOf(
                    AlterOp.AddColumn(ColumnDef("a", ColType.STRING)),
                    AlterOp.AddColumn(ColumnDef("b", ColType.STRING)),
                    AlterOp.RenameColumn("a", "c"),
                ),
            )
        val after = catalogs.getCatalog(cat)
        assertThat(after.headSnapshotId).isEqualTo(before.headSnapshotId + 1)
        assertThat(after.schemaVersion).isEqualTo(before.schemaVersion + 1)

        val (page, _) = catalogs.listSnapshots(cat, after = before.headSnapshotId, limit = 10)
        assertThat(page).hasSize(1)
        val snap = page.single()
        assertThat(snap.snapshotId).isEqualTo(after.headSnapshotId)
        assertThat(snap.schemaVersion).isEqualTo(after.schemaVersion)
        assertThat(snap.changes).hasSize(1)
        assertThat(snap.changes.single().kind).isEqualTo(ChangeKind.TABLE_ALTERED)
        assertThat(snap.changes.single().objectId).isEqualTo(info.tableId)
    }

    @Test
    fun `concurrent alters on the same table serialize cleanly under the commit lock`() {
        val (cat, ns) = fixture()
        val before = catalogs.getCatalog(cat)
        val initialMaxFieldId = catalogs.getTable(cat, ns, "t").columns.maxOf { it.fieldId }
        val n = 6
        val ready = CountDownLatch(n)
        val go = CountDownLatch(1)
        val pool = Executors.newFixedThreadPool(n)
        try {
            val futures =
                (0 until n).map { i ->
                    pool.submit<Long> {
                        ready.countDown()
                        assertThat(go.await(10, TimeUnit.SECONDS)).isTrue()
                        alter.alterTable(
                            cat,
                            ns,
                            "t",
                            listOf(AlterOp.AddColumn(ColumnDef("c_$i", ColType.STRING))),
                        ).readSnapshotId
                    }
                }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue()
            go.countDown()
            val snapIds = futures.map { it.get(30, TimeUnit.SECONDS) }
            assertThat(snapIds.distinct()).hasSize(n)
        } finally {
            pool.shutdownNow()
        }

        val after = catalogs.getCatalog(cat)
        assertThat(after.headSnapshotId).isEqualTo(before.headSnapshotId + n)
        assertThat(after.schemaVersion).isEqualTo(before.schemaVersion + n)
        val info = catalogs.getTable(cat, ns, "t")
        val added = info.columns.filter { it.def.name.startsWith("c_") }
        assertThat(added.map { it.def.name }).containsExactlyInAnyOrderElementsOf((0 until n).map { "c_$it" })
        assertThat(added.map { it.fieldId }.sorted())
            .containsExactlyElementsOf((1L..n.toLong()).map { initialMaxFieldId + it })
    }

    @Test
    fun `alter queued behind catalog drop and recreate fails with 404`() {
        val raceCat = "alter-drop-recreate"
        catalogs.createCatalog(raceCat, "s3://bucket/$raceCat")
        catalogs.createNamespace(raceCat, "ns")
        catalogs.createTable(raceCat, "ns", "t", listOf(idCol, nameCol))
        val oldCatId = catalogs.getCatalog(raceCat).catalogId
        val executor = Executors.newSingleThreadExecutor()
        try {
            db.jdbi.open().use { holder ->
                holder.begin()
                Locks.acquireCatalogCommitLock(holder, oldCatId, raceCat, CommitLockPath.DROP)
                val queued =
                    executor.submit<com.posthog.hoglake.model.TableInfo> {
                        alter.alterTable(
                            raceCat,
                            "ns",
                            "t",
                            listOf(AlterOp.AddColumn(ColumnDef("extra", ColType.STRING))),
                        )
                    }
                val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                var queuedOnLock = false
                while (System.nanoTime() < deadline) {
                    val waiting =
                        db.jdbi.withHandleUnchecked { h ->
                            h.createQuery(
                                "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                            ).mapTo(Int::class.java).one()
                        }
                    if (waiting > 0) {
                        queuedOnLock = true
                        break
                    }
                    Thread.sleep(10)
                }
                assertThat(queuedOnLock).isTrue()

                holder.createUpdate("DELETE FROM hog_catalog WHERE catalog_id = :cid")
                    .bind("cid", oldCatId).execute()
                val newCat = CatalogRepo.insert(holder, raceCat, "s3://bucket/$raceCat-new")
                NamespaceRepo.insert(holder, newCat.catalogId, 1L, "ns")
                holder.commit()

                assertThat(newCat.catalogId).isNotEqualTo(oldCatId)
                assertThatThrownBy { queued.get(10, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(HoglakeException.NotFound::class.java)
            }
        } finally {
            executor.shutdownNow()
        }
    }
}
