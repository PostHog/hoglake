package com.posthog.hoglake.persistence

import com.posthog.hoglake.Database
import com.posthog.hoglake.service.MetadataDbViewBackend
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.api.MigrationVersion
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * V38 against the statements it exists for: the folded name lookups of
 * [NamespaceRepo], [TableRepo] and [ViewRepo] (docs/identifier-case.md,
 * "PostgreSQL").
 *
 * THE MIGRATION RUNS HERE. The database arrives at V37, a production-
 * shaped fixture is seeded, the repos' own `internal` statements are
 * EXPLAINed, then [Database.migrate] applies V38 and the same statements
 * are EXPLAINed again on the same rows.
 *
 * The fixture is the design's, scaled past the 100,000-row floor AGENTS.md
 * sets for a plan test: in the measured catalog one namespace holds
 * [LIVE_TABLES] live tables, each with an ENDED version row (a renamed
 * history), so [LIVE_TABLES] x 2 version rows; [NAMESPACES] namespaces;
 * [VIEWS] views; and a neighbouring catalog of [NEIGHBOUR_TABLES] tables,
 * so that `catalog_id` leading the index is doing work. Names are mixed
 * case and fold-unique, as the rule makes them.
 *
 * Each lookup probes a name in ANOTHER case than stored, which is the
 * case the fold adds: an exact probe would be served as well by either
 * index.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class V38FoldedNameIndexMigrationIntegrationTest {
    private companion object {
        const val LIVE_TABLES = 60_000
        const val NAMESPACES = 2_000
        const val VIEWS = 5_000
        const val NEIGHBOUR_TABLES = 20_000
        const val PROBE = 30_002L

        val TABLE_INDEX = "hog_table_version_live_name_folded"
        val NAMESPACE_INDEX = "hog_namespace_live_name_folded"
        val VIEW_INDEX = "hog_view_live_name_folded"

        /**
         * Buffers the folded probe may read: an index descent (root,
         * internal, leaf) plus one heap page, and the join's probe of
         * `hog_table`'s primary key is a separate node. A plan that reads
         * one more level or one more heap page is still in; a range walk
         * is not.
         */
        const val PROBE_BUFFERS = 6L
    }

    private val db = PgTestSupport.freshDatabaseAt("37", productionSession = true)
    private var catalogId = 0L
    private var neighbourId = 0L
    private var bigNamespaceId = 0L
    private val before = mutableMapOf<String, ScanNode>()
    private val after = mutableMapOf<String, ScanNode>()
    private val afterGeneric = mutableMapOf<String, ScanNode>()
    private var versionRows = 0L

    @AfterAll
    fun tearDown() = db.close()

    @BeforeAll
    fun seedThenMigrate() {
        catalogId = createCatalog("v38")
        neighbourId = createCatalog("v38-neighbour")
        seed()
        analyze()
        assertThat(indexOid(TABLE_INDEX)).describedAs("%s absent before V38", TABLE_INDEX).isNull()
        for ((key, probe) in probes()) before[key] = explain(probe, generic = false)

        Database.flywayConfig(db.dataSource).target(MigrationVersion.fromVersion("38")).load().migrate()
        analyze()
        for ((key, probe) in probes()) {
            after[key] = explain(probe, generic = false)
            afterGeneric[key] = explain(probe, generic = true)
        }
    }

    private fun createCatalog(name: String): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                "INSERT INTO hog_catalog (name, data_path, last_snapshot_id) VALUES (:n, 's3://v38/' || :n, 10) " +
                    "RETURNING catalog_id",
            ).bind("n", name).mapTo(Long::class.java).one()
        }

    /** Mixed case by residue, unique after folding by the number. */
    private fun mixed(
        prefix: String,
        g: String,
    ) = "CASE $g % 3 WHEN 0 THEN lower('$prefix') WHEN 1 THEN initcap('$prefix') ELSE upper('$prefix') END || '_' || $g"

    private fun seed() =
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "INSERT INTO hog_namespace (catalog_id, namespace_id, name) " +
                    "SELECT ?, g, ${mixed("ns", "g")} FROM generate_series(1, $NAMESPACES) g",
                catalogId,
            )
            bigNamespaceId = NAMESPACES + 1L
            h.execute(
                "INSERT INTO hog_namespace (catalog_id, namespace_id, name) VALUES (?, ?, 'Big')",
                catalogId,
                bigNamespaceId,
            )
            h.execute("INSERT INTO hog_namespace (catalog_id, namespace_id, name) VALUES (?, 1, 'Big')", neighbourId)
            for ((c, ns, n) in listOf(
                Triple(catalogId, bigNamespaceId, LIVE_TABLES),
                Triple(neighbourId, 1L, NEIGHBOUR_TABLES),
            )) {
                h.execute(
                    "INSERT INTO hog_table (catalog_id, table_id, created_snapshot) " +
                        "SELECT ?, g, 1 FROM generate_series(1, ?) g",
                    c,
                    n,
                )
                // One version row per table and one live row, interleaved
                // by table id, as renames leave them.
                h.execute(
                    """
                    INSERT INTO hog_table_version (catalog_id, table_id, begin_snapshot, end_snapshot, namespace_id, name)
                    SELECT ?, g, v, CASE v WHEN 1 THEN 2 END, ?,
                           CASE v WHEN 1 THEN 'old_' || g ELSE ${mixed("tbl", "g")} END
                    FROM generate_series(1, ?) g CROSS JOIN (VALUES (1), (2)) AS r(v)
                    ORDER BY g, v
                    """,
                    c,
                    ns,
                    n,
                )
            }
            h.execute(
                "INSERT INTO hog_view (catalog_id, view_id, namespace_id, name, sql, begin_snapshot) " +
                    "SELECT ?, g, ?, ${mixed("view", "g")}, 'SELECT 1', 1 FROM generate_series(1, $VIEWS) g",
                catalogId,
                bigNamespaceId,
            )
            versionRows = h.createQuery("SELECT count(*) FROM hog_table_version").mapTo(Long::class.java).one()
        }

    private fun analyze() =
        db.jdbi.useHandleUnchecked { h ->
            for (t in listOf(
                "hog_namespace",
                "hog_table",
                "hog_table_version",
                "hog_view",
            )) h.execute("VACUUM (ANALYZE) $t")
        }

    private data class Probe(
        val sql: String,
        val relation: String,
        val binds: Map<String, Any>,
    )

    /**
     * The repos' statements with a name in another case than stored:
     * `TBL_30002` is stored, `tbl_30002` is asked for. `findAt` is
     * probed both folded and with its predicate put back to the exact
     * name, on the same rows, to measure what folding costs a pinned
     * read.
     */
    private fun probes(): Map<String, Probe> {
        val tableBinds = mapOf("catalogId" to catalogId, "namespaceId" to bigNamespaceId, "name" to "tbl_$PROBE")
        val exactAt = TableRepo.FIND_AT_SQL.replace(NamespaceRepo.folded("tv.name"), "tv.name = :name")
        check(exactAt != TableRepo.FIND_AT_SQL) { "the folded predicate is not where this test expects it" }
        return mapOf(
            "table" to Probe(TableRepo.FIND_LIVE_SQL, "hog_table_version", tableBinds),
            "namespace" to
                Probe(
                    NamespaceRepo.FIND_LIVE_SQL,
                    "hog_namespace",
                    mapOf("catalogId" to catalogId, "name" to "NS_1000"),
                ),
            "view" to
                Probe(
                    MetadataDbViewBackend.PG_FIND_LIVE_SQL,
                    "hog_view",
                    mapOf("catalogId" to catalogId, "namespaceId" to bigNamespaceId, "name" to "view_4001"),
                ),
            "tableAt" to Probe(TableRepo.FIND_AT_SQL, "hog_table_version", tableBinds + ("snapshot" to 5L)),
            "tableAtExact" to
                Probe(exactAt, "hog_table_version", tableBinds + mapOf("name" to "TBL_$PROBE", "snapshot" to 5L)),
        )
    }

    private fun explain(
        probe: Probe,
        generic: Boolean,
    ): ScanNode =
        db.jdbi.withHandleUnchecked { h: Handle ->
            h.begin()
            try {
                h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                // pgjdbc switches a statement to a server-prepared, possibly
                // generic, plan after its fifth execution.
                if (generic) h.execute("SET LOCAL plan_cache_mode = force_generic_plan")
                val q =
                    h.createQuery(
                        "EXPLAIN (ANALYZE, BUFFERS, TIMING false, COSTS false, SUMMARY false) " + probe.sql,
                    )
                probe.binds.forEach { (k, v) -> q.bind(k, v) }
                val text = q.mapTo(String::class.java).list().joinToString("\n")
                scanNode(text, probe.relation)
            } finally {
                h.rollback()
            }
        }

    private data class ScanNode(
        val text: String,
        val index: String?,
        val buffers: Long,
        val rowsRemovedByFilter: Long?,
        val indexSearches: Long?,
        val rows: String?,
    )

    /**
     * The node reading [relation], with its buffers taken from THAT node
     * (and its bitmap child, which builds before it), never the plan's
     * maximum or the `Planning:` section.
     */
    private fun scanNode(
        text: String,
        relation: String,
    ): ScanNode {
        val lines = text.lines()

        fun indent(l: String) = l.length - l.trimStart().length
        val i = lines.indexOfFirst { Regex("""Scan.* on $relation\b""").containsMatchIn(it) }
        if (i < 0) throw AssertionError("no scan of $relation in:\n$text")
        val line = lines[i]
        val detail = lines.drop(i + 1).takeWhile { it.isNotBlank() && indent(it) > indent(line) }

        fun buffersOf(l: String?): Long =
            l?.let {
                (Regex("""\bhit=(\d+)""").find(it)?.groupValues?.get(1)?.toLong() ?: 0L) +
                    (Regex("""\bread=(\d+)""").find(it)?.groupValues?.get(1)?.toLong() ?: 0L)
            } ?: 0L

        // The node's own lines stop at its first child (`->`).
        val own = detail.takeWhile { !it.trim().startsWith("->") }
        val child = detail.firstOrNull { it.contains("Bitmap Index Scan") }
        val childDetail =
            child?.let { c -> lines.drop(lines.indexOf(c) + 1).takeWhile { indent(it) > indent(c) } } ?: emptyList()

        fun long(
            from: List<String>,
            prefix: String,
        ): Long? =
            from.firstOrNull { it.trim().startsWith(prefix) }
                ?.let { Regex("""(\d+)""").find(it.substringAfter(prefix))?.value?.toLong() }
        return ScanNode(
            text = text,
            index =
                Regex("""Scan(?: Backward)? using (\S+) on""").find(line)?.groupValues?.get(1)
                    ?: child?.let { Regex("""Bitmap Index Scan on (\S+)""").find(it)?.groupValues?.get(1) },
            buffers =
                buffersOf(own.firstOrNull { it.trim().startsWith("Buffers:") }) +
                    buffersOf(childDetail.firstOrNull { it.trim().startsWith("Buffers:") }),
            rowsRemovedByFilter = long(own, "Rows Removed by Filter:"),
            indexSearches = long(own, "Index Searches:") ?: long(childDetail, "Index Searches:"),
            rows = Regex("""actual rows=([\d.]+)""").find(line)?.groupValues?.get(1),
        )
    }

    private fun indexOid(name: String): Long? =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery("SELECT oid::bigint FROM pg_class WHERE relname = :n").bind("n", name)
                .mapTo(Long::class.java).findOne().orElse(null)
        }

    // ---- the indexes, read from pg_index ------------------------------------

    @Test
    fun `the three indexes are partial, not unique, and keyed on the folded name after their parents`() {
        data class Shape(val keys: List<String>, val predicate: String, val unique: Boolean)

        fun shape(name: String): Shape =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                    SELECT array_to_string(ARRAY(
                               SELECT CASE WHEN k.attnum = 0 THEN pg_get_indexdef(i.indexrelid, k.ord::int, true)
                                           ELSE a.attname END
                                 FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                                 LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                                ORDER BY k.ord), '|') AS keys,
                           pg_get_expr(i.indpred, i.indrelid) AS predicate,
                           i.indisunique AS uniq
                      FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
                     WHERE c.relname = :n
                    """,
                ).bind("n", name)
                    .map {
                            rs,
                            _,
                        ->
                        Shape(rs.getString("keys").split("|"), rs.getString("predicate"), rs.getBoolean("uniq"))
                    }
                    .one()
            }
        val folded = Regex("""^lower\(\(?name\)?(::text)? COLLATE "C"\)$""")
        for ((name, parents, predicate) in listOf(
            Triple(TABLE_INDEX, listOf("catalog_id", "namespace_id"), "(end_snapshot IS NULL)"),
            Triple(VIEW_INDEX, listOf("catalog_id", "namespace_id"), "(end_snapshot IS NULL)"),
            Triple(NAMESPACE_INDEX, listOf("catalog_id"), "(NOT dropped)"),
        )) {
            val s = shape(name)
            assertThat(s.keys.dropLast(1)).describedAs("%s leading keys", name).isEqualTo(parents)
            assertThat(s.keys.last()).describedAs("%s folded key", name).matches(folded.toPattern())
            assertThat(s.predicate).describedAs("%s predicate", name).isEqualTo(predicate)
            assertThat(s.unique).describedAs("%s must not be unique yet", name).isFalse()
        }
    }

    // ---- the plans ---------------------------------------------------------

    @Test
    fun `the fixture is production-shaped and over the plan-test floor`() {
        assertThat(versionRows).isEqualTo(2L * (LIVE_TABLES + NEIGHBOUR_TABLES)).isGreaterThanOrEqualTo(100_000)
    }

    @Test
    fun `before V38 a folded lookup filters the namespace's rows`() {
        val t = before.getValue("table")
        assertThat(t.index).describedAs(t.text).isNotEqualTo(TABLE_INDEX)
        assertThat(t.rowsRemovedByFilter).describedAs(t.text).isNotNull().isGreaterThan(LIVE_TABLES / 2L)
    }

    @Test
    fun `after V38 each folded lookup is one index search with nothing filtered, custom and generic plans`() {
        val expected = mapOf("table" to TABLE_INDEX, "namespace" to NAMESPACE_INDEX, "view" to VIEW_INDEX)
        for ((key, index) in expected) {
            for (node in listOf(after.getValue(key), afterGeneric.getValue(key))) {
                assertThat(node.index).describedAs("%s:%n%s", key, node.text).isEqualTo(index)
                assertThat(node.indexSearches).describedAs("%s:%n%s", key, node.text).isEqualTo(1L)
                assertThat(node.rowsRemovedByFilter).describedAs("%s:%n%s", key, node.text).isNull()
                assertThat(node.rows).describedAs("%s found its row", key).isEqualTo("1.00")
                assertThat(node.buffers).describedAs("%s:%n%s", key, node.text).isLessThanOrEqualTo(PROBE_BUFFERS)
            }
        }
        // The table lookup was a filtered walk of the namespace before.
        assertThat(before.getValue("table").buffers).isGreaterThan(50 * after.getValue("table").buffers)
    }

    @Test
    fun `a lookup at a snapshot gains no index, and folding changes its filter and not its plan`() {
        val folded = after.getValue("tableAt")
        val exact = after.getValue("tableAtExact")
        assertThat(folded.index).describedAs(folded.text).isEqualTo(exact.index)
        assertThat(folded.rows).isEqualTo("1.00")
        assertThat(exact.rows).isEqualTo("1.00")
        // Same rows read; the fold's per-row lower() is CPU, not buffers.
        assertThat(folded.buffers).describedAs("%s%n----%n%s", folded.text, exact.text)
            .isBetween(exact.buffers * 9 / 10, exact.buffers * 11 / 10)
        // And V38 did not change it.
        assertThat(before.getValue("tableAt").buffers).isEqualTo(folded.buffers)
        System.err.println(
            "V38 plan: table before=${before.getValue("table").buffers} after=${after.getValue("table").buffers} " +
                "generic=${afterGeneric.getValue("table").buffers} namespace=${after.getValue("namespace").buffers} " +
                "view=${after.getValue("view").buffers} findAt folded=${folded.buffers} exact=${exact.buffers} " +
                "rows=$versionRows",
        )
    }

    // ---- an index of the same name that is not the one V38 builds ------------

    /**
     * `CREATE INDEX IF NOT EXISTS` matches on the NAME alone, and V38's
     * header invites an operator to build its indexes by hand first. Two
     * hand builds this file must not accept as its own:
     *
     *  - an INVALID index, which is what a failed concurrent build leaves.
     *    Made here deterministically: a UNIQUE concurrent build over a
     *    legacy fold-equal pair fails on the pair and leaves its index
     *    behind, INVALID, under V38's name;
     *  - a VALID index over another expression, `lower(name)` without
     *    `COLLATE "C"`, which no folded lookup's predicate matches.
     *
     * Either one made V38 a silent no-op: every folded lookup filtered,
     * and nothing said so.
     */
    @Test
    fun `V38 replaces an invalid or differently built index of its name, and the lookups probe it`() {
        val fresh = PgTestSupport.freshDatabaseAt("37", productionSession = true)
        try {
            val (catalog, namespace) =
                fresh.jdbi.withHandleUnchecked { h ->
                    val c =
                        h.createQuery(
                            "INSERT INTO hog_catalog (name, data_path, last_snapshot_id) " +
                                "VALUES ('v38-hand', 's3://v38/hand', 10) RETURNING catalog_id",
                        ).mapTo(Long::class.java).one()
                    h.execute("INSERT INTO hog_namespace (catalog_id, namespace_id, name) VALUES (?, 1, 'ns')", c)
                    h.execute(
                        "INSERT INTO hog_namespace (catalog_id, namespace_id, name) " +
                            "SELECT ?, g, 'NS' || g FROM generate_series(2, 2000) g",
                        c,
                    )
                    h.execute(
                        "INSERT INTO hog_table (catalog_id, table_id, created_snapshot) " +
                            "SELECT ?, g, 1 FROM generate_series(1, 20000) g",
                        c,
                    )
                    // Tables 1 and 2 are a legacy pair, `Events` and `EVENTS`.
                    h.execute(
                        "INSERT INTO hog_table_version (catalog_id, table_id, begin_snapshot, namespace_id, name) " +
                            "SELECT ?, g, 1, 1, CASE g WHEN 1 THEN 'Events' WHEN 2 THEN 'EVENTS' ELSE 't_' || g END " +
                            "FROM generate_series(1, 20000) g",
                        c,
                    )
                    c to 1L
                }
            fresh.jdbi.useHandleUnchecked { h ->
                val failed =
                    runCatching {
                        h.execute(
                            "CREATE UNIQUE INDEX CONCURRENTLY $TABLE_INDEX ON hog_table_version " +
                                "(catalog_id, namespace_id, lower(name COLLATE \"C\")) WHERE end_snapshot IS NULL",
                        )
                    }
                check(failed.isFailure) { "the unique build over a fold-equal pair should have failed" }
                h.execute(
                    "CREATE INDEX $NAMESPACE_INDEX ON hog_namespace (catalog_id, lower(name)) WHERE NOT dropped",
                )
            }

            fun state(name: String): Pair<Boolean, String> =
                fresh.jdbi.withHandleUnchecked { h ->
                    h.createQuery(
                        "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i " +
                            "JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = :n",
                    ).bind("n", name).map { rs, _ -> rs.getBoolean(1) to rs.getString(2) }.one()
                }
            assertThat(state(TABLE_INDEX).first).describedAs("the failed build is left INVALID").isFalse()
            assertThat(state(NAMESPACE_INDEX).second).doesNotContain("COLLATE")

            Database.flywayConfig(fresh.dataSource).target(MigrationVersion.fromVersion("38")).load().migrate()
            fresh.jdbi.useHandleUnchecked { h ->
                for (t in listOf("hog_namespace", "hog_table", "hog_table_version")) h.execute("VACUUM (ANALYZE) $t")
            }

            for (name in listOf(TABLE_INDEX, NAMESPACE_INDEX)) {
                val (valid, def) = state(name)
                assertThat(valid).describedAs("%s valid after V38", name).isTrue()
                assertThat(def).describedAs(name).contains("lower((name COLLATE \"C\"))").doesNotContain("UNIQUE")
            }

            fun plan(
                sql: String,
                binds: Map<String, Any>,
            ): String =
                fresh.jdbi.withHandleUnchecked { h ->
                    h.begin()
                    try {
                        h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                        val q = h.createQuery("EXPLAIN (COSTS false) $sql")
                        binds.forEach { (k, v) -> q.bind(k, v) }
                        q.mapTo(String::class.java).list().joinToString("\n")
                    } finally {
                        h.rollback()
                    }
                }
            val tablePlan =
                plan(
                    TableRepo.FIND_LIVE_SQL,
                    mapOf("catalogId" to catalog, "namespaceId" to namespace, "name" to "T_1500"),
                )
            assertThat(tablePlan).contains("Index Scan using $TABLE_INDEX")
            val namespacePlan = plan(NamespaceRepo.FIND_LIVE_SQL, mapOf("catalogId" to catalog, "name" to "ns1500"))
            // A plain or a bitmap scan of it: either is the index probed.
            assertThat(namespacePlan).containsPattern("(Index Scan using|Bitmap Index Scan on) $NAMESPACE_INDEX")
        } finally {
            fresh.close()
        }
    }
}
