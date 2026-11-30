package com.posthog.hoglake.commit

import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID

/**
 * The commit read's FOLDED name resolution (`resolved` in
 * [CommitTail.READ_SQL], V38's two indexes) on a production-shaped catalog,
 * with the values (the custom plan) and after pgjdbc's switch to a GENERIC
 * plan, each run with EXPLAIN ANALYZE so what it READ is measured, not only
 * the shape it chose.
 *
 * The read runs under the per-catalog commit lock on every commit, so the
 * bound that matters is per PROBE: each requested namespace is one descent
 * of `hog_namespace_live_name_folded` and each of its candidates one
 * descent of `hog_table_version_live_name_folded`, with nothing thrown away
 * by a filter and the buffers of an index probe, whatever the catalog
 * holds. A folded predicate without the `COLLATE "C"` the indexes carry
 * matches neither, and the resolution becomes a scan of every live table
 * version in the namespace — the shape this test exists to refuse.
 *
 * THE FIXTURE ([VERSION_ROWS] rows of `hog_table_version`): one namespace,
 * `Ingest`, of [LIVE] live tables, every [MIXED_EVERY]th spelled in mixed
 * case, each with an ended version of the same name behind its live one
 * (a comment change or a rename, what DDL churn leaves until expiry), and
 * [DROPPED] dropped tables whose version rows are ended at the drop; the
 * scale of the design's 54,000-table namespace and of gigahog-prod-us's
 * events catalog, rounded up. Around it [TEAMS] namespaces of one table
 * each, every tenth spelled `Team_N` (the shape of an org catalog), and
 * [DROPPED_NAMESPACES] dropped namespaces. One legacy fold-equal pair,
 * `Pair` and `pair`, which the exact-first ordering has to resolve.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CommitNameResolutionPlanIntegrationTest {
    private companion object {
        const val LIVE = 60_000
        const val DROPPED = 10_000
        const val TEAMS = 2_000
        const val DROPPED_NAMESPACES = 1_000
        const val MIXED_EVERY = 7

        /** Two per live table in `Ingest`, one per dropped one, one per team, the pair. */
        const val VERSION_ROWS = 2 * LIVE + DROPPED + TEAMS + 2

        const val INGEST = 1L

        /**
         * A descent of a btree of this size and the heap page it leads to:
         * root, an inner level, the leaf, one heap page, and one more for a
         * candidate on another leaf or page. Measured at 3 for each probe of
         * the folded indexes (see the KDoc of the test); the bound leaves a
         * level of slack, and a scan of the namespace's 130,000 version rows
         * reads over a thousand.
         */
        const val BUFFERS_PER_PROBE = 5
    }

    private val db = PgTestSupport.freshDatabase()
    private var catalogId = 0L

    @AfterAll
    fun tearDown() = db.close()

    @BeforeAll
    fun seed() {
        db.jdbi.useHandleUnchecked { h ->
            catalogId =
                h.createQuery(
                    "INSERT INTO hog_catalog (name, data_path) VALUES ('names', 's3://bucket/names') " +
                        "RETURNING catalog_id",
                ).mapTo(Long::class.java).one()
            h.execute(
                "INSERT INTO hog_snapshot (catalog_id, snapshot_id, schema_version) " +
                    "SELECT ?, g, 0 FROM generate_series(1, 3) g",
                catalogId,
            )
            h.execute(
                "INSERT INTO hog_namespace (catalog_id, namespace_id, name) VALUES (?, ?, 'Ingest')",
                catalogId,
                INGEST,
            )
            h.createUpdate(
                """
                INSERT INTO hog_namespace (catalog_id, namespace_id, name, dropped)
                SELECT :c, 1 + g, CASE WHEN g % 10 = 0 THEN 'Team_' ELSE 'team_' END || g, false
                  FROM generate_series(1, :teams) g
                UNION ALL
                SELECT :c, 1 + :teams + g, 'team_' || g, true FROM generate_series(1, :dropped) g
                """,
            ).bind("c", catalogId).bind("teams", TEAMS).bind("dropped", DROPPED_NAMESPACES).execute()
            // Ingest's live tables, then its dropped ones, then one table per
            // team namespace, then the legacy pair.
            h.createUpdate(
                """
                INSERT INTO hog_table (catalog_id, table_id, created_snapshot, dropped_snapshot)
                SELECT :c, g, 0, CASE WHEN g > :live AND g <= :live + :dropped THEN 2 END
                  FROM generate_series(1, :live + :dropped + :teams + 2) g
                """,
            ).bind("c", catalogId).bind("live", LIVE).bind("dropped", DROPPED).bind("teams", TEAMS).execute()
            h.createUpdate(
                """
                INSERT INTO hog_table_version (catalog_id, table_id, begin_snapshot, end_snapshot, namespace_id, name)
                SELECT :c, g, b, CASE WHEN b = 0 THEN 1 END, :ns,
                       CASE WHEN g % :mixed = 0 THEN 'Events_' ELSE 't_' END || g
                  FROM generate_series(1, :live) g, (VALUES (0), (1)) v(b)
                UNION ALL
                SELECT :c, g, 0, 2, :ns, 'gone_' || g FROM generate_series(:live + 1, :live + :dropped) g
                UNION ALL
                SELECT :c, :live + :dropped + g, 0, NULL, 1 + g, 'T' FROM generate_series(1, :teams) g
                UNION ALL
                SELECT :c, :live + :dropped + :teams + 1, 0, NULL, :ns, 'Pair'
                UNION ALL
                SELECT :c, :live + :dropped + :teams + 2, 0, NULL, :ns, 'pair'
                """,
            ).bind("c", catalogId).bind("ns", INGEST).bind("live", LIVE).bind("dropped", DROPPED)
                .bind("teams", TEAMS).bind("mixed", MIXED_EVERY).execute()
            h.execute(
                "UPDATE hog_catalog SET last_snapshot_id = 3, next_namespace_id = ?, next_table_id = ? " +
                    "WHERE catalog_id = ?",
                2L + TEAMS + DROPPED_NAMESPACES,
                1L + LIVE + DROPPED + TEAMS + 2,
                catalogId,
            )
            for (relation in listOf("hog_namespace", "hog_table", "hog_table_version", "hog_catalog")) {
                h.execute("VACUUM (ANALYZE) $relation")
            }
            val rows =
                h.createQuery("SELECT count(*) FROM hog_table_version WHERE catalog_id = ?").bind(0, catalogId)
                    .mapTo(Long::class.java).one()
            check(rows == VERSION_ROWS.toLong()) { "seeded $rows version rows" }
        }
    }

    /**
     * Four requested tables in one read, each a different way to resolve:
     * both names by fold alone, both exact, a namespace by fold alone, and
     * the exact member of a legacy pair.
     */
    private val probes =
        listOf(
            "ingest" to "events_${MIXED_EVERY * 1000}",
            "Ingest" to "t_8",
            "team_10" to "t",
            "Ingest" to "pair",
        )

    private fun inputs() =
        CommitTail.ReadInputs(
            catalogId = catalogId,
            idempotencyKey = UUID.randomUUID(),
            tables = probes.map { (ns, t) -> CommitTail.TableKey(ns, t, appending = false, unchanged = false) },
            readSnapshot = 3,
            paths = emptyList(),
            targetIds = emptyList(),
        )

    /** Serial, inside a rolled-back transaction: a Gather splits a scan's counts across workers. */
    private fun <T> serial(body: (Handle) -> T): T =
        db.jdbi.withHandleUnchecked { h ->
            h.begin()
            try {
                h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                body(h)
            } finally {
                h.rollback()
            }
        }

    private val explain = "EXPLAIN (ANALYZE, BUFFERS, COSTS false, SUMMARY false) "

    /** The custom plan: the production binder, the values in hand. */
    private fun custom(): String =
        serial { h ->
            CommitTail.bindRead(h.createQuery(explain + CommitTail.READ_SQL), inputs())
                .mapTo(String::class.java).list().joinToString("\n")
        }

    /**
     * The GENERIC plan, run: the production text PREPAREd with its named
     * parameters as `$n` under `force_generic_plan`, the plan pgjdbc's
     * server-side prepare gets from its fifth execution on, then EXECUTEd
     * under EXPLAIN ANALYZE with [inputs] as literals.
     */
    private fun generic(): String =
        serial { h ->
            h.execute("SET LOCAL plan_cache_mode = force_generic_plan")
            val names = LinkedHashMap<String, Int>()
            val sql =
                Regex("""(?<![:\w]):([A-Za-z_][A-Za-z0-9_]*)""").replace(CommitTail.READ_SQL) { m ->
                    "$" + names.getOrPut(m.groupValues[1]) { names.size + 1 }
                }
            h.execute("PREPARE commit_read AS $sql")
            try {
                val args = names.keys.joinToString(", ") { literal(it, inputs()) }
                h.createQuery(
                    "${explain}EXECUTE commit_read($args)",
                ).mapTo(String::class.java).list().joinToString("\n")
            } finally {
                h.execute("DEALLOCATE commit_read")
            }
        }

    /** [CommitTail.bindRead]'s value for [name], as a SQL literal. The fixture's strings need no escaping. */
    private fun literal(
        name: String,
        inputs: CommitTail.ReadInputs,
    ): String {
        fun texts(values: List<String>) = "'{${values.joinToString(",") { "\"$it\"" }}}'"

        fun plain(values: List<Any>) = "'{${values.joinToString(",")}}'"
        return when (name) {
            "catalogId", "catalog" -> "${inputs.catalogId}"
            "idempotencyKey" -> "'${inputs.idempotencyKey}'"
            "namespaces" -> texts(inputs.tables.map { it.namespace })
            "names" -> texts(inputs.tables.map { it.table })
            "appending" -> plain(inputs.tables.map { it.appending })
            "unchanged" -> plain(inputs.tables.map { it.unchanged })
            "readSnapshot" -> "${inputs.readSnapshot}"
            "paths" -> texts(inputs.paths)
            "targetIds" -> plain(inputs.targetIds)
            "containmentNames" -> texts(inputs.containmentNames)
            "hiveFields" -> texts(inputs.hiveFields)
            "hiveValues" -> plain(inputs.hiveValues)
            else -> error("READ_SQL binds :$name, which this test does not know")
        }
    }

    /** One scan node of a plan, with what its own detail lines say. */
    private data class Scan(
        val line: String,
        val loops: Long,
        val searches: Long?,
        val removedByFilter: Long,
        val buffers: Long,
        val time: String,
    )

    /** The scan nodes of [plan] on [index], each with its own detail lines (up to its first child). */
    private fun scans(
        plan: String,
        index: String,
    ): List<Scan> {
        val lines = plan.lines()

        fun indent(l: String) = l.length - l.trimStart().length
        return lines.withIndex().filter { (_, l) -> l.contains("using $index on") }.map { (i, line) ->
            val detail = lines.drop(i + 1).takeWhile { indent(it) > indent(line) && !it.contains("->") }

            fun number(pattern: String) =
                detail.firstNotNullOfOrNull { Regex(pattern).find(it)?.groupValues?.get(1)?.toLong() }
            val buffers = detail.firstOrNull { it.trim().startsWith("Buffers:") }
            Scan(
                line = line.trim(),
                loops = Regex("""loops=(\d+)""").find(line)!!.groupValues[1].toLong(),
                searches = number("""Index Searches: (\d+)"""),
                removedByFilter = number("""Rows Removed by Filter: (\d+)""") ?: 0,
                buffers =
                    listOf("hit", "read").sumOf { kind ->
                        buffers?.let { Regex("""\b$kind=(\d+)""").find(it)?.groupValues?.get(1)?.toLong() } ?: 0L
                    },
                time = Regex("""actual time=([\d.]+\.\.[\d.]+)""").find(line)?.groupValues?.get(1) ?: "?",
            )
        }
    }

    @Test
    fun `each requested name is one search of its folded index, custom and generic`() {
        // The candidates each probe has to find: one namespace for each of
        // the four requests, and one table under each, except the pair.
        for ((shape, plan) in listOf("custom" to custom(), "generic" to generic())) {
            assertThat(plan).describedAs("the %s read scans a name table:%n%s", shape, plan)
                .doesNotContain("Seq Scan on hog_namespace ").doesNotContain("Seq Scan on hog_table_version ")
            for ((index, probes) in listOf(
                "hog_namespace_live_name_folded" to probes.size.toLong(),
                // One per namespace candidate: each request has exactly one here.
                "hog_table_version_live_name_folded" to probes.size.toLong(),
            )) {
                val scan = scans(plan, index).singleOrNull()
                assertThat(scan).describedAs("the %s read probes %s once per request:%n%s", shape, index, plan)
                    .isNotNull
                scan!!
                println(
                    "$shape $index: loops=${scan.loops} searches=${scan.searches} buffers=${scan.buffers} " +
                        "time=${scan.time} ms",
                )
                assertThat(scan.loops).describedAs("%s %s loops:%n%s", shape, index, plan).isEqualTo(probes)
                // `Index Searches` is the node's total over its loops on PG18:
                // one descent per probe, never a walk of a range.
                assertThat(scan.searches).describedAs("%s %s searches:%n%s", shape, index, plan).isEqualTo(probes)
                assertThat(scan.removedByFilter).describedAs("%s %s filtered:%n%s", shape, index, plan).isZero()
                assertThat(scan.buffers).describedAs("%s %s buffers:%n%s", shape, index, plan)
                    .isLessThanOrEqualTo(BUFFERS_PER_PROBE * probes)
            }
        }
    }

    @Test
    fun `the read resolves every probe to the right table`() {
        val read = serial { h -> CommitTail.read(h, inputs()) }
        val stored =
            read.tables.mapValues { (_, rows) -> rows.map { "${it.namespace}.${it.name}" }.toSet() }
        assertThat(stored).isEqualTo(
            mapOf(
                1 to setOf("Ingest.Events_${MIXED_EVERY * 1000}"),
                2 to setOf("Ingest.t_8"),
                3 to setOf("Team_10.T"),
                // Both members of the pair: CommitService picks the exact one.
                4 to setOf("Ingest.pair", "Ingest.Pair"),
            ),
        )
        assertThat(read.namespaces.mapValues { (_, c) -> c.map { it.name } })
            .isEqualTo(
                mapOf(1 to listOf("Ingest"), 2 to listOf("Ingest"), 3 to listOf("Team_10"), 4 to listOf("Ingest")),
            )
    }
}
