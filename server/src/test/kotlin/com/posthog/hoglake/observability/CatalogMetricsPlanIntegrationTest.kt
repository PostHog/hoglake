package com.posthog.hoglake.observability

import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.testing.ExplainPlan
import com.posthog.hoglake.testing.PgTestSupport
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.jdbi.v3.core.statement.Query
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * Plans of the four extended catalog-metrics statements on a
 * PRODUCTION-SHAPED fixture (AGENTS.md, scale doctrine), each against the
 * worst case it has to survive:
 *
 *  - catalog `prod` (one dominant catalog, as gigahog-prod-us is):
 *    [LIVE_TABLES] live tables, [DROPPED_TABLES] dropped ones of which
 *    [PENDING_DROPS] still hold a live file; [DATA_FILES] live data files
 *    plus one per pending drop; [DELETE_FILES] DV rows of which
 *    [LIVE_DVS] are live; [SNAPSHOTS] snapshots; a published summary
 *    generation in which ONE table has [BUCKETS] buckets, with an
 *    in-flight generation of the same size beside it; [LEDGER_ROWS]
 *    ledger rows on ONE task (`expiry`) and a few hundred on the others;
 *  - `small`: a published generation, a handful of tables and
 *    [SMALL_LEDGER_ROWS] ledger rows OLDER than all of `prod`'s. So few
 *    that ANALYZE sees one distinct `catalog_id` in the ledger, which is
 *    what makes the planner walk the one-step window by task and filter
 *    on catalog (the review reproduced it on PG 16 and 18; with 100 rows
 *    per small catalog n_distinct was 3 and the hazard hid);
 *  - `unsampled`: tables and files, no published generation;
 *  - `empty`: nothing.
 *
 * `prod`'s manifest also carries the four rare states SAMPLE_SQL
 * counts — [PENDING_FILES] pending, [FAILED_FILES] failed,
 * [MISSING_ID_FILES] without field ids, [QUARANTINED_FILES] quarantined by
 * the object-prefix check, a few of each on a dropped table — and its published generation has stamped live totals (V27)
 * at snapshot 5 with [LATE_DROPS] tables dropped AFTER it that still
 * hold buckets, the shape the sampler's dropped-table subtraction reads.
 *
 * Every statement runs serially (`max_parallel_workers_per_gather = 0`)
 * with its production parameters. Assertions are on the SHAPE that
 * bounds the work (which index, which columns are in the Index Cond,
 * how many probes, no rows removed by a filter) and on execution
 * buffers taken from the plan's nodes, never the Planning block. The
 * measured figures are printed and recorded in each statement's KDoc.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CatalogMetricsPlanIntegrationTest {
    private companion object {
        const val LIVE_TABLES = 40

        /** Past the probe cap, so `probes <= cap` separates capped from uncapped. */
        const val DROPPED_TABLES = CatalogMetrics.DROPPED_TABLE_PROBE_CAP + 1_000
        const val PENDING_DROPS = 50
        const val DATA_FILES = 200_000
        const val DELETE_FILES = 100_000
        const val LIVE_DVS = 5_000
        const val SNAPSHOTS = 50_000
        const val BUCKETS = 50_000
        const val LEDGER_ROWS = 500_000
        const val OTHER_TASK_ROWS = 300
        const val SMALL_LEDGER_ROWS = 3
        const val PENDING_FILES = 500
        const val FAILED_FILES = 200
        const val MISSING_ID_FILES = 200
        const val QUARANTINED_FILES = 100
        const val LATE_DROPS = 10

        /** The pending-head fixture ([headDb]): live pending files on `backlog`, all behind the head. */
        const val BACKLOG = 200_000

        /** Pending files of a DROPPED table at the head of `backlog`'s pending index. */
        const val DROPPED_AHEAD = 2_000

        /** Provided files of `backlog`, between the head and the backlog in id order. */
        const val HEAD_PROVIDED = 100_000

        /** The data_file_id of `backlog`'s first live pending file: past the ended row, the drop, the provided. */
        const val BACKLOG_HEAD = DROPPED_AHEAD + 2 + HEAD_PROVIDED

        /** `backlog`'s extra tables: dropped-dominated, as hog_table converges to. */
        const val HEAD_LIVE_TABLES = 38
        const val HEAD_DROPPED_TABLES = 5_000
    }

    private val db = PgTestSupport.freshDatabase()

    /**
     * hoglake_stats_pending_head_file_id on its OWN database, so its
     * [BACKLOG] does not move the counts and buffer bounds [db] pins:
     * `backlog`'s pending index holds, in id order, one ended pending row
     * (id 1), [DROPPED_AHEAD] pending rows of a dropped table, then (past
     * [HEAD_PROVIDED] provided rows) the live backlog from [BACKLOG_HEAD];
     * `drained` has nothing pending.
     */
    private val headDb by lazy { PgTestSupport.freshDatabase().also { seedPendingHead(it) } }
    private var headDbOpen = false

    @AfterAll
    fun tearDown() {
        db.close()
        if (headDbOpen) headDb.close()
    }

    @BeforeAll
    fun seed() {
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "INSERT INTO hog_catalog (name, data_path, last_snapshot_id, earliest_snapshot_id) VALUES " +
                    "('prod', 's3://prod', $SNAPSHOTS, 1), ('small', 's3://small', 10, 1), " +
                    "('unsampled', 's3://unsampled', 10, 1), ('empty', 's3://empty', 0, 0)",
            )
            // catalog ids 1..4 in that order.
            h.execute(
                "INSERT INTO hog_snapshot (catalog_id, snapshot_id, schema_version, snapshot_time) " +
                    "SELECT 1, g, 0, now() - make_interval(secs => $SNAPSHOTS - g) " +
                    "FROM generate_series(1, $SNAPSHOTS) g",
            )
            h.execute(
                "INSERT INTO hog_snapshot (catalog_id, snapshot_id, schema_version) " +
                    "SELECT c, g, 0 FROM generate_series(2, 3) c, generate_series(1, 10) g",
            )
            h.execute(
                "INSERT INTO hog_namespace (catalog_id, namespace_id, name) " +
                    "SELECT c, 1, 'ns' FROM generate_series(1, 3) c",
            )
            val tables = LIVE_TABLES + DROPPED_TABLES
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot, dropped_snapshot) " +
                    "SELECT 1, g, 1, CASE WHEN g > $LIVE_TABLES THEN 2 END FROM generate_series(1, $tables) g",
            )
            h.execute(
                "INSERT INTO hog_table_version " +
                    "(catalog_id, table_id, begin_snapshot, end_snapshot, namespace_id, name) " +
                    "SELECT 1, g, 1, CASE WHEN g > $LIVE_TABLES THEN 2 END, 1, 't' || g " +
                    "FROM generate_series(1, $tables) g",
            )
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot) " +
                    "SELECT c, g, 1 FROM generate_series(2, 3) c, generate_series(1, 5) g",
            )
            h.execute(
                "INSERT INTO hog_table_version (catalog_id, table_id, begin_snapshot, namespace_id, name) " +
                    "SELECT c, g, 1, 1, 't' || g FROM generate_series(2, 3) c, generate_series(1, 5) g",
            )
            // Live files: 80% on table 1 (the events table), the rest
            // spread over the other live tables; then one live file on
            // each of the OLDEST pending drops (low table ids, so the
            // newest-first probe has to walk the drained ones above them).
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                                           path, record_count, file_size_bytes, row_id_start)
                SELECT 1, g, CASE WHEN g <= ${DATA_FILES * 4 / 5} THEN 1 ELSE 2 + (g % ${LIVE_TABLES - 1}) END,
                       1, 's3://prod/f' || g, 1000, 40000, g
                  FROM generate_series(1, $DATA_FILES) g
                """,
            )
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot,
                                           path, record_count, file_size_bytes, row_id_start)
                SELECT 1, $DATA_FILES + g, $LIVE_TABLES + g, 1, 's3://prod/d' || g, 10, 100, 0
                  FROM generate_series(1, $PENDING_DROPS) g
                """,
            )
            h.execute(
                "INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, path, " +
                    "record_count, file_size_bytes, row_id_start) " +
                    "SELECT c, g, 1, 1, 's3://u/' || g, 1, 1, g " +
                    "FROM generate_series(2, 3) c, generate_series(1, 100) g",
            )
            // DVs: the live ones scattered, the rest ended (superseded).
            h.execute(
                """
                INSERT INTO hog_delete_file (catalog_id, delete_file_id, table_id, data_file_id, begin_snapshot,
                                             end_snapshot, path, delete_count, file_size_bytes)
                SELECT 1, g, 1, g, 1,
                       CASE WHEN g % ${DELETE_FILES / LIVE_DVS} = 0 THEN NULL ELSE 3 END,
                       's3://prod/dv' || g, 1, 100
                  FROM generate_series(1, $DELETE_FILES) g
                """,
            )
            // The rare states, on live tables and (a few) on the oldest
            // pending drops, which the counts must exclude.
            h.execute(
                "UPDATE hog_data_file SET stats_state = 'pending' WHERE catalog_id = 1 " +
                    "AND (data_file_id % ${DATA_FILES / PENDING_FILES} = 0 OR data_file_id > $DATA_FILES)",
            )
            h.execute(
                "UPDATE hog_data_file SET stats_state = 'failed' WHERE catalog_id = 1 " +
                    "AND data_file_id % ${DATA_FILES / FAILED_FILES} = 1",
            )
            h.execute(
                "UPDATE hog_data_file SET missing_field_ids = true WHERE catalog_id = 1 " +
                    "AND data_file_id % ${DATA_FILES / MISSING_ID_FILES} = 2",
            )
            // Quarantined files on live tables, and on the pending drops
            // (which the count must exclude).
            h.execute(
                "UPDATE hog_data_file SET prefix_quarantined = true WHERE catalog_id = 1 " +
                    "AND (data_file_id % ${DATA_FILES / QUARANTINED_FILES} = 3 OR data_file_id > $DATA_FILES)",
            )
            // Summary: `prod` and `small` published generation 1 with
            // generation 2 in flight; `unsampled` has a row that never
            // published.
            h.execute(
                "INSERT INTO hog_maintenance_summary (catalog_id, generation, published_generation, " +
                    "measures_generation, sampled_at, sample) " +
                    "SELECT c, 2, 1, 1, now(), '{\"snapshotId\": 5}' FROM generate_series(1, 2) c",
            )
            h.execute("INSERT INTO hog_maintenance_summary (catalog_id) VALUES (3)")
            // $LATE_DROPS of prod's dropped tables were dropped AFTER the
            // generation's snapshot and keep a bucket each in it.
            h.execute(
                "UPDATE hog_table SET dropped_snapshot = 6 WHERE catalog_id = 1 " +
                    "AND table_id BETWEEN ${LIVE_TABLES + 1} AND ${LIVE_TABLES + LATE_DROPS}",
            )
            h.execute(
                "INSERT INTO hog_maintenance_summary_tier (catalog_id, generation, bucket_key, table_id, quota, " +
                    "remaining, pending, file_count, total_bytes, record_count) " +
                    "SELECT 1, 1, 'late-' || g, $LIVE_TABLES + g, 1, 1, 0, 1, 100, 10 " +
                    "FROM generate_series(1, $LATE_DROPS) g",
            )
            h.execute(
                """
                INSERT INTO hog_maintenance_summary_tier (catalog_id, generation, bucket_key, table_id,
                    partition_values, quota, remaining, pending, file_count, small_count, total_bytes,
                    small_bytes, dv_count, record_count)
                SELECT 1, gen, gen || '-' || g, CASE WHEN g <= $BUCKETS THEN 1 ELSE 2 + (g % ${LIVE_TABLES - 1}) END,
                       ARRAY[g::text], 1, 1, 0, 3, 3, 120000, 120000, 0, 3000
                  FROM generate_series(1, $BUCKETS + 1000) g, generate_series(1, 2) gen
                """,
            )
            h.execute(
                "INSERT INTO hog_maintenance_summary_tier (catalog_id, generation, bucket_key, table_id, quota, " +
                    "remaining, pending, file_count) SELECT 2, gen, gen || '-' || g, g, 1, 1, 0, 2 " +
                    "FROM generate_series(1, 5) g, generate_series(1, 2) gen",
            )
            // The stamped totals (V27): what the publish statement writes,
            // from the published generation's buckets.
            h.execute(
                """
                UPDATE hog_maintenance_summary ms
                   SET live_files = tot.files, live_bytes = tot.bytes, live_rows = tot.rows,
                       live_generation = 1, live_as_of = now() - interval '20 minutes', published_snapshot = 5
                  FROM (SELECT catalog_id, SUM(file_count) AS files, SUM(total_bytes) AS bytes,
                               SUM(record_count) AS rows
                          FROM hog_maintenance_summary_tier WHERE generation = 1 GROUP BY catalog_id) tot
                 WHERE tot.catalog_id = ms.catalog_id
                """,
            )
            // Ledger: `small`'s $SMALL_LEDGER_ROWS rows first (older run
            // ids; `unsampled` and `empty` have none), then
            // ONE task with $LEDGER_ROWS rows on `prod` (never failed, so
            // "the newest failed" would walk all of it) and a few hundred
            // on its other tasks. Newest-first by run_id, `prod`'s rows
            // therefore sit in front of every other catalog's in
            // `hog_maintenance_run_task_history (task, run_id DESC)` —
            // the order that index must be walked through, filtering
            // `catalog_id`, to reach them.
            h.execute(
                """
                INSERT INTO hog_maintenance_run (catalog_id, task, run_trigger, started_at, finished_at, status)
                SELECT 2, 'expiry', 'loop', now() - interval '30 days', now() - interval '30 days', 'ok'
                  FROM generate_series(1, $SMALL_LEDGER_ROWS) g
                """,
            )
            h.execute(
                """
                INSERT INTO hog_maintenance_run (catalog_id, task, run_trigger, started_at, finished_at, status)
                SELECT 1, 'expiry', 'loop', now() - make_interval(secs => g * 15),
                       now() - make_interval(secs => g * 15) + interval '1 second', 'ok'
                  FROM generate_series(1, $LEDGER_ROWS) g
                """,
            )
            h.execute(
                """
                INSERT INTO hog_maintenance_run (catalog_id, task, run_trigger, started_at, finished_at, status)
                SELECT 1, t, 'loop', now() - make_interval(secs => g * 60),
                       now() - make_interval(secs => g * 60) + interval '1 second', 'ok'
                  FROM unnest(ARRAY['hydrator', 'cleanup', 'compaction', 'retirement']) t,
                       generate_series(1, $OTHER_TASK_ROWS) g
                """,
            )
            // PIN the ledger's `catalog_id` n_distinct at 1 rather than
            // leave it to ANALYZE's sample: 30,000 rows out of ~501,000
            // include one of `small`'s $SMALL_LEDGER_ROWS roughly one run
            // in three, which makes n_distinct 2, rates `catalog_id` as
            // selective and plans the one-step form through
            // hog_maintenance_run_recent — and the BEFORE half below then
            // fails to show the hazard it exists to show. The pinned value
            // is the production shape the KDoc above describes, now
            // guaranteed rather than probable.
            h.execute("ALTER TABLE hog_maintenance_run ALTER COLUMN catalog_id SET (n_distinct = 1)")
            h.execute("VACUUM ANALYZE")
        }
    }

    private fun explain(
        sql: String,
        bind: (Query) -> Query = { it },
    ): String =
        db.jdbi.inTransactionUnchecked { h ->
            h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
            bind(h.createQuery("EXPLAIN (ANALYZE, BUFFERS, TIMING false, COSTS false, SUMMARY false) $sql"))
                .mapTo(String::class.java)
                .list()
                .joinToString("\n")
        }

    /** Execution part of the plan only: the `Planning:` block carries its own Buffers line. */
    private fun execution(plan: String) =
        plan.lines().takeWhile { !it.trim().startsWith("Planning:") }.joinToString("\n")

    /**
     * SHARED buffers (hit + read) of the root node — the whole
     * execution. Parsed here rather than through `ExplainPlan.nodes`,
     * whose `\bread=` also matches a `temp read=` on a line with no
     * shared read, which a spilling sort produces.
     */
    private fun executionBuffers(plan: String): Long {
        val line = execution(plan).lines().first { it.trim().startsWith("Buffers:") }
        val shared = Regex("""shared hit=(\d+)(?: read=(\d+))?""").find(line) ?: return 0
        return shared.groupValues[1].toLong() + (shared.groupValues[2].ifEmpty { "0" }).toLong()
    }

    /** The detail lines (Index Cond, Filter, ...) of the first node whose line matches [node]. */
    private fun detail(
        plan: String,
        node: Regex,
    ): List<String> {
        val lines = plan.lines()
        val i = lines.indexOfFirst { node.containsMatchIn(it) }
        check(i >= 0) { "no node matching $node in:\n$plan" }

        fun indent(l: String) = l.length - l.trimStart().length
        return lines.drop(i + 1).takeWhile { indent(it) > indent(lines[i]) && !it.contains("->") }
    }

    private fun relpages(relation: String): Long =
        db.jdbi.inTransactionUnchecked { h ->
            h.createQuery("SELECT relpages FROM pg_class WHERE relname = :r").bind("r", relation)
                .mapTo(Long::class.java).one()
        }

    /**
     * The statement MAINTENANCE_RUNS_SQL replaced: the window as one
     * ordered LIMIT over the table. Kept here as the BEFORE half of a
     * measurement, not in production code.
     */
    private val oneStepMaintenanceSql =
        """
        SELECT c.name AS catalog, tasks.task, w.ok_at, w.failed_at, w.last_duration
          FROM hog_catalog c
          CROSS JOIN unnest(:tasks::text[]) AS tasks(task)
          CROSS JOIN LATERAL (
              SELECT extract(epoch FROM max(r.finished_at) FILTER (WHERE r.status = 'ok')) AS ok_at,
                     extract(epoch FROM max(r.finished_at) FILTER (WHERE r.status = 'failed')) AS failed_at,
                     (array_agg(extract(epoch FROM (r.finished_at - r.started_at))
                                ORDER BY r.run_id DESC))[1] AS last_duration
                FROM (SELECT r.run_id, r.status, r.started_at, r.finished_at
                        FROM hog_maintenance_run r
                       WHERE r.catalog_id = c.catalog_id AND r.task = tasks.task
                       ORDER BY r.run_id DESC
                       LIMIT :lookback) r
          ) w
         WHERE w.last_duration IS NOT NULL
        """

    @Test
    fun `MAINTENANCE_RUNS_SQL reads the window index-only on both columns, whatever the skew`() {
        val plan =
            explain(CatalogMetrics.MAINTENANCE_RUNS_SQL) {
                it.bindArray("tasks", String::class.java, MaintenanceTask.entries.map { t -> t.wire })
                    .bind("lookback", CatalogMetrics.MAINTENANCE_RUN_LOOKBACK)
            }
        val buffers = executionBuffers(plan)
        println(
            "[metrics-plan] MAINTENANCE_RUNS_SQL: $LEDGER_ROWS-row task, ${execution(
                plan,
            ).length} chars, $buffers buffers\n$plan",
        )

        // The window: an index-only read of hog_maintenance_run_recent
        // with BOTH catalog_id and task in the Index Cond. The shape this
        // replaced used hog_maintenance_run_task_history and FILTERED on
        // catalog_id, removing the dominant catalog's rows on every loop.
        val window = detail(plan, Regex("""Index Only Scan using hog_maintenance_run_recent"""))
        val cond = window.first { it.trim().startsWith("Index Cond:") }
        assertThat(cond).describedAs(plan).contains("catalog_id").contains("task")
        assertThat(plan).describedAs(plan).doesNotContain("hog_maintenance_run_task_history")
        assertThat(execution(plan)).describedAs(plan).doesNotContain("Seq Scan on hog_maintenance_run")
        // No ledger scan throws rows away. (The Aggregate above them may:
        // its `last_duration IS NOT NULL` drops the empty pairs.)
        val ledgerScans = Regex("""Scan.* on hog_maintenance_run\b""")
        for (scan in execution(plan).lines().filter { ledgerScans.containsMatchIn(it) }) {
            assertThat(detail(plan, Regex(Regex.escape(scan.trim()))).none { it.contains("Rows Removed by Filter") })
                .describedAs("%s filters rows:%n%s", scan.trim(), plan)
                .isTrue()
        }

        // THE BEFORE HALF, on the same rows: the one-step window (an
        // ordered LIMIT over the table itself). On this fixture it walks
        // hog_maintenance_run_task_history (task, run_id DESC) and FILTERS
        // catalog_id — the hazard the two-step form exists to remove.
        // Asserted, so the fixture provably exhibits it; a fixture on
        // which the old form plans well proves nothing about the new one.
        val before =
            explain(oneStepMaintenanceSql) {
                it.bindArray("tasks", String::class.java, MaintenanceTask.entries.map { t -> t.wire })
                    .bind("lookback", CatalogMetrics.MAINTENANCE_RUN_LOOKBACK)
            }
        val beforeBuffers = executionBuffers(before)
        println("[metrics-plan] MAINTENANCE_RUNS_SQL before (one-step window): $beforeBuffers buffers\n$before")
        val beforeScan = detail(before, Regex("""Index Scan using hog_maintenance_run_task_history"""))
        assertThat(beforeScan.any { it.contains("Rows Removed by Filter") })
            .describedAs("the one-step form must show the hazard on this fixture:%n%s", before)
            .isTrue()

        // Budget DERIVED from the window: the rows the windows can hold
        // on this fixture, at 12 buffers per window row — room for PG
        // 16, where `run_id = ANY(...)` is one PK descent per id (~4 per
        // row), and well below the one-step form's filtered walk.
        val windowRows =
            minOf(LEDGER_ROWS, CatalogMetrics.MAINTENANCE_RUN_LOOKBACK) +
                4 * minOf(OTHER_TASK_ROWS, CatalogMetrics.MAINTENANCE_RUN_LOOKBACK) +
                SMALL_LEDGER_ROWS
        val budget = 12L * windowRows
        println("[metrics-plan] MAINTENANCE_RUNS_SQL budget: $windowRows window rows x 12 = $budget")
        assertThat(buffers).describedAs(plan).isLessThanOrEqualTo(budget)
        assertThat(beforeBuffers).describedAs("the budget must exclude the hazard:%n%s", before).isGreaterThan(budget)
    }

    @Test
    fun `TABLE_SQL reads only the published generation's buckets through the tier index`() {
        val plan = explain(CatalogMetrics.TABLE_SQL) { it.bind("cap", CatalogMetrics.MAX_TABLE_SERIES) }
        val buffers = executionBuffers(plan)
        val tierPages = relpages("hog_maintenance_summary_tier")
        println(
            "[metrics-plan] TABLE_SQL: $BUCKETS-bucket table, tier relation $tierPages pages, $buffers buffers\n$plan",
        )

        // The tier is read ONCE (one scan node, one loop) — the published
        // generation is half the relation here (production keeps the
        // published one plus at most one in flight), so the planner may
        // choose a sequential pass over an index; what must not happen is
        // a pass per table or per catalog. Nothing reads the manifest.
        val tierScans =
            ExplainPlan.nodes(execution(plan)).filter {
                Regex("""Scan.* on hog_maintenance_summary_tier\b""").containsMatchIn(it.line)
            }
        assertThat(tierScans).describedAs(plan).hasSize(1)
        assertThat(tierScans.single().loops).describedAs(plan).isEqualTo(1)
        assertThat(plan).describedAs(plan).doesNotContain("hog_data_file")
        // One pass over the tier plus the hog_table/version/namespace
        // reads, derived from the relations rather than written down.
        val budget = tierPages + relpages("hog_table") + relpages("hog_table_version") + 200
        assertThat(buffers).describedAs(plan).isLessThanOrEqualTo(budget)
    }

    @Test
    fun `LIFECYCLE_SQL probes at most the cap of dropped tables, one descent each`() {
        val plan = explain(CatalogMetrics.LIFECYCLE_SQL) { it.bind("probeCap", CatalogMetrics.DROPPED_TABLE_PROBE_CAP) }
        val buffers = executionBuffers(plan)
        println("[metrics-plan] LIFECYCLE_SQL: $DROPPED_TABLES dropped tables, $buffers buffers\n$plan")

        val probeLine = execution(plan).lines().first { it.contains("on hog_data_file") }
        assertThat(probeLine).describedAs(plan).contains("hog_data_file_live")
        val probes = ExplainPlan.nodes(execution(plan)).first { it.line.contains("on hog_data_file") }.loops
        // $DROPPED_TABLES drops, so exactly the cap is probed; an uncapped
        // walk would probe all of them.
        assertThat(probes).describedAs(plan).isEqualTo(CatalogMetrics.DROPPED_TABLE_PROBE_CAP.toLong())
        assertThat(execution(plan)).describedAs(plan).doesNotContain("Seq Scan on hog_data_file")
        // The age probe is one descent of the snapshot PK, not a scan of
        // the 50k retained snapshots.
        assertThat(execution(plan)).describedAs(plan).doesNotContain("Seq Scan on hog_snapshot")
        // ~2 buffers per probe (index-only, all-visible) plus the
        // dropped-table walk; 4 per probe is the ceiling.
        assertThat(buffers).describedAs(plan).isLessThanOrEqualTo(4L * CatalogMetrics.DROPPED_TABLE_PROBE_CAP + 1_000)
    }

    @Test
    fun `DELETE_FILES_SQL reads live DVs only, never the manifest`() {
        val plan = explain(CatalogMetrics.DELETE_FILES_SQL)
        val buffers = executionBuffers(plan)
        val dvPages = relpages("hog_delete_file")
        println(
            "[metrics-plan] DELETE_FILES_SQL: $DELETE_FILES DVs ($LIVE_DVS live), " +
                "relation $dvPages pages, $buffers buffers\n$plan",
        )
        assertThat(plan).describedAs(plan).doesNotContain("hog_data_file")
        // Never more than one pass over the DV relation.
        assertThat(buffers).describedAs(plan).isLessThanOrEqualTo(dvPages + 1_000)
    }

    /**
     * #269: the sample used to be one full pass over hog_data_file per
     * tick. Now every read of the manifest is an index descent — the
     * four partial indexes for the rare states, `hog_data_file_live`
     * scoped by catalog for a catalog with no published generation — and
     * `prod`'s $DATA_FILES-row manifest is never walked: its live totals
     * come from the published tier generation.
     */
    @Test
    fun `SAMPLE_SQL reads nothing that grows with the manifest or the generation`() {
        val plan = explain(CatalogMetrics.SAMPLE_SQL)
        val exec = execution(plan)
        println("[metrics-plan] SAMPLE_SQL: $DATA_FILES files, ${executionBuffers(plan)} buffers\n$plan")
        assertThat(exec).describedAs(plan).doesNotContain("Seq Scan on hog_data_file")
        assertThat(exec).describedAs(plan).doesNotContain("Seq Scan on hog_maintenance_summary_tier")
        assertThat(exec).describedAs(plan).doesNotContain("Seq Scan on hog_table")
        // EVERY manifest read is through one of the four attention
        // indexes (V26, V31) — not `_live`, not the primary key, nothing a
        // catalog's whole manifest sits under. A plain Index Scan names
        // its index on the scan line, a Bitmap Heap Scan on the Bitmap
        // Index Scan beneath it; both are checked.
        val manifestIndexLines =
            exec.lines().filter {
                Regex("""Index (Only )?Scan using hog_data_file|Bitmap Index Scan on hog_data_file""")
                    .containsMatchIn(it)
            }
        assertThat(manifestIndexLines).describedAs(plan).hasSizeGreaterThanOrEqualTo(4)
        for (line in manifestIndexLines) {
            assertThat(line)
                .describedAs("a manifest read outside the attention indexes:%n%s", plan)
                .containsPattern("hog_data_file_(pending|failed|missing_field_ids|prefix_quarantined)\\b")
        }
        // The quarantine count (V31) is one of them. MUTATION: drop
        // `f.prefix_quarantined` from its subselect and it reads the
        // catalog's live files through hog_data_file_live instead.
        assertThat(exec).describedAs(plan).containsPattern(
            "(Index (Only )?Scan using|Bitmap Index Scan on) hog_data_file_prefix_quarantined\\b",
        )
        // And the manifest's buffers are the rare populations' — index
        // pages plus a heap fetch for whatever the visibility map does
        // not cover — against a $DATA_FILES-row relation. MUTATION: put
        // the fallback manifest sum back for `unsampled` and this reads
        // that catalog's files; put it back for every catalog and it
        // reads prod's.
        val manifestBuffers =
            ExplainPlan.nodes(exec).filter { it.line.contains("on hog_data_file") }.sumOf { it.buffers }
        assertThat(manifestBuffers)
            .describedAs("manifest buffers must be the rare populations', not the manifest's:%n%s", plan)
            .isLessThan((PENDING_FILES + FAILED_FILES + MISSING_ID_FILES + QUARANTINED_FILES).toLong())
        // The live totals are the summary row: the tier is read ONLY for
        // the tables dropped since the generation's snapshot, through
        // the (catalog_id, generation, table_id) index, one range per
        // late drop — never the generation's $BUCKETS buckets, and never
        // the in-flight generation. MUTATION: sum the published
        // generation's tiers at read time and this reads them all.
        assertThat(exec).describedAs(plan).contains("hog_maintenance_summary_tier_table")
        val tierNodes = ExplainPlan.nodes(exec).filter { it.line.contains("on hog_maintenance_summary_tier") }
        assertThat(tierNodes.sumOf { it.buffers })
            .describedAs("the late drops' buckets, not the generation's:%n%s", plan)
            .isLessThanOrEqualTo(8L * LATE_DROPS)
        // hog_table is read by its primary key only: the catalog's range
        // for the drops and for each count's join (a Bitmap Heap Scan
        // names its index on the Bitmap Index Scan beneath it).
        assertThat(exec.lines().filter { Regex("""(using|Bitmap Index Scan on) hog_table_\w+""").containsMatchIn(it) })
            .describedAs(plan)
            .isNotEmpty()
            .allSatisfy { assertThat(it).contains("hog_table_pkey") }
    }

    @Test
    fun `SAMPLE_SQL's live totals are the stamped ones less the tables dropped since the generation`() {
        val rows =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(CatalogMetrics.SAMPLE_SQL).mapToMap().list().associateBy { it["name"] as String }
            }
        val prod = rows.getValue("prod")
        val stamped =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT live_files, live_bytes, live_rows FROM hog_maintenance_summary WHERE catalog_id = 1",
                )
                    .mapToMap().one()
            }
        // The late drops hold one file / 100 bytes / 10 rows each in the
        // published generation; the sampler takes them off the stamped
        // totals. MUTATION: drop the `dr` LATERAL and the stamped totals
        // come through whole.
        assertThat(prod["live_sampled"]).isEqualTo(true)
        assertThat(prod["live_files"]).isEqualTo((stamped["live_files"] as Long) - LATE_DROPS)
        assertThat(prod["live_bytes"]).isEqualTo((stamped["live_bytes"] as Long) - 100L * LATE_DROPS)
        assertThat(prod["live_rows"]).isEqualTo((stamped["live_rows"] as Long) - 10L * LATE_DROPS)
        // The rare counts: live tables only. MUTATION: drop any count's
        // hog_table join and its pending-drop rows come back.
        assertThat(prod["stats_pending"]).isEqualTo(PENDING_FILES.toLong())
        assertThat(prod["stats_failed"]).isEqualTo(FAILED_FILES.toLong())
        assertThat(prod["missing_field_ids"]).isEqualTo(MISSING_ID_FILES.toLong())
        assertThat(prod["prefix_quarantined"]).isEqualTo(QUARANTINED_FILES.toLong())
        // No generation: absent, with the flag saying so — and the
        // catalog's files, which exist, are not summed in its place.
        val unsampled = rows.getValue("unsampled")
        assertThat(unsampled["live_sampled"]).isEqualTo(false)
        assertThat(unsampled["live_files"]).isNull()
        assertThat(unsampled["live_rows"]).isNull()
        assertThat(unsampled["table_count"]).isEqualTo(5L)
    }

    @Test
    fun `SAMPLE_SQL's oldest snapshot is one descent, not a scan of the retained snapshots`() {
        val plan = explain(CatalogMetrics.SAMPLE_SQL)
        println("[metrics-plan] SAMPLE_SQL: $SNAPSHOTS snapshots\n$plan")
        assertThat(execution(plan)).describedAs(plan).doesNotContain("Seq Scan on hog_snapshot")
        // One PK descent per catalog: <= 4 buffers per loop.
        val snapshotNodes = ExplainPlan.nodes(execution(plan)).filter { it.line.contains("on hog_snapshot") }
        for (node in snapshotNodes) {
            assertThat(node.buffers).describedAs(plan).isLessThanOrEqualTo(4 * node.loops)
        }
    }

    private fun seedPendingHead(head: PgTestSupport.TestDb) {
        headDbOpen = true
        head.jdbi.useHandleUnchecked { h ->
            h.execute(
                "INSERT INTO hog_catalog (name, data_path, last_snapshot_id, earliest_snapshot_id) " +
                    "VALUES ('backlog', 's3://b', 2, 1), ('drained', 's3://d', 1, 1)",
            )
            // catalog ids 1..2 in that order.
            h.execute(
                "INSERT INTO hog_snapshot (catalog_id, snapshot_id, schema_version) " +
                    "VALUES (1, 1, 0), (1, 2, 0), (2, 1, 0)",
            )
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot, dropped_snapshot) " +
                    "VALUES (1, 1, 1, NULL), (1, 2, 1, 2), (2, 1, 1, NULL)",
            )
            // hog_table in the shape it converges to (rows are never
            // deleted): thousands dropped, tens live. With three rows the
            // planner materialises it; dominated by dropped tables, a plain
            // join to it was planned as a merge join over the sorted backlog.
            h.execute(
                "INSERT INTO hog_table (catalog_id, table_id, created_snapshot, dropped_snapshot) " +
                    "SELECT 1, 1000 + g, 1, CASE WHEN g <= $HEAD_LIVE_TABLES THEN NULL ELSE 2 END " +
                    "FROM generate_series(1, ${HEAD_LIVE_TABLES + HEAD_DROPPED_TABLES}) g",
            )
            h.execute(
                """
                INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, end_snapshot,
                                           path, record_count, file_size_bytes, row_id_start, stats_state)
                SELECT 1, g,
                       CASE WHEN g BETWEEN 2 AND ${DROPPED_AHEAD + 1} THEN 2 ELSE 1 END,
                       1, CASE WHEN g = 1 THEN 2 END,
                       's3://b/f' || g, 10, 100, g,
                       CASE WHEN g < ${DROPPED_AHEAD + 2} OR g >= $BACKLOG_HEAD THEN 'pending' ELSE 'provided' END
                  FROM generate_series(1, ${BACKLOG_HEAD + BACKLOG - 1}) g
                """,
            )
            h.execute(
                "INSERT INTO hog_data_file (catalog_id, data_file_id, table_id, begin_snapshot, path, " +
                    "record_count, file_size_bytes, row_id_start, stats_state) " +
                    "VALUES (2, 1, 1, 1, 's3://d/1', 1, 1, 0, 'provided')",
            )
            h.execute("VACUUM (ANALYZE) hog_data_file")
            h.execute("ANALYZE hog_table")
        }
    }

    /** EXPLAIN of the head read alone, over every catalog of [on]; [setup] runs first in the transaction. */
    private fun explainHead(
        on: PgTestSupport.TestDb,
        setup: String? = null,
    ): String =
        on.jdbi.inTransactionUnchecked { h ->
            h.execute("SET LOCAL max_parallel_workers_per_gather = 0")
            if (setup != null) h.execute(setup)
            h.createQuery(
                "EXPLAIN (ANALYZE, BUFFERS, TIMING false, COSTS false, SUMMARY false) " +
                    "SELECT c.name, ${CatalogMetrics.PENDING_HEAD_FILE_ID_SQL} AS head FROM hog_catalog c",
            ).mapTo(String::class.java).list().joinToString("\n")
        }

    /** Pending-index entries the head read walked, summed over loops. */
    private fun walked(exec: String): Double =
        exec.lines().filter { it.contains("Index Only Scan using hog_data_file_pending") }.sumOf { line ->
            val m = Regex("""actual rows=([\d.]+) loops=(\d+)""").find(line)!!
            m.groupValues[1].toDouble() * m.groupValues[2].toLong()
        }

    /**
     * PENDING_HEAD_FILE_ID_SQL on [db], the production-shaped fixture
     * where a plain join to `hog_table` (40 live tables, 11,000 dropped)
     * was planned as a Merge Join over `prod`'s whole pending range,
     * sorted twice, inside SAMPLE_SQL. The order is now structural: no
     * Sort and no Merge Join anywhere in the sample, and the head read
     * walks the head of each catalog's pending index — one entry for
     * `prod`, none for the others — not its [PENDING_FILES]. MUTATION:
     * put a plain `JOIN hog_table` back and this reds.
     *
     * STRUCTURAL, NOT CHOSEN: the same read with `enable_nestloop` off
     * keeps its shape. A LATERAL probe with its own LIMIT has no join form
     * to switch to, where a plain join does — whether the planner takes
     * it otherwise depends on what ANALYZE sampled.
     */
    @Test
    fun `the pending head read walks only the head, on the dropped-dominated catalog too`() {
        val sample = execution(explain(CatalogMetrics.SAMPLE_SQL))
        assertThat(sample).describedAs(sample).doesNotContain("Merge Join").doesNotContain("Sort")
        val plan = explainHead(db)
        val exec = execution(plan)
        println("[metrics-plan] pending head on db:\n$plan")
        assertThat(exec).describedAs(plan).doesNotContain("Merge Join").doesNotContain("Sort")
        // Non-vacuity by the node's presence, not its row count: before PG
        // 18 EXPLAIN rounds per-loop actual rows to an integer, and prod's
        // one head row over four loops prints rows=0.
        assertThat(exec).describedAs(plan).contains("Index Only Scan using hog_data_file_pending")
        assertThat(walked(exec)).describedAs(plan).isLessThanOrEqualTo(4.0)
        val forced = explainHead(db, setup = "SET LOCAL enable_nestloop = off")
        assertThat(execution(forced)).describedAs(forced)
            .doesNotContain("Merge Join").doesNotContain("Merge Right Join").doesNotContain("Merge Left Join")
            .doesNotContain("Hash Join").doesNotContain("Hash Right Join").doesNotContain("Hash Left Join")
            .doesNotContain("Sort")
    }

    /**
     * The head is read BY KEY: the [BACKLOG] behind it is never walked,
     * and the walk to it is index-only — what it does read is the dropped
     * table's [DROPPED_AHEAD] entries in front, which the claim walks too.
     * MUTATION: order the head by anything but the index's own order and
     * this reads all [BACKLOG] rows.
     */
    @Test
    fun `the pending head is read by key, never by sorting the backlog`() {
        val plan = explainHead(headDb)
        val exec = execution(plan)
        println("[metrics-plan] pending head: $BACKLOG pending behind $DROPPED_AHEAD dropped\n$plan")
        assertThat(exec).describedAs(plan)
            .doesNotContain("Seq Scan on hog_data_file")
            .doesNotContain("Seq Scan on hog_table")
            .doesNotContain("Sort")
        assertThat(exec).describedAs(plan).contains("Index Only Scan using hog_data_file_pending")
        val manifestNodes = ExplainPlan.nodes(exec).filter { it.line.contains("on hog_data_file") }
        assertThat(manifestNodes).describedAs(plan).isNotEmpty().allSatisfy {
            assertThat(it.line).contains("using hog_data_file_pending")
        }
        // The head of each catalog, plus the dropped table's entries in
        // front of `backlog`'s.
        assertThat(walked(exec)).describedAs(plan).isLessThanOrEqualTo((DROPPED_AHEAD + 2).toDouble())
        // A leaf page holds hundreds of entries: the dropped run is a
        // handful of pages, the backlog would be hundreds.
        assertThat(manifestNodes.sumOf { it.buffers }).describedAs(plan).isLessThanOrEqualTo(64)
    }

    /**
     * The value, through the gauge: `backlog`'s head is [BACKLOG_HEAD], not
     * the ended row (id 1) or the dropped table's (2 onwards) in front of
     * it, and it advances once the head leaves `pending` — the sweep's
     * flip; HydratorObjectPrefixIntegrationTest drives a real sweep.
     * `drained` reads 0, present. MUTATIONS: drop the dropped-table or the
     * liveness term and `backlog` reads 2 or 1.
     */
    @Test
    fun `the gauge is the queue's head, skips dropped and ended rows, advances, and is 0 when drained`() {
        fun heads(): Map<String, Double?> {
            val registry = SimpleMeterRegistry()
            CatalogMetrics(headDb.jdbi, registry).sampleOnce()
            return listOf("backlog", "drained").associateWith {
                registry.find("hoglake_stats_pending_head_file_id").tag("catalog", it).gauge()?.value()
            }
        }
        assertThat(heads()).isEqualTo(mapOf("backlog" to BACKLOG_HEAD.toDouble(), "drained" to 0.0))
        headDb.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_data_file SET stats_state = 'provided' WHERE catalog_id = 1 AND data_file_id = ?",
                BACKLOG_HEAD,
            )
        }
        try {
            assertThat(heads()["backlog"]).isEqualTo((BACKLOG_HEAD + 1).toDouble())
        } finally {
            headDb.jdbi.useHandleUnchecked { h ->
                h.execute(
                    "UPDATE hog_data_file SET stats_state = 'pending' WHERE catalog_id = 1 AND data_file_id = ?",
                    BACKLOG_HEAD,
                )
            }
        }
    }
}
