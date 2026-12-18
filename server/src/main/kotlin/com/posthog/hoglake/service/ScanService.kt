package com.posthog.hoglake.service

import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.SpecRepo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.TableRow
import com.posthog.hoglake.persistence.TimeTravelRepo
import com.posthog.hoglake.persistence.getBigintListOrNull
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.jdbi.v3.core.transaction.TransactionIsolationLevel
import java.sql.ResultSet
import java.time.Instant
import java.util.UUID

/**
 * Read planning: the data files visible at a snapshot, each paired with
 * the deletion-vector file visible at that same snapshot (at most one by
 * construction — the DV supersession chain end-snapshots the old vector
 * when a new one is registered, so time travel at an old snapshot
 * correctly returns the DV that was live back then).
 *
 * Visibility is the standard versioned-row rule on both sides:
 * begin_snapshot <= S AND (end_snapshot IS NULL OR S < end_snapshot).
 *
 * Each DataFile carries its partitioning binding (spec_id + the
 * transformed partition values in key_index order) when the file was
 * written under a partition spec. On request ([ColumnStatsRequest]) a
 * `provided` file also carries its stored column-stats rows, so an
 * engine can prune files at planning time instead of opening each
 * footer. Opt-in because most scan consumers (the DuckDB client,
 * pyhoglake, an unfiltered engine scan) cannot use bounds and should not
 * pay the join or the payload.
 *
 * Also on request (`splitOffsets`), every file the catalog holds
 * row-group start offsets for carries them (`hog_data_file.split_offsets`,
 * [com.posthog.hoglake.model.SplitOffsets]), so an engine can cut
 * byte-range splits on row-group boundaries. That column lives on the
 * file row itself, so asking for it adds no statement — the file query
 * selects it under a bound flag and returns NULL for it otherwise, which
 * keeps the arrays out of an ordinary plan's result set. A file with no
 * stored offsets simply carries none; `stats_state` does not matter here,
 * because a provided-stats registration may lack offsets and a pending
 * one may have shipped them.
 *
 * Statement shape, independent of the file count: the catalog /
 * namespace / table resolution, ONE file+DV query, then (only when stats
 * were requested and some file is `provided`) ONE column query and ONE
 * stats query. Never a statement per file.
 */
class ScanService(
    private val jdbi: Jdbi,
    /** HOGLAKE_SCAN_PAGE_*: the bounds of one page of [planScanPage]. */
    private val pageLimits: ScanPageLimits = ScanPageLimits.DEFAULT,
    /**
     * HOGLAKE_SCAN_UNPAGED_MAX_FILES: most files [planScan] returns; 0 is no
     * cap. Set, the plan statement takes `LIMIT :maxFiles`, bound to cap + 1
     * (invariant 9: the clause is static text, the value a parameter), which turns its
     * plan from a parallel seq scan and an external sort into a key-order
     * walk of `hog_data_file_maintenance_scan`. Measured on 1.2M files
     * (1.08M visible): uncapped 4.73 s, a 1M cap refused in 4.66 s, a 2M
     * cap served in 4.78 s. A generic plan (`LIMIT $1`, estimated at 10% of
     * the rows) takes the same walk: a 1M cap 4,178 ms against 4,105 ms for
     * the literal. The generic plan does not depend on the bound value, so
     * once PostgreSQL chooses it for the prepared statement, a plan under
     * the cap takes that walk too.
     */
    private val unpagedMaxFiles: Long = 0,
) {
    companion object {
        /**
         * Most `column_stats` entries ONE scan plan may carry — the
         * bound this response had none of.
         *
         * Every other listing on the API has a ceiling (`/files` 10,000
         * per page, `/snapshots` 100, verify samples 20). This one
         * multiplies: entries are provided files x requested columns,
         * so a table that is unremarkable on both axes is enormous on
         * the product. MEASURED at 106 bytes per rendered entry on the
         * slim ScanColumnStats shape, which puts a 20,000-file,
         * 30-column table at 66 MB from one GET and a 50,000-file,
         * 40-column one at ~225 MB. A million entries is therefore
         * about 100 MB: the largest answer this endpoint is willing to
         * build in memory, and still a payload no engine should want.
         *
         * The lever for a caller over it is `stats_fields`, which
         * divides the second factor by naming only the columns a
         * pushed-down predicate uses — and which the refusal message
         * names, because a 422 that does not say what to do instead is
         * an outage to the operator reading it.
         *
         * IT ONLY DIVIDES THE SECOND FACTOR. One column costs one entry
         * per file, so a table with more than a million provided files
         * is past this cap at every narrowing and `include=column_stats`
         * is unreachable for it on this endpoint. That is not
         * hypothetical at the top of the fleet: 3M files x 15 columns is
         * 45x the cap, and one column of it is still 3x. Raising the cap
         * is not the answer either, because the number it bounds is a
         * RESPONSE this server builds in memory; such a table is planned
         * with GET .../scan/pages, whose pages carry its statistics
         * under a per-page bound, and the refusal says so.
         *
         * This bounds the STATISTICS only. The plan's file list is
         * never truncated: a scan that returned some of a table's files
         * would be a wrong answer, where a scan that returns them
         * without bounds is a slow one. It is uncapped unless
         * HOGLAKE_SCAN_UNPAGED_MAX_FILES is set, which refuses the whole
         * plan past that many files ([planScan]).
         *
         * Sibling of `FILES_MAX_LIMIT` in api/Routes.kt; it lives here
         * rather than there because the count is only knowable once the
         * plan and the table's columns are resolved, which is a service
         * fact and not a route one.
         */
        const val SCAN_COLUMN_STATS_MAX_ENTRIES: Long = 1_000_000

        /** Most split-offset bytes (8 per entry) one by-id read of a page's long arrays selects. */
        private const val SPLIT_OFFSET_BATCH_BYTES = 16L * 1024 * 1024

        /**
         * [planScanPage]'s page statement, exposed so the plan test EXPLAINs
         * the production text. The window is the next `:examine` keys of
         * the table after `(:afterRow, :afterId)`, visible or not, a range
         * of `hog_data_file_maintenance_scan (catalog_id, table_id,
         * row_id_start, data_file_id)` that selects only each row's key and
         * whether the snapshot sees it. Only the first `:limit` visible rows
         * of the window (the statement's read-back chunk) read their payload
         * back by primary key and probe their DV and partition values, each
         * a LATERAL by the row's key (`OFFSET 0`, and the DV probe's
         * `LIMIT 1`, keep a probe from being flattened into a join, so the
         * planner cannot hash the catalog's deletion vectors); the other rows
         * cost their index entry and heap visibility check, nothing more. The
         * DV probe seeks the newest version begun at or before the snapshot
         * on `hog_delete_file_snapshot_lookup` and checks its end outside the
         * limit, as PartitionLookupRepo's totals do: the one DV visible at
         * the snapshot, if any, is that version, and the probe reads one row
         * however much of the file's DV history is retained. A split-offset array longer than
         * `:inlineOffsets` is left out and counted instead.
         */
        internal fun pageSql(): String =
            """
            WITH win AS MATERIALIZED (
                SELECT df.row_id_start, df.data_file_id,
                       (${FileRepo.visibleAt("df")}) AS visible
                  FROM hog_data_file df
                 WHERE df.catalog_id = :catalogId AND df.table_id = :tableId
                   AND (df.row_id_start, df.data_file_id) > (:afterRow, :afterId)
                 ORDER BY df.row_id_start, df.data_file_id
                 LIMIT :examine
            ), ranked AS (
                SELECT w.*, count(*) FILTER (WHERE w.visible)
                           OVER (ORDER BY w.row_id_start, w.data_file_id ROWS UNBOUNDED PRECEDING) AS visible_rank
                  FROM win w
            )
            SELECT r.row_id_start, r.data_file_id, r.visible, f.*, pv.partition_values,
                   dv.delete_file_id AS dv_id, dv.path AS dv_path,
                   dv.file_format AS dv_format, dv.delete_count AS dv_delete_count,
                   dv.file_size_bytes AS dv_file_size_bytes,
                   dv.begin_snapshot AS dv_begin_snapshot
              FROM ranked r
              LEFT JOIN LATERAL (
                    SELECT df.table_id, df.path, df.file_format, df.record_count, df.file_size_bytes,
                           df.footer_size, df.stats_state, df.begin_snapshot, df.spec_id, df.explicit_row_ids,
                           CASE WHEN :splitOffsets THEN cardinality(df.split_offsets) END AS split_offset_count,
                           CASE WHEN :splitOffsets AND cardinality(df.split_offsets) <= :inlineOffsets
                                THEN df.split_offsets END AS split_offsets
                      FROM hog_data_file df
                     WHERE r.visible AND r.visible_rank <= :limit
                       AND df.catalog_id = :catalogId AND df.data_file_id = r.data_file_id
                    OFFSET 0
                   ) f ON true
              LEFT JOIN LATERAL (
                    SELECT d.* FROM (
                        SELECT d.delete_file_id, d.path, d.file_format, d.delete_count,
                               d.file_size_bytes, d.begin_snapshot, d.end_snapshot
                          FROM hog_delete_file d
                         WHERE r.visible AND r.visible_rank <= :limit AND d.catalog_id = :catalogId
                           AND d.data_file_id = r.data_file_id AND d.begin_snapshot <= :snapshot
                         ORDER BY d.begin_snapshot DESC, d.delete_file_id DESC
                         LIMIT 1
                    ) d
                     -- Defensive: a DV ends only when its successor begins or its data
                     -- file ends at the same snapshot, so for a visible file it never fires.
                     WHERE d.end_snapshot IS NULL OR :snapshot < d.end_snapshot
                   ) dv ON true
              LEFT JOIN LATERAL (
                    SELECT array_agg(v.value ORDER BY v.key_index) AS partition_values
                      FROM hog_file_partition_value v
                     WHERE r.visible AND r.visible_rank <= :limit AND v.catalog_id = :catalogId
                       AND v.data_file_id = r.data_file_id
                   ) pv ON true
             ORDER BY r.row_id_start, r.data_file_id
            """

        /**
         * [planScanPage]'s statement when `min_begin_snapshot` is set without
         * a `partition` filter. Ranges `hog_data_file_changefeed
         * (catalog_id, table_id, begin_snapshot)` from `:startSnapshot` to
         * `:snapshot` and orders by `(begin_snapshot, data_file_id)`, so old
         * snapshots below `min_begin_snapshot` are never touched.
         */
        internal fun beginSnapshotPageSql(): String =
            """
            WITH win AS MATERIALIZED (
                SELECT df.begin_snapshot AS cursor_key, df.data_file_id,
                       (${FileRepo.visibleAt("df")}) AS visible
                  FROM hog_data_file df
                 WHERE df.catalog_id = :catalogId AND df.table_id = :tableId
                   AND df.begin_snapshot >= :startSnapshot
                   AND df.begin_snapshot <= :snapshot
                   AND (df.begin_snapshot > :afterSnap
                        OR (df.begin_snapshot = :afterSnap AND df.data_file_id > :afterId))
                 ORDER BY df.begin_snapshot, df.data_file_id
                 LIMIT :examine
            ), ranked AS (
                SELECT w.*, count(*) FILTER (WHERE w.visible)
                           OVER (ORDER BY w.cursor_key, w.data_file_id ROWS UNBOUNDED PRECEDING) AS visible_rank
                  FROM win w
            )
            SELECT r.cursor_key, r.data_file_id, r.visible, f.*, pv.partition_values,
                   dv.delete_file_id AS dv_id, dv.path AS dv_path,
                   dv.file_format AS dv_format, dv.delete_count AS dv_delete_count,
                   dv.file_size_bytes AS dv_file_size_bytes,
                   dv.begin_snapshot AS dv_begin_snapshot
              FROM ranked r
              LEFT JOIN LATERAL (
                    SELECT df.row_id_start, df.table_id, df.path, df.file_format, df.record_count, df.file_size_bytes,
                           df.footer_size, df.stats_state, df.begin_snapshot, df.spec_id, df.explicit_row_ids,
                           CASE WHEN :splitOffsets THEN cardinality(df.split_offsets) END AS split_offset_count,
                           CASE WHEN :splitOffsets AND cardinality(df.split_offsets) <= :inlineOffsets
                                THEN df.split_offsets END AS split_offsets
                      FROM hog_data_file df
                     WHERE r.visible AND r.visible_rank <= :limit
                       AND df.catalog_id = :catalogId AND df.data_file_id = r.data_file_id
                    OFFSET 0
                   ) f ON true
              LEFT JOIN LATERAL (
                    SELECT d.* FROM (
                        SELECT d.delete_file_id, d.path, d.file_format, d.delete_count,
                               d.file_size_bytes, d.begin_snapshot, d.end_snapshot
                          FROM hog_delete_file d
                         WHERE r.visible AND r.visible_rank <= :limit AND d.catalog_id = :catalogId
                           AND d.data_file_id = r.data_file_id AND d.begin_snapshot <= :snapshot
                         ORDER BY d.begin_snapshot DESC, d.delete_file_id DESC
                         LIMIT 1
                    ) d
                     WHERE d.end_snapshot IS NULL OR :snapshot < d.end_snapshot
                   ) dv ON true
              LEFT JOIN LATERAL (
                    SELECT array_agg(v.value ORDER BY v.key_index) AS partition_values
                      FROM hog_file_partition_value v
                     WHERE r.visible AND r.visible_rank <= :limit AND v.catalog_id = :catalogId
                       AND v.data_file_id = r.data_file_id
                   ) pv ON true
             ORDER BY r.cursor_key, r.data_file_id
            """

        /**
         * [planScanPage]'s statement when a `partition` filter is present (with
         * or without `min_begin_snapshot`). Each filter key probes at most
         * `:probeLimit` (`:examine + 1`) entries from
         * `hog_file_partition_value_lookup (catalog_id, key_index, value,
         * data_file_id)` past `:afterId`; the pivot with the fewest candidates
         * (widest `data_file_id` tiebreak) drives a bounded window of at most
         * `:examine` primary-key lookups on `hog_data_file`, avoiding both a
         * full-table walk and an unbounded bucket array.
         */
        internal fun partitionPageSql(
            keyCount: Int,
            hasMinBeginSnapshot: Boolean,
        ): String {
            require(keyCount >= 1) { "partitionPageSql requires at least one key" }
            val minBeginClause =
                if (hasMinBeginSnapshot) {
                    "\n                   AND df.begin_snapshot >= :minBeginSnapshot"
                } else {
                    ""
                }
            val windowCtes =
                if (keyCount == 1) {
                    """
                    WITH probe AS MATERIALIZED (
                        SELECT data_file_id
                          FROM hog_file_partition_value
                         WHERE catalog_id = :catalogId AND key_index = :pk0
                           AND value = :pv0
                           AND data_file_id > :afterId
                         ORDER BY value, data_file_id
                         LIMIT :probeLimit
                    ), scan_window AS MATERIALIZED (
                        SELECT data_file_id
                          FROM probe
                         ORDER BY data_file_id
                         LIMIT :examine
                    ), win AS MATERIALIZED (
                        SELECT w.data_file_id,
                               (df.data_file_id IS NOT NULL) AS visible,
                               ((SELECT count(*) FROM probe) > :examine) AS has_more
                          FROM scan_window w
                          LEFT JOIN LATERAL (
                                SELECT df.data_file_id
                                  FROM hog_data_file df
                                 WHERE df.catalog_id = :catalogId AND df.data_file_id = w.data_file_id
                                   AND df.table_id = :tableId
                                   AND ${FileRepo.visibleAt("df")}$minBeginClause
                                OFFSET 0
                               ) df ON true
                    )
                    """.trimIndent()
                } else {
                    val probes =
                        (0 until keyCount).joinToString(
                            "\n                        UNION ALL\n                        ",
                        ) { i ->
                            """SELECT $i AS p_idx, data_file_id FROM (
                                SELECT data_file_id
                                  FROM hog_file_partition_value
                                 WHERE catalog_id = :catalogId AND key_index = :pk$i
                                   AND value = :pv$i
                                   AND data_file_id > :afterId
                                 ORDER BY value, data_file_id
                                 LIMIT :probeLimit
                            ) key_$i"""
                        }
                    val keyRows = (0 until keyCount).joinToString(", ") { "($it)" }
                    val partitionExists =
                        (0 until keyCount).joinToString("\n") { i ->
                            """                   AND EXISTS (SELECT 1 FROM hog_file_partition_value pf$i
                                WHERE pf$i.catalog_id = df.catalog_id AND pf$i.data_file_id = df.data_file_id
                                  AND pf$i.key_index = :pk$i AND pf$i.value = :pv$i)"""
                        }
                    """
                    WITH probes AS MATERIALIZED (
                        $probes
                    ), pivot AS MATERIALIZED (
                        SELECT keys.p_idx, coalesce(counts.candidate_count, 0) AS candidate_count
                          FROM (VALUES $keyRows) keys(p_idx)
                          LEFT JOIN (
                              SELECT p_idx, count(*) AS candidate_count, max(data_file_id) AS covered_through
                                FROM probes GROUP BY p_idx
                          ) counts USING (p_idx)
                         ORDER BY coalesce(counts.candidate_count, 0), counts.covered_through DESC, keys.p_idx
                         LIMIT 1
                    ), scan_window AS MATERIALIZED (
                        SELECT data_file_id
                          FROM probes
                         WHERE p_idx = (SELECT p_idx FROM pivot)
                         ORDER BY data_file_id
                         LIMIT :examine
                    ), win AS MATERIALIZED (
                        SELECT w.data_file_id,
                               (df.data_file_id IS NOT NULL) AS visible,
                               ((SELECT candidate_count FROM pivot) > :examine) AS has_more
                          FROM scan_window w
                          LEFT JOIN LATERAL (
                                SELECT df.data_file_id
                                  FROM hog_data_file df
                                 WHERE df.catalog_id = :catalogId AND df.data_file_id = w.data_file_id
                                   AND df.table_id = :tableId
                                   AND ${FileRepo.visibleAt("df")}$minBeginClause
                    $partitionExists
                                OFFSET 0
                               ) df ON true
                    )
                    """.trimIndent()
                }
            return """
            $windowCtes, ranked AS (
                SELECT w.*, count(*) FILTER (WHERE w.visible)
                           OVER (ORDER BY w.data_file_id ROWS UNBOUNDED PRECEDING) AS visible_rank
                  FROM win w
            )
            SELECT -1::bigint AS cursor_key, r.data_file_id, r.visible, r.has_more, f.*, pv.partition_values,
                   dv.delete_file_id AS dv_id, dv.path AS dv_path,
                   dv.file_format AS dv_format, dv.delete_count AS dv_delete_count,
                   dv.file_size_bytes AS dv_file_size_bytes,
                   dv.begin_snapshot AS dv_begin_snapshot
              FROM ranked r
              LEFT JOIN LATERAL (
                    SELECT df.row_id_start, df.table_id, df.path, df.file_format, df.record_count, df.file_size_bytes,
                           df.footer_size, df.stats_state, df.begin_snapshot, df.spec_id, df.explicit_row_ids,
                           CASE WHEN :splitOffsets THEN cardinality(df.split_offsets) END AS split_offset_count,
                           CASE WHEN :splitOffsets AND cardinality(df.split_offsets) <= :inlineOffsets
                                THEN df.split_offsets END AS split_offsets
                      FROM hog_data_file df
                     WHERE r.visible AND r.visible_rank <= :limit
                       AND df.catalog_id = :catalogId AND df.data_file_id = r.data_file_id
                    OFFSET 0
                   ) f ON true
              LEFT JOIN LATERAL (
                    SELECT d.* FROM (
                        SELECT d.delete_file_id, d.path, d.file_format, d.delete_count,
                               d.file_size_bytes, d.begin_snapshot, d.end_snapshot
                          FROM hog_delete_file d
                         WHERE r.visible AND r.visible_rank <= :limit AND d.catalog_id = :catalogId
                           AND d.data_file_id = r.data_file_id AND d.begin_snapshot <= :snapshot
                         ORDER BY d.begin_snapshot DESC, d.delete_file_id DESC
                         LIMIT 1
                    ) d
                     WHERE d.end_snapshot IS NULL OR :snapshot < d.end_snapshot
                   ) dv ON true
              LEFT JOIN LATERAL (
                    SELECT array_agg(v.value ORDER BY v.key_index) AS partition_values
                      FROM hog_file_partition_value v
                     WHERE r.visible AND r.visible_rank <= :limit AND v.catalog_id = :catalogId
                       AND v.data_file_id = r.data_file_id
                   ) pv ON true
             ORDER BY r.data_file_id
            """
        }
    }

    /**
     * Which column statistics a scan plan should carry. [fieldIds] null
     * means every stored row; a set narrows the rows to those field ids
     * (the columns an engine's pushed-down predicate names), so a
     * one-column filter over a wide table fetches files x 1 rows, not
     * files x columns. Field ids that name no visible leaf simply match
     * nothing — the answer is reflective, as on the stats endpoint.
     */
    data class ColumnStatsRequest(val fieldIds: Set<Long>? = null)

    /**
     * THE TWO-STATEMENT ARGUMENT, in both directions.
     *
     * `withHandleUnchecked` runs on autocommit, so the file+DV query and
     * the stats query are separate implicit transactions and see
     * different Postgres snapshots. That is safe, and it is safe because
     * of what can change between them — not because nothing can:
     *
     *  - **A file appearing.** A commit that lands between the two
     *    statements mints a snapshot ABOVE `at`, so its files are
     *    invisible to both under invariant 6's predicate, which the
     *    stats statement re-applies verbatim ([FileRepo.visibleAt], the
     *    same text). Nothing the second statement returns can belong to
     *    a file the first did not see, and anything it did return is
     *    keyed off the plan rather than off the query.
     *
     *  - **A file being retired.** A delete or a compaction
     *    end-snapshots the row at a snapshot above `at`, so the file
     *    stays visible at `at` on both sides. The row is not deleted.
     *
     *  - **A file's stats arriving.** The hydrator only moves
     *    `pending` -> `provided`/`failed`, and the attachment skips any
     *    file the PLAN did not call `provided`, so a flip in the window
     *    leaves the file stat-less in this plan rather than
     *    contradicting its own `stats_state`. `/maintenance/rehydrate`
     *    moves `failed` -> `pending` and touches nothing `provided`.
     *
     *  - **A file's stats vanishing** — the direction the original
     *    comment did not argue. Stats rows are deleted only by the
     *    cascade from `hog_data_file`, and the only statement that
     *    deletes those rows is the expiry sweep's step 2, which takes
     *    files with `end_snapshot <= earliest_snapshot_id`. `at` was
     *    checked at or above that floor, so a file visible at `at` is
     *    not reclaimable — unless the sweep ADVANCES the floor past `at`
     *    inside this window. Then the file the plan already returned can
     *    lose its rows and arrive with an EMPTY `column_stats` array.
     *    That is still a correct answer under the wire contract: an
     *    empty array says the file has no statistics for the requested
     *    columns, and a column absent from the array must not be pruned
     *    on. The plan degrades to "read everything", never to "prune on
     *    bounds that are not there" — and a reader racing expiry that
     *    hard is about to get a 410 on its next explicit read anyway.
     *
     * A single REPEATABLE READ transaction would remove the window. It
     * is not taken because the window has no unsafe direction, and
     * holding a snapshot open across a read that can return a hundred
     * megabytes is a cost paid by every commit vacuuming behind it.
     */
    fun planScan(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        columnStats: ColumnStatsRequest? = null,
        splitOffsets: Boolean = false,
        validateFiles: ((List<ScanFile>) -> Unit)? = null,
        pageable: Boolean = true,
        expectedTableUuid: UUID? = null,
        maxFiles: Int? = null,
        maxBytes: Long? = null,
        namespaceFence: NamespaceFence? = null,
    ): List<ScanFile> =
        jdbi.withHandleUnchecked { h ->
            val target = resolve(h, catalog, namespace, table, snapshot, atTimestamp, namespaceFence)
            val cat = target.cat
            val at = target.at
            val t = target.t
            if (expectedTableUuid != null && t.tableUuid != expectedTableUuid) {
                throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
            }
            val effectiveMaxFiles =
                listOfNotNull(unpagedMaxFiles.takeIf { it > 0 }, maxFiles?.toLong()).minOrNull() ?: 0L
            h.createQuery(
                """
            SELECT df.data_file_id, df.table_id, df.path, df.file_format,
                   df.record_count, df.file_size_bytes, df.footer_size,
                   df.row_id_start, df.stats_state, df.begin_snapshot, df.spec_id,
                   df.explicit_row_ids,
                   CASE WHEN :splitOffsets THEN df.split_offsets END AS split_offsets,
                   pv.partition_values,
                   dv.delete_file_id AS dv_id, dv.path AS dv_path,
                   dv.file_format AS dv_format, dv.delete_count AS dv_delete_count,
                   dv.file_size_bytes AS dv_file_size_bytes,
                   dv.begin_snapshot AS dv_begin_snapshot
              FROM hog_data_file df
              LEFT JOIN hog_delete_file dv
                ON dv.catalog_id = df.catalog_id
               AND dv.data_file_id = df.data_file_id
               AND ${FileRepo.visibleAt("dv")}
              LEFT JOIN LATERAL (
                    SELECT array_agg(v.value ORDER BY v.key_index) AS partition_values
                      FROM hog_file_partition_value v
                     WHERE v.catalog_id = df.catalog_id
                       AND v.data_file_id = df.data_file_id
                   ) pv ON true
             WHERE df.catalog_id = :catalogId AND df.table_id = :tableId
               AND ${FileRepo.visibleAt("df")}
             ORDER BY df.row_id_start, df.data_file_id
            ${if (effectiveMaxFiles > 0) "LIMIT :maxFiles" else ""}
            """,
            )
                .also { if (effectiveMaxFiles > 0) it.bind("maxFiles", effectiveMaxFiles + 1) }
                .bind("catalogId", cat.catalogId)
                .bind("tableId", t.tableId)
                .bind("snapshot", at)
                .bind("splitOffsets", splitOffsets)
                .map { rs, _ -> scanFile(rs) }
                .list()
                .let { files ->
                    // Authorize or validate the bare plan before any count-bearing cap or stats read.
                    validateFiles?.invoke(files)
                    // Read one past the cap, so a plan past it is refused without reading the rest.
                    if (effectiveMaxFiles > 0 && files.size > effectiveMaxFiles) {
                        throw HoglakeException.Validation(
                            "scan plan exceeds maximum $effectiveMaxFiles files for an unpaged scan " +
                                "(HOGLAKE_SCAN_UNPAGED_MAX_FILES); plan it page by page with GET .../scan/pages, " +
                                "or, for a caller that cannot page (a read session), raise the cap",
                        )
                    }
                    if (maxBytes != null) {
                        var estimated = 0L
                        for (sf in files) {
                            estimated += sf.dataFile.path.length.toLong() +
                                (sf.deleteFile?.path?.length?.toLong() ?: 0L) + 256L
                            if (estimated > maxBytes) {
                                throw HoglakeException.Validation("scan plan exceeds maximum $maxBytes bytes")
                            }
                        }
                    }
                    if (columnStats == null) {
                        files
                    } else {
                        withColumnStats(
                            h,
                            cat.catalogId,
                            t.tableId,
                            at,
                            files,
                            columnStats,
                            pageable = pageable,
                        )
                    }
                }
        }

    /**
     * One page of the plan [planScan] answers whole, in the same order and
     * with the same files, DVs, partition values, offsets and statistics
     * (GET .../scan/pages). Autocommit, no transaction, as [planScan].
     *
     * PAGE STATEMENTS ([pageSql]) walk the keyset `(row_id_start,
     * data_file_id)` after the token's key on `hog_data_file_maintenance_scan`.
     * Each reads back the payload, DV and partition values of at most a chunk
     * of visible rows ([ScanPageLimits.readBackChunk] for the first, twice
     * the last for each later one, never past the page's size) and examines
     * at most that chunk plus one more [ScanPageLimits.readBackChunk] of
     * index entries (never more than is left of [ScanPageLimits.skipAllowance]),
     * visible at the snapshot or not. The walk stops when the
     * page is full, when [ScanPageBudget] refuses a file, or when the page
     * has passed more than the skip allowance of rows the snapshot does not
     * see, which yields a short or empty page whose token resumes after them.
     * So the rows a page reads back are about twice the files it returns at
     * most (plus the first chunk), however large its `page_size` and however
     * small its files' share of the byte target, and the index entries it
     * examines are its rows plus at most one chunk per statement.
     * Inline split offsets are capped per statement so its rows' arrays fit
     * the byte target.
     * Statistics of the requested visible leaves are measured by id for
     * the provided files read back, then read for those the byte target can
     * hold ([withPageStats]); long split offsets by id for the files the
     * page returns. Measured
     * (ScanPagePlanIntegrationTest, 120,000 files over two tables, half of
     * the subject's not visible, 40 superseded versions behind each DV):
     * about 12 shared buffers per file read back (primary key 4, DV probe 3,
     * two partition values 5) plus the window's index range and visibility
     * checks, 59 buffers for 1,100 entries in key order; 6,672 buffers for a
     * page of 1,000 that reads back 550 files.
     *
     * The page closes at its file count or when [ScanPageBudget] refuses a
     * file; the next token resumes after the last row CONSUMED.
     *
     * THE FLOOR IS READ LAST. A file visible at the snapshot loses its rows
     * only to an expiry or retirement whose floor advance committed first
     * and which the floor never undoes (ExpiryService), so a floor read
     * after the page's statements that is still at or below the snapshot
     * proves no row of the page was missing when they ran; above it, the
     * page is [HoglakeException.Expired] and the client plans again. The
     * same holds for the namespace and table rows the page resolves after
     * the snapshot, so the floor is read however the page ends, as
     * CatalogService's pinned reads read it: a table renamed or dropped
     * after the pin whose version row expiry purged mid-request is a 410,
     * not a 404.
     */
    fun planScanPage(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        partitionFilter: Map<Int, String> = emptyMap(),
        minBeginSnapshot: Long? = null,
        namespaceFence: NamespaceFence? = null,
    ): ScanPage {
        fun run(h: Handle): ScanPage {
            val (cat, at) = paging.resolving { resolveAt(h, catalog, snapshot, atTimestamp) }
            // The floor is read last whatever the page ends in: a table resolved at
            // a snapshot expiry has since passed can be missing (its version row
            // purged), and that is the 410, not a 404.
            try {
                val t = resolveTable(h, catalog, cat, namespace, table, at, snapshot, atTimestamp, namespaceFence)
                return page(
                    h,
                    cat,
                    namespace,
                    at,
                    t,
                    columnStats,
                    splitOffsets,
                    paging,
                    partitionFilter,
                    minBeginSnapshot,
                )
            } finally {
                val floor = TimeTravelRepo.expiryFloor(h, cat.catalogId)
                if (at < floor.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "snapshot $at expired while the scan was paged (earliest retained snapshot is " +
                            "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) for catalog '${cat.name}'; " +
                            "plan again from the first page",
                    )
                }
            }
        }
        return if (namespaceFence != null) {
            jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ, ::run)
        } else {
            jdbi.withHandleUnchecked(::run)
        }
    }

    /** [planScanPage]'s page of [t] at [at], before the floor is read. */
    private fun page(
        h: Handle,
        cat: CatalogInfo,
        namespace: String,
        at: Long,
        t: TableRow,
        columnStats: ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        partitionFilter: Map<Int, String>,
        minBeginSnapshot: Long?,
    ): ScanPage {
        val pageSize = paging.requestedPageSize(pageLimits)
        val order = ScanPageToken.orderFor(partitionFilter, minBeginSnapshot)
        val scope =
            ScanPageToken.scopeOf(
                cat.catalogId,
                t.tableId,
                t.tableUuid,
                at,
                pageSize,
                columnStats,
                splitOffsets,
                partitionFilter,
                minBeginSnapshot,
                order,
            )
        paging.requireScope(scope, order)
        if (partitionFilter.isNotEmpty()) {
            val arity = SpecRepo.specAt(h, cat.catalogId, t.tableId, at)?.fields?.size ?: 0
            val bad = partitionFilter.keys.firstOrNull { it < 0 || it >= arity }
            if (bad != null) {
                throw HoglakeException.Validation(
                    "partition key_index $bad is out of range for table " +
                        "'$namespace.${t.name}' ($arity partition keys)",
                )
            }
        }
        val byFieldId = columnStats?.let { columnsByFieldId(TableRepo.columnsAt(h, cat.catalogId, t.tableId, at)) }
        val leafIds = byFieldId?.filterValues { (_, column) -> column.children.isEmpty() }?.keys.orEmpty()
        val limit = pageLimits.effectivePageSize(pageSize, columnStats, leafIds)
        // Only the visible leaves have statistics to return, and the clamp counted only them.
        val wanted = columnStats?.let { it.fieldIds?.intersect(leafIds) ?: leafIds }
        val budget = ScanPageBudget(pageLimits.pageTargetBytes)
        val accepted = mutableListOf<ScanFile>()
        val longOffsets = mutableMapOf<Long, Long>()
        var last: PageRow? = null
        var skipLeft = pageLimits.skipAllowance.toLong()
        var chunk = minOf(limit, pageLimits.readBackChunk)
        val sortedPartition = partitionFilter.entries.sortedBy { it.key }
        // False only when a statement's window ended with the table (or filter pivot).
        var more = true
        walk@ while (true) {
            val chunkLimit = minOf(chunk, limit - accepted.size)
            // At most one chunk of the allowance per statement, so a table the snapshot
            // sees whole does not read the allowance past every chunk.
            val examine = chunkLimit + minOf(skipLeft, pageLimits.readBackChunk.toLong())
            // The statement's inline arrays stay under the byte target: at most
            // `chunkLimit` rows select theirs, 8 bytes an entry. A longer one is read
            // by id, charged the same 20 bytes an entry, so the page closes where it would.
            val inlineOffsets =
                minOf(pageLimits.inlineSplitOffsets.toLong(), pageLimits.pageTargetBytes / (8L * chunkLimit))
            val rows =
                when (order) {
                    ScanPageToken.Order.ROW_ID ->
                        h.createQuery(pageSql())
                            .bind("catalogId", cat.catalogId)
                            .bind("tableId", t.tableId)
                            .bind("snapshot", at)
                            .bind("splitOffsets", splitOffsets)
                            .bind("inlineOffsets", inlineOffsets)
                            .bind("afterRow", last?.cursorKey ?: paging.token?.afterRow ?: -1L)
                            .bind("afterId", last?.dataFileId ?: paging.token?.afterId ?: -1L)
                            .bind("examine", examine)
                            .bind("limit", chunkLimit)
                            .map { rs, _ ->
                                PageRow(
                                    cursorKey = rs.getLong("row_id_start"),
                                    dataFileId = rs.getLong("data_file_id"),
                                    visible = rs.getBoolean("visible"),
                                    // `path` is NOT NULL: null here is a row the statement did not read back.
                                    file = if (rs.getString("path") == null) null else scanFile(rs),
                                    splitOffsetCount =
                                        rs.getLong("split_offset_count").let { if (rs.wasNull()) 0L else it },
                                    hasMore = true,
                                )
                            }
                            .list()
                    ScanPageToken.Order.BEGIN_SNAPSHOT -> {
                        val minSnap = checkNotNull(minBeginSnapshot)
                        val afterSnap = last?.cursorKey ?: paging.token?.afterRow ?: (minSnap - 1L)
                        val afterId = last?.dataFileId ?: paging.token?.afterId ?: -1L
                        h.createQuery(beginSnapshotPageSql())
                            .bind("catalogId", cat.catalogId)
                            .bind("tableId", t.tableId)
                            .bind("snapshot", at)
                            .bind("startSnapshot", maxOf(minSnap, afterSnap))
                            .bind("afterSnap", afterSnap)
                            .bind("afterId", afterId)
                            .bind("splitOffsets", splitOffsets)
                            .bind("inlineOffsets", inlineOffsets)
                            .bind("examine", examine)
                            .bind("limit", chunkLimit)
                            .map { rs, _ ->
                                PageRow(
                                    cursorKey = rs.getLong("cursor_key"),
                                    dataFileId = rs.getLong("data_file_id"),
                                    visible = rs.getBoolean("visible"),
                                    file = if (rs.getString("path") == null) null else scanFile(rs),
                                    splitOffsetCount =
                                        rs.getLong("split_offset_count").let { if (rs.wasNull()) 0L else it },
                                    hasMore = true,
                                )
                            }
                            .list()
                    }
                    ScanPageToken.Order.FILE_ID -> {
                        val afterId = last?.dataFileId ?: paging.token?.afterId ?: -1L
                        val query =
                            h.createQuery(partitionPageSql(sortedPartition.size, minBeginSnapshot != null))
                                .bind("catalogId", cat.catalogId)
                                .bind("tableId", t.tableId)
                                .bind("snapshot", at)
                                .bind("afterId", afterId)
                                .bind("probeLimit", examine + 1)
                                .bind("examine", examine)
                                .bind("limit", chunkLimit)
                                .bind("splitOffsets", splitOffsets)
                                .bind("inlineOffsets", inlineOffsets)
                        if (minBeginSnapshot != null) {
                            query.bind("minBeginSnapshot", minBeginSnapshot)
                        }
                        sortedPartition.forEachIndexed { i, (keyIndex, value) ->
                            query.bind("pk$i", keyIndex)
                            query.bind("pv$i", value)
                        }
                        query
                            .map { rs, _ ->
                                PageRow(
                                    cursorKey = rs.getLong("cursor_key"),
                                    dataFileId = rs.getLong("data_file_id"),
                                    visible = rs.getBoolean("visible"),
                                    file = if (rs.getString("path") == null) null else scanFile(rs),
                                    splitOffsetCount =
                                        rs.getLong("split_offset_count").let { if (rs.wasNull()) 0L else it },
                                    hasMore = rs.getBoolean("has_more"),
                                )
                            }
                            .list()
                    }
                }

            // An array past the inline length is read below; its 20 bytes per
            // entry are charged from its length.
            fun alone(row: PageRow) = splitOffsets && row.splitOffsetCount > inlineOffsets

            fun extra(row: PageRow) = if (alone(row)) 20L * row.splitOffsetCount else 0L
            val readBack = rows.filter { it.file != null }
            val candidates =
                if (byFieldId == null || wanted == null) {
                    readBack.associate { it.dataFileId to it.file!! }
                } else {
                    withPageStats(h, cat.catalogId, readBack, wanted, byFieldId, ::extra, budget)
                }
            // A visible row this statement did not read back: the next statement starts at it.
            var readOn = false
            for (row in rows) {
                if (row.visible) {
                    if (accepted.size == limit) break@walk
                    if (row.file == null) {
                        readOn = true
                        break
                    }
                    // Not a candidate: past the files the budget can hold, so it starts the next page.
                    val file = candidates[row.dataFileId]
                    if (file == null || !budget.tryAdd(ScanPageBudget.estimate(file) + extra(row))) break@walk
                    accepted += file
                    if (alone(row)) longOffsets[row.dataFileId] = row.splitOffsetCount
                } else {
                    skipLeft--
                }
                last = row
            }
            val windowExhausted =
                if (order == ScanPageToken.Order.FILE_ID) {
                    rows.isEmpty() || !rows[0].hasMore
                } else {
                    rows.size < examine
                }
            if (!readOn && windowExhausted) {
                more = false
                break
            }
            if (skipLeft < 0 || accepted.size == limit) break
            chunk = minOf(2L * chunk, limit.toLong()).toInt()
        }
        val files =
            if (longOffsets.isEmpty()) {
                accepted
            } else {
                withLongSplitOffsets(
                    h,
                    cat.catalogId,
                    accepted,
                    longOffsets,
                )
            }
        val next =
            if (!more) {
                null
            } else {
                val key = checkNotNull(last) { "a page that is not the last consumed no row" }
                ScanPageToken(
                    snapshot = at,
                    afterRow = if (order == ScanPageToken.Order.FILE_ID) -1L else key.cursorKey,
                    afterId = key.dataFileId,
                    pageSize = pageSize,
                    scope = scope,
                    order = order,
                ).encode()
            }
        return ScanPage(at, t.tableUuid, files, next)
    }

    /**
     * One statement's candidates, [readBack] in key order up to the last
     * [budget] can still hold, with their statistics of [wanted]. Each file's
     * statistics are measured first, bounds by length only
     * ([FileRepo.providedColumnStatsSizesOf]), at the least
     * [ScanPageBudget.estimate] can charge them ([ScanPageBudget.entryFloor]);
     * the candidates end before the first file whose floor takes the page's
     * running total past the byte target, which the estimate would refuse,
     * and only the candidates' statistics are read. So the bounds a page
     * reads are bounded by its byte target (or by its one file over it),
     * not by its file count, and a continuation reads again only what the
     * floor admitted of the files it did not take.
     *
     * Two statements, as [planScan]'s two-statement argument: statistics
     * that change between them (removed by expiry, widened by a type
     * promotion) only close the page earlier, because [ScanPageBudget.tryAdd]
     * still charges what was read: a shorter page, never a wrong one. The
     * sizes statement has the bounds statement's plan and cost (measured on
     * 2,000 files x 30 columns: 4,255 shared buffers each), so a page with
     * statistics pays that read about twice for the files it returns; the
     * 1.08M-file walk of ScanPageScaleIntegrationTest measured 5 to 15%
     * slower for it.
     */
    private fun withPageStats(
        h: Handle,
        catalogId: Long,
        readBack: List<PageRow>,
        wanted: Set<Long>,
        byFieldId: Map<Long, Pair<String, Column>>,
        extra: (PageRow) -> Long,
        budget: ScanPageBudget,
    ): Map<Long, ScanFile> {
        fun provided(row: PageRow) = row.file!!.dataFile.statsState == StatsState.PROVIDED
        val sizes =
            FileRepo.columnStatsSizesOf(
                h,
                catalogId,
                readBack.filter(::provided).map { it.dataFileId },
                wanted,
            )
        val candidates = mutableListOf<PageRow>()
        var floor = budget.bytes
        for (row in readBack) {
            val measured =
                ScanPageBudget.estimate(row.file!!) + extra(row) +
                    sizes[row.dataFileId].orEmpty().sumOf {
                        ScanPageBudget.entryFloor(byFieldId.getValue(it.fieldId).second.def.type, it)
                    }
            // As ScanPageBudget.tryAdd: the page's first file is always taken.
            if ((candidates.isNotEmpty() || budget.files > 0) && floor + measured > pageLimits.pageTargetBytes) break
            floor += measured
            candidates += row
        }
        val statsByFile =
            if (wanted.isEmpty()) {
                emptyMap()
            } else {
                FileRepo.columnStatsOf(
                    h,
                    catalogId,
                    candidates.filter(::provided).map { it.dataFileId },
                    wanted,
                )
            }
        return candidates.associate { row ->
            val file = row.file!!
            row.dataFileId to
                if (!provided(row)) {
                    file
                } else {
                    val stats = resolveColumnStats(statsByFile[row.dataFileId].orEmpty(), byFieldId)
                    file.copy(dataFile = file.dataFile.copy(columnStats = stats))
                }
        }
    }

    /**
     * One row of [pageSql] / [beginSnapshotPageSql] / [partitionPageSql]: its
     * cursor key (`row_id_start`, `begin_snapshot`, or `-1`), whether it
     * matches the snapshot and active filters, and the file when it is one of
     * the window's first `limit` visible rows.
     */
    private class PageRow(
        val cursorKey: Long,
        val dataFileId: Long,
        val visible: Boolean,
        val file: ScanFile?,
        val splitOffsetCount: Long,
        val hasMore: Boolean,
    )

    /**
     * [files] with the split offsets of the ones in [counts] (file id ->
     * entries) read by id, in statements of at most 16 MiB of offsets
     * (8 bytes each).
     */
    private fun withLongSplitOffsets(
        h: Handle,
        catalogId: Long,
        files: List<ScanFile>,
        counts: Map<Long, Long>,
    ): List<ScanFile> {
        val offsets = mutableMapOf<Long, List<Long>?>()
        val batch = mutableListOf<Long>()
        var entries = 0L

        fun read() {
            if (batch.isEmpty()) return
            h.createQuery(
                "SELECT data_file_id, split_offsets FROM hog_data_file " +
                    "WHERE catalog_id = :c AND data_file_id = ANY(:ids)",
            )
                .bind("c", catalogId)
                .bindArray("ids", Long::class.javaObjectType, batch.toList())
                .map { rs, _ -> rs.getLong("data_file_id") to rs.getBigintListOrNull("split_offsets") }
                .forEach { (id, list) -> offsets[id] = list }
            batch.clear()
            entries = 0
        }
        for ((id, count) in counts) {
            if (batch.isNotEmpty() && (entries + count) * 8 > SPLIT_OFFSET_BATCH_BYTES) read()
            batch += id
            entries += count
        }
        read()
        return files.map { file ->
            val id = file.dataFile.dataFileId
            if (id in counts) file.copy(dataFile = file.dataFile.copy(splitOffsets = offsets[id])) else file
        }
    }

    /** A plan's resolved read target: the catalog, the snapshot read at, and the table alive at it. */
    private data class ScanTarget(
        val cat: CatalogInfo,
        val at: Long,
        val t: TableRow,
    )

    /** [resolveAt], then [resolveTable]. */
    private fun resolve(
        h: Handle,
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence? = null,
    ): ScanTarget {
        val (cat, at) = resolveAt(h, catalog, snapshot, atTimestamp)
        return ScanTarget(
            cat,
            at,
            resolveTable(h, catalog, cat, namespace, table, at, snapshot, atTimestamp, namespaceFence),
        )
    }

    /**
     * Resolve [catalog] and the read target. Same read-target rules as
     * CatalogService.getTable and listFiles: at most one of [snapshot] /
     * [atTimestamp]; an explicit target below the expiry floor is Expired
     * (410); a head read never is.
     */
    private fun resolveAt(
        h: Handle,
        catalog: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Pair<CatalogInfo, Long> {
        val cat =
            CatalogRepo.findByName(h, catalog)
                ?: throw HoglakeException.NotFound("catalog '$catalog'")
        if (snapshot != null && atTimestamp != null) {
            throw HoglakeException.Validation(
                "snapshot and at_timestamp are mutually exclusive; supply at most one",
            )
        }
        val at: Long
        if (atTimestamp != null) {
            at =
                TimeTravelRepo.resolveTimestamp(
                    h, cat.catalogId, TimeTravelRepo.earliestSnapshotId(h, cat.catalogId), atTimestamp,
                )
        } else {
            at = snapshot ?: cat.headSnapshotId
            if (at < 0 || at > cat.headSnapshotId) {
                throw HoglakeException.Validation(
                    "snapshot $at out of range [0, ${cat.headSnapshotId}] for catalog '${cat.name}'",
                )
            }
            if (snapshot != null) {
                val floor = TimeTravelRepo.expiryFloor(h, cat.catalogId)
                if (at < floor.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "snapshot $at is below the expiry floor (earliest retained " +
                            "snapshot is ${floor.earliestSnapshotId}" +
                            "${floor.reachedAtSuffix()}) for catalog '${cat.name}'",
                    )
                }
            }
        }
        return cat to at
    }

    /** The namespace and table alive at [at], which [resolveAt] resolved. */
    private fun resolveTable(
        h: Handle,
        catalog: String,
        cat: CatalogInfo,
        namespace: String,
        table: String,
        at: Long,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence? = null,
    ): TableRow {
        // A pinned plan resolves the namespace incarnation alive at the
        // pin, as CatalogService's pinned reads do.
        val pinned = snapshot != null || atTimestamp != null
        val ns = NamespaceRepo.requireForRead(h, cat, namespace, at, pinned)
        if (namespaceFence != null &&
            (
                ns.namespaceId != namespaceFence.expectedNamespaceId ||
                    ns.containment != namespaceFence.expectedContainment
            )
        ) {
            throw HoglakeException.NotFound(
                "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
            )
        }
        return TableRepo.findAt(h, cat.catalogId, ns.namespaceId, table, at)
            ?: throw HoglakeException.NotFound(
                "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
            )
    }

    /** One row of the plan's file+DV statement as a [ScanFile]. */
    private fun scanFile(rs: ResultSet): ScanFile {
        val specId = rs.getLong("spec_id").let { if (rs.wasNull()) null else it }
        val values =
            rs.getArray("partition_values")?.let { arr ->
                (arr.array as Array<*>).map { it as String? }
            }
        val dataFile =
            DataFile(
                dataFileId = rs.getLong("data_file_id"),
                tableId = rs.getLong("table_id"),
                path = rs.getString("path"),
                fileFormat = rs.getString("file_format"),
                recordCount = rs.getLong("record_count"),
                fileSizeBytes = rs.getLong("file_size_bytes"),
                footerSize = rs.getLong("footer_size").let { if (rs.wasNull()) null else it },
                rowIdStart = rs.getLong("row_id_start"),
                statsState = StatsState.fromWire(rs.getString("stats_state")),
                beginSnapshot = rs.getLong("begin_snapshot"),
                specId = specId,
                partitionValues = values,
                explicitRowIds = rs.getBoolean("explicit_row_ids"),
                splitOffsets = rs.getBigintListOrNull("split_offsets"),
            )
        val dvId = rs.getLong("dv_id")
        val deleteFile =
            if (rs.wasNull()) {
                null
            } else {
                DeleteFile(
                    deleteFileId = dvId,
                    dataFileId = dataFile.dataFileId,
                    path = rs.getString("dv_path"),
                    fileFormat = rs.getString("dv_format"),
                    deleteCount = rs.getLong("dv_delete_count"),
                    fileSizeBytes = rs.getLong("dv_file_size_bytes"),
                    beginSnapshot = rs.getLong("dv_begin_snapshot"),
                )
            }
        return ScanFile(dataFile, deleteFile)
    }

    /**
     * Attach each `provided` file's stats rows, resolved against the
     * columns visible at [at] exactly as GET .../files/{fileId}/stats
     * resolves them (same join, same omissions), so the two surfaces
     * answer identically for the same file and snapshot.
     *
     * One stats query for the whole plan, not one per file
     * ([FileRepo.providedColumnStatsAt]). The attachment is keyed off the
     * plan, not the query: a file the hydrator flips to `provided` between
     * the two statements was `pending` in the plan, and stays stat-less in
     * it rather than contradicting its own stats_state.
     *
     * BOUNDED BEFORE IT IS BUILT. The entry count is provided files x
     * requested visible LEAF columns, and both factors are known here — the plan is
     * already in hand and the column forest is read for the resolution
     * this function performs anyway — so the refusal happens before the
     * stats statement runs and before a row is materialized. It is an
     * UPPER bound, deliberately: it counts the columns a request could
     * match, not the rows stored for them, because a file that shipped
     * statistics for three of its thirty columns cannot be distinguished
     * from one that shipped all thirty without reading the very rows the
     * cap exists to avoid reading. A request refused at 1.02 million
     * possible entries that would have rendered 400,000 real ones is the
     * price, and it is one `stats_fields` list away from being served.
     *
     * The requested ids are intersected with the visible LEAF columns
     * first, so the bound tracks the answer rather than the question:
     * an engine naming ten thousand field ids of which one exists on
     * this table asks for files x 1 entries and is measured as such,
     * and a container's field id is not counted because a container
     * never has a statistics row to return.
     */
    private fun withColumnStats(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        at: Long,
        files: List<ScanFile>,
        request: ColumnStatsRequest,
        pageable: Boolean = true,
    ): List<ScanFile> {
        if (files.none { it.dataFile.statsState == StatsState.PROVIDED }) return files
        val byFieldId = columnsByFieldId(TableRepo.columnsAt(h, catalogId, tableId, at))
        // LEAVES only. list/struct/map nodes carry no values and never
        // have a hog_file_column_stats row (iceberg-federation.md; a
        // commit shipping one for a container's field id is refused by
        // name), so counting them would refuse a request on columns
        // that cannot contribute an entry. A deeply nested table is
        // mostly containers, which is where the difference is large.
        val leafFieldIds = byFieldId.filterValues { (_, column) -> column.children.isEmpty() }.keys
        enforceScanColumnStatsEntryCap(
            files.count { it.dataFile.statsState == StatsState.PROVIDED }.toLong(),
            leafFieldIds,
            request,
            pageable = pageable,
        )
        val rowsByFile =
            FileRepo.providedColumnStatsAt(h, catalogId, tableId, at, request.fieldIds)
        return files.map { file ->
            if (file.dataFile.statsState != StatsState.PROVIDED) return@map file
            val rows = rowsByFile[file.dataFile.dataFileId].orEmpty()
            file.copy(dataFile = file.dataFile.copy(columnStats = resolveColumnStats(rows, byFieldId)))
        }
    }
}

/**
 * Refuse a plan whose `column_stats` array would exceed
 * [ScanService.SCAN_COLUMN_STATS_MAX_ENTRIES] entries, stating the arithmetic
 * and what changes it.
 *
 * THE ARITHMETIC IS `provided files x requested visible leaf
 * columns`, and the message says so, because only one of the two
 * factors is under the caller's control. `stats_fields` divides the
 * second. Nothing in one plan divides the first, so a table whose
 * FILE count alone exceeds the cap cannot reach these statistics at
 * any narrowing — one column still costs one entry per file. That
 * is a real, reachable state (see the spec's 422 text and
 * server/README.md). When [pageable], the caller's way back is
 * `GET .../scan/pages`, whose pages carry the statistics under a
 * per-page bound, and the message names it. A plan that cannot page
 * (a served stream table's scoped plan, which answers whole even on
 * the paged route) is told the honest answer instead: the engine
 * plans without bounds. Naming a route that does not help would send
 * the caller looking for a remedy that is not there.
 *
 * 422 and not 400: the request is well-formed and would have been
 * legal against a smaller table, which is the same line
 * `snapshot`-out-of-range and `stats_fields`-without-`include` sit
 * on. Multiplied in Long, because the product overflows Int well
 * inside what this catalog can hold — roughly 215,000 files at the
 * 10,000-column maximum — and an overflowed product is a cap that
 * passes the requests it exists to refuse.
 */
internal fun enforceScanColumnStatsEntryCap(
    providedFiles: Long,
    visibleLeafFieldIds: Set<Long>,
    request: ScanService.ColumnStatsRequest,
    pageable: Boolean,
) {
    val requested = request.fieldIds
    val columns =
        if (requested == null) {
            visibleLeafFieldIds.size.toLong()
        } else {
            requested.count { it in visibleLeafFieldIds }.toLong()
        }
    val entries = providedFiles * columns
    if (entries > ScanService.SCAN_COLUMN_STATS_MAX_ENTRIES) {
        val narrowed = if (requested == null) "" else " already narrowed by stats_fields;"
        val max = ScanService.SCAN_COLUMN_STATS_MAX_ENTRIES
        val remedy =
            if (pageable) {
                ", or plan it page by page with GET .../scan/pages, whose pages carry column_stats without " +
                    "this cap — one column costs one entry per file, so a table with more than $max files " +
                    "carries column_stats only paged"
            } else {
                " — one column costs one entry per file, so a table with more than $max files cannot carry " +
                    "column_stats at all and must be planned without bounds"
            }
        throw HoglakeException.ColumnStatsCapExceeded(
            "column_stats would carry up to $entries entries ($providedFiles files with statistics " +
                "x $columns requested column(s)), over the maximum $max " +
                "per scan;$narrowed narrow it with stats_fields, naming only the field ids a " +
                "predicate prunes on$remedy",
        )
    }
}
