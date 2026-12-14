package com.posthog.hoglake.service

import com.posthog.hoglake.compaction.CompactionGrouping
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionDebt
import com.posthog.hoglake.model.PartitionStatsReport
import com.posthog.hoglake.model.PartitionValue
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.TierTotalsRepo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import java.util.UUID

/**
 * GET /v1/catalogs/{catalog}/stats/partitions — leaf partitions ranked
 * by compaction debt, for the operator question "how un-compacted is
 * each partition" (the coarse months-by-team ops model makes leaf
 * partitions few and large, so a full ranking is cheap and primary).
 *
 * Semantics:
 *  - LIVE files only: visible at head under the invariant-6 predicate
 *    (begin_snapshot <= head AND (end_snapshot IS NULL OR head <
 *    end_snapshot)), on live tables in live namespaces — dropped
 *    tables never appear.
 *  - Grouped by (table, spec_id, partition value tuple). Files written
 *    under an older spec than the table's current one group under
 *    THEIR spec_id; an unpartitioned table (or the pre-spec vintage of
 *    a later-partitioned one) is one group with a null spec and empty
 *    partition values.
 *  - "Small" = file_size_bytes < [smallFileThresholdBytes], the SAME
 *    strict-less-than CompactionService applies to candidate inputs
 *    (App wires both from Config.compactionTargetBytes). debt_score is
 *    the ACTIONABLE debt under the one-pass planner
 *    (CompactionGrouping): count only files the planner would put in a
 *    group — bin-packed BY SIZE to the target or the fan-in cap,
 *    trailing remainder included, and only where the group clears its
 *    scaled minimum. A group under that minimum keeps its files in
 *    small_file_count and contributes no debt. The execution budget
 *    limits work per run, not reported backlog.
 *
 *    EXACT for scalar tables, sorted or not — since hoglake#134 a
 *    sorted group packs to the byte target like any other (the rewrite
 *    is an external merge sort; there is no row ceiling to mirror) —
 *    and OVER-REPORTING for two cases the sampler cannot see:
 *      - VARIANT tables, which CompactionService does not plan unless
 *        HOGLAKE_COMPACTION_VARIANT is on for the catalog, and then
 *        refuses any group holding a file in another variant layout
 *        than the declared one (VariantLayoutMismatchException).
 *      - Sorted groups the planner refuses on the rewrite's budgets
 *        (spill_budget_exceeded, merge_budget_exceeded). Both are
 *        configuration against the byte target and per-table (the
 *        schema's leaf count, the live sort spec), and the sampler's
 *        scan walks every table of a catalog with no schema in hand.
 *    Read a variant table's debt, or a sorted table's while those
 *    counters are nonzero, as an upper bound.
 *  - dv_count counts live DVs over the group's files (at most one per
 *    file by the unique partial index).
 *  - Ordered by debt_score desc, ties by small_file_bytes desc, then a
 *    stable name/spec/values tiebreak.
 *
 * One aggregation statement per request (no per-table loop), plus one
 * bounded lookup for partition-field display names. Read-only, one
 * REPEATABLE READ MVCC snapshot, no locks — never blocks writers.
 */
class PartitionStatsService(
    private val jdbi: Jdbi,
    /** Compaction target size, which is also the small-file threshold (strict <). */
    private val smallFileThresholdBytes: Long,
    private val minInputFiles: Int = CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    private val maxInputFiles: Int = CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
) : PartitionStatsBackend {
    override fun partitionStats(
        catalog: String,
        namespace: String?,
        table: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
    ): PartitionStatsReport {
        if (table != null && namespace == null) {
            throw HoglakeException.Validation("'table' filter requires 'namespace'")
        }
        if (limit <= 0) {
            throw HoglakeException.Validation("limit must be positive (got $limit)")
        }
        val cappedLimit = limit.coerceAtMost(MAX_LIMIT)
        return jdbi.inTransactionUnchecked { h ->
            // First statement of the transaction: one consistent
            // read-only MVCC snapshot for both queries below.
            h.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            val cat = CatalogRepo.require(h, catalog)
            // Resolved by fold here, and filtered below by the resolved ids,
            // so `events` ranks the partitions of `Events`.
            val ns =
                namespace?.let {
                    NamespaceRepo.findLiveByName(h, cat.catalogId, it)
                        ?: throw HoglakeException.NotFound(
                            "namespace '$namespace' in catalog '$catalog'",
                        )
                }
            if (ns != null && namespaceFence != null) {
                namespaceFence.checkRead(ns) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
            }
            val t =
                if (ns != null && table != null) {
                    TableRepo.findLive(h, cat.catalogId, ns.namespaceId, table)
                        ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                } else {
                    null
                }
            val published =
                MaintenanceSummarySampler.read(h, listOf(cat.catalogId))[cat.catalogId]
                    ?.takeIf {
                        // Only a sample computed under the policy running
                        // NOW is usable — see MaintenanceStatusService.
                        it.sample.targetBytes == smallFileThresholdBytes &&
                            it.sample.minInputFiles == minInputFiles &&
                            it.sample.maxInputFiles == maxInputFiles
                    }
            val rows =
                if (published == null) {
                    emptyList()
                } else {
                    groupRows(
                        h,
                        cat.catalogId,
                        cat.headSnapshotId,
                        ns?.namespaceId,
                        t?.tableId,
                        cappedLimit,
                    )
                }
            val fieldNames = partitionFieldNames(h, cat.catalogId, rows.map { it.tableId }.distinct())
            PartitionStatsReport(
                partitions = rows.map { it.toDebt(fieldNames) },
                truncated = (rows.firstOrNull()?.totalGroups ?: 0L) > cappedLimit,
                staleSpecGroups = rows.firstOrNull()?.staleSpecGroups ?: 0L,
                smallFileThresholdBytes = smallFileThresholdBytes,
                sampledAt = published?.sampledAt,
            )
        }
    }

    // ---- the aggregation ---------------------------------------------------

    private data class GroupRow(
        val namespace: String,
        val table: String,
        val tableUuid: UUID,
        val tableId: Long,
        val specId: Long?,
        val values: List<String?>?,
        val fileCount: Long,
        val smallFileCount: Long,
        val totalBytes: Long,
        val smallFileBytes: Long,
        val dvCount: Long,
        /** Actionable debt from the per-bucket sub-aggregation (SQL-computed). */
        val debtScore: Long,
        val totalGroups: Long,
        val staleSpecGroups: Long,
    ) {
        fun toDebt(fieldNames: Map<Pair<Long, Long>, List<String>>): PartitionDebt {
            val names = specId?.let { fieldNames[tableId to it] } ?: emptyList()
            return PartitionDebt(
                namespace = namespace,
                table = table,
                tableUuid = tableUuid,
                partitionValues =
                    (values ?: emptyList()).mapIndexed { i, value ->
                        PartitionValue(names.getOrElse(i) { "key_$i" }, value)
                    },
                specId = specId,
                fileCount = fileCount,
                smallFileCount = smallFileCount,
                totalBytes = totalBytes,
                smallFileBytes = smallFileBytes,
                avgFileBytes = if (fileCount > 0) totalBytes / fileCount else 0,
                dvCount = dvCount,
                debtScore = debtScore,
            )
        }
    }

    /**
     * The one aggregation: live files -> (table, spec, values) groups
     * with debt aggregates, window totals for truncation and the
     * stale-spec count, ordered and limited in SQL. The optional
     * name filters are static SQL fragments chosen here — every value
     * rides a bind (invariant 9).
     */
    private fun groupRows(
        h: Handle,
        catalogId: Long,
        head: Long,
        namespaceId: Long?,
        tableId: Long?,
        limit: Int,
    ): List<GroupRow> {
        val namespaceFilter = if (namespaceId != null) "AND ns.namespace_id = :namespaceId" else ""
        val tableFilter = if (tableId != null) "AND t.table_id = :tableId" else ""
        val query =
            h.createQuery(
                """
                WITH sampled AS (
                    SELECT p.table_id, p.spec_id, p.partition_values,
                           sum(p.file_count) AS file_count, sum(p.small_count) AS small_file_count,
                           sum(p.total_bytes) AS total_bytes, sum(p.small_bytes) AS small_file_bytes,
                           sum(p.dv_count) AS dv_count, sum(p.selected) AS debt_score
                    FROM hog_maintenance_summary_tier p
                    ${TierTotalsRepo.PUBLISHED_GENERATION_JOIN}
                    WHERE p.catalog_id = :catalogId
                    GROUP BY p.table_id, p.spec_id, p.partition_values
                ),
                groups AS (
                    SELECT f.*, ns.name AS namespace, tv.name AS table_name, t.table_uuid
                    FROM sampled f
                    JOIN hog_table t
                      ON t.catalog_id = :catalogId AND t.table_id = f.table_id
                    JOIN hog_table_version tv
                      ON tv.catalog_id = :catalogId AND tv.table_id = f.table_id
                     AND tv.begin_snapshot <= :head
                     AND (tv.end_snapshot IS NULL OR :head < tv.end_snapshot)
                    JOIN hog_namespace ns
                      ON ns.catalog_id = :catalogId AND ns.namespace_id = tv.namespace_id
                    WHERE t.dropped_snapshot IS NULL
                      AND NOT ns.dropped
                      $namespaceFilter
                      $tableFilter
                ),
                current_spec AS (
                    SELECT ps.table_id, max(ps.spec_id) AS spec_id
                    FROM hog_partition_spec ps
                    WHERE ps.catalog_id = :catalogId
                      AND ps.begin_snapshot <= :head
                      AND (ps.end_snapshot IS NULL OR :head < ps.end_snapshot)
                    GROUP BY ps.table_id
                )
                SELECT g.*,
                       count(*) OVER () AS total_groups,
                       count(*) FILTER (WHERE g.spec_id IS DISTINCT FROM cs.spec_id)
                           OVER () AS stale_spec_groups
                FROM groups g
                LEFT JOIN current_spec cs ON cs.table_id = g.table_id
                ORDER BY debt_score DESC, small_file_bytes DESC,
                         namespace, table_name, spec_id NULLS FIRST, partition_values
                LIMIT :limit
                """,
            )
                .bind("catalogId", catalogId)
                .bind("head", head)
                .bind("limit", limit)
        if (namespaceId != null) query.bind("namespaceId", namespaceId)
        if (tableId != null) query.bind("tableId", tableId)
        return query
            .map { rs, _ ->
                GroupRow(
                    namespace = rs.getString("namespace"),
                    table = rs.getString("table_name"),
                    tableUuid = rs.getObject("table_uuid") as UUID,
                    tableId = rs.getLong("table_id"),
                    specId = rs.getObject("spec_id")?.let { (it as Number).toLong() },
                    values =
                        (rs.getArray("partition_values")?.array as? Array<*>)
                            ?.map { it as String? },
                    fileCount = rs.getLong("file_count"),
                    smallFileCount = rs.getLong("small_file_count"),
                    totalBytes = rs.getLong("total_bytes"),
                    smallFileBytes = rs.getLong("small_file_bytes"),
                    dvCount = rs.getLong("dv_count"),
                    debtScore = rs.getLong("debt_score"),
                    totalGroups = rs.getLong("total_groups"),
                    staleSpecGroups = rs.getLong("stale_spec_groups"),
                )
            }
            .list()
    }

    // ---- partition-field display names ---------------------------------------

    /**
     * (table_id, spec_id) -> field display names in key_index order.
     * Shared with the per-table partitions listing — see
     * [PartitionFieldLabels], which also carries the transforms that
     * listing decodes with.
     */
    private fun partitionFieldNames(
        h: Handle,
        catalogId: Long,
        tableIds: List<Long>,
    ): Map<Pair<Long, Long>, List<String>> = PartitionFieldLabels.names(h, catalogId, tableIds)

    companion object {
        /** Default page size when no `limit` is supplied. */
        const val DEFAULT_LIMIT = 50

        /** Hard cap on `limit`. */
        const val MAX_LIMIT = 500
    }
}
