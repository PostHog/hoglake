package com.posthog.hoglake.service

import com.posthog.hoglake.compaction.CompactionGrouping
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionListing
import com.posthog.hoglake.model.PartitionSpecSummary
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.SpecRepo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.TierTotalsRepo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked

/**
 * `GET /v1/catalogs/{c}/namespaces/{n}/tables/{t}/partitions` — the
 * console's partitions tab.
 *
 * WHAT IT COSTS, and why it is allowed to exist: nothing on the write
 * path and nothing on the manifest. The measures come from
 * `hog_maintenance_summary_tier`, which `MaintenanceSummarySampler`
 * fills one bounded page at a time in the background, so a request is
 * ONE indexed read of the published generation's rows for one table
 * (the V22 index `hog_maintenance_summary_tier_table` serves
 * `catalog_id, generation, table_id`; the primary key's `bucket_key` is
 * a SHA-256 and carries no table locality), plus two small lookups for
 * partition-field labels. Read-only, one REPEATABLE READ MVCC snapshot,
 * no locks — it never blocks a writer, and it takes no per-catalog lock
 * of any kind.
 *
 * THE BOUND ON THE MATERIALISED SET is the reason sorting, filtering and
 * paging happen in Kotlin rather than in SQL. A table's group count is
 * `partitions x spec versions` — not files, not rows — because the
 * sampler has already collapsed the manifest into one row per
 * `(table, spec, values)`. The ops shape hoglake is built for (coarse
 * months-by-team partitioning) puts that in the hundreds; a table that
 * partitions by day and has run for a decade with three spec revisions
 * is still under 11,000. So the service reads the whole set for the one
 * table and finishes the job in memory, which is what lets the
 * `partition` sort order by DECODED values (`2026-09-17`, not `20713`)
 * and the filter match the string the operator is looking at. Neither is
 * expressible as an ORDER BY or a LIKE over the stored `text[]`.
 *
 * MEASURED: the 5,000-group fixture in
 * `PartitionListingServiceIntegrationTest` — 5,000 buckets for the
 * table inside a published generation of 25,000 (five such tables) —
 * lists a 100-row page in 12.5 ms, decode, sort and paging included,
 * against the 200 ms budget that test gates on (PG 18 in
 * Testcontainers, warm, serial). A table that outgrows the bound
 * degrades in latency, not in correctness; the fix then is a keyset
 * over the stored columns with decoded sorting refused, not a bigger
 * page.
 *
 * SEMANTICS:
 *  - The sample is at the sampler's snapshot, which the response states.
 *    No `snapshot`/`at_timestamp`: see [PartitionListing].
 *  - The table must be LIVE (invariant 11) — a dropped table 404s, and
 *    the sampler skips its rows by key range anyway.
 *  - A catalog with no usable published sample answers 200 with
 *    `sampled_at: null` and no partitions. "Not measured yet" is not
 *    "no partitions", and it is not a 404 either: the table is there.
 *  - A sample computed under a different compaction policy than the one
 *    running now is treated as absent, exactly as `/stats/partitions`
 *    does — its `debt_score` would answer a question nobody asked.
 */
class PartitionListingService(
    private val jdbi: Jdbi,
    /** Compaction target size, which is also the small-file threshold (strict <). */
    private val smallFileThresholdBytes: Long,
    private val minInputFiles: Int = CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    private val maxInputFiles: Int = CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
) : PartitionListingBackend {
    /**
     * Sortable columns. `PARTITION` sorts on the decoded value tuple
     * (nulls first, raw as the tiebreak) and defaults to ascending; every
     * measure defaults to DESCENDING, because "which partition has the
     * most debt" is the question a measure column is clicked to answer.
     */
    enum class SortColumn(val wire: String, val descendingByDefault: Boolean) {
        PARTITION("partition", false),
        FILES("files", true),
        SMALL_FILES("small_files", true),
        DEBT("debt", true),
        TOTAL_SIZE("total_size", true),
        AVG_SIZE("avg_size", true),
        DVS("dvs", true),
        ROWS("rows", true),
        LAST_WRITTEN("last_written", true),
        ;

        companion object {
            fun fromWire(s: String): SortColumn? = entries.firstOrNull { it.wire == s }
        }
    }

    /**
     * One `filter=<key_index>:<text>` clause. [text] is matched
     * case-insensitively as a PREFIX of the decoded value, so
     * `0:2026-09` selects every day in September under a day transform;
     * an EMPTY [text] means "the null value", which no prefix could
     * otherwise address.
     */
    data class Filter(val keyIndex: Int, val text: String)

    override fun listPartitions(
        catalog: String,
        namespace: String,
        table: String,
        sort: SortColumn,
        desc: Boolean?,
        limit: Int,
        offset: Int,
        filters: List<Filter>,
        allowedTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
    ): PartitionListing {
        val cappedLimit = PartitionListingCodec.validateListingParams(limit, offset)
        val descending = desc ?: sort.descendingByDefault

        // ONLY THE READ IS IN THE TRANSACTION. Decoding, filtering,
        // sorting and paging are CPU over a materialised list, and a
        // pool connection held across them is a connection no commit
        // can have — at the cap below that is tens of milliseconds of
        // pinned pool per request for work the database is not doing.
        val read =
            jdbi.inTransactionUnchecked { h ->
                read(h, catalog, namespace, table, filters, allowedTableUuids, namespaceFence)
            }

        val fieldsBySpec =
            read.labels.entries
                .filter { (key, _) -> key.first == read.tableId }
                .associate { (key, value) -> key.second to value }
        return PartitionListingCodec.assembleListing(
            rows = read.rows,
            fieldsBySpec = fieldsBySpec,
            measured = read.measured,
            spec = read.spec,
            sampledAt = read.sampledAt,
            sampleStarted = read.sampleStarted,
            sampledSnapshotId = read.sampledSnapshotId,
            tableUuid = read.tableUuid,
            filters = filters,
            sort = sort,
            descending = descending,
            offset = offset,
            cappedLimit = cappedLimit,
        )
    }

    /**
     * Everything one request reads, and nothing it computes. With no
     * usable sample the three sample fields are null and [rows] is
     * empty — the warm-up state, which still carries the SPEC, because
     * that comes from the catalog rather than from the sample and the
     * console builds its filter boxes from it.
     */
    private class Read(
        val tableId: Long,
        val tableUuid: java.util.UUID,
        val spec: PartitionSpecSummary?,
        val labels: Map<Pair<Long, Long>, List<PartitionFieldLabels.Field>>,
        val sampledAt: java.time.Instant?,
        val sampleStarted: java.time.Instant?,
        val sampledSnapshotId: Long?,
        /** Whether the published generation's V22 measures can be reported. */
        val measured: Boolean,
        val rows: List<PartitionListingCodec.RawGroup>,
    )

    /**
     * Resolve the names, the published sample and the table's buckets in
     * one REPEATABLE READ READ ONLY snapshot.
     */
    private fun read(
        h: Handle,
        catalog: String,
        namespace: String,
        table: String,
        filters: List<Filter>,
        allowedTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
    ): Read {
        // First statement of the transaction: one consistent read-only
        // MVCC snapshot for every query below.
        h.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        val cat = CatalogRepo.require(h, catalog)
        val ns =
            NamespaceRepo.findLiveByName(h, cat.catalogId, namespace)
                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        namespaceFence?.checkRead(ns) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
        val t =
            TableRepo.findLive(h, cat.catalogId, ns.namespaceId, table)
                ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
        // Authorize append-only table callers before filter validation,
        // sample reads, group limits, or in-memory sorting.
        if (allowedTableUuids != null && t.tableUuid.toString() !in allowedTableUuids) {
            throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'", auditAt = "append_table")
        }

        val headSpec = SpecRepo.specAt(h, cat.catalogId, t.tableId, cat.headSnapshotId)
        val arity = headSpec?.fields?.size ?: 0
        PartitionListingCodec.validateFilterKeys(filters, arity, "${ns.name}.${t.name}")

        val published =
            MaintenanceSummarySampler.read(h, listOf(cat.catalogId))[cat.catalogId]
                ?.takeIf {
                    // Only a sample computed under the policy running
                    // NOW is usable — see MaintenanceStatusService.
                    it.sample.targetBytes == smallFileThresholdBytes &&
                        it.sample.minInputFiles == minInputFiles &&
                        it.sample.maxInputFiles == maxInputFiles
                }
        val labels = PartitionFieldLabels.fields(h, cat.catalogId, listOf(t.tableId))
        val spec = headSpec?.let { PartitionListingCodec.summarizeSpec(it, labels[t.tableId to it.specId].orEmpty()) }
        if (published == null) {
            return Read(
                tableId = t.tableId,
                tableUuid = t.tableUuid,
                spec = spec,
                labels = labels,
                sampledAt = null,
                sampleStarted = null,
                sampledSnapshotId = null,
                measured = false,
                rows = emptyList(),
            )
        }
        // THE CAP IS THE READ'S OWN LIMIT, one past it. A pre-count
        // would be the SAME scan and the SAME aggregation run twice
        // (identical FROM/JOIN/WHERE/GROUP BY), not the extra index
        // descent an earlier draft of this comment claimed; bounding
        // the read costs nothing and makes the guarantee structural —
        // at most MAX_GROUPS + 1 rows ever reach the JVM.
        val rows = groupRows(h, cat.catalogId, t.tableId)
        if (rows.size > MAX_GROUPS) {
            // NO ADVICE TO FILTER. `filter` is applied in Kotlin, after
            // this read, so it cannot lower the row count and a caller
            // who followed that advice would get the identical refusal
            // forever. Point at the endpoint that CAN answer instead.
            throw HoglakeException.Validation(
                "table '${ns.name}.${t.name}' has more than $MAX_GROUPS sampled partition groups; " +
                    "this listing decodes, sorts and pages them in memory and refuses above that. " +
                    "A 'filter' does not help (it is applied after the read). Use " +
                    "GET /v1/catalogs/{catalog}/stats/partitions for the catalog-wide ranking.",
            )
        }
        return Read(
            tableId = t.tableId,
            tableUuid = t.tableUuid,
            spec = spec,
            labels = labels,
            sampledAt = published.sampledAt,
            sampleStarted = published.sample.startedAt,
            sampledSnapshotId = published.sample.snapshotId,
            measured = measuresPublished(h, cat.catalogId),
            rows = rows,
        )
    }

    private fun measuresPublished(
        h: Handle,
        catalogId: Long,
    ): Boolean =
        h.createQuery(
            """
            SELECT measures_generation = published_generation
            FROM hog_maintenance_summary WHERE catalog_id = :catalogId
            """,
        ).bind("catalogId", catalogId).mapTo(Boolean::class.javaObjectType).findOne().orElse(false)

    // ---- the one statement -------------------------------------------------

    /**
     * The published generation's buckets for ONE table, collapsed to one
     * row per `(spec_id, partition_values)` — the same grouping and the
     * same measures as `PartitionStatsService.groupRows`, narrowed from
     * the catalog to a table and widened by the two V22 columns.
     *
     * `max(newest_begin_snapshot)` skips nulls, so a generation half
     * written by a pre-V22 sampler reports the newest snapshot it DID
     * measure rather than dropping the group's whole measurement.
     */
    private fun groupRows(
        h: Handle,
        catalogId: Long,
        tableId: Long,
    ): List<PartitionListingCodec.RawGroup> =
        h.createQuery(GROUP_ROWS_SQL)
            .bind("catalogId", catalogId)
            .bind("tableId", tableId)
            .map { rs, _ ->
                PartitionListingCodec.RawGroup(
                    specId = rs.getObject("spec_id")?.let { (it as Number).toLong() },
                    values =
                        (rs.getArray("partition_values")?.array as? Array<*>)
                            ?.map { it as String? } ?: emptyList(),
                    fileCount = rs.getLong("file_count"),
                    smallFileCount = rs.getLong("small_file_count"),
                    totalBytes = rs.getLong("total_bytes"),
                    smallFileBytes = rs.getLong("small_file_bytes"),
                    dvCount = rs.getLong("dv_count"),
                    debtScore = rs.getLong("debt_score"),
                    recordCount = rs.getLong("record_count"),
                    newestBeginSnapshot = rs.getObject("newest_begin_snapshot")?.let { (it as Number).toLong() },
                )
            }
            .list()

    companion object {
        /** Default page size when no `limit` is supplied. */
        const val DEFAULT_LIMIT = 100

        /** Hard cap on `limit`. */
        const val MAX_LIMIT = 1000

        /**
         * The most groups one request will materialise, over ALL pages.
         *
         * The design reads the table's whole group set and decodes,
         * filters, sorts and pages it in memory (see the class KDoc), so
         * the memory a request costs is set by the TABLE, not by
         * `limit`. At roughly 400-700 bytes of live objects per group,
         * 50,000 is ~20-35 MB for one request — already generous against
         * gigahog-prod-us's ~3.5k live tier rows for a whole catalog,
         * and still an order of magnitude under what a pool's worth of
         * concurrent requests could survive. It is enforced as the
         * READ's own `LIMIT MAX_GROUPS + 1`, so the bound is structural
         * — no request can materialise more than that, whatever the
         * table holds — and past it the listing refuses with a 422
         * rather than paging a heap dump. The refusal does NOT suggest
         * a filter: filters run in Kotlin after this read.
         */
        const val MAX_GROUPS = 50_000L

        /**
         * The read's bound, one past the cap so "over it" is
         * distinguishable from "exactly at it". Interpolated rather
         * than bound because it is a compile-time constant of this
         * class and `GROUP_ROWS_SQL` is `const` — no value from a
         * request reaches the SQL (invariant 9).
         */
        private const val MAX_GROUPS_PLUS_ONE = MAX_GROUPS + 1

        /**
         * The listing's one aggregation, `internal` so the V22 migration
         * test can EXPLAIN the statement the service actually issues
         * rather than a restatement of it (AGENTS.md: an index proves
         * itself against the query it serves).
         */
        internal const val GROUP_ROWS_SQL = """
            SELECT p.spec_id, p.partition_values,
                   sum(p.file_count) AS file_count,
                   sum(p.small_count) AS small_file_count,
                   sum(p.total_bytes) AS total_bytes,
                   sum(p.small_bytes) AS small_file_bytes,
                   sum(p.dv_count) AS dv_count,
                   sum(p.selected) AS debt_score,
                   sum(p.record_count) AS record_count,
                   max(p.newest_begin_snapshot) AS newest_begin_snapshot
            FROM hog_maintenance_summary_tier p
            ${TierTotalsRepo.PUBLISHED_GENERATION_JOIN}
            WHERE p.catalog_id = :catalogId AND p.table_id = :tableId
            GROUP BY p.spec_id, p.partition_values
            LIMIT $MAX_GROUPS_PLUS_ONE
            """
    }
}
