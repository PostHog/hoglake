package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.PartitionDebt
import com.posthog.hoglake.model.PartitionGroup
import com.posthog.hoglake.model.PartitionListing
import com.posthog.hoglake.model.PartitionListingValue
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.PartitionSpecField
import com.posthog.hoglake.model.PartitionSpecSummary
import com.posthog.hoglake.model.PartitionValue
import com.posthog.hoglake.model.PartitionValueDecoding
import java.time.Instant
import java.util.UUID

/**
 * Shared partition listing & stats domain logic used by both PostgreSQL
 * ([PartitionListingService], [PartitionStatsService]) and Hoglite
 * ([com.posthog.hoglake.hoglite.HoglitePartitions]).
 *
 * Owns request validation, spec summary building, partition value decoding,
 * prefix/null filtering, stable sorting, pagination, and [PartitionDebt] assembly.
 */
internal object PartitionListingCodec {
    /** Raw pre-decoded group row produced by a backend's partition query or manifest walk. */
    data class RawGroup(
        val specId: Long?,
        val values: List<String?>,
        val fileCount: Long,
        val smallFileCount: Long,
        val totalBytes: Long,
        val smallFileBytes: Long,
        val dvCount: Long,
        val debtScore: Long,
        val recordCount: Long,
        val newestBeginSnapshot: Long?,
    )

    private class DecodedGroup(
        val specId: Long?,
        val group: PartitionGroup,
    ) {
        /** Cached (decoded, raw) tuple so comparator avoids repeated allocations. */
        val sortKey: List<Pair<String?, String?>> = group.values.map { it.decoded to it.raw }

        /**
         * Match all filters against this group's partition values.
         *
         * A group lacking `f.keyIndex` (e.g. an unpartitioned or lower-arity spec group)
         * matches nothing — even an empty-text null filter (`k:`) — so missing keys are
         * never conflated with explicit NULL partition values.
         */
        fun matches(filters: List<PartitionListingService.Filter>): Boolean =
            filters.all { f ->
                val value = group.values.getOrNull(f.keyIndex) ?: return@all false
                if (f.text.isEmpty()) {
                    value.decoded == null
                } else {
                    value.decoded != null && value.decoded.startsWith(f.text, ignoreCase = true)
                }
            }
    }

    fun validateListingParams(
        limit: Int,
        offset: Int,
    ): Int {
        if (limit <= 0) throw HoglakeException.Validation("limit must be positive (got $limit)")
        if (offset < 0) throw HoglakeException.Validation("offset must be >= 0 (got $offset)")
        return limit.coerceAtMost(PartitionListingService.MAX_LIMIT)
    }

    fun validateFilterKeys(
        filters: List<PartitionListingService.Filter>,
        arity: Int,
        tableLabel: String,
    ) {
        filters.firstOrNull { it.keyIndex < 0 || it.keyIndex >= arity }?.let {
            throw HoglakeException.Validation(
                "partition key_index ${it.keyIndex} is out of range for table '$tableLabel' ($arity partition keys)",
            )
        }
    }

    fun validateStatsParams(
        namespace: String?,
        table: String?,
        limit: Int,
    ): Int {
        if (table != null && namespace == null) {
            throw HoglakeException.Validation("'table' filter requires 'namespace'")
        }
        if (limit <= 0) {
            throw HoglakeException.Validation("limit must be positive (got $limit)")
        }
        return limit.coerceAtMost(PartitionStatsService.MAX_LIMIT)
    }

    fun summarizeSpec(
        spec: PartitionSpec,
        fields: List<PartitionFieldLabels.Field>,
    ): PartitionSpecSummary =
        PartitionSpecSummary(
            specId = spec.specId,
            fields =
                spec.fields.mapIndexed { i, f ->
                    PartitionSpecField(
                        field = fields.getOrNull(i)?.name ?: "key_$i",
                        transform = f.transform.wire,
                        transformParam = f.transformParam,
                        sourceFieldId = f.sourceFieldId,
                    )
                },
        )

    fun buildDebt(
        namespace: String,
        table: String,
        tableUuid: UUID,
        specId: Long?,
        values: List<String?>?,
        fieldNames: List<String>,
        fileCount: Long,
        smallFileCount: Long,
        totalBytes: Long,
        smallFileBytes: Long,
        dvCount: Long,
        debtScore: Long,
    ): PartitionDebt =
        PartitionDebt(
            namespace = namespace,
            table = table,
            tableUuid = tableUuid,
            partitionValues =
                values.orEmpty().mapIndexed { i, value ->
                    PartitionValue(fieldNames.getOrElse(i) { "key_$i" }, value)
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

    fun assembleListing(
        rows: List<RawGroup>,
        fieldsBySpec: Map<Long, List<PartitionFieldLabels.Field>>,
        measured: Boolean,
        spec: PartitionSpecSummary?,
        sampledAt: Instant?,
        sampleStarted: Instant?,
        sampledSnapshotId: Long?,
        tableUuid: UUID,
        filters: List<PartitionListingService.Filter>,
        sort: PartitionListingService.SortColumn,
        descending: Boolean,
        offset: Int,
        cappedLimit: Int,
    ): PartitionListing {
        val decoded =
            rows.map { row ->
                val fields = row.specId?.let { fieldsBySpec[it] }.orEmpty()
                val values =
                    row.values.mapIndexed { i, raw ->
                        val f = fields.getOrNull(i)
                        PartitionListingValue(
                            field = f?.name ?: "key_$i",
                            raw = raw,
                            decoded =
                                PartitionValueDecoding.decode(
                                    f?.transform ?: "identity",
                                    raw,
                                    f?.transformParam,
                                ),
                        )
                    }
                DecodedGroup(
                    specId = row.specId,
                    group =
                        PartitionGroup(
                            specId = row.specId,
                            values = values,
                            fileCount = row.fileCount,
                            smallFileCount = row.smallFileCount,
                            totalBytes = row.totalBytes,
                            smallFileBytes = row.smallFileBytes,
                            avgFileBytes = if (row.fileCount > 0) row.totalBytes / row.fileCount else 0,
                            dvCount = row.dvCount,
                            debtScore = row.debtScore,
                            // Gate both V22 measures at generation scope, never row-by-row: a newer
                            // sampler finishing a generation started by an older one can leave rows
                            // with a non-null newestBeginSnapshot beside an undercounted recordCount.
                            recordCount = if (measured) row.recordCount else null,
                            lastWrittenSnapshot = if (measured) row.newestBeginSnapshot else null,
                        ),
                )
            }
        val matching = decoded.filter { it.matches(filters) }
        val ordered = matching.sortedWith(comparator(sort, descending))
        return PartitionListing(
            sampledAt = sampledAt,
            sampleStarted = sampleStarted,
            sampledSnapshotId = sampledSnapshotId,
            spec = spec,
            total = matching.size,
            staleSpecGroups = matching.count { it.specId != spec?.specId },
            partitions = ordered.drop(offset).take(cappedLimit).map { it.group },
            tableUuid = tableUuid,
        )
    }

    private fun comparator(
        sort: PartitionListingService.SortColumn,
        descending: Boolean,
    ): Comparator<DecodedGroup> {
        val tuple = Comparator<DecodedGroup> { a, b -> compareTuples(a.sortKey, b.sortKey) }
        if (sort == PartitionListingService.SortColumn.PARTITION) {
            return if (descending) tuple.reversed() else tuple
        }
        // A NULL measure (ROWS / LAST_WRITTEN when `measured == false`) is all-or-nothing per
        // response because `measured` is gated at generation scope above, so no nulls-last arm
        // is needed: every group maps to 0L and ties break deterministically by partition tuple.
        val measure =
            Comparator<DecodedGroup> { a, b ->
                val x = measureOf(sort, a) ?: 0L
                val y = measureOf(sort, b) ?: 0L
                if (descending) y.compareTo(x) else x.compareTo(y)
            }
        return measure.thenComparing(tuple)
    }

    private fun measureOf(
        sort: PartitionListingService.SortColumn,
        d: DecodedGroup,
    ): Long? =
        when (sort) {
            PartitionListingService.SortColumn.PARTITION -> null
            PartitionListingService.SortColumn.FILES -> d.group.fileCount
            PartitionListingService.SortColumn.SMALL_FILES -> d.group.smallFileCount
            PartitionListingService.SortColumn.DEBT -> d.group.debtScore
            PartitionListingService.SortColumn.TOTAL_SIZE -> d.group.totalBytes
            PartitionListingService.SortColumn.AVG_SIZE -> d.group.avgFileBytes
            PartitionListingService.SortColumn.DVS -> d.group.dvCount
            PartitionListingService.SortColumn.ROWS -> d.group.recordCount
            PartitionListingService.SortColumn.LAST_WRITTEN -> d.group.lastWrittenSnapshot
        }

    /** Element-wise, nulls first; the shorter tuple sorts first on a tie. */
    private fun compareTuples(
        a: List<Pair<String?, String?>>,
        b: List<Pair<String?, String?>>,
    ): Int {
        for (i in 0 until minOf(a.size, b.size)) {
            val c = compareValue(a[i].first, b[i].first)
            if (c != 0) return c
            val r = compareValue(a[i].second, b[i].second)
            if (r != 0) return r
        }
        return a.size.compareTo(b.size)
    }

    private fun compareValue(
        a: String?,
        b: String?,
    ): Int =
        when {
            a == null && b == null -> 0
            a == null -> -1
            b == null -> 1
            else -> a.compareTo(b)
        }
}
