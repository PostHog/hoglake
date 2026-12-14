package com.posthog.hoglake.hydrator

import com.posthog.hoglake.model.SplitOffsets
import org.apache.parquet.hadoop.metadata.ParquetMetadata

/** Outcome of resolving one pending file's parquet footer against catalog metadata. */
internal sealed interface FooterResolution {
    /** Footer row count disagreed with the registered `record_count`; file must be marked failed. */
    data class RegistrationMismatch(
        val missingFieldIds: Boolean,
        val footerRows: Long,
        val expectedRows: Long,
    ) : FooterResolution

    /** Footer parsed and matched registration; ready to persist stats, split offsets, and flags. */
    data class Resolved(
        val missingFieldIds: Boolean,
        val columns: List<CatalogColumn>,
        val aggs: List<FooterStats.ColumnAgg>,
        val mismatch: String?,
        val belowFloor: Boolean,
        val splitOffsets: List<Long>?,
    ) : FooterResolution
}

/**
 * Shared per-file footer hydration pipeline used by both PostgreSQL ([Hydrator])
 * and Hoglite ([com.posthog.hoglake.hoglite.HogliteHydrator]).
 *
 * Enforces one single source of truth for:
 *  - field-id presence audit ([FooterStats.missingFieldIds]),
 *  - footer vs registered record-count check,
 *  - column binding choice (field-id live schema vs name-based begin-snapshot schema),
 *  - per-column footer aggregation ([FooterStats.aggregate]),
 *  - object-prefix proof ([Hydrator.prefixMismatch]) ahead of the size floor,
 *  - size-floor stats skip (`fileSizeBytes < minFileBytes`),
 *  - row-group split offsets ([FooterSplitOffsets.of]).
 */
internal object FooterHydration {
    fun resolve(
        footer: ParquetMetadata,
        path: String,
        recordCount: Long,
        fileSizeBytes: Long,
        minFileBytes: Long,
        maxSplitOffsetRowGroups: Int = SplitOffsets.MAX_ROW_GROUPS,
        prefixFieldId: Long?,
        loadPrefixValue: (Long) -> String?,
        loadColumns: (usesFieldIds: Boolean) -> List<CatalogColumn>,
    ): FooterResolution {
        val schema = footer.fileMetaData.schema
        val missingFieldIds = FooterStats.missingFieldIds(schema)
        val footerRows = footer.blocks.sumOf { it.rowCount }
        if (footerRows != recordCount) {
            return FooterResolution.RegistrationMismatch(
                missingFieldIds = missingFieldIds,
                footerRows = footerRows,
                expectedRows = recordCount,
            )
        }
        val columns = loadColumns(FooterStats.usesFieldIds(schema))
        val rawPrefix = prefixFieldId?.let(loadPrefixValue)
        val aggs = FooterStats.aggregate(footer, columns, path)
        // The object-prefix proof always runs ahead of the size floor: a file under the floor
        // skips its stats rows, never the check of its tenant boundary.
        val mismatch = prefixFieldId?.let { Hydrator.prefixMismatch(it, rawPrefix, columns, aggs) }
        val belowFloor = fileSizeBytes < minFileBytes
        val splitOffsets = FooterSplitOffsets.of(footer, fileSizeBytes, maxSplitOffsetRowGroups)
        return FooterResolution.Resolved(
            missingFieldIds = missingFieldIds,
            columns = columns,
            aggs = aggs,
            mismatch = mismatch,
            belowFloor = belowFloor,
            splitOffsets = splitOffsets,
        )
    }
}
