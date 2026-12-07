package com.posthog.hoglake.service

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ScanFile

/**
 * The bounds of ONE page of a paged scan plan, shared by both backends.
 * A page closes at whichever comes first: [maxPageSize] files (or fewer,
 * the caller's `page_size`), the statistics clamp of [effectivePageSize],
 * or [pageTargetBytes] of estimated response ([ScanPageBudget]). None of
 * the unpaged plan's whole-scan caps apply across pages: a table of any
 * size is planned page by page.
 */
data class ScanPageLimits(
    /** Upper bound of `page_size`; configuration may lower it, never raise it past [MAX_PAGE_SIZE_CEILING]. */
    val maxPageSize: Int = MAX_PAGE_SIZE_CEILING,
    /**
     * Most `column_stats` entries one page may carry: with statistics
     * requested the page holds at most `this / requested leaf columns`
     * files (and at least one). 250,000 entries at the measured 106 bytes
     * each is about 26 MB rendered; [ScanPageBudget.estimate] charges an
     * entry more than it renders, so on a wide page the byte target may
     * close the page first.
     */
    val pageStatsEntries: Long = 250_000,
    /**
     * Estimated rendered bytes one page may hold. A file that would take a
     * non-empty page over it starts the next page instead, so a page is at
     * most this large, or one file when that file alone exceeds it.
     */
    val pageTargetBytes: Long = 32L * 1024 * 1024,
    /**
     * PostgreSQL: index entries one page statement may examine beyond the
     * page's file count, for rows of the table not visible at the pinned
     * snapshot. A run longer than this yields a short (or empty) page
     * whose token resumes after the last row examined.
     */
    val skipAllowance: Int = 10_000,
    /**
     * PostgreSQL: the longest `split_offsets` array the page statement
     * selects inline; a longer one is read by file id afterwards.
     */
    val inlineSplitOffsets: Int = 4_096,
) {
    init {
        require(maxPageSize in 1..MAX_PAGE_SIZE_CEILING) {
            "scan page max size must be in 1..$MAX_PAGE_SIZE_CEILING, got $maxPageSize"
        }
        require(pageStatsEntries >= 1) { "scan page stats entries must be >= 1, got $pageStatsEntries" }
        require(pageTargetBytes >= 1) { "scan page target bytes must be >= 1, got $pageTargetBytes" }
        require(skipAllowance >= 0) { "scan page skip allowance must be >= 0, got $skipAllowance" }
        require(inlineSplitOffsets >= 0) {
            "scan page inline split offsets must be >= 0, got $inlineSplitOffsets"
        }
    }

    /**
     * The files one page holds when [pageSize] were asked for: [pageSize],
     * clamped when `column_stats` is requested so the page's entries
     * (files x requested visible leaf columns, the arithmetic of
     * [enforceScanColumnStatsEntryCap]) stay within [pageStatsEntries].
     * A clamp, never a refusal; at least one file.
     */
    fun effectivePageSize(
        pageSize: Int,
        columnStats: ScanService.ColumnStatsRequest?,
        visibleLeafFieldIds: Set<Long>,
    ): Int {
        if (columnStats == null) return pageSize
        val requested = columnStats.fieldIds
        val columns =
            if (requested == null) {
                visibleLeafFieldIds.size.toLong()
            } else {
                requested.count { it in visibleLeafFieldIds }.toLong()
            }
        if (columns == 0L) return pageSize
        return minOf(pageSize.toLong(), maxOf(1L, pageStatsEntries / columns)).toInt()
    }

    companion object {
        /** The hard ceiling of `page_size`, whatever the configuration. */
        const val MAX_PAGE_SIZE_CEILING = 50_000
        val DEFAULT = ScanPageLimits()
    }
}

/** One paged-scan request: the page size asked for and the continuation, null on the first page. */
data class ScanPaging(
    val pageSize: Int,
    val token: ScanPageToken?,
)

/**
 * The estimated rendered size of one page. [tryAdd] each file before it is
 * accepted: the first file is always accepted, and a later one only while
 * the page stays within the target. Once a file is refused the page is
 * [closed] and refuses every later file, however small: the refused file
 * starts the next page, and nothing after it may take its place.
 */
class ScanPageBudget(
    private val targetBytes: Long,
) {
    var bytes: Long = 0
        private set
    var files: Int = 0
        private set
    var closed: Boolean = false
        private set

    fun tryAdd(bytes: Long): Boolean {
        if (closed) return false
        if (files > 0 && this.bytes + bytes > targetBytes) {
            closed = true
            return false
        }
        this.bytes += bytes
        files++
        return true
    }

    companion object {
        /**
         * An upper bound on [file]'s bytes in the scan plan's JSON
         * (`ScanFileDto`), checked against the wire mapper by ScanPagingTest:
         * a fixed allowance for each object's keys and int64 values, every
         * string at its JSON-escaped length (6 bytes for a control
         * character, 12 for an emoji), 20 bytes per split offset, and per statistics entry
         * (`ScanColumnStatsDto`, which carries no column identity) its keys,
         * its field id and counts at their exact decimal length, and each
         * bound at its widest rendering for the column's type.
         */
        fun estimate(file: ScanFile): Long {
            val df = file.dataFile
            var bytes = FILE_OVERHEAD + jsonString(df.path)
            df.partitionValues?.forEach { bytes += 1 + (it?.let(::jsonString) ?: 4L) }
            file.deleteFile?.let { bytes += DELETE_FILE_OVERHEAD + jsonString(it.path) }
            df.splitOffsets?.let { bytes += 20L * it.size }
            df.columnStats?.forEach { entry ->
                val stats = entry.stats
                bytes += STATS_ENTRY_KEYS + digits(entry.fieldId) + digits(stats.valueCount) +
                    digits(stats.nullCount) + (stats.nanCount?.let { NAN_COUNT_KEY + digits(it) } ?: 0L) +
                    bound(entry.type, stats.lowerBound) + bound(entry.type, stats.upperBound)
            }
            return bytes
        }

        /** `ScanFileDto` and `DataFileDto` keys, ten int64s, the format, state and team id. */
        private const val FILE_OVERHEAD = 512L

        /** `DeleteFileDto` keys, six int64s and the format. */
        private const val DELETE_FILE_OVERHEAD = 320L

        /**
         * `ScanColumnStatsDto`'s braces, keys and the separating comma:
         * `{"field_id":`, `,"value_count":`, `,"null_count":`,
         * `,"lower_bound":`, `,"upper_bound":`, `}`, `,`. The bounds render
         * as an explicit `null` when absent; `nan_count` is omitted then.
         */
        private const val STATS_ENTRY_KEYS = 73L

        /** `,"nan_count":`, present only with a value. */
        private const val NAN_COUNT_KEY = 13L

        private fun digits(value: Long): Long = value.toString().length.toLong()

        /**
         * A rendered bound at its widest (`BoundWire.render`): `null` when
         * absent or unrenderable; a string's escaped bytes; base64 for
         * binary; otherwise the type's longest rendering, quotes included:
         * `false`, an int32 or int64 minimum, a nine-byte uint64, a float's
         * or double's longest `toString`, a 16-byte decimal at the largest
         * scale `BoundWire.scaleOf` accepts (38), a date, time or timestamp
         * at its type's limits, and a UUID. Nested types have no bounds and
         * render `null`.
         */
        private fun bound(
            type: ColType,
            bytes: ByteArray?,
        ): Long {
            if (bytes == null) return 4
            return when (type) {
                // An invalid UTF-8 bound renders `null`, which can be longer than its bytes.
                ColType.STRING, ColType.JSON -> maxOf(4L, 2 + escaped(bytes))
                ColType.BINARY -> 2 + 4L * ((bytes.size + 2) / 3)
                ColType.BOOLEAN -> 5
                ColType.INT8, ColType.INT16, ColType.UINT8, ColType.UINT16, ColType.INT -> 11
                ColType.UINT32, ColType.LONG -> 20
                ColType.UINT64, ColType.FLOAT, ColType.DOUBLE -> 24
                ColType.DECIMAL -> 41
                ColType.DATE -> 16
                ColType.TIME -> 17
                ColType.TIMESTAMP_S, ColType.TIMESTAMP_MS, ColType.TIMESTAMP, ColType.TIMESTAMP_NS -> 31
                ColType.TIMESTAMPTZ -> 32
                ColType.UUID_T -> 38
                ColType.VARIANT, ColType.LIST, ColType.STRUCT, ColType.MAP -> 4
            }
        }

        private fun jsonString(value: String): Long = 2 + escaped(value.toByteArray(Charsets.UTF_8))

        /**
         * JSON-escaped length of UTF-8 [bytes]: control characters as
         * `\uXXXX`, `"` and `\` doubled, and a supplementary-plane character
         * as its surrogate pair `\uXXXX\uXXXX` (12 bytes: 9 for its four-byte
         * sequence's lead byte, 1 for each continuation byte).
         */
        private fun escaped(bytes: ByteArray): Long =
            bytes.sumOf { b ->
                val c = b.toInt() and 0xff
                when {
                    c < 0x20 -> 6L
                    c >= 0xf0 -> 9L
                    c == '"'.code || c == '\\'.code -> 2L
                    else -> 1L
                }
            }
    }
}
