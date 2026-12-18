package com.posthog.hoglake.service

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.persistence.FileRepo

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
     * Rows of the table not visible at the pinned snapshot one page may pass
     * over, on either store: each of its statements examines at most the
     * files it still wants plus a bounded share of what is left of this (a
     * PostgreSQL read-back chunk, 256 keys on Hoglite), so a run
     * longer than it yields a short (or empty) page whose token resumes
     * after the last row examined, and no statement walks an unbounded run.
     */
    val skipAllowance: Int = 10_000,
    /**
     * PostgreSQL: the longest `split_offsets` array the page statement
     * selects inline, lowered for a page of many files so that its inline
     * arrays (8 bytes an entry) stay under [pageTargetBytes]; a longer one
     * is read by file id afterwards.
     */
    val inlineSplitOffsets: Int = 4_096,
    /**
     * PostgreSQL: visible files the first statement of a page reads back
     * (payload, DV, partition values, statistics); each later statement
     * reads back twice as many, up to the page's size. A page the byte
     * target closes early so reads back at most about twice the files it
     * returns plus this, not its whole `page_size`. Not configuration.
     */
    val readBackChunk: Int = 1_000,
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
        require(readBackChunk >= 1) { "scan page read-back chunk must be >= 1, got $readBackChunk" }
    }

    /**
     * The files one page holds when [pageSize] were asked for: [pageSize]
     * up to [maxPageSize], clamped when `column_stats` is requested so the page's entries
     * (files x requested visible leaf columns, the arithmetic of
     * [enforceScanColumnStatsEntryCap]) stay within [pageStatsEntries].
     * A clamp, never a refusal; at least one file.
     */
    fun effectivePageSize(
        pageSize: Int,
        columnStats: ScanService.ColumnStatsRequest?,
        visibleLeafFieldIds: Set<Long>,
    ): Int {
        val served = minOf(pageSize, maxPageSize)
        if (columnStats == null) return served
        val requested = columnStats.fieldIds
        val columns =
            if (requested == null) {
                visibleLeafFieldIds.size.toLong()
            } else {
                requested.count { it in visibleLeafFieldIds }.toLong()
            }
        if (columns == 0L) return served
        return minOf(served.toLong(), maxOf(1L, pageStatsEntries / columns)).toInt()
    }

    companion object {
        /** The hard ceiling of `page_size`, whatever the configuration. */
        const val MAX_PAGE_SIZE_CEILING = 50_000
        val DEFAULT = ScanPageLimits()
    }
}

/**
 * One paged-scan request: the `page_size` sent (null when omitted) and the
 * continuation, null on the first page.
 */
data class ScanPaging(
    val pageSize: Int?,
    val token: ScanPageToken?,
) {
    /**
     * The page size the request stands for, which the token and its scope
     * carry: the one sent, else the continuation's, else [limits]'s
     * maximum. A page serves at most [ScanPageLimits.maxPageSize] files
     * whatever was asked, so lowering the maximum shrinks the pages of a
     * scan in progress instead of refusing its token.
     */
    fun requestedPageSize(limits: ScanPageLimits): Int = pageSize ?: token?.pageSize ?: limits.maxPageSize

    /**
     * [resolve], the read's snapshot resolution, for this request: the
     * store's own, and any that runs before it (BoundCatalogStore's grant,
     * a served namespace's `authorizedAt`), so every caller gets the same
     * refusal. A
     * continuation's snapshot the catalog cannot read as given (past its
     * head: another catalog's, or a forgery) was not minted by this catalog,
     * so the token is refused as a mismatch rather than the request as a
     * 422; a snapshot expired since is still the resolver's 410.
     */
    fun <T> resolving(resolve: () -> T): T {
        if (token == null) return resolve()
        try {
            return resolve()
        } catch (e: HoglakeException.Validation) {
            throw HoglakeException.ScanPageTokenInvalid(
                "mismatch",
                "page_token names snapshot ${token.snapshot}, which this catalog cannot read; " +
                    "plan again from the first page",
            )
        }
    }

    /** Refuse a continuation minted for a different request than the one [scope] digests. */
    fun requireScope(scope: String) {
        if (token != null && token.scope != scope) {
            throw HoglakeException.ScanPageTokenInvalid(
                "mismatch",
                "page_token belongs to a different scan (another table incarnation, page_size, include " +
                    "or stats_fields); plan again from the first page",
            )
        }
    }
}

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
            file.deleteFile?.let { dv ->
                bytes += DELETE_FILE_OVERHEAD + jsonString(dv.path) +
                    (dv.purgeBy?.let { PURGE_BY_KEY + jsonString(it.toString()) } ?: 0L)
            }
            df.splitOffsets?.let { bytes += 20L * it.size }
            df.columnStats?.forEach { entry ->
                val stats = entry.stats
                bytes += STATS_ENTRY_KEYS + digits(entry.fieldId) + digits(stats.valueCount) +
                    digits(stats.nullCount) + (stats.nanCount?.let { NAN_COUNT_KEY + digits(it) } ?: 0L) +
                    bound(entry.type, stats.lowerBound) + bound(entry.type, stats.upperBound)
            }
            return bytes
        }

        /**
         * The least [estimate] charges the statistics entry [size] describes
         * for a column of [type], known before its bounds are read: exact,
         * but for a string or JSON bound's escapes, which it counts as one
         * byte each. A page measures its candidates with this, so a file it
         * already knows cannot fit is never read ([ScanService.planScanPage]).
         */
        fun entryFloor(
            type: ColType,
            size: FileRepo.ColumnStatsSize,
        ): Long =
            STATS_ENTRY_KEYS + digits(size.fieldId) + digits(size.valueCount) + digits(size.nullCount) +
                (size.nanCount?.let { NAN_COUNT_KEY + digits(it) } ?: 0L) +
                (size.lowerBytes?.let { boundOf(type, it) { it } } ?: 4L) +
                (size.upperBytes?.let { boundOf(type, it) { it } } ?: 4L)

        /** `ScanFileDto` and `DataFileDto` keys, ten int64s, the format, state and team id. */
        private const val FILE_OVERHEAD = 512L

        /** `DeleteFileDto` keys, six int64s and the format. */
        private const val DELETE_FILE_OVERHEAD = 320L

        /** `,"purge_by":`, present only when a deletion vector carries a purge deadline. */
        private const val PURGE_BY_KEY = 12L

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
        ): Long = if (bytes == null) 4 else boundOf(type, bytes.size.toLong()) { escaped(bytes) }

        /**
         * [bound] of a present bound [length] bytes long, [escaped] its
         * JSON-escaped length, asked only for a string or JSON bound.
         */
        private inline fun boundOf(
            type: ColType,
            length: Long,
            escaped: () -> Long,
        ): Long =
            when (type) {
                // An invalid UTF-8 bound renders `null`, which can be longer than its bytes.
                ColType.STRING, ColType.JSON -> maxOf(4L, 2 + escaped())
                // `type_params` the renderer cannot read (a bad `scale`) render `null` for any type.
                ColType.BINARY -> maxOf(4L, 2 + 4L * ((length + 2) / 3))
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

        /**
         * A Kotlin string's JSON-escaped UTF-8 length, counted by char: a
         * control character 6 (`\uXXXX`), `"` and `\` 2, otherwise its UTF-8
         * length, except that a surrogate is 6, so a pair is its 12-byte
         * escape and an unpaired one its own `\uXXXX`.
         */
        private fun jsonString(value: String): Long =
            2 +
                value.sumOf { ch ->
                    val c = ch.code
                    when {
                        c < 0x20 -> 6L
                        ch == '"' || ch == '\\' -> 2L
                        c < 0x80 -> 1L
                        c < 0x800 -> 2L
                        ch.isSurrogate() -> 6L
                        else -> 3L
                    }
                }

        /**
         * JSON-escaped length of a bound's UTF-8 [bytes] (strictly valid, or
         * not rendered at all): control characters as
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
