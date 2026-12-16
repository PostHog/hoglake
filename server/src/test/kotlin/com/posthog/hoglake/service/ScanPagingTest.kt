package com.posthog.hoglake.service

import com.posthog.hoglake.api.toDto
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.FileColumnStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.wireObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.math.BigInteger
import java.util.UUID

class ScanPagingTest {
    private val limits = ScanPageLimits.DEFAULT
    private val leaves = (1L..25L).toSet()

    @Test
    fun `without statistics the page size is the one asked for`() {
        assertThat(limits.effectivePageSize(50_000, null, leaves)).isEqualTo(50_000)
        assertThat(limits.effectivePageSize(1, null, leaves)).isEqualTo(1)
    }

    @Test
    fun `statistics clamp the page to entries over requested visible leaf columns`() {
        val all = ScanService.ColumnStatsRequest()
        // 250,000 / 25 = 10,000 files
        assertThat(limits.effectivePageSize(50_000, all, leaves)).isEqualTo(10_000)
        // below the clamp, the asked size wins
        assertThat(limits.effectivePageSize(9_999, all, leaves)).isEqualTo(9_999)
        // stats_fields narrows the divisor to the ids that are visible leaves:
        // 2 of these 4 exist, so 250,000 / 2, capped by the asked 50,000
        val narrowed = ScanService.ColumnStatsRequest(setOf(1, 2, 999, -5))
        assertThat(ScanPageLimits(pageStatsEntries = 100).effectivePageSize(50_000, narrowed, leaves)).isEqualTo(50)
        val three = ScanService.ColumnStatsRequest(setOf(1, 2, 3))
        assertThat(ScanPageLimits(pageStatsEntries = 100).effectivePageSize(50, three, leaves)).isEqualTo(33)
    }

    @Test
    fun `a page holds at least one file however wide the table`() {
        val wide = (1L..10_000L).toSet()
        val all = ScanService.ColumnStatsRequest()
        assertThat(limits.effectivePageSize(50_000, all, wide)).isEqualTo(25)
        assertThat(ScanPageLimits(pageStatsEntries = 9_999).effectivePageSize(50_000, all, wide)).isEqualTo(1)
    }

    @Test
    fun `no requested visible column means no clamp`() {
        val none = ScanService.ColumnStatsRequest(setOf(999))
        assertThat(ScanPageLimits(pageStatsEntries = 100).effectivePageSize(50_000, none, leaves)).isEqualTo(50_000)
        assertThat(limits.effectivePageSize(50_000, ScanService.ColumnStatsRequest(), emptySet())).isEqualTo(50_000)
    }

    @Test
    fun `a page serves at most the configured maximum whatever was asked`() {
        val lowered = ScanPageLimits(maxPageSize = 100)
        assertThat(lowered.effectivePageSize(50_000, null, leaves)).isEqualTo(100)
        assertThat(lowered.effectivePageSize(99, null, leaves)).isEqualTo(99)
        // the stats clamp applies below the maximum: 250,000 / 25 > 100
        assertThat(lowered.effectivePageSize(50_000, ScanService.ColumnStatsRequest(), leaves)).isEqualTo(100)
    }

    @Test
    fun `the requested page size is the one sent, else the token's, else the maximum`() {
        val token = ScanPageToken(1, 0, 0, 7, "a".repeat(64))
        val lowered = ScanPageLimits(maxPageSize = 3)
        assertThat(ScanPaging(5, token).requestedPageSize(lowered)).isEqualTo(5)
        // the token keeps its size even past a lowered maximum, so its scope still matches
        assertThat(ScanPaging(null, token).requestedPageSize(lowered)).isEqualTo(7)
        assertThat(ScanPaging(null, null).requestedPageSize(lowered)).isEqualTo(3)
        assertThat(ScanPaging(null, null).requestedPageSize(limits)).isEqualTo(ScanPageLimits.MAX_PAGE_SIZE_CEILING)
    }

    @Test
    fun `a token is refused only when its scope differs`() {
        val scope = "a".repeat(64)
        ScanPaging(null, null).requireScope(scope)
        ScanPaging(null, ScanPageToken(1, 0, 0, 7, scope)).requireScope(scope)
        assertThatThrownBy { ScanPaging(null, ScanPageToken(1, 0, 0, 7, "b".repeat(64))).requireScope(scope) }
            .isInstanceOfSatisfying(HoglakeException.ScanPageTokenInvalid::class.java) {
                assertThat(it.reason).isEqualTo("mismatch")
            }
    }

    @Test
    fun `the clamp is computed in Long`() {
        val huge = ScanPageLimits(pageStatsEntries = Long.MAX_VALUE)
        assertThat(huge.effectivePageSize(50_000, ScanService.ColumnStatsRequest(), leaves)).isEqualTo(50_000)
    }

    @Test
    fun `limits are validated`() {
        assertThatThrownBy { ScanPageLimits(maxPageSize = 0) }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ScanPageLimits(maxPageSize = ScanPageLimits.MAX_PAGE_SIZE_CEILING + 1) }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ScanPageLimits(pageStatsEntries = 0) }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ScanPageLimits(pageTargetBytes = 0) }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ScanPageLimits(skipAllowance = -1) }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ScanPageLimits(inlineSplitOffsets = -1) }
            .isInstanceOf(IllegalArgumentException::class.java)
        ScanPageLimits(
            maxPageSize = 1,
            pageStatsEntries = 1,
            pageTargetBytes = 1,
            skipAllowance = 0,
            inlineSplitOffsets = 0,
        )
    }

    @Test
    fun `the first file is always accepted, however large`() {
        val budget = ScanPageBudget(100)
        assertThat(budget.tryAdd(1_000)).isTrue()
        assertThat(budget.files).isEqualTo(1)
        assertThat(budget.tryAdd(1)).isFalse()
        assertThat(budget.bytes).isEqualTo(1_000)
    }

    @Test
    fun `a file that would take a non-empty page over the target starts the next page`() {
        val budget = ScanPageBudget(100)
        assertThat(budget.tryAdd(60)).isTrue()
        assertThat(budget.tryAdd(40)).`as`("exactly at the target fits").isTrue()
        assertThat(budget.tryAdd(1)).isFalse()
        assertThat(budget.files).isEqualTo(2)
        assertThat(budget.bytes).isEqualTo(100)
        // a refused file is not charged, and a large one after a small one is refused
        val other = ScanPageBudget(100)
        assertThat(other.tryAdd(10)).isTrue()
        assertThat(other.tryAdd(91)).isFalse()
        assertThat(other.bytes).isEqualTo(10)
        // once closed, a page refuses even a file that would fit: nothing may
        // take the refused file's place
        assertThat(other.closed).isTrue()
        assertThat(other.tryAdd(1)).isFalse()
        assertThat(other.files).isEqualTo(1)
    }

    /**
     * Ground truth: the bytes the route renders for each file, through the
     * production wire mapper, never exceed the estimate. The shapes include
     * the worst renderings: int64 maxima everywhere, strings of control
     * characters, quotes and backslashes (6, 2 and 2 bytes each in JSON) and
     * of emoji (a 12-byte surrogate pair each), and bounds of the widest
     * typed renderings.
     */
    @Test
    fun `the estimate is an upper bound on the rendered bytes`() {
        val controls = String(CharArray(64) { (it % 0x20).toChar() })
        val quotes = "\"\\".repeat(32)
        val emoji = "\uD83D\uDE80".repeat(16)
        // Unpaired surrogates: no store returns one, but the wire mapper
        // writes each as its own 6-byte escape where UTF-8 encoding gives `?`.
        val lone = "\uD800a\uDC00".repeat(8)
        val dv =
            DeleteFile(
                Long.MAX_VALUE,
                Long.MAX_VALUE,
                "s3://b/$controls$emoji$lone.puffin",
                DeleteFile.FORMAT,
                Long.MAX_VALUE,
                Long.MAX_VALUE,
                Long.MAX_VALUE,
                java.time.Instant.parse("9999-12-31T23:59:59.999999999Z"),
            )

        fun stat(
            type: ColType,
            lower: ByteArray?,
            upper: ByteArray?,
            typeParams: Map<String, Any?>? = null,
        ) = FileColumnStats(
            Long.MAX_VALUE,
            "c",
            "c",
            type,
            typeParams,
            ColumnStats(Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, null, lower, upper),
        )
        // String bounds: one escape per entry, the same on both bounds, so
        // one bound's slack (`\n` is charged 6 and renders 2) cannot cover
        // the other's shortfall; and a lone continuation byte, which is not
        // UTF-8 and renders `null`, longer than its bytes.
        val strings =
            listOf("\\".repeat(64), "\"".repeat(64), "\u0001".repeat(64), emoji, "東京".repeat(20))
                .map(IcebergSingleValue::encodeString) + listOf(byteArrayOf(0x80.toByte()))
        val stats =
            listOf(ColType.STRING, ColType.JSON).flatMap { type -> strings.map { stat(type, it, it) } } +
                listOf(
                    IcebergSingleValue.encodeLong(Long.MIN_VALUE).let { stat(ColType.LONG, it, it) },
                    stat(
                        ColType.TIMESTAMP_NS,
                        IcebergSingleValue.encodeLong(Long.MIN_VALUE),
                        IcebergSingleValue.encodeLong(Long.MAX_VALUE),
                    ),
                    stat(
                        ColType.TIMESTAMPTZ,
                        IcebergSingleValue.encodeLong(Long.MIN_VALUE),
                        IcebergSingleValue.encodeLong(Long.MAX_VALUE),
                    ),
                    stat(
                        ColType.DECIMAL,
                        IcebergSingleValue.encodeDecimalUnscaled(BigInteger.TEN.pow(38).negate().add(BigInteger.ONE)),
                        IcebergSingleValue.encodeDecimalUnscaled(BigInteger.ONE),
                        mapOf("precision" to 38, "scale" to 38),
                    ),
                    // the widest decimals: 16 bytes at the largest scale, 41 characters
                    IcebergSingleValue.encodeDecimalUnscaled(BigInteger.TWO.pow(127).negate())
                        .let { stat(ColType.DECIMAL, it, it, mapOf("precision" to 38, "scale" to 38)) },
                    IcebergSingleValue.encodeDecimalUnscaled(BigInteger.ONE.negate())
                        .let { stat(ColType.DECIMAL, it, it, mapOf("precision" to 38, "scale" to 38)) },
                    stat(ColType.UUID_T, IcebergSingleValue.encodeUuid(UUID.randomUUID()), null),
                    stat(ColType.BINARY, ByteArray(100) { it.toByte() }, ByteArray(1)),
                    // type_params the renderer cannot read render `null` (4) for
                    // any type, wider than an empty binary's `""`
                    stat(ColType.BINARY, ByteArray(0), ByteArray(0), mapOf("scale" to "x")),
                    // Fixed-width types carry their widest rendering on BOTH bounds,
                    // so one bound's slack cannot cover the other's shortfall.
                    IcebergSingleValue.encodeDouble(-2.2250738585072014E-308).let { stat(ColType.DOUBLE, it, it) },
                    IcebergSingleValue.encodeBoolean(false).let { stat(ColType.BOOLEAN, it, it) },
                    IcebergSingleValue.encodeInt(Int.MIN_VALUE).let { stat(ColType.INT, it, it) },
                    IcebergSingleValue.encodeInt(Int.MIN_VALUE).let { stat(ColType.INT8, it, it) },
                    IcebergSingleValue.encodeLong(Long.MIN_VALUE).let { stat(ColType.UINT32, it, it) },
                    IcebergSingleValue.encodeDecimalUnscaled(BigInteger.TWO.pow(71).negate())
                        .let { stat(ColType.UINT64, it, it) },
                    IcebergSingleValue.encodeFloat(-1.17549435E-38f).let { stat(ColType.FLOAT, it, it) },
                    stat(ColType.FLOAT, IcebergSingleValue.encodeFloat(Float.NEGATIVE_INFINITY), null),
                    stat(
                        ColType.DATE,
                        IcebergSingleValue.encodeDate(Int.MIN_VALUE),
                        IcebergSingleValue.encodeDate(Int.MAX_VALUE),
                    ),
                    stat(ColType.TIME, IcebergSingleValue.encodeTimeMicros(86_399_999_999), null),
                    stat(
                        ColType.TIMESTAMP,
                        IcebergSingleValue.encodeLong(Long.MIN_VALUE),
                        IcebergSingleValue.encodeLong(Long.MAX_VALUE),
                    ),
                    stat(ColType.TIMESTAMP_S, IcebergSingleValue.encodeLong(Long.MIN_VALUE), null),
                    stat(ColType.TIMESTAMP_MS, IcebergSingleValue.encodeLong(Long.MIN_VALUE), null),
                    // nested types have no bounds: rendered `null`
                    stat(ColType.STRUCT, byteArrayOf(1), byteArrayOf(1)),
                    // no nan_count, which is then omitted from the entry
                    stat(ColType.LONG, null, null).let { it.copy(stats = it.stats.copy(nanCount = null)) },
                )
        val shapes =
            mapOf(
                "bare" to file(),
                "int64 maxima, dv, team" to
                    file(path = "s3://b/$controls$quotes$emoji$lone", maxed = true)
                        .copy(deleteFile = dv, teamId = Long.MAX_VALUE),
                "partition values" to file(partitionValues = listOf(controls, null, quotes, "東京", "", emoji, lone)),
                "split offsets" to file(splitOffsets = List(1_000) { Long.MAX_VALUE - it }),
                "every bound type" to file(columnStats = stats),
                "typical 25 string stats" to
                    file(
                        columnStats =
                            List(25) {
                                stat(ColType.STRING, "a".repeat(16).toByteArray(), "z".repeat(16).toByteArray())
                            },
                    ),
            )
        val mapper = wireObjectMapper()
        for ((name, shape) in shapes) {
            val rendered = mapper.writeValueAsBytes(shape.toDto()).size.toLong()
            assertThat(ScanPageBudget.estimate(shape)).`as`(name).isGreaterThanOrEqualTo(rendered)
        }

        fun rendered(shape: ScanFile) = mapper.writeValueAsBytes(shape.toDto()).size.toLong()
        // Each entry alone: one more copy of an entry must cost the estimate
        // at least what it adds to the JSON (its rendering plus a comma), so
        // the slack of other entries or of the file cannot hide a bound that
        // is charged too little.
        for (entry in stats) {
            val one = file(columnStats = listOf(entry))
            val two = file(columnStats = listOf(entry, entry))
            val charged = ScanPageBudget.estimate(two) - ScanPageBudget.estimate(one)
            assertThat(charged)
                .`as`("${entry.type} entry")
                .isGreaterThanOrEqualTo(rendered(two) - rendered(one))
            // The floor a page measures before reading the bounds never exceeds
            // the charge, so a file it refuses the estimate would refuse; it is
            // the charge itself but for a string's escapes.
            val floor = ScanPageBudget.entryFloor(entry.type, sizeOf(entry))
            assertThat(floor).`as`("${entry.type} floor").isLessThanOrEqualTo(charged)
            if (entry.type != ColType.STRING && entry.type != ColType.JSON) {
                assertThat(floor).`as`("${entry.type} floor").isEqualTo(charged)
            }
        }
        // A string without escapes is measured exactly: a bound of N bytes, N + 2 rendered.
        val plain = stat(ColType.STRING, "a".repeat(5_000).toByteArray(), null)
        assertThat(ScanPageBudget.entryFloor(ColType.STRING, sizeOf(plain)))
            .isEqualTo(ScanPageBudget.estimate(file(columnStats = listOf(plain))) - ScanPageBudget.estimate(file()))
        // Each partition value alone, the same way: null, empty, plain, and
        // each escape.
        for (value in listOf(null, "", "abc", "\\".repeat(8), "\"".repeat(8), "\u0001".repeat(8), emoji, lone)) {
            val one = file(partitionValues = listOf(value))
            val two = file(partitionValues = listOf(value, value))
            assertThat(ScanPageBudget.estimate(two) - ScanPageBudget.estimate(one))
                .`as`("partition value $value")
                .isGreaterThanOrEqualTo(rendered(two) - rendered(one))
        }
        // and not uselessly pessimistic on an ordinary file with statistics,
        // string or numeric
        val numeric =
            file(
                columnStats =
                    List(25) {
                        stat(ColType.LONG, IcebergSingleValue.encodeLong(-5), IcebergSingleValue.encodeLong(1_000_000))
                            .let {
                                    s ->
                                s.copy(fieldId = it + 1L, stats = s.stats.copy(valueCount = 1000, nullCount = 3))
                            }
                    },
            )
        for (ordinary in listOf(shapes.getValue("typical 25 string stats"), numeric)) {
            assertThat(ScanPageBudget.estimate(ordinary)).isLessThanOrEqualTo(2 * rendered(ordinary))
        }
    }

    @Test
    fun `the estimate counts escaped utf8 bytes, not chars, in every string`() {
        val dv = { p: String -> DeleteFile(9, 1, "s3://b/$p", DeleteFile.FORMAT, 3, 100, 1) }
        val stat = { b: String ->
            FileColumnStats(1, "c", "c", ColType.STRING, null, ColumnStats(1, 0, 0, null, null, b.toByteArray(), null))
        }
        val builds =
            listOf<(String) -> ScanFile>(
                { file(path = "s3://b/$it") },
                { file().copy(deleteFile = dv(it)) },
                { file(partitionValues = listOf(it)) },
                { file(columnStats = listOf(stat(it))) },
            )
        // over "aa": ñé is 4 UTF-8 bytes and 東京 6, both written as is;
        // 🚀 is 4, written as the 12-byte escape `\ud83d\ude80`
        for (build in builds) {
            val aa = ScanPageBudget.estimate(build("aa"))
            assertThat(ScanPageBudget.estimate(build("東京")) - aa).isEqualTo(4L)
            assertThat(ScanPageBudget.estimate(build("ñé")) - aa).isEqualTo(2L)
            assertThat(ScanPageBudget.estimate(build("\uD83D\uDE80")) - aa).isEqualTo(10L)
        }
        // an unpaired surrogate in a path or partition value is its own
        // 6-byte escape (bounds are bytes, and never one)
        for (build in builds.take(3)) {
            assertThat(ScanPageBudget.estimate(build("\uD800")) - ScanPageBudget.estimate(build("a"))).isEqualTo(5L)
        }
    }

    private fun sizeOf(entry: FileColumnStats) =
        FileRepo.ColumnStatsSize(
            entry.fieldId,
            entry.stats.valueCount,
            entry.stats.nullCount,
            entry.stats.nanCount,
            entry.stats.lowerBound?.size?.toLong(),
            entry.stats.upperBound?.size?.toLong(),
        )

    private fun file(
        path: String = "s3://b/t/f.parquet",
        partitionValues: List<String?>? = null,
        splitOffsets: List<Long>? = null,
        columnStats: List<FileColumnStats>? = null,
        maxed: Boolean = false,
    ) = ScanFile(
        DataFile(
            dataFileId = if (maxed) Long.MAX_VALUE else 1,
            tableId = 1,
            path = path,
            fileFormat = "parquet",
            recordCount = if (maxed) Long.MAX_VALUE else 1,
            fileSizeBytes = if (maxed) Long.MAX_VALUE else 1,
            footerSize = if (maxed) Long.MAX_VALUE else null,
            rowIdStart = if (maxed) Long.MAX_VALUE else 0,
            statsState = StatsState.PROVIDED,
            beginSnapshot = if (maxed) Long.MAX_VALUE else 1,
            specId = if (maxed) Long.MAX_VALUE else null,
            explicitRowIds = maxed,
            partitionValues = partitionValues,
            splitOffsets = splitOffsets,
            columnStats = columnStats,
        ),
        null,
    )
}
