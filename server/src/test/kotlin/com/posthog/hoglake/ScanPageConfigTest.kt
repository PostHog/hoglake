package com.posthog.hoglake

import com.posthog.hoglake.service.ScanPageLimits
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatCode
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

/** The `HOGLAKE_SCAN_PAGE_*` settings: their defaults, and each refusal at boot naming its variable. */
class ScanPageConfigTest {
    @Test
    fun `the defaults are the paged scan's documented limits`() {
        assertThat(Config().scanUnpagedMaxFiles).describedAs("the unpaged cap ships off").isZero()
        val limits = Config().scanPageLimits
        assertThat(limits.maxPageSize).isEqualTo(50_000)
        assertThat(limits.pageStatsEntries).isEqualTo(250_000)
        assertThat(limits.pageTargetBytes).isEqualTo(32L * 1024 * 1024)
        assertThat(limits.skipAllowance).isEqualTo(10_000)
        assertThat(limits.inlineSplitOffsets).isEqualTo(4_096)
        assertThat(limits).isEqualTo(ScanPageLimits.DEFAULT)
    }

    @Test
    fun `each setting reaches the limits`() {
        val limits =
            Config(
                scanPageMaxSize = 7,
                scanPageStatsEntries = 11,
                scanPageTargetBytes = 13,
                scanPageSkipAllowance = 17,
                scanPageInlineSplitOffsets = 19,
            ).scanPageLimits
        assertThat(limits).isEqualTo(ScanPageLimits(7, 11, 13, 17, 19))
    }

    @Test
    fun `an out-of-range setting refuses boot, naming its variable`() {
        val refusals =
            listOf(
                "HOGLAKE_SCAN_PAGE_MAX_SIZE" to { Config(scanPageMaxSize = 0) },
                "HOGLAKE_SCAN_PAGE_MAX_SIZE" to { Config(scanPageMaxSize = ScanPageLimits.MAX_PAGE_SIZE_CEILING + 1) },
                "HOGLAKE_SCAN_PAGE_STATS_ENTRIES" to { Config(scanPageStatsEntries = 0) },
                "HOGLAKE_SCAN_PAGE_TARGET_BYTES" to { Config(scanPageTargetBytes = 0) },
                "HOGLAKE_SCAN_PAGE_SKIP_ALLOWANCE" to { Config(scanPageSkipAllowance = -1) },
                "HOGLAKE_SCAN_PAGE_INLINE_SPLIT_OFFSETS" to { Config(scanPageInlineSplitOffsets = -1) },
                "HOGLAKE_SCAN_UNPAGED_MAX_FILES" to { Config(scanUnpagedMaxFiles = -1) },
                "HOGLAKE_SCAN_UNPAGED_MAX_FILES" to { Config(scanUnpagedMaxFiles = Int.MAX_VALUE + 1L) },
            )
        for ((name, build) in refusals) {
            assertThatThrownBy { build() }
                .describedAs(name)
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageStartingWith(name)
        }
        // the boundaries themselves are legal
        assertThatCode {
            Config(
                scanPageMaxSize = 1,
                scanPageStatsEntries = 1,
                scanPageTargetBytes = 1,
                scanPageSkipAllowance = 0,
                scanPageInlineSplitOffsets = 0,
                scanUnpagedMaxFiles = 0,
            )
            Config(scanPageMaxSize = ScanPageLimits.MAX_PAGE_SIZE_CEILING)
            Config(scanUnpagedMaxFiles = Int.MAX_VALUE.toLong())
        }.doesNotThrowAnyException()
    }
}
