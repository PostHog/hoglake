package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.HoglakeException
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class HogliteScanBudgetTest {
    private companion object {
        const val PAGED = "GET .../scan/pages plans the table page by page"
    }

    @Test
    fun `requested metadata has its own cumulative memory ceiling`() {
        val budget = HogliteScanBudget()
        budget.add(1, HogliteCatalogStore.SCAN_MAX_METADATA_BYTES - 1)
        budget.add(1, 1)
        assertThatThrownBy { budget.add(1, 1) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("requested metadata")
            .hasMessageContaining(PAGED)
    }

    @Test
    fun `growth of a counted file charges both byte ceilings without counting a file`() {
        val budget = HogliteScanBudget()
        budget.add(1, HogliteCatalogStore.SCAN_MAX_METADATA_BYTES - 1)
        budget.grow(0, 1)
        assertThatThrownBy { budget.grow(0, 1) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("requested metadata")
            .hasMessageContaining(PAGED)
        val files = HogliteScanBudget()
        repeat(HogliteCatalogStore.SCAN_MAX_FILES) { files.add(1) }
        files.grow(HogliteCatalogStore.SCAN_MAX_BYTES - HogliteCatalogStore.SCAN_MAX_FILES, 0)
        assertThatThrownBy { files.grow(1, 0) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("536870912 bytes")
            .hasMessageContaining(PAGED)
    }

    @Test
    fun `file count accepts the ceiling and refuses the next row`() {
        val budget = HogliteScanBudget()
        repeat(HogliteCatalogStore.SCAN_MAX_FILES) { budget.add(1) }
        assertThatThrownBy { budget.add(1) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("1000000 files")
            .hasMessageContaining(PAGED)
    }

    @Test
    fun `byte count is cumulative and refuses the next byte beyond the ceiling`() {
        val budget = HogliteScanBudget()
        budget.add(HogliteCatalogStore.SCAN_MAX_BYTES - 1)
        budget.add(1)
        assertThatThrownBy { budget.add(1) }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("536870912 bytes")
            .hasMessageContaining(PAGED)
    }
}
