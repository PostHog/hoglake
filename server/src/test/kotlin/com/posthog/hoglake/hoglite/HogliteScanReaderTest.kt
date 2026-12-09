package com.posthog.hoglake.hoglite

import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class HogliteScanReaderTest {
    @Test
    fun `a statement reads 1 to 256 rows, refused outside before any query`() {
        // nothing listens on port 9: a query would fail differently
        HogliteClient(standardUrl = "http://127.0.0.1:9", sleeper = {}).use { client ->
            val store = HogliteCatalogStore(client, HogliteConformanceEngine.TENANTS)
            val reader = HogliteScanReader(store, "c", 1, 1, null, false)
            for (limit in listOf(0, HogliteCatalogStore.SCAN_PAGE_SIZE + 1)) {
                assertThatThrownBy { reader.page(-1, -1, limit) }
                    .isInstanceOf(IllegalArgumentException::class.java)
                    .hasMessageContaining("scan page limit $limit")
            }
        }
    }
}
