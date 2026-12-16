package com.posthog.hoglake.api

import com.fasterxml.jackson.databind.JsonNode
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.wireObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.io.File
import java.util.UUID

/** The `ScanPage` schema and the planScanPages operation against the DTO the route answers. */
class ScanPageSpecParityTest {
    private val spec = File("src/main/resources/openapi/hoglake.yaml").readText()

    private fun schema(name: String): String {
        val header = "    $name:\n"
        assertThat(spec).contains(header)
        return spec.substringAfter(header).split(Regex("\n    [A-Za-z]"), limit = 2)[0]
    }

    @Test
    fun `the last page's body has exactly the schema's properties, all required, the token an explicit null`() {
        val body =
            wireObjectMapper().valueToTree<JsonNode>(
                ScanPage(Long.MAX_VALUE, UUID.fromString("00000000-0000-0000-0000-000000000001"), emptyList(), null)
                    .toDto(),
            )
        val block = schema("ScanPage")
        val properties = Regex("(?m)^        ([a-z_]+):").findAll(block).map { it.groupValues[1] }.toList()
        val required =
            Regex("""required: \[([^]]*)]""").find(block)!!.groupValues[1].split(',').map { it.trim() }
        assertThat(body.fieldNames().asSequence().toList()).containsExactlyInAnyOrderElementsOf(properties)
        assertThat(properties).containsExactlyInAnyOrderElementsOf(required)
        assertThat(body["next_page_token"].isNull).isTrue()
        assertThat(body["snapshot_id"].longValue()).isEqualTo(Long.MAX_VALUE)
    }

    @Test
    fun `the paged operation is its own path, a GET answering ScanPage, with page_size and page_token`() {
        val path = "/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/scan/pages"
        val block = spec.substringAfter("  $path:\n").substringBefore("\n  /")
        assertThat(block).startsWith("    get:\n      operationId: planScanPages\n")
        assertThat(block).contains(
            "schema: { \$ref: \"#/components/schemas/ScanPage\" }",
            "        - name: partition",
            "          schema: { type: array, items: { type: string } }",
            "        - name: min_begin_snapshot",
            "          schema: { type: integer, format: int64, minimum: 0 }",
            "        - name: page_size",
            "          schema: { type: integer, minimum: 1, maximum: ${ScanPageLimits.MAX_PAGE_SIZE_CEILING} }",
            "        - name: page_token",
            "          schema: { type: string, maxLength: 1024 }",
        )
        // the defaults the prose states are ScanPageLimits'
        val defaults = ScanPageLimits.DEFAULT
        val prose = block.replace(Regex("\\s+"), " ")
        assertThat(prose).contains(
            "about ${defaults.pageTargetBytes / (1024 * 1024)} MiB of response",
            "at ${defaults.pageStatsEntries} `column_stats` entries",
            "${defaults.pageStatsEntries} / requested visible leaf columns",
            "after passing ${defaults.skipAllowance} rows",
        )
        // the unpaged operation still answers a bare array
        val unpaged =
            spec.substringAfter("  /catalogs/{catalog}/namespaces/{namespace}/tables/{table}/scan:\n")
                .substringBefore("\n  /")
        assertThat(
            unpaged,
        ).contains("                type: array\n                items: { \$ref: \"#/components/schemas/ScanFile\" }")
        assertThat(unpaged).doesNotContain("page_token")
    }
}
