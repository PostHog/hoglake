package com.posthog.hoglake.api

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.service.ScanService
import io.ktor.server.plugins.BadRequestException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.UUID

/**
 * `include` and `stats_fields` at the parser, without a database.
 *
 * The HTTP-level contract lives in `FileStatsApiTest` (statuses,
 * repeated occurrences, the route's own joining). What lives here is
 * the arithmetic of the two caps, because it is the part with an edge
 * the wire cannot reach comfortably: the raw-token guard trips at a
 * hundred thousand values, which is a query string no test client
 * should be asked to carry.
 *
 * THE ORDER IS THE POINT. Both caps count DISTINCT values, after the
 * dedupe. Counting raw tokens instead refuses the parameters' own
 * canonical encoding: under `style: form, explode: true` a generated
 * client sends `include=column_stats&include=column_stats` for a
 * two-element list, and the route joins occurrences with commas before
 * this parser sees them, so "one legal value, repeated" is the SHAPE a
 * conforming client produces — not an abuse. A raw-token cap of
 * sixteen turned that into a 400.
 */
class ScanStatsParameterParsingTest {
    @Test
    fun `one legal include value repeated past the distinct cap is still one value`() {
        val repeated = (1..MAX_SCAN_INCLUDES + 1).joinToString(",") { "column_stats" }
        assertThat(parseScanIncludes(repeated)).containsExactly("column_stats")
        // ...and the request it belongs to is accepted, not refused.
        assertThat(parseScanStatsRequest(repeated, null)).isNotNull()
    }

    @Test
    fun `include is capped on DISTINCT values`() {
        val sixteen = (1..MAX_SCAN_INCLUDES).joinToString(",") { "v$it" }
        // Sixteen distinct values is a well-formed list; they are simply
        // not values this server knows, which is the 422 arm.
        assertThatThrownBy { parseScanIncludes(sixteen) }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { parseScanIncludes("$sixteen,v17") }
            .isInstanceOf(BadRequestException::class.java)
            .hasMessageContaining("distinct")
    }

    @Test
    fun `one field id repeated past the distinct cap is still one field id`() {
        // 10,001 tokens, one value. Before the dedupe moved first this
        // was a 400 saying the caller had named more than 10,000 field
        // ids, which was not true by a factor of ten thousand.
        val repeated = (1..MAX_STATS_FIELDS + 1).joinToString(",") { "7" }
        assertThat(parseStatsFields(repeated)).containsExactly(7L)
    }

    @Test
    fun `stats_fields is capped on DISTINCT ids`() {
        assertThat(parseStatsFields((1..MAX_STATS_FIELDS).joinToString(","))).hasSize(MAX_STATS_FIELDS)
        assertThatThrownBy { parseStatsFields((1..MAX_STATS_FIELDS + 1).joinToString(",")) }
            .isInstanceOf(BadRequestException::class.java)
            .hasMessageContaining("distinct")
    }

    @Test
    fun `the raw-token guard bounds the work done before the dedupe`() {
        // The distinct caps cannot be evaluated without building the
        // set, so something has to bound the split. Ten times the larger
        // cap: a client sending every legal field id, twice over, is
        // still inside it.
        val atGuard = (1..MAX_RAW_SCAN_TOKENS).joinToString(",") { "7" }
        assertThat(parseStatsFields(atGuard)).containsExactly(7L)
        assertThatThrownBy { parseStatsFields("$atGuard,7") }
            .isInstanceOf(BadRequestException::class.java)
            .hasMessageContaining("more than $MAX_RAW_SCAN_TOKENS")
        assertThatThrownBy { parseScanIncludes((1..MAX_RAW_SCAN_TOKENS + 1).joinToString(",") { "column_stats" }) }
            .isInstanceOf(BadRequestException::class.java)
            .hasMessageContaining("more than $MAX_RAW_SCAN_TOKENS")
    }

    @Test
    fun `the field-id cap is the column-node cap itself, not a copy of its number`() {
        // A request may legitimately name every column node a table is
        // allowed to have. Restating the number would let the parser
        // refuse ids the DDL had just allowed.
        assertThat(MAX_STATS_FIELDS).isEqualTo(com.posthog.hoglake.service.ColumnTrees.MAX_COLUMN_NODES)
    }

    @Test
    fun `split_offsets is its own part, combinable with column_stats and independent of it`() {
        assertThat(parseScanRequest(null, null)).isEqualTo(ScanRequest(columnStats = null, splitOffsets = false))
        assertThat(parseScanRequest("split_offsets", null)).isEqualTo(ScanRequest(null, splitOffsets = true))
        assertThat(parseScanRequest("column_stats", null).splitOffsets).isFalse()
        val both = parseScanRequest("column_stats,split_offsets", "3")
        assertThat(both.splitOffsets).isTrue()
        assertThat(both.columnStats?.fieldIds).containsExactly(3L)
        // The route joins repeated occurrences with commas; the parser
        // sees one list and must not care which occurrence named which.
        assertThat(parseScanRequest("split_offsets,column_stats,split_offsets", null))
            .isEqualTo(ScanRequest(com.posthog.hoglake.service.ScanService.ColumnStatsRequest(), true))
        // The statistics-only projection is unchanged by the new part.
        assertThat(parseScanStatsRequest("split_offsets", null)).isNull()
        // stats_fields narrows statistics; naming split_offsets does not
        // make it legal without column_stats.
        assertThatThrownBy { parseScanRequest("split_offsets", "3") }
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessageContaining("include=column_stats")
    }

    @Test
    fun `served read-session scan query accepts canonical snapshot, table_uuid, include, and stats_fields`() {
        val uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000")
        val base = "snapshot=7&table_uuid=$uuid"

        assertThat(parseServedReadSessionScanQuery(base))
            .isEqualTo(ServedReadSessionScanQuery(7L, uuid, columnStats = null, splitOffsets = false))
        assertThat(parseServedReadSessionScanQuery("table_uuid=$uuid&snapshot=0"))
            .isEqualTo(ServedReadSessionScanQuery(0L, uuid, columnStats = null, splitOffsets = false))
        assertThat(parseServedReadSessionScanQuery("$base&include=column_stats"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = null),
                    splitOffsets = false,
                ),
            )
        assertThat(parseServedReadSessionScanQuery("$base&include=split_offsets"))
            .isEqualTo(ServedReadSessionScanQuery(7L, uuid, columnStats = null, splitOffsets = true))
        assertThat(parseServedReadSessionScanQuery("$base&include=column_stats,split_offsets"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = null),
                    splitOffsets = true,
                ),
            )
        assertThat(parseServedReadSessionScanQuery("$base&include=split_offsets,column_stats"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = null),
                    splitOffsets = true,
                ),
            )
        // Repeated include and stats_fields union and collapse duplicates (style: form, explode: true).
        assertThat(parseServedReadSessionScanQuery("$base&include=column_stats&include=split_offsets"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = null),
                    splitOffsets = true,
                ),
            )
        assertThat(parseServedReadSessionScanQuery("$base&include=column_stats,column_stats&include=column_stats"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = null),
                    splitOffsets = false,
                ),
            )
        assertThat(parseServedReadSessionScanQuery("$base&include=column_stats,split_offsets&stats_fields=1,2"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L, 2L)),
                    splitOffsets = true,
                ),
            )
        assertThat(
            parseServedReadSessionScanQuery(
                "$base&include=column_stats&include=split_offsets&stats_fields=1&stats_fields=2&stats_fields=1,2",
            ),
        ).isEqualTo(
            ServedReadSessionScanQuery(
                7L,
                uuid,
                columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(1L, 2L)),
                splitOffsets = true,
            ),
        )
        assertThat(parseServedReadSessionScanQuery("stats_fields=9,3&include=column_stats&$base"))
            .isEqualTo(
                ServedReadSessionScanQuery(
                    7L,
                    uuid,
                    columnStats = ScanService.ColumnStatsRequest(fieldIds = setOf(9L, 3L)),
                    splitOffsets = false,
                ),
            )

        val atCap = (1..MAX_STATS_FIELDS).joinToString(",")
        assertThat(
            parseServedReadSessionScanQuery("$base&include=column_stats&stats_fields=$atCap").columnStats?.fieldIds,
        ).hasSize(MAX_STATS_FIELDS)
        assertThatThrownBy {
            parseServedReadSessionScanQuery("$base&include=column_stats&stats_fields=$atCap,${MAX_STATS_FIELDS + 1}")
        }.isInstanceOf(BadRequestException::class.java)
    }

    @Test
    fun `served read-session scan query rejects unknown includes and stats_fields without column_stats with 422`() {
        val uuid = "123e4567-e89b-12d3-a456-426614174000"
        val base = "snapshot=7&table_uuid=$uuid"

        for (invalid in listOf(
            "$base&include=foo",
            "$base&include=COLUMN_STATS",
            "$base&include=column_stats,foo",
            "$base&include=column_stats&include=foo",
            "$base&stats_fields=1",
            "$base&stats_fields=1&stats_fields=2",
            "$base&include=split_offsets&stats_fields=1",
        )) {
            assertThatThrownBy { parseServedReadSessionScanQuery(invalid) }
                .describedAs(invalid)
                .isInstanceOf(HoglakeException.Validation::class.java)
        }

        // Distinct include cap (16) still triggers 400 before the 422 unknown-value check.
        val sixteen = (1..MAX_SCAN_INCLUDES).joinToString(",") { "v$it" }
        assertThatThrownBy { parseServedReadSessionScanQuery("$base&include=$sixteen") }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { parseServedReadSessionScanQuery("$base&include=$sixteen,v17") }
            .isInstanceOf(BadRequestException::class.java)
    }

    @Test
    fun `served read-session scan query rejects malformed, duplicate, or unknown parameters with 400`() {
        val uuid = "123e4567-e89b-12d3-a456-426614174000"
        val base = "snapshot=7&table_uuid=$uuid"

        for (bad in listOf(
            "",
            "snapshot=7",
            "table_uuid=$uuid",
            "snapshot=07&table_uuid=$uuid",
            "snapshot=-1&table_uuid=$uuid",
            "snapshot=9999999999999999999&table_uuid=$uuid",
            "snapshot=7&table_uuid=${uuid.uppercase()}",
            "$base&",
            "snapshot=7&&table_uuid=$uuid",
            "$base&snapshot=7",
            "$base&table_uuid=$uuid",
            "$base&extra=1",
            "$base&catalog=other",
            "$base&namespace=other",
            "$base&table=other",
            "$base&include=",
            "$base&include= column_stats",
            "$base&include=column_stats ",
            "$base&include=column_stats,",
            "$base&include=,column_stats",
            "$base&include=column_stats,,split_offsets",
            "$base&include=column_stats%2Csplit_offsets",
            "$base&include=column_stats&include=",
            "$base&stats_fields=",
            "$base&stats_fields=abc",
            "$base&include=column_stats&stats_fields=",
            "$base&include=column_stats&stats_fields=0",
            "$base&include=column_stats&stats_fields=-1",
            "$base&include=column_stats&stats_fields=+1",
            "$base&include=column_stats&stats_fields=01",
            "$base&include=column_stats&stats_fields=1,",
            "$base&include=column_stats&stats_fields=,1",
            "$base&include=column_stats&stats_fields=1,,2",
            "$base&include=column_stats&stats_fields=1, 2",
            "$base&include=column_stats&stats_fields=abc",
            "$base&include=column_stats&stats_fields=1%2C2",
            "$base&include=column_stats&stats_fields=9999999999999999999",
            "$base&include=column_stats&stats_fields=1&stats_fields=",
        )) {
            assertThatThrownBy { parseServedReadSessionScanQuery(bad) }
                .describedAs(bad)
                .isInstanceOf(BadRequestException::class.java)
        }
    }

    @Test
    fun `local-only scoped scan query keeps accepting only snapshot and table_uuid`() {
        val uuid = "123e4567-e89b-12d3-a456-426614174000"
        val base = "snapshot=7&table_uuid=$uuid"

        assertThat(parseScopedScanQuery(base)).isEqualTo(7L to UUID.fromString(uuid))
        for (bad in listOf(
            "$base&include=column_stats",
            "$base&include=split_offsets",
            "$base&include=column_stats&stats_fields=1",
            "$base&stats_fields=1",
        )) {
            assertThatThrownBy { parseScopedScanQuery(bad) }
                .describedAs(bad)
                .isInstanceOf(BadRequestException::class.java)
        }
    }
}
