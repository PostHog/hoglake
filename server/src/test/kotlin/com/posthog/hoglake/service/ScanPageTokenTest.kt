package com.posthog.hoglake.service

import com.posthog.hoglake.api.errorBody
import com.posthog.hoglake.model.HoglakeException
import io.ktor.http.HttpStatusCode
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.Base64
import java.util.UUID

class ScanPageTokenTest {
    private val uuid = UUID.fromString("0190c0de-0000-7000-8000-000000000001")
    private val hash = "0123456789abcdef".repeat(4)

    private fun encoded(payload: String) = Base64.getUrlEncoder().withoutPadding().encodeToString(payload.toByteArray())

    @Test
    fun `an invalid token is a 400 bad_request carrying its detail`() {
        val (status, body) = errorBody(HoglakeException.ScanPageTokenInvalid("malformed", "x"))
        assertThat(status).isEqualTo(HttpStatusCode.BadRequest)
        assertThat(body.error).isEqualTo("bad_request")
        assertThat(body.detail).isEqualTo("x")
    }

    @Test
    fun `round trips at the extremes of every field`() {
        listOf(
            ScanPageToken(0, -1, -1, 1, hash),
            ScanPageToken(Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE, ScanPageLimits.MAX_PAGE_SIZE_CEILING, hash),
            ScanPageToken(7, 0, 12, 3, hash),
            ScanPageToken(7, -1, 12, 3, hash, ScanPageToken.Order.FILE_ID),
            ScanPageToken(7, 5, 12, 3, hash, ScanPageToken.Order.BEGIN_SNAPSHOT),
        ).forEach { token ->
            assertThat(ScanPageToken.parse(token.encode())).isEqualTo(token)
        }
    }

    @Test
    fun `the wire form is the documented ascii layout`() {
        val raw = ScanPageToken(42, 100, 7, 500, hash).encode()
        assertThat(Base64.getUrlDecoder().decode(raw).toString(Charsets.US_ASCII))
            .isEqualTo("1|r|42|100|7|500|$hash")
        assertThat(raw).matches("[A-Za-z0-9_-]+")
        val fileRaw = ScanPageToken(42, -1, 7, 500, hash, ScanPageToken.Order.FILE_ID).encode()
        assertThat(Base64.getUrlDecoder().decode(fileRaw).toString(Charsets.US_ASCII))
            .isEqualTo("1|f|42|-1|7|500|$hash")
        val beginRaw = ScanPageToken(42, 10, 7, 500, hash, ScanPageToken.Order.BEGIN_SNAPSHOT).encode()
        assertThat(Base64.getUrlDecoder().decode(beginRaw).toString(Charsets.US_ASCII))
            .isEqualTo("1|b|42|10|7|500|$hash")
    }

    private fun assertMalformed(raw: String) {
        assertThatThrownBy { ScanPageToken.parse(raw) }
            .`as`(raw)
            .isInstanceOfSatisfying(HoglakeException.ScanPageTokenInvalid::class.java) {
                assertThat(it.reason).isEqualTo("malformed")
                assertThat(it.message).isEqualTo("invalid scan page_token")
            }
    }

    @Test
    fun `refuses malformed and noncanonical tokens`() {
        val valid = ScanPageToken(2, 3, 10, 100, hash).encode()
        val badPayloads =
            listOf(
                // version, order, part count
                "2|r|2|3|10|100|$hash",
                "1|x|2|3|10|100|$hash",
                // FILE_ID order requires afterRow == -1
                "1|f|2|3|10|100|$hash",
                "1|f|2|0|10|100|$hash",
                "1|r|2|3|10|100",
                "1|r|2|3|10|100|$hash|x",
                // ranges: snapshot >= 0, after keys >= -1, page size 1..ceiling
                "1|r|-1|3|10|100|$hash",
                "1|r|2|-2|10|100|$hash",
                "1|r|2|3|-2|100|$hash",
                "1|r|2|3|10|0|$hash",
                "1|r|2|3|10|${ScanPageLimits.MAX_PAGE_SIZE_CEILING + 1}|$hash",
                "1|r|9223372036854775808|3|10|100|$hash",
                // noncanonical numbers: one position has one spelling
                "1|r|02|3|10|100|$hash",
                "1|r|+2|3|10|100|$hash",
                "1|r|2|-0|10|100|$hash",
                // scope: 64 lowercase hex
                "1|r|2|3|10|100|${hash.uppercase()}",
                "1|r|2|3|10|100|${hash.dropLast(1)}",
                "1|r|2|3|10|100|${hash}0",
                "1|r|2|3|10|100|${hash.dropLast(1)}g",
                "1|r|2|3|10|100|not-a-hash",
            )
        // "$valid==" is the same payload correctly padded: decodable, not canonical.
        assertThat(Base64.getUrlDecoder().decode("$valid==")).isEqualTo(Base64.getUrlDecoder().decode(valid))
        val raws =
            listOf("", "!", "$valid==", "$valid.", valid.dropLast(1) + "~") + badPayloads.map(::encoded)
        raws.forEach(::assertMalformed)
    }

    @Test
    fun `refuses characters of the standard base64 alphabet`() {
        // A token's payload is ASCII digits, '|', 'r' and hex, which never
        // encode to '-' or '_', so the url-safe and standard forms of a valid
        // token coincide; '+' and '/' anywhere are refused, never decoded.
        val valid = ScanPageToken(2, 3, 10, 100, hash).encode()
        assertMalformed("+" + valid.drop(1))
        assertMalformed(valid.dropLast(1) + "/")
    }

    @Test
    fun `a token whose base64 carries extra trailing bits is not canonical`() {
        val valid = ScanPageToken(2, 3, 10, 100, hash).encode()
        // Flip the unused low bits of the final character, which a lenient
        // decoder maps to the same bytes.
        val last = valid.last()
        val alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        val sibling = alphabet[alphabet.indexOf(last) xor 1]
        val raw = valid.dropLast(1) + sibling
        // 79 payload bytes: the last character carries 2 data bits and 4 unused ones.
        assertThat(Base64.getUrlDecoder().decode(raw)).isEqualTo(Base64.getUrlDecoder().decode(valid))
        assertMalformed(raw)
    }

    @Test
    fun `scope differs when any component differs`() {
        fun scope(
            catalog: Long = 1,
            table: Long = 2,
            tableUuid: UUID = uuid,
            snapshot: Long = 5,
            pageSize: Int = 100,
            stats: ScanService.ColumnStatsRequest? = null,
            offsets: Boolean = false,
            partitionFilter: Map<Int, String> = emptyMap(),
            minBeginSnapshot: Long? = null,
        ) = ScanPageToken.scopeOf(
            catalog,
            table,
            tableUuid,
            snapshot,
            pageSize,
            stats,
            offsets,
            partitionFilter,
            minBeginSnapshot,
        )
        val base = scope()
        val variants =
            listOf(
                scope(catalog = 2),
                scope(table = 3),
                scope(tableUuid = UUID.fromString("0190c0de-0000-7000-8000-000000000002")),
                scope(tableUuid = UUID.fromString("0190c0df-0000-7000-8000-000000000001")),
                scope(snapshot = 6),
                scope(pageSize = 101),
                scope(offsets = true),
                scope(stats = ScanService.ColumnStatsRequest()),
                scope(stats = ScanService.ColumnStatsRequest(setOf(1))),
                scope(stats = ScanService.ColumnStatsRequest(setOf(1, 2))),
                scope(stats = ScanService.ColumnStatsRequest(setOf(-1))),
                scope(stats = ScanService.ColumnStatsRequest(), offsets = true),
                scope(minBeginSnapshot = 0),
                scope(minBeginSnapshot = 1),
                scope(partitionFilter = mapOf(0 to "20698")),
                scope(partitionFilter = mapOf(0 to "20699")),
                scope(partitionFilter = mapOf(1 to "20698")),
                scope(partitionFilter = mapOf(0 to "20698", 1 to "u2")),
                scope(partitionFilter = mapOf(0 to "20698"), minBeginSnapshot = 0),
                scope(partitionFilter = mapOf(0 to "20698"), minBeginSnapshot = 3),
            )
        variants.forEach { assertThat(it).isNotEqualTo(base).matches("[0-9a-f]{64}") }
        assertThat(variants.toSet()).hasSize(variants.size)
    }

    /**
     * Known answers, computed outside Kotlin (Python hashlib + struct, big
     * endian) from the documented layout: `'1' 'r' i64(catalog) i64(table)
     * uuid(16) i64(snapshot) i32(pageSize) i32(include bits)`, then i32(-1)
     * for every column or i32(count) and each sorted id as i64. Pods of two
     * versions read each other's tokens during a deploy, so the layout is a
     * wire contract, not an implementation detail.
     */
    @Test
    fun `scope is the SHA-256 of the documented layout`() {
        fun scope(
            stats: ScanService.ColumnStatsRequest?,
            offsets: Boolean,
        ) = ScanPageToken.scopeOf(1, 2, uuid, 5, 100, stats, offsets)
        assertThat(scope(ScanService.ColumnStatsRequest(linkedSetOf(3, 1)), true))
            .isEqualTo("b8081b35a19b7b287cf828f025874af8069a45ea76d0ff7eda592dc362cdbd9d")
        assertThat(scope(ScanService.ColumnStatsRequest(), false))
            .isEqualTo("a13ebb0a7c8325bdc96129488fcf42bbef33a1793dfb2110b8d932cdfed1f941")
        // a field id past Int range is written whole
        assertThat(scope(ScanService.ColumnStatsRequest(setOf(1L shl 40)), false))
            .isEqualTo("ebb6fc02aa758039ac71da755e362b2285cb38d73235f1618d200c28dca9269f")
    }

    @Test
    fun `scope does not depend on the order stats_fields or partition filters were named in`() {
        val a = ScanPageToken.scopeOf(1, 2, uuid, 5, 100, ScanService.ColumnStatsRequest(linkedSetOf(3, 1, 2)), false)
        val b = ScanPageToken.scopeOf(1, 2, uuid, 5, 100, ScanService.ColumnStatsRequest(linkedSetOf(1, 2, 3)), false)
        assertThat(a).isEqualTo(b)
        val pfA =
            ScanPageToken.scopeOf(
                1,
                2,
                uuid,
                5,
                100,
                null,
                false,
                linkedMapOf(1 to "u2", 0 to "20698"),
                3L,
            )
        val pfB =
            ScanPageToken.scopeOf(
                1,
                2,
                uuid,
                5,
                100,
                null,
                false,
                linkedMapOf(0 to "20698", 1 to "u2"),
                3L,
            )
        assertThat(pfA).isEqualTo(pfB)
    }
}
