package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException
import java.io.ByteArrayOutputStream
import java.io.DataOutputStream
import java.security.MessageDigest
import java.util.Base64
import java.util.UUID

/**
 * The continuation of a paged scan plan (`GET .../scan/pages`): where the
 * next page starts and the request it belongs to. Opaque on the wire,
 * base64url without padding of the ASCII string
 * `1|<order>|<snapshot>|<afterRow>|<afterId>|<pageSize>|<scope>`.
 *
 * - `1` is the format version and `<order>` the keyset order:
 *   - `r`: `(row_id_start, data_file_id)`, exclusive, starting at `(-1, -1)`
 *     (unfiltered scans).
 *   - `f`: `data_file_id`, exclusive, starting at `afterId = -1` with
 *     `afterRow = -1` (scans carrying a `partition` filter).
 *   - `b`: `(begin_snapshot, data_file_id)`, exclusive, starting at
 *     `(min_begin_snapshot - 1, -1)` (scans carrying `min_begin_snapshot`
 *     alone).
 * - [snapshot] is the pinned snapshot every page of one scan reads at.
 * - [afterRow]/[afterId] are the key of the last row the previous page
 *   EXAMINED, which need not be the last file it returned: a page that
 *   walked rows not visible at the snapshot advances past them. For [Order.FILE_ID],
 *   [afterRow] is always `-1`; for [Order.BEGIN_SNAPSHOT], [afterRow] holds
 *   the last examined `begin_snapshot`.
 * - [scope] is the SHA-256 of the resolved request ([scopeOf]: order, catalog
 *   incarnation, table incarnation, snapshot, page size, include set,
 *   stats fields, and any `partition` / `min_begin_snapshot` filters). A
 *   token presented with any other request is refused.
 *
 * UNSIGNED, as the partition lookup's cursor is: the digest detects a
 * token replayed against a different request, not deliberate forgery.
 * Everything authoritative is re-resolved on every page; what a forged
 * token can change is the snapshot (still range- and floor-checked, and
 * any reader may name a snapshot), the position inside a set the caller
 * may read whole, and the page size, which [parse] bounds only by
 * [ScanPageLimits.MAX_PAGE_SIZE_CEILING]: the service refuses one over
 * its configured [ScanPageLimits.maxPageSize]. It carries no table name,
 * path, grant or secret.
 */
data class ScanPageToken(
    val snapshot: Long,
    val afterRow: Long,
    val afterId: Long,
    val pageSize: Int,
    val scope: String,
    val order: Order = Order.ROW_ID,
) {
    enum class Order(val wire: String) {
        ROW_ID("r"),
        FILE_ID("f"),
        BEGIN_SNAPSHOT("b"),
        ;

        companion object {
            fun fromWire(wire: String): Order? = entries.firstOrNull { it.wire == wire }
        }
    }

    fun encode(): String =
        Base64.getUrlEncoder().withoutPadding()
            .encodeToString(
                "$VERSION|${order.wire}|$snapshot|$afterRow|$afterId|$pageSize|$scope".toByteArray(Charsets.US_ASCII),
            )

    companion object {
        const val MAX_LENGTH = 1024
        private const val VERSION = "1"
        private val encodingPattern = Regex("[A-Za-z0-9_-]+")
        private val scopePattern = Regex("[0-9a-f]{64}")

        fun orderFor(
            partitionFilter: Map<Int, String>,
            minBeginSnapshot: Long?,
        ): Order =
            when {
                partitionFilter.isNotEmpty() -> Order.FILE_ID
                minBeginSnapshot != null -> Order.BEGIN_SNAPSHOT
                else -> Order.ROW_ID
            }

        /**
         * The token as sent, or [HoglakeException.ScanPageTokenInvalid]
         * (`malformed`). Canonical form only: a value whose re-encoding
         * differs (a leading zero, a `+` sign, trailing base64 bits) is
         * refused, so one position has exactly one spelling.
         */
        fun parse(raw: String): ScanPageToken {
            fun invalid(): Nothing = throw HoglakeException.ScanPageTokenInvalid("malformed", "invalid scan page_token")
            if (raw.length !in 1..MAX_LENGTH || !encodingPattern.matches(raw)) invalid()
            val decoded =
                try {
                    Base64.getUrlDecoder().decode(raw).toString(Charsets.US_ASCII)
                } catch (_: IllegalArgumentException) {
                    invalid()
                }
            val parts = decoded.split('|')
            if (parts.size != 7 || parts[0] != VERSION) invalid()
            val order = Order.fromWire(parts[1]) ?: invalid()
            val snapshot = parts[2].toLongOrNull() ?: invalid()
            val afterRow = parts[3].toLongOrNull() ?: invalid()
            val afterId = parts[4].toLongOrNull() ?: invalid()
            val pageSize = parts[5].toIntOrNull() ?: invalid()
            if (snapshot < 0 || afterRow < -1 || afterId < -1 ||
                (order == Order.FILE_ID && afterRow != -1L) ||
                pageSize !in 1..ScanPageLimits.MAX_PAGE_SIZE_CEILING || !scopePattern.matches(parts[6])
            ) {
                invalid()
            }
            val token = ScanPageToken(snapshot, afterRow, afterId, pageSize, parts[6], order)
            if (token.encode() != raw) invalid()
            return token
        }

        /**
         * The request digest a token is bound to. [catalogIncarnation] is
         * the PostgreSQL `catalog_id`, or on Hoglite the hash of the bound
         * tenant, so a token minted against one incarnation of a catalog
         * name never matches a later one. [ScanService.ColumnStatsRequest.fieldIds]
         * null is "every column"; the ids are written sorted so their order
         * on the wire does not matter.
         *
         * When neither [partitionFilter] nor [minBeginSnapshot] is set (and
         * [order] is [Order.ROW_ID]), the hashed byte layout is unchanged so
         * unfiltered scans remain rolling-deploy compatible across pods.
         */
        fun scopeOf(
            catalogIncarnation: Long,
            tableId: Long,
            tableUuid: UUID,
            snapshot: Long,
            pageSize: Int,
            columnStats: ScanService.ColumnStatsRequest?,
            splitOffsets: Boolean,
            partitionFilter: Map<Int, String> = emptyMap(),
            minBeginSnapshot: Long? = null,
            order: Order = orderFor(partitionFilter, minBeginSnapshot),
        ): String {
            val bytes = ByteArrayOutputStream()
            DataOutputStream(bytes).use { out ->
                out.writeByte(VERSION[0].code)
                out.writeByte(order.wire[0].code)
                out.writeLong(catalogIncarnation)
                out.writeLong(tableId)
                out.writeLong(tableUuid.mostSignificantBits)
                out.writeLong(tableUuid.leastSignificantBits)
                out.writeLong(snapshot)
                out.writeInt(pageSize)
                out.writeInt((if (columnStats != null) 1 else 0) or (if (splitOffsets) 2 else 0))
                val fieldIds = columnStats?.fieldIds
                if (fieldIds == null) {
                    out.writeInt(-1)
                } else {
                    out.writeInt(fieldIds.size)
                    fieldIds.sorted().forEach { out.writeLong(it) }
                }
                if (partitionFilter.isNotEmpty() || minBeginSnapshot != null) {
                    if (minBeginSnapshot != null) {
                        out.writeByte(1)
                        out.writeLong(minBeginSnapshot)
                    } else {
                        out.writeByte(0)
                    }
                    out.writeInt(partitionFilter.size)
                    partitionFilter.entries.sortedBy { it.key }.forEach { (keyIndex, value) ->
                        out.writeInt(keyIndex)
                        val utf8 = value.toByteArray(Charsets.UTF_8)
                        out.writeInt(utf8.size)
                        out.write(utf8)
                    }
                }
            }
            return MessageDigest.getInstance("SHA-256")
                .digest(bytes.toByteArray())
                .joinToString("") { "%02x".format(it) }
        }
    }
}
