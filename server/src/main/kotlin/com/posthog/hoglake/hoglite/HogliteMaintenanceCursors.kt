package com.posthog.hoglake.hoglite

import com.posthog.hoglake.compaction.MemoryRefusalMemory
import com.posthog.hoglake.compaction.VariantLayoutMemory
import java.util.concurrent.atomic.AtomicLong

/**
 * Per-backend sweep cursors for Hoglite compaction. Held across requests on
 * the selector so each sweep resumes where the previous window stopped.
 */
internal class HogliteCompactionCursors {
    data class Position(val specId: Long, val valuesJson: String, val bytes: Long, val fileId: Long)

    /**
     * Where a table's next sweep resumes: the candidate order [after] the
     * last row a full window fetched, plus the [carried] file ids (the
     * admitted tail of that window's last bucket, all at or before
     * [after]) that it reads again first.
     */
    data class Resume(val after: Position, val carried: List<Long> = emptyList()) {
        companion object {
            val START = Resume(HogliteCompactionCursors.START)
        }
    }

    val variantLayouts = VariantLayoutMemory()
    val memoryRefusals = MemoryRefusalMemory()
    private val nextCatalogId = AtomicLong()
    private val catalogIds =
        object : LinkedHashMap<String, Long>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?) = size > 4096
        }

    @Synchronized
    fun catalogId(tenant: String): Long = catalogIds.getOrPut(tenant) { nextCatalogId.incrementAndGet() }

    private val positions =
        object : LinkedHashMap<Pair<String, Long>, Resume>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Pair<String, Long>, Resume>?) = size > 4096
        }

    @Synchronized
    fun get(key: Pair<String, Long>): Resume = positions[key] ?: Resume.START

    @Synchronized
    fun put(
        key: Pair<String, Long>,
        value: Resume,
    ) {
        if (value == Resume.START) positions.remove(key) else positions[key] = value
    }

    companion object {
        val START = Position(-1, "", -1, 0)
    }
}

/**
 * Per-backend sweep cursor for Hoglite retirement so repeated runs resume
 * past previously inspected dropped tables.
 */
class HogliteRetirementCursors {
    private val positions =
        object : LinkedHashMap<String, Long>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?) = size > 4096
        }

    @Synchronized
    fun get(tenant: String): Long = positions[tenant] ?: 0

    @Synchronized
    fun put(
        tenant: String,
        position: Long,
    ) {
        if (position == 0L) positions.remove(tenant) else positions[tenant] = position
    }
}
