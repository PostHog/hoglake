package com.posthog.hoglake.service

import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.store.NamespaceFence
import com.posthog.hoglake.wireObjectMapper
import java.util.UUID

/**
 * Exact wire-JSON byte check for a single view response, used before committing
 * a budgeted rename so SQL that fits raw-byte checks but expands past the cap
 * after JSON escaping (quotes, backslashes, newlines, control chars) is refused
 * without mutating the view.
 */
internal object ViewResponseBudget {
    /**
     * Strict lower bound on the fixed JSON overhead of a single serialized view object
     * (`{"view_id":...,"view_uuid":"...","namespace":"...","name":"...","dialect":"...","sql":"..."}`
     * is at least 111 bytes before field values). Backends use this lower bound for SQL
     * prefiltering so no view that fits the wire JSON cap is ever falsely rejected or skipped;
     * callers then enforce the exact serialized JSON byte cap.
     */
    const val MIN_VIEW_JSON_OVERHEAD = 100L

    private val wireJson = wireObjectMapper()

    fun checkRenamed(
        maxResponseBytes: Int,
        view: ViewInfo,
        newName: String,
        includeCreatedSnapshot: Boolean = false,
    ) {
        val candidateId = if (view.name == newName) view.viewId else Long.MAX_VALUE
        val payload =
            buildMap<String, Any> {
                put("view_id", candidateId)
                put("view_uuid", view.viewUuid)
                put("namespace", view.namespace)
                put("name", newName)
                put("dialect", view.dialect)
                put("sql", view.sql)
                if (includeCreatedSnapshot) {
                    put("created_snapshot", Long.MAX_VALUE)
                }
            }
        if (wireJson.writeValueAsBytes(payload).size > maxResponseBytes) {
            throw HoglakeException.BackendResultTooLarge(
                "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
            )
        }
    }
}

/** One keyset page of live views plus its continuation cursor (which may advance past a skipped oversized entry). */
data class ViewPage(
    val views: List<ViewInfo>,
    val hasMore: Boolean,
    val nextAfter: String? = if (hasMore) views.lastOrNull()?.name else null,
)

/**
 * The views seam. The Postgres implementation is [ViewService]; the
 * hoglite backend's is [com.posthog.hoglake.hoglite.HogliteViews].
 */
interface ViewBackend {
    fun create(
        catalog: String,
        namespace: String,
        name: String,
        sql: String,
        dialect: String = "trino",
        author: String? = null,
        message: String? = null,
        replace: Boolean = false,
        expectedViewUuid: UUID? = null,
        expectedDialect: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): ViewInfo

    fun get(
        catalog: String,
        namespace: String,
        name: String,
        namespaceFence: NamespaceFence? = null,
        maxResponseBytes: Int? = null,
    ): ViewInfo

    fun list(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence? = null,
    ): List<ViewInfo>

    /** Keyset-paginated live views in [namespace] ordered by name, plus whether more rows exist. */
    fun listPage(
        catalog: String,
        namespace: String,
        after: String? = null,
        limit: Int = 100,
        namespaceFence: NamespaceFence? = null,
        maxResponseBytes: Int? = null,
    ): ViewPage {
        val filtered =
            list(catalog, namespace)
                .sortedBy { it.name }
                .let { list -> if (after != null) list.filter { it.name > after } else list }
        if (maxResponseBytes == null) {
            val page = filtered.take(limit)
            val hasMore = filtered.size > limit
            return ViewPage(page, hasMore, if (hasMore) page.lastOrNull()?.name else null)
        }
        val budget = maxResponseBytes.toLong()
        val chosen = mutableListOf<ViewInfo>()
        var used = 0L
        for (v in filtered.take(limit)) {
            val est =
                v.name.toByteArray().size.toLong() +
                    v.dialect.toByteArray().size.toLong() +
                    v.sql.toByteArray().size.toLong() +
                    ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD
            if (chosen.isNotEmpty() && used + est > budget) break
            if (est > budget) {
                val hasMore = filtered.size > 1
                return ViewPage(emptyList(), hasMore, if (hasMore) v.name else null)
            }
            chosen += v
            used += est
        }
        val hasMore = filtered.size > chosen.size
        return ViewPage(chosen, hasMore, if (hasMore) chosen.lastOrNull()?.name else null)
    }

    fun drop(
        catalog: String,
        namespace: String,
        name: String,
        author: String? = null,
        message: String? = null,
        expectedViewUuid: UUID? = null,
        namespaceFence: NamespaceFence? = null,
    ): CommitResult

    fun rename(
        catalog: String,
        namespace: String,
        name: String,
        newName: String,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
        maxResponseBytes: Int? = null,
    ): ViewInfo
}
