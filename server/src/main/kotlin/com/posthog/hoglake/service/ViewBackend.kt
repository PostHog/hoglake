package com.posthog.hoglake.service

import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.store.NamespaceFence
import java.util.UUID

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
    ): List<ViewInfo>

    /** Keyset-paginated live views in [namespace] ordered by name, plus whether more rows exist. */
    fun listPage(
        catalog: String,
        namespace: String,
        after: String? = null,
        limit: Int = 100,
        namespaceFence: NamespaceFence? = null,
        maxResponseBytes: Int? = null,
    ): Pair<List<ViewInfo>, Boolean> {
        val filtered =
            list(catalog, namespace)
                .sortedBy { it.name }
                .let { list -> if (after != null) list.filter { it.name > after } else list }
        if (maxResponseBytes == null) {
            val hasMore = filtered.size > limit
            return filtered.take(limit) to hasMore
        }
        val budget = (maxResponseBytes - 256).coerceAtLeast(1)
        val chosen = mutableListOf<ViewInfo>()
        var used = 0L
        for (v in filtered.take(limit)) {
            val est =
                v.name.toByteArray().size.toLong() +
                    v.dialect.toByteArray().size.toLong() +
                    v.sql.toByteArray().size.toLong() +
                    160L
            if (chosen.isNotEmpty() && used + est > budget) break
            if (est > budget) {
                throw HoglakeException.BackendResultTooLarge(
                    "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                )
            }
            chosen += v
            used += est
        }
        return chosen to (filtered.size > chosen.size)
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
    ): ViewInfo
}
