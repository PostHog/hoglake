package com.posthog.hoglake.service

import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.SnapshotRepo
import com.posthog.hoglake.persistence.ViewRepo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.jdbi.v3.core.transaction.TransactionIsolationLevel
import java.util.UUID

/**
 * View DDL + reads, following the CatalogService commit pattern: one
 * transaction that (1) takes the per-catalog commit lock, (2) allocates
 * the next snapshot off hog_catalog, (3) records the snapshot + typed
 * change row (view_created / view_dropped with object_id = view_id),
 * then (4) writes the hog_view row.
 *
 * The view SQL is stored VERBATIM: the server never parses, validates,
 * or rewrites it — it is an opaque string in the declared dialect,
 * interpreted only by the query engine that reads it back.
 */
class ViewService(
    private val jdbi: Jdbi,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this service stages the
     * refusal of a name that collides with a live sibling after ASCII
     * case folding. See [CollidingNames].
     */
    internal val collidingNames: CollidingNames = CollidingNames(),
) : ViewBackend {
    override fun create(
        catalog: String,
        namespace: String,
        name: String,
        sql: String,
        dialect: String,
        author: String?,
        message: String?,
        replace: Boolean,
        expectedViewUuid: UUID?,
        expectedDialect: String?,
        namespaceFence: NamespaceFence?,
    ): ViewInfo =
        Audit.audited(
            if (replace) "view_replace" else "view_create",
            catalog,
            "$namespace.$name",
            detail = { "dialect=$dialect" },
            actor = { author },
            message = { message },
        ) {
            Identifiers.validate("view", name)
            if (sql.isBlank()) throw HoglakeException.Validation("view sql must not be blank")
            if (dialect.isBlank()) throw HoglakeException.Validation("view dialect must not be blank")
            if (expectedViewUuid != null && !replace) {
                throw HoglakeException.Validation("expected_view_uuid requires replace=true")
            }
            if (expectedDialect != null) {
                if (!replace) throw HoglakeException.Validation("expected_dialect requires replace=true")
                if (expectedDialect.isBlank()) throw HoglakeException.Validation("expected_dialect must not be blank")
            }
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
                namespaceFence?.check(ns)
                val existing =
                    if (replace) {
                        ViewRepo.findLiveByName(h, cat.catalogId, ns.namespaceId, ns.name, name)
                    } else {
                        null
                    }
                if (expectedViewUuid != null && existing?.viewUuid != expectedViewUuid) {
                    throw HoglakeException.CommitConflict(
                        "view '$namespace.$name' expected_view_uuid mismatch",
                    )
                }
                if (expectedDialect != null &&
                    existing != null &&
                    !existing.dialect.equals(expectedDialect, ignoreCase = true)
                ) {
                    throw HoglakeException.CommitConflict(
                        "view '$namespace.$name' has dialect '${existing.dialect}', not '$expectedDialect'",
                    )
                }
                // Check against live views AND live tables (excluding only the view being replaced).
                RelationNames.requireFree(
                    h,
                    cat.catalogId,
                    cat.name,
                    ns,
                    name,
                    CollidingNames.Kind.VIEW,
                    collidingNames,
                    selfViewId = existing?.viewId,
                )
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                if (existing != null) {
                    SnapshotRepo.insertChange(
                        h,
                        cat.catalogId,
                        alloc.snapshotId,
                        ChangeKind.VIEW_DROPPED,
                        existing.viewId,
                    )
                    ViewRepo.endLive(h, cat.catalogId, existing.viewId, alloc.snapshotId)
                }
                val viewId = ViewRepo.allocateViewId(h, cat.catalogId)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.VIEW_CREATED,
                    viewId,
                )
                val viewUuid =
                    ViewRepo.insert(
                        h,
                        cat.catalogId,
                        viewId,
                        ns.namespaceId,
                        name,
                        dialect,
                        sql,
                        alloc.snapshotId,
                    )
                ViewInfo(
                    viewId = viewId,
                    viewUuid = viewUuid,
                    namespace = ns.name,
                    name = name,
                    dialect = dialect,
                    sql = sql,
                ).withCreatedSnapshotId(alloc.snapshotId)
            }
        }

    override fun get(
        catalog: String,
        namespace: String,
        name: String,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewInfo =
        jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ) { h ->
            val cat = requireCatalog(h, catalog)
            val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
            if (namespaceFence != null &&
                (
                    ns.namespaceId != namespaceFence.expectedNamespaceId ||
                        ns.containment != namespaceFence.expectedContainment
                )
            ) {
                throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
            }
            if (maxResponseBytes != null) {
                val budget =
                    (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                        .coerceAtLeast(1L)
                val candidates =
                    h.createQuery(
                        """
                        SELECT view_id, view_uuid, name, dialect,
                               CASE WHEN octet_length(name) + octet_length(dialect) + octet_length(sql) > :budget
                                    THEN NULL ELSE sql END AS sql,
                               octet_length(name) + octet_length(dialect) + octet_length(sql) AS est_bytes
                        FROM hog_view
                        WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
                          AND lower(name) = lower(:name) AND end_snapshot IS NULL
                        ORDER BY (name = :name) DESC, name ASC
                        LIMIT :limit
                        """,
                    )
                        .bind("budget", budget)
                        .bind("catalogId", cat.catalogId)
                        .bind("namespaceId", ns.namespaceId)
                        .bind("name", name)
                        .bind("limit", NameResolution.CANDIDATE_LIMIT)
                        .map { rs, _ ->
                            Pair(
                                rs.getString("sql"),
                                Triple(
                                    rs.getLong("view_id"),
                                    rs.getObject("view_uuid", UUID::class.java),
                                    Triple(rs.getString("name"), rs.getString("dialect"), rs.getLong("est_bytes")),
                                ),
                            )
                        }
                        .list()
                val matched =
                    NameResolution.resolve(
                        "view",
                        name,
                        candidates,
                        NameResolution.inNamespace(ns.name),
                    ) { it.second.third.first }
                        ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                val sqlText =
                    matched.first
                        ?: throw HoglakeException.BackendResultTooLarge(
                            "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                        )
                return@inTransactionUnchecked ViewInfo(
                    viewId = matched.second.first,
                    viewUuid = matched.second.second,
                    namespace = ns.name,
                    name = matched.second.third.first,
                    dialect = matched.second.third.second,
                    sql = sqlText,
                )
            }
            ViewRepo.findLiveByName(h, cat.catalogId, ns.namespaceId, ns.name, name)
                ?: throw HoglakeException.NotFound(
                    "view '$namespace.$name' in catalog '$catalog'",
                )
        }

    /** Live views in the namespace, ordered by name. */
    override fun list(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): List<ViewInfo> =
        if (namespaceFence != null) {
            jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ) { h ->
                val cat = requireCatalog(h, catalog)
                val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
                namespaceFence.checkRead(ns) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
                ViewRepo.listLive(h, cat.catalogId, ns.namespaceId, ns.name)
            }
        } else {
            jdbi.withHandleUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
                ViewRepo.listLive(h, cat.catalogId, ns.namespaceId, ns.name)
            }
        }

    override fun listPage(
        catalog: String,
        namespace: String,
        after: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewPage =
        jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ) { h ->
            val cat = requireCatalog(h, catalog)
            val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
            if (namespaceFence != null &&
                (
                    ns.namespaceId != namespaceFence.expectedNamespaceId ||
                        ns.containment != namespaceFence.expectedContainment
                )
            ) {
                throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            }
            var bounded = limit.coerceIn(1, 1000)
            var extraAfterBudget = false
            if (maxResponseBytes != null) {
                val sizes =
                    h.createQuery(
                        """
                        SELECT name, octet_length(name) + octet_length(dialect) + octet_length(sql) AS est_bytes
                        FROM hog_view
                        WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
                          AND end_snapshot IS NULL
                          ${if (after != null) "AND name > :after" else ""}
                        ORDER BY name ASC
                        LIMIT :limit
                        """,
                    )
                        .bind("catalogId", cat.catalogId)
                        .bind("namespaceId", ns.namespaceId)
                        .also { if (after != null) it.bind("after", after) }
                        .bind("limit", bounded + 1)
                        .map { rs, _ -> rs.getString("name") to rs.getLong("est_bytes") }
                        .list()
                if (sizes.isEmpty()) return@inTransactionUnchecked ViewPage(emptyList(), false, null)
                val budget = maxResponseBytes.toLong()
                var used = 0L
                var fit = 0
                for ((viewName, estRaw) in sizes.take(bounded)) {
                    val est = estRaw + ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD
                    if (fit > 0 && used + est > budget) break
                    if (est > budget) {
                        val hasMore = sizes.size > 1
                        return@inTransactionUnchecked ViewPage(
                            emptyList(),
                            hasMore,
                            if (hasMore) viewName else null,
                        )
                    }
                    used += est
                    fit++
                }
                extraAfterBudget = sizes.size > fit
                bounded = fit
            }
            val rows =
                h.createQuery(
                    """
                    SELECT view_id, view_uuid, name, dialect, sql FROM hog_view
                    WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
                      AND end_snapshot IS NULL
                      ${if (after != null) "AND name > :after" else ""}
                    ORDER BY name ASC
                    LIMIT :limit
                    """,
                )
                    .bind("catalogId", cat.catalogId)
                    .bind("namespaceId", ns.namespaceId)
                    .also { if (after != null) it.bind("after", after) }
                    .bind("limit", if (maxResponseBytes != null) bounded else bounded + 1)
                    .map { rs, _ ->
                        ViewInfo(
                            viewId = rs.getLong("view_id"),
                            viewUuid = rs.getObject("view_uuid", UUID::class.java),
                            namespace = ns.name,
                            name = rs.getString("name"),
                            dialect = rs.getString("dialect"),
                            sql = rs.getString("sql"),
                        )
                    }
                    .list()
            val page = rows.take(bounded)
            val hasMore = if (maxResponseBytes != null) extraAfterBudget else rows.size > bounded
            ViewPage(page, hasMore, if (hasMore) page.lastOrNull()?.name else null)
        }

    override fun drop(
        catalog: String,
        namespace: String,
        name: String,
        author: String?,
        message: String?,
        expectedViewUuid: UUID?,
        namespaceFence: NamespaceFence?,
    ): CommitResult =
        Audit.audited(
            "view_drop",
            catalog,
            "$namespace.$name",
            detail = { "snapshot=${it.snapshotId}" },
            actor = { author },
            message = { message },
        ) {
            requireOperationMetadata(author, message)
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DROP)
                val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
                namespaceFence?.check(ns)
                val candidates =
                    h.createQuery(
                        """
                        SELECT view_id, view_uuid, name
                        FROM hog_view
                        WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
                          AND lower(name) = lower(:name) AND end_snapshot IS NULL
                        ORDER BY (name = :name) DESC, name ASC
                        LIMIT :limit
                        """,
                    )
                        .bind("catalogId", cat.catalogId)
                        .bind("namespaceId", ns.namespaceId)
                        .bind("name", name)
                        .bind("limit", NameResolution.CANDIDATE_LIMIT)
                        .map { rs, _ ->
                            Triple(
                                rs.getLong("view_id"),
                                rs.getObject("view_uuid", UUID::class.java),
                                rs.getString("name"),
                            )
                        }
                        .list()
                val view =
                    NameResolution.resolve("view", name, candidates, NameResolution.inNamespace(ns.name)) { it.third }
                        ?: throw HoglakeException.NotFound(
                            "view '$namespace.$name' in catalog '$catalog'",
                        )
                if (expectedViewUuid != null && view.second != expectedViewUuid) {
                    throw HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch")
                }
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.VIEW_DROPPED,
                    view.first,
                )
                ViewRepo.endLive(h, cat.catalogId, view.first, alloc.snapshotId)
                CommitResult(snapshotId = alloc.snapshotId, schemaVersion = alloc.schemaVersion)
                    .withDroppedObjectUuid(view.second)
            }
        }

    override fun rename(
        catalog: String,
        namespace: String,
        name: String,
        newName: String,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewInfo =
        Audit.audited(
            "view_rename",
            catalog,
            "$namespace.$name",
            detail = { "new_name=$newName" },
            actor = { author },
            message = { message },
        ) {
            Identifiers.validate("view", newName)
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                val ns = requireNamespace(h, cat.catalogId, catalog, namespace)
                namespaceFence?.check(ns)
                val view =
                    if (maxResponseBytes != null) {
                        val budget =
                            (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                                .coerceAtLeast(1L)
                        val candidates =
                            h.createQuery(
                                """
                                SELECT view_id, view_uuid, name, dialect,
                                       CASE WHEN octet_length(:newName) + octet_length(dialect) +
                                                 octet_length(sql) > :budget
                                            THEN NULL ELSE sql END AS sql
                                FROM hog_view
                                WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
                                  AND lower(name) = lower(:name) AND end_snapshot IS NULL
                                ORDER BY (name = :name) DESC, name ASC
                                LIMIT :limit
                                """,
                            )
                                .bind("newName", newName)
                                .bind("budget", budget)
                                .bind("catalogId", cat.catalogId)
                                .bind("namespaceId", ns.namespaceId)
                                .bind("name", name)
                                .bind("limit", NameResolution.CANDIDATE_LIMIT)
                                .map { rs, _ ->
                                    Pair(
                                        rs.getString("sql"),
                                        Triple(
                                            rs.getLong("view_id"),
                                            rs.getObject("view_uuid", UUID::class.java),
                                            rs.getString("name") to rs.getString("dialect"),
                                        ),
                                    )
                                }
                                .list()
                        val matched =
                            NameResolution.resolve(
                                "view",
                                name,
                                candidates,
                                NameResolution.inNamespace(ns.name),
                            ) { it.second.third.first }
                                ?: throw HoglakeException.NotFound(
                                    "view '$namespace.$name' in catalog '$catalog'",
                                )
                        val sqlText =
                            matched.first
                                ?: throw HoglakeException.BackendResultTooLarge(
                                    "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                                )
                        ViewInfo(
                            viewId = matched.second.first,
                            viewUuid = matched.second.second,
                            namespace = ns.name,
                            name = matched.second.third.first,
                            dialect = matched.second.third.second,
                            sql = sqlText,
                        )
                    } else {
                        ViewRepo.findLiveByName(h, cat.catalogId, ns.namespaceId, ns.name, name)
                            ?: throw HoglakeException.NotFound(
                                "view '$namespace.$name' in catalog '$catalog'",
                            )
                    }
                if (maxResponseBytes != null) {
                    ViewResponseBudget.checkRenamed(maxResponseBytes, view, newName)
                }
                if (view.name == newName) {
                    return@inTransactionUnchecked view
                }
                RelationNames.requireFree(
                    h,
                    cat.catalogId,
                    cat.name,
                    ns,
                    newName,
                    CollidingNames.Kind.VIEW,
                    collidingNames,
                    selfViewId = view.viewId,
                )
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.VIEW_DROPPED,
                    view.viewId,
                )
                ViewRepo.endLive(h, cat.catalogId, view.viewId, alloc.snapshotId)
                val newViewId = ViewRepo.allocateViewId(h, cat.catalogId)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.VIEW_CREATED,
                    newViewId,
                )
                val newViewUuid =
                    ViewRepo.insert(
                        h,
                        cat.catalogId,
                        newViewId,
                        ns.namespaceId,
                        newName,
                        view.dialect,
                        view.sql,
                        alloc.snapshotId,
                    )
                ViewInfo(
                    viewId = newViewId,
                    viewUuid = newViewUuid,
                    namespace = ns.name,
                    name = newName,
                    dialect = view.dialect,
                    sql = view.sql,
                )
            }
        }

    private fun requireCatalog(
        h: Handle,
        name: String,
    ) = CatalogRepo.findByName(h, name)
        ?: throw HoglakeException.NotFound("catalog '$name'")

    private fun requireNamespace(
        h: Handle,
        catalogId: Long,
        catalog: String,
        name: String,
    ): NamespaceInfo =
        NamespaceRepo.findLiveByName(h, catalogId, name)
            ?: throw HoglakeException.NotFound("namespace '$name' in catalog '$catalog'")
}
