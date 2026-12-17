package com.posthog.hoglake.service

import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Jdbi
import java.util.UUID

/**
 * PostgreSQL [ViewBackend] facade delegating view DDL and reads to
 * [MetadataDbViewBackend] over [PostgresMetadataDb].
 */
class ViewService(
    jdbi: Jdbi,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this service stages the
     * refusal of a name that collides with a live sibling after ASCII
     * case folding. See [CollidingNames].
     */
    internal val collidingNames: CollidingNames = CollidingNames(),
    commitLockTimeoutMs: Long = 0,
) : ViewBackend {
    private val delegate =
        MetadataDbViewBackend(
            db = PostgresMetadataDb(jdbi),
            collidingNames = collidingNames,
            commitLockTimeoutMs = commitLockTimeoutMs,
        )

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
        delegate.create(
            catalog = catalog,
            namespace = namespace,
            name = name,
            sql = sql,
            dialect = dialect,
            author = author,
            message = message,
            replace = replace,
            expectedViewUuid = expectedViewUuid,
            expectedDialect = expectedDialect,
            namespaceFence = namespaceFence,
        )

    override fun get(
        catalog: String,
        namespace: String,
        name: String,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewInfo = delegate.get(catalog, namespace, name, namespaceFence, maxResponseBytes)

    /** Live views in the namespace, ordered by name. */
    override fun list(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): List<ViewInfo> = delegate.list(catalog, namespace, namespaceFence)

    override fun listPage(
        catalog: String,
        namespace: String,
        after: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewPage = delegate.listPage(catalog, namespace, after, limit, namespaceFence, maxResponseBytes)

    override fun drop(
        catalog: String,
        namespace: String,
        name: String,
        author: String?,
        message: String?,
        expectedViewUuid: UUID?,
        namespaceFence: NamespaceFence?,
    ): CommitResult = delegate.drop(catalog, namespace, name, author, message, expectedViewUuid, namespaceFence)

    override fun rename(
        catalog: String,
        namespace: String,
        name: String,
        newName: String,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewInfo = delegate.rename(catalog, namespace, name, newName, author, message, namespaceFence, maxResponseBytes)
}
