package com.posthog.hoglake.service

import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.ViewRepo
import org.jdbi.v3.core.Handle

/**
 * Uniqueness of a table's or a view's name in its namespace
 * (docs/identifier-case.md, "Uniqueness"), checked under the per-catalog
 * commit lock by every PostgreSQL path that creates or renames one:
 * `createTable`, a table rename, `createView`.
 *
 * Tables and views are ONE scope. Against a sibling of the SAME kind, an
 * exact duplicate is refused as it always was, whatever the flag says, and
 * a fold-equal one is staged ([CollidingNames.Kind.TABLE] or
 * [CollidingNames.Kind.VIEW]). Against the OTHER kind every fold-equal
 * name is staged, the same spelling included
 * ([CollidingNames.Kind.TABLE_VIEW]): no exact table-against-view check
 * existed before, so none of it is refused outright.
 */
internal object RelationNames {
    /**
     * [creating] is [CollidingNames.Kind.TABLE] or [CollidingNames.Kind.VIEW].
     * [selfTableId] is the table being renamed or replaced: it is not its
     * own sibling, so a rename that changes only its case passes. [ns]
     * carries the namespace's STORED name, which the refusals quote.
     */
    fun requireFree(
        h: Handle,
        catalogId: Long,
        catalogName: String,
        ns: NamespaceInfo,
        name: String,
        creating: CollidingNames.Kind,
        colliding: CollidingNames,
        selfTableId: Long? = null,
        selfViewId: Long? = null,
    ) {
        require(
            creating == CollidingNames.Kind.TABLE || creating == CollidingNames.Kind.VIEW,
        ) { "not a relation: $creating" }
        val site = colliding.at(catalogName, ns.namespaceId)
        // Up to two fold-equal rows each, exact spelling first. The self
        // filter runs after the LIMIT, which is enough: [selfTableId] or
        // [selfViewId] is at most one of the two, so any other sibling is still read.
        val tables = TableRepo.liveFoldEqual(h, catalogId, ns.namespaceId, name).filter { it.tableId != selfTableId }
        val views =
            ViewRepo.liveFoldEqual(h, catalogId, ns.namespaceId, ns.name, name).filter { it.viewId != selfViewId }
        if (creating == CollidingNames.Kind.TABLE) {
            tables.firstOrNull { it.name == name }?.let { throw CollidingNames.tableExists(it.name, ns.name) }
            tables.firstOrNull()?.let { t ->
                site.found(CollidingNames.Kind.TABLE) { CollidingNames.tableExists(t.name, ns.name) }
            }
            views.firstOrNull()?.let { v ->
                site.found(CollidingNames.Kind.TABLE_VIEW) { CollidingNames.viewExists(v.name, ns.name) }
            }
        } else {
            views.firstOrNull { it.name == name }?.let { throw CollidingNames.viewExists(it.name, ns.name) }
            views.firstOrNull()?.let { v ->
                site.found(CollidingNames.Kind.VIEW) { CollidingNames.viewExists(v.name, ns.name) }
            }
            tables.firstOrNull()?.let { t ->
                site.found(CollidingNames.Kind.TABLE_VIEW) { CollidingNames.tableExists(t.name, ns.name) }
            }
        }
    }
}
