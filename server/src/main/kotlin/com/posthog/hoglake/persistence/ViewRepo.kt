package com.posthog.hoglake.persistence

import com.posthog.hoglake.model.ViewInfo
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.mapper.RowMapper
import java.util.UUID

/**
 * hog_view: single versioned table (begin/end snapshot), one live row
 * per (namespace, name) enforced by the hog_view_live_name partial
 * index. The view id allocator lives on hog_catalog.next_view_id;
 * advancing it is only legal under the catalog commit lock.
 */
object ViewRepo {
    /** Maps a hog_view row; the namespace NAME is supplied by the caller. */
    private fun viewMapper(namespace: String) =
        RowMapper { rs, _ ->
            ViewInfo(
                viewId = rs.getLong("view_id"),
                viewUuid = rs.getObject("view_uuid") as UUID,
                namespace = namespace,
                name = rs.getString("name"),
                dialect = rs.getString("dialect"),
                sql = rs.getString("sql"),
            )
        }

    /**
     * Up to [NameResolution.CANDIDATE_LIMIT] live views of the namespace
     * whose names are fold-equal to [name], the exact spelling first, then
     * by the name's bytes. One probe of `hog_view_live_name_folded`.
     */
    fun liveFoldEqual(
        handle: Handle,
        catalogId: Long,
        namespaceId: Long,
        namespace: String,
        name: String,
    ): List<ViewInfo> =
        handle.createQuery(FIND_LIVE_SQL)
            .bind("catalogId", catalogId)
            .bind("namespaceId", namespaceId)
            .bind("name", name)
            .map(viewMapper(namespace))
            .list()

    /** [liveFoldEqual]'s statement, `internal` so the plan test EXPLAINs the SQL production runs. */
    internal val FIND_LIVE_SQL =
        """
            SELECT view_id, view_uuid, name, dialect, sql FROM hog_view
            WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
              AND ${NamespaceRepo.folded("name")} AND end_snapshot IS NULL
            ${NamespaceRepo.exactFirst("name")}
        """

    /** All live views in a namespace, ordered by name. */
    fun listLive(
        handle: Handle,
        catalogId: Long,
        namespaceId: Long,
        namespace: String,
    ): List<ViewInfo> =
        handle.createQuery(
            """
            SELECT view_id, view_uuid, name, dialect, sql FROM hog_view
            WHERE catalog_id = :catalogId AND namespace_id = :namespaceId
              AND end_snapshot IS NULL
            ORDER BY name
            """,
        )
            .bind("catalogId", catalogId)
            .bind("namespaceId", namespaceId)
            .map(viewMapper(namespace))
            .list()
}
