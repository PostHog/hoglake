package com.posthog.hoglake.persistence

import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.service.NameResolution
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.statement.UnableToExecuteStatementException

/**
 * hog_namespace. Not snapshot-versioned in v1 (rename disallowed, drop
 * requires emptiness); liveness is the `dropped` flag.
 */
object NamespaceRepo {
    /**
     * Insert a namespace row. The live-name unique index backstops the
     * service-level duplicate check -> [HoglakeException.AlreadyExists].
     */
    fun insert(
        handle: Handle,
        catalogId: Long,
        namespaceId: Long,
        name: String,
    ): NamespaceInfo =
        try {
            handle.createUpdate(
                """
                INSERT INTO hog_namespace (catalog_id, namespace_id, name)
                VALUES (:catalogId, :namespaceId, :name)
                """,
            )
                .bind("catalogId", catalogId)
                .bind("namespaceId", namespaceId)
                .bind("name", name)
                .execute()
                .let { NamespaceInfo(namespaceId, name) }
        } catch (e: UnableToExecuteStatementException) {
            if (Pg.isUniqueViolation(e)) {
                throw HoglakeException.AlreadyExists("namespace '$name' already exists")
            }
            throw e
        }

    /**
     * The namespaces visible at [snapshot], derived from the change log:
     * hog_namespace carries only a liveness flag, but every create and
     * drop records a namespace_created / namespace_dropped change row.
     *
     * Visible at S = no create after S, and either not dropped or
     * dropped after S. Expiry cascades change rows away only BELOW the
     * floor, and a read at S is refused below the floor, so a missing
     * row always means "before every readable S": a namespace whose
     * create expired was created before S, and a dropped namespace whose
     * drop expired was gone before S. Names are unique at any one S (a
     * same-named namespace can only be created after the drop).
     */
    fun listAt(
        handle: Handle,
        catalogId: Long,
        snapshot: Long,
    ): List<NamespaceInfo> =
        handle.createQuery(LIST_AT_SQL)
            .bind("catalogId", catalogId)
            .bind("snapshot", snapshot)
            .map(::namespaceRow)
            .list()

    /**
     * [listAt]'s rule for one name, resolved by fold
     * ([NameResolution]): the namespaces visible at [snapshot] whose names
     * are fold-equal to [name], the exact spelling first. Throws
     * [HoglakeException.AmbiguousName] for two fold-equal namespaces and
     * neither exact, which only a pair from before the rule can produce.
     */
    fun findAt(
        handle: Handle,
        catalogId: Long,
        name: String,
        snapshot: Long,
    ): NamespaceInfo? =
        NameResolution.resolve(
            "namespace",
            name,
            handle.createQuery(FIND_AT_SQL)
                .bind("catalogId", catalogId)
                .bind("name", name)
                .bind("snapshot", snapshot)
                .map(::namespaceRow)
                .list(),
        ) { it.name }

    /**
     * [findAt]'s statement, `internal` so the plan test EXPLAINs it. A
     * read at a snapshot has no name index (a dropped namespace's row
     * is not in the live indexes), so the fold changes this statement's
     * filter and not its plan: it reads the catalog's namespaces through
     * the primary key, one LATERAL probe each, as [LIST_AT_SQL] does.
     */
    internal val FIND_AT_SQL =
        """
            SELECT n.namespace_id, n.name, n.contained_field, n.contained_value, n.contained_org
            $VISIBLE_FROM
            WHERE n.catalog_id = :catalogId AND ${folded("n.name")} AND $VISIBLE_WHERE
            ${exactFirst("n.name")}
        """

    /**
     * [listAt]'s statement, `internal` so the plan test EXPLAINs the SQL
     * production runs.
     *
     * One LATERAL probe per namespace, on `hog_snapshot_change_conflict`
     * (catalog_id, object_id, kind, snapshot_id). The aggregate keeps the
     * LATERAL from being flattened, which is the point: the EXISTS form
     * this replaced let the planner turn the drop check into a hashed
     * SubPlan over `snapshot_id > :snapshot` with catalog_id only a hash
     * key, which read every change row above the pin in EVERY catalog.
     * A set-based form (one aggregate over the two kinds) is no better
     * here: no index leads on (catalog_id, kind), so it reads the
     * catalog's whole change log.
     *
     * MEASURED by `NamespaceListingQueryPlanIntegrationTest` (3,000
     * namespaces in one catalog, 200,000 table change rows on the same
     * object ids, a second catalog of the same size; PG 18, warm, serial,
     * custom and generic plans alike): one probe per namespace at about
     * 3 shared buffers each.
     */
    internal val LIST_AT_SQL =
        """
            SELECT n.namespace_id, n.name, n.contained_field, n.contained_value, n.contained_org
            $VISIBLE_FROM
            WHERE n.catalog_id = :catalogId AND $VISIBLE_WHERE
            ORDER BY n.name
        """

    private const val VISIBLE_FROM = """FROM hog_namespace n
            CROSS JOIN LATERAL (
                SELECT bool_or(sc.kind = 'namespace_created') AS created_after,
                       bool_or(sc.kind = 'namespace_dropped') AS dropped_after
                FROM hog_snapshot_change sc
                WHERE sc.catalog_id = n.catalog_id
                  AND sc.object_id = n.namespace_id
                  AND sc.kind IN ('namespace_created', 'namespace_dropped')
                  AND sc.snapshot_id > :snapshot
            ) c"""

    // bool_or over no rows is NULL, hence IS NOT TRUE / IS TRUE.
    private const val VISIBLE_WHERE = "c.created_after IS NOT TRUE AND (NOT n.dropped OR c.dropped_after IS TRUE)"

    /**
     * The folded name predicate on [column], bound to `:name`: the
     * expression the V38 indexes are built on, verbatim, so the planner
     * can match it. `COLLATE "C"` on both sides, because `lower()` under
     * another collation is locale-aware and only ASCII `A`-`Z` may fold
     * ([com.posthog.hoglake.service.Identifiers.fold]). Functions, not
     * vals: the statements that use them are initialized above them.
     */
    internal fun folded(column: String): String =
        "lower($column COLLATE \"C\") = lower(CAST(:name AS text) COLLATE \"C\")"

    /**
     * [NameResolution]'s order and limit: the row spelled exactly as
     * `:name` first, then by the name's bytes, so both stores read the
     * same candidates of a larger group.
     */
    internal fun exactFirst(column: String): String =
        "ORDER BY ($column = :name) DESC, $column COLLATE \"C\" LIMIT ${NameResolution.CANDIDATE_LIMIT}"

    /**
     * The live namespace [name] names, resolved by fold ([NameResolution]):
     * `events` finds `Events`. Throws [HoglakeException.AmbiguousName] for
     * two live fold-equal namespaces and neither exact.
     *
     * Not an existence check for a create: a create refuses only an EXACT
     * duplicate outright and stages a fold-equal one, so it reads
     * [liveFoldEqual] instead.
     */
    fun findLiveByName(
        handle: Handle,
        catalogId: Long,
        name: String,
    ): NamespaceInfo? = NameResolution.resolve("namespace", name, liveFoldEqual(handle, catalogId, name)) { it.name }

    /**
     * Up to [NameResolution.CANDIDATE_LIMIT] live namespaces whose names
     * are fold-equal to [name], the one spelled exactly as [name] first,
     * then by the name's bytes. One probe of `hog_namespace_live_name_folded`.
     */
    fun liveFoldEqual(
        handle: Handle,
        catalogId: Long,
        name: String,
    ): List<NamespaceInfo> =
        handle.createQuery(FIND_LIVE_SQL)
            .bind("catalogId", catalogId)
            .bind("name", name)
            .map(::namespaceRow)
            .list()

    /** [liveFoldEqual]'s statement, `internal` so the plan test EXPLAINs the SQL production runs. */
    internal val FIND_LIVE_SQL =
        """
            SELECT namespace_id, name, contained_field, contained_value, contained_org FROM hog_namespace
            WHERE catalog_id = :catalogId AND ${folded("name")} AND NOT dropped
            ${exactFirst("name")}
        """

    /**
     * The namespace a READ of [cat] resolves [name] to, or NotFound. A
     * head read ([pinned] false) resolves the live namespace. A pinned
     * read (`snapshot` / `at_timestamp` given) resolves the incarnation
     * alive at [at] ([findAt]): a pinned reader must still see a
     * namespace dropped after its pin, and must not see one recreated
     * under the same name after it. Every read that takes a pin
     * (getTable, listTables, listFiles, partitionValues, fileStats,
     * changes, planScan) resolves through here, so they agree on the
     * incarnation; [at] alone cannot tell a head read from a pinned read
     * that names head, hence the flag.
     */
    fun requireForRead(
        handle: Handle,
        cat: CatalogInfo,
        name: String,
        at: Long,
        pinned: Boolean,
    ): NamespaceInfo =
        if (!pinned) {
            findLiveByName(handle, cat.catalogId, name)
                ?: throw HoglakeException.NotFound("namespace '$name' in catalog '${cat.name}'")
        } else {
            findAt(handle, cat.catalogId, name, at)
                ?: throw HoglakeException.NotFound("namespace '$name' in catalog '${cat.name}' at snapshot $at")
        }

    /** The live namespace contained for `field = value`: one probe of `hog_namespace_live_containment`. */
    fun findLiveContained(
        handle: Handle,
        catalogId: Long,
        field: String,
        value: Long,
    ): NamespaceInfo? =
        handle.createQuery(
            """
            SELECT namespace_id, name, contained_field, contained_value, contained_org FROM hog_namespace
            WHERE catalog_id = :catalogId AND NOT dropped AND contained_field = :field AND contained_value = :value
            """,
        )
            .bind("catalogId", catalogId)
            .bind("field", field)
            .bind("value", value)
            .map(::namespaceRow)
            .findOne()
            .orElse(null)

    fun listLive(
        handle: Handle,
        catalogId: Long,
    ): List<NamespaceInfo> =
        handle.createQuery(
            """
            SELECT namespace_id, name, contained_field, contained_value, contained_org FROM hog_namespace
            WHERE catalog_id = :catalogId AND NOT dropped
            ORDER BY name
            """,
        )
            .bind("catalogId", catalogId)
            .map(::namespaceRow)
            .list()

    private fun namespaceRow(
        rs: java.sql.ResultSet,
        @Suppress("UNUSED_PARAMETER") ctx: org.jdbi.v3.core.statement.StatementContext,
    ): NamespaceInfo {
        val field = rs.getString("contained_field")
        return NamespaceInfo(
            rs.getLong("namespace_id"),
            rs.getString("name"),
            field?.let { NamespaceContainment(it, rs.getLong("contained_value"), rs.getString("contained_org")) },
        )
    }

    /**
     * Set (or, with null, clear) a live namespace's containment. The
     * caller holds the catalog commit lock and has checked the
     * preconditions; the live-containment unique index backstops "one
     * namespace per value" -> [HoglakeException.AlreadyExists].
     */
    fun setContainment(
        handle: Handle,
        catalogId: Long,
        namespaceId: Long,
        containment: NamespaceContainment?,
    ) {
        try {
            handle.createUpdate(
                """
                UPDATE hog_namespace SET contained_field = :field, contained_value = :value, contained_org = :org
                WHERE catalog_id = :catalogId AND namespace_id = :namespaceId AND NOT dropped
                """,
            )
                .bind("catalogId", catalogId)
                .bind("namespaceId", namespaceId)
                .bind("field", containment?.field)
                .bind("value", containment?.value)
                .bind("org", containment?.org)
                .execute()
        } catch (e: UnableToExecuteStatementException) {
            if (Pg.isUniqueViolation(e)) {
                throw HoglakeException.AlreadyExists(
                    "another namespace is already contained for ${containment?.field} = ${containment?.value}",
                )
            }
            throw e
        }
    }

    /**
     * Drop tail: set the liveness flag. The row itself stays — namespace
     * ids are not reused, so a dropped namespace keeps its history and a
     * fresh namespace of the same name is a new id, never a resurrection.
     */
    fun markDropped(
        handle: Handle,
        catalogId: Long,
        namespaceId: Long,
    ) {
        handle.createUpdate(
            """
            UPDATE hog_namespace SET dropped = true
            WHERE catalog_id = :catalogId AND namespace_id = :namespaceId AND NOT dropped
            """,
        )
            .bind("catalogId", catalogId)
            .bind("namespaceId", namespaceId)
            .execute()
    }
}
