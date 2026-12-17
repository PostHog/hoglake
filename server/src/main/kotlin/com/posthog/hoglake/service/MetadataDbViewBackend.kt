package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.PostgresSqlDialect
import com.posthog.hoglake.db.SqlDialect
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.statement.UnableToExecuteStatementException
import java.util.UUID

/**
 * Shared [ViewBackend] backed by [MetadataDb] on the converged `hog_view`,
 * `hog_namespace`, `hog_table_version`, `hog_snapshot`, and `hog_snapshot_change`
 * schema.
 *
 * View DDL step order (inside [MetadataDb.inLockedWrite]):
 * 1. Validate request inputs before acquiring any lock or allocating a snapshot.
 * 2. Acquire the per-catalog commit lock (`DDL` for create/rename, `DROP` for drop)
 *    and resolve the live namespace + relation name candidates under that lock.
 * 3. Enforce namespace fences, `expectedViewUuid`/`expectedDialect`, and ASCII-fold
 *    collision checks (`CollidingNames`).
 * 4. Advance `hog_catalog` (`last_snapshot_id`, `schema_version`, and `next_view_id`
 *    when creating/renaming), stamp `hog_snapshot`, emit `hog_snapshot_change`, and
 *    mutate `hog_view` atomically.
 *
 * Runs identical SQL and guarded atomic transactions on both PostgreSQL and
 * converged SQLite.
 */
class MetadataDbViewBackend(
    private val db: MetadataDb,
    internal val collidingNames: CollidingNames = CollidingNames(),
    private val commitLockTimeoutMs: Long = 0,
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
        ViewProtocol.auditedCreate(catalog, namespace, name, dialect, author, message, replace) {
            ViewProtocol.validateCreate(name, sql, dialect, replace, expectedViewUuid, expectedDialect)
            db.inLockedWrite(
                catalog,
                commitLock = CommitLockPath.DDL,
                commitLockTimeoutMs = commitLockTimeoutMs,
            ) {
                val catalogId = db.resolveCatalogId(catalog)
                val d = db.dialect
                val ns = resolveLiveNamespace(catalog, catalogId, namespace)
                namespaceFence?.check(ns)

                val (viewCandidates, tableCandidates) = loadRelationCandidates(catalog, catalogId, ns.namespaceId, name)
                val existing =
                    if (replace) {
                        NameResolution.resolve(
                            "view",
                            name,
                            viewCandidates,
                            NameResolution.inNamespace(ns.name),
                        ) { it.name }
                    } else {
                        null
                    }
                ViewProtocol.checkReplaceExpectations(
                    namespace,
                    name,
                    existing?.viewUuid,
                    existing?.dialect,
                    expectedViewUuid,
                    expectedDialect,
                )
                checkViewNameFree(
                    catalog = catalog,
                    ns = ns,
                    name = name,
                    viewCandidates = viewCandidates,
                    tableCandidates = tableCandidates,
                    selfViewId = existing?.viewId,
                )

                val newUuid = UUID.randomUUID()
                val selfViewId = existing?.viewId ?: -1L
                var allocIdx = -1
                val results =
                    try {
                        db.writeBatch(
                            catalog,
                            "view-create",
                            replay = WriteReplay.DDL,
                            commitLock = CommitLockPath.DDL,
                        ) {
                            expectOne(
                                "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                                mapOf("catalogId" to catalogId, "catalog" to catalog),
                            ) { HoglakeException.NotFound("catalog '$catalog'") }

                            if (namespaceFence != null) {
                                MetadataDbFences.addNamespaceFence(this, d, catalogId, namespaceFence)
                            } else {
                                expectOne(
                                    """
                                SELECT COUNT(*) FROM hog_namespace
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND dropped = ${d.boolLit(false)}
                                """,
                                    mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                                ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
                            }

                            // Exact duplicate guard against other live views.
                            expectZero(
                                """
                            SELECT COUNT(*) FROM hog_view
                             WHERE catalog_id = :catalogId
                               AND namespace_id = :nsId
                               AND name = :name
                               AND end_snapshot IS NULL
                               AND view_id <> :selfViewId
                            """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "nsId" to ns.namespaceId,
                                    "name" to name,
                                    "selfViewId" to selfViewId,
                                ),
                            ) {
                                if (replace && existing == null) {
                                    HoglakeException.CommitConflict(
                                        "view '$namespace.$name' appeared concurrently during replace",
                                    )
                                } else {
                                    CollidingNames.viewExists(name, ns.name)
                                }
                            }

                            if (collidingNames.refuse) {
                                expectZero(
                                    """
                                SELECT COUNT(*) FROM hog_view
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND ${d.foldedEquals("name", "name")}
                                   AND end_snapshot IS NULL
                                   AND view_id <> :selfViewId
                                """,
                                    mapOf(
                                        "catalogId" to catalogId,
                                        "nsId" to ns.namespaceId,
                                        "name" to name,
                                        "selfViewId" to selfViewId,
                                    ),
                                ) { CollidingNames.viewExists(name, ns.name) }
                                expectZero(
                                    """
                                SELECT COUNT(*) FROM hog_table_version
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND ${d.foldedEquals("name", "name")}
                                   AND end_snapshot IS NULL
                                """,
                                    mapOf(
                                        "catalogId" to catalogId,
                                        "nsId" to ns.namespaceId,
                                        "name" to name,
                                    ),
                                ) { CollidingNames.tableExists(name, ns.name) }
                            }

                            if (replace && existing != null) {
                                if (expectedViewUuid != null) {
                                    expectOne(
                                        """
                                    SELECT COUNT(*) FROM hog_view
                                     WHERE catalog_id = :catalogId
                                       AND view_id = :viewId
                                       AND end_snapshot IS NULL
                                       AND view_uuid = :expectedUuid
                                    """,
                                        mapOf(
                                            "catalogId" to catalogId,
                                            "viewId" to existing.viewId,
                                            "expectedUuid" to d.bindUuid(expectedViewUuid),
                                        ),
                                    ) {
                                        HoglakeException.CommitConflict(
                                            "view '$namespace.$name' expected_view_uuid mismatch",
                                        )
                                    }
                                }
                                if (expectedDialect != null) {
                                    expectZero(
                                        """
                                    SELECT COUNT(*) FROM hog_view
                                     WHERE catalog_id = :catalogId
                                       AND view_id = :viewId
                                       AND end_snapshot IS NULL
                                       AND lower(dialect) <> lower(:expectedDialect)
                                    """,
                                        mapOf(
                                            "catalogId" to catalogId,
                                            "viewId" to existing.viewId,
                                            "expectedDialect" to expectedDialect,
                                        ),
                                    ) {
                                        HoglakeException.CommitConflict(
                                            "view '$namespace.$name' dialect mismatch",
                                        )
                                    }
                                }
                            } else if (replace && expectedDialect != null) {
                                expectZero(
                                    """
                                SELECT COUNT(*) FROM hog_view
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND ${d.foldedEquals("name", "name")}
                                   AND end_snapshot IS NULL
                                   AND lower(dialect) <> lower(:expectedDialect)
                                """,
                                    mapOf(
                                        "catalogId" to catalogId,
                                        "nsId" to ns.namespaceId,
                                        "name" to name,
                                        "expectedDialect" to expectedDialect,
                                    ),
                                ) {
                                    HoglakeException.CommitConflict(
                                        "view '$namespace.$name' dialect mismatch",
                                    )
                                }
                            }

                            affectOne(
                                """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1,
                                   next_view_id = next_view_id + 1
                             WHERE catalog_id = :catalogId AND name = :catalog
                            """,
                                mapOf("catalogId" to catalogId, "catalog" to catalog),
                            ) { HoglakeException.NotFound("catalog '$catalog'") }

                            execute(
                                monotonicSnapshotInsertSql(d.clockNowSql()),
                                mapOf(
                                    "catalogId" to catalogId,
                                    "author" to (author ?: TypedNull.VARCHAR),
                                    "message" to (message ?: TypedNull.VARCHAR),
                                ),
                            )

                            if (existing != null) {
                                execute(
                                    """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                SELECT catalog_id, last_snapshot_id, :kind, :viewId
                                  FROM hog_catalog
                                 WHERE catalog_id = :catalogId
                                """,
                                    mapOf(
                                        "catalogId" to catalogId,
                                        "kind" to ChangeKind.VIEW_DROPPED.wire,
                                        "viewId" to existing.viewId,
                                    ),
                                )
                                affectOne(
                                    """
                                UPDATE hog_view
                                   SET end_snapshot = (
                                       SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :catalogId
                                   )
                                 WHERE catalog_id = :catalogId
                                   AND view_id = :viewId
                                   AND end_snapshot IS NULL
                                """,
                                    mapOf("catalogId" to catalogId, "viewId" to existing.viewId),
                                ) {
                                    HoglakeException.CommitConflict(
                                        "view '$namespace.$name' changed concurrently during replace",
                                    )
                                }
                            }

                            execute(
                                """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            SELECT catalog_id, last_snapshot_id, :kind, next_view_id - 1
                              FROM hog_catalog
                             WHERE catalog_id = :catalogId
                            """,
                                mapOf("catalogId" to catalogId, "kind" to ChangeKind.VIEW_CREATED.wire),
                            )

                            execute(
                                """
                            INSERT INTO hog_view
                                (catalog_id, view_id, view_uuid, namespace_id, name, dialect, sql, begin_snapshot)
                            SELECT catalog_id, next_view_id - 1, :viewUuid, :nsId, :name, :dialect, :sql,
                                   last_snapshot_id
                              FROM hog_catalog
                             WHERE catalog_id = :catalogId
                            """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "viewUuid" to d.bindUuid(newUuid),
                                    "nsId" to ns.namespaceId,
                                    "name" to name,
                                    "dialect" to dialect,
                                    "sql" to sql,
                                ),
                            )

                            allocIdx =
                                query(
                                    """
                                SELECT last_snapshot_id, next_view_id - 1 AS view_id
                                  FROM hog_catalog
                                 WHERE catalog_id = :catalogId
                                """,
                                    mapOf("catalogId" to catalogId),
                                )
                        }
                    } catch (e: UnableToExecuteStatementException) {
                        if (Pg.isUniqueViolation(e)) {
                            throw HoglakeException.AlreadyExists("view '$name' already exists")
                        }
                        throw e
                    }

                val allocRow = results[allocIdx].singleRow()
                ViewInfo(
                    viewId = allocRow.long("view_id"),
                    viewUuid = newUuid,
                    namespace = ns.name,
                    name = name,
                    dialect = dialect,
                    sql = sql,
                ).withCreatedSnapshotId(allocRow.long("last_snapshot_id"))
            }
        }

    override fun get(
        catalog: String,
        namespace: String,
        name: String,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewInfo {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        val ns = resolveLiveNamespace(catalog, catalogId, namespace)
        namespaceFence?.checkRead(ns) {
            HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
        }
        val sqlCol =
            if (maxResponseBytes != null) {
                "CASE WHEN ${d.byteLength("name")} + ${d.byteLength("dialect")} + ${d.byteLength("sql")} > :budget " +
                    "THEN NULL ELSE sql END AS sql"
            } else {
                "sql"
            }
        val params =
            buildMap<String, Any?> {
                put("catalogId", catalogId)
                put("namespaceId", ns.namespaceId)
                put("name", name)
                if (maxResponseBytes != null) {
                    val budget =
                        (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                            .coerceAtLeast(1L)
                    put("budget", budget)
                }
            }
        val rows =
            db.readBatch(catalog) {
                if (namespaceFence != null) {
                    query(
                        """
                        SELECT namespace_id, name, contained_field, contained_value, contained_org
                          FROM hog_namespace
                         WHERE catalog_id = :catalogId
                           AND namespace_id = :nsId
                           AND dropped = ${d.boolLit(false)}
                        """,
                        mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                    )
                }
                query(findLiveViewSql(d, sqlCol), params)
            }
        val viewRows =
            if (namespaceFence != null) {
                val rechecked =
                    rows[0].firstRow()?.let(MetadataDbFences::mapNamespace)
                        ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                namespaceFence.checkRead(rechecked) {
                    HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                }
                rows[1].rows
            } else {
                rows[0].rows
            }
        val matched =
            NameResolution.resolve("view", name, viewRows, NameResolution.inNamespace(ns.name)) {
                it.string("name")
            } ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
        val sqlText =
            matched.stringOrNull("sql")
                ?: throw HoglakeException.BackendResultTooLarge(
                    "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                )
        return ViewInfo(
            viewId = matched.long("view_id"),
            viewUuid = matched.uuid("view_uuid"),
            namespace = ns.name,
            name = matched.string("name"),
            dialect = matched.string("dialect"),
            sql = sqlText,
        )
    }

    override fun list(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): List<ViewInfo> {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        val ns = resolveLiveNamespace(catalog, catalogId, namespace)
        namespaceFence?.checkRead(ns) {
            HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        }
        val results =
            db.readBatch(catalog) {
                if (namespaceFence != null) {
                    query(
                        """
                        SELECT namespace_id, name, contained_field, contained_value, contained_org
                          FROM hog_namespace
                         WHERE catalog_id = :catalogId
                           AND namespace_id = :nsId
                           AND dropped = ${d.boolLit(false)}
                        """,
                        mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                    )
                }
                query(
                    """
                    SELECT view_id, view_uuid, name, dialect, sql
                      FROM hog_view
                     WHERE catalog_id = :catalogId
                       AND namespace_id = :nsId
                       AND end_snapshot IS NULL
                     ORDER BY name ASC
                    """,
                    mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                )
            }
        val viewRows =
            if (namespaceFence != null) {
                val rechecked =
                    results[0].firstRow()?.let(MetadataDbFences::mapNamespace)
                        ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                namespaceFence.checkRead(rechecked) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
                results[1].rows
            } else {
                results[0].rows
            }
        return viewRows.map { mapView(ns.name, it) }
    }

    override fun listPage(
        catalog: String,
        namespace: String,
        after: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewPage {
        val catalogId = db.resolveCatalogId(catalog)
        val d = db.dialect
        val ns = resolveLiveNamespace(catalog, catalogId, namespace)
        namespaceFence?.checkRead(ns) {
            HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        }
        val bounded = limit.coerceIn(1, 1000)
        val afterClause = if (after != null) "AND name > :after" else ""
        if (maxResponseBytes != null) {
            val budget = maxResponseBytes.toLong()
            val nameBytes = d.byteLength("name")
            val dialectBytes = d.byteLength("dialect")
            val sqlBytes = d.byteLength("sql")
            val params =
                buildMap<String, Any?> {
                    put("catalogId", catalogId)
                    put("nsId", ns.namespaceId)
                    if (after != null) put("after", after)
                    put("limit", bounded + 1)
                    put("overhead", ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                    put("budget", budget)
                }
            // Size and load SQL in ONE consistent read snapshot so a concurrent
            // replacement or drop cannot slip between sizing and fetch, while
            // still nulling out SQL for rows past the budget.
            val batchResults =
                db.readBatch(catalog) {
                    if (namespaceFence != null) {
                        query(
                            """
                            SELECT namespace_id, name, contained_field, contained_value, contained_org
                              FROM hog_namespace
                             WHERE catalog_id = :catalogId
                               AND namespace_id = :nsId
                               AND dropped = ${d.boolLit(false)}
                            """,
                            mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                        )
                    }
                    query(
                        """
                        SELECT v.view_id, v.view_uuid, v.name,
                               CASE WHEN sized.cum_bytes <= :budget THEN v.dialect ELSE NULL END AS dialect,
                               CASE WHEN sized.cum_bytes <= :budget THEN v.sql ELSE NULL END AS sql,
                               sized.est_bytes, sized.cum_bytes
                          FROM (
                              SELECT view_id, name, est_bytes,
                                     SUM(est_bytes + :overhead) OVER (
                                         ORDER BY name ASC
                                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                                     ) AS cum_bytes
                                FROM (
                                    SELECT view_id, name,
                                           $nameBytes + $dialectBytes + $sqlBytes AS est_bytes
                                      FROM hog_view
                                     WHERE catalog_id = :catalogId
                                       AND namespace_id = :nsId
                                       AND end_snapshot IS NULL
                                       $afterClause
                                     ORDER BY name ASC
                                     LIMIT :limit
                                ) page_rows
                          ) sized
                          JOIN hog_view v
                            ON v.catalog_id = :catalogId AND v.view_id = sized.view_id
                         ORDER BY sized.name ASC
                        """,
                        params,
                    )
                }
            val rows =
                if (namespaceFence != null) {
                    val rechecked =
                        batchResults[0].firstRow()?.let(MetadataDbFences::mapNamespace)
                            ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                    namespaceFence.checkRead(rechecked) {
                        HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                    }
                    batchResults[1].rows
                } else {
                    batchResults[0].rows
                }
            if (rows.isEmpty()) return ViewPage(emptyList(), false, null)
            val chosen = mutableListOf<ViewInfo>()
            for (row in rows.take(bounded)) {
                val cum = row.long("cum_bytes")
                if (chosen.isNotEmpty() && cum > budget) break
                if (cum > budget) {
                    val hasMore = rows.size > 1
                    return ViewPage(emptyList(), hasMore, if (hasMore) row.string("name") else null)
                }
                chosen += mapView(ns.name, row)
            }
            val hasMore = rows.size > chosen.size
            return ViewPage(chosen, hasMore, if (hasMore) chosen.lastOrNull()?.name else null)
        }

        val pageParams =
            buildMap<String, Any?> {
                put("catalogId", catalogId)
                put("nsId", ns.namespaceId)
                if (after != null) put("after", after)
                put("limit", bounded + 1)
            }
        val pageResults =
            db.readBatch(catalog) {
                if (namespaceFence != null) {
                    query(
                        """
                        SELECT namespace_id, name, contained_field, contained_value, contained_org
                          FROM hog_namespace
                         WHERE catalog_id = :catalogId
                           AND namespace_id = :nsId
                           AND dropped = ${d.boolLit(false)}
                        """,
                        mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                    )
                }
                query(
                    """
                    SELECT view_id, view_uuid, name, dialect, sql
                      FROM hog_view
                     WHERE catalog_id = :catalogId
                       AND namespace_id = :nsId
                       AND end_snapshot IS NULL
                       $afterClause
                     ORDER BY name ASC
                     LIMIT :limit
                    """,
                    pageParams,
                )
            }
        val viewRows =
            if (namespaceFence != null) {
                val rechecked =
                    pageResults[0].firstRow()?.let(MetadataDbFences::mapNamespace)
                        ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                namespaceFence.checkRead(rechecked) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
                pageResults[1].rows
            } else {
                pageResults[0].rows
            }
        val views = viewRows.map { mapView(ns.name, it) }
        val page = views.take(bounded)
        val hasMore = views.size > bounded
        return ViewPage(page, hasMore, if (hasMore) page.lastOrNull()?.name else null)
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
        ViewProtocol.auditedDrop(catalog, namespace, name, author, message) {
            requireOperationMetadata(author, message)
            db.inLockedWrite(
                catalog,
                commitLock = CommitLockPath.DROP,
                commitLockTimeoutMs = commitLockTimeoutMs,
            ) {
                val catalogId = db.resolveCatalogId(catalog)
                val d = db.dialect
                val ns = resolveLiveNamespace(catalog, catalogId, namespace)
                namespaceFence?.check(ns)
                val candidates =
                    db.query(
                        catalog,
                        """
                        SELECT view_id, view_uuid, name, dialect
                          FROM hog_view
                         WHERE catalog_id = :catalogId
                           AND namespace_id = :nsId
                           AND ${d.foldedEquals("name", "name")}
                           AND end_snapshot IS NULL
                         ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
                        """,
                        mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId, "name" to name),
                    ).rows.map(::mapViewHeader)
                val view =
                    NameResolution.resolve("view", name, candidates, NameResolution.inNamespace(ns.name)) { it.name }
                        ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                ViewProtocol.checkDropExpectedUuid(namespace, name, view.viewUuid, expectedViewUuid)

                var allocIdx = -1
                val results =
                    db.writeBatch(
                        catalog,
                        "view-drop",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DROP,
                    ) {
                        expectOne(
                            "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                            mapOf("catalogId" to catalogId, "catalog" to catalog),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }
                        if (namespaceFence != null) {
                            MetadataDbFences.addNamespaceFence(this, d, catalogId, namespaceFence)
                        }
                        if (expectedViewUuid != null) {
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_view
                                 WHERE catalog_id = :catalogId
                                   AND view_id = :viewId
                                   AND end_snapshot IS NULL
                                   AND view_uuid = :expectedUuid
                                """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "viewId" to view.viewId,
                                    "expectedUuid" to d.bindUuid(expectedViewUuid),
                                ),
                            ) { HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch") }
                        }
                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1
                             WHERE catalog_id = :catalogId AND name = :catalog
                            """,
                            mapOf("catalogId" to catalogId, "catalog" to catalog),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }
                        execute(
                            monotonicSnapshotInsertSql(d.clockNowSql()),
                            mapOf(
                                "catalogId" to catalogId,
                                "author" to (author ?: TypedNull.VARCHAR),
                                "message" to (message ?: TypedNull.VARCHAR),
                            ),
                        )
                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            SELECT catalog_id, last_snapshot_id, :kind, :viewId
                              FROM hog_catalog
                             WHERE catalog_id = :catalogId
                            """,
                            mapOf(
                                "catalogId" to catalogId,
                                "kind" to ChangeKind.VIEW_DROPPED.wire,
                                "viewId" to view.viewId,
                            ),
                        )
                        affectOne(
                            """
                            UPDATE hog_view
                               SET end_snapshot = (
                                   SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :catalogId
                               )
                             WHERE catalog_id = :catalogId
                               AND view_id = :viewId
                               AND end_snapshot IS NULL
                            """,
                            mapOf("catalogId" to catalogId, "viewId" to view.viewId),
                        ) { HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'") }
                        allocIdx =
                            query(
                                """
                                SELECT last_snapshot_id, schema_version
                                  FROM hog_catalog
                                 WHERE catalog_id = :catalogId
                                """,
                                mapOf("catalogId" to catalogId),
                            )
                    }
                val row = results[allocIdx].singleRow()
                CommitResult(
                    snapshotId = row.long("last_snapshot_id"),
                    schemaVersion = row.long("schema_version"),
                ).withDroppedObjectUuid(view.viewUuid)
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
        ViewProtocol.auditedRename(catalog, namespace, name, newName, author, message) {
            Identifiers.validate("view", newName)
            db.inLockedWrite(
                catalog,
                commitLock = CommitLockPath.DDL,
                commitLockTimeoutMs = commitLockTimeoutMs,
            ) {
                val catalogId = db.resolveCatalogId(catalog)
                val d = db.dialect
                val ns = resolveLiveNamespace(catalog, catalogId, namespace)
                namespaceFence?.check(ns)

                val sqlCol =
                    if (maxResponseBytes != null) {
                        val nameBytes = d.byteLength(":newName")
                        val dialectBytes = d.byteLength("dialect")
                        val sqlBytes = d.byteLength("sql")
                        "CASE WHEN $nameBytes + $dialectBytes + $sqlBytes > :budget THEN NULL ELSE sql END AS sql"
                    } else {
                        "sql"
                    }
                val findParams =
                    buildMap<String, Any?> {
                        put("catalogId", catalogId)
                        put("nsId", ns.namespaceId)
                        put("name", name)
                        if (maxResponseBytes != null) {
                            put("newName", newName)
                            put(
                                "budget",
                                (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                                    .coerceAtLeast(1L),
                            )
                        }
                    }
                val findResults =
                    db.readBatch(catalog) {
                        if (namespaceFence != null) {
                            query(
                                """
                                SELECT namespace_id, name, contained_field, contained_value, contained_org
                                  FROM hog_namespace
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND dropped = ${d.boolLit(false)}
                                """,
                                mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                            )
                        }
                        query(
                            """
                            SELECT view_id, view_uuid, name, dialect, $sqlCol
                              FROM hog_view
                             WHERE catalog_id = :catalogId
                               AND namespace_id = :nsId
                               AND ${d.foldedEquals("name", "name")}
                               AND end_snapshot IS NULL
                             ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
                            """,
                            findParams,
                        )
                    }
                val viewRows =
                    if (namespaceFence != null) {
                        val rechecked =
                            findResults[0].firstRow()?.let(MetadataDbFences::mapNamespace)
                                ?: throw HoglakeException.Forbidden("access denied")
                        namespaceFence.check(rechecked)
                        findResults[1].rows
                    } else {
                        findResults[0].rows
                    }
                val matched =
                    NameResolution.resolve("view", name, viewRows, NameResolution.inNamespace(ns.name)) {
                        it.string("name")
                    } ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                val sqlText =
                    matched.stringOrNull("sql")
                        ?: throw HoglakeException.BackendResultTooLarge(
                            "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                        )
                val view =
                    ViewInfo(
                        viewId = matched.long("view_id"),
                        viewUuid = matched.uuid("view_uuid"),
                        namespace = ns.name,
                        name = matched.string("name"),
                        dialect = matched.string("dialect"),
                        sql = sqlText,
                    )
                if (maxResponseBytes != null) {
                    ViewResponseBudget.checkRenamed(maxResponseBytes, view, newName)
                }
                if (view.name == newName) {
                    return@inLockedWrite view
                }

                val (targetViews, targetTables) = loadRelationCandidates(catalog, catalogId, ns.namespaceId, newName)
                checkViewNameFree(
                    catalog = catalog,
                    ns = ns,
                    name = newName,
                    viewCandidates = targetViews,
                    tableCandidates = targetTables,
                    selfViewId = view.viewId,
                )

                val newUuid = UUID.randomUUID()
                var allocIdx = -1
                val results =
                    try {
                        db.writeBatch(
                            catalog,
                            "view-rename",
                            replay = WriteReplay.DDL,
                            commitLock = CommitLockPath.DDL,
                        ) {
                            expectOne(
                                "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                                mapOf("catalogId" to catalogId, "catalog" to catalog),
                            ) { HoglakeException.NotFound("catalog '$catalog'") }
                            if (namespaceFence != null) {
                                MetadataDbFences.addNamespaceFence(this, d, catalogId, namespaceFence)
                            } else {
                                expectOne(
                                    """
                                SELECT COUNT(*) FROM hog_namespace
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND dropped = ${d.boolLit(false)}
                                """,
                                    mapOf("catalogId" to catalogId, "nsId" to ns.namespaceId),
                                ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
                            }
                            expectZero(
                                """
                            SELECT COUNT(*) FROM hog_view
                             WHERE catalog_id = :catalogId
                               AND namespace_id = :nsId
                               AND name = :newName
                               AND end_snapshot IS NULL
                               AND view_id <> :selfViewId
                            """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "nsId" to ns.namespaceId,
                                    "newName" to newName,
                                    "selfViewId" to view.viewId,
                                ),
                            ) { CollidingNames.viewExists(newName, ns.name) }
                            if (collidingNames.refuse) {
                                expectZero(
                                    """
                                SELECT COUNT(*) FROM hog_view
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND ${d.foldedEquals("name", "newName")}
                                   AND end_snapshot IS NULL
                                   AND view_id <> :selfViewId
                                """,
                                    mapOf(
                                        "catalogId" to catalogId,
                                        "nsId" to ns.namespaceId,
                                        "newName" to newName,
                                        "selfViewId" to view.viewId,
                                    ),
                                ) { CollidingNames.viewExists(newName, ns.name) }
                                expectZero(
                                    """
                                SELECT COUNT(*) FROM hog_table_version
                                 WHERE catalog_id = :catalogId
                                   AND namespace_id = :nsId
                                   AND ${d.foldedEquals("name", "newName")}
                                   AND end_snapshot IS NULL
                                """,
                                    mapOf(
                                        "catalogId" to catalogId,
                                        "nsId" to ns.namespaceId,
                                        "newName" to newName,
                                    ),
                                ) { CollidingNames.tableExists(newName, ns.name) }
                            }
                            affectOne(
                                """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1,
                                   next_view_id = next_view_id + 1
                             WHERE catalog_id = :catalogId AND name = :catalog
                            """,
                                mapOf("catalogId" to catalogId, "catalog" to catalog),
                            ) { HoglakeException.NotFound("catalog '$catalog'") }
                            execute(
                                monotonicSnapshotInsertSql(d.clockNowSql()),
                                mapOf(
                                    "catalogId" to catalogId,
                                    "author" to (author ?: TypedNull.VARCHAR),
                                    "message" to (message ?: TypedNull.VARCHAR),
                                ),
                            )
                            execute(
                                """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            SELECT catalog_id, last_snapshot_id, :kind, :viewId
                              FROM hog_catalog
                             WHERE catalog_id = :catalogId
                            """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "kind" to ChangeKind.VIEW_DROPPED.wire,
                                    "viewId" to view.viewId,
                                ),
                            )
                            affectOne(
                                """
                            UPDATE hog_view
                               SET end_snapshot = (
                                   SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :catalogId
                               )
                             WHERE catalog_id = :catalogId
                               AND view_id = :viewId
                               AND end_snapshot IS NULL
                            """,
                                mapOf("catalogId" to catalogId, "viewId" to view.viewId),
                            ) { HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'") }
                            execute(
                                """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            SELECT catalog_id, last_snapshot_id, :kind, next_view_id - 1
                              FROM hog_catalog
                             WHERE catalog_id = :catalogId
                            """,
                                mapOf("catalogId" to catalogId, "kind" to ChangeKind.VIEW_CREATED.wire),
                            )
                            execute(
                                """
                            INSERT INTO hog_view
                                (catalog_id, view_id, view_uuid, namespace_id, name, dialect, sql, begin_snapshot)
                            SELECT catalog_id, next_view_id - 1, :viewUuid, :nsId,
                                   :newName, :dialect, :sql, last_snapshot_id
                              FROM hog_catalog
                             WHERE catalog_id = :catalogId
                            """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "viewUuid" to d.bindUuid(newUuid),
                                    "nsId" to ns.namespaceId,
                                    "newName" to newName,
                                    "dialect" to view.dialect,
                                    "sql" to view.sql,
                                ),
                            )
                            allocIdx =
                                query(
                                    "SELECT next_view_id - 1 AS view_id FROM hog_catalog WHERE catalog_id = :catalogId",
                                    mapOf("catalogId" to catalogId),
                                )
                        }
                    } catch (e: UnableToExecuteStatementException) {
                        if (Pg.isUniqueViolation(e)) {
                            throw HoglakeException.AlreadyExists("view '$newName' already exists")
                        }
                        throw e
                    }
                ViewInfo(
                    viewId = results[allocIdx].singleRow().long("view_id"),
                    viewUuid = newUuid,
                    namespace = ns.name,
                    name = newName,
                    dialect = view.dialect,
                    sql = view.sql,
                )
            }
        }

    private fun resolveLiveNamespace(
        catalog: String,
        catalogId: Long,
        namespace: String,
    ): NamespaceInfo {
        val d = db.dialect
        val results =
            db.readBatch(catalog) {
                query(
                    "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                )
                query(
                    """
                    SELECT namespace_id, name, contained_field, contained_value, contained_org
                      FROM hog_namespace
                     WHERE catalog_id = :catalogId
                       AND ${d.foldedEquals("name", "ns")}
                       AND dropped = ${d.boolLit(false)}
                     ${d.exactFirstOrderBy("name", "ns", NameResolution.CANDIDATE_LIMIT)}
                    """,
                    mapOf("catalogId" to catalogId, "ns" to namespace),
                )
            }
        if (results[0].firstRow() == null) {
            throw HoglakeException.NotFound("catalog '$catalog'")
        }
        val candidates = results[1].rows.map(MetadataDbFences::mapNamespace)
        return NameResolution.resolve("namespace", namespace, candidates) { it.name }
            ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
    }

    private fun loadRelationCandidates(
        catalog: String,
        catalogId: Long,
        namespaceId: Long,
        name: String,
    ): Pair<List<ViewHeader>, List<Pair<Long, String>>> {
        val d = db.dialect
        val results =
            db.readBatch(catalog) {
                query(
                    """
                    SELECT view_id, view_uuid, name, dialect
                      FROM hog_view
                     WHERE catalog_id = :catalogId
                       AND namespace_id = :nsId
                       AND ${d.foldedEquals("name", "name")}
                       AND end_snapshot IS NULL
                     ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
                    """,
                    mapOf("catalogId" to catalogId, "nsId" to namespaceId, "name" to name),
                )
                query(
                    """
                    SELECT table_id, name
                      FROM hog_table_version
                     WHERE catalog_id = :catalogId
                       AND namespace_id = :nsId
                       AND ${d.foldedEquals("name", "name")}
                       AND end_snapshot IS NULL
                     ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
                    """,
                    mapOf("catalogId" to catalogId, "nsId" to namespaceId, "name" to name),
                )
            }
        val views = results[0].rows.map(::mapViewHeader)
        val tables = results[1].rows.map { it.long("table_id") to it.string("name") }
        return views to tables
    }

    private fun checkViewNameFree(
        catalog: String,
        ns: NamespaceInfo,
        name: String,
        viewCandidates: List<ViewHeader>,
        tableCandidates: List<Pair<Long, String>>,
        selfViewId: Long?,
    ) {
        val site = collidingNames.at(catalog, ns.namespaceId)
        val views = viewCandidates.filter { it.viewId != selfViewId }
        views.firstOrNull { it.name == name }?.let { throw CollidingNames.viewExists(it.name, ns.name) }
        views.firstOrNull()?.let { v ->
            site.found(CollidingNames.Kind.VIEW) { CollidingNames.viewExists(v.name, ns.name) }
        }
        tableCandidates.firstOrNull()?.let { (_, tableName) ->
            site.found(CollidingNames.Kind.TABLE_VIEW) { CollidingNames.tableExists(tableName, ns.name) }
        }
    }

    private fun mapView(
        namespace: String,
        row: MetadataRow,
    ): ViewInfo =
        ViewInfo(
            viewId = row.long("view_id"),
            viewUuid = row.uuid("view_uuid"),
            namespace = namespace,
            name = row.string("name"),
            dialect = row.string("dialect"),
            sql = row.string("sql"),
        )

    private fun mapViewHeader(row: MetadataRow): ViewHeader =
        ViewHeader(
            viewId = row.long("view_id"),
            viewUuid = row.uuid("view_uuid"),
            name = row.string("name"),
            dialect = row.string("dialect"),
        )

    private fun monotonicSnapshotInsertSql(clockSql: String): String =
        """
        INSERT INTO hog_snapshot
            (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
        VALUES (
            :catalogId,
            (SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :catalogId),
            CASE
                WHEN (SELECT snapshot_time FROM hog_snapshot
                       WHERE catalog_id = :catalogId
                         AND snapshot_id = (
                             SELECT last_snapshot_id - 1 FROM hog_catalog
                              WHERE catalog_id = :catalogId
                         )) > $clockSql
                THEN (SELECT snapshot_time FROM hog_snapshot
                       WHERE catalog_id = :catalogId
                         AND snapshot_id = (
                             SELECT last_snapshot_id - 1 FROM hog_catalog
                              WHERE catalog_id = :catalogId
                         ))
                ELSE $clockSql
            END,
            (SELECT schema_version FROM hog_catalog WHERE catalog_id = :catalogId),
            :author,
            :message
        )
        """

    private data class ViewHeader(
        val viewId: Long,
        val viewUuid: UUID,
        val name: String,
        val dialect: String,
    )

    internal companion object {
        /**
         * Live view lookup by folded name, `internal` so
         * `V38FoldedNameIndexMigrationIntegrationTest` EXPLAINs the exact SQL
         * production runs. Binds `:catalogId`, `:namespaceId`, `:name`.
         */
        internal val PG_FIND_LIVE_SQL: String = findLiveViewSql(PostgresSqlDialect)

        private fun findLiveViewSql(
            d: SqlDialect,
            sqlCol: String = "sql",
        ): String =
            """
            SELECT view_id, view_uuid, name, dialect, $sqlCol
              FROM hog_view
             WHERE catalog_id = :catalogId
               AND namespace_id = :namespaceId
               AND ${d.foldedEquals("name", "name")}
               AND end_snapshot IS NULL
             ${d.exactFirstOrderBy("name", "name", NameResolution.CANDIDATE_LIMIT)}
            """
    }
}
