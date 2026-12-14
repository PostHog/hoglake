package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.service.ViewPage
import com.posthog.hoglake.service.ViewResponseBudget
import com.posthog.hoglake.service.requireOperationMetadata
import com.posthog.hoglake.store.NamespaceFence
import java.util.UUID

/**
 * [ViewBackend] on hoglite: [com.posthog.hoglake.service.ViewService]'s
 * semantics over the tenant's `views` table. Views are pure catalog
 * metadata: a create/drop is a DDL snapshot, a change row, and a
 * version row, exactly like the Postgres path (ViewRepo), so each
 * operation is one guarded hoglite transaction.
 */
internal class HogliteViews(
    private val store: HogliteCatalogStore,
) : ViewBackend {
    /** Characters of SQL [list] holds across its pages; a test hook, so a test can pass it. */
    internal var listSqlChars: Long = VIEW_LIST_SQL_CHARS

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
            store.catalogOperation(catalog) {
                Identifiers.validate("view", name)
                if (sql.isBlank()) throw HoglakeException.Validation("view sql must not be blank")
                if (dialect.isBlank()) throw HoglakeException.Validation("view dialect must not be blank")
                if (expectedViewUuid != null && !replace) {
                    throw HoglakeException.Validation("expected_view_uuid requires replace=true")
                }
                if (expectedDialect != null) {
                    if (!replace) throw HoglakeException.Validation("expected_dialect requires replace=true")
                    if (expectedDialect.isBlank()) {
                        throw HoglakeException.Validation("expected_dialect must not be blank")
                    }
                }
                val (ns, existing) =
                    if (replace && namespaceFence != null) {
                        val (liveNs, rows) =
                            fencedViewQuery(
                                catalog = catalog,
                                namespace = namespace,
                                namespaceFence = namespaceFence,
                                viewStmt =
                                    HogliteStatement(
                                        "SELECT id, view_uuid, dialect, name FROM views " +
                                            "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                            "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                            "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                                        listOf(namespace, namespaceFence.expectedNamespaceId, name, name),
                                    ),
                                onMissingCatalog = { HoglakeException.NotFound("catalog '$catalog'") },
                                onFenceMismatch = { live ->
                                    if (live != null) namespaceFence.check(live)
                                    HoglakeException.Forbidden("access denied")
                                },
                            )
                        val row =
                            NameResolution.resolve("view", name, rows, NameResolution.inNamespace(liveNs.name)) {
                                it[3].asString()
                            }
                        val meta =
                            row?.let {
                                ViewMetadata(
                                    viewId = it[0].asLong(),
                                    viewUuid = UUID.fromString(it[1].asString()),
                                    name = it[3].asString(),
                                    dialect = it[2].asString(),
                                )
                            }
                        liveNs to meta
                    } else {
                        val liveNs = store.liveNamespace(catalog, namespace)
                        namespaceFence?.check(liveNs)
                        liveNs to (if (replace) viewMetadataRow(catalog, liveNs, name) else null)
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

                val tx = HogliteTx()
                if (namespaceFence != null) {
                    store.addNamespaceFence(tx, namespaceFence)
                } else {
                    // The namespace read above is a preflight: a dropNamespace that
                    // passed its no-live-views check and committed since would
                    // leave this insert pointing at a dropped id, acknowledged but
                    // unreachable by get/list/drop (even after a recreate, which
                    // mints a new id). Re-assert liveness of THAT id in-tx, as
                    // createTable does.
                    tx.expectOne(
                        "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
                        ns.namespaceId,
                    ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
                }
                if (!replace) {
                    tx.expectZero(
                        "SELECT COUNT(*) FROM views WHERE namespace_id = ? " +
                            "AND name = ? AND dropped_snapshot IS NULL",
                        ns.namespaceId,
                        name,
                    ) { CollidingNames.viewExists(name, ns.name) }
                } else {
                    if (expectedViewUuid != null) {
                        val targetId = existing!!.viewId
                        tx.expectOne(
                            "SELECT COUNT(*) FROM views WHERE id = ? " +
                                "AND dropped_snapshot IS NULL AND view_uuid = ?",
                            targetId,
                            expectedViewUuid.toString(),
                        ) { HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch") }
                    }
                    if (expectedDialect != null) {
                        if (existing != null) {
                            tx.expectZero(
                                "SELECT COUNT(*) FROM views WHERE id = ? " +
                                    "AND dropped_snapshot IS NULL AND lower(dialect) != lower(?)",
                                existing.viewId,
                                expectedDialect,
                            ) { HoglakeException.CommitConflict("view '$namespace.$name' dialect mismatch") }
                        } else {
                            tx.expectZero(
                                "SELECT COUNT(*) FROM views WHERE namespace_id = ? " +
                                    "AND name = ? COLLATE NOCASE AND dropped_snapshot IS NULL " +
                                    "AND lower(dialect) != lower(?)",
                                ns.namespaceId,
                                name,
                                expectedDialect,
                            ) { HoglakeException.CommitConflict("view '$namespace.$name' dialect mismatch") }
                        }
                    }
                }
                val site = store.collidingNames.at(catalog, ns.namespaceId)
                val views =
                    store.stageCollision(
                        catalog,
                        tx,
                        site,
                        CollidingNames.Kind.VIEW,
                        HogliteNames.VIEW_FOLD_COLLISION,
                        listOf(ns.name, name, existing?.viewId ?: -1L),
                        name,
                    ) { CollidingNames.viewExists(it, ns.name) }
                val tables =
                    store.stageCollision(
                        catalog,
                        tx,
                        site,
                        CollidingNames.Kind.TABLE_VIEW,
                        HogliteNames.TABLE_FOLD_COLLISION,
                        listOf(ns.name, name, -1L),
                        name,
                    ) { CollidingNames.tableExists(it, ns.name) }
                tx.allocateDdlSnapshot()
                tx.insertSnapshotRow(author, message)
                if (replace) {
                    if (existing != null) {
                        tx.expectOne(
                            "SELECT COUNT(*) FROM views WHERE id = ? AND dropped_snapshot IS NULL",
                            existing.viewId,
                        ) { HoglakeException.CommitConflict("view '$namespace.$name' changed concurrently") }
                        tx.add(
                            "INSERT INTO changes(snapshot_id, kind, object_id) " +
                                "VALUES (${HogliteSchema.HEAD_SQL}, 'view_dropped', ?)",
                            existing.viewId,
                        )
                        tx.affectOne(
                            "UPDATE views SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} " +
                                "WHERE id = ? AND dropped_snapshot IS NULL",
                            existing.viewId,
                        ) { HoglakeException.CommitConflict("view '$namespace.$name' changed concurrently") }
                    } else {
                        tx.add(
                            "INSERT INTO changes(snapshot_id, kind, object_id) " +
                                "SELECT ${HogliteSchema.HEAD_SQL}, 'view_dropped', id FROM views " +
                                "WHERE namespace_id = ? AND name = ? AND dropped_snapshot IS NULL",
                            ns.namespaceId,
                            name,
                        )
                        tx.add(
                            "UPDATE views SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} " +
                                "WHERE namespace_id = ? AND name = ? AND dropped_snapshot IS NULL",
                            ns.namespaceId,
                            name,
                        )
                    }
                }
                tx.affectOne(
                    "UPDATE meta SET next_view_id = next_view_id + 1 WHERE id = 1",
                ) { HoglakeException.NotFound("catalog (meta row missing)") }
                // The readback answers the snapshot AND the view id this tx
                // allocated (the insert below binds the same subselect).
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'view_created', " +
                        "(SELECT next_view_id - 1 FROM meta WHERE id = 1))",
                )
                val viewUuid = UUID.randomUUID()
                tx.add(
                    "INSERT INTO views(id, namespace_id, namespace, name, view_uuid, " +
                        "dialect, sql_text, created_snapshot) " +
                        "VALUES ((SELECT next_view_id - 1 FROM meta WHERE id = 1), ?, ?, ?, ?, ?, ?, " +
                        "${HogliteSchema.HEAD_SQL})",
                    ns.namespaceId,
                    ns.name,
                    name,
                    viewUuid.toString(),
                    dialect,
                    sql,
                )
                val readback =
                    tx.add(
                        "SELECT (SELECT next_snapshot - 1 FROM meta WHERE id = 1), " +
                            "(SELECT next_view_id - 1 FROM meta WHERE id = 1)",
                    )
                val results =
                    store.runTx(
                        catalog,
                        HogliteCatalogStore.freshTxid("view-create"),
                        null,
                        tx,
                        replay = WriteReplay.DDL,
                    )
                views(results)
                tables(results)
                val readbackRow = results[readback].firstRow()!!
                val createdSnap = readbackRow[0].asLong()
                val viewId = readbackRow[1].asLong()
                return@catalogOperation ViewInfo(
                    viewId = viewId,
                    viewUuid = viewUuid,
                    namespace = ns.name,
                    name = name,
                    dialect = dialect,
                    sql = sql,
                ).withCreatedSnapshotId(createdSnap)
            }
        }

    override fun get(
        catalog: String,
        namespace: String,
        name: String,
        namespaceFence: NamespaceFence?,
        maxResponseBytes: Int?,
    ): ViewInfo =
        store.catalogOperation(catalog) {
            if (namespaceFence != null) {
                if (namespaceFence.expectedContainment?.org != null) {
                    throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
                }
                val viewStmt =
                    if (maxResponseBytes != null) {
                        val budget =
                            (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                                .coerceAtLeast(1L)
                        HogliteStatement(
                            "SELECT id, view_uuid, dialect, " +
                                "CASE WHEN length(CAST(name AS BLOB)) + length(CAST(dialect AS BLOB)) + " +
                                "length(CAST(sql_text AS BLOB)) > ? THEN NULL ELSE sql_text END, " +
                                "name FROM views " +
                                "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                            listOf(budget, namespace, namespaceFence.expectedNamespaceId, name, name),
                        )
                    } else {
                        HogliteStatement(
                            "SELECT id, view_uuid, dialect, sql_text, name FROM views " +
                                "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                            listOf(namespace, namespaceFence.expectedNamespaceId, name, name),
                        )
                    }
                val results =
                    store.readCatalog(
                        catalog,
                        listOf(
                            HogliteStatement(
                                "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ? AND dropping = 0",
                                listOf(catalog),
                            ),
                            HogliteStatement(
                                "SELECT id, name, contained_field, contained_value FROM namespaces " +
                                    "WHERE id = ? AND dropped_snapshot IS NULL",
                                listOf(namespaceFence.expectedNamespaceId),
                            ),
                            viewStmt,
                        ),
                    )
                if ((results[0].firstRow()?.get(0)?.asLong() ?: 0L) != 1L) {
                    throw HoglakeException.NotFound("view")
                }
                val nsRow = results[1].firstRow() ?: throw HoglakeException.NotFound("view")
                val liveNs = store.namespaceInfo(nsRow)
                if (liveNs.name != namespace || liveNs.containment != namespaceFence.expectedContainment) {
                    throw HoglakeException.NotFound("view")
                }
                val row =
                    NameResolution.resolve(
                        "view",
                        name,
                        results[2].rows,
                        NameResolution.inNamespace(liveNs.name),
                    ) { it[4].asString() }
                        ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                val sqlText =
                    row[3]?.asString()
                        ?: throw HoglakeException.BackendResultTooLarge(
                            "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                        )
                return@catalogOperation ViewInfo(
                    viewId = row[0].asLong(),
                    viewUuid = UUID.fromString(row[1].asString()),
                    namespace = liveNs.name,
                    name = row[4].asString(),
                    dialect = row[2].asString(),
                    sql = sqlText,
                )
            }
            // liveNamespace reads the meta row too: the catalog 404 first, as on the Postgres path.
            val ns = store.liveNamespace(catalog, namespace)
            return viewRow(catalog, ns, name)
                ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
        }

    override fun list(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): List<ViewInfo> =
        store.catalogOperation(catalog) {
            val missing = { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            val ns =
                if (namespaceFence != null) {
                    val nsRow = store.liveNamespace(catalog, namespace)
                    namespaceFence.checkRead(nsRow, missing)
                    nsRow
                } else {
                    store.liveNamespace(catalog, namespace)
                }
            // Keyset pages under hoglited's row and byte caps (#686), on
            // the name, which views_live keeps unique among live views:
            // each page seeks views_live, never scans every view. A page
            // whose SQL passes the byte cap is read again at half the
            // views. The listing reads the live views, not a snapshot, so
            // a view created or dropped between two pages shows in the
            // pages read after it.
            //
            // The SQL is charged as each page arrives, against
            // [listSqlChars]: past it the listing refuses before it reads
            // the next page, rather than hold a namespace's SQL at once.
            var held = 0L
            return store.narrowingPages(VIEW_PAGE_SIZE) { last, size ->
                val pageSql =
                    "SELECT id, view_uuid, name, dialect, sql_text FROM views INDEXED BY views_live " +
                        "WHERE namespace = ? AND namespace_id = ? AND dropped_snapshot IS NULL" +
                        (if (last == null) "" else " AND name > ?") +
                        " ORDER BY name LIMIT $size"
                val pageArgs =
                    buildList<Any?> {
                        add(ns.name)
                        add(ns.namespaceId)
                        if (last != null) add(last[2])
                    }
                val rows =
                    if (namespaceFence != null) {
                        val res =
                            store.readCatalog(
                                catalog,
                                listOf(
                                    store.readFencedNamespaceStmt(namespaceFence),
                                    HogliteStatement(pageSql, pageArgs),
                                ),
                            )
                        store.checkFencedNamespaceRow(res[0].firstRow(), ns.name, namespaceFence, missing)
                        res[1].rows
                    } else {
                        store.queryCatalog(catalog, pageSql, *pageArgs.toTypedArray()).rows
                    }
                held += rows.sumOf { it[4].asString().length.toLong() }
                if (held > listSqlChars) {
                    throw HoglakeException.Validation(
                        "the views of namespace '${ns.name}' have more than $listSqlChars characters of SQL " +
                            "between them: hoglite returns every view of a namespace in one response and " +
                            "refuses above that.",
                    )
                }
                rows
            }.map { row ->
                ViewInfo(
                    viewId = row[0].asLong(),
                    viewUuid = UUID.fromString(row[1].asString()),
                    namespace = ns.name,
                    name = row[2].asString(),
                    dialect = row[3].asString(),
                    sql = row[4].asString(),
                )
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
        store.catalogOperation(catalog) {
            var pageSize = limit.coerceIn(1, VIEW_PAGE_SIZE)
            if (namespaceFence != null) {
                if (namespaceFence.expectedContainment?.org != null) {
                    throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
                }
                val filterArgs =
                    buildList {
                        add(namespace)
                        add(namespaceFence.expectedNamespaceId)
                        if (after != null) add(after)
                    }
                val whereClause =
                    "WHERE namespace = ? AND namespace_id = ? AND dropped_snapshot IS NULL" +
                        (if (after == null) "" else " AND name > ?")
                while (true) {
                    try {
                        val pageStmt =
                            if (maxResponseBytes != null) {
                                val budget = maxResponseBytes.toLong()
                                HogliteStatement(
                                    "SELECT s.id, v.view_uuid, s.name, v.dialect, " +
                                        "CASE WHEN s.rn = 1 AND s.cum_bytes > ? THEN NULL ELSE v.sql_text END " +
                                        "FROM (" +
                                        "SELECT id, name, " +
                                        "ROW_NUMBER() OVER (ORDER BY name) AS rn, " +
                                        "SUM(row_bytes) OVER (" +
                                        "ORDER BY name ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" +
                                        ") AS cum_bytes " +
                                        "FROM (" +
                                        "SELECT id, name, " +
                                        "length(CAST(name AS BLOB)) + length(CAST(dialect AS BLOB)) + " +
                                        "length(CAST(sql_text AS BLOB)) + " +
                                        "${ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD} AS row_bytes " +
                                        "FROM views INDEXED BY views_live $whereClause ORDER BY name LIMIT $pageSize" +
                                        ")" +
                                        ") s " +
                                        "JOIN views v ON v.id = s.id " +
                                        "WHERE s.cum_bytes <= ? OR s.rn = 1 ORDER BY s.rn",
                                    buildList {
                                        add(budget)
                                        addAll(filterArgs)
                                        add(budget)
                                    },
                                )
                            } else {
                                HogliteStatement(
                                    "SELECT id, view_uuid, name, dialect, sql_text FROM views " +
                                        "INDEXED BY views_live $whereClause ORDER BY name LIMIT $pageSize",
                                    filterArgs,
                                )
                            }
                        val countStmt =
                            HogliteStatement(
                                "SELECT COUNT(*) FROM (SELECT 1 FROM views INDEXED BY views_live " +
                                    "$whereClause ORDER BY name LIMIT ${pageSize + 1})",
                                filterArgs,
                            )
                        val results =
                            store.readCatalog(
                                catalog,
                                listOf(
                                    HogliteStatement(
                                        "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ? AND dropping = 0",
                                        listOf(catalog),
                                    ),
                                    HogliteStatement(
                                        "SELECT id, name, contained_field, contained_value FROM namespaces " +
                                            "WHERE id = ? AND dropped_snapshot IS NULL",
                                        listOf(namespaceFence.expectedNamespaceId),
                                    ),
                                    pageStmt,
                                    countStmt,
                                ),
                            )
                        if ((results[0].firstRow()?.get(0)?.asLong() ?: 0L) != 1L) {
                            throw HoglakeException.NotFound("namespace")
                        }
                        val nsRow = results[1].firstRow() ?: throw HoglakeException.NotFound("namespace")
                        val liveNs = store.namespaceInfo(nsRow)
                        if (liveNs.name != namespace || liveNs.containment != namespaceFence.expectedContainment) {
                            throw HoglakeException.NotFound("namespace")
                        }
                        val rawRows = results[2].rows
                        val totalCount = results[3].firstRow()?.get(0)?.asLong() ?: 0L
                        if (rawRows.size == 1 && rawRows[0][4] == null) {
                            val skippedName = rawRows[0][2].asString()
                            val hasMore = totalCount > 1L
                            return ViewPage(emptyList(), hasMore, if (hasMore) skippedName else null)
                        }
                        val page =
                            rawRows.map { row ->
                                ViewInfo(
                                    viewId = row[0].asLong(),
                                    viewUuid = UUID.fromString(row[1].asString()),
                                    namespace = liveNs.name,
                                    name = row[2].asString(),
                                    dialect = row[3].asString(),
                                    sql = row[4].asString(),
                                )
                            }
                        val hasMore = totalCount > page.size.toLong()
                        return ViewPage(page, hasMore, if (hasMore) page.lastOrNull()?.name else null)
                    } catch (e: HoglakeException.BackendResultTooLarge) {
                        if (maxResponseBytes != null || pageSize <= 1) throw e
                        pageSize = maxOf(1, pageSize / 2)
                    }
                }
            }
            val ns = store.liveNamespace(catalog, namespace)
            while (true) {
                try {
                    val filterArgs =
                        buildList {
                            add(ns.name)
                            add(ns.namespaceId)
                            if (after != null) add(after)
                        }
                    val whereClause =
                        "WHERE namespace = ? AND namespace_id = ? AND dropped_snapshot IS NULL" +
                            (if (after == null) "" else " AND name > ?")
                    val results =
                        store.readCatalog(
                            catalog,
                            listOf(
                                HogliteStatement(
                                    "SELECT id, view_uuid, name, dialect, sql_text FROM views " +
                                        "INDEXED BY views_live $whereClause ORDER BY name LIMIT $pageSize",
                                    filterArgs,
                                ),
                                HogliteStatement(
                                    "SELECT EXISTS(SELECT 1 FROM views INDEXED BY views_live " +
                                        "$whereClause ORDER BY name LIMIT 1 OFFSET $pageSize)",
                                    filterArgs,
                                ),
                            ),
                        )
                    val page =
                        results[0].rows.map { row ->
                            ViewInfo(
                                viewId = row[0].asLong(),
                                viewUuid = UUID.fromString(row[1].asString()),
                                namespace = ns.name,
                                name = row[2].asString(),
                                dialect = row[3].asString(),
                                sql = row[4].asString(),
                            )
                        }
                    val hasMore = (results[1].firstRow()?.get(0)?.asLong() ?: 0L) != 0L
                    return ViewPage(page, hasMore, if (hasMore) page.lastOrNull()?.name else null)
                } catch (e: HoglakeException.BackendResultTooLarge) {
                    if (pageSize <= 1) throw e
                    pageSize = maxOf(1, pageSize / 2)
                }
            }
            error("unreachable")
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
            store.catalogOperation(catalog) {
                requireOperationMetadata(author, message)
                val (ns, view) =
                    if (namespaceFence != null) {
                        val (liveNs, rows) =
                            fencedViewQuery(
                                catalog = catalog,
                                namespace = namespace,
                                namespaceFence = namespaceFence,
                                viewStmt =
                                    HogliteStatement(
                                        "SELECT id, view_uuid, name FROM views " +
                                            "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                            "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                            "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                                        listOf(namespace, namespaceFence.expectedNamespaceId, name, name),
                                    ),
                                onMissingCatalog = { HoglakeException.NotFound("catalog '$catalog'") },
                                onFenceMismatch = { live ->
                                    if (live != null) namespaceFence.check(live)
                                    HoglakeException.Forbidden("access denied")
                                },
                            )
                        val row =
                            NameResolution.resolve("view", name, rows, NameResolution.inNamespace(liveNs.name)) {
                                it[2].asString()
                            }
                                ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                        liveNs to (row[0].asLong() to UUID.fromString(row[1].asString()))
                    } else {
                        val liveNs = store.liveNamespace(catalog, namespace)
                        val found =
                            viewIdentityRow(catalog, liveNs, name)
                                ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                        liveNs to found
                    }
                if (expectedViewUuid != null && view.second != expectedViewUuid) {
                    throw HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch")
                }

                val tx = HogliteTx()
                if (namespaceFence != null) store.addNamespaceFence(tx, namespaceFence)
                tx.allocateDdlSnapshot()
                tx.insertSnapshotRow(author, message)
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'view_dropped', ?)",
                    view.first,
                )
                if (expectedViewUuid != null) {
                    tx.affectOne(
                        "UPDATE views SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} " +
                            "WHERE id = ? AND dropped_snapshot IS NULL AND view_uuid = ?",
                        view.first,
                        expectedViewUuid.toString(),
                    ) { HoglakeException.CommitConflict("view '$namespace.$name' expected_view_uuid mismatch") }
                } else {
                    tx.affectOne(
                        "UPDATE views SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} " +
                            "WHERE id = ? AND dropped_snapshot IS NULL",
                        view.first,
                    ) { HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'") }
                }
                val readback = tx.add(HogliteSql.READBACK_DDL)
                val results =
                    store.runTx(
                        catalog,
                        HogliteCatalogStore.freshTxid("view-drop"),
                        null,
                        tx,
                        replay = WriteReplay.DDL,
                    )
                val row = results[readback].firstRow()!!
                return@catalogOperation CommitResult(snapshotId = row[0].asLong(), schemaVersion = row[1].asLong())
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
            store.catalogOperation(catalog) {
                Identifiers.validate("view", newName)
                val (ns, view) =
                    if (namespaceFence != null) {
                        val viewStmt =
                            if (maxResponseBytes != null) {
                                val budget =
                                    (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                                        .coerceAtLeast(1L)
                                HogliteStatement(
                                    "SELECT id, view_uuid, dialect, " +
                                        "CASE WHEN length(CAST(? AS BLOB)) + length(CAST(dialect AS BLOB)) + " +
                                        "length(CAST(sql_text AS BLOB)) > ? THEN NULL ELSE sql_text END, " +
                                        "name FROM views " +
                                        "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                        "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                        "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                                    listOf(
                                        newName,
                                        budget,
                                        namespace,
                                        namespaceFence.expectedNamespaceId,
                                        name,
                                        name,
                                    ),
                                )
                            } else {
                                HogliteStatement(
                                    "SELECT id, view_uuid, dialect, sql_text, name FROM views " +
                                        "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                        "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                        "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                                    listOf(namespace, namespaceFence.expectedNamespaceId, name, name),
                                )
                            }
                        val (liveNs, rows) =
                            fencedViewQuery(
                                catalog = catalog,
                                namespace = namespace,
                                namespaceFence = namespaceFence,
                                viewStmt = viewStmt,
                                onMissingCatalog = { HoglakeException.NotFound("catalog '$catalog'") },
                                onFenceMismatch = { live ->
                                    if (live != null) namespaceFence.check(live)
                                    HoglakeException.Forbidden("access denied")
                                },
                            )
                        val row =
                            NameResolution.resolve(
                                "view",
                                name,
                                rows,
                                NameResolution.inNamespace(liveNs.name),
                            ) { it[4].asString() }
                                ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                        val sqlText =
                            row[3]?.asString()
                                ?: throw HoglakeException.BackendResultTooLarge(
                                    "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                                )
                        liveNs to
                            ViewInfo(
                                viewId = row[0].asLong(),
                                viewUuid = UUID.fromString(row[1].asString()),
                                namespace = liveNs.name,
                                name = row[4].asString(),
                                dialect = row[2].asString(),
                                sql = sqlText,
                            )
                    } else {
                        val liveNs = store.liveNamespace(catalog, namespace)
                        val found =
                            if (maxResponseBytes != null) {
                                val budget =
                                    (maxResponseBytes.toLong() - ViewResponseBudget.MIN_VIEW_JSON_OVERHEAD)
                                        .coerceAtLeast(1L)
                                val rows =
                                    store.queryCatalog(
                                        catalog,
                                        "SELECT id, view_uuid, dialect, " +
                                            "CASE WHEN length(CAST(? AS BLOB)) + length(CAST(dialect AS BLOB)) + " +
                                            "length(CAST(sql_text AS BLOB)) > ? THEN NULL ELSE sql_text END, " +
                                            "name FROM views " +
                                            "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                                            "AND dropped_snapshot IS NULL ORDER BY name = ? DESC, name " +
                                            "LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                                        newName,
                                        budget,
                                        liveNs.name,
                                        liveNs.namespaceId,
                                        name,
                                        name,
                                    ).rows
                                val row =
                                    NameResolution.resolve(
                                        "view",
                                        name,
                                        rows,
                                        NameResolution.inNamespace(liveNs.name),
                                    ) { it[4].asString() }
                                        ?: throw HoglakeException.NotFound(
                                            "view '$namespace.$name' in catalog '$catalog'",
                                        )
                                val sqlText =
                                    row[3]?.asString()
                                        ?: throw HoglakeException.BackendResultTooLarge(
                                            "view metadata exceeds the dedicated read budget ($maxResponseBytes bytes)",
                                        )
                                ViewInfo(
                                    viewId = row[0].asLong(),
                                    viewUuid = UUID.fromString(row[1].asString()),
                                    namespace = liveNs.name,
                                    name = row[4].asString(),
                                    dialect = row[2].asString(),
                                    sql = sqlText,
                                )
                            } else {
                                viewRow(catalog, liveNs, name)
                                    ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
                            }
                        liveNs to found
                    }
                if (maxResponseBytes != null) {
                    ViewResponseBudget.checkRenamed(maxResponseBytes, view, newName)
                }
                if (view.name == newName) {
                    return@catalogOperation view
                }
                val tx = HogliteTx()
                if (namespaceFence != null) store.addNamespaceFence(tx, namespaceFence)
                tx.expectOne(
                    "SELECT COUNT(*) FROM views WHERE id = ? AND dropped_snapshot IS NULL",
                    view.viewId,
                ) { HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'") }
                tx.expectZero(
                    "SELECT COUNT(*) FROM views WHERE namespace_id = ? AND name = ? AND dropped_snapshot IS NULL",
                    ns.namespaceId,
                    newName,
                ) { CollidingNames.viewExists(newName, ns.name) }
                val site = store.collidingNames.at(catalog, ns.namespaceId)
                val views =
                    store.stageCollision(
                        catalog,
                        tx,
                        site,
                        CollidingNames.Kind.VIEW,
                        HogliteNames.VIEW_FOLD_COLLISION,
                        listOf(ns.name, newName, view.viewId),
                        newName,
                    ) { CollidingNames.viewExists(it, ns.name) }
                val tables =
                    store.stageCollision(
                        catalog,
                        tx,
                        site,
                        CollidingNames.Kind.TABLE_VIEW,
                        HogliteNames.TABLE_FOLD_COLLISION,
                        listOf(ns.name, newName, -1L),
                        newName,
                    ) { CollidingNames.tableExists(it, ns.name) }
                tx.allocateDdlSnapshot()
                tx.insertSnapshotRow(author, message)
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'view_dropped', ?)",
                    view.viewId,
                )
                tx.affectOne(
                    "UPDATE views SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} " +
                        "WHERE id = ? AND dropped_snapshot IS NULL",
                    view.viewId,
                ) { HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'") }
                tx.affectOne(
                    "UPDATE meta SET next_view_id = next_view_id + 1 WHERE id = 1",
                ) { HoglakeException.NotFound("catalog (meta row missing)") }
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'view_created', " +
                        "(SELECT next_view_id - 1 FROM meta WHERE id = 1))",
                )
                val newViewUuid = UUID.randomUUID()
                tx.add(
                    "INSERT INTO views(id, namespace_id, namespace, name, view_uuid, " +
                        "dialect, sql_text, created_snapshot) " +
                        "VALUES ((SELECT next_view_id - 1 FROM meta WHERE id = 1), ?, ?, ?, ?, ?, ?, " +
                        "${HogliteSchema.HEAD_SQL})",
                    ns.namespaceId,
                    ns.name,
                    newName,
                    newViewUuid.toString(),
                    view.dialect,
                    view.sql,
                )
                val readback =
                    tx.add(
                        "SELECT (SELECT next_snapshot - 1 FROM meta WHERE id = 1), " +
                            "(SELECT next_view_id - 1 FROM meta WHERE id = 1)",
                    )
                val results =
                    store.runTx(
                        catalog,
                        HogliteCatalogStore.freshTxid("view-rename"),
                        null,
                        tx,
                        replay = WriteReplay.DDL,
                    )
                views(results)
                tables(results)
                val newViewId = results[readback].firstRow()!![1].asLong()
                return@catalogOperation ViewInfo(
                    viewId = newViewId,
                    viewUuid = newViewUuid,
                    namespace = ns.name,
                    name = newName,
                    dialect = view.dialect,
                    sql = view.sql,
                )
            }
        }

    /**
     * Reads [viewStmt] inside the same SQLite snapshot that validates catalog identity,
     * namespace liveness/id, and [namespaceFence] containment so preflight lookups cannot
     * disclose or act on views created in a reassigned or recreated namespace.
     */
    private fun fencedViewQuery(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence,
        viewStmt: HogliteStatement,
        onMissingCatalog: () -> HoglakeException,
        onFenceMismatch: (NamespaceInfo?) -> HoglakeException,
    ): Pair<NamespaceInfo, List<List<Any?>>> {
        if (namespaceFence.expectedContainment?.org != null) {
            throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
        }
        val results =
            store.readCatalog(
                catalog,
                listOf(
                    HogliteStatement(
                        "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ? AND dropping = 0",
                        listOf(catalog),
                    ),
                    HogliteStatement(
                        "SELECT id, name, contained_field, contained_value FROM namespaces " +
                            "WHERE id = ? AND dropped_snapshot IS NULL",
                        listOf(namespaceFence.expectedNamespaceId),
                    ),
                    viewStmt,
                ),
            )
        if ((results[0].firstRow()?.get(0)?.asLong() ?: 0L) != 1L) {
            throw onMissingCatalog()
        }
        val nsRow = results[1].firstRow() ?: throw onFenceMismatch(null)
        val liveNs = store.namespaceInfo(nsRow)
        if (liveNs.name != namespace || liveNs.containment != namespaceFence.expectedContainment) {
            throw onFenceMismatch(liveNs)
        }
        return liveNs to results[2].rows
    }

    private data class ViewMetadata(
        val viewId: Long,
        val viewUuid: UUID,
        val name: String,
        val dialect: String,
    )

    /**
     * Metadata-only projection for view replacement so multi-megabyte SQL text is never fetched
     * just to check `expected_view_uuid` / `expected_dialect` and resolve case-insensitive names.
     */
    private fun viewMetadataRow(
        catalog: String,
        ns: NamespaceInfo,
        name: String,
    ): ViewMetadata? {
        val rows =
            store.queryCatalog(
                catalog,
                "SELECT id, view_uuid, dialect, name FROM views " +
                    "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                    "AND dropped_snapshot IS NULL " +
                    "ORDER BY name = ? DESC, name LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                ns.name,
                ns.namespaceId,
                name,
                name,
            ).rows
        val row =
            NameResolution.resolve("view", name, rows, NameResolution.inNamespace(ns.name)) { it[3].asString() }
                ?: return null
        return ViewMetadata(
            viewId = row[0].asLong(),
            viewUuid = UUID.fromString(row[1].asString()),
            name = row[3].asString(),
            dialect = row[2].asString(),
        )
    }

    /** Identity-only projection for view drops so multi-megabyte SQL text is never fetched just to drop a view. */
    private fun viewIdentityRow(
        catalog: String,
        ns: NamespaceInfo,
        name: String,
    ): Pair<Long, UUID>? {
        val rows =
            store.queryCatalog(
                catalog,
                "SELECT id, view_uuid, name FROM views " +
                    "WHERE namespace = ? AND namespace_id = ? AND name = ? COLLATE NOCASE " +
                    "AND dropped_snapshot IS NULL " +
                    "ORDER BY name = ? DESC, name LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                ns.name,
                ns.namespaceId,
                name,
                name,
            ).rows
        val row =
            NameResolution.resolve("view", name, rows, NameResolution.inNamespace(ns.name)) { it[2].asString() }
                ?: return null
        return row[0].asLong() to UUID.fromString(row[1].asString())
    }

    /** The live view [name] of [ns], resolved by fold ([NameResolution]); the answer carries stored names. */
    private fun viewRow(
        catalog: String,
        ns: NamespaceInfo,
        name: String,
    ): ViewInfo? {
        val rows =
            store.queryCatalog(
                catalog,
                "SELECT id, view_uuid, dialect, sql_text, name FROM views " +
                    "WHERE namespace = ? AND name = ? COLLATE NOCASE AND dropped_snapshot IS NULL " +
                    "ORDER BY name = ? DESC, name LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                // By the namespace's STORED name, the leading column of
                // views_live_name_nocase (a live view's namespace text is its
                // namespace's stored name: views never move).
                ns.name,
                name,
                name,
            ).rows
        val row =
            NameResolution.resolve("view", name, rows, NameResolution.inNamespace(ns.name)) { it[4].asString() }
                ?: return null
        return ViewInfo(
            viewId = row[0].asLong(),
            viewUuid = UUID.fromString(row[1].asString()),
            namespace = ns.name,
            name = row[4].asString(),
            dialect = row[2].asString(),
            sql = row[3].asString(),
        )
    }

    internal companion object {
        /**
         * Views per page of [list]. A view's SQL has no length limit of
         * its own, so a page is small: the 64 MiB cap holds while a
         * page's SQL averages under 640 KiB a view, and a page past it
         * is read again at half the views.
         */
        const val VIEW_PAGE_SIZE = 100

        /**
         * Characters of SQL one [list] holds across its pages: the 64 MiB
         * the single statement it replaced returned at most, so a listing
         * that statement served is served. Past it the listing refuses
         * rather than hold a namespace's worth of SQL in the server's heap.
         */
        const val VIEW_LIST_SQL_CHARS = 64L * 1024 * 1024
    }
}
