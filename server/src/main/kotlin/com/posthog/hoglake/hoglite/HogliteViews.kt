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
import com.posthog.hoglake.service.requireOperationMetadata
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
    override fun create(
        catalog: String,
        namespace: String,
        name: String,
        sql: String,
        dialect: String,
        author: String?,
        message: String?,
    ): ViewInfo =
        Audit.audited(
            "view_create",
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
                val ns = store.liveNamespace(catalog, namespace)

                val tx = HogliteTx()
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
                // The exact duplicate is refused whatever the flag says.
                // Another spelling of a live view, and a live table in ANY
                // spelling (tables and views are one scope), are staged.
                tx.expectZero(
                    "SELECT COUNT(*) FROM views WHERE namespace_id = ? AND name = ? AND dropped_snapshot IS NULL",
                    ns.namespaceId,
                    name,
                ) { CollidingNames.viewExists(name, ns.name) }
                val site = store.collidingNames.at(catalog, ns.namespaceId)
                val views =
                    store.stageCollision(
                        catalog,
                        tx,
                        site,
                        CollidingNames.Kind.VIEW,
                        HogliteNames.VIEW_FOLD_COLLISION,
                        listOf(ns.name, name),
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
                val viewId = results[readback].firstRow()!![1].asLong()
                return@catalogOperation ViewInfo(
                    viewId = viewId,
                    viewUuid = viewUuid,
                    namespace = ns.name,
                    name = name,
                    dialect = dialect,
                    sql = sql,
                )
            }
        }

    override fun get(
        catalog: String,
        namespace: String,
        name: String,
    ): ViewInfo =
        store.catalogOperation(catalog) {
            // liveNamespace reads the meta row too: the catalog 404 first, as on the Postgres path.
            val ns = store.liveNamespace(catalog, namespace)
            return viewRow(catalog, ns, name)
                ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")
        }

    override fun list(
        catalog: String,
        namespace: String,
    ): List<ViewInfo> =
        store.catalogOperation(catalog) {
            val ns = store.liveNamespace(catalog, namespace)
            return store.queryCatalog(
                catalog,
                "SELECT id, view_uuid, name, dialect, sql_text FROM views " +
                    "WHERE namespace_id = ? AND dropped_snapshot IS NULL ORDER BY name",
                ns.namespaceId,
            ).rows.map { row ->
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

    override fun drop(
        catalog: String,
        namespace: String,
        name: String,
        author: String?,
        message: String?,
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
                val ns = store.liveNamespace(catalog, namespace)
                val view =
                    viewRow(catalog, ns, name)
                        ?: throw HoglakeException.NotFound("view '$namespace.$name' in catalog '$catalog'")

                val tx = HogliteTx()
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
            }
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
}
