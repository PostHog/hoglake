package com.posthog.hoglake.store

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.posthog.hoglake.Config
import com.posthog.hoglake.api.ColumnDefDto
import com.posthog.hoglake.api.ColumnDto
import com.posthog.hoglake.api.NamespaceContainmentDto
import com.posthog.hoglake.api.NamespaceDto
import com.posthog.hoglake.api.ScanFileDto
import com.posthog.hoglake.api.TableDto
import com.posthog.hoglake.api.toDto
import com.posthog.hoglake.auth.Caller
import com.posthog.hoglake.auth.PredicateGrant
import com.posthog.hoglake.auth.ReadSessionProfile
import com.posthog.hoglake.auth.ReadSessionStorageGrants
import com.posthog.hoglake.auth.ReadSessionTarget
import com.posthog.hoglake.auth.Scope
import com.posthog.hoglake.hoglite.HogliteClient
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.ViewInfo
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.TableResponseBudget
import com.posthog.hoglake.service.TeamNamespaces
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.service.ViewResponseBudget
import com.posthog.hoglake.wireObjectMapper
import java.util.UUID

/** Outcome of a locally executed `/v1/local-only/...` metadata request. */
internal data class LocalOnlyResult(
    val statusCode: Int,
    val body: String,
)

/**
 * Backend-neutral execution of dedicated read-session and `/v1/local-only/...`
 * metadata routes over [CatalogStore], [AlterBackend], and [ViewBackend].
 *
 * All authorization, namespace containment, reserved-name filtering, writable
 * checks, and primary-catalog storage prefix checks are enforced here in the
 * catalog server — identically across PostgreSQL and Hoglite backends.
 */
internal object LocalOnlyMetadataService {
    private const val LIST_PAGE_LIMIT = 100
    private const val MAX_LIVE_NAMESPACES_PER_TEAM = 100
    internal const val SCOPED_TABLE_MAX_BYTES = 256 * 1024
    internal const val SCOPED_SCAN_MAX_FILES = 100_000
    internal const val SCOPED_SCAN_MAX_BYTES = 128L * 1024 * 1024
    internal const val SCOPED_READ_DEADLINE_MS = 5_000L
    private val PROTECTED_SCHEMA_LIFECYCLE_RE = Regex("^local_team_[0-9]+$", RegexOption.IGNORE_CASE)
    private val wireJson = wireObjectMapper()

    private fun <T> withScopedReadDeadline(body: (Long) -> T): T {
        val requested = System.nanoTime() + SCOPED_READ_DEADLINE_MS * 1_000_000L
        return HogliteClient.withDeadline(requested) {
            body(HogliteClient.activeDeadlineNanos() ?: requested)
        }
    }

    internal fun isReservedLocalNamespace(
        name: String,
        cfg: Config,
    ): Boolean =
        cfg.reservedNamespaces.isReserved(name) ||
            TeamNamespaces.hasShape(name) ||
            name.equals("information_schema", ignoreCase = true)

    internal fun isProtectedSchemaLifecycle(
        name: String,
        cfg: Config,
    ): Boolean = isReservedLocalNamespace(name, cfg) || PROTECTED_SCHEMA_LIFECYCLE_RE.matches(name)

    internal fun allowedPredicateFields(cfg: Config): Set<String> =
        cfg.authPredicateFields.split(',').map { it.trim() }.filter { it.isNotEmpty() }.toSet()

    internal fun isContainmentAllowed(
        caller: Caller,
        catalog: String,
        containment: NamespaceContainment?,
        allowedFields: Set<String>,
        required: Scope = Scope.READ,
    ): Boolean {
        if (containment == null) {
            return required == Scope.READ || caller.kind != Caller.Kind.SCOPED
        }
        if (containment.org != null || containment.field !in allowedFields || containment.value <= 0) {
            return false
        }
        return caller.mayUseContained(catalog, containment.field, containment.value, null, required)
    }

    private fun requireVisibleNamespace(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
        resource: String,
        required: Scope = Scope.READ,
    ): NamespaceInfo {
        if (isReservedLocalNamespace(namespace, cfg)) {
            throw HoglakeException.NotFound(resource)
        }
        val info =
            try {
                store.getNamespace(catalog, namespace)
            } catch (_: HoglakeException.NotFound) {
                throw HoglakeException.NotFound(resource)
            }
        if (!isContainmentAllowed(caller, catalog, info.containment, allowedFields, Scope.READ)) {
            throw HoglakeException.NotFound(resource)
        }
        if (required != Scope.READ &&
            !isContainmentAllowed(caller, catalog, info.containment, allowedFields, required)
        ) {
            throw HoglakeException.Forbidden("access denied")
        }
        return info
    }

    internal fun readNamespace(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        caller: Caller,
        cfg: Config,
    ): NamespaceDto? =
        withScopedReadDeadline {
            if (isReservedLocalNamespace(namespace, cfg)) return@withScopedReadDeadline null
            val info =
                try {
                    store.getNamespace(catalog, namespace)
                } catch (_: HoglakeException.NotFound) {
                    return@withScopedReadDeadline null
                }
            val allowedFields = allowedPredicateFields(cfg)
            if (!isContainmentAllowed(caller, catalog, info.containment, allowedFields, Scope.READ)) {
                return@withScopedReadDeadline null
            }
            info.toDto()
        }

    internal fun readTable(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        table: String,
        includeTotals: Boolean,
        caller: Caller,
        cfg: Config,
    ): TableDto =
        withScopedReadDeadline {
            val allowedFields = allowedPredicateFields(cfg)
            val ns = requireVisibleNamespace(store, catalog, namespace, caller, allowedFields, cfg, "table")
            val fence = NamespaceFence(ns.namespaceId, ns.containment)
            val info =
                try {
                    store.getTable(
                        catalog,
                        ns.name,
                        table,
                        totals = includeTotals,
                        namespaceFence = fence,
                        maxMetadataBytes = SCOPED_TABLE_MAX_BYTES,
                    )
                } catch (_: HoglakeException.NotFound) {
                    throw HoglakeException.NotFound("table")
                }
            val dto = info.toDto()
            val result =
                if (includeTotals) {
                    dto
                } else {
                    dto.copy(recordCount = null, fileCount = null, fileSizeBytes = null, deleteCount = null)
                }
            if (wireJson.writeValueAsBytes(result).size > SCOPED_TABLE_MAX_BYTES) {
                throw HoglakeException.BackendResultTooLarge(
                    "table metadata exceeds the dedicated read budget ($SCOPED_TABLE_MAX_BYTES bytes)",
                )
            }
            result
        }

    internal fun readScan(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long,
        tableUuid: UUID,
        caller: Caller,
        grants: ReadSessionStorageGrants,
        cfg: Config,
    ): List<ScanFileDto> =
        withScopedReadDeadline {
            val allowedFields = allowedPredicateFields(cfg)
            val ns = requireVisibleNamespace(store, catalog, namespace, caller, allowedFields, cfg, "table")
            val fence = NamespaceFence(ns.namespaceId, ns.containment)
            val files =
                try {
                    store.planScan(
                        catalog = catalog,
                        namespace = ns.name,
                        table = table,
                        snapshot = snapshot,
                        expectedTableUuid = tableUuid,
                        maxFiles = SCOPED_SCAN_MAX_FILES,
                        maxBytes = SCOPED_SCAN_MAX_BYTES,
                        failOnOffPrefix = true,
                        namespaceFence = fence,
                    )
                } catch (_: HoglakeException.NotFound) {
                    throw HoglakeException.NotFound("table")
                } catch (_: HoglakeException.TableRecreated) {
                    throw HoglakeException.NotFound("table")
                }
            val dtos = files.map { it.toDto() }
            for (file in dtos) {
                if (!grants.allowsPrimaryCatalogObject(catalog, file.dataFile.path)) {
                    throw HoglakeException.Forbidden("access denied")
                }
                val dv = file.deleteFile
                if (dv != null && !grants.allowsPrimaryCatalogObject(catalog, dv.path)) {
                    throw HoglakeException.Forbidden("access denied")
                }
            }
            dtos
        }

    internal fun execute(
        store: CatalogStore,
        alter: AlterBackend,
        views: ViewBackend,
        method: String,
        target: ReadSessionTarget,
        pattern: String,
        query: String?,
        validatedBody: ObjectNode?,
        caller: Caller,
        grants: ReadSessionStorageGrants,
        cfg: Config,
    ): LocalOnlyResult {
        val allowedFields = allowedPredicateFields(cfg)
        val catalog = target.catalog
        return try {
            when (method to pattern) {
                "GET" to ReadSessionProfile.NAMESPACES_PATTERN ->
                    listNamespaces(store, catalog, queryParam(query, "after"), caller, allowedFields, cfg)
                "POST" to ReadSessionProfile.NAMESPACES_PATTERN ->
                    createNamespace(store, catalog, checkNotNull(validatedBody), caller, allowedFields, cfg)
                "DELETE" to ReadSessionProfile.NAMESPACE_PATTERN ->
                    dropNamespace(
                        store,
                        catalog,
                        checkNotNull(target.namespace),
                        queryParam(query, "namespace_id")?.let {
                            it.toLongOrNull() ?: throw HoglakeException.Validation("invalid namespace_id")
                        },
                        caller,
                        allowedFields,
                        cfg,
                    )
                "GET" to ReadSessionProfile.TABLES_PATTERN ->
                    listTables(
                        store,
                        catalog,
                        checkNotNull(target.namespace),
                        queryParam(query, "after"),
                        caller,
                        allowedFields,
                        cfg,
                    )
                "POST" to ReadSessionProfile.TABLES_PATTERN ->
                    createTable(
                        store,
                        alter,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(validatedBody),
                        caller,
                        grants,
                        allowedFields,
                        cfg,
                    )
                "DELETE" to ReadSessionProfile.TABLE_PATTERN ->
                    dropTable(
                        store,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        queryParam(query, "table_uuid")?.let {
                            runCatching { UUID.fromString(it) }.getOrNull()
                                ?: throw HoglakeException.Validation("invalid table_uuid")
                        },
                        caller,
                        allowedFields,
                        cfg,
                    )
                "POST" to ReadSessionProfile.COMMIT_PATTERN ->
                    commitTable(
                        store,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        checkNotNull(validatedBody),
                        caller,
                        grants,
                        allowedFields,
                        cfg,
                    )
                "POST" to ReadSessionProfile.ALTER_PATTERN ->
                    alterTable(
                        store,
                        alter,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        checkNotNull(validatedBody),
                        caller,
                        allowedFields,
                        cfg,
                    )
                "POST" to ReadSessionProfile.TRUNCATE_PATTERN ->
                    truncateTable(
                        store,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        checkNotNull(validatedBody),
                        caller,
                        allowedFields,
                        cfg,
                    )
                "GET" to ReadSessionProfile.VIEWS_PATTERN ->
                    listViews(
                        store,
                        views,
                        catalog,
                        checkNotNull(target.namespace),
                        queryParam(query, "after"),
                        caller,
                        allowedFields,
                        cfg,
                    )
                "POST" to ReadSessionProfile.VIEWS_PATTERN ->
                    createView(
                        store,
                        views,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(validatedBody),
                        caller,
                        allowedFields,
                        cfg,
                    )
                "GET" to ReadSessionProfile.VIEW_PATTERN ->
                    getView(
                        store,
                        views,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        caller,
                        allowedFields,
                        cfg,
                    )
                "DELETE" to ReadSessionProfile.VIEW_PATTERN ->
                    dropView(
                        store,
                        views,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        queryParam(query, "view_uuid")?.let {
                            runCatching { UUID.fromString(it) }.getOrNull()
                                ?: throw HoglakeException.Validation("invalid view_uuid")
                        },
                        caller,
                        allowedFields,
                        cfg,
                    )
                "POST" to ReadSessionProfile.VIEW_RENAME_PATTERN ->
                    renameView(
                        store,
                        views,
                        catalog,
                        checkNotNull(target.namespace),
                        checkNotNull(target.table),
                        checkNotNull(validatedBody),
                        caller,
                        allowedFields,
                        cfg,
                    )
                else -> LocalOnlyResult(404, "{}")
            }
        } catch (e: HoglakeException.NotFound) {
            LocalOnlyResult(404, """{"code":"not_found"}""")
        } catch (e: HoglakeException.Forbidden) {
            LocalOnlyResult(403, """{"code":"forbidden"}""")
        } catch (e: HoglakeException.ContainmentViolation) {
            LocalOnlyResult(403, """{"code":"forbidden"}""")
        } catch (e: HoglakeException.AlreadyExists) {
            LocalOnlyResult(409, """{"code":"conflict"}""")
        } catch (e: HoglakeException.CommitConflict) {
            LocalOnlyResult(409, """{"code":"conflict"}""")
        } catch (e: HoglakeException.NamespaceNotEmpty) {
            LocalOnlyResult(409, """{"code":"conflict"}""")
        } catch (e: HoglakeException.Validation) {
            LocalOnlyResult(400, """{"code":"bad_request"}""")
        }
    }

    private fun queryParam(
        query: String?,
        key: String,
    ): String? {
        if (query.isNullOrEmpty()) return null
        val prefix = "$key="
        return if (query.startsWith(prefix)) query.substring(prefix.length) else null
    }

    private fun readContainmentFilter(
        caller: Caller,
        catalog: String,
        allowedFields: Set<String>,
    ): NamespaceContainmentFilter {
        if (caller.kind != Caller.Kind.SCOPED) {
            return NamespaceContainmentFilter(includeUncontained = true)
        }
        val hasCatalogRead = caller.catalogScopes[catalog]?.any { it.satisfies(Scope.READ) } == true
        if (!hasCatalogRead) {
            return NamespaceContainmentFilter(includeUncontained = true)
        }
        val allValueFields = mutableSetOf<String>()
        val fieldValues = mutableMapOf<String, Set<Long>>()
        for (field in allowedFields) {
            when (val grant = caller.predicates[field]) {
                is PredicateGrant.All -> if (grant.scope.satisfies(Scope.READ)) allValueFields += field
                is PredicateGrant.Values -> {
                    val vals =
                        grant.values.entries
                            .filter { (v, s) -> v > 0L && s.satisfies(Scope.READ) }
                            .map { it.key }
                            .toSet()
                    if (vals.isNotEmpty()) fieldValues[field] = vals
                }
                null -> Unit
            }
        }
        return NamespaceContainmentFilter(
            includeUncontained = true,
            allowedAllValueFields = allValueFields,
            allowedFieldValues = fieldValues,
        )
    }

    private fun listNamespaces(
        store: CatalogStore,
        catalog: String,
        after: String?,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult =
        withScopedReadDeadline { deadline ->
            val containmentFilter = readContainmentFilter(caller, catalog, allowedFields)
            val visible = mutableListOf<NamespaceInfo>()
            var cursor = after
            var hasMore = false
            while (true) {
                if (System.nanoTime() - deadline >= 0L) {
                    throw HoglakeException.BackendUnavailable("scoped namespace listing timed out")
                }
                val (rawPage, backendMore) =
                    store.listNamespacesPage(catalog, cursor, LIST_PAGE_LIMIT, containmentFilter)
                for (ns in rawPage) {
                    if (!isReservedLocalNamespace(ns.name, cfg) &&
                        isContainmentAllowed(caller, catalog, ns.containment, allowedFields)
                    ) {
                        if (visible.size < LIST_PAGE_LIMIT) {
                            visible += ns
                        } else {
                            hasMore = true
                            break
                        }
                    }
                }
                if (hasMore || !backendMore || rawPage.isEmpty()) break
                cursor = rawPage.last().name
            }
            val resp =
                LocalNamespacesResp(
                    namespaces = visible.map { it.toLocalDto() },
                    nextAfter = if (hasMore) visible.lastOrNull()?.name else null,
                )
            LocalOnlyResult(200, wireJson.writeValueAsString(resp))
        }

    private fun creationContainment(
        caller: Caller,
        allowedFields: Set<String>,
    ): NamespaceContainment? {
        if (caller.kind != Caller.Kind.SCOPED) return null
        val writable =
            caller.predicates.entries
                .filter { it.key in allowedFields }
                .flatMap { (field, grant) ->
                    when (grant) {
                        is PredicateGrant.Values ->
                            grant.values.entries
                                .filter { it.key > 0 && it.value.satisfies(Scope.WRITE) }
                                .map { NamespaceContainment(field = field, value = it.key, org = null) }
                        is PredicateGrant.All -> emptyList()
                    }
                }
        return writable.singleOrNull() ?: throw HoglakeException.Forbidden("access denied")
    }

    private fun createNamespace(
        store: CatalogStore,
        catalog: String,
        body: ObjectNode,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val name = body.get("name")?.textValue() ?: throw HoglakeException.Validation("invalid namespace name")
        Identifiers.validate("namespace", name)
        if (isProtectedSchemaLifecycle(name, cfg)) throw HoglakeException.Forbidden("access denied")
        val mark = creationContainment(caller, allowedFields)
        val colliding =
            try {
                store.getNamespace(catalog, name)
            } catch (_: HoglakeException.NotFound) {
                null
            }
        if (colliding != null) {
            if (isContainmentAllowed(caller, catalog, colliding.containment, allowedFields)) {
                throw HoglakeException.AlreadyExists("namespace '$name' already exists")
            }
            throw HoglakeException.Forbidden("access denied")
        }
        val created =
            store.createNamespace(
                catalog = catalog,
                name = name,
                author = caller.subject,
                message = "create namespace",
                containment = mark,
                maxLiveForContainment = if (mark != null) MAX_LIVE_NAMESPACES_PER_TEAM else null,
            )
        return LocalOnlyResult(201, wireJson.writeValueAsString(created.toLocalDto()))
    }

    private fun dropNamespace(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        expectedNamespaceId: Long?,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        if (isProtectedSchemaLifecycle(namespace, cfg)) {
            throw HoglakeException.Forbidden("access denied")
        }
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "namespace",
                required = Scope.WRITE,
            )
        if (expectedNamespaceId != null && ns.namespaceId != expectedNamespaceId) {
            throw HoglakeException.CommitConflict("namespace identity mismatch")
        }
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val res =
            store.dropNamespace(
                catalog = catalog,
                namespace = ns.name,
                expectedNamespaceId = expectedNamespaceId ?: ns.namespaceId,
                author = caller.subject,
                message = "drop namespace",
                mayDropContained = ns.containment != null,
                namespaceFence = fence,
            )
        return LocalOnlyResult(200, wireJson.writeValueAsString(mapOf("dropped_snapshot" to res.snapshotId)))
    }

    private fun listTables(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        after: String?,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult =
        withScopedReadDeadline {
            val ns = requireVisibleNamespace(store, catalog, namespace, caller, allowedFields, cfg, "namespace")
            val fence = NamespaceFence(ns.namespaceId, ns.containment)
            val (page, hasMore) = store.listTablesPage(catalog, ns.name, after, LIST_PAGE_LIMIT, namespaceFence = fence)
            val resp =
                LocalTablesResp(
                    namespaceId = ns.namespaceId,
                    namespace = ns.name,
                    tables = page.map { LocalTableEntryResp(it.tableId, it.tableUuid, it.name) },
                    nextAfter = if (hasMore) page.lastOrNull()?.name else null,
                )
            LocalOnlyResult(200, wireJson.writeValueAsString(resp))
        }

    private fun createTable(
        store: CatalogStore,
        @Suppress("UNUSED_PARAMETER") alter: AlterBackend,
        catalog: String,
        namespace: String,
        body: ObjectNode,
        caller: Caller,
        grants: ReadSessionStorageGrants,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "namespace",
                required = Scope.WRITE,
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val name = body.get("name")?.textValue() ?: throw HoglakeException.Validation("invalid table name")
        Identifiers.validate("table", name)
        val colsNode =
            body.get("columns") as? ArrayNode
                ?: throw HoglakeException.Validation("columns required")
        if (colsNode.isEmpty) throw HoglakeException.Validation("columns required")
        val columnDefs = colsNode.map { parseColumnDef(it).toModel() }
        val comment = body.get("comment")?.takeIf { !it.isNull }?.textValue()
        val replace =
            body.get("replace")?.takeIf { !it.isNull }?.let {
                if (!it.isBoolean) throw HoglakeException.Validation("replace must be boolean")
                it.booleanValue()
            } ?: false
        val expectedUuid =
            body.get("expected_table_uuid")?.takeIf { !it.isNull }?.let {
                val text = it.textValue() ?: throw HoglakeException.Validation("invalid expected_table_uuid")
                runCatching { UUID.fromString(text) }.getOrNull()
                    ?: throw HoglakeException.Validation("invalid expected_table_uuid")
            }
        val addFiles = parseAddFiles(body.get("add_files"), catalog, grants)
        if (!replace && expectedUuid != null) {
            throw HoglakeException.Validation("expected_table_uuid requires replace=true")
        }
        TableResponseBudget.checkCreate(SCOPED_TABLE_MAX_BYTES, ns, name, columnDefs)
        val created =
            store.createOrReplaceTable(
                catalog = catalog,
                namespace = ns.name,
                name = name,
                columns = columnDefs,
                comment = comment,
                replace = replace,
                expectedTableUuid = expectedUuid,
                initialFiles = addFiles,
                author = caller.subject,
                message =
                    when {
                        addFiles.isNotEmpty() -> "create table as select"
                        replace -> "replace table"
                        else -> "create table"
                    },
                namespaceFence = fence,
            )
        val bytes = wireJson.writeValueAsBytes(created.toLocalTableResp(ns))
        if (bytes.size > SCOPED_TABLE_MAX_BYTES) {
            throw HoglakeException.BackendResultTooLarge(
                "table metadata exceeds the dedicated read budget ($SCOPED_TABLE_MAX_BYTES bytes)",
            )
        }
        return LocalOnlyResult(201, String(bytes))
    }

    private fun dropTable(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID?,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "table",
                required = Scope.WRITE,
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val res =
            try {
                store.dropTable(
                    catalog = catalog,
                    namespace = ns.name,
                    table = table,
                    expectedTableUuid = expectedTableUuid,
                    author = caller.subject,
                    message = "drop table",
                    namespaceFence = fence,
                )
            } catch (_: HoglakeException.TableRecreated) {
                throw HoglakeException.CommitConflict("table_uuid mismatch")
            }
        val droppedUuid = res.droppedObjectUuid ?: expectedTableUuid
        return LocalOnlyResult(
            200,
            wireJson.writeValueAsString(
                buildMap {
                    put("dropped_snapshot", res.snapshotId)
                    if (droppedUuid != null) put("table_uuid", droppedUuid.toString())
                },
            ),
        )
    }

    private fun commitTable(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        table: String,
        body: ObjectNode,
        caller: Caller,
        grants: ReadSessionStorageGrants,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "table",
                required = Scope.WRITE,
            )
        val tableUuid =
            body.get("table_uuid")?.textValue()?.let { runCatching { UUID.fromString(it) }.getOrNull() }
                ?: throw HoglakeException.Validation("table_uuid required")
        val baseSnapshotId =
            body.get("base_snapshot_id").asExactLong()
                ?: throw HoglakeException.Validation("base_snapshot_id required")
        if (baseSnapshotId < 0) throw HoglakeException.Validation("base_snapshot_id must be non-negative")
        val addFiles = parseAddFiles(body.get("add_files"), catalog, grants)
        val addDeletes = parseAddDeleteFiles(body.get("add_delete_files"), catalog, grants)
        if (addFiles.isEmpty() && addDeletes.isEmpty()) {
            throw HoglakeException.Validation("commit must include add_files or add_delete_files")
        }
        val req =
            CommitRequest(
                readSnapshot = baseSnapshotId,
                appends =
                    if (addFiles.isNotEmpty()) {
                        listOf(TableAppend(ns.name, table, addFiles, expectedTableUuid = tableUuid))
                    } else {
                        emptyList()
                    },
                deletes =
                    if (addDeletes.isNotEmpty()) {
                        listOf(TableDeletes(ns.name, table, addDeletes, expectedTableUuid = tableUuid))
                    } else {
                        emptyList()
                    },
                author = caller.subject,
                message = "local commit",
                requireUnchangedTables = addDeletes.isNotEmpty(),
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val res = store.commit(catalog, req, namespaceFence = fence)
        return LocalOnlyResult(
            200,
            wireJson.writeValueAsString(
                mapOf(
                    "snapshot_id" to res.snapshotId,
                    "table_uuid" to tableUuid.toString(),
                    "files_added" to addFiles.size,
                    "deletes_added" to addDeletes.size,
                ),
            ),
        )
    }

    private fun alterTable(
        store: CatalogStore,
        alter: AlterBackend,
        catalog: String,
        namespace: String,
        table: String,
        body: ObjectNode,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "table",
                required = Scope.WRITE,
            )
        val tableUuid =
            body.get("table_uuid")?.textValue()?.let { runCatching { UUID.fromString(it) }.getOrNull() }
                ?: throw HoglakeException.Validation("table_uuid required")
        val baseSnapshot =
            body.get("base_snapshot_id")?.takeIf { !it.isNull }?.let {
                val parsed = it.asExactLong()
                if (parsed == null || parsed < 0) {
                    throw HoglakeException.Validation("invalid base_snapshot_id")
                }
                parsed
            }
        val opName = body.get("op")?.textValue() ?: throw HoglakeException.Validation("op required")
        val op: AlterOp =
            when (opName) {
                "add_column" -> {
                    val colNode = body.get("column") ?: throw HoglakeException.Validation("column required")
                    AlterOp.AddColumn(parseColumnDef(colNode).toModel())
                }
                "drop_column" -> {
                    val colName = body.get("name")?.textValue() ?: throw HoglakeException.Validation("name required")
                    AlterOp.DropColumn(colName)
                }
                "rename_column" -> {
                    val from = body.get("from")?.textValue() ?: throw HoglakeException.Validation("from required")
                    val to = body.get("to")?.textValue() ?: throw HoglakeException.Validation("to required")
                    AlterOp.RenameColumn(from, to)
                }
                "set_column_type" -> {
                    val colName = body.get("name")?.textValue() ?: throw HoglakeException.Validation("name required")
                    val typeName = body.get("type")?.textValue() ?: throw HoglakeException.Validation("type required")
                    val typeParams = body.get("type_params")?.takeIf { !it.isNull }
                    if (typeParams != null && (!typeParams.isObject || typeParams.size() > 0)) {
                        throw HoglakeException.Validation("type_params is not supported for set_column_type")
                    }
                    val targetType = ColType.parseWire(typeName) { "unknown column type '$typeName'" }
                    AlterOp.PromoteColumn(colName, targetType)
                }
                "rename_table" -> {
                    val newName =
                        body.get("new_name")?.textValue() ?: throw HoglakeException.Validation("new_name required")
                    Identifiers.validate("table", newName)
                    AlterOp.RenameTable(newName)
                }
                else -> throw HoglakeException.Validation("unsupported alter op '$opName'")
            }
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val altered =
            alter.alterTable(
                catalog = catalog,
                namespace = ns.name,
                table = table,
                ops = listOf(op),
                expectedTableUuid = tableUuid,
                readSnapshot = baseSnapshot,
                author = caller.subject,
                message = "local alter $opName",
                namespaceFence = fence,
                maxResponseBytes = SCOPED_TABLE_MAX_BYTES,
            )
        val bytes = wireJson.writeValueAsBytes(altered.toLocalTableResp(ns))
        if (bytes.size > SCOPED_TABLE_MAX_BYTES) {
            throw HoglakeException.BackendResultTooLarge(
                "table metadata exceeds the dedicated read budget ($SCOPED_TABLE_MAX_BYTES bytes)",
            )
        }
        return LocalOnlyResult(200, String(bytes))
    }

    private fun truncateTable(
        store: CatalogStore,
        catalog: String,
        namespace: String,
        table: String,
        body: ObjectNode,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "table",
                required = Scope.WRITE,
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val tableUuid =
            body.get("table_uuid")?.textValue()?.let { runCatching { UUID.fromString(it) }.getOrNull() }
                ?: throw HoglakeException.Validation("table_uuid required")
        val res =
            store.truncateTable(
                catalog = catalog,
                namespace = ns.name,
                table = table,
                expectedTableUuid = tableUuid,
                author = caller.subject,
                message = "local truncate",
                namespaceFence = fence,
            )
        return LocalOnlyResult(
            200,
            wireJson.writeValueAsString(
                mapOf(
                    "snapshot_id" to res.snapshotId,
                    "table_uuid" to tableUuid.toString(),
                ),
            ),
        )
    }

    private fun listViews(
        store: CatalogStore,
        views: ViewBackend,
        catalog: String,
        namespace: String,
        after: String?,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult =
        withScopedReadDeadline {
            val ns = requireVisibleNamespace(store, catalog, namespace, caller, allowedFields, cfg, "namespace")
            val fence = NamespaceFence(ns.namespaceId, ns.containment)
            val viewPage =
                views.listPage(
                    catalog,
                    ns.name,
                    after,
                    LIST_PAGE_LIMIT,
                    namespaceFence = fence,
                    maxResponseBytes = SCOPED_TABLE_MAX_BYTES,
                )
            val envelopeBaseBytes =
                wireJson.writeValueAsBytes(
                    LocalViewsResp(
                        namespaceId = ns.namespaceId,
                        namespace = ns.name,
                        views = emptyList(),
                        nextAfter = null,
                    ),
                ).size
            val kept = mutableListOf<LocalViewItemResp>()
            var keptBytes = 0
            var nextAfter = viewPage.nextAfter
            for (i in viewPage.views.indices) {
                val view = viewPage.views[i]
                val item = view.toLocalViewResp()
                val itemBytes = wireJson.writeValueAsBytes(item).size
                val commaBytes = if (kept.isEmpty()) 0 else 1
                val cursorAfter =
                    if (viewPage.hasMore || i < viewPage.views.lastIndex) view.name else null
                val cursorBytes =
                    if (cursorAfter != null) {
                        // Exact serialized size of `,"next_after":<json string>`.
                        14 + wireJson.writeValueAsBytes(cursorAfter).size
                    } else {
                        0
                    }
                val candidateSize = envelopeBaseBytes + keptBytes + commaBytes + itemBytes + cursorBytes
                if (candidateSize <= SCOPED_TABLE_MAX_BYTES) {
                    kept += item
                    keptBytes += commaBytes + itemBytes
                    nextAfter = cursorAfter
                } else {
                    nextAfter =
                        if (kept.isEmpty()) {
                            if (viewPage.hasMore || viewPage.views.size > 1) view.name else null
                        } else {
                            kept.last().name
                        }
                    break
                }
            }
            val encoded =
                wireJson.writeValueAsString(
                    LocalViewsResp(
                        namespaceId = ns.namespaceId,
                        namespace = ns.name,
                        views = kept,
                        nextAfter = nextAfter,
                    ),
                )
            LocalOnlyResult(200, encoded)
        }

    private fun getView(
        store: CatalogStore,
        views: ViewBackend,
        catalog: String,
        namespace: String,
        view: String,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult =
        withScopedReadDeadline {
            val ns = requireVisibleNamespace(store, catalog, namespace, caller, allowedFields, cfg, "view")
            val fence = NamespaceFence(ns.namespaceId, ns.containment)
            val info =
                views.get(
                    catalog,
                    ns.name,
                    view,
                    namespaceFence = fence,
                    maxResponseBytes = SCOPED_TABLE_MAX_BYTES,
                )
            val bytes = wireJson.writeValueAsBytes(info.toLocalViewResp())
            if (bytes.size > SCOPED_TABLE_MAX_BYTES) {
                throw HoglakeException.BackendResultTooLarge(
                    "view metadata exceeds the dedicated read budget ($SCOPED_TABLE_MAX_BYTES bytes)",
                )
            }
            LocalOnlyResult(200, String(bytes))
        }

    private fun createView(
        store: CatalogStore,
        views: ViewBackend,
        catalog: String,
        namespace: String,
        body: ObjectNode,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "namespace",
                required = Scope.WRITE,
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val name = body.get("name")?.textValue() ?: throw HoglakeException.Validation("invalid view name")
        Identifiers.validate("view", name)
        val dialect =
            body.get("dialect")?.textValue()?.takeIf { it.isNotBlank() }
                ?: throw HoglakeException.Validation("dialect required")
        val sql =
            body.get("sql")?.textValue()?.takeIf { it.isNotBlank() }
                ?: throw HoglakeException.Validation("sql required")
        val replace =
            body.get("replace")?.takeIf { !it.isNull }?.let {
                if (!it.isBoolean) throw HoglakeException.Validation("replace must be boolean")
                it.booleanValue()
            } ?: false
        val expectedUuid =
            body.get("expected_view_uuid")?.takeIf { !it.isNull }?.let {
                val text = it.textValue() ?: throw HoglakeException.Validation("invalid expected_view_uuid")
                runCatching { UUID.fromString(text) }.getOrNull()
                    ?: throw HoglakeException.Validation("invalid expected_view_uuid")
            }
        val expectedDialect =
            body.get("expected_dialect")?.takeIf { !it.isNull }?.let {
                it.textValue()?.takeIf { s -> s.isNotBlank() }
                    ?: throw HoglakeException.Validation("invalid expected_dialect")
            }
        ViewResponseBudget.checkRenamed(
            SCOPED_TABLE_MAX_BYTES,
            ViewInfo(Long.MAX_VALUE, UUID(0L, 0L), ns.name, name, dialect, sql),
            name,
            includeCreatedSnapshot = true,
        )
        val created =
            views.create(
                catalog = catalog,
                namespace = ns.name,
                name = name,
                sql = sql,
                dialect = dialect,
                author = caller.subject,
                message = if (replace) "replace view" else "create view",
                replace = replace,
                expectedViewUuid = expectedUuid,
                expectedDialect = expectedDialect,
                namespaceFence = fence,
            )
        val bytes = wireJson.writeValueAsBytes(created.toLocalViewResp(includeCreatedSnapshot = true))
        if (bytes.size > SCOPED_TABLE_MAX_BYTES) {
            throw HoglakeException.BackendResultTooLarge(
                "view metadata exceeds the dedicated read budget ($SCOPED_TABLE_MAX_BYTES bytes)",
            )
        }
        return LocalOnlyResult(201, String(bytes))
    }

    private fun dropView(
        store: CatalogStore,
        views: ViewBackend,
        catalog: String,
        namespace: String,
        view: String,
        expectedViewUuid: UUID?,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "view",
                required = Scope.WRITE,
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val res =
            views.drop(
                catalog = catalog,
                namespace = ns.name,
                name = view,
                author = caller.subject,
                message = "drop view",
                expectedViewUuid = expectedViewUuid,
                namespaceFence = fence,
            )
        val droppedUuid = res.droppedObjectUuid ?: expectedViewUuid
        return LocalOnlyResult(
            200,
            wireJson.writeValueAsString(
                buildMap {
                    put("dropped_snapshot", res.snapshotId)
                    if (droppedUuid != null) put("view_uuid", droppedUuid.toString())
                },
            ),
        )
    }

    private fun renameView(
        store: CatalogStore,
        views: ViewBackend,
        catalog: String,
        namespace: String,
        view: String,
        body: ObjectNode,
        caller: Caller,
        allowedFields: Set<String>,
        cfg: Config,
    ): LocalOnlyResult {
        val ns =
            requireVisibleNamespace(
                store,
                catalog,
                namespace,
                caller,
                allowedFields,
                cfg,
                "view",
                required = Scope.WRITE,
            )
        val fence = NamespaceFence(ns.namespaceId, ns.containment)
        val newName = body.get("new_name")?.textValue() ?: throw HoglakeException.Validation("invalid new_name")
        Identifiers.validate("view", newName)
        val renamed =
            views.rename(
                catalog = catalog,
                namespace = ns.name,
                name = view,
                newName = newName,
                author = caller.subject,
                message = "rename view",
                namespaceFence = fence,
                maxResponseBytes = SCOPED_TABLE_MAX_BYTES,
            )
        val bytes = wireJson.writeValueAsBytes(renamed.toLocalViewResp())
        if (bytes.size > SCOPED_TABLE_MAX_BYTES) {
            throw HoglakeException.BackendResultTooLarge(
                "view metadata exceeds the dedicated read budget ($SCOPED_TABLE_MAX_BYTES bytes)",
            )
        }
        return LocalOnlyResult(200, String(bytes))
    }

    private fun parseColumnDef(node: JsonNode): ColumnDefDto {
        val obj = node as? ObjectNode ?: throw HoglakeException.Validation("invalid column definition")
        val name = obj.get("name")?.textValue() ?: throw HoglakeException.Validation("column name required")
        val type = obj.get("type")?.textValue() ?: throw HoglakeException.Validation("column type required")
        val nullable =
            obj.get("nullable")?.takeIf { !it.isNull }?.let {
                if (!it.isBoolean) throw HoglakeException.Validation("nullable must be boolean")
                it.booleanValue()
            } ?: true
        val comment = obj.get("comment")?.takeIf { !it.isNull }?.textValue()

        @Suppress("UNCHECKED_CAST")
        val typeParams =
            obj.get("type_params")?.takeIf { !it.isNull }?.let { tp ->
                if (!tp.isObject) throw HoglakeException.Validation("type_params must be an object")
                wireJson.convertValue(tp, Map::class.java) as Map<String, Any?>
            }
        val children =
            obj.get("children")?.takeIf { !it.isNull }?.let { ch ->
                val arr = ch as? ArrayNode ?: throw HoglakeException.Validation("children must be an array")
                arr.map { parseColumnDef(it) }
            }
        return ColumnDefDto(
            name = name,
            type = type,
            typeParams = typeParams,
            nullable = nullable,
            children = children,
            comment = comment,
        )
    }

    private fun parseAddFiles(
        node: JsonNode?,
        catalog: String,
        grants: ReadSessionStorageGrants,
    ): List<FileRegistration> {
        if (node == null || node.isNull) return emptyList()
        val arr = node as? ArrayNode ?: throw HoglakeException.Validation("add_files must be an array")
        return arr.map { item ->
            val obj = item as? ObjectNode ?: throw HoglakeException.Validation("invalid add_files entry")
            val path = obj.get("path")?.textValue() ?: throw HoglakeException.Validation("missing file path")
            if (!grants.allowsPrimaryCatalogWrite(catalog, path)) {
                throw HoglakeException.Forbidden("access denied")
            }
            val recordCount =
                obj.get("record_count").asExactLong()
                    ?: throw HoglakeException.Validation("record_count required")
            val fileSizeBytes =
                obj.get("file_size_bytes").asExactLong()
                    ?: throw HoglakeException.Validation("file_size_bytes required")
            val footerSize =
                obj.get("footer_size")?.takeIf { !it.isNull }?.let {
                    it.asExactLong() ?: throw HoglakeException.Validation("invalid footer_size")
                }
            FileRegistration(
                path = path,
                recordCount = recordCount,
                fileSizeBytes = fileSizeBytes,
                footerSize = footerSize,
            )
        }
    }

    private fun parseAddDeleteFiles(
        node: JsonNode?,
        catalog: String,
        grants: ReadSessionStorageGrants,
    ): List<DeleteFileRegistration> {
        if (node == null || node.isNull) return emptyList()
        val arr = node as? ArrayNode ?: throw HoglakeException.Validation("add_delete_files must be an array")
        return arr.map { item ->
            val obj = item as? ObjectNode ?: throw HoglakeException.Validation("invalid add_delete_files entry")
            val dataFileId =
                obj.get("data_file_id").asExactLong()
                    ?: throw HoglakeException.Validation("data_file_id required")
            val path = obj.get("path")?.textValue() ?: throw HoglakeException.Validation("missing delete file path")
            if (!grants.allowsPrimaryCatalogWrite(catalog, path)) {
                throw HoglakeException.Forbidden("access denied")
            }
            val deleteCount =
                obj.get("delete_count").asExactLong()
                    ?: throw HoglakeException.Validation("delete_count required")
            val fileSizeBytes =
                obj.get("file_size_bytes").asExactLong()
                    ?: throw HoglakeException.Validation("file_size_bytes required")
            DeleteFileRegistration(
                dataFileId = dataFileId,
                path = path,
                deleteCount = deleteCount,
                fileSizeBytes = fileSizeBytes,
            )
        }
    }

    private fun JsonNode?.asExactLong(): Long? =
        takeIf { it != null && it.isIntegralNumber && it.canConvertToLong() }?.longValue()

    private fun NamespaceInfo.toLocalDto() =
        LocalNamespaceResp(
            namespaceId = namespaceId,
            name = name,
            containment = containment?.let { NamespaceContainmentDto(it.field, it.value, it.org) },
        )

    private fun TableInfo.toLocalTableResp(ns: NamespaceInfo) =
        LocalTableResp(
            namespaceId = ns.namespaceId,
            namespace = ns.name,
            containment = ns.containment?.let { NamespaceContainmentDto(it.field, it.value, it.org) },
            tableId = tableId,
            tableUuid = tableUuid,
            name = name,
            readSnapshotId = readSnapshotId,
            columns = columns.map { it.toLocalColumnDto() },
        )

    private fun Column.toLocalColumnDto(): ColumnDto = toDto()

    private fun ViewInfo.toLocalViewResp(includeCreatedSnapshot: Boolean = false) =
        LocalViewItemResp(
            viewId = viewId,
            viewUuid = viewUuid,
            namespace = namespace,
            name = name,
            dialect = dialect,
            sql = sql,
            createdSnapshot = if (includeCreatedSnapshot) createdSnapshotId else null,
        )

    private data class LocalNamespaceResp(
        val namespaceId: Long,
        val name: String,
        val containment: NamespaceContainmentDto?,
    )

    private data class LocalNamespacesResp(
        val namespaces: List<LocalNamespaceResp>,
        @get:JsonInclude(JsonInclude.Include.NON_NULL)
        val nextAfter: String? = null,
    )

    private data class LocalTableEntryResp(
        val tableId: Long,
        val tableUuid: UUID,
        val name: String,
    )

    private data class LocalTablesResp(
        val namespaceId: Long,
        val namespace: String,
        val tables: List<LocalTableEntryResp>,
        @get:JsonInclude(JsonInclude.Include.NON_NULL)
        val nextAfter: String? = null,
    )

    private data class LocalTableResp(
        val namespaceId: Long,
        val namespace: String,
        val containment: NamespaceContainmentDto?,
        val tableId: Long,
        val tableUuid: UUID,
        val name: String,
        val readSnapshotId: Long,
        val columns: List<ColumnDto>,
    )

    private data class LocalViewItemResp(
        val viewId: Long,
        val viewUuid: UUID,
        val namespace: String,
        val name: String,
        val dialect: String,
        val sql: String,
        @get:JsonInclude(JsonInclude.Include.NON_NULL)
        val createdSnapshot: Long? = null,
    )

    private data class LocalViewsResp(
        val namespaceId: Long,
        val namespace: String,
        val views: List<LocalViewItemResp>,
        @get:JsonInclude(JsonInclude.Include.NON_NULL)
        val nextAfter: String? = null,
    )
}
