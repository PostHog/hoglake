package com.posthog.hoglake.api

import com.posthog.hoglake.BuildInfo
import com.posthog.hoglake.auth.AuthServiceKey
import com.posthog.hoglake.auth.AuthState
import com.posthog.hoglake.auth.Caller
import com.posthog.hoglake.auth.ReadSessionProfile
import com.posthog.hoglake.auth.ReadSessionTarget
import com.posthog.hoglake.auth.RouteMatch
import com.posthog.hoglake.auth.RouteMatchKey
import com.posthog.hoglake.auth.Scope
import com.posthog.hoglake.auth.actorOrRefuse
import com.posthog.hoglake.auth.appendAllowedTables
import com.posthog.hoglake.auth.appendTableRead
import com.posthog.hoglake.auth.auditAppendRefusal
import com.posthog.hoglake.auth.countRefusal
import com.posthog.hoglake.auth.hoglakeAuth
import com.posthog.hoglake.auth.isAppendTableCaller
import com.posthog.hoglake.auth.localOnlySelection
import com.posthog.hoglake.auth.requireAppendCommitBody
import com.posthog.hoglake.auth.requireAppendTableUuid
import com.posthog.hoglake.auth.requireCatalogEntitlement
import com.posthog.hoglake.auth.requireScopedNamespaces
import com.posthog.hoglake.auth.resolveActor
import com.posthog.hoglake.auth.resolveAppendTableSnapshot
import com.posthog.hoglake.auth.verifiedBackendAuthority
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.observability.CatalogTotals
import com.posthog.hoglake.observability.InstanceTotals
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.observability.instanceTotalsFor
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.OperatorTeamNamespaces
import com.posthog.hoglake.service.ReservedNamespaces
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanPageToken
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.CatalogBinding
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.CatalogStoreSelector
import com.posthog.hoglake.store.MountNames
import com.posthog.hoglake.store.remoteSchemaRefusal
import com.posthog.hoglake.store.servedNamespaceRefusal
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.Parameters
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.plugins.BadRequestException
import io.ktor.server.request.httpMethod
import io.ktor.server.request.receive
import io.ktor.server.request.receiveChannel
import io.ktor.server.request.uri
import io.ktor.server.request.userAgent
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.RoutingCall
import io.ktor.server.routing.RoutingPipelineCall
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.put
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import io.ktor.utils.io.readAvailable
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withTimeoutOrNull
import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.UUID

/** Install the default PostgreSQL-only API without extra backend configuration. */
fun Application.installApiRoutes(
    store: CatalogStore,
    instanceName: String = "",
    instanceTotals: () -> InstanceTotals? = { null },
    catalogTotals: () -> Map<String, CatalogTotals> = { emptyMap() },
    uiTheme: String = "",
) = installApiRoutes(CatalogStoreSelector(store), instanceName, instanceTotals, catalogTotals, uiTheme)

/** Install the default PostgreSQL-only scan route. */
fun Application.installScanRoutes(scan: CatalogStore) = installScanRoutes(CatalogStoreSelector(scan))

/**
 * The /v1 routes, one-to-one with openapi/hoglake.yaml. Handlers only
 * translate wire <-> model and pick status codes; behavior (locking,
 * validation, conflict detection) lives in CatalogService/CommitService,
 * whose HoglakeExceptions are mapped by ErrorMapping.
 */
fun Application.installApiRoutes(
    selector: CatalogStoreSelector,
    instanceName: String = "",
    instanceTotals: () -> InstanceTotals? = { null },
    catalogTotals: () -> Map<String, CatalogTotals> = { emptyMap() },
    uiTheme: String = "",
    /** Names `POST .../namespaces` refuses for every caller (HOGLAKE_RESERVED_NAMESPACES). */
    reservedNamespaces: ReservedNamespaces = ReservedNamespaces.NONE,
    /** Names only an operator creates in the listed catalogs (HOGLAKE_OPERATOR_TEAM_NAMESPACE_CATALOGS). */
    operatorTeamNamespaces: OperatorTeamNamespaces = OperatorTeamNamespaces.NONE,
) {
    // The handlers keep the receiver names `catalogs.` and `commits.`.
    // CommitConflictSpecParityTest and CatalogDropSpecParityTest count call
    // sites by these names. Both names refer to the one CatalogStore.
    routing {
        // The local-only routes serve only the typed routes that the auth plugin selected. They never relay.
        get(LOCAL_ONLY_NAMESPACES_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Get, ReadSessionProfile.NAMESPACES_PATTERN)
        }
        post(LOCAL_ONLY_NAMESPACES_ROUTE) {
            handleLocalOnlyForward(
                call,
                selector,
                HttpMethod.Post,
                ReadSessionProfile.NAMESPACES_PATTERN,
                isCreateNamespace = true,
            )
        }
        get(LOCAL_ONLY_NAMESPACE_ROUTE) {
            handleLocalOnlyNamespaceGet(call, selector)
        }
        delete(LOCAL_ONLY_NAMESPACE_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Delete, ReadSessionProfile.NAMESPACE_PATTERN)
        }
        get(LOCAL_ONLY_TABLES_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Get, ReadSessionProfile.TABLES_PATTERN)
        }
        post(LOCAL_ONLY_TABLES_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Post, ReadSessionProfile.TABLES_PATTERN)
        }
        get(LOCAL_ONLY_TABLE_ROUTE) {
            val target = call.localOnlyTarget(ReadSessionProfile::matchesTable)
            handleScopedTableGet(call, selector, target, ReadSessionProfile.LOCAL_ONLY_PREFIX)
        }
        delete(LOCAL_ONLY_TABLE_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Delete, ReadSessionProfile.TABLE_PATTERN)
        }
        post(LOCAL_ONLY_COMMIT_ROUTE) {
            handleLocalOnlyForward(
                call,
                selector,
                HttpMethod.Post,
                ReadSessionProfile.COMMIT_PATTERN,
                isCommit = true,
            )
        }
        post(LOCAL_ONLY_ALTER_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Post, ReadSessionProfile.ALTER_PATTERN)
        }
        post(LOCAL_ONLY_TRUNCATE_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Post, ReadSessionProfile.TRUNCATE_PATTERN)
        }
        get(LOCAL_ONLY_VIEWS_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Get, ReadSessionProfile.VIEWS_PATTERN)
        }
        post(LOCAL_ONLY_VIEWS_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Post, ReadSessionProfile.VIEWS_PATTERN)
        }
        get(LOCAL_ONLY_VIEW_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Get, ReadSessionProfile.VIEW_PATTERN)
        }
        delete(LOCAL_ONLY_VIEW_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Delete, ReadSessionProfile.VIEW_PATTERN)
        }
        post(LOCAL_ONLY_VIEW_RENAME_ROUTE) {
            handleLocalOnlyForward(call, selector, HttpMethod.Post, ReadSessionProfile.VIEW_RENAME_PATTERN)
        }
        get("/v1/info") {
            // Totals come from the metrics sampler's last pass — never
            // computed here (a live-manifest sum per request would tax
            // the commit tail's RDS at fleet scale). Null (fields
            // omitted) only in the boot window before the first sample.
            //
            // The instance-wide sums are every tenant's storage, so they are
            // PROJECTED onto what this caller may see. Three cases, and the
            // table in auth/AuthPolicy.kt says why /v1/info is PUBLIC while
            // still caring:
            //   operator   -> the instance totals, unchanged
            //   tenant     -> the same accounting over its own catalogs
            //   anonymous  -> no totals at all (the fields are omitted)
            val totals =
                when (val auth = call.hoglakeAuth) {
                    // Auth off: unauthenticated by configuration, so the
                    // instance totals are what this route has always returned.
                    // The distinction matters — see auth/AuthState.
                    is AuthState.Off -> instanceTotals()
                    is AuthState.Anonymous -> null
                    // A scoped caller sees part of a catalog, so a catalog's
                    // totals would describe data it may not see.
                    is AuthState.Authenticated ->
                        if (auth.caller.kind == Caller.Kind.SCOPED) {
                            null
                        } else {
                            instanceTotalsFor(instanceTotals(), catalogTotals(), auth.caller.visibleCatalogs())
                        }
                }
            call.respond(
                InstanceInfoDto(
                    name = instanceName.ifBlank { null },
                    uiTheme = uiTheme.trim().ifBlank { null },
                    version = BuildInfo.version,
                    build = BuildInfo.buildStamp,
                    totalRows = totals?.totalRows,
                    totalSizeBytes = totals?.totalSizeBytes,
                    unsampledCatalogs = totals?.unsampledCatalogs,
                ),
            )
        }
        route("/v1/catalogs") {
            get {
                // Totals ride the sampler's last pass (catalogTotals), so
                // listing catalogs never sums the manifest per request.
                //
                // The LIST is filtered, not merely gated: without this a tenant
                // token reads the whole fleet's catalog roster off the first
                // request it makes. Under HOGLAKE_AUTH_MODE=off the caller is
                // null and the filter is "everything", i.e. today's behaviour.
                //
                // An anonymous caller reaches this handler only under `warn`,
                // whose point is to let a refusal through while counting it.
                // The plugin counted this request's missing token already, so
                // it lists everything as `off` does, and the store's own
                // refusal of "*" (auth/StoreGrant.kt) adds no second count.
                // Only the totals are withheld: the fleet's sizes are not an
                // unauthenticated caller's, as /v1/info above decides too.
                val listing = selector.forListing(call)
                val catalogs = listing.store
                // The sampler reads PostgreSQL only. Catalog names are not unique across backends.
                val totals = if (listing.usePostgresTotals) catalogTotals() else emptyMap()
                val visible =
                    when (val auth = call.hoglakeAuth) {
                        is AuthState.Off -> null
                        is AuthState.Anonymous -> null
                        is AuthState.Authenticated -> listing.catalogs
                    }
                // Totals are catalog-wide, so a scoped caller gets none; nor
                // does an anonymous one, as above.
                val withoutTotals =
                    when (val auth = call.hoglakeAuth) {
                        is AuthState.Off -> false
                        is AuthState.Anonymous -> true
                        is AuthState.Authenticated -> auth.caller.kind == Caller.Kind.SCOPED
                    }
                val listed = catalogs?.listCatalogs(visible).orEmpty()
                call.respond(listed.map { it.toDto(if (withoutTotals) null else totals[it.name]) })
            }
            post {
                val req = call.receive<CreateCatalogRequestDto>()
                // The token first: a catalog-bound operator gets the 404 of a
                // catalog it does not name for every other name, a reserved
                // one included, never the reserved name's 422 (docs/auth.md
                // "Scoped tokens, exactly"). The selector asks again, counting once.
                call.requireCatalogEntitlement(req.name)
                // Before placement picks a backend, so no backend can create
                // a catalog that shares a name with a mount.
                if (MountNames.isReserved(req.name)) {
                    throw HoglakeException.Validation("catalog name '${req.name}' is reserved (<orgID>-events)")
                }
                val catalogs = selector.forCatalog(call, req.name)
                call.respond(
                    HttpStatusCode.Created,
                    catalogs.createCatalog(req.name, req.dataPath, call.actorOrRefuse(req.author), req.message).toDto(),
                )
            }

            route("/{catalog}") {
                get {
                    when (val binding = selector.resolve(call, call.catalog())) {
                        is CatalogBinding.Local -> call.respond(binding.store.getCatalog(call.catalog()).toDto())
                        // Unreachable: this path names no namespace.
                        is CatalogBinding.RemoteSchema -> throw remoteSchemaRefusal(call, binding.label)
                        is CatalogBinding.Served -> throw servedNamespaceRefusal(call, binding.label)
                    }
                }
                delete {
                    val catalogs = selector.forCatalog(call, call.catalog())
                    call.respond(
                        catalogs.dropCatalog(
                            call.catalog(),
                            call.actorOrRefuse(call.request.queryParameters["author"]),
                            call.request.queryParameters["message"],
                        ).toDto(),
                    )
                }

                get("/storage-usage") {
                    val catalogs = selector.forCatalog(call, call.catalog())
                    // A footprint has no read snapshot: historical/dropped registrations
                    // remain tracked until their manifest rows are physically removed.
                    if (call.request.queryParameters.contains("snapshot") ||
                        call.request.queryParameters.contains("at_timestamp")
                    ) {
                        throw BadRequestException("storage-usage does not accept snapshot or at_timestamp")
                    }
                    call.respond(catalogs.storageUsage(call.catalog()).toDto())
                }

                route("/namespaces") {
                    get {
                        val catalog = call.catalog()
                        when (val binding = selector.resolve(call, catalog)) {
                            // Unreachable: this path names no namespace.
                            is CatalogBinding.RemoteSchema -> throw remoteSchemaRefusal(call, binding.label)
                            is CatalogBinding.Served -> throw servedNamespaceRefusal(call, binding.label)
                            is CatalogBinding.Local -> {
                                val catalogs = binding.store
                                // A scoped caller sees only the contained
                                // namespaces it may use (AuthPolicy.SCOPED_ROUTES);
                                // everyone else, everything.
                                val scoped = call.hoglakeAuth.callerOrNull?.takeIf { it.kind == Caller.Kind.SCOPED }
                                // A remote schema's name is never a local
                                // namespace: one of that name is left out, and
                                // the schemas the token allows follow, from
                                // configuration alone. No Host is asked, so its
                                // outage cannot fail the listing.
                                call.respond(
                                    catalogs.listNamespaces(
                                        catalog,
                                        call.longQuery("snapshot"),
                                        call.instantQuery("at_timestamp"),
                                    ).filter { ns ->
                                        !selector.isRemoteSchema(ns.name) &&
                                            (
                                                scoped == null ||
                                                    ns.containment?.let {
                                                        scoped.mayUseContained(
                                                            catalog,
                                                            it.field,
                                                            it.value,
                                                            it.org,
                                                            Scope.READ,
                                                        )
                                                    } == true
                                            )
                                    }.map { it.toDto() } +
                                        selector.visibleRemoteSchemas(call, catalog).map {
                                            NamespaceDto(name = it, remote = true)
                                        },
                                )
                            }
                        }
                    }
                    post {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        val req = call.receive<CreateNamespaceRequestDto>()
                        // Before the store: the only path that creates a namespace, on every backend.
                        reservedNamespaces.refuse(req.name)
                        val auth = call.hoglakeAuth
                        val verifiedOperator = auth.callerOrNull?.kind?.hasOperatorWriteAccess() == true
                        operatorTeamNamespaces.refuse(
                            call.catalog(),
                            req.name,
                            auth is AuthState.Off || verifiedOperator,
                        )
                        // The mark is the operator's alone (PUT .../containment is OPERATOR in AuthPolicy), and
                        // this route is WRITE, so the body decides.
                        val operator = auth.callerOrNull == null || verifiedOperator
                        if (req.containment != null && !operator) {
                            throw com.posthog.hoglake.model.HoglakeException.Forbidden(
                                "only an operator may create a namespace with a containment mark",
                            )
                        }
                        call.respond(
                            HttpStatusCode.Created,
                            catalogs.createNamespace(
                                call.catalog(),
                                req.name,
                                call.actorOrRefuse(req.author),
                                req.message,
                                req.containment?.let { NamespaceContainment(it.field, it.value, it.org) },
                            ).toDto(),
                        )
                    }
                    get("/{namespace}") {
                        when (val binding = selector.resolve(call, call.catalog())) {
                            is CatalogBinding.RemoteSchema -> binding.host.schemaNamespace(call, binding)
                            is CatalogBinding.Served -> {
                                if (call.isReadSession) requireReadSessionListingQuery(call)
                                call.respond(
                                    // No id: it is a counter of the shared source catalog.
                                    NamespaceDto(
                                        remote = true,
                                        name =
                                            binding.reader.namespace(
                                                call.longQuery("snapshot"),
                                                call.instantQuery("at_timestamp"),
                                            ).name,
                                    ),
                                )
                            }
                            is CatalogBinding.Local ->
                                call.respond(binding.store.getNamespace(call.catalog(), call.namespace()).toDto())
                        }
                    }
                    delete("/{namespace}") {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        call.respond(
                            catalogs.dropNamespace(
                                call.catalog(),
                                call.namespace(),
                                call.longQuery("expected_namespace_id"),
                                call.actorOrRefuse(call.request.queryParameters["author"]),
                                call.request.queryParameters["message"],
                                // Auth off, or an operator: a contained
                                // namespace may be dropped. A tenant may not.
                                mayDropContained =
                                    call.hoglakeAuth.callerOrNull?.kind?.hasOperatorWriteAccess() ?: true,
                            ).toDto(),
                        )
                    }
                    // Containment (V33): operator-only in AuthPolicy.
                    put("/{namespace}/containment") {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        val req = call.receive<NamespaceContainmentDto>()
                        call.respond(
                            catalogs.setNamespaceContainment(
                                call.catalog(),
                                call.namespace(),
                                NamespaceContainment(req.field, req.value, req.org),
                                call.actorOrRefuse(null),
                            ).toDto(),
                        )
                    }
                    delete("/{namespace}/containment") {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        call.respond(
                            catalogs.setNamespaceContainment(
                                call.catalog(),
                                call.namespace(),
                                null,
                                call.actorOrRefuse(null),
                            ).toDto(),
                        )
                    }
                    route("/{namespace}/tables") {
                        get {
                            when (val binding = selector.resolve(call, call.catalog())) {
                                is CatalogBinding.RemoteSchema -> binding.host.schemaTables(call, binding)
                                is CatalogBinding.Served -> {
                                    if (call.isReadSession) requireReadSessionListingQuery(call)
                                    val tables =
                                        binding.reader.tables(
                                            call.longQuery("snapshot"),
                                            call.instantQuery("at_timestamp"),
                                        )
                                    if (call.isReadSession) {
                                        // No totals: they are not computed from grant-checked files.
                                        call.respond(tables.map { it.toReadSessionDto() })
                                    } else {
                                        call.respond(tables.map { it.toDto() })
                                    }
                                }
                                is CatalogBinding.Local ->
                                    call.respond(
                                        binding.store.listTables(
                                            call.catalog(),
                                            call.namespace(),
                                            call.longQuery("snapshot"),
                                            call.instantQuery("at_timestamp"),
                                        ).map { it.toDto() },
                                    )
                            }
                        }
                        post {
                            val catalogs = selector.forCatalog(call, call.catalog())
                            val req = call.receive<CreateTableRequestDto>()
                            call.respond(
                                HttpStatusCode.Created,
                                catalogs.createTable(
                                    call.catalog(),
                                    call.namespace(),
                                    req.name,
                                    req.columns.map { it.toModel() },
                                    call.actorOrRefuse(req.author),
                                    req.message,
                                ).toDto(),
                            )
                        }

                        route("/{table}") {
                            get {
                                val catalog = call.catalog()
                                val namespace = call.namespace()
                                val table = call.table()
                                if (selector.isReadSessionTableRoute(call, catalog, namespace, table) &&
                                    ReadSessionProfile.matchesTable(
                                        call.request.httpMethod,
                                        call.attributes.getOrNull(RouteMatchKey),
                                    )
                                ) {
                                    handleScopedTableGet(call, selector, ReadSessionTarget(catalog, namespace, table))
                                    return@get
                                }
                                when (val binding = selector.resolve(call, call.catalog())) {
                                    is CatalogBinding.RemoteSchema ->
                                        binding.host.schemaTable(call, binding, call.table())
                                    // The one table answer that says remote: its
                                    // read_snapshot_id is the holding catalog's.
                                    is CatalogBinding.Served -> {
                                        val readSession = call.isReadSession
                                        val includeTotals =
                                            if (readSession) {
                                                requireReadSessionTableQuery(call)
                                            } else {
                                                true
                                            }
                                        val base =
                                            binding.reader.table(
                                                call.table(),
                                                call.longQuery("snapshot"),
                                                call.instantQuery("at_timestamp"),
                                                totals = !readSession && includeTotals,
                                            )
                                        var served = base.toDto().copy(remote = true)
                                        if (readSession) {
                                            served = served.withoutTotals()
                                            if (includeTotals) {
                                                val missing =
                                                    HoglakeException.NotFound(
                                                        "table '${call.namespace()}.${call.table()}' " +
                                                            "in catalog '${call.catalog()}'",
                                                    )
                                                val grants =
                                                    call.verifiedBackendAuthority?.storageGrants ?: throw missing
                                                val checkGrants: (List<com.posthog.hoglake.model.ScanFile>) -> Unit =
                                                    { files ->
                                                        for (file in files) {
                                                            val vector = file.deleteFile
                                                            if (!grants.allowsRemoteTargetObject(file.dataFile.path) ||
                                                                (
                                                                    vector != null &&
                                                                        !grants.allowsRemoteTargetObject(vector.path)
                                                                )
                                                            ) {
                                                                throw HoglakeException.Forbidden("access denied")
                                                            }
                                                        }
                                                    }
                                                val files =
                                                    binding.reader.scan(
                                                        call.table(),
                                                        base.readSnapshotId,
                                                        null,
                                                        columnStats = null,
                                                        splitOffsets = false,
                                                        validateFiles = checkGrants,
                                                        pageable = false,
                                                        expectedTableUuid = base.tableUuid,
                                                    )
                                                var recordCount = 0L
                                                var fileSizeBytes = 0L
                                                var deleteCount = 0L
                                                for (file in files) {
                                                    recordCount += file.dataFile.recordCount
                                                    fileSizeBytes += file.dataFile.fileSizeBytes
                                                    deleteCount += file.deleteFile?.deleteCount ?: 0L
                                                }
                                                served =
                                                    served.copy(
                                                        recordCount = recordCount,
                                                        fileCount = files.size.toLong(),
                                                        fileSizeBytes = fileSizeBytes,
                                                        deleteCount = deleteCount,
                                                    )
                                            }
                                        }
                                        call.respond(served)
                                    }
                                    is CatalogBinding.Local -> {
                                        val reqSnapshot = call.longQuery("snapshot")
                                        val reqAt = call.instantQuery("at_timestamp")
                                        // Defaults TRUE: the field set a
                                        // client already gets does not
                                        // shrink because a parameter was
                                        // added. `totals=false` is the
                                        // identity read (#232), which no
                                        // client in this tree sends yet —
                                        // see CatalogService.getTable.
                                        val wantTotals = call.boolQuery("totals") ?: true
                                        val info =
                                            if (call.isAppendTableCaller && wantTotals) {
                                                // Authorize the resolved table_uuid via a totals-free
                                                // identity read before computing table totals.
                                                val pinned =
                                                    call.resolveAppendTableSnapshot(
                                                        binding.store,
                                                        catalog,
                                                        namespace,
                                                        table,
                                                        reqSnapshot,
                                                        reqAt,
                                                    )
                                                // Keep unpinned reads unpinned so PostgreSQL uses fast
                                                // sampled totals instead of full time-travel aggregation;
                                                // requireAppendTableUuid below re-checks the returned UUID.
                                                val totalsSnapshot =
                                                    if (reqSnapshot == null && reqAt == null) null else pinned
                                                call.appendTableRead(catalog, namespace, table) {
                                                    binding.store.getTable(
                                                        catalog,
                                                        namespace,
                                                        table,
                                                        totalsSnapshot,
                                                        null,
                                                        totals = true,
                                                    )
                                                }
                                            } else {
                                                call.appendTableRead(catalog, namespace, table) {
                                                    binding.store.getTable(
                                                        catalog,
                                                        namespace,
                                                        table,
                                                        reqSnapshot,
                                                        reqAt,
                                                        totals = wantTotals,
                                                    )
                                                }
                                            }
                                        call.requireAppendTableUuid(catalog, namespace, table, info.tableUuid)
                                        call.respond(info.toDto())
                                    }
                                }
                            }
                            delete {
                                val catalogs = selector.forCatalog(call, call.catalog())
                                call.respond(
                                    catalogs.dropTable(
                                        call.catalog(),
                                        call.namespace(),
                                        call.table(),
                                        call.expectedTableUuid(),
                                        call.actorOrRefuse(call.request.queryParameters["author"]),
                                        call.request.queryParameters["message"],
                                    ).toDto(),
                                )
                            }
                            post("/truncate") {
                                val catalogs = selector.forCatalog(call, call.catalog())
                                val expected =
                                    call.expectedTableUuid()
                                        ?: throw BadRequestException("expected_table_uuid is required")
                                val body = call.receive<ByteArray>()
                                val req =
                                    if (body.isEmpty()) {
                                        OperationMetadataDto()
                                    } else {
                                        try {
                                            com.posthog.hoglake.wireObjectMapper().readValue(
                                                body,
                                                OperationMetadataDto::class.java,
                                            ) ?: throw BadRequestException("request body must be a JSON object")
                                        } catch (e: Exception) {
                                            throw BadRequestException("invalid operation metadata JSON", e)
                                        }
                                    }
                                call.respond(
                                    catalogs.truncateTable(
                                        call.catalog(),
                                        call.namespace(),
                                        call.table(),
                                        expected,
                                        call.actorOrRefuse(req.author),
                                        req.message,
                                    ).toDto(),
                                )
                            }
                            get("/files") {
                                val catalogs = selector.forCatalog(call, call.catalog())
                                val sort =
                                    call.request.queryParameters["sort"]?.let {
                                        FileRepo.FileSortColumn.fromWire(it)
                                            ?: throw BadRequestException(
                                                "query parameter 'sort' must be one of " +
                                                    FileRepo.FileSortColumn.entries.joinToString(", ") { c -> c.wire } +
                                                    ", got '$it'",
                                            )
                                    }
                                val desc =
                                    when (val o = call.request.queryParameters["order"]) {
                                        null, "asc" -> false
                                        "desc" -> true
                                        else ->
                                            throw BadRequestException(
                                                "query parameter 'order' must be 'asc' or 'desc', got '$o'",
                                            )
                                    }
                                // No 'limit' -> unbounded, the historical
                                // behavior every non-webui caller and the
                                // existing tests rely on. The webui always
                                // sends one.
                                val limit =
                                    call.intQuery("limit")?.also {
                                        if (it < 1) {
                                            throw BadRequestException(
                                                "query parameter 'limit' must be positive, got '$it'",
                                            )
                                        }
                                    }?.coerceAtMost(FILES_MAX_LIMIT)
                                val offset =
                                    call.intQuery("offset")?.also {
                                        if (it < 0) {
                                            throw BadRequestException(
                                                "query parameter 'offset' must be >= 0, got '$it'",
                                            )
                                        }
                                    } ?: 0
                                // partition=key_index:value, repeatable. The
                                // value is the stored, transformed string the
                                // caller got from /partitions/values, so the
                                // match is plain string equality — the server
                                // never encodes. Multiple params AND together.
                                val partitionFilter =
                                    call.request.queryParameters.getAll("partition")
                                        ?.associate { param ->
                                            val (k, v) =
                                                param.split(":", limit = 2).also {
                                                    if (it.size != 2) {
                                                        throw BadRequestException(
                                                            "query parameter 'partition' must be " +
                                                                "key_index:value, got '$param'",
                                                        )
                                                    }
                                                }
                                            val keyIndex =
                                                k.toIntOrNull()
                                                    ?: throw BadRequestException(
                                                        "partition key_index must be a non-negative integer, got '$k'",
                                                    )
                                            if (keyIndex < 0) {
                                                throw BadRequestException(
                                                    "partition key_index must be a non-negative integer, got '$k'",
                                                )
                                            }
                                            keyIndex to v
                                        } ?: emptyMap()
                                val catalog = call.catalog()
                                val namespace = call.namespace()
                                val table = call.table()
                                val reqSnapshot = call.longQuery("snapshot")
                                val reqAt = call.instantQuery("at_timestamp")
                                val pinnedSnapshot =
                                    call.resolveAppendTableSnapshot(
                                        catalogs,
                                        catalog,
                                        namespace,
                                        table,
                                        reqSnapshot,
                                        reqAt,
                                    )
                                call.respond(
                                    catalogs.listFiles(
                                        catalog,
                                        namespace,
                                        table,
                                        pinnedSnapshot,
                                        if (call.isAppendTableCaller) null else reqAt,
                                        sort = sort,
                                        desc = desc,
                                        limit = limit,
                                        offset = offset,
                                        partitionFilter = partitionFilter,
                                    ).map { it.toDto() },
                                )
                            }
                            get("/partitions/values") {
                                val catalog = call.catalog()
                                val namespace = call.namespace()
                                val table = call.table()
                                val catalogs = selector.forCatalog(call, catalog)
                                val reqSnapshot = call.longQuery("snapshot")
                                val reqAt = call.instantQuery("at_timestamp")
                                val pinnedSnapshot =
                                    call.resolveAppendTableSnapshot(
                                        catalogs,
                                        catalog,
                                        namespace,
                                        table,
                                        reqSnapshot,
                                        reqAt,
                                    )
                                call.respond(
                                    catalogs.partitionValues(
                                        catalog,
                                        namespace,
                                        table,
                                        pinnedSnapshot,
                                        if (call.isAppendTableCaller) null else reqAt,
                                    ).toDto(),
                                )
                            }
                            get("/files/{fileId}/stats") {
                                val catalog = call.catalog()
                                val namespace = call.namespace()
                                val table = call.table()
                                val catalogs = selector.forCatalog(call, catalog)
                                val reqSnapshot = call.longQuery("snapshot")
                                val reqAt = call.instantQuery("at_timestamp")
                                val pinnedSnapshot =
                                    call.resolveAppendTableSnapshot(
                                        catalogs,
                                        catalog,
                                        namespace,
                                        table,
                                        reqSnapshot,
                                        reqAt,
                                    )
                                call.respond(
                                    catalogs.fileStats(
                                        catalog,
                                        namespace,
                                        table,
                                        call.longPath("fileId"),
                                        pinnedSnapshot,
                                        if (call.isAppendTableCaller) null else reqAt,
                                    ).toDto(),
                                )
                            }
                            get("/changes") {
                                val catalog = call.catalog()
                                val namespace = call.namespace()
                                val table = call.table()
                                val catalogs = selector.forCatalog(call, catalog)
                                val from =
                                    call.longQuery("from_snapshot")
                                        ?: throw BadRequestException(
                                            "missing required query parameter 'from_snapshot'",
                                        )
                                val toSnapshot =
                                    call.resolveAppendTableSnapshot(
                                        catalogs,
                                        catalog,
                                        namespace,
                                        table,
                                        call.longQuery("to_snapshot"),
                                    )
                                call.respond(
                                    catalogs.changes(
                                        catalog,
                                        namespace,
                                        table,
                                        from,
                                        toSnapshot,
                                    ).toDto(),
                                )
                            }
                        }
                    }
                }

                get("/snapshots/resolve") {
                    val catalogs = selector.forCatalog(call, call.catalog())
                    val at =
                        call.instantQuery("at_timestamp")
                            ?: throw BadRequestException("query parameter 'at_timestamp' is required")
                    call.respond(catalogs.resolveSnapshot(call.catalog(), at).toDto())
                }

                get("/snapshots") {
                    val catalogs = selector.forCatalog(call, call.catalog())
                    val after = call.longQuery("after") ?: 0L
                    val before = call.longQuery("before")
                    val limit = (call.intQuery("limit") ?: 1000).coerceAtMost(10_000)
                    val (page, hasMore) =
                        catalogs.listSnapshots(call.catalog(), after, limit, before)
                    call.respond(SnapshotPageDto(page.map { it.toDto() }, hasMore))
                }

                // Dedicated endpoint prevents old servers silently ignoring the
                // new request key and degrading retries to at-least-once.
                post("/commit/prepared") {
                    val catalog = call.catalog()
                    val commits = selector.forCatalog(call, catalog)
                    val req = call.receiveCommit()
                    if (req.idempotencyKey == null) {
                        throw com.posthog.hoglake.model.HoglakeException.Validation("idempotency_key is required")
                    }
                    val res =
                        call.auditAppendValidation(catalog) {
                            commits.commit(
                                catalog,
                                req.toModel(),
                                call.request.userAgent(),
                                allowedAppendTableUuids = call.appendAllowedTables(catalog),
                            )
                        }
                    call.respond(res.toDto())
                }

                // Ends whole live files and appends in ONE snapshot. A dedicated
                // endpoint, so an older server answers 404 instead of ignoring
                // `file_ends` and publishing only the appends (a doubled day).
                post("/commit/replacements/prepared") {
                    val commits = selector.forCatalog(call, call.catalog())
                    val req = call.receiveReplacement()
                    if (req.deletes.isNotEmpty() || req.requireUnchangedTables == true) {
                        throw BadRequestException(
                            "a replacement cannot carry deletes or require_unchanged_tables",
                        )
                    }
                    if (req.idempotencyKey == null || req.readSnapshot == null || req.fileEnds.isNullOrEmpty()) {
                        throw com.posthog.hoglake.model.HoglakeException.Validation(
                            "a replacement requires idempotency_key, read_snapshot and file_ends",
                        )
                    }
                    call.respond(
                        commits.commit(call.catalog(), req.toModel(), call.request.userAgent()).toDto(),
                    )
                }

                // Distinct endpoint fences replicas that predate the DELETE contract.
                post("/commit/deletes/prepared") {
                    val commits = selector.forCatalog(call, call.catalog())
                    val req = call.receiveCommit()
                    if (req.idempotencyKey == null || req.readSnapshot == null || req.appends.isNotEmpty() ||
                        req.deletes.isEmpty() || req.deletes.any { it.expectedTableUuid == null }
                    ) {
                        throw com.posthog.hoglake.model.HoglakeException.Validation(
                            "prepared DELETE requires idempotency_key, read_snapshot, guarded deletes and no appends",
                        )
                    }
                    call.respond(
                        commits.commit(
                            call.catalog(),
                            req.toModel(allowEmptyDeletes = true),
                            call.request.userAgent(),
                        ).toDto(),
                    )
                }

                // A separate endpoint fences old replicas and includes the stronger
                // conflict contract in the durable full-payload receipt.
                post("/commit/mutations/prepared") {
                    val commits = selector.forCatalog(call, call.catalog())
                    val req = call.receiveCommit()
                    if (req.idempotencyKey == null || req.readSnapshot == null || req.deletes.isEmpty() ||
                        req.deletes.any { it.expectedTableUuid == null } ||
                        req.appends.any { it.expectedTableUuid == null }
                    ) {
                        throw com.posthog.hoglake.model.HoglakeException.Validation(
                            "prepared mutation requires idempotency_key, read_snapshot and guarded target tables",
                        )
                    }
                    call.respond(
                        commits.commit(
                            call.catalog(),
                            req.toModel(allowEmptyDeletes = true).copy(requireUnchangedTables = true),
                            call.request.userAgent(),
                        ).toDto(),
                    )
                }

                post("/commit/uploads") {
                    val commits = selector.forCatalog(call, call.catalog())
                    val req = call.receiveCommit()
                    if (req.idempotencyKey == null || req.readSnapshot == null ||
                        req.appends.any { it.expectedTableUuid == null } ||
                        req.deletes.any { it.expectedTableUuid == null }
                    ) {
                        throw com.posthog.hoglake.model.HoglakeException.Validation(
                            "claimed uploads require a guarded idempotent commit",
                        )
                    }
                    call.respond(
                        commits.commit(
                            call.catalog(),
                            req.toModel(allowEmptyDeletes = true)
                                .copy(requireUnchangedTables = req.deletes.isNotEmpty()),
                            call.request.userAgent(),
                        ).toDto(),
                    )
                }

                // requireUnchangedTables is unconditional here because the
                // transaction contract demands it, but it binds only the
                // DELETE targets (CommitService.checkConflicts): an
                // append-only transaction keeps the ordinary DDL-only
                // conflict rule and does not 409 on a concurrent INSERT.
                post("/commit/transaction") {
                    val commits = selector.forCatalog(call, call.catalog())
                    val req = call.receiveCommit()
                    if (req.idempotencyKey == null || req.readSnapshot == null ||
                        req.appends.any { it.expectedTableUuid == null } ||
                        req.deletes.any { it.expectedTableUuid == null }
                    ) {
                        throw com.posthog.hoglake.model.HoglakeException.Validation(
                            "transaction requires idempotency_key, read_snapshot and guarded targets",
                        )
                    }
                    call.respond(
                        commits.commit(
                            call.catalog(),
                            req.toModel(allowEmptyDeletes = true)
                                .copy(requireUnchangedTables = true, allowPendingDeletes = true),
                            call.request.userAgent(),
                        ).toDto(),
                    )
                }

                get("/commit/receipts/{operation}") {
                    val commits = selector.forCatalog(call, call.catalog())
                    val operation =
                        try {
                            UUID.fromString(call.pathParam("operation"))
                        } catch (_: IllegalArgumentException) {
                            throw BadRequestException("invalid operation UUID")
                        }
                    val receipt = commits.receipt(call.catalog(), operation)
                    call.respond(
                        CommitReceiptDto(operation, receipt.snapshotId, receipt.schemaVersion, receipt.endedFiles),
                    )
                }

                post("/commit") {
                    val catalog = call.catalog()
                    val commits = selector.forCatalog(call, catalog)
                    val req = call.receiveCommit()
                    val res =
                        call.auditAppendValidation(catalog) {
                            commits.commit(
                                catalog,
                                req.toModel(),
                                call.request.userAgent(),
                                allowedAppendTableUuids = call.appendAllowedTables(catalog),
                            )
                        }
                    call.respond(res.toDto())
                }

                get("/consumers") {
                    val catalogs = selector.forCatalog(call, call.catalog())
                    // An offset on a table of a namespace a remote schema
                    // hides is not listed: its row would name the namespace.
                    call.respond(
                        catalogs.listConsumers(call.catalog())
                            .filterNot { it.namespace?.let(selector::isRemoteSchema) == true }
                            .toConsumerListDto(),
                    )
                }

                route("/consumers/{consumer}/offsets") {
                    get {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        val hidden = selector.hiddenTables(catalogs, call.catalog())
                        call.respond(
                            catalogs.listOffsets(call.catalog(), call.consumer())
                                .filterNot { it.tableUuid in hidden }
                                .map { it.toDto() },
                        )
                    }
                    get("/{tableUuid}") {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        val tableUuid = call.uuidPath("tableUuid")
                        call.refuseHiddenTable(selector, catalogs, tableUuid) {
                            HoglakeException.NotFound(
                                "no offset for consumer '${call.consumer()}' on table $tableUuid " +
                                    "in catalog '${call.catalog()}'",
                            )
                        }
                        call.respond(catalogs.getOffset(call.catalog(), call.consumer(), tableUuid).toDto())
                    }
                    put("/{tableUuid}") {
                        val catalogs = selector.forCatalog(call, call.catalog())
                        val tableUuid = call.uuidPath("tableUuid")
                        val req = call.receive<CommitOffsetRequestDto>()
                        call.refuseHiddenTable(selector, catalogs, tableUuid) {
                            HoglakeException.Validation("unknown table_uuid $tableUuid in catalog '${call.catalog()}'")
                        }
                        call.respond(
                            catalogs.commitOffset(
                                call.catalog(),
                                call.consumer(),
                                tableUuid,
                                req.snapshotId,
                            ).toDto(),
                        )
                    }
                }
            }
        }
    }
}

/**
 * Refuse a request that addresses, by UUID alone, a table of a namespace a
 * remote schema hides, as a request naming that namespace is refused
 * ([CatalogStoreSelector.refuseRemoteSchemas]). The request named no
 * namespace, so where that answer is "no such namespace" the caller gets
 * [unknown] instead: what this route answers for a UUID the catalog does
 * not have, in the stores' own words. A no-op, with nothing read, on a
 * server that configures no remote schema.
 */
private fun ApplicationCall.refuseHiddenTable(
    selector: CatalogStoreSelector,
    catalogs: CatalogStore,
    tableUuid: UUID,
    unknown: () -> HoglakeException,
) {
    val namespace = selector.hiddenTables(catalogs, catalog())[tableUuid] ?: return
    try {
        selector.refuseRemoteSchemas(this, catalog(), listOf(namespace))
    } catch (_: HoglakeException.NotFound) {
        throw unknown()
    }
}

/**
 * GET .../tables/{table}/scan?snapshot= — read planning (openapi
 * planScan): data files paired with their visible deletion vectors, and
 * with `include=column_stats` each provided file's column statistics
 * (narrowed by `stats_fields`), with `include=split_offsets` each file's
 * stored row-group start offsets. Installed separately so App.kt wires
 * it with its own CatalogStore.
 */
fun Application.installScanRoutes(selector: CatalogStoreSelector) {
    routing {
        // The local-only pinned scan: only the typed scan that the auth plugin selected. It never relays.
        get("$LOCAL_ONLY_TABLE_ROUTE/scan") {
            val target = call.localOnlyTarget(ReadSessionProfile::matchesScan)
            handleScopedScanGet(call, selector, target, ReadSessionProfile.LOCAL_ONLY_PREFIX)
        }
        get("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/scan") {
            val catalog = call.catalog()
            val namespace = call.namespace()
            val table = call.table()
            if (selector.isReadSessionTableRoute(call, catalog, namespace, table) &&
                ReadSessionProfile.matchesScan(call.request.httpMethod, call.attributes.getOrNull(RouteMatchKey))
            ) {
                handleScopedScanGet(call, selector, ReadSessionTarget(catalog, namespace, table))
                return@get
            }
            // getAll, joined: Parameters[...] is only the FIRST occurrence,
            // so a repeated `stats_fields=3&stats_fields=7` would silently
            // drop field 7's bounds and a second, misspelt `include` would
            // be ignored rather than refused.

            fun joined(name: String) = call.request.queryParameters.getAll(name)?.joinToString(",")
            // A remote schema's scan is relayed as it came (plan row 1.3c):
            // the Host parses it, plans the scoped scan and applies its caps.
            // A dedicated read session's raw query is validated here first so
            // the relay's query re-encoding cannot normalize `%2C` or drop
            // route-named parameters before the Host sees them.
            selector.remoteSchema(call, call.catalog())?.let { schema ->
                if (call.isReadSession) {
                    try {
                        parseServedReadSessionScanCall(call)
                    } catch (e: Throwable) {
                        call.response.headers.append(HttpHeaders.CacheControl, "no-store")
                        throw e
                    }
                }
                return@get schema.host.schemaScan(call, schema, call.table())
            }
            if (call.isReadSession) {
                handleServedReadSessionScan(call, selector)
                return@get
            }
            val request = parseScanRequest(joined("include"), joined("stats_fields"))
            val files =
                when (val binding = selector.resolve(call, call.catalog())) {
                    is CatalogBinding.RemoteSchema ->
                        error("a remote binding is relayed before the scan is parsed")
                    is CatalogBinding.Local -> {
                        val reqSnapshot = call.longQuery("snapshot")
                        val reqAt = call.instantQuery("at_timestamp")
                        val pinnedSnapshot =
                            call.resolveAppendTableSnapshot(
                                binding.store,
                                catalog,
                                namespace,
                                table,
                                reqSnapshot,
                                reqAt,
                            )
                        binding.store.planScan(
                            catalog,
                            namespace,
                            table,
                            pinnedSnapshot,
                            if (call.isAppendTableCaller) null else reqAt,
                            columnStats = request.columnStats,
                            splitOffsets = request.splitOffsets,
                        )
                    }
                    is CatalogBinding.Served ->
                        binding.reader.scan(
                            call.table(),
                            call.longQuery("snapshot"),
                            call.instantQuery("at_timestamp"),
                            columnStats = request.columnStats,
                            splitOffsets = request.splitOffsets,
                        )
                }
            Metrics.scanServed("unpaged", files.size)
            call.respond(files.map { it.toDto() })
        }
        // The paged plan (openapi planScanPages). A read session's token is verified
        // only on the unpaged scan's path (ReadSessionProfile), never here.
        get("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/scan/pages") {
            fun joined(name: String) = call.request.queryParameters.getAll(name)?.joinToString(",")
            selector.remoteSchema(call, call.catalog())?.let { schema ->
                return@get schema.host.schemaScanPages(call, schema, call.table())
            }
            val request = parseScanRequest(joined("include"), joined("stats_fields"))
            val snapshot = call.longQuery("snapshot")
            val atTimestamp = call.instantQuery("at_timestamp")
            val partitionFilter = parseScanPartitionFilter(call.request.queryParameters.getAll("partition"))
            val minBeginSnapshot = parseMinBeginSnapshot(call.request.queryParameters.getAll("min_begin_snapshot"))
            var token: ScanPageToken? = null
            val page =
                try {
                    val paging =
                        parseScanPaging(
                            call.request.queryParameters.getAll("page_size"),
                            call.request.queryParameters.getAll("page_token"),
                        )
                    token = paging.token
                    if (token != null && atTimestamp != null) {
                        throw BadRequestException(
                            "at_timestamp cannot be sent with page_token; the token pins the snapshot",
                        )
                    }
                    if (token != null && snapshot != null && snapshot != token.snapshot) {
                        throw HoglakeException.ScanPageTokenInvalid(
                            "mismatch",
                            "snapshot $snapshot is not the snapshot of page_token; plan again from the first page",
                        )
                    }
                    planPage(
                        call,
                        selector,
                        token?.snapshot ?: snapshot,
                        atTimestamp,
                        request,
                        paging,
                        partitionFilter,
                        minBeginSnapshot,
                    )
                } catch (e: HoglakeException.ScanPageTokenInvalid) {
                    Metrics.scanPageTokenRefused(e.reason)
                    throw e
                } catch (e: HoglakeException.Expired) {
                    // A continuation's 410 is the pinned snapshot expiring between pages.
                    if (token != null) Metrics.scanPageTokenRefused("expired")
                    throw e
                }
            Metrics.scanServed(if (token == null) "first" else "continuation", page.files.size)
            call.respond(page.toDto())
        }
    }
}

/** One page of the paged plan, from the catalog's local store or its served namespace. */
private fun planPage(
    call: ApplicationCall,
    selector: CatalogStoreSelector,
    readAt: Long?,
    atTimestamp: Instant?,
    request: ScanRequest,
    paging: ScanPaging,
    partitionFilter: Map<Int, String>,
    minBeginSnapshot: Long?,
) = when (val binding = selector.resolve(call, call.catalog())) {
    is CatalogBinding.RemoteSchema ->
        error("a remote binding is relayed before the scan is parsed")
    is CatalogBinding.Local ->
        binding.store.planScanPage(
            call.catalog(),
            call.namespace(),
            call.table(),
            readAt,
            atTimestamp,
            columnStats = request.columnStats,
            splitOffsets = request.splitOffsets,
            paging = paging,
            partitionFilter = partitionFilter,
            minBeginSnapshot = minBeginSnapshot,
        )
    is CatalogBinding.Served ->
        binding.reader.scanPage(
            call.table(),
            readAt,
            atTimestamp,
            columnStats = request.columnStats,
            splitOffsets = request.splitOffsets,
            paging = paging,
            partitionFilter = partitionFilter,
            minBeginSnapshot = minBeginSnapshot,
        )
}

/**
 * Repeatable `partition=key_index:value` for GET .../scan/pages. Each
 * `key_index` is a non-negative ASCII integer and may appear at most once;
 * values are plain stored partition strings (may be empty or contain colons).
 */
internal fun parseScanPartitionFilter(params: List<String>?): Map<Int, String> {
    if (params.isNullOrEmpty()) return emptyMap()
    val out = LinkedHashMap<Int, String>(params.size)
    for (param in params) {
        val parts = param.split(":", limit = 2)
        if (parts.size != 2) {
            throw BadRequestException("query parameter 'partition' must be key_index:value, got '$param'")
        }
        val rawKey = parts[0]
        val keyIndex =
            rawKey.takeIf { it.isNotEmpty() && it.all { c -> c in '0'..'9' } }?.toIntOrNull()
                ?: throw BadRequestException(
                    "partition key_index must be a non-negative integer, got '$rawKey'",
                )
        if (out.put(keyIndex, parts[1]) != null) {
            throw BadRequestException("duplicate partition key_index $keyIndex")
        }
    }
    return out
}

/**
 * `min_begin_snapshot` for GET .../scan/pages: sent at most once, canonical
 * non-negative ASCII decimal int64 (`0..Long.MAX_VALUE`).
 */
internal fun parseMinBeginSnapshot(values: List<String>?): Long? {
    if (values.isNullOrEmpty()) return null
    if (values.size > 1) throw BadRequestException("min_begin_snapshot may be sent at most once")
    val raw = values.single()
    return raw.takeIf { it.isNotEmpty() && it.all { c -> c in '0'..'9' } }?.toLongOrNull()
        ?: throw BadRequestException("query parameter 'min_begin_snapshot' must be a non-negative integer")
}

/**
 * `page_size` and `page_token` of GET .../scan/pages. Each at most once:
 * a repeated one is refused rather than read at its first occurrence.
 * `page_size` is decimal digits only, in 1..[ScanPageLimits.MAX_PAGE_SIZE_CEILING];
 * a server serves at most its configured maximum per page whatever is
 * asked. A token that does not parse is 400 `bad_request`.
 */
internal fun parseScanPaging(
    pageSizes: List<String>?,
    pageTokens: List<String>?,
): ScanPaging {
    if ((pageSizes?.size ?: 0) > 1) throw BadRequestException("page_size may be sent at most once")
    if ((pageTokens?.size ?: 0) > 1) throw BadRequestException("page_token may be sent at most once")
    val pageSize =
        pageSizes?.single()?.let { raw ->
            raw.takeIf { it.isNotEmpty() && it.all { c -> c in '0'..'9' } && it.length <= 5 }?.toInt()
                ?.takeIf { it in 1..ScanPageLimits.MAX_PAGE_SIZE_CEILING }
                ?: throw BadRequestException(
                    "page_size must be an integer in 1..${ScanPageLimits.MAX_PAGE_SIZE_CEILING}",
                )
        }
    return ScanPaging(pageSize, pageTokens?.single()?.let(ScanPageToken::parse))
}

/**
 * The `include` values GET .../scan understands. Each names one optional
 * PART of the plan, and each part is a property that ONLY the scan plan
 * carries (the files listing and the changefeed never do):
 * `column_stats` attaches DataFile.column_stats, `split_offsets`
 * attaches DataFile.split_offsets.
 */
internal val SCAN_INCLUDES = setOf("column_stats", "split_offsets")

/**
 * The optional parts one GET .../scan asked for: column statistics
 * (null when not asked) and row-group split offsets.
 */
internal data class ScanRequest(
    val columnStats: ScanService.ColumnStatsRequest?,
    val splitOffsets: Boolean,
)

/**
 * Most DISTINCT values `include` may name.
 *
 * The parameter names optional PARTS of the plan and there are two of
 * them, so sixteen is already ample headroom. The
 * cap exists because the unknown-value refusal ECHOES what it did not
 * recognise: without a bound, sixteen hundred misspellings produce
 * sixteen hundred quoted tokens in a 422 body. [Identifiers.cap]
 * bounds each token's LENGTH; this bounds their COUNT, and a message
 * needs both.
 *
 * DISTINCT is the whole of it. `explode: true` makes repetition the
 * CANONICAL encoding of this parameter — `include=column_stats&include=column_stats`
 * is what a generated client emits for a two-element list, and the
 * route joins occurrences before the parse — so a cap counting raw
 * tokens refuses a request that names one legal value seventeen times.
 * The count that can hurt a reader is how many DIFFERENT values come
 * back in the message, which is what this bounds. [MAX_RAW_SCAN_TOKENS]
 * is the separate, generous guard on the work done BEFORE the dedupe.
 */
internal const val MAX_SCAN_INCLUDES = 16

/**
 * Most field ids `stats_fields` may name.
 *
 * [ColumnTrees.MAX_COLUMN_NODES] itself, not a copy of its value: a
 * request may legitimately name every column node a table is allowed to
 * have, and nothing beyond that can resolve to anything. Restating the
 * number would let the two drift apart silently, with the parser
 * refusing ids the DDL had just allowed.
 */
internal const val MAX_STATS_FIELDS = ColumnTrees.MAX_COLUMN_NODES

/**
 * The raw-token guard both parameters share, applied BEFORE the
 * dedupe: ten times the larger of the two distinct-value caps.
 *
 * The caps above are on DISTINCT values, which is the number that
 * reaches a message or a query, and a distinct count cannot be taken
 * without building the set first. This bounds that work. Ten times, and
 * not the cap itself, because repetition is the canonical encoding
 * under `explode: true`: a client sending each of ten thousand field
 * ids as its own occurrence is well behaved, and even a client that
 * sends each of them twice is only careless. A hundred thousand tokens
 * is nobody's list.
 */
internal const val MAX_RAW_SCAN_TOKENS = 10 * ColumnTrees.MAX_COLUMN_NODES

/**
 * `include` and `stats_fields` as a scan's stats request, or null when
 * none was asked for.
 *
 * THE LINE BETWEEN 400 AND 422 is whether the VALUE is well formed.
 * Malformed values are 400s (BadRequestException) on both parameters
 * and for the same reasons: an empty token, a non-integer field id, too
 * many of either. Well-formed but unusable ones are 422s (Validation):
 * an `include` value the server does not know — refused rather than
 * ignored, so a caller misspelling it cannot mistake "no stats" for
 * "nothing to prune" — and `stats_fields` without `include=column_stats`,
 * which would otherwise silently return no statistics at all.
 *
 * `include=` and `stats_fields=` therefore answer the SAME status. They
 * did not: an empty `include` used to reach the unknown-value arm and
 * answer 422 while an empty `stats_fields` answered 400, so one caller
 * sending both empty got two different verdicts on one mistake.
 *
 * Both parameters UNION across repeated occurrences (the route joins
 * them with commas before calling this), so `stats_fields=3&stats_fields=7`
 * asks for both columns rather than silently dropping the second.
 */
internal fun parseScanStatsRequest(
    include: String?,
    statsFields: String?,
): ScanService.ColumnStatsRequest? = parseScanRequest(include, statsFields).columnStats

/**
 * `include` and `stats_fields` as the whole of a scan's optional parts:
 * [parseScanStatsRequest]'s rules for the statistics, plus whether
 * `split_offsets` was named. The two values combine freely
 * (`include=column_stats,split_offsets`); `stats_fields` narrows the
 * statistics only, so it still requires `column_stats` and naming only
 * `split_offsets` beside it is the same 422.
 */
internal fun parseScanRequest(
    include: String?,
    statsFields: String?,
): ScanRequest {
    val includes = include?.let { parseScanIncludes(it) } ?: emptySet()
    val fieldIds = statsFields?.let { parseStatsFields(it) }
    val splitOffsets = "split_offsets" in includes
    if ("column_stats" !in includes) {
        if (fieldIds != null) {
            throw HoglakeException.Validation("stats_fields requires include=column_stats")
        }
        return ScanRequest(columnStats = null, splitOffsets = splitOffsets)
    }
    return ScanRequest(ScanService.ColumnStatsRequest(fieldIds), splitOffsets)
}

/**
 * Split one of the two parameters into raw tokens, bounded by
 * [MAX_RAW_SCAN_TOKENS].
 *
 * The guard is on the SPLIT, before anything is trimmed or deduped,
 * because that is the only work whose size the caller controls
 * directly. Everything after it counts distinct values.
 */
private fun scanTokens(
    name: String,
    raw: String,
): List<String> {
    val parts = raw.split(',')
    if (parts.size > MAX_RAW_SCAN_TOKENS) {
        throw BadRequestException(
            "query parameter '$name' carries more than $MAX_RAW_SCAN_TOKENS values",
        )
    }
    return parts
}

/** `include`: a comma-separated list of non-empty known part names. */
internal fun parseScanIncludes(raw: String): Set<String> {
    val values = scanTokens("include", raw).map { it.trim() }.toSet()
    if (values.any { it.isEmpty() }) {
        throw BadRequestException(
            "query parameter 'include' must be a comma-separated list of non-empty values; " +
                "supported: ${SCAN_INCLUDES.sorted().joinToString()}",
        )
    }
    // DISTINCT values, after the dedupe: under `explode: true` a client
    // repeating one legal value is sending a list of one, and refusing
    // it would refuse the parameter's own canonical encoding.
    if (values.size > MAX_SCAN_INCLUDES) {
        throw BadRequestException("query parameter 'include' names more than $MAX_SCAN_INCLUDES distinct values")
    }
    val unknown = values - SCAN_INCLUDES
    if (unknown.isNotEmpty()) {
        throw HoglakeException.Validation(
            "include: unknown value(s) ${unknown.sorted().joinToString { "'${Identifiers.cap(it)}'" }}; " +
                "supported: ${SCAN_INCLUDES.sorted().joinToString()}",
        )
    }
    return values
}

/** `stats_fields`: a non-empty comma-separated list of int64 field ids. */
internal fun parseStatsFields(raw: String): Set<Long> {
    val ids =
        scanTokens("stats_fields", raw).map { part ->
            part.trim().toLongOrNull()
                ?: throw BadRequestException(
                    "query parameter 'stats_fields' must be a comma-separated list of integer field ids",
                )
        }.toSet()
    // Again DISTINCT: the cap is [ColumnTrees.MAX_COLUMN_NODES] because
    // that is how many field ids a legal table can HAVE, and a caller
    // naming one id ten thousand times has named one column.
    if (ids.size > MAX_STATS_FIELDS) {
        throw BadRequestException(
            "query parameter 'stats_fields' names more than $MAX_STATS_FIELDS distinct field ids",
        )
    }
    return ids
}

// ---- parameter helpers ---------------------------------------------------
// internal (not private): ViewRoutes.kt shares them.

/**
 * A route value: the `{name}` segment of the path this call matched. Route
 * values come from the path only, the same path the route table reads
 * (auth/AuthPolicy.kt). The call's merged parameters also hold the query
 * string's, so no handler reads a route value from them; a query value is
 * read from `request.queryParameters`. RoutePathValuesTest holds every file
 * under `api/` to this.
 */
internal fun ApplicationCall.pathParam(name: String): String =
    pathValues()[name] ?: throw BadRequestException("missing path parameter '$name'")

/** The matched route's path parameters; only a call inside a route handler has them. */
private fun ApplicationCall.pathValues(): Parameters =
    when (this) {
        is RoutingCall -> pathParameters
        is RoutingPipelineCall -> pathParameters
        else -> error("a route value was read outside a route handler")
    }

internal fun ApplicationCall.catalog() = pathParam("catalog")

internal fun ApplicationCall.namespace() = pathParam("namespace")

internal fun ApplicationCall.table() = pathParam("table")

private fun ApplicationCall.consumer() = pathParam("consumer")

private fun ApplicationCall.longPath(name: String): Long {
    val raw = pathParam(name)
    return raw.toLongOrNull()
        ?: throw BadRequestException("path parameter '$name' must be an integer, got '$raw'")
}

private fun ApplicationCall.uuidPath(name: String): UUID {
    val raw = pathParam(name)
    return try {
        UUID.fromString(raw)
    } catch (_: IllegalArgumentException) {
        throw BadRequestException("path parameter '$name' must be a UUID, got '$raw'")
    }
}

/** Hard cap on a single file page, matching the snapshots endpoint's cap. */
private const val FILES_MAX_LIMIT = 10_000

internal fun ApplicationCall.longQuery(name: String): Long? =
    request.queryParameters[name]?.let { parseLongQuery(name, it) }

internal fun parseLongQuery(
    name: String,
    raw: String,
): Long = raw.toLongOrNull() ?: throw BadRequestException("query parameter '$name' must be an integer")

/**
 * Boolean query parameter: exactly `true` or `false`, anything else a
 * 400. Null when absent, so a caller can tell "not asked" from "asked
 * for false" and supply its own default.
 *
 * STRICT ON PURPOSE. `toBooleanStrictOrNull` rather than
 * `toBoolean`, which maps every unrecognized string — `"0"`, `"no"`,
 * `"False "`, a typo — to FALSE. On `?totals=` that would silently
 * suppress the totals for a caller that asked for something else, and
 * the caller would read the absent fields as "not yet sampled" and
 * believe the server.
 */
internal fun ApplicationCall.boolQuery(name: String): Boolean? =
    request.queryParameters[name]?.let {
        it.toBooleanStrictOrNull()
            ?: throw BadRequestException("query parameter '$name' must be 'true' or 'false', got '$it'")
    }

internal fun ApplicationCall.intQuery(name: String): Int? =
    request.queryParameters[name]?.let {
        it.toIntOrNull()
            ?: throw BadRequestException("query parameter '$name' must be an integer, got '$it'")
    }

/** ISO-8601 instant query parameter (e.g. 2026-09-04T12:00:00Z); unparseable -> 400. */
private fun ApplicationCall.instantQuery(name: String): Instant? =
    request.queryParameters[name]?.let {
        try {
            Instant.parse(it)
        } catch (_: DateTimeParseException) {
            throw BadRequestException(
                "query parameter '$name' must be an ISO-8601 instant, got '$it'",
            )
        }
    }

/** Optional on legacy DDL endpoints; mandatory for truncate. */
internal fun ApplicationCall.expectedTableUuid(): UUID? {
    val raw = request.queryParameters["expected_table_uuid"] ?: return null
    return parseExpectedTableUuid(raw)
}

internal fun parseExpectedTableUuid(raw: String): UUID =
    try {
        UUID.fromString(raw)
    } catch (_: IllegalArgumentException) {
        throw BadRequestException("expected_table_uuid must be a UUID")
    }

/**
 * Every commit route reads its body through here, so the snapshot's `author`
 * is decided by the same rule as every other write ([resolveActor]). Under
 * auth, a tenant's commit is recorded as its own subject, or `<user> via
 * <subject>` for a delegating client, and naming anyone else is refused. A
 * commit route that read the body directly would take its `author` as given:
 * `CommitAttributionTest` fails if one does.
 *
 * A scoped caller is held here to the namespaces the body names, before the
 * commit runs and before a receipt can replay (ScopedWrites.kt).
 */
internal suspend fun ApplicationCall.receiveCommit(): CommitRequestDto =
    receive<CommitRequestDto>().attributed(hoglakeAuth).also { req ->
        requireScopedNamespaces(catalog(), req.appends.map { it.namespace } + req.deletes.map { it.namespace })
        requireAppendCommitBody(catalog(), req)
    }

private inline fun <T> ApplicationCall.auditAppendValidation(
    catalog: String,
    block: () -> T,
): T =
    try {
        block()
    } catch (e: HoglakeException.Validation) {
        e.auditAt?.let { auditAppendRefusal(e, catalog, it) }
        throw e
    } catch (e: HoglakeException.NotFound) {
        e.auditAt?.let { auditAppendRefusal(e, catalog, it) }
        throw e
    }

/**
 * A replacement's body, attributed and held to a scoped caller's namespaces:
 * the namespaces of its appends AND of the tables whose files it ends.
 */
internal suspend fun ApplicationCall.receiveReplacement(): ReplacementRequestDto =
    receive<ReplacementRequestDto>().let { it.copy(author = resolveActor(hoglakeAuth, it.author)) }.also { req ->
        requireScopedNamespaces(
            catalog(),
            req.appends.map { it.namespace } + req.deletes.map { it.namespace } +
                req.fileEnds.orEmpty().map { it.namespace },
        )
    }

internal fun CommitRequestDto.attributed(auth: AuthState): CommitRequestDto = copy(author = resolveActor(auth, author))

private val CANONICAL_SNAPSHOT = Regex("^(0|[1-9][0-9]{0,18})$")
private val CANONICAL_POSITIVE_ID = Regex("^[1-9][0-9]{0,18}$")
private val LOCAL_ONLY_AFTER_CURSOR = Regex(Identifiers.PATTERN)

/**
 * Strictly parse and allowlist query parameters for forwarded `/v1/local-only/...`
 * routes. Rejects empty `?`, duplicate keys, unexpected parameters, and non-canonical
 * values with 400 Bad Request, returning a reconstructed canonical query string.
 */
private fun parseLocalOnlyForwardQuery(
    method: HttpMethod,
    pattern: String,
    rawQuery: String?,
): String? {
    if (rawQuery == null) return null
    if (rawQuery.isEmpty()) throw BadRequestException("invalid scoped metadata request")
    val parts = rawQuery.split('&')
    if (parts.size != 1) throw BadRequestException("invalid scoped metadata request")
    val part = parts[0]
    val separator = part.indexOf('=')
    if (separator <= 0) throw BadRequestException("invalid scoped metadata request")
    val key = part.substring(0, separator)
    val value = part.substring(separator + 1)
    return when (method to pattern) {
        HttpMethod.Get to ReadSessionProfile.NAMESPACES_PATTERN,
        HttpMethod.Get to ReadSessionProfile.TABLES_PATTERN,
        HttpMethod.Get to ReadSessionProfile.VIEWS_PATTERN,
        -> {
            if (key != "after" || !LOCAL_ONLY_AFTER_CURSOR.matches(value)) {
                throw BadRequestException("invalid scoped metadata request")
            }
            "after=$value"
        }
        HttpMethod.Delete to ReadSessionProfile.NAMESPACE_PATTERN -> {
            if (key != "namespace_id" || !CANONICAL_POSITIVE_ID.matches(value) || value.toLongOrNull() == null) {
                throw BadRequestException("invalid scoped metadata request")
            }
            "namespace_id=$value"
        }
        HttpMethod.Delete to ReadSessionProfile.TABLE_PATTERN -> {
            if (key != "table_uuid") throw BadRequestException("invalid scoped metadata request")
            val uuid =
                runCatching { UUID.fromString(value) }.getOrNull()?.takeIf { it.toString() == value }
                    ?: throw BadRequestException("invalid scoped metadata request")
            "table_uuid=$uuid"
        }
        HttpMethod.Delete to ReadSessionProfile.VIEW_PATTERN -> {
            if (key != "view_uuid") throw BadRequestException("invalid scoped metadata request")
            val uuid =
                runCatching { UUID.fromString(value) }.getOrNull()?.takeIf { it.toString() == value }
                    ?: throw BadRequestException("invalid scoped metadata request")
            "view_uuid=$uuid"
        }
        else -> throw BadRequestException("invalid scoped metadata request")
    }
}

private suspend fun requireEmptyScopedBody(
    call: ApplicationCall,
    message: String,
) {
    val lengths = call.request.headers.getAll(HttpHeaders.ContentLength)
    if ((lengths != null && lengths != listOf("0")) ||
        call.request.headers.getAll(HttpHeaders.TransferEncoding) != null
    ) {
        throw BadRequestException(message)
    }
    val empty =
        withTimeoutOrNull(5_000) {
            call.request.receiveChannel().readAvailable(ByteArray(1), 0, 1) == -1
        }
    if (empty != true) throw BadRequestException(message)
}

private const val LOCAL_ONLY_NAMESPACES_ROUTE =
    "${ReadSessionProfile.LOCAL_ONLY_PREFIX}/catalogs/{catalog}/namespaces"
private const val LOCAL_ONLY_NAMESPACE_ROUTE =
    "$LOCAL_ONLY_NAMESPACES_ROUTE/{namespace}"
private const val LOCAL_ONLY_TABLES_ROUTE = "$LOCAL_ONLY_NAMESPACE_ROUTE/tables"
private const val LOCAL_ONLY_TABLE_ROUTE = "$LOCAL_ONLY_TABLES_ROUTE/{table}"
private const val LOCAL_ONLY_COMMIT_ROUTE = "$LOCAL_ONLY_TABLE_ROUTE/commit"
private const val LOCAL_ONLY_ALTER_ROUTE = "$LOCAL_ONLY_TABLE_ROUTE/alter"
private const val LOCAL_ONLY_TRUNCATE_ROUTE = "$LOCAL_ONLY_TABLE_ROUTE/truncate"
private const val LOCAL_ONLY_VIEWS_ROUTE = "$LOCAL_ONLY_NAMESPACE_ROUTE/views"
private const val LOCAL_ONLY_VIEW_ROUTE = "$LOCAL_ONLY_VIEWS_ROUTE/{view}"
private const val LOCAL_ONLY_VIEW_RENAME_ROUTE = "$LOCAL_ONLY_VIEW_ROUTE/rename"
private const val MAX_LOCAL_ONLY_BODY_BYTES = 256 * 1024

private suspend fun handleLocalOnlyForward(
    call: ApplicationCall,
    selector: CatalogStoreSelector,
    method: HttpMethod,
    pattern: String,
    isCommit: Boolean = false,
    isCreateNamespace: Boolean = false,
) {
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    val target = call.localOnlyTarget { m, route -> m == method && route?.pattern == pattern }
    val subpath =
        when (pattern) {
            ReadSessionProfile.NAMESPACES_PATTERN -> "/namespaces"
            ReadSessionProfile.NAMESPACE_PATTERN -> "/namespaces/${target.namespace}"
            ReadSessionProfile.TABLES_PATTERN -> "/namespaces/${target.namespace}/tables"
            ReadSessionProfile.TABLE_PATTERN -> "/namespaces/${target.namespace}/tables/${target.table}"
            ReadSessionProfile.COMMIT_PATTERN -> "/namespaces/${target.namespace}/tables/${target.table}/commit"
            ReadSessionProfile.ALTER_PATTERN -> "/namespaces/${target.namespace}/tables/${target.table}/alter"
            ReadSessionProfile.TRUNCATE_PATTERN -> "/namespaces/${target.namespace}/tables/${target.table}/truncate"
            ReadSessionProfile.VIEWS_PATTERN -> "/namespaces/${target.namespace}/views"
            ReadSessionProfile.VIEW_PATTERN -> "/namespaces/${target.namespace}/views/${target.table}"
            ReadSessionProfile.VIEW_RENAME_PATTERN -> "/namespaces/${target.namespace}/views/${target.table}/rename"
            else -> throw HoglakeException.NotFound("namespace")
        }
    val expectedPath = "${ReadSessionProfile.LOCAL_ONLY_PREFIX}/catalogs/${target.catalog}$subpath"
    val uri = call.request.uri
    val queryIndex = uri.indexOf('?')
    val rawPath = if (queryIndex == -1) uri else uri.substring(0, queryIndex)
    val rawQuery = if (queryIndex == -1) null else uri.substring(queryIndex + 1)
    if (rawPath != expectedPath) throw BadRequestException("invalid scoped metadata request")
    val canonicalQuery = parseLocalOnlyForwardQuery(method, pattern, rawQuery)
    val requestBody =
        if (method == HttpMethod.Post) {
            val bytes = readBoundedLocalOnlyBody(call)
            if (bytes.isEmpty() || bytes.size > MAX_LOCAL_ONLY_BODY_BYTES) {
                throw BadRequestException("invalid scoped metadata body")
            }
            bytes
        } else {
            requireEmptyScopedBody(call, "invalid scoped metadata request")
            null
        }
    val forwarded =
        runInterruptible {
            selector.forwardLocalOnlyMetadata(
                call = call,
                method = method.value,
                target = target,
                subpath = subpath,
                query = canonicalQuery,
                requestBody = requestBody,
                isCommit = isCommit,
                isCreateNamespace = isCreateNamespace,
                pattern = pattern,
            )
        }
    if (forwarded.statusCode >= 400) {
        val status = HttpStatusCode.fromValue(forwarded.statusCode)
        val errorCode =
            when (forwarded.statusCode) {
                400 -> "bad_request"
                403 -> "forbidden"
                404 -> "not_found"
                409 -> "conflict"
                else -> "backend_unavailable"
            }
        call.respond(status, ApiErrorDto(error = errorCode, detail = status.description))
        return
    }
    call.respondText(
        text = forwarded.body,
        contentType = ContentType.Application.Json,
        status = HttpStatusCode.fromValue(forwarded.statusCode),
    )
}

private suspend fun readBoundedLocalOnlyBody(call: ApplicationCall): ByteArray =
    withTimeoutOrNull(5_000L) {
        val channel = call.request.receiveChannel()
        val out = java.io.ByteArrayOutputStream()
        val buf = ByteArray(8192)
        while (out.size() <= MAX_LOCAL_ONLY_BODY_BYTES) {
            val n = channel.readAvailable(buf, 0, buf.size)
            if (n <= 0) break
            out.write(buf, 0, n)
        }
        out.toByteArray()
    } ?: throw BadRequestException("scoped metadata body read timed out")

/**
 * The target that the auth plugin selected for this local-only route with the
 * read-session verifier. Without that proof, or for another route shape, the
 * answer is absence.
 */
private fun ApplicationCall.localOnlyTarget(shape: (HttpMethod, RouteMatch?) -> Boolean): ReadSessionTarget {
    val target = localOnlySelection?.target ?: throw HoglakeException.NotFound("namespace")
    if (!shape(request.httpMethod, attributes.getOrNull(RouteMatchKey)) ||
        verifiedBackendAuthority?.isReadSession != true
    ) {
        throw HoglakeException.NotFound("namespace")
    }
    return target
}

/** The local-only namespace read: the gate's typed read, on the raw local-only path. */
private suspend fun handleLocalOnlyNamespaceGet(
    call: ApplicationCall,
    selector: CatalogStoreSelector,
) {
    val target = call.localOnlyTarget(ReadSessionProfile::matchesNamespace)
    val required = checkNotNull(call.localOnlySelection).decision.required
    val expected =
        "${ReadSessionProfile.LOCAL_ONLY_PREFIX}/catalogs/${target.catalog}/namespaces/${target.namespace}"
    if (call.request.uri != expected) throw BadRequestException("invalid scoped namespace request")
    requireEmptyScopedBody(call, "invalid scoped namespace request")
    val result =
        try {
            runInterruptible { selector.readScopedNamespace(call, target) }
        } catch (failure: HoglakeException.NotFound) {
            recordScopedRefusal(call, failure)
            throw failure
        }
    val caller = call.hoglakeAuth.callerOrNull
    val mark = result?.containment
    if (result == null || caller == null ||
        (mark != null && !caller.mayUseContained(target.catalog, mark.field, mark.value, null, required))
    ) {
        val refusal = HoglakeException.NotFound("namespace")
        recordScopedRefusal(call, refusal)
        throw refusal
    }
    recordScopedSuccess(call)
    call.respond(result)
}

private suspend fun handleScopedTableGet(
    call: ApplicationCall,
    selector: CatalogStoreSelector,
    target: ReadSessionTarget,
    prefix: String = "/v1",
) {
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    val expectedPath = "$prefix/catalogs/${target.catalog}/namespaces/${target.namespace}/tables/${target.table}"
    val uri = call.request.uri
    val queryIndex = uri.indexOf('?')
    val rawPath = if (queryIndex == -1) uri else uri.substring(0, queryIndex)
    val rawQuery = if (queryIndex == -1) null else uri.substring(queryIndex + 1)
    if (rawPath != expectedPath || (rawQuery != null && rawQuery != "totals=false" && rawQuery != "totals=true")) {
        throw BadRequestException("invalid scoped table request")
    }
    requireEmptyScopedBody(call, "invalid scoped table request")
    val includeTotals = rawQuery == "totals=true"
    val table =
        try {
            runInterruptible { selector.readScopedTable(call, target, includeTotals) }
        } catch (failure: HoglakeException) {
            if (failure is HoglakeException.NotFound || failure is HoglakeException.Forbidden) {
                recordScopedRefusal(call, failure)
            }
            throw failure
        }
    recordScopedSuccess(call)
    call.respond(table)
}

private suspend fun handleScopedScanGet(
    call: ApplicationCall,
    selector: CatalogStoreSelector,
    target: ReadSessionTarget,
    prefix: String = "/v1",
) {
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    val expectedPath =
        "$prefix/catalogs/${target.catalog}/namespaces/${target.namespace}/tables/${target.table}/scan"
    val uri = call.request.uri
    val queryIndex = uri.indexOf('?')
    if (queryIndex == -1) throw BadRequestException("invalid scoped scan request")
    val rawPath = uri.substring(0, queryIndex)
    val rawQuery = uri.substring(queryIndex + 1)
    if (rawPath != expectedPath || rawQuery.isEmpty()) {
        throw BadRequestException("invalid scoped scan request")
    }
    val (snapshot, tableUuid) = parseScopedScanQuery(rawQuery)
    requireEmptyScopedBody(call, "invalid scoped scan request")
    val files =
        try {
            runInterruptible {
                selector.readScopedScan(call, target, snapshot, tableUuid)
            }
        } catch (failure: HoglakeException) {
            if (failure is HoglakeException.NotFound || failure is HoglakeException.Forbidden) {
                recordScopedRefusal(call, failure)
            }
            throw failure
        }
    recordScopedSuccess(call)
    call.respond(files)
}

/** Whether the request holds a verified dedicated read session. */
private val ApplicationCall.isReadSession: Boolean
    get() = verifiedBackendAuthority?.isReadSession == true

/** A read session's table list entry: the identity fields, and no totals. */
private data class ReadSessionTableSummaryDto(
    val name: String,
    val tableUuid: UUID,
    val comment: String? = null,
    val earliestSnapshotId: Long? = null,
)

private fun com.posthog.hoglake.model.TableSummaryInfo.toReadSessionDto() =
    ReadSessionTableSummaryDto(
        name,
        tableUuid,
        comment,
        earliestSnapshotId,
    )

private fun TableDto.withoutTotals() =
    copy(
        recordCount = null,
        fileCount = null,
        fileSizeBytes = null,
        deleteCount = null,
        totalsSnapshotId = null,
        totalsAsOf = null,
    )

/** A read session's table `GET` on a served namespace: no query, `totals=false`, or `totals=true`. */
private fun requireReadSessionTableQuery(call: ApplicationCall): Boolean {
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    val uri = call.request.uri
    val queryIndex = uri.indexOf('?')
    if (queryIndex == -1) return false
    return when (uri.substring(queryIndex + 1)) {
        "totals=false" -> false
        "totals=true" -> true
        else -> throw BadRequestException("invalid scoped table request")
    }
}

/**
 * A read session's namespace `GET` and table list take no query: a session
 * reads the current state only, so `snapshot`, `at_timestamp` and every other
 * parameter is refused before anything is read.
 */
private fun requireReadSessionListingQuery(call: ApplicationCall) {
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    if (call.request.uri.contains('?')) {
        throw BadRequestException("invalid scoped namespace request")
    }
}

/**
 * A read session's scan of a served namespace (docs/auth.md, "Read sessions
 * on a remote schema"). The query requires canonical `snapshot` and
 * `table_uuid` (each once), and optionally accepts `include` (`column_stats`,
 * `split_offsets`) and `stats_fields` (positive field ids, only when
 * `include` names `column_stats`), unioning repeated occurrences as `planScan`
 * does. The table this server resolves at that snapshot must have that UUID,
 * or the answer is the 404 of a missing table. Every data file and deletion
 * vector must be inside a grant of the two remote targets BEFORE any
 * `column_stats` cap evaluation or statistics read, or the whole answer is a
 * redacted 403.
 */
private suspend fun handleServedReadSessionScan(
    call: ApplicationCall,
    selector: CatalogStoreSelector,
) {
    call.response.headers.append(HttpHeaders.CacheControl, "no-store")
    val query = parseServedReadSessionScanCall(call)
    val catalog = call.catalog()
    val table = call.table()
    val missing = HoglakeException.NotFound("table '${call.namespace()}.$table' in catalog '$catalog'")
    val grants = call.verifiedBackendAuthority?.storageGrants ?: throw missing
    val binding = selector.resolve(call, catalog) as? CatalogBinding.Served ?: throw missing
    val checkGrants: (List<com.posthog.hoglake.model.ScanFile>) -> Unit = { files ->
        for (file in files) {
            val vector = file.deleteFile
            if (!grants.allowsRemoteTargetObject(file.dataFile.path) ||
                (vector != null && !grants.allowsRemoteTargetObject(vector.path))
            ) {
                throw HoglakeException.Forbidden("access denied")
            }
        }
    }
    val files =
        binding.reader.scan(
            table,
            query.snapshot,
            null,
            columnStats = query.columnStats,
            splitOffsets = query.splitOffsets,
            validateFiles = checkGrants,
            pageable = false,
            expectedTableUuid = query.tableUuid,
        )
    Metrics.scanServed("read_session", files.size)
    call.respond(files.map { it.toDto() })
}

private suspend fun parseServedReadSessionScanCall(call: ApplicationCall): ServedReadSessionScanQuery {
    val uri = call.request.uri
    val queryIndex = uri.indexOf('?')
    if (queryIndex == -1) throw BadRequestException("invalid scoped scan request")
    val query = parseServedReadSessionScanQuery(uri.substring(queryIndex + 1))
    requireEmptyScopedBody(call, "invalid scoped scan request")
    return query
}

internal data class ServedReadSessionScanQuery(
    val snapshot: Long,
    val tableUuid: UUID,
    val columnStats: ScanService.ColumnStatsRequest?,
    val splitOffsets: Boolean,
)

/**
 * Strictly parse the query of a served read-session scan.
 *
 * Requires canonical `snapshot` and `table_uuid` (each once) and rejects any
 * unknown query key with 400. Optionally accepts `include` and `stats_fields`
 * in comma-separated and/or repeated form (`style: form, explode: true`),
 * unioning occurrences and collapsing duplicates as [parseScanRequest] does:
 * - malformed values (empty tokens, whitespace, percent-encoding, non-positive
 *   or non-canonical `stats_fields`, or exceeding [MAX_SCAN_INCLUDES],
 *   [MAX_STATS_FIELDS], or [MAX_RAW_SCAN_TOKENS]) throw 400 [BadRequestException];
 * - unknown `include` values and `stats_fields` without `include=column_stats`
 *   throw 422 [HoglakeException.Validation], matching ordinary `planScan`.
 */
internal fun parseServedReadSessionScanQuery(rawQuery: String): ServedReadSessionScanQuery {
    if (rawQuery.isEmpty()) throw BadRequestException("invalid scoped scan query")
    val maxQueryParts = MAX_RAW_SCAN_TOKENS * 2 + 2
    val parts = rawQuery.split('&', limit = maxQueryParts + 1)
    if (parts.size < 2 || parts.size > maxQueryParts) throw BadRequestException("invalid scoped scan query")
    var rawSnapshot: String? = null
    var rawTableUuid: String? = null
    val rawIncludes = mutableListOf<String>()
    val rawStatsFields = mutableListOf<String>()
    for (part in parts) {
        val separator = part.indexOf('=')
        if (separator <= 0) throw BadRequestException("invalid scoped scan query")
        val key = part.substring(0, separator)
        val value = part.substring(separator + 1)
        if (value.isEmpty()) throw BadRequestException("invalid scoped scan query")
        when (key) {
            "snapshot" -> {
                if (rawSnapshot != null) throw BadRequestException("invalid scoped scan query")
                rawSnapshot = value
            }
            "table_uuid" -> {
                if (rawTableUuid != null) throw BadRequestException("invalid scoped scan query")
                rawTableUuid = value
            }
            "include" -> {
                if (rawIncludes.size >= MAX_RAW_SCAN_TOKENS) throw BadRequestException("invalid scoped scan query")
                rawIncludes += value
            }
            "stats_fields" -> {
                if (rawStatsFields.size >= MAX_RAW_SCAN_TOKENS) throw BadRequestException("invalid scoped scan query")
                rawStatsFields += value
            }
            else -> throw BadRequestException("invalid scoped scan query")
        }
    }
    if (rawSnapshot == null || rawTableUuid == null || !CANONICAL_SNAPSHOT.matches(rawSnapshot)) {
        throw BadRequestException("invalid scoped scan query")
    }
    val snapshot = rawSnapshot.toLongOrNull() ?: throw BadRequestException("invalid scoped scan query")
    val uuid =
        runCatching { UUID.fromString(rawTableUuid) }.getOrNull()?.takeIf { it.toString() == rawTableUuid }
            ?: throw BadRequestException("invalid scoped scan query")
    val includes =
        if (rawIncludes.isEmpty()) {
            emptySet()
        } else {
            val seen = LinkedHashSet<String>()
            var rawTokenCount = 0
            for (occurrence in rawIncludes) {
                val remaining = MAX_RAW_SCAN_TOKENS - rawTokenCount
                val tokens = occurrence.split(',', limit = remaining + 1)
                rawTokenCount += tokens.size
                if (rawTokenCount > MAX_RAW_SCAN_TOKENS) {
                    throw BadRequestException(
                        "query parameter 'include' carries more than $MAX_RAW_SCAN_TOKENS values",
                    )
                }
                for (token in tokens) {
                    if (token.isEmpty() || token.any { it.isWhitespace() || it == '%' }) {
                        throw BadRequestException("invalid scoped scan query")
                    }
                    seen += token
                }
            }
            if (seen.size > MAX_SCAN_INCLUDES) {
                throw BadRequestException(
                    "query parameter 'include' names more than $MAX_SCAN_INCLUDES distinct values",
                )
            }
            val unknown = seen - SCAN_INCLUDES
            if (unknown.isNotEmpty()) {
                throw HoglakeException.Validation(
                    "include: unknown value(s) ${unknown.sorted().joinToString { "'${Identifiers.cap(it)}'" }}; " +
                        "supported: ${SCAN_INCLUDES.sorted().joinToString()}",
                )
            }
            seen
        }
    val fieldIds =
        if (rawStatsFields.isEmpty()) {
            null
        } else {
            val seen = LinkedHashSet<Long>()
            var rawTokenCount = 0
            for (occurrence in rawStatsFields) {
                val remaining = MAX_RAW_SCAN_TOKENS - rawTokenCount
                val tokens = occurrence.split(',', limit = remaining + 1)
                rawTokenCount += tokens.size
                if (rawTokenCount > MAX_RAW_SCAN_TOKENS) {
                    throw BadRequestException(
                        "query parameter 'stats_fields' carries more than $MAX_RAW_SCAN_TOKENS values",
                    )
                }
                for (token in tokens) {
                    if (!CANONICAL_POSITIVE_ID.matches(token)) {
                        throw BadRequestException("invalid scoped scan query")
                    }
                    val id = token.toLongOrNull() ?: throw BadRequestException("invalid scoped scan query")
                    seen += id
                }
            }
            if (seen.size > MAX_STATS_FIELDS) {
                throw BadRequestException(
                    "query parameter 'stats_fields' names more than $MAX_STATS_FIELDS distinct field ids",
                )
            }
            seen
        }
    val includeColumnStats = "column_stats" in includes
    val splitOffsets = "split_offsets" in includes
    if (!includeColumnStats) {
        if (fieldIds != null) {
            throw HoglakeException.Validation("stats_fields requires include=column_stats")
        }
        return ServedReadSessionScanQuery(snapshot, uuid, columnStats = null, splitOffsets = splitOffsets)
    }
    return ServedReadSessionScanQuery(
        snapshot,
        uuid,
        columnStats = ScanService.ColumnStatsRequest(fieldIds),
        splitOffsets = splitOffsets,
    )
}

internal fun parseScopedScanQuery(rawQuery: String): Pair<Long, UUID> {
    val parts = rawQuery.split('&')
    if (parts.size != 2) throw BadRequestException("invalid scoped scan query")
    var rawSnapshot: String? = null
    var rawTableUuid: String? = null
    for (part in parts) {
        val separator = part.indexOf('=')
        if (separator <= 0) throw BadRequestException("invalid scoped scan query")
        val key = part.substring(0, separator)
        val value = part.substring(separator + 1)
        when (key) {
            "snapshot" -> {
                if (rawSnapshot != null) throw BadRequestException("invalid scoped scan query")
                rawSnapshot = value
            }
            "table_uuid" -> {
                if (rawTableUuid != null) throw BadRequestException("invalid scoped scan query")
                rawTableUuid = value
            }
            else -> throw BadRequestException("invalid scoped scan query")
        }
    }
    if (rawSnapshot == null || rawTableUuid == null || !CANONICAL_SNAPSHOT.matches(rawSnapshot)) {
        throw BadRequestException("invalid scoped scan query")
    }
    val snapshot = rawSnapshot.toLongOrNull() ?: throw BadRequestException("invalid scoped scan query")
    val uuid =
        runCatching { UUID.fromString(rawTableUuid) }.getOrNull()?.takeIf { it.toString() == rawTableUuid }
            ?: throw BadRequestException("invalid scoped scan query")
    return snapshot to uuid
}

private fun recordScopedSuccess(call: ApplicationCall) {
    call.application.attributes.getOrNull(AuthServiceKey)?.let { service ->
        Metrics.authRequest(service.mode.wire, service.listener, "ok", service.clientClass(call))
    }
}

private fun recordScopedRefusal(
    call: ApplicationCall,
    failure: HoglakeException,
) {
    call.application.attributes.getOrNull(AuthServiceKey)?.let { service ->
        countRefusal(
            service,
            service.clientClass(call),
            call.hoglakeAuth.callerOrNull,
            call.attributes.getOrNull(RouteMatchKey),
            failure,
            enforced = true,
        )
    }
}
