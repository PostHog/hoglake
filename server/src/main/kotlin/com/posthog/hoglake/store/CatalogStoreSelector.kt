package com.posthog.hoglake.store

import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.StreamReadFeature
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.posthog.hoglake.Config
import com.posthog.hoglake.api.NamespaceDto
import com.posthog.hoglake.api.ScanFileDto
import com.posthog.hoglake.api.TableDto
import com.posthog.hoglake.auth.AuthPolicy
import com.posthog.hoglake.auth.AuthState
import com.posthog.hoglake.auth.Caller
import com.posthog.hoglake.auth.Jwt
import com.posthog.hoglake.auth.JwtViolation
import com.posthog.hoglake.auth.ReadOnlyOperator
import com.posthog.hoglake.auth.ReadSessionProfile
import com.posthog.hoglake.auth.ReadSessionTarget
import com.posthog.hoglake.auth.ReadWriteOperator
import com.posthog.hoglake.auth.Routing
import com.posthog.hoglake.auth.Scope
import com.posthog.hoglake.auth.StoreGrant
import com.posthog.hoglake.auth.VerifiedBackendAuthority
import com.posthog.hoglake.auth.WarnRefusalKey
import com.posthog.hoglake.auth.hoglakeAuth
import com.posthog.hoglake.auth.refuseIgnoredRouting
import com.posthog.hoglake.auth.refuseTokenAtStore
import com.posthog.hoglake.auth.remoteSchemasAmong
import com.posthog.hoglake.auth.remoteTeamSchemas
import com.posthog.hoglake.auth.requireCatalogEntitlement
import com.posthog.hoglake.auth.requireRemoteSchemaEntitlement
import com.posthog.hoglake.auth.requireServedNamespaceEntitlement
import com.posthog.hoglake.auth.verifiedBackendAuthority
import com.posthog.hoglake.auth.verifiedBackendToken
import com.posthog.hoglake.compaction.CompactionConfig
import com.posthog.hoglake.compaction.MetadataDbCompactionBackend
import com.posthog.hoglake.compaction.ParquetRewriter
import com.posthog.hoglake.db.HogliteMetadataDb
import com.posthog.hoglake.hoglite.HogliteCatalogLifecycle
import com.posthog.hoglake.hoglite.HogliteClient
import com.posthog.hoglake.hoglite.HogliteCompactionCursors
import com.posthog.hoglake.hoglite.HogliteDataPath
import com.posthog.hoglake.hoglite.HogliteRetirementCursors
import com.posthog.hoglake.hoglite.HogliteTenantResolver
import com.posthog.hoglake.hydrator.MetadataDbHydratorBackend
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.MAX_COLUMN_NESTING_DEPTH
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.CleanupBackend
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.CompactionBackend
import com.posthog.hoglake.service.ExpiryBackend
import com.posthog.hoglake.service.HydratorMaintenanceBackend
import com.posthog.hoglake.service.MaintenanceStatusBackend
import com.posthog.hoglake.service.MaintenanceStatusService
import com.posthog.hoglake.service.MetadataDbAlterBackend
import com.posthog.hoglake.service.MetadataDbCleanupBackend
import com.posthog.hoglake.service.MetadataDbExpiryBackend
import com.posthog.hoglake.service.MetadataDbMaintenanceStatusStorage
import com.posthog.hoglake.service.MetadataDbOptionsStorage
import com.posthog.hoglake.service.MetadataDbPartitionLookupBackend
import com.posthog.hoglake.service.MetadataDbPartitionsBackend
import com.posthog.hoglake.service.MetadataDbRetirementBackend
import com.posthog.hoglake.service.MetadataDbScanService
import com.posthog.hoglake.service.MetadataDbTableCreationBackend
import com.posthog.hoglake.service.MetadataDbUploadBackend
import com.posthog.hoglake.service.MetadataDbViewBackend
import com.posthog.hoglake.service.OptionsBackend
import com.posthog.hoglake.service.OptionsService
import com.posthog.hoglake.service.PartitionListingBackend
import com.posthog.hoglake.service.PartitionLookupAdmission
import com.posthog.hoglake.service.PartitionLookupBackend
import com.posthog.hoglake.service.PartitionStatsBackend
import com.posthog.hoglake.service.RemovalStore
import com.posthog.hoglake.service.RetirementBackend
import com.posthog.hoglake.service.TableCreationBackend
import com.posthog.hoglake.service.TeamNamespaces
import com.posthog.hoglake.service.UploadBackend
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.storage.StoragePrefix
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.HttpMethod
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.util.AttributeKey
import org.jdbi.v3.core.ConnectionException
import java.sql.SQLException
import java.sql.SQLTransientConnectionException
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap

private val log = KotlinLogging.logger {}

/**
 * Whether this failure is PostgreSQL being unreachable rather than a
 * statement it refused: Jdbi's [ConnectionException] (no connection from
 * the pool), Hikari's [SQLTransientConnectionException] (the pool timed
 * out), or SQLSTATE class 08 (connection exception) and 57P01-57P03 (the
 * server shut down or is not yet accepting connections) anywhere in the
 * cause chain.
 */
internal fun Throwable.isPostgresConnectivityFailure(): Boolean =
    generateSequence(this) { it.cause }.any {
        it is ConnectionException ||
            it is SQLTransientConnectionException ||
            (it as? SQLException)?.sqlState?.let { state -> state.startsWith("08") || state in SHUTDOWN_STATES } == true
    }

private val SHUTDOWN_STATES = setOf("57P01", "57P02", "57P03")

/** Select a catalog backend from verified placement, never from request parameters or claim endpoints. */
class CatalogStoreSelector(
    private val postgres: CatalogStore?,
    private val cfg: Config? = null,
    /**
     * Client mode (plan row 1.3c): the remote schemas another host serves;
     * the default configures none. A server is a Host or a
     * Client (Config refuses both at boot).
     */
    private val mountHosts: MountHostResolver = MountHostResolver.NONE,
    /** The server owns this store. Compaction borrows it for one request. */
    private val objectStore: () -> ObjectStore = { error("compaction object store is not configured") },
    /** The server owns this store. Request-scoped cleanup backends only borrow it. */
    private val removalStore: () -> RemovalStore = { error("cleanup object store is not configured") },
    /** Host mode: the families of namespaces served to relayed readers (docs/auth-tenancy.md §6.5d). Empty is none. */
    servedFamilies: List<ServedFamily> = emptyList(),
    /** The reads of a served family's stream half ([ServedFamily.stream]), asked only once the caller rule passed. */
    private val streamRead: () -> MountReadService? = { null },
    /** How long a hoglite create's read of the PostgreSQL catalogs waits on a silent socket ([postgresPeers]). */
    private val peerReadTimeoutMs: Int = PEER_READ_TIMEOUT_MS,
) : CatalogRegistry {
    private val servedTeams = servedFamilies.singleOrNull { it.family == TeamNamespaces.FAMILY }

    private val clients = ConcurrentHashMap<UUID, HogliteClient>()

    /** Return true when dedicated read sessions are enabled and the route targets an eligible local resource. */
    internal fun allowsReadSessionRoute(
        catalog: String,
        namespace: String,
        table: String? = null,
    ): Boolean {
        val currentCfg = cfg ?: return false
        if (currentCfg.readSession == null) return false
        if (MountNames.isReserved(catalog) || currentCfg.reservedNamespaces.isReserved(namespace)) return false
        // A served family's names are never a local read: the served rule answers for them.
        if (servedTeams != null && TeamNamespaces.hasShape(namespace)) return false
        return ReadSessionProfile.isCanonicalRoute(catalog, namespace, table)
    }

    /** Return true when the request holds a verified read session for a non-reserved local table route. */
    internal fun isReadSessionTableRoute(
        call: ApplicationCall,
        catalog: String,
        namespace: String,
        table: String,
    ): Boolean =
        call.verifiedBackendAuthority?.isReadSession == true && allowsReadSessionRoute(catalog, namespace, table)

    private fun resolveReadSessionRouting(
        call: ApplicationCall,
        catalog: String,
        resource: String,
    ): Triple<Caller, Routing, VerifiedBackendAuthority> {
        val currentCfg = cfg ?: throw HoglakeException.NotFound(resource)
        if (currentCfg.readSession == null) throw HoglakeException.NotFound(resource)
        val caller = call.hoglakeAuth.callerOrNull
        val routing = caller?.routing
        if (caller?.kind != Caller.Kind.SCOPED || caller.routingIgnored ||
            routing == null || routing.backend != BackendKind.HOGLITE ||
            routing.catalog != catalog || routing.tenant == null ||
            currentCfg.backendKinds[routing.backendId] != BackendKind.HOGLITE ||
            caller.catalogScopes.keys != setOf(catalog) ||
            !caller.catalogClaimAllows(catalog, Scope.READ)
        ) {
            throw HoglakeException.NotFound(resource)
        }
        val authority = call.verifiedBackendAuthority ?: throw HoglakeException.NotFound(resource)
        if (!authority.isReadSession || authority.storageGrants == null || authority.token.length > 64 * 1024) {
            throw HoglakeException.NotFound(resource)
        }
        return Triple(caller, routing, authority)
    }

    /** Optional test hook to supply an in-memory backend for unit tests without spawning hoglited. */
    internal var readSessionBackendOverride: (
        (ApplicationCall, Routing) -> Triple<CatalogStore, AlterBackend, ViewBackend>
    )? =
        null

    /** Build a request-scoped store and backends for a verified read-session request (no caller JWT forwarded). */
    private fun readSessionBackends(
        call: ApplicationCall,
        routing: Routing,
    ): Triple<CatalogStore, AlterBackend, ViewBackend> {
        readSessionBackendOverride?.let { return it(call, routing) }
        val backend = cfg?.hogliteBackends?.get(routing.backendId)
        if (backend?.authMode == "caller_jwt") {
            throw HoglakeException.BackendUnavailable(
                "dedicated read sessions require Hoglite backend '${routing.backendId}' to use auth='token' " +
                    "or auth='none', not 'caller_jwt'",
            )
        }
        call.attributes.getOrNull(WarnRefusalKey)?.let { refusal ->
            enforceStaticBackendRefusal(call, routing.catalog, refusal)
        }
        val store =
            call.attributes.computeIfAbsent(requestStore) {
                hogliteStore(
                    routing,
                    client(routing.backendId).forRequest(),
                    operatorAuthority = false,
                )
            }
        return Triple(store, store.altersBackendDirect, store.viewsBackendDirect)
    }

    /** Terminal typed table read executed locally against the catalog store over generic SQL. */
    internal fun readScopedTable(
        call: ApplicationCall,
        target: ReadSessionTarget,
        includeTotals: Boolean = false,
    ): TableDto {
        val table = target.table ?: throw HoglakeException.NotFound("table")
        val namespace = target.namespace ?: throw HoglakeException.NotFound("table")
        if (!allowsReadSessionRoute(target.catalog, namespace, table)) {
            throw HoglakeException.NotFound("table")
        }
        val (caller, routing, _) = resolveReadSessionRouting(call, target.catalog, "table")
        val (store, _, _) = readSessionBackends(call, routing)
        return LocalOnlyMetadataService.readTable(
            store = store,
            catalog = target.catalog,
            namespace = namespace,
            table = table,
            includeTotals = includeTotals,
            caller = caller,
            cfg = checkNotNull(cfg),
        )
    }

    /** Terminal typed scan read. Every returned file path must stay inside the verified primary-catalog grant. */
    internal fun readScopedScan(
        call: ApplicationCall,
        target: ReadSessionTarget,
        snapshot: Long,
        tableUuid: UUID,
    ): List<ScanFileDto> {
        val table = target.table ?: throw HoglakeException.NotFound("table")
        val namespace = target.namespace ?: throw HoglakeException.NotFound("table")
        if (!allowsReadSessionRoute(target.catalog, namespace, table)) {
            throw HoglakeException.NotFound("table")
        }
        val (caller, routing, authority) = resolveReadSessionRouting(call, target.catalog, "table")
        val grants = checkNotNull(authority.storageGrants)
        val (store, _, _) = readSessionBackends(call, routing)
        return LocalOnlyMetadataService.readScan(
            store = store,
            catalog = target.catalog,
            namespace = namespace,
            table = table,
            snapshot = snapshot,
            tableUuid = tableUuid,
            caller = caller,
            grants = grants,
            cfg = checkNotNull(cfg),
        )
    }

    /** Terminal typed namespace read executed locally against the catalog store over generic SQL. */
    internal fun readScopedNamespace(
        call: ApplicationCall,
        target: ReadSessionTarget,
    ): NamespaceDto? {
        val namespace = target.namespace ?: throw HoglakeException.NotFound("namespace")
        if (!allowsReadSessionRoute(target.catalog, namespace)) {
            throw HoglakeException.NotFound("namespace")
        }
        val (caller, routing, _) = resolveReadSessionRouting(call, target.catalog, "namespace")
        val (store, _, _) = readSessionBackends(call, routing)
        return LocalOnlyMetadataService.readNamespace(
            store = store,
            catalog = target.catalog,
            namespace = namespace,
            caller = caller,
            cfg = checkNotNull(cfg),
        )
    }

    /** Execute one local-only typed metadata list or mutation directly against the catalog store. */
    internal fun forwardLocalOnlyMetadata(
        call: ApplicationCall,
        method: String,
        target: ReadSessionTarget,
        @Suppress("UNUSED_PARAMETER") subpath: String,
        query: String?,
        requestBody: ByteArray?,
        isCommit: Boolean = false,
        isCreateNamespace: Boolean = false,
        pattern: String? = null,
    ): LocalOnlyResult {
        val currentCfg = cfg ?: throw HoglakeException.NotFound("namespace")
        val namespace = target.namespace
        if (MountNames.isReserved(target.catalog) ||
            (namespace != null && currentCfg.reservedNamespaces.isReserved(namespace)) ||
            !ReadSessionProfile.isCanonicalRoute(target.catalog, namespace, target.table)
        ) {
            throw HoglakeException.NotFound("namespace")
        }
        val (caller, routing, authority) = resolveReadSessionRouting(call, target.catalog, "namespace")
        val grants = checkNotNull(authority.storageGrants)
        val isMutation = method == "POST" || method == "DELETE"
        if (isMutation && !grants.writable) {
            throw HoglakeException.Forbidden("access denied")
        }
        val validatedBody =
            when {
                isCreateNamespace -> validateAndCanonicalizeCreateNamespace(requestBody, currentCfg)
                isCommit -> validateAndCanonicalizeCommit(requestBody, target.catalog, grants)
                pattern == ReadSessionProfile.ALTER_PATTERN -> validateAndCanonicalizeAlterTable(requestBody)
                pattern == ReadSessionProfile.TRUNCATE_PATTERN -> validateAndCanonicalizeTruncateTable(requestBody)
                pattern == ReadSessionProfile.VIEWS_PATTERN && method == "POST" ->
                    validateAndCanonicalizeCreateView(requestBody)
                pattern == ReadSessionProfile.VIEW_RENAME_PATTERN -> validateAndCanonicalizeRenameView(requestBody)
                method == "POST" -> validateAndCanonicalizeCreateTable(requestBody, target.catalog, grants)
                else -> null
            }
        val (store, alter, views) = readSessionBackends(call, routing)
        return LocalOnlyMetadataService.execute(
            store = store,
            alter = alter,
            views = views,
            method = method,
            target = target,
            pattern = pattern ?: "",
            query = query,
            validatedBody = validatedBody,
            caller = caller,
            grants = grants,
            cfg = currentCfg,
        )
    }

    private fun isReservedLocalNamespace(
        name: String,
        currentCfg: Config,
    ): Boolean = LocalOnlyMetadataService.isReservedLocalNamespace(name, currentCfg)

    private fun parseStrictObject(
        bytes: ByteArray?,
        allowedKeys: Set<String>,
        errorMessage: String,
    ): ObjectNode {
        val node =
            runCatching { scopedJson.readTree(bytes ?: ByteArray(0)) }.getOrNull() as? ObjectNode
                ?: throw HoglakeException.Validation(errorMessage)
        val names = node.fieldNames().asSequence().toList()
        if (names.any { it !in allowedKeys }) {
            throw HoglakeException.Validation(errorMessage)
        }
        return node
    }

    private fun validateAndCanonicalizeCreateNamespace(
        requestBody: ByteArray?,
        currentCfg: Config,
    ): ObjectNode {
        val node = parseStrictObject(requestBody, setOf("name"), "invalid create namespace body")
        val name =
            node.get("name")?.textValue()?.takeIf { it.isNotBlank() }
                ?: throw HoglakeException.Validation("invalid namespace name")
        if (isReservedLocalNamespace(name, currentCfg)) {
            throw HoglakeException.Forbidden("access denied")
        }
        return node
    }

    private fun validateLocalColumn(
        col: JsonNode,
        errorMessage: String,
        depth: Int,
        nodes: IntArray,
    ) {
        if (depth > MAX_COLUMN_NESTING_DEPTH) {
            throw HoglakeException.Validation(errorMessage)
        }
        nodes[0] += 1
        if (nodes[0] > LOCAL_COLUMN_MAX_NODES) {
            throw HoglakeException.Validation(errorMessage)
        }
        val colObj = col as? ObjectNode ?: throw HoglakeException.Validation(errorMessage)
        if (colObj.fieldNames().asSequence().any { it !in LOCAL_COLUMN_KEYS }) {
            throw HoglakeException.Validation(errorMessage)
        }
        val colName = colObj.get("name")?.textValue() ?: throw HoglakeException.Validation("invalid column name")
        if (colName.lowercase(java.util.Locale.ROOT).startsWith("_hog")) {
            throw HoglakeException.Validation("column name '$colName' uses reserved prefix '_hog'")
        }
        val childrenNode = colObj.get("children")
        if (childrenNode != null && !childrenNode.isNull) {
            val children = childrenNode as? ArrayNode ?: throw HoglakeException.Validation(errorMessage)
            for (child in children) {
                validateLocalColumn(child, errorMessage, depth + 1, nodes)
            }
        }
    }

    private fun validateAndCanonicalizeCreateTable(
        requestBody: ByteArray?,
        catalog: String,
        grants: com.posthog.hoglake.auth.ReadSessionStorageGrants,
    ): ObjectNode {
        val node =
            parseStrictObject(
                requestBody,
                setOf("name", "columns", "comment", "replace", "expected_table_uuid", "add_files"),
                "invalid create table body",
            )
        val columns =
            node.get("columns") as? ArrayNode
                ?: throw HoglakeException.Validation("invalid create table body")
        val nodes = intArrayOf(0)
        for (col in columns) {
            validateLocalColumn(col, "invalid create table body", depth = 1, nodes = nodes)
        }
        node.get("add_files")?.let { arr ->
            if (!arr.isArray) throw HoglakeException.Validation("invalid create table body")
            val allowedFileKeys = setOf("path", "record_count", "file_size_bytes", "footer_size")
            for (item in arr) {
                val obj = item as? ObjectNode ?: throw HoglakeException.Validation("invalid create table body")
                if (obj.fieldNames().asSequence().any { it !in allowedFileKeys }) {
                    throw HoglakeException.Validation("invalid create table body")
                }
                val path = obj.get("path")?.textValue() ?: throw HoglakeException.Validation("missing file path")
                if (!grants.allowsPrimaryCatalogWrite(catalog, path)) {
                    throw HoglakeException.Forbidden("access denied")
                }
            }
        }
        return node
    }

    private fun validateAndCanonicalizeAlterTable(requestBody: ByteArray?): ObjectNode {
        val node =
            parseStrictObject(
                requestBody,
                setOf(
                    "table_uuid",
                    "base_snapshot_id",
                    "op",
                    "new_name",
                    "column",
                    "from",
                    "to",
                    "name",
                    "type",
                    "type_params",
                ),
                "invalid alter table body",
            )
        node.get("column")?.let { col ->
            validateLocalColumn(col, "invalid alter table body", depth = 1, nodes = intArrayOf(0))
        }
        node.get("to")?.textValue()?.let { toName ->
            if (toName.lowercase(java.util.Locale.ROOT).startsWith("_hog")) {
                throw HoglakeException.Validation("column name '$toName' uses reserved prefix '_hog'")
            }
        }
        return node
    }

    private fun validateAndCanonicalizeTruncateTable(requestBody: ByteArray?): ObjectNode =
        parseStrictObject(requestBody, setOf("table_uuid"), "invalid truncate table body")

    private fun validateAndCanonicalizeCreateView(requestBody: ByteArray?): ObjectNode =
        parseStrictObject(
            requestBody,
            setOf("name", "dialect", "sql", "replace", "expected_view_uuid", "expected_dialect"),
            "invalid create view body",
        )

    private fun validateAndCanonicalizeRenameView(requestBody: ByteArray?): ObjectNode =
        parseStrictObject(requestBody, setOf("new_name"), "invalid rename view body")

    private fun validateAndCanonicalizeCommit(
        requestBody: ByteArray?,
        catalog: String,
        grants: com.posthog.hoglake.auth.ReadSessionStorageGrants,
    ): ObjectNode {
        val node =
            parseStrictObject(
                requestBody,
                setOf("table_uuid", "base_snapshot_id", "add_files", "add_delete_files"),
                "invalid commit body",
            )
        val fileKeys =
            mapOf(
                "add_files" to setOf("path", "record_count", "file_size_bytes", "footer_size"),
                "add_delete_files" to setOf("data_file_id", "path", "delete_count", "file_size_bytes"),
            )
        for ((field, allowedItemKeys) in fileKeys) {
            val arr = node.get(field) ?: continue
            if (!arr.isArray) throw HoglakeException.Validation("invalid commit body")
            for (item in arr) {
                val obj = item as? ObjectNode ?: throw HoglakeException.Validation("invalid commit body")
                if (obj.fieldNames().asSequence().any { it !in allowedItemKeys }) {
                    throw HoglakeException.Validation("invalid commit body")
                }
                val path = obj.get("path")?.textValue() ?: throw HoglakeException.Validation("missing file path")
                if (!grants.allowsPrimaryCatalogWrite(catalog, path)) {
                    throw HoglakeException.Forbidden("access denied")
                }
            }
        }
        return node
    }

    private val scopedJson =
        ObjectMapper(
            JsonFactory.builder()
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .build(),
        ).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

    private val migratedTenants = ConcurrentHashMap<UUID, MutableSet<String>>()
    private val inFlightMigrations = ConcurrentHashMap<UUID, ConcurrentHashMap<String, CompletableFuture<Unit>>>()
    private val lookupAdmissions = ConcurrentHashMap<UUID, PartitionLookupAdmission>()
    private val compactionCursors = ConcurrentHashMap<UUID, HogliteCompactionCursors>()
    private val retirementCursors = ConcurrentHashMap<UUID, HogliteRetirementCursors>()
    private val requestStore = AttributeKey<MetadataDbCatalogStore>("HoglakeCatalogStore")

    /**
     * The binding resolved for this request's `{catalog}`, cached so the
     * namespace gate and the handler resolve a mount once (plan row 1.3h:
     * "cache the binding per request"). A request names one catalog, so a
     * single entry suffices; only a successful resolution is cached. It
     * holds what was handed out and, for a local store, the store behind
     * the view ([Handed]).
     */
    private val boundCatalog = AttributeKey<Pair<String, Handed>>("HoglakeCatalogBinding")

    /**
     * Under auth this hands out the caller's view of the store ([asView]),
     * never a [HogliteCatalogStore] itself: `forCatalog(...) as?
     * HogliteCatalogStore` is null there and quietly takes the PostgreSQL
     * path. Choose a backend from the store itself, as [handOut] does.
     *
     * Return one request-scoped hoglite store, or the process's PostgreSQL
     * singleton. Every catalog route calls this before any service or body
     * work, so a mount is refused here on every route it has no reader for,
     * and so is a remote schema the route's path names.
     */
    fun forCatalog(
        call: ApplicationCall,
        catalog: String,
    ): CatalogStore =
        when (val binding = resolve(call, catalog)) {
            is CatalogBinding.Local -> binding.store
            is CatalogBinding.RemoteSchema -> throw remoteSchemaRefusal(call, binding.label)
            is CatalogBinding.Served -> throw servedNamespaceRefusal(call, binding.label)
        }

    /**
     * A served namespace resolves first, then verified placement, then the default
     * backend. In a catalog this server holds, a remote schema the request's
     * path names then takes the store's place, so the store is never asked
     * about that namespace.
     * Whatever [catalog] a handler passes, it resolves only when the caller's
     * token allows that name, and a remote schema only when the token allows
     * that too (auth/StoreEntitlement.kt).
     */
    override fun resolve(
        call: ApplicationCall,
        catalog: String,
    ): CatalogBinding {
        if (call.verifiedBackendAuthority?.isReadSession == true) {
            return readSessionBinding(call, catalog)
        }
        call.attributes.getOrNull(boundCatalog)?.let { (name, handed) -> if (name == catalog) return handed.binding }
        // Before any binding: a name resolves only when the caller's token allows it.
        call.requireCatalogEntitlement(catalog)
        // Before every other binding: a served namespace ignores the token's placement (`rtg`) too.
        val binding =
            servedBinding(call, catalog) ?: run {
                requirePlaced(call, catalog)
                val routing = call.hoglakeAuth.callerOrNull?.routing
                val routed = routing != null && routing.catalog == catalog
                val store =
                    when {
                        call.hoglakeAuth.callerOrNull?.kind == Caller.Kind.OPERATOR_READ_ONLY ->
                            defaultPostgres() ?: throw ReadOnlyOperator.refusal(
                                "read-only operator catalog access requires PostgreSQL",
                            )
                        call.hoglakeAuth.callerOrNull?.kind == Caller.Kind.OPERATOR_READ_WRITE ->
                            defaultPostgres() ?: throw ReadWriteOperator.refusal(
                                "read-write operator catalog access requires PostgreSQL",
                            )
                        routed -> routed(call, checkNotNull(routing))
                        else -> fallback(catalog)
                    }
                val hogliteVerified = routed && checkNotNull(routing).backend == BackendKind.HOGLITE
                pathSchema(call, catalog, store, hogliteVerified) ?: CatalogBinding.Local(store)
            }
        val handed = asView(call, catalog, binding)
        call.attributes.put(boundCatalog, catalog to handed)
        return handed.binding
    }

    /**
     * A caller whose `rtg` was ignored has no placement: only a served
     * namespace is open to it, so every other binding answers as a catalog
     * its token cannot see, before a mount, a remote or the default backend.
     */
    private fun requirePlaced(
        call: ApplicationCall,
        catalog: String,
    ) {
        call.refuseIgnoredRouting(catalog)
    }

    /**
     * The binding for a path that names a canonical `team_<id>` of a served
     * family, in a catalog this server does not hold: an operator reading the
     * source catalog itself keeps the normal local path. Only the canonical
     * name is served; a case variant or a padded id is not. The caller rule
     * refuses in every auth mode ([requireServedNamespaceEntitlement]), and
     * the source namespace is read once, for a caller that passes its token
     * checks. The stream half, when the family has one, is built only from
     * the team the rule returned, after it returned.
     */
    private fun servedBinding(
        call: ApplicationCall,
        catalog: String,
    ): CatalogBinding.Served? {
        val family = servedTeams ?: return null
        if (MountNames.isReserved(catalog)) return null
        // Only a scoped caller enters the served rule. Anyone else is handled as for any
        // catalog this server does not hold, so no refusal can say whether a name is served.
        if (call.hoglakeAuth.callerOrNull?.kind != Caller.Kind.SCOPED) return null
        val match = AuthPolicy.match(call.request.httpMethod, call.request.path())
        val namespace = match?.namespace?.takeIf { match.catalog == catalog } ?: return null
        val id = TeamNamespaces.id(namespace) ?: return null
        val store = defaultPostgres() ?: return null
        try {
            store.getCatalog(catalog)
            return null
        } catch (_: HoglakeException.NotFound) {
            // Not a catalog here: the served namespace is the only reading this path has.
        }
        // The rule reads the namespace's mark from the store itself, only for a caller that passes its token checks.
        val team = call.requireServedNamespaceEntitlement(catalog, namespace, family, id, store)
        val stream =
            family.stream?.let {
                StreamHalf(
                    checkNotNull(streamRead()) { "a served family has a stream, but no stream reader is wired" },
                    it,
                    team,
                    family.predicateField,
                    call.hoglakeAuth.callerOrNull?.predicates?.get(family.predicateField),
                    family.label,
                )
            }
        return CatalogBinding.Served(
            catalog,
            namespace,
            ServedNamespaceReader(store, family.sourceCatalog, namespace, catalog, stream, team.source),
            family.label,
        )
    }

    /**
     * The remote schema this request's path names in [catalog], through
     * [resolve]; null, and nothing resolved, for every other request. A
     * route that relays before it parses anything asks this, so the token
     * is checked here for [catalog] as it is in [resolve].
     */
    fun remoteSchema(
        call: ApplicationCall,
        catalog: String,
    ): CatalogBinding.RemoteSchema? {
        if (call.verifiedBackendAuthority?.isReadSession == true) {
            return readSessionBinding(call, catalog) as? CatalogBinding.RemoteSchema
        }
        call.requireCatalogEntitlement(catalog)
        return if (namedSchema(call, catalog) == null) null else resolve(call, catalog) as? CatalogBinding.RemoteSchema
    }

    /**
     * The only two bindings a dedicated read session gets from this selector
     * (docs/auth.md, "Read sessions on a remote schema"): on a Client, the
     * remote schema its path names; on a Host, the served namespace its path
     * names, under the unchanged rule of [servedBinding]. Never a local
     * store or a mount. The catalog check
     * comes first and answers for the catalog; every later failure is a
     * missing namespace.
     */
    private fun readSessionBinding(
        call: ApplicationCall,
        catalog: String,
    ): CatalogBinding {
        call.requireCatalogEntitlement(catalog)
        if (cfg?.readSessionRelayEnabled == true && namedSchema(call, catalog) != null) {
            return readSessionRemoteSchema(call, catalog)
        }
        val match = AuthPolicy.match(call.request.httpMethod, call.request.path())
        val authority = call.verifiedBackendAuthority
        if (authority?.storageGrants == null ||
            !ReadSessionProfile.isServedRoute(call.request.httpMethod, match, ::servesReadSession)
        ) {
            throw HoglakeException.NotFound("namespace")
        }
        // The gate and the handler both ask: the admitted binding is kept for the call, so the
        // placement and the namespace's mark are read once.
        call.attributes.getOrNull(boundCatalog)?.let { (name, handed) -> if (name == catalog) return handed.binding }
        val served = servedBinding(call, catalog) ?: throw HoglakeException.NotFound("namespace")
        call.attributes.put(boundCatalog, catalog to Handed(served))
        return served
    }

    /** Whether [namespace] is a canonical name of a family this server serves to a dedicated read session. */
    fun servesReadSession(namespace: String): Boolean =
        cfg?.readSession != null && servedTeams != null && TeamNamespaces.id(namespace) != null

    /**
     * The remote schema a dedicated read session's request path names (docs/auth.md, "Read sessions on a
     * remote schema"). Never a local store, a served namespace or a mount, and
     * nothing is cached for the call. The catalog check comes first and
     * answers for the catalog; every later failure is a missing namespace.
     * The session's verified Hoglite placement proves this server holds the
     * catalog, so no store is read, and the caller rule of §6.5c is the one
     * [pathSchema] applies to every caller.
     */
    private fun readSessionRemoteSchema(
        call: ApplicationCall,
        catalog: String,
    ): CatalogBinding.RemoteSchema {
        call.requireCatalogEntitlement(catalog)
        if (cfg?.readSessionRelayEnabled != true) throw HoglakeException.NotFound("namespace")
        val (schema, namespace) = namedSchema(call, catalog) ?: throw HoglakeException.NotFound("namespace")
        resolveReadSessionRouting(call, catalog, "namespace")
        val name = schema.match.schemaFor(namespace)
        call.requireRemoteSchemaEntitlement(catalog, name, namespace, schema.remoteNameFor(name), schema.name)
        return CatalogBinding.RemoteSchema(catalog, name, schema.host, schema.name)
    }

    /** The configured remote schema the path's `{namespace}` is, or is a case variant of; the namespace as named. */
    private fun namedSchema(
        call: ApplicationCall,
        catalog: String,
    ): Pair<RemoteSchemaHost, String>? {
        val schemas = mountHosts.remoteSchemas()
        if (schemas.isEmpty()) return null
        // The route table splits the path exactly as the router does, and
        // is what remoteSchemaRefusal reads the route's class from.
        val match = AuthPolicy.match(call.request.httpMethod, call.request.path())
        val namespace = match?.namespace?.takeIf { match.catalog == catalog } ?: return null
        return schemas.firstOrNull { it.match.covers(namespace) }?.let { it to namespace }
    }

    /**
     * The binding for a path that names a remote schema, reached only once
     * the token is known to allow [catalog], [catalog] is not a mount, and
     * a backend of this server ([store]) is the one that would serve it.
     * This is the one place the binding is handed out, and it is only when
     * the token allows the schema too: before the namespace gate lets a
     * scoped caller on and before any handler, so nothing is sent to the
     * Host for anyone else.
     *
     * A remote schema is a namespace of a catalog this server holds, so
     * the catalog must exist. The store proves it with one read, made only
     * for a caller the token check has passed, once per request (the binding
     * is cached); for a Hoglite placement ([hogliteVerified]) the verified
     * `rtg` proves it instead, because Hoglite refuses the caller's scoped
     * token on that read. A catalog nobody holds on PostgreSQL is still the
     * store's own 404. The entitlement check runs first, so nothing is sent
     * to the Host for a caller the token check refuses.
     */
    private fun pathSchema(
        call: ApplicationCall,
        catalog: String,
        store: CatalogStore,
        hogliteVerified: Boolean,
    ): CatalogBinding.RemoteSchema? {
        val (schema, namespace) = namedSchema(call, catalog) ?: return null
        val name = schema.match.schemaFor(namespace)
        call.requireRemoteSchemaEntitlement(catalog, name, namespace, schema.remoteNameFor(name), schema.name)
        if (!hogliteVerified) store.getCatalog(catalog)
        return CatalogBinding.RemoteSchema(catalog, name, schema.host, schema.name)
    }

    /** Whether this server configures any remote schema. */
    val hasRemoteSchemas: Boolean get() = mountHosts.remoteSchemas().isNotEmpty()

    /** Whether a dedicated read session's request for [namespace] is one this server relays: off unless configured. */
    fun relaysReadSession(namespace: String): Boolean =
        cfg?.readSessionRelayEnabled == true && isRemoteSchema(namespace)

    /** Whether [namespace] is a configured remote schema's name or a case variant: never a local namespace here. */
    fun isRemoteSchema(namespace: String): Boolean = mountHosts.remoteSchemas().any { it.match.covers(namespace) }

    /** The remote schemas a namespace listing of the local [catalog] shows this caller: those its token allows. */
    fun visibleRemoteSchemas(
        call: ApplicationCall,
        catalog: String,
    ): List<String> {
        call.requireCatalogEntitlement(catalog)
        val caller = call.hoglakeAuth.callerOrNull
        val schemas = mountHosts.remoteSchemas()
        val named =
            schemas
                .filter { it.match is MountMatch.Namespace }
                .associate { it.name to it.remoteNameFor(it.name) }
        val hasTeamFamily = schemas.any { it.match is MountMatch.NamespaceFamily }
        val teams = if (hasTeamFamily) caller.remoteTeamSchemas() else emptyList()
        return caller.remoteSchemasAmong(catalog, named) + teams
    }

    /**
     * Refuse a request on the local [catalog] that names a remote schema in
     * its body or query ([namespaces]): a commit's targets, a table
     * creation's namespace, a `namespace` parameter. The answer is the one
     * a path naming it gets: 404 unless the caller's token allows the
     * schema, then 403 for a write and 501 for a read. A no-op when none of
     * [namespaces] is a remote schema, and on a server that configures none.
     */
    fun refuseRemoteSchemas(
        call: ApplicationCall,
        catalog: String,
        namespaces: Collection<String>,
    ) {
        call.requireCatalogEntitlement(catalog)
        val schemas = mountHosts.remoteSchemas()
        if (schemas.isEmpty()) return
        for (namespace in namespaces) {
            val schema = schemas.firstOrNull { it.match.covers(namespace) } ?: continue
            if (resolve(call, catalog) !is CatalogBinding.Local) return
            val name = schema.match.schemaFor(namespace)
            call.requireRemoteSchemaEntitlement(catalog, name, namespace, schema.remoteNameFor(name), schema.name)
            throw remoteSchemaRefusal(call, schema.name)
        }
    }

    /**
     * The live tables of the local [catalog] that sit in a namespace a
     * remote schema hides, by UUID, each with that namespace's name: what a
     * route that addresses a table by UUID alone checks before it serves.
     * Empty, and nothing read, on a server that configures no remote schema.
     */
    fun hiddenTables(
        store: CatalogStore,
        catalog: String,
    ): Map<UUID, String> {
        if (!hasRemoteSchemas) return emptyMap()
        return store.listNamespaces(catalog).map { it.name }.filter(::isRemoteSchema)
            .flatMap { namespace -> store.listTables(catalog, namespace).map { it.tableUuid to namespace } }
            .toMap()
    }

    /** A hoglite listing must carry the token's single catalog as an explicit filter. */
    fun forListing(call: ApplicationCall): Listing {
        val caller = call.hoglakeAuth.callerOrNull
        if (caller?.kind?.isConsoleOperator() == true) {
            val store = defaultPostgres()
            return Listing(listed(call, store), catalogs = null, usePostgresTotals = store != null)
        }
        val routing = caller?.routing
        if (caller?.routingIgnored == true) {
            // No placement, so no catalog of this instance to list.
            return Listing(listed(call, fallback("")), emptySet(), usePostgresTotals = true)
        }
        return if (routing != null) {
            Listing(
                listed(call, routed(call, routing)),
                setOf(routing.catalog),
                usePostgresTotals = routing.backend == BackendKind.POSTGRES,
            )
        } else {
            Listing(listed(call, fallback("")), caller?.visibleCatalogs(), usePostgresTotals = true)
        }
    }

    /** Resolve sub-backends through the same request-scoped store and default policy. */
    fun uploads(
        call: ApplicationCall,
        catalog: String,
        postgres: UploadBackend,
    ): UploadBackend = uploads(call, catalog) { postgres }

    fun uploads(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> UploadBackend,
    ): UploadBackend = handOutSubBackend(call, catalog, postgres, ::BoundUploads) { it.uploadsBackend() }

    fun tableCreations(
        call: ApplicationCall,
        catalog: String,
        postgres: TableCreationBackend,
    ): TableCreationBackend = tableCreations(call, catalog) { postgres }

    fun tableCreations(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> TableCreationBackend,
    ): TableCreationBackend =
        handOutSubBackend(call, catalog, postgres, ::BoundTableCreations) { it.tableCreationsBackend() }

    fun alters(
        call: ApplicationCall,
        catalog: String,
        postgres: AlterBackend,
    ): AlterBackend = alters(call, catalog) { postgres }

    fun alters(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> AlterBackend,
    ): AlterBackend = handOutSubBackend(call, catalog, postgres, ::BoundAlters) { it.altersBackend() }

    fun views(
        call: ApplicationCall,
        catalog: String,
        postgres: ViewBackend,
    ): ViewBackend = views(call, catalog) { postgres }

    fun views(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> ViewBackend,
    ): ViewBackend = handOutSubBackend(call, catalog, postgres, ::BoundViews) { it.viewsBackend() }

    fun partitionStats(
        call: ApplicationCall,
        catalog: String,
        postgres: PartitionStatsBackend,
    ): PartitionStatsBackend = partitionStats(call, catalog) { postgres }

    fun partitionStats(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> PartitionStatsBackend,
    ): PartitionStatsBackend =
        handOutSubBackend(call, catalog, postgres, ::BoundPartitionStats) { it.partitionStatsBackend() }

    fun partitionListing(
        call: ApplicationCall,
        catalog: String,
        postgres: PartitionListingBackend,
    ): PartitionListingBackend = partitionListing(call, catalog) { postgres }

    fun partitionListing(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> PartitionListingBackend,
    ): PartitionListingBackend =
        handOutSubBackend(call, catalog, postgres, ::BoundPartitionListing) { it.partitionListingBackend() }

    fun partitionLookup(
        call: ApplicationCall,
        catalog: String,
        postgres: PartitionLookupBackend,
    ): PartitionLookupBackend = partitionLookup(call, catalog) { postgres }

    fun partitionLookup(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> PartitionLookupBackend,
    ): PartitionLookupBackend =
        handOutSubBackend(call, catalog, postgres, ::BoundPartitionLookup) { it.partitionLookupBackend() }

    /** Resolve options through the same request-scoped store as catalog operations. */
    fun options(
        call: ApplicationCall,
        catalog: String,
        postgres: OptionsBackend,
    ): OptionsBackend = options(call, catalog) { postgres }

    fun options(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> OptionsBackend,
    ): OptionsBackend = handOutSubBackend(call, catalog, postgres, ::BoundOptions) { it.optionsBackend() }

    fun expiry(
        call: ApplicationCall,
        catalog: String,
        postgres: ExpiryBackend,
    ): ExpiryBackend = expiry(call, catalog) { postgres }

    fun expiry(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> ExpiryBackend,
    ): ExpiryBackend = handOutSubBackend(call, catalog, postgres, ::BoundExpiry) { it.expiryBackend() }

    fun cleanup(
        call: ApplicationCall,
        catalog: String,
        postgres: CleanupBackend,
    ): CleanupBackend = cleanup(call, catalog) { postgres }

    fun cleanup(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> CleanupBackend,
    ): CleanupBackend =
        handOut(call, catalog, postgres, ::BoundCleanup) {
            val config = checkNotNull(cfg)
            val template = config.hogliteDataPathTemplate.ifEmpty { null }
            MetadataDbCleanupBackend(
                cfg = config,
                db = it.metadataDb,
                removalStore = removalStore(),
                resolveExpectedDataPath = { catName, catRow ->
                    HogliteDataPath.resolveForSurface(catName, catRow, template, "cleanup")
                },
            )
        }

    fun compaction(
        call: ApplicationCall,
        catalog: String,
        postgres: CompactionBackend,
    ): CompactionBackend = compaction(call, catalog) { postgres }

    fun compaction(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> CompactionBackend,
    ): CompactionBackend =
        handOut(call, catalog, postgres, ::BoundCompaction) {
            val template = checkNotNull(cfg).hogliteDataPathTemplate.ifEmpty { null }
            MetadataDbCompactionBackend(
                db = it.metadataDb,
                objectStore = objectStore(),
                defaults = hogliteCompactionConfig(),
                cursors =
                    compactionCursors.computeIfAbsent(checkNotNull(call.hoglakeAuth.callerOrNull?.routing).backendId) {
                        HogliteCompactionCursors()
                    },
                resolveExpectedDataPath = { catName, catRow ->
                    HogliteDataPath.resolveForSurface(catName, catRow, template, "compaction")
                },
                filterTrustedCandidate = { catName, trustedDataPath, cand ->
                    val prefix = StoragePrefix.of(trustedDataPath)
                    val paths = listOfNotNull(cand.path, cand.dv?.path)
                    val outside = paths.firstOrNull { p -> !prefix.admits(p) }
                    if (outside == null) {
                        true
                    } else {
                        Metrics.pathOutsideDataPath(catName, "compaction")
                        Audit.event(
                            "path_outside_data_path",
                            catName,
                            outside,
                            outcome = "invariant_violation",
                            detail =
                                "skipped from compaction planning: outside the catalog's data_path '$trustedDataPath'",
                        )
                        false
                    }
                },
            )
        }

    fun retirement(
        call: ApplicationCall,
        catalog: String,
        postgres: RetirementBackend,
    ): RetirementBackend = retirement(call, catalog) { postgres }

    fun retirement(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> RetirementBackend,
    ): RetirementBackend = handOutSubBackend(call, catalog, postgres, ::BoundRetirement) { it.retirementBackend() }

    fun hydratorMaintenance(
        call: ApplicationCall,
        catalog: String,
        postgres: HydratorMaintenanceBackend,
    ): HydratorMaintenanceBackend = hydratorMaintenance(call, catalog) { postgres }

    fun hydratorMaintenance(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> HydratorMaintenanceBackend,
    ): HydratorMaintenanceBackend =
        handOut(call, catalog, postgres, ::BoundHydratorMaintenance) {
            // Hoglite has no hydrator loop: the requeue then hydrates pending files (#675).
            val config = checkNotNull(cfg)
            val template = config.hogliteDataPathTemplate.ifEmpty { null }
            MetadataDbHydratorBackend(
                db = it.metadataDb,
                objects = objectStore,
                maxWholeObjectBytes = config.hydratorMaxWholeObjectBytes,
                maxFooterBytes = config.hogliteMaxFooterBytes,
                minFileBytes = config.hydratorMinFileBytes,
                resolveExpectedDataPath = { catName, catRow, base ->
                    if (template == null && !base.scoped) {
                        null
                    } else {
                        HogliteDataPath.resolveForSurface(catName, catRow, template, "hydrator")
                    }
                },
            )
        }

    fun maintenanceStatus(
        call: ApplicationCall,
        catalog: String,
        postgres: MaintenanceStatusBackend,
    ): MaintenanceStatusBackend = maintenanceStatus(call, catalog) { postgres }

    fun maintenanceStatus(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> MaintenanceStatusBackend,
    ): MaintenanceStatusBackend =
        handOut(call, catalog, postgres, ::BoundMaintenanceStatus) {
            val config = checkNotNull(cfg)
            MaintenanceStatusService.forStorage(
                storage =
                    MetadataDbMaintenanceStatusStorage(
                        db = it.metadataDb,
                        looplessTasks = setOf(MaintenanceTask.HYDRATOR),
                        fractionalCleanupAge = true,
                    ),
                expiryIntervalMs = config.expiryIntervalMs,
                cleanupIntervalMs = config.cleanupIntervalMs,
                compactionIntervalMs = config.compactionIntervalMs,
                retirementIntervalMs = config.retirementIntervalMs,
                smallFileThresholdBytes = config.compactionTargetBytes,
            )
        }

    /** Fleet reads require a configured PostgreSQL backend, not a tenant placement. */
    fun requirePostgresInstance() {
        if (cfg != null && cfg.defaultBackend == "none" && cfg.postgresBackendId.isEmpty()) {
            throw HoglakeException.NotSupported("this operation requires a PostgreSQL backend")
        }
    }

    /** Refuse PostgreSQL-only operations before any service or body work. */
    fun requirePostgres(
        call: ApplicationCall,
        catalog: String,
    ) {
        if ((local(call, catalog).store as? CatalogSubBackends)?.supportsPostgresOnlyOps == false) throw notOnHoglite()
    }

    private fun notOnHoglite() = HoglakeException.NotSupported("this operation is not supported on a hoglite backend")

    /**
     * The namespace table creation [operationId] of [catalog] was prepared
     * for, read from the backend itself: the input of the handler's own check
     * (api/TableCreationRoutes.kt), which decides before the handler asks the
     * caller's view. The view then finds it kept for the request.
     */
    fun creationNamespace(
        call: ApplicationCall,
        catalog: String,
        operationId: UUID,
        postgres: () -> TableCreationBackend,
    ): String {
        val local = local(call, catalog)
        val backend = (local.store as? CatalogSubBackends)?.tableCreationsBackend() ?: postgres()
        return backend.status(catalog, operationId).definition.namespace.also { local.grant?.found(operationId, it) }
    }

    /**
     * What [resolve] handed out for a catalog on this request ([binding]),
     * and for a local store the store itself and the grant its views ask
     * (auth/StoreGrant.kt).
     */
    private class Handed(
        val binding: CatalogBinding,
        val store: CatalogStore? = null,
        val grant: StoreGrant? = null,
    )

    /**
     * A local store leaves this class only as the caller's view of it
     * (BoundCatalogStore.kt), which holds every operation to this catalog
     * and to what the caller's token allows in it. With no caller resolved
     * (auth `off`) there is no grant, and the store itself is handed out.
     */
    private fun asView(
        call: ApplicationCall,
        catalog: String,
        binding: CatalogBinding,
    ): Handed {
        if (binding !is CatalogBinding.Local) return Handed(binding)
        val alwaysEnforce = (binding.store as? CatalogSubBackends)?.enforcesGrantAlways == true
        val grant =
            StoreGrant.of(call, catalog, binding.store, alwaysEnforce = alwaysEnforce)
                ?: return Handed(binding, binding.store)
        return Handed(CatalogBinding.Local(BoundCatalogStore(grant, binding.store)), binding.store, grant)
    }

    /** What [forCatalog] handed out, after every refusal it makes: for this class's backend choice. */
    private fun local(
        call: ApplicationCall,
        catalog: String,
    ): Handed {
        forCatalog(call, catalog)
        // forCatalog resolved [catalog] last, so the request's one entry is its.
        return call.attributes[boundCatalog].second
    }

    /**
     * The sub-backend of [catalog] for this request: the store's own
     * [CatalogSubBackends] provider or the PostgreSQL service, wrapped in
     * the caller's view ([view]).
     */
    private fun <T : Any> handOutSubBackend(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> T,
        view: (StoreGrant, T) -> T,
        subBackend: (CatalogSubBackends) -> T,
    ): T {
        val local = local(call, catalog)
        val backend = (local.store as? CatalogSubBackends)?.let(subBackend) ?: postgres()
        return local.grant?.let { view(it, backend) } ?: backend
    }

    /**
     * Selector-owned maintenance backend of [catalog] for this request
     * (`cleanup`, `compaction`, `hydratorMaintenance`, `maintenanceStatus`):
     * constructed from the hoglite store plus selector-owned resources
     * ([objectStore], [removalStore], cursor caches), or falling back to
     * the PostgreSQL service, and wrapped in the caller's view ([view]).
     */
    private fun <T : Any> handOut(
        call: ApplicationCall,
        catalog: String,
        postgres: () -> T,
        view: (StoreGrant, T) -> T,
        hoglite: (MetadataDbCatalogStore) -> T,
    ): T {
        val local = local(call, catalog)
        val backend = (local.store as? MetadataDbCatalogStore)?.let(hoglite) ?: postgres()
        return local.grant?.let { view(it, backend) } ?: backend
    }

    /** The catalog listing's store, as a view bound to no catalog: it lists the token's catalogs and nothing else. */
    private fun listed(
        call: ApplicationCall,
        store: CatalogStore?,
    ): CatalogStore? =
        store?.let {
            val alwaysEnforce = (it as? CatalogSubBackends)?.enforcesGrantAlways == true
            StoreGrant.of(call, null, it, alwaysEnforce = alwaysEnforce)
                ?.let { grant -> BoundCatalogStore(grant, it) }
                ?: it
        }

    /**
     * One bounded probe of a configured hoglite backend's standard pool,
     * on the client requests share with it (its breaker is bypassed, its
     * transport is not). For `HogliteBackendHealth`, which samples it
     * off the readiness path; `/healthz` never waits on it (#678).
     */
    fun hogliteReachable(id: UUID): Boolean = client(id).reachable()

    private fun fallback(catalog: String): CatalogStore =
        defaultPostgres() ?: throw HoglakeException.NotFound("catalog '$catalog'")

    private fun defaultPostgres(): CatalogStore? = postgres?.takeIf { cfg == null || cfg.defaultBackend == "postgres" }

    /**
     * The PostgreSQL store when this server has a PostgreSQL backend at all:
     * the default one, or the lazily opened one of `HOGLAKE_DEFAULT_BACKEND=none`
     * with `HOGLAKE_POSTGRES_BACKEND_ID` ([requirePostgresInstance]'s rule).
     * Unlike [defaultPostgres], a call on the result may open that backend.
     */
    private fun configuredPostgres(): CatalogStore? =
        postgres?.takeIf { cfg == null || cfg.defaultBackend == "postgres" || cfg.postgresBackendId.isNotEmpty() }

    /**
     * The catalogs of [configuredPostgres], for a hoglite create's data_path
     * check ([hogliteStore]). A read that loses PostgreSQL after the pool
     * opened (no connection from the pool, a connection dropped under the
     * query) is the same retryable 503 `backend_unavailable` as a lazy open
     * that fails (PostgresRuntime.kt), not the catch-all's 500: the create
     * may succeed once PostgreSQL answers again. Any other failure is
     * thrown as it is.
     *
     * The read is bounded on the client ([peerReadTimeoutMs],
     * [PostgresCatalogStore.listCatalogsWithin]): a connection PostgreSQL
     * stops answering on would otherwise hold the create, and the request
     * thread it runs on, until the kernel gives up on the socket. The
     * store reads it before its catalog operation, so no hoglite bulkhead
     * permit is held while it waits (HogliteCatalogStore.createCatalog). A
     * read that times out is a dropped connection, so the same 503. A store
     * that is not a [PostgresCatalogStore] is a test double, read unbounded.
     */
    private fun postgresPeers(): List<CatalogInfo> {
        val store = configuredPostgres() ?: return emptyList()
        return try {
            when (store) {
                is PostgresCatalogStore -> store.listCatalogsWithin(peerReadTimeoutMs)
                else -> store.listCatalogs(null)
            }
        } catch (e: Exception) {
            if (e is HoglakeException || !e.isPostgresConnectivityFailure()) throw e
            log.error(e) { "PostgreSQL catalog read for a hoglite create's data_path check failed" }
            throw HoglakeException.BackendUnavailable("PostgreSQL backend is unavailable").apply { initCause(e) }
        }
    }

    private fun routed(
        call: ApplicationCall,
        routing: Routing,
    ): CatalogStore =
        when (routing.backend) {
            BackendKind.POSTGRES -> postgres ?: throw HoglakeException.NotFound("catalog '${routing.catalog}'")
            BackendKind.HOGLITE ->
                call.attributes.computeIfAbsent(requestStore) {
                    val baseClient = client(routing.backendId)
                    val requestClient =
                        if (baseClient.usesStaticAuth) {
                            // Database credentials do not forward the caller JWT, so enforce any
                            // auth refusal that `warn` mode recorded before touching the backend.
                            call.attributes.getOrNull(WarnRefusalKey)?.let { refusal ->
                                enforceStaticBackendRefusal(call, routing.catalog, refusal)
                            }
                            if (call.hoglakeAuth !is AuthState.Off && call.hoglakeAuth.callerOrNull == null) {
                                enforceStaticBackendRefusal(
                                    call,
                                    routing.catalog,
                                    HoglakeException.Unauthenticated(
                                        JwtViolation.NO_TOKEN,
                                        "a bearer token is required",
                                    ),
                                )
                            }
                            baseClient.forRequest()
                        } else {
                            // Before the store exists, so before any backend call in caller_jwt mode.
                            requireTokenLifetime(call, routing.catalog)
                            baseClient.forRequest(
                                token = call.verifiedBackendToken,
                                staticAuth = false,
                            )
                        }
                    hogliteStore(
                        routing,
                        requestClient,
                        operatorAuthority = call.hoglakeAuth.callerOrNull?.kind?.isOperator() != false,
                    )
                }
        }

    private fun enforceStaticBackendRefusal(
        call: ApplicationCall,
        catalog: String,
        refusal: HoglakeException,
    ): Nothing {
        com.posthog.hoglake.observability.Audit.event(
            action = "auth_refused",
            catalog = catalog,
            obj = null,
            outcome = "refused",
            actor = call.hoglakeAuth.callerOrNull?.subject,
            detail = "${refusal.message} at=static_backend",
        )
        throw refusal
    }

    /**
     * Refuse a hoglite request on a long-running route ([LONG_RUNNING_ROUTES])
     * in `caller_jwt` mode whose token has less than
     * [Config.hogliteMinTokenLifetimeSeconds] left by hoglite's reckoning:
     * `exp` plus hoglite's leeway, from when it verified here.
     */
    private fun requireTokenLifetime(
        call: ApplicationCall,
        catalog: String,
    ) {
        val minimum = cfg?.hogliteMinTokenLifetimeSeconds ?: return
        if (minimum <= 0) return
        val route = AuthPolicy.match(call.request.httpMethod, call.request.path()) ?: return
        if (call.request.httpMethod to route.pattern !in LONG_RUNNING_ROUTES) return
        val authority = call.verifiedBackendAuthority ?: return
        val expiry = Jwt.seconds(Jwt.parse(authority.token).claims, "exp")
        val left = expiry + HogliteClient.TOKEN_LEEWAY_SECONDS - authority.verifiedAt
        if (left < minimum) {
            call.refuseTokenAtStore(
                HoglakeException.Unauthenticated(
                    JwtViolation.EXPIRED,
                    "the token has ${left}s left at the hoglite backend, under the ${minimum}s this operation " +
                        "requires; nothing ran: retry with a fresh token",
                ),
                catalog,
                at = "token_lifetime",
            )
        }
    }

    /**
     * Build a store from trusted placement. This method does not discover
     * catalogs or start background work. It checks no token, so it is not
     * part of the public surface: nothing in the server calls it.
     */
    internal fun forPlacement(placement: Routing): CatalogStore =
        when (placement.backend) {
            BackendKind.POSTGRES -> postgres ?: throw HoglakeException.NotFound("catalog '${placement.catalog}'")
            BackendKind.HOGLITE -> hogliteStore(placement, client(placement.backendId), operatorAuthority = true)
        }

    /**
     * Share store construction without sharing request authority.
     *
     * The store's create checks its data_path against the catalogs this
     * server can enumerate: the PostgreSQL catalogs of its PostgreSQL
     * backend, default or lazily opened ([configuredPostgres]). Those
     * catalogs exist whether or not a request has opened the backend yet,
     * so a hoglite create does open it (`HOGLAKE_DEFAULT_BACKEND=none`
     * with `HOGLAKE_POSTGRES_BACKEND_ID`), as a PostgreSQL-routed request
     * would; an open that fails, or a read that loses PostgreSQL after it
     * opened ([postgresPeers]), is that request's 503
     * `backend_unavailable`, and the create does not proceed unchecked.
     * The other direction, a PostgreSQL create against hoglite catalogs,
     * has nothing to read here: this server holds no list of hoglite
     * tenants, so it is checked by nothing (#741). Between hoglite
     * catalogs, `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE` places every create
     * at the template with its name, so two names are disjoint (one name
     * on two hoglite backends is not, #689). Without the template,
     * disjointness between hoglite catalogs on one backend lands with
     * #668, when the tenant create (`PUT /v1/tenants/{tenant}`) carries
     * the data_path for hoglite to check against the other tenants'
     * manifests; today it carries no body. Until then, and against
     * another server's PostgreSQL catalogs, disjointness is the
     * operator's responsibility.
     */
    private fun hogliteStore(
        placement: Routing,
        client: HogliteClient,
        operatorAuthority: Boolean,
    ): MetadataDbCatalogStore {
        val config = checkNotNull(cfg)
        val template = config.hogliteDataPathTemplate.ifEmpty { null }
        val tenantId = checkNotNull(placement.tenant)
        val tenantResolver =
            HogliteTenantResolver { catalog ->
                if (catalog == placement.catalog) {
                    tenantId
                } else {
                    throw HoglakeException.NotFound("catalog '$catalog'")
                }
            }
        val migrated =
            migratedTenants.computeIfAbsent(placement.backendId) {
                ConcurrentHashMap.newKeySet()
            }
        val inFlight = inFlightMigrations.computeIfAbsent(placement.backendId) { ConcurrentHashMap() }
        val db = HogliteMetadataDb(client, tenantResolver, migrated, inFlight)
        val lifecycle =
            HogliteCatalogLifecycle(
                db = db,
                peerCatalogs = ::postgresPeers,
                operatorAuthority = operatorAuthority,
                dataPathTemplate = template,
            )
        val colliding = CollidingNames(config.refuseCollidingNames)
        val readDataPath: (String, com.posthog.hoglake.persistence.MetadataDbCatalogReader.CatalogRow) -> String =
            { catName, catRow -> HogliteDataPath.resolveForRead(catName, catRow) }
        val retirement =
            MetadataDbRetirementBackend(
                db = db,
                batchSize = minOf(config.retirementBatch, HogliteDataPath.DEFAULT_RETIREMENT_BATCH),
                queueCeiling = config.retirementQueueCeiling,
                cursors = retirementCursors.computeIfAbsent(placement.backendId) { HogliteRetirementCursors() },
                cursorKey = { tenantId },
            )
        val expiry =
            MetadataDbExpiryBackend(
                db = db,
                purgePage = config.expiryPurgePage,
                purgeBudgetMs = config.expiryPurgeBudgetMs,
                retirement = retirement,
            )
        val uploads =
            MetadataDbUploadBackend(
                db = db,
                ledgerRetentionSeconds = config.removalLedgerRetentionSeconds,
                resolveServedDataPath = { catName, rowPath, served ->
                    val trusted = HogliteDataPath.trustedDataPath(catName, rowPath, served, template)
                    HogliteDataPath.placedDataPath(catName, trusted, template, "upload_claim") { placed ->
                        HoglakeException.DataPathUnverified(
                            "upload claim refused for catalog '$catName': its data_path does not match this " +
                                "server's placement '$placed' (HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE)",
                        )
                    }
                },
            )
        val partitions =
            MetadataDbPartitionsBackend(
                db = db,
                smallFileThresholdBytes = config.compactionTargetBytes,
                minInputFiles = config.compactionMinInputFiles,
                maxInputFiles = config.compactionMaxInputFiles,
            )
        val lookupAdmission =
            lookupAdmissions.computeIfAbsent(placement.backendId) {
                PartitionLookupAdmission(2)
            }
        val incarnation = HogliteDataPath.incarnationId(tenantId)
        val partitionLookup =
            MetadataDbPartitionLookupBackend(
                db = db,
                admissionKey = { tenantId },
                scopeKey = { _, _ -> incarnation },
                admission = lookupAdmission,
            )
        val scan =
            MetadataDbScanService(
                db = db,
                pageLimits = config.scanPageLimits,
                scopeKey = { _, _ -> incarnation },
            )
        return MetadataDbCatalogStore(
            db = db,
            lifecycle = lifecycle,
            collidingNames = colliding,
            refuseBlindPartitionedAppends = config.refuseBlindPartitionedAppends,
            resolveExpectedDataPath = readDataPath,
            resolveTrustedDataPath = { catName, catRow ->
                if (catRow.servedDataPath != null || template != null) {
                    HogliteDataPath.trustedDataPath(catName, catRow.dataPath, catRow.servedDataPath, template)
                } else {
                    null
                }
            },
            enforcesGrantAlways = client.usesStaticAuth,
            supportsPostgresOnlyOps = false,
            useExactHeadTotals = true,
            smallFileThresholdBytes = config.compactionTargetBytes,
            uploads = uploads,
            tableCreations = MetadataDbTableCreationBackend(db, colliding),
            alters = MetadataDbAlterBackend(db, colliding),
            views = MetadataDbViewBackend(db, colliding),
            partitions = partitions,
            partitionLookup = partitionLookup,
            options = OptionsService(MetadataDbOptionsStorage(db)),
            expiry = expiry,
            retirement = retirement,
            scan = scan,
            commits =
                com.posthog.hoglake.commit.MetadataDbCommitService(
                    db = db,
                    refuseBlindPartitionedAppends = config.refuseBlindPartitionedAppends,
                    resolveExpectedDataPath = readDataPath,
                ),
            offsets = com.posthog.hoglake.persistence.MetadataDbOffsetStore(db),
        )
    }

    private fun hogliteCompactionConfig(): CompactionConfig {
        val c = checkNotNull(cfg)
        return CompactionConfig(
            targetBytes = c.compactionTargetBytes,
            minInputFiles = c.compactionMinInputFiles,
            maxInputFiles = c.compactionMaxInputFiles,
            maxGroupsPerRun = c.compactionMaxGroupsPerRun,
            candidateHeadroom = c.compactionCandidateHeadroom,
            maxCandidates = c.compactionMaxCandidates,
            maxFanIn = c.compactionMaxFanIn,
            parallelGroups = c.compactionParallelGroups,
            inputOpenParallelism = c.compactionParallelInputOpens,
            claimsEnabled = c.compactionClaimsEnabled,
            claimTtlSeconds = c.compactionClaimTtlSeconds,
            nestedSortExpansion = c.compactionNestedSortExpansion,
            sortedHeapBytes = c.compactionSortedHeapBytes,
            spillBytes = c.compactionSpillBytes,
            spillDir = java.nio.file.Path.of(c.compactionSpillDir),
            verifyMinBytes = c.compactionVerifyMinBytes,
            maxNodesPerRow = c.compactionMaxNodesPerRow,
            codec =
                ParquetRewriter.OutputCodec.parse(
                    c.compactionCodec,
                    c.compactionZstdLevel,
                ),
            variantCompaction = c.compactionVariant,
            variantCompactionCatalogs = c.compactionVariantCatalogs,
            timeBucketHours = c.compactionTimeBucketHours,
        )
    }

    private fun client(id: UUID): HogliteClient =
        clients.computeIfAbsent(id) {
            HogliteClient.fromConfig(checkNotNull(cfg).hogliteBackends.getValue(it))
        }

    data class Listing(
        val store: CatalogStore?,
        val catalogs: Set<String>?,
        /** Only PostgreSQL catalogs can use the PostgreSQL sampler's name-keyed totals. */
        val usePostgresTotals: Boolean,
    )

    private companion object {
        /**
         * [peerReadTimeoutMs]'s default: the request pool's 5 s acquisition
         * timeout (Database.dataSource), for a read of `hog_catalog` that
         * takes milliseconds when PostgreSQL answers.
         */
        const val PEER_READ_TIMEOUT_MS = 5_000

        private val LOCAL_COLUMN_KEYS = setOf("name", "type", "type_params", "nullable", "children", "comment")
        private const val LOCAL_COLUMN_MAX_NODES = 1024

        /**
         * The routes selected for [requireTokenLifetime], by method and
         * AuthPolicy pattern: the ones whose hoglite request runs a number
         * of transactions that grows with the catalog's backlog, under one
         * token. Expiry (floor, purge pages), cleanup (claims, drains, ledger
         * purges), compaction (claims, publishes), rehydrate (the requeue,
         * then its run row; every maintenance run adds one), the catalog
         * drop (fence, release, delete) and the upload sweep (a fence per
         * claim). Other routes can run more than one (a table-creation
         * abort runs lazy expiry around its own write, a guarded publish a
         * reject after it), but a fixed few, on a short request; a token
         * that lapses between them still answers `commit_outcome_unknown`.
         */
        val LONG_RUNNING_ROUTES =
            setOf(
                HttpMethod.Post to "/v1/catalogs/{catalog}/maintenance/expire",
                HttpMethod.Post to "/v1/catalogs/{catalog}/maintenance/cleanup",
                HttpMethod.Post to "/v1/catalogs/{catalog}/maintenance/compact",
                HttpMethod.Post to "/v1/catalogs/{catalog}/maintenance/rehydrate",
                HttpMethod.Delete to "/v1/catalogs/{catalog}",
                HttpMethod.Post to "/v1/catalogs/{catalog}/uploads/schedule-expired",
            )
    }
}
