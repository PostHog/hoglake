package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.posthog.hoglake.RequestAdmission
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.CatalogNotEmptyReason
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ChangesPlan
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.Column
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.ConsumerTableOffset
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DeleteFile
import com.posthog.hoglake.model.DroppedCatalog
import com.posthog.hoglake.model.FileColumnStats
import com.posthog.hoglake.model.FileOrderingBounds
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.FileStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionFieldValues
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.Snapshot
import com.posthog.hoglake.model.SnapshotChange
import com.posthog.hoglake.model.SnapshotResolution
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.SortSpec
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.StorageUsage
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.assignFieldIds
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.service.ScanPageBudget
import com.posthog.hoglake.service.ScanPageLimits
import com.posthog.hoglake.service.ScanPageToken
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.TableMetadata
import com.posthog.hoglake.service.columnsByFieldId
import com.posthog.hoglake.service.requireOperationMetadata
import com.posthog.hoglake.storage.StoragePrefix
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.NamespaceContainmentFilter
import com.posthog.hoglake.store.NamespaceFence
import java.time.Instant
import java.util.UUID

/**
 * Maps a catalog name to the hoglite tenant id that holds the catalog.
 *
 * The caller owns this mapping. [HogliteCatalogStore] does not keep a
 * registry of catalogs, and it does not mint tenant ids. A routing layer
 * supplies the mapping (for example from the request token or from a
 * routing service). Throw [HoglakeException.NotFound] for a catalog that
 * has no tenant.
 *
 * Give each incarnation of a catalog name its own tenant id (for example
 * a suffix that changes on each create). Then a drop that resumes late
 * cannot delete a catalog that was created again with the same name.
 */
fun interface HogliteTenantResolver {
    fun tenantFor(catalog: String): String
}

/**
 * A hoglake catalog store on hoglite: every catalog is one hoglite
 * TENANT, and every operation is one hoglite transaction (writes) or one
 * read-only query (reads). The semantics are hoglake's own — the OCC
 * guards, snapshot allocation, history-preserving deletion vectors and
 * idempotent publication that CommitService/CatalogService implement
 * against Postgres — re-expressed against hoglite's single-round-trip
 * transaction API, where the per-tenant serialization hoglite already
 * provides replaces the per-catalog advisory lock.
 *
 * This class keeps no cross-catalog state. [tenants] tells it which
 * tenant holds a catalog. Cross-catalog rules (unique names, disjoint
 * data paths) belong to the component that owns the catalogs; the one
 * such rule this class applies, the data_path overlap check of
 * [createCatalog], runs over the catalogs that component hands it
 * through [peerCatalogs].
 *
 * It implements [CatalogStore], the seam used by the request-scoped backend selector.
 */
internal class HogliteCatalogStore(
    internal val client: HogliteClient,
    /** Catalog name -> tenant id. See [HogliteTenantResolver]. */
    private val tenants: HogliteTenantResolver,
    /**
     * The catalogs of this server's OTHER backend, read when a create
     * checks its data_path for overlap ([createCatalog]). The selector
     * passes the PostgreSQL catalogs of a server with a PostgreSQL
     * backend, default or lazily opened; nothing else enumerates
     * catalogs here, because the server keeps no list of hoglite
     * tenants, so the reverse (a PostgreSQL create against hoglite
     * catalogs) is checked by nothing. Between hoglite catalogs,
     * [dataPathTemplate] keeps creates apart: it places each at the
     * template with its name, and a catalog name holds no `/`, so two
     * names get disjoint placements (one name on two hoglite backends
     * gets the same one, #689). On one backend hoglite also checks the
     * data_path the tenant create carries against every other tenant's
     * (#668, 409 `data_path_overlap`); against another server's
     * PostgreSQL catalogs it is the operator's. The default sees none.
     */
    private val peerCatalogs: () -> List<CatalogInfo> = { emptyList() },
    /** CommitService's blind-partitioned-append enforcement flag, for the commit port. */
    internal val refuseBlindPartitionedAppends: Boolean = false,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this store and its ports stage the
     * refusal of a name that collides with a live sibling after ASCII case
     * folding. The same class the PostgreSQL services take.
     */
    internal val collidingNames: com.posthog.hoglake.service.CollidingNames =
        com.posthog.hoglake.service.CollidingNames(),
    internal val ledgerRetentionSeconds: Long = com.posthog.hoglake.service.CleanupService.LEDGER_RETENTION_SECONDS,
    internal val smallFileThresholdBytes: Long = 512L * 1024 * 1024,
    internal val minInputFiles: Int = com.posthog.hoglake.compaction.CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    internal val maxInputFiles: Int = com.posthog.hoglake.compaction.CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
    internal val partitionLookupAdmission: HoglitePartitionLookupAdmission = HoglitePartitionLookupAdmission(),
    private val operatorAuthority: Boolean = true,
    internal val expiryPurgePage: Int = com.posthog.hoglake.service.ExpiryService.PURGE_PAGE,
    internal val expiryPurgeBudgetMs: Long = com.posthog.hoglake.service.ExpiryService.PURGE_BUDGET_MS,
    internal val retirementBatch: Int = HogliteRetirement.DEFAULT_BATCH,
    internal val retirementQueueCeiling: Long = HogliteRetirement.DEFAULT_QUEUE_CEILING,
    /** Where retirement runs resume; the selector shares one per backend across request-scoped stores. */
    internal val retirementCursors: HogliteRetirementCursors = HogliteRetirementCursors(),
    /**
     * HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE, or null: every catalog's `data_path`, `{catalog}` its name.
     * [createCatalog] refuses any other, and [HogliteHydrator] reads footers only under it (#675).
     */
    internal val dataPathTemplate: String? = null,
    /** HOGLAKE_SCAN_PAGE_*: the bounds of one page of [planScanPage], the same as PostgreSQL's. */
    internal val scanPageLimits: ScanPageLimits = ScanPageLimits.DEFAULT,
) : CatalogStore, com.posthog.hoglake.store.CatalogSubBackends {
    internal val json: ObjectMapper = jacksonObjectMapper()

    internal val usesStaticAuth: Boolean get() = client.usesStaticAuth

    override val enforcesGrantAlways: Boolean get() = usesStaticAuth

    override val supportsPostgresOnlyOps: Boolean get() = false

    override fun uploadsBackend(): com.posthog.hoglake.service.UploadBackend = uploads

    override fun tableCreationsBackend(): com.posthog.hoglake.service.TableCreationBackend = tableCreations

    override fun altersBackend(): com.posthog.hoglake.service.AlterBackend = alters

    override fun viewsBackend(): com.posthog.hoglake.service.ViewBackend = views

    override fun partitionStatsBackend(): com.posthog.hoglake.service.PartitionStatsBackend = partitions

    override fun partitionListingBackend(): com.posthog.hoglake.service.PartitionListingBackend = partitions

    override fun partitionLookupBackend(): com.posthog.hoglake.service.PartitionLookupBackend = partitionLookup

    override fun optionsBackend(): com.posthog.hoglake.service.OptionsBackend = options

    override fun expiryBackend(): com.posthog.hoglake.service.ExpiryBackend = expiry

    override fun retirementBackend(): com.posthog.hoglake.service.RetirementBackend = retirement

    private val log = io.github.oshai.kotlinlogging.KotlinLogging.logger {}

    /**
     * Catalog APIs are synchronous: this re-entrant scope
     * follows their call stack, not a request-global mutable name cache. Nested
     * helpers reuse the SAME incarnation; concurrent requests have separate scopes.
     * If catalog work ever moves to another thread, its binding must be carried
     * explicitly rather than starting another operation there.
     */
    internal class CatalogOperation(val tenant: String) {
        @Volatile
        var missing: HoglakeException.NotFound? = null
    }

    private val operationBindings = ThreadLocal<MutableMap<String, CatalogOperation>>()

    /** Capture the existing incarnation. Worker threads never resolve the catalog name again. */
    internal fun captureCatalogOperation(catalog: String): CatalogOperation =
        checkNotNull(operationBindings.get()?.get(catalog)) { "catalog '$catalog' has no operation binding" }

    /** Install the captured binding for one blocking storage operation. Restore the caller's scope afterward. */
    internal fun <T> withCatalogOperation(
        catalog: String,
        operation: CatalogOperation,
        body: () -> T,
    ): T {
        val previous = operationBindings.get()
        val existing = previous?.get(catalog)
        check(existing == null || existing === operation) { "catalog operation binding differs" }
        if (existing === operation) return catalogOperation(catalog, body = body)
        operationBindings.set((previous?.toMutableMap() ?: mutableMapOf()).apply { put(catalog, operation) })
        try {
            return catalogOperation(catalog, body = body)
        } finally {
            if (previous == null) operationBindings.remove() else operationBindings.set(previous)
        }
    }

    /**
     * Bind [catalog] to ONE tenant id for the whole operation. The id is
     * resolved once, here, through [tenants]. Nested helpers reuse the
     * binding. If the catalog is dropped (and perhaps created again)
     * during the operation, the bound tenant answers 404 and the
     * operation fails NotFound; it never reaches another tenant.
     */
    @PublishedApi
    internal fun enterCatalogOperation(
        catalog: String,
        creating: Boolean = false,
    ): Boolean {
        if (operationBindings.get()?.containsKey(catalog) == true) {
            check(!creating) { "cannot bootstrap inside an existing catalog operation" }
            return false
        }
        val tenant = tenants.tenantFor(catalog)
        val bindings =
            operationBindings.get()
                ?: mutableMapOf<String, CatalogOperation>().also { operationBindings.set(it) }
        bindings[catalog] = CatalogOperation(tenant)
        return true
    }

    @PublishedApi
    internal fun finishCatalogOperation(
        catalog: String,
        entered: Boolean,
    ) {
        val bindings = checkNotNull(operationBindings.get())
        val binding = checkNotNull(bindings[catalog])
        if (entered) {
            bindings.remove(catalog)
            if (bindings.isEmpty()) operationBindings.remove()
        }
        // A broad catch must not acknowledge success after a bound 404,
        // nor allow a later write to run in another incarnation.
        binding.missing?.let { throw it }
    }

    /**
     * Run blocking work only. Never suspend or change threads inside [body].
     *
     * Under a dispatched request the operation holds ONE bulkhead permit
     * for its whole duration ([HogliteClient.underRequestPermit]), taken
     * before the tenant is bound: a full backend refuses the operation
     * before its first call, never between two of them. Nested scopes
     * run under the outer one's permit.
     */
    internal inline fun <T> catalogOperation(
        catalog: String,
        creating: Boolean = false,
        body: () -> T,
    ): T =
        client.underRequestPermit("operation on catalog '$catalog'") {
            val entered = enterCatalogOperation(catalog, creating)
            var failure: Throwable? = null
            try {
                return body()
            } catch (e: Throwable) {
                failure = e
                throw e
            } finally {
                try {
                    finishCatalogOperation(catalog, entered)
                } catch (secondary: Throwable) {
                    val original = failure
                    if (original == null) throw secondary
                    // Nested scopes may observe the same poison. Preserve the body's
                    // outcome (especially an ambiguous txid), without self/duplicate suppression.
                    if (original !== secondary && original.suppressed.none { it === secondary }) {
                        original.addSuppressed(secondary)
                    }
                }
            }
        }

    private fun missingCatalog(
        catalog: String,
        message: String = "catalog '$catalog'",
    ): HoglakeException.NotFound {
        val binding = operationBindings.get()?.get(catalog)
        binding?.missing?.let { return it }
        return HoglakeException.NotFound(message).also { binding?.missing = it }
    }

    // ==================== catalogs =========================================

    /**
     * Create the catalog's tenant and its schema. The tenant id comes from
     * [tenants]. Of the cross-catalog rules, only data_path placement
     * ([dataPathTemplate], when set) and the overlap check over
     * [peerCatalogs] run here, before the catalog operation (so before
     * its bulkhead permit and any engine call); unique names are the
     * caller's.
     *
     * The tenant create carries [dataPath], which hoglite stores in the
     * tenant manifest as the TRUSTED copy (see [HogliteClient]'s KDoc):
     * the `meta.data_path` row written below is the tenant's own,
     * writable copy, and every S3-acting path reads the manifest's
     * instead. A tenant that already holds a different data_path (or none)
     * is AlreadyExists: the manifest's value is set at create or never,
     * so the catalog has to be dropped before it can move. An engine that
     * does not echo the value stored it nowhere hoglake can trust, and
     * the create fails rather than bootstrap a catalog whose maintenance
     * would be refused for good ([HoglakeException.DataPathUnverified]).
     * hoglite's own overlap refusal (409 `data_path_overlap`: another
     * tenant of the backend owns a prefix that equals, contains or lies
     * under this one) is the rule [CatalogService.createCatalog] applies
     * between PostgreSQL catalogs, and surfaces as the same 422
     * [HoglakeException.Validation].
     *
     * "ALREADY EXISTS" IS DECIDED FROM THE TENANT'S META, never from
     * hoglite's answer. The tenant is probed first ([probeTenant]:
     * absent, present without hoglake's schema, or holding a catalog);
     * one that holds a catalog is AlreadyExists before any PUT. hoglite's
     * create answer says `existing: true` only when ANOTHER pod holds the
     * tenant; a pod that holds it itself, or that takes it over from an
     * expired owner, answers a duplicate create exactly like a fresh one,
     * so that field can tell a create of a live catalog from a new
     * tenant only by luck, and nothing here reads it.
     *
     * A FAILED CREATE NEVER DELETES A TENANT. When the bootstrap is
     * refused (no served data_path) or fails, the tenant stays and the
     * failure surfaces as it is. hoglite cannot tell a create that made
     * the tenant from one that found it (see above), so no answer here is
     * proof that a tenant holds nothing worth keeping. A retry with the
     * same data_path completes the create: the probe finds no catalog, the
     * PUT is idempotent, and the bootstrap runs. A tenant left with a
     * different data_path, or without one (an older hoglited), can never
     * be completed (the manifest's value is set at create or never): an
     * operator removes it (server/README.md, "Hoglite cleanup"), because
     * [dropCatalog] refuses to delete a tenant with no `meta` table.
     *
     * Creates are SERIALIZED per backend within this process
     * ([HogliteClient.createLock], shared by every client and store of
     * the backend; a store is built per request, so a lock of its own
     * would serialize nothing): hoglite's overlap scan runs without a
     * cross-tenant lock, so two concurrent creates of different tenants
     * with overlapping paths can both pass it, and two creates of the
     * same tenant can both find it absent. Within one hoglake process
     * they cannot. ACROSS PODS NO SERIALIZATION IS PROVIDED: hoglite's
     * overlap check is the only cross-pod guard, with that known race
     * between two concurrent creates (hoglite's README says to serialize
     * creates in front of it).
     *
     * A fresh txid per CALL: a same-name create is a 409, so the guard,
     * not hoglite's dedup, answers a second create. The client's own
     * retries reuse the txid, so one call applies at most once.
     */
    override fun createCatalog(
        name: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): CatalogInfo {
        validateCatalogName(name)
        CatalogService.validateDataPath(dataPath)
        CatalogService.validateHogliteDataPath(dataPath)
        // The template is what bounds the hydrator's reads: a catalog placed elsewhere would have its
        // files refused, and one placed at another catalog's template path inside that one's bound.
        dataPathTemplate?.let { HogliteHydrator.placement(it, name) }?.let { placed ->
            if (dataPath.trimEnd('/') != placed) {
                throw HoglakeException.Validation(
                    "data_path '${Identifiers.cap(dataPath)}' is not this server's Hoglite placement for " +
                        "catalog '$name', '$placed' (HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE)",
                )
            }
        }
        // The data_path must be disjoint from every catalog this
        // server can see, both directions, as CatalogService.createCatalog
        // refuses it on PostgreSQL (#666): a catalog on another's
        // prefix can register the other's objects, drop them, and
        // have cleanup delete them from under it. The template
        // above keeps Hoglite placements apart from each other, not
        // from a PostgreSQL catalog under the same prefix, so this
        // runs with it too, after it, so a misplaced create reads
        // nothing. A same-name PostgreSQL catalog is still another
        // catalog on this backend, so it is not skipped. Before the
        // tenant PUT, so a refused create leaves no tenant behind.
        // Not serialized against a concurrent PostgreSQL create. Outside
        // the catalog operation, as every check above it: none needs the
        // tenant, and the read waits on PostgreSQL (its pool, its lazy
        // open, a 5 s socket bound), which must not hold a permit of this
        // hoglite backend's bulkhead while it does.
        peerCatalogs().forEach { CatalogService.refuseDataPathOverlap(dataPath, it) }
        return catalogOperation(name, creating = true) {
            val tenantId = boundTenant(name)
            synchronized(client.createLock) {
                for ((otherTenant, otherPath) in client.liveDataPaths) {
                    if (otherTenant != tenantId) {
                        CatalogService.refuseDataPathOverlap(
                            dataPath,
                            CatalogInfo(0, otherTenant, otherPath, 0, 0),
                        )
                    }
                }
                val before = probeTenant(name, tenantId)
                if (before is TenantProbe.Bootstrapped) throw alreadyExists(name, dataPath, before.dataPath)
                val createdTenant =
                    try {
                        // When adopting an already-existing unbootstrapped tenant, omit data_path so a legacy
                        // engine does not reject with data_path_mismatch if the empty tenant had no manifest
                        // data_path; any existing legacy manifest data_path is still echoed in the header and
                        // validated below.
                        val createDataPath = if (before is TenantProbe.Unbootstrapped) null else dataPath
                        backendCall(name) { client.createTenant(tenantId, createDataPath) }
                    } catch (r: HogliteRejected) {
                        throw createRefusal(name, dataPath, r)
                    }
                val servedPath = createdTenant.dataPath
                if (servedPath != null && servedPath.trimEnd('/') != dataPath.trimEnd('/')) {
                    throw alreadyExists(name, dataPath, servedPath)
                }
                if (dataPathTemplate == null && servedPath == null) {
                    // Never delete the tenant here: `before is TenantProbe.Absent` only observed state before
                    // PUT, and another replica with a placement template configured may concurrently create and
                    // bootstrap the same tenant before this replica reaches a DELETE. Leave the tenant
                    // unbootstrapped so a subsequent retry (once HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE is set)
                    // finds TenantProbe.Unbootstrapped and bootstraps it safely.
                    throw HoglakeException.BackendUnavailable(
                        "cannot create Hoglite catalog '$name' without HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE: " +
                            "the engine returned no ${HogliteClient.DATA_PATH_HEADER} and no placement template " +
                            "is configured",
                    )
                }
                probeForeignKeys(name, tenantId)
                // The answer is the meta row read IN the bootstrap's
                // transaction (#682), under the lock: a drop waiting on it
                // cannot remove the catalog between the bootstrap and it.
                val created = bootstrap(name, tenantId, dataPath, author, message).toCatalogInfo()
                client.liveDataPaths[tenantId] = created.dataPath.trimEnd('/')
                return created
            }
        }
    }

    /** What [probeTenant] found in a catalog's tenant before (and after) a create. */
    private sealed interface TenantProbe {
        /** No tenant: a create's PUT makes it. */
        data object Absent : TenantProbe

        /** The tenant exists without hoglake's schema (a create failed between its PUT and its one transaction). */
        data object Unbootstrapped : TenantProbe

        /** The tenant holds a catalog; [dataPath] is the manifest's, or null on a legacy tenant. */
        data class Bootstrapped(val dataPath: String?) : TenantProbe
    }

    /**
     * Whether [tenant] exists and holds hoglake's schema, from one read
     * of [META_TABLE_EXISTS_SQL]. A 404 is the absent tenant; an
     * authority refusal is mapped; a refusal [mapRejected] reads as
     * [HoglakeException.Validation] (a refused statement: 400, 409, 422,
     * `refused`, `out_of_memory`) is a 503, as in [probeForeignKeys]: the
     * read is the store's own, so the engine refusing it says the engine
     * cannot answer, never that the caller's request was wrong. Any other
     * refusal (a read-guard answer, an unclassified server failure)
     * surfaces as the client raised it, as [backendCall] would.
     */
    private fun probeTenant(
        catalog: String,
        tenant: String,
    ): TenantProbe {
        val result =
            try {
                client.query(tenant, META_TABLE_EXISTS_SQL, emptyList())
            } catch (r: HogliteRejected) {
                if (tenantAbsent(r)) return TenantProbe.Absent
                if (r.status == 401 || r.status == 403) throw mapRejected(catalog, r)
                if (mapRejected(catalog, r, probeMigration = false) is HoglakeException.Validation) {
                    throw HoglakeException.BackendUnavailable(
                        "hoglite refused to read tenant '$tenant' before the create (${r.status}: ${r.body}); " +
                            "the create cannot tell whether it already holds a catalog",
                    )
                }
                throw r
            }
        return if (result.firstRow()!![0].asLong() == 0L) {
            TenantProbe.Unbootstrapped
        } else {
            val held = runCatching { client.query(tenant, metaSql).firstRow()?.get(1)?.asString() }.getOrNull()
            TenantProbe.Bootstrapped(held)
        }
    }

    /**
     * The AlreadyExists for a create of [name] at [dataPath] on a tenant
     * that holds a catalog under [held] (the manifest's data_path, null on
     * a legacy tenant): the plain duplicate when the paths agree, else
     * the one a `data_path_mismatch` would have said.
     */
    private fun alreadyExists(
        name: String,
        dataPath: String,
        held: String?,
    ): HoglakeException.AlreadyExists =
        if (held == dataPath) {
            HoglakeException.AlreadyExists("catalog '$name' already exists")
        } else {
            HoglakeException.AlreadyExists(
                "catalog '$name' already has a tenant whose data_path is not '$dataPath' " +
                    "(a tenant's data_path is set at create and never changes; drop the catalog first)",
            )
        }

    /** The hoglake refusal for a final answer of the tenant create. */
    private fun createRefusal(
        name: String,
        dataPath: String,
        r: HogliteRejected,
    ): Throwable =
        when {
            // The probe found no catalog in the tenant, so this is a tenant
            // a failed create left (an older engine's, with no data_path, or
            // one created at another path): it cannot take this path, and
            // the API does not delete it ([dropCatalog]).
            r.status == 409 && rejectionCode(r) == HogliteClient.CODE_DATA_PATH_MISMATCH ->
                HoglakeException.AlreadyExists(
                    "catalog '$name' has a hoglite tenant with no catalog in it whose data_path is not " +
                        "'${Identifiers.cap(dataPath)}' (a create that failed, perhaps on an engine from " +
                        "before the trusted data_path); a tenant's data_path is set at create and never " +
                        "changes, so an operator removes the tenant before the catalog can be created " +
                        "(server/README.md, Hoglite cleanup)",
                )
            // hoglite's own validation of the path: malformed, or inside the
            // engine's own storage. CatalogService's check runs first, so
            // this is hoglite knowing something hoglake does not; a request
            // refusal (422), in the engine's words, never a 500.
            r.status == 400 && rejectionCode(r) == HogliteClient.CODE_INVALID_DATA_PATH ->
                HoglakeException.Validation(
                    "hoglite refused data_path '${Identifiers.cap(dataPath)}' for catalog '$name': " +
                        rejectionDetail(r),
                )
            // PostgreSQL's overlap answer, in its redacted words
            // (CatalogService.refuseDataPathOverlap): one condition, one
            // error, whichever store refuses it. hoglite's detail names the
            // other TENANT and its data_path, which this backend cannot map
            // back to a catalog the caller may know, so no caller reads it
            // (PostgreSQL shows the other catalog only to a token that
            // names it, StoreGrant.createRefusal); the log keeps it.
            r.status == 409 && rejectionCode(r) == HogliteClient.CODE_DATA_PATH_OVERLAP -> {
                log.warn { "catalog '$name': hoglite refused data_path as overlapping: ${rejectionDetail(r)}" }
                HoglakeException.Validation(
                    "data_path '${Identifiers.cap(dataPath)}' overlaps another catalog's; " +
                        "catalog data_paths must be disjoint",
                )
            }
            // Every other final answer surfaces as the client raised it,
            // as before this field existed.
            else -> r
        }

    /**
     * The catalog's schema, after the tenant create answered [served]:
     * refused (BackendUnavailable) unless hoglite echoed [dataPath] as the
     * tenant's trusted copy, then bootstrapped in ONE transaction, which
     * also reads the new meta row back (with the data_path hoglite served
     * beside it): the create's answer.
     */
    private fun bootstrap(
        name: String,
        tenantId: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): MetaRow {
        val boot = HogliteTx()
        // The schema is bootstrapped in ONE transaction, so the meta
        // table exists exactly when an earlier create committed.
        boot.expectZero(META_TABLE_EXISTS_SQL) {
            HoglakeException.AlreadyExists("catalog '$name' already exists")
        }
        // The schema's FOREIGN KEYs and cascades hold only on a connection
        // with PRAGMA foreign_keys on, which hoglite sets for every tenant
        // connection and lets no client change. The guard reads the flag on
        // the very connection that lays the schema down ([probeForeignKeys]
        // read it on a reader a moment ago) and refuses to bootstrap a
        // tenant without it: 503, so a caller retries once the engine is
        // fixed (HogliteSchema, Referential integrity).
        boot.expectScalar(1, FOREIGN_KEYS_PROBE_SQL) {
            HoglakeException.BackendUnavailable(foreignKeysOff(tenantId))
        }
        HogliteSchema.DDL.forEach { boot.add(it) }
        boot.add(
            "INSERT INTO meta(id, name, data_path) VALUES (1, ?, ?)",
            name,
            dataPath,
        )
        // Snapshot 0's ts comes from the engine's clock, like every later
        // snapshot's ([insertSnapshotRow]), so the clamp never starts
        // from a pod's time.
        boot.add(
            "INSERT INTO snapshots(id, ts, author, message, schema_version) " +
                "VALUES (0, ${HogliteSchema.NOW_SQL}, ?, ?, 0)",
            author,
            message,
        )
        // The answer is read IN the transaction: a read after it could
        // fail although the create applied, and invite its replay (#682).
        val created = boot.add(metaSql)
        val results =
            try {
                client.tx(tenantId, freshTxid("create-catalog"), null, boot.statements())
            } catch (g: HogliteGuardFailure) {
                throw boot.classify(g)
            } catch (r: HogliteRejected) {
                throw mapRejected(name, r)
            } catch (u: HoglakeException.CommitOutcomeUnknown) {
                // A DDL like the ones runTx classifies: a replay meets the
                // meta guard above and reads as its own 409 (#682).
                throw u.withReplay(WriteReplay.DDL)
            }
        return metaRow(name, results[created])
    }

    override fun getCatalog(name: String): CatalogInfo =
        catalogOperation(name) {
            meta(name).toCatalogInfo()
        }

    /**
     * The named catalogs, in a constant number of hoglite round trips
     * rather than one or more per catalog: the catalogs' meta rows, each
     * read from the tenant [tenants] names, through hoglite's
     * `/v1/query-batch` ([HogliteClient.queryBatch]): one request per
     * [listBatchSize] catalogs. An engine without the endpoint gets the
     * same reads one by one, [LIST_FALLBACK_PARALLELISM] at a time.
     *
     * This class keeps no list of catalogs, so the caller names them in
     * [visible]. A null [visible] ("all catalogs") is refused with
     * Validation, because there is no list to enumerate.
     *
     * A name that [tenants] does not know (NotFound), with no readable
     * tenant, or whose tenant holds another catalog, is skipped. A drop
     * that runs during the list must not fail the list. Any other
     * resolver failure fails the call.
     */
    override fun listCatalogs(visible: Set<String>?): List<CatalogInfo> {
        // TODO(wiring): a null visible set ("all catalogs") comes with auth off and from operator callers.
        // This adapter keeps no catalog list, so it refuses that request. A later change must design
        // the answer, for example a catalog list from the routing source.
        val names =
            visible ?: throw HoglakeException.Validation(
                "the hoglite backend keeps no list of catalogs; name the catalogs to list",
            )
        val bound =
            names.mapNotNull { name ->
                try {
                    name to tenants.tenantFor(name)
                } catch (_: HoglakeException.NotFound) {
                    log.warn { "catalog '$name' has no tenant; skipping" }
                    null
                }
            }
        // One permit for every chunk and retry of the list, held by the
        // request thread that waits for them (HogliteClient, "Bulkhead").
        val metas = client.underRequestPermit("list of ${bound.size} catalogs") { readMetas(bound) }
        return bound.indices.mapNotNull { i ->
            val name = bound[i].first
            val result = metas[i]
            val row = result?.firstRow()
            when {
                row == null -> {
                    log.warn { "catalog '$name' has no readable tenant; skipping" }
                    null
                }
                row[0] != name -> {
                    log.warn { "catalog '$name' resolved to a tenant whose meta names '${row[0]}'; skipping" }
                    null
                }
                else -> metaRow(name, row, result.dataPath).toCatalogInfo()
            }
        }
    }

    /** Catalogs per `/v1/query-batch` request; a test hook, so a test can force several. */
    internal var listBatchSize: Int = LIST_BATCH_SIZE

    /** Files per range of a pinned getTable's or listTables's totals; a test hook, so a test can force several. */
    internal var totalsRangeSize: Int = TOTALS_RANGE_SIZE

    /** Files per range of [partitionValues] and the partition reports; a test hook, so a test can force several. */
    internal var partitionRangeSize: Int = PARTITION_RANGE_SIZE

    /** Rows per page of [listConsumers] and [listOffsets]; a test hook, so a test can force several. */
    internal var offsetPageSize: Int = LISTING_PAGE_SIZE

    /** Bytes of counts [partitionValues] holds at once; a test hook, so a test can force several walks. */
    internal var partitionValuesHeldBytes: Long = PARTITION_VALUES_HELD_BYTES

    /** Called with the bytes of counts [partitionValues] holds after each statement; a test hook. */
    internal var partitionValuesHeld: ((Long) -> Unit)? = null

    /** Bytes of groups and small-file sizes a partition report holds ([HoglitePartitions]); a test hook. */
    internal var partitionReportHeldBytes: Long = PARTITION_REPORT_HELD_BYTES

    /** [partitionValues]'s bound per spec field on a request's walks; a test hook, so a test can run out of it. */
    internal var partitionValuesFieldDeadlineMs: Long = PARTITION_VALUES_FIELD_DEADLINE_MS

    /** Rows per range of [storageUsage]; a test hook, so a test can force several. */
    internal var storageRangeSize: Int = STORAGE_RANGE_SIZE

    /**
     * The meta read of each (name, tenant) in [bound], in order: the
     * result (its first row is the meta row, or absent when the tenant has
     * none; its data_path is the tenant's served one), or null when that
     * tenant does not exist (404). A 403 fails the call. Any other answer
     * for an item is retried on its own through [HogliteClient.query]
     * (which owns re-routing and the retry budget), and an item that still
     * fails fails the call, as a single [getCatalog] would. That covers a
     * whale-class tenant: the batch goes to the standard pool, which
     * answers that item 421 with the class, and the retry follows the hint
     * to the whale pool. An item's 401 carries no `Date`, so the first such
     * item is re-read alone, and its refusal fails the call with a `Date`.
     * That is often a relaying pod's, not the verifier's, so
     * [HogliteClient.authorityRefusal] judges each rule on the stricter of
     * it and hoglake's clock. The other 401 items are retried only when
     * that re-read succeeds, so a refused token costs one read more, not
     * one per item.
     */
    private fun readMetas(bound: List<Pair<String, String>>): List<HogliteQueryResult?> {
        val out = arrayOfNulls<HogliteQueryResult>(bound.size)
        val retry = mutableListOf<Int>()
        val refused = mutableListOf<Int>()
        val sql = metaSql
        val chunks = bound.indices.chunked(listBatchSize.coerceIn(1, HogliteClient.MAX_BATCH_READS))
        // The chunks are independent requests: sent together, a list costs
        // the slowest chunk's latency, not their sum.
        val chunkAnswers =
            parallelReads(chunks.indices.toList()) { c ->
                backendCall(bound[chunks[c].first()].first) {
                    client.queryBatch(chunks[c].map { HogliteClient.BatchRead(bound[it].second, sql) })
                }
            }
        for ((chunk, answers) in chunks.zip(chunkAnswers)) {
            if (answers == null) {
                retry += chunk
                continue
            }
            for ((k, i) in chunk.withIndex()) {
                val a = answers[k]
                when {
                    a.status == 200 -> out[i] = a.result!!
                    a.status == 404 -> out[i] = null
                    a.status == 403 -> throw mapRejected(bound[i].first, HogliteRejected(a.status, a.body))
                    a.status == 401 -> refused += i
                    else -> retry += i
                }
            }
        }
        refused.firstOrNull()?.let { i ->
            out[i] = readMetaOne(bound[i].first, bound[i].second, sql)
            retry += refused.drop(1)
        }
        if (retry.isNotEmpty()) {
            val rows = parallelReads(retry) { i -> readMetaOne(bound[i].first, bound[i].second, sql) }
            for ((k, i) in retry.withIndex()) out[i] = rows[k]
        }
        return out.toList()
    }

    private fun readMetaOne(
        catalog: String,
        tenant: String,
        sql: String,
    ): HogliteQueryResult? =
        try {
            client.query(tenant, sql, emptyList())
        } catch (r: HogliteRejected) {
            if (r.status == 404) null else throw mapRejected(catalog, r)
        }

    /**
     * [read] for each of [items], [LIST_FALLBACK_PARALLELISM] at a time, on
     * [fanoutPool]. The reads address explicit tenant ids, so they need no
     * operation binding on the pool's threads. They do carry the request's
     * admission ([RequestAdmission.carrying]): the request thread blocks
     * here until every one is done, so the workers' calls are the
     * request's — capped at its budget and under the permit [listCatalogs]
     * holds — not background work (#679). The first failure is rethrown
     * once every read has finished.
     *
     * Every read has finished, even when this thread is INTERRUPTED while
     * it waits: the carried admission is only good while the request
     * holds its permit, so the request thread does not leave the workers
     * behind to run under an admission that has been released (the next
     * one to start would take a permit of its own and the rest would run
     * under none). A read that has not started skips the engine; one in
     * flight finishes within its own capped budget. Then the interrupt
     * is restored and the list fails as a plain [HoglakeException.BackendUnavailable],
     * the way an interrupted call fails inside [HogliteClient].
     */
    private fun <T> parallelReads(
        items: List<Int>,
        read: (Int) -> T,
    ): List<T> {
        if (items.size == 1) return listOf(read(items[0]))
        val admission = RequestAdmission.current()
        val abandoned = java.util.concurrent.atomic.AtomicBoolean()
        val futures =
            items.map { i ->
                fanoutPool.submit<T?> {
                    if (abandoned.get()) null else RequestAdmission.carrying(admission) { read(i) }
                }
            }
        var failure: Throwable? = null
        var interrupted = false
        val results =
            futures.map { f ->
                var result: T? = null
                while (true) {
                    try {
                        result = f.get()
                        break
                    } catch (e: java.util.concurrent.ExecutionException) {
                        failure = failure ?: e.cause
                        break
                    } catch (_: InterruptedException) {
                        abandoned.set(true)
                        interrupted = true
                    }
                }
                result
            }
        if (interrupted) {
            Thread.currentThread().interrupt()
            throw HoglakeException.BackendUnavailable("interrupted while waiting for the list's hoglite reads")
        }
        failure?.let { throw it }
        @Suppress("UNCHECKED_CAST")
        return results as List<T>
    }

    private val fanoutPool: java.util.concurrent.ExecutorService by lazy {
        val n = java.util.concurrent.atomic.AtomicInteger()
        java.util.concurrent.Executors.newFixedThreadPool(LIST_FALLBACK_PARALLELISM) { r ->
            Thread(r, "hoglite-list-${n.incrementAndGet()}").apply { isDaemon = true }
        }
    }

    /**
     * Drop an EMPTY catalog: prove it empty and fence its writes in one
     * transaction, then release and delete its tenant. A retry after a
     * partial failure proceeds: the fence transaction itself is not
     * fenced. A failure that may follow the fence is an unknown outcome
     * that invites no retry (#682): the retry resolves the name again.
     * Its detail says how to tell: a fenced catalog refuses a namespace
     * create (a write that reaches its fence) as being dropped, and
     * DELETE again finishes that drop. An authority
     * refusal after the fence keeps its 401/403 and names the fence too,
     * unless a tenant DELETE whose answer was lost came before it
     * ([HogliteDeleteOutcomeUnknown]): then the catalog may be gone, and
     * the unknown outcome says to probe a catalog under the name with a
     * namespace create before any DELETE again. A DELETE answered 500 or
     * 502 (which may follow the delete) ends in that same outcome.
     *
     * A tenant with no catalog in it — no `meta` TABLE, so the schema
     * never bootstrapped (a create that failed between its tenant PUT and
     * its one transaction) — is NOT deleted: the drop answers 404, as for
     * any name with no catalog, and its detail names the way out. Such a
     * tenant is exactly what a create looks like between its PUT and its
     * bootstrap, and nothing this process holds fences a create running
     * on another replica ([HogliteClient.createLock] is per process), so
     * a delete on the strength of a schema read could remove a catalog
     * whose bootstrap landed after the read, with no fence and no
     * emptiness proof, while that create answers 201. A create with the
     * same data_path completes the catalog (then it drops as any other);
     * otherwise an operator removes the tenant (server/README.md, "Hoglite
     * cleanup"). A `meta` table WITHOUT its row is not that either: the
     * bootstrap is one transaction, so the row can only have been deleted
     * with raw SQL, and a tenant so damaged is refused
     * (BackendUnavailable), never deleted on the strength of the damage.
     *
     * A legacy tenant (no trusted data_path) can never drain its removal
     * queue, because cleanup refuses it ([trustedDataPath]), so its
     * `removals_pending` refusal says so and names the way out: an
     * operator deletes the tenant and its objects by hand. On any catalog
     * a removal row whose path lies outside the trusted prefix (written
     * around hoglake with raw SQL) never drains either, since the bounded
     * removal view refuses it per key; the refusal names that remedy too.
     */
    override fun dropCatalog(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog {
        if (!operatorAuthority) {
            throw HoglakeException.Forbidden("hoglite catalog deletion requires operator authority")
        }
        // One permit for the probe, the fence, the release and the delete
        // (HogliteClient, "Bulkhead"): a drop that has fenced is never
        // refused the rest by a full backend.
        return client.underRequestPermit("drop of catalog '$catalog'") { dropHeld(catalog, author, message) }
    }

    /** [dropCatalog] past its authority check, under the operation's permit. */
    private fun dropHeld(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog {
        val binding = operationBindings.get()?.get(catalog)
        binding?.missing?.let { throw it }
        val tenantId = binding?.tenant ?: tenants.tenantFor(catalog)
        val info =
            when (val probe = dropMetadata(catalog, tenantId)) {
                DropMetadata.Absent -> throw missingCatalog(catalog)
                DropMetadata.Unbootstrapped -> {
                    log.warn { "catalog '$catalog': its tenant holds no catalog; refusing the drop" }
                    throw missingCatalog(
                        catalog,
                        "catalog '$catalog': its hoglite tenant holds no catalog (a create failed before its " +
                            "bootstrap, or one is bootstrapping it now). A create with the same data_path " +
                            "completes it; the API never deletes such a tenant, because it cannot fence a " +
                            "create on another replica. To free the name, an operator removes the tenant " +
                            "(server/README.md, Hoglite cleanup)",
                    )
                }
                is DropMetadata.Present -> probe.meta
            }

        // The emptiness preconditions AND the write fence in ONE
        // transaction: the guards run in the resolution ORDER the
        // Postgres side documents (CatalogNotEmptyReason's KDoc is the
        // contract), and the same tx sets meta.dropping, which every
        // mutating tenant tx guards on (runTx's DROP_FENCE_SQL) — so no
        // namespace or commit can land between these
        // checks and the tenant deletion below. The fence tx itself
        // opts out of the fence (a retried drop after a partial failure
        // must be able to proceed).
        fun countNow(sql: String): Long =
            try {
                client.query(tenantId, sql, emptyList()).firstRow()!!.get(0).asLong()
            } catch (r: HogliteRejected) {
                throw mapRejected(catalog, r)
            }

        val fenceNow = HogliteSchema.now()
        val fence = HogliteTx()
        fence.expectOne(NAME_GUARD_SQL, catalog) { migrationRefusal(catalog, tenantId) ?: missingCatalog(catalog) }
        // A converged-schema migration's write freeze (2): without this guard a drop during the
        // freeze overwrites 2 with 1 and the migration then fails its cutover as "being dropped";
        // with it the drop waits, refused as a retryable 503. Only 2 is refused: a half-way
        // drop's 1 must still pass so a retry resumes it (#683).
        fence.expectZero("SELECT COUNT(*) FROM meta WHERE id = 1 AND dropping = $MIGRATING_DROP_FENCE") {
            migrationRefusalOr(catalog, tenantId) {
                HoglakeException.BackendUnavailable("catalog '$catalog' is being migrated; retry the drop")
            }
        }

        fun emptyGuard(
            sql: String,
            reason: CatalogNotEmptyReason,
            describe: (Long) -> String,
        ) {
            fence.expectZero(sql) {
                val n = countNow(sql)
                HoglakeException.CatalogNotEmpty(
                    "catalog '$catalog' is not empty: ${describe(n)}",
                    reason,
                )
            }
        }
        emptyGuard(
            "SELECT COUNT(*) FROM namespaces WHERE dropped_snapshot IS NULL",
            CatalogNotEmptyReason.LIVE_NAMESPACES,
        ) { "$it live namespace(s) remain" }
        emptyGuard(
            "SELECT (SELECT COUNT(*) FROM files WHERE end_snapshot IS NULL) + " +
                "(SELECT COUNT(*) FROM dvs WHERE end_snapshot IS NULL)",
            CatalogNotEmptyReason.TABLES_PENDING_RETIREMENT,
        ) { "$it live file row(s) await retirement" }
        emptyGuard(
            "SELECT (SELECT COUNT(*) FROM files) + (SELECT COUNT(*) FROM dvs)",
            CatalogNotEmptyReason.FILES_PENDING_EXPIRY,
        ) { "$it ended file row(s) await expiry" }
        emptyGuard(
            "SELECT COUNT(*) FROM removals WHERE drained_at IS NULL",
            CatalogNotEmptyReason.REMOVALS_PENDING,
        ) {
            if (info.dataPathTrusted) {
                "$it removal(s) are not drained (let cleanup drain them; a removal row whose path lies " +
                    "outside the catalog's data_path stays queued for good, and an operator deletes that row " +
                    "from the tenant: server/README.md, Hoglite cleanup)"
            } else {
                "$it removal(s) are not drained and never will be: the catalog predates the trusted " +
                    "data_path, so cleanup refuses it; have an operator delete its objects and its hoglite " +
                    "tenant by hand, then create the catalog again (server/README.md, Hoglite cleanup)"
            }
        }
        emptyGuard(
            "SELECT COUNT(*) FROM compaction_claims WHERE expires_at > '$fenceNow'",
            CatalogNotEmptyReason.ACTIVE_COMPACTION_CLAIMS,
        ) { "$it live compaction claim(s); a compactor may be mid-rewrite" }
        emptyGuard(
            "SELECT COUNT(*) FROM offsets",
            CatalogNotEmptyReason.CONSUMER_OFFSETS,
        ) { "$it consumer offset(s) remain" }
        emptyGuard(
            "SELECT COUNT(*) FROM uploads WHERE state = 'active'",
            CatalogNotEmptyReason.ACTIVE_UPLOADS,
        ) { "$it active upload claim(s) remain" }
        emptyGuard(
            "SELECT COUNT(*) FROM uploads WHERE state = 'abandoned' " +
                "AND (scheduled_at IS NULL OR expires_at > '$fenceNow')",
            CatalogNotEmptyReason.ABANDONED_UPLOADS_UNSETTLED,
        ) {
            "$it abandoned upload(s) are not settled (schedule them with POST .../uploads/schedule-expired, " +
                "or wait out their expiry window)"
        }
        fence.add("UPDATE meta SET dropping = 1 WHERE id = 1")
        // Not replay-safe, like the other DDLs (#682): the fence protects
        // THIS catalog, and the request names the catalog, not the
        // incarnation. A replay after another operator finished the drop
        // and recreated the name passes the same guards against the
        // empty replacement and deletes it.
        val fenceTxid = freshTxid("drop-fence")
        try {
            client.tx(tenantId, fenceTxid, null, fence.statements())
        } catch (g: HogliteGuardFailure) {
            throw fence.classify(g)
        } catch (r: HogliteRejected) {
            throw mapRejected(catalog, r)
        } catch (u: HoglakeException.CommitOutcomeUnknown) {
            // A read of the catalog does not show the fence, so the detail
            // names what does: a write refused as "being dropped".
            throw HoglakeException.CommitOutcomeUnknown(
                u.txid,
                "the drop's write fence may have applied; if a namespace create (a write that reaches the " +
                    "catalog's fence) now answers 404 'being dropped', sending DELETE again finishes the drop: " +
                    u.detail,
                WriteReplay.DDL,
                applied = u.applied,
                tokenLapsed = u.tokenLapsed,
            ).apply { initCause(u) }
        }

        // Order matters: the fence stops new writes, then the owner is
        // released so nothing in flight can re-materialize the tenant,
        // THEN its durable state ([deleteTenant]).
        //
        // The fence has applied, so a failure from here on is the fence's
        // unknown outcome, not a 503 that invites a replay (the replay
        // would meet the same hazard as the fence's own, above) nor a 4xx
        // or 500 that reads as the drop's own refusal. Only an authority
        // answer keeps its status.
        try {
            deleteTenant(catalog, tenantId)
        } catch (e: HogliteDeleteOutcomeUnknown) {
            // A DELETE whose answer was lost, or that answered 500 or 502,
            // may have removed the tenant, so whatever ended the call (a 401
            // or 403 on a retry included) says nothing about the fence: the
            // catalog may be gone, and a catalog under
            // the name now may be a replacement that a DELETE with fresh
            // authority would drop. No read tells the two apart (the
            // tenant, and a templated data_path, are functions of the
            // name), and only the original is fenced. Both are empty, so
            // a table- or namespace-scoped write answers 404 on either
            // for its own reason; the detail names the one write that
            // reaches the fence first, a namespace create. The probe and
            // the DELETE are not atomic, and the drop re-checks only the
            // name and emptiness, not the incarnation: an empty
            // replacement created in between is dropped.
            val failure = e.failure
            throw HoglakeException.CommitOutcomeUnknown(
                fenceTxid,
                "the catalog was fenced and the delete of its tenant may have applied: an attempt's answer was " +
                    "lost or did not say, and the call ended with: ${failure.message}. If GET of the catalog " +
                    "answers 404 the drop finished. Otherwise POST a namespace create to it (a write that reaches " +
                    "the catalog's fence): only a 404 whose detail says 'being dropped' means it is this catalog, " +
                    "still fenced, and sending DELETE again finishes the drop. Any other answer (a 201, or a 409 " +
                    "because the namespace already exists) means it is a replacement created since: do not send " +
                    "DELETE for the catalog, and drop the probe namespace only if the probe answered 201. The " +
                    "probe and the DELETE are not atomic: a replacement created between them is refused by the " +
                    "DELETE only if it is not empty (409 catalog_not_empty)",
                WriteReplay.DDL,
                applied = true,
                tokenLapsed =
                    (failure as? HoglakeException.CommitOutcomeUnknown)?.tokenLapsed == true ||
                        (failure as? HogliteRejected)?.status == 401,
            ).apply { initCause(e) }
        } catch (e: RuntimeException) {
            // An authority refusal keeps its status (and its type), but its
            // detail names the fence it leaves behind: a token that expires
            // inside this loop (#680) must not read as "nothing happened".
            val fenced =
                "the catalog is fenced (a namespace create, a write that reaches the fence, answers 404 " +
                    "'being dropped'), but releasing or deleting its tenant failed"
            val reauthorize = "$fenced; sending DELETE again with valid authority finishes the drop: ${e.message}"
            throw when (e) {
                is HoglakeException.Unauthenticated -> HoglakeException.Unauthenticated(e.reason, reauthorize)
                is HoglakeException.BackendRefusedAuthority -> HoglakeException.BackendRefusedAuthority(reauthorize)
                is HoglakeException.Forbidden -> HoglakeException.Forbidden(reauthorize)
                else ->
                    HoglakeException.CommitOutcomeUnknown(
                        fenceTxid,
                        "$fenced; while it stays fenced, sending DELETE again finishes the drop: ${e.message}",
                        WriteReplay.DDL,
                        applied = true,
                        tokenLapsed = (e as? HoglakeException.CommitOutcomeUnknown)?.tokenLapsed == true,
                    )
            }.apply { initCause(e) }
        }
        client.liveDataPaths.remove(tenantId)
        return DroppedCatalog(catalog, info.dataPath)
    }

    /**
     * Release and delete [catalog]'s tenant [tenantId]: the tail of
     * [dropCatalog], after its fence (the only caller: no path deletes a
     * tenant with no catalog in it). hoglite routes release AND delete to the owning pod (a
     * 421/503 rides the client's retry taxonomy) and answers release
     * idempotently once no live owner remains. The 409 catch is
     * transitional: an old engine (pre delete-routing) refuses a delete
     * under a live remote owner — release again and retry with a pause.
     * release answers 409 (not owned here) as success, so a caught 409 is
     * always the delete's. A DELETE whose answer was lost surfaces as
     * [HogliteDeleteOutcomeUnknown], which the caller classifies.
     */
    private fun deleteTenant(
        catalog: String,
        tenantId: String,
    ) {
        var fencingFailure: HogliteRejected? = null
        for (attempt in 0 until 3) {
            if (attempt > 0) Thread.sleep(200)
            try {
                client.release(tenantId)
                client.deleteTenant(tenantId)
                return
            } catch (e: HogliteRejected) {
                if (e.status == 409) fencingFailure = e else throw mapRejected(catalog, e)
            }
        }
        throw HoglakeException.BackendUnavailable(
            "hoglite refused to delete tenant '$catalog' three times in a row (a live owner " +
                "kept re-claiming it): ${fencingFailure?.body}",
        )
    }

    /**
     * The catalog's footprint, with the StorageUsageRepo contract.
     * Tracked bytes count EVERY file and DV row, ended rows included,
     * because those objects stay in storage until expiry or retirement.
     * Pending deletes count only removals that are not drained.
     * Overflow is an error, not a wrapped total.
     */
    override fun storageUsage(catalog: String): StorageUsage =
        catalogOperation(catalog) {
            meta(catalog)
            // It sums [storageRangeSize] files and DVs at a time, in id
            // order: one sum over every row scans the manifest and crosses
            // hoglited's 5 s query timeout at a few million files (#686).
            // A range is that many rows, not ids: expiry deletes ended rows
            // and the allocator never reuses an id, so after long churn
            // most of the id space is empty. DVs go by delete_file_id, not
            // rowid: SQLite gives a new row the rowid of a deleted last
            // row, which can sit inside a range already read. The ranges
            // are separate reads, so a commit or an expiry between two of
            // them shows in the ranges read after it, as any footprint
            // sampled while the catalog changes does. The undrained
            // removals are counted in the same statements, in id order
            // through the two cleanup queue indexes (each partial on one
            // side of `reason`), so a large backlog is ranges too.
            val size = storageRangeSize.toLong()
            var tracked = 0L
            var pending = 0L
            // The last key read of each side: files, DVs, staging removals, other removals.
            val last = LongArray(4)
            while (true) {
                val sums =
                    queryCatalog(catalog, STORAGE_RANGE_SQL, *last.flatMap { listOf(it, size) }.toTypedArray())
                        .firstRow()!!
                tracked = Math.addExact(tracked, Math.addExact(sums[1].asLong(), sums[4].asLong()))
                pending += sums[8].asLong() + sums[11].asLong()
                if (last.indices.all { sums[it * 3 + 2].asLong() < size }) break
                // A side that is done reads no rows (a NULL last key) and keeps its place.
                for (i in last.indices) last[i] = sums[i * 3].asLongOrNull() ?: last[i]
            }
            return StorageUsage(trackedBytes = tracked, pendingDeleteFiles = pending)
        }

    // ==================== colliding names ==================================

    /**
     * Stage one fold collision of a create or a rename in [tx]
     * (HOGLAKE_REFUSE_COLLIDING_NAMES, [CollidingNames]).
     *
     * [from] is a `FROM ... WHERE ...` over the live siblings that collide
     * ([HogliteNames]' `*_COLLISION` fragments), and [args] binds it. The
     * check runs INSIDE the write's transaction, so it answers for the
     * state the write commits against: hoglite serializes a tenant's
     * transactions, as the per-catalog commit lock does on PostgreSQL.
     *
     * With the flag ON it is a guard (`COUNT(*) = 0`): a collision aborts
     * the transaction, and the decoder re-reads the stored name of what
     * collided after the rollback and reports it through the site, which
     * counts it and throws [refusal]. A sibling dropped between the
     * rollback and that read leaves nothing to name; that answers a
     * retryable conflict, since a retry now succeeds.
     *
     * With the flag OFF it is an unguarded read of the colliding stored
     * name in the same transaction, which can never abort it. The
     * returned action reports what it read once the transaction has
     * COMMITTED (counted and warned once, never thrown), so a write that
     * failed for another reason is not counted. Call it with [runTx]'s
     * results. The read and the write are therefore atomic with each
     * other in both modes; the count is not, and a pod that dies between
     * the commit and the action loses one increment.
     */
    internal fun stageCollision(
        catalog: String,
        tx: HogliteTx,
        site: CollidingNames.Site,
        kind: CollidingNames.Kind,
        from: String,
        args: List<Any?>,
        name: String,
        refusal: (stored: String) -> HoglakeException,
    ): (List<HogliteQueryResult>) -> Unit {
        // The sibling named is the contract's first candidate: the exact
        // spelling, then by the name's bytes (RelationNames on PostgreSQL).
        val named = "SELECT name $from ORDER BY name = ? DESC, name LIMIT 1"
        val namedArgs = (args + name).toTypedArray()
        if (collidingNames.refuse) {
            tx.expectZero("SELECT COUNT(*) $from", *args.toTypedArray()) {
                val stored =
                    queryCatalog(catalog, named, *namedArgs)
                        .firstRow()?.get(0)?.asString()
                if (stored != null) site.found(kind) { refusal(stored) }
                HoglakeException.CommitConflict("a name this request collided with changed under it; retry")
            }
            return {}
        }
        val at = tx.add(named, *namedArgs)
        return { results ->
            results[at].firstRow()?.get(0)?.asString()?.let { stored -> site.found(kind) { refusal(stored) } }
        }
    }

    /**
     * The staged checks of a table taking [name] in [ns] (create, rename,
     * a table creation's publish), after the caller's exact-duplicate
     * guard: another live table of the namespace in another spelling
     * (`table`), then a live view in ANY spelling (`table_view`: tables
     * and views are one scope). [selfId] is the table being renamed,
     * which is excluded BY ID, so a rename that changes only its own case
     * is legal; null for a new table. Returns the post-commit action.
     */
    internal fun stageTableName(
        catalog: String,
        tx: HogliteTx,
        namespaceId: Long,
        namespace: String,
        name: String,
        selfId: Long?,
    ): (List<HogliteQueryResult>) -> Unit {
        val site = collidingNames.at(catalog, namespaceId)
        val tables =
            stageCollision(
                catalog,
                tx,
                site,
                CollidingNames.Kind.TABLE,
                HogliteNames.TABLE_FOLD_COLLISION,
                listOf(namespace, name, selfId ?: -1L),
                name,
            ) { CollidingNames.tableExists(it, namespace) }
        val views =
            stageCollision(
                catalog,
                tx,
                site,
                CollidingNames.Kind.TABLE_VIEW,
                HogliteNames.VIEW_FOLD_COLLISION,
                listOf(namespace, name, -1L),
                name,
            ) { CollidingNames.viewExists(it, namespace) }
        return { results ->
            tables(results)
            views(results)
        }
    }

    // ==================== namespaces =======================================

    override fun createNamespace(
        catalog: String,
        name: String,
        author: String?,
        message: String?,
        containment: NamespaceContainment?,
        maxLiveForContainment: Int?,
    ): NamespaceInfo =
        catalogOperation(catalog) {
            Identifiers.validate("namespace", name)
            containment?.let {
                if (!CONTAINMENT_FIELD.matches(it.field)) {
                    throw HoglakeException.Validation("containment field must match ${CONTAINMENT_FIELD.pattern}")
                }
                if (it.value <= 0) throw HoglakeException.Validation("containment value must be a positive id")
                if (it.org != null) {
                    throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
                }
            }
            val m =
                if (containment != null) {
                    val pre =
                        readCatalog(
                            catalog,
                            listOf(
                                HogliteStatement(metaSql),
                                HogliteStatement(
                                    "SELECT (SELECT next_file_id FROM meta WHERE id = 1), " +
                                        "(SELECT COALESCE(MAX(id), 0) FROM removals)",
                                ),
                                HogliteStatement(
                                    "SELECT COUNT(*) FROM namespaces WHERE name = ? COLLATE NOCASE",
                                    listOf(name),
                                ),
                            ),
                        )
                    val metaRow = metaRow(catalog, pre[0])
                    if (pre[2].firstRow()!![0].asLong() > 0) throw nameReusedRefusal(name)
                    foreignPathUnderPrefix(catalog, metaRow.dataPath, name)?.let { throw prefixTaken(name, it) }
                    Triple(metaRow, pre[1].firstRow()!![0].asLong(), pre[1].firstRow()!![1].asLong())
                } else {
                    Triple(meta(catalog), 0L, 0L)
                }
            if (containment != null) {
                ensureMultiContainmentIndex(catalog)
            }
            val tx = HogliteTx()
            // The exact duplicate is refused whatever the flag says; another
            // spelling of a live namespace is the staged refusal.
            tx.expectZero(
                "SELECT COUNT(*) FROM namespaces WHERE name = ? AND dropped_snapshot IS NULL",
                name,
            ) { CollidingNames.namespaceExists(name) }
            if (containment != null) {
                tx.expectZero(
                    "SELECT COUNT(*) FROM namespaces WHERE name = ? COLLATE NOCASE",
                    name,
                ) { nameReusedRefusal(name) }
                val root = m.first.dataPath.trimEnd('/') + "/"
                val prefix = root + "data/" + name + "/"
                val arms =
                    prefixRaceArms(
                        m.first.dataPath,
                        name,
                        fromFileId = m.second,
                        fromRemovalId = m.third,
                    ) + (
                        "uploads WHERE state = 'active' AND path >= ? AND path < ?" to
                            listOf(prefix, pastPrefix(prefix))
                    )
                tx.expectZero(
                    "SELECT " + arms.joinToString(" + ") { "(SELECT COUNT(*) FROM ${it.first})" },
                    *arms.flatMap { it.second }.toTypedArray(),
                ) {
                    val hit =
                        queryCatalog(
                            catalog,
                            arms.joinToString(" UNION ALL ") { "SELECT path FROM ${it.first}" } + " LIMIT 1",
                            *arms.flatMap { it.second }.toTypedArray(),
                        ).firstRow()?.get(0)?.asString()
                    if (hit != null) {
                        prefixTaken(name, hit)
                    } else {
                        HoglakeException.CommitConflict(
                            "cannot create contained namespace '$name': a file or upload was registered under its " +
                                "prefix while it was being created",
                        )
                    }
                }
            }
            if (containment != null && maxLiveForContainment != null) {
                tx.expectZero(
                    "SELECT CASE WHEN COUNT(*) >= ? THEN 1 ELSE 0 END FROM namespaces " +
                        "WHERE dropped_snapshot IS NULL AND contained_field = ? AND contained_value = ?",
                    maxLiveForContainment.toLong(),
                    containment.field,
                    containment.value,
                ) { HoglakeException.Forbidden("live namespace limit reached") }
            }
            val folded =
                stageCollision(
                    catalog,
                    tx,
                    collidingNames.at(catalog, null),
                    CollidingNames.Kind.NAMESPACE,
                    HogliteNames.NAMESPACE_FOLD_COLLISION,
                    listOf(name),
                    name,
                ) { CollidingNames.namespaceExists(it) }
            tx.allocateDdlSnapshot()
            tx.insertSnapshotRow(author, message)
            tx.affectOne(
                "UPDATE meta SET next_namespace_id = next_namespace_id + 1 WHERE id = 1",
            ) { HoglakeException.NotFound("catalog '$catalog'") }
            tx.add(
                "INSERT INTO namespaces(id, name, created_snapshot, contained_field, contained_value) " +
                    "VALUES ((SELECT next_namespace_id - 1 FROM meta WHERE id = 1), ?, ${HogliteSchema.HEAD_SQL}, " +
                    "?, ?)",
                name,
                containment?.field,
                containment?.value,
            )
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'namespace_created', " +
                    "(SELECT next_namespace_id - 1 FROM meta WHERE id = 1))",
            )
            val readback = tx.add(HogliteSql.READBACK_DDL)
            val results = runTx(catalog, freshTxid("create-ns"), null, tx, replay = WriteReplay.DDL)
            folded(results)
            val row = results[readback].firstRow()!!
            return NamespaceInfo(namespaceId = row[3].asLong(), name = name, containment = containment)
        }

    /**
     * Upgrade a legacy tenant whose `namespaces_live_containment` index was
     * created `UNIQUE` so multiple live team-contained local schemas can
     * coexist under the same `(contained_field, contained_value)` key.
     */
    private fun ensureMultiContainmentIndex(catalog: String) {
        val indexSql =
            queryCatalog(
                catalog,
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'namespaces_live_containment'",
            ).firstRow()?.get(0)?.asString()
        if (indexSql == null || !indexSql.startsWith("CREATE UNIQUE", ignoreCase = true)) return
        val migrate = HogliteTx()
        migrate.add("DROP INDEX IF EXISTS namespaces_live_containment")
        migrate.add(
            "CREATE INDEX IF NOT EXISTS namespaces_live_containment " +
                "ON namespaces(contained_field, contained_value) " +
                "WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL",
        )
        runTx(catalog, freshTxid("migrate-containment-idx"), null, migrate, replay = WriteReplay.DDL)
    }

    override fun listNamespaces(
        catalog: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): List<NamespaceInfo> =
        catalogOperation(catalog) {
            val headRead = snapshot == null && atTimestamp == null
            return headRetried(headRead) {
                val m = meta(catalog)
                val at = resolveRead(catalog, m, snapshot, atTimestamp)
                retainedRead(catalog, at) { namespacesAt(catalog, at) }
            }
        }

    /**
     * The namespaces live at [at], in keyset pages under hoglited's row
     * cap (#686), all at [at]: a head read pins the head it resolved, so
     * a namespace created or dropped between two pages is not
     * half-listed. The containment columns are not versioned: a pinned
     * read gets the current containment, as on Postgres.
     *
     * Two reads, so a page is an index walk, never a scan of every
     * namespace: the namespaces live now walk namespaces_live (live
     * names are unique), and those dropped after [at] walk
     * namespaces_dropped in (drop, name) order from [at], a key no two
     * rows share: the namespaces one snapshot drops were live together,
     * so their names differ. That walk is read after the live pages so
     * that a namespace dropped between a live page and that walk is in
     * one of them (a namespace in both is listed once). A page of either
     * costs its rows, never the namespaces dropped before [at]; the merge
     * restores name order. Names are ASCII identifiers, so String order
     * is SQLite's BINARY order.
     */
    private fun namespacesAt(
        catalog: String,
        at: Long,
    ): List<NamespaceInfo> {
        val live =
            keysetPages(null) { last ->
                queryCatalog(
                    catalog,
                    "SELECT $NAMESPACE_COLUMNS FROM namespaces INDEXED BY namespaces_live " +
                        "WHERE dropped_snapshot IS NULL AND created_snapshot <= ?" +
                        (if (last == null) "" else " AND name > ?") +
                        " ORDER BY name LIMIT $LISTING_PAGE_SIZE",
                    at,
                    *(last?.let { arrayOf(it[1]) } ?: emptyArray()),
                ).rows
            }
        val dropped =
            keysetPages(null) { last ->
                queryCatalog(
                    catalog,
                    // A later page seeks past the last row, which was
                    // dropped after [at]. Its IS NOT NULL admits the
                    // partial index; a `dropped_snapshot > ?` beside the
                    // row value would take the seek instead of it.
                    "SELECT $NAMESPACE_COLUMNS, dropped_snapshot FROM namespaces WHERE " +
                        (if (last == null) "dropped_snapshot > ?" else "dropped_snapshot IS NOT NULL") +
                        " AND created_snapshot <= ?" +
                        (if (last == null) "" else " AND (dropped_snapshot, name) > (?, ?)") +
                        " ORDER BY dropped_snapshot, name LIMIT $LISTING_PAGE_SIZE",
                    *(if (last == null) arrayOf(at, at) else arrayOf(at, last[4], last[1])),
                ).rows
            }
        return (live + dropped).map { namespaceInfo(it) }
            .distinctBy { it.namespaceId }
            .sortedWith(compareBy({ it.name }, { it.namespaceId }))
    }

    override fun listNamespacesPage(
        catalog: String,
        after: String?,
        limit: Int,
        containmentFilter: NamespaceContainmentFilter?,
    ): Pair<List<NamespaceInfo>, Boolean> =
        catalogOperation(catalog) {
            val bounded = limit.coerceIn(1, LISTING_PAGE_SIZE)
            meta(catalog)
            if (containmentFilter != null && containmentFilter.isEmpty()) {
                return emptyList<NamespaceInfo>() to false
            }
            val sql =
                StringBuilder(
                    "SELECT $NAMESPACE_COLUMNS FROM namespaces INDEXED BY namespaces_live " +
                        "WHERE dropped_snapshot IS NULL",
                )
            val args = mutableListOf<Any?>()
            if (after != null) {
                sql.append(" AND name > ?")
                args += after
            }
            if (containmentFilter != null) {
                val disjuncts = mutableListOf<String>()
                if (containmentFilter.includeUncontained) {
                    disjuncts += "contained_field IS NULL"
                }
                for (field in containmentFilter.allowedAllValueFields.sorted()) {
                    disjuncts += "(contained_field = ? AND contained_value > 0)"
                    args += field
                }
                for (
                (field, values) in containmentFilter.allowedFieldValues.entries
                    .filter { it.key !in containmentFilter.allowedAllValueFields && it.value.isNotEmpty() }
                    .sortedBy { it.key }
                ) {
                    disjuncts += "(contained_field = ? AND contained_value IN (SELECT value FROM json_each(?)))"
                    args += field
                    args += json.writeValueAsString(values.sorted())
                }
                if (disjuncts.isNotEmpty()) {
                    sql.append(" AND (").append(disjuncts.joinToString(" OR ")).append(")")
                }
            }
            sql.append(" ORDER BY name LIMIT ${bounded + 1}")
            val rows = queryCatalog(catalog, sql.toString(), *args.toTypedArray()).rows
            val hasMore = rows.size > bounded
            return rows.take(bounded).map { namespaceInfo(it) } to hasMore
        }

    override fun getNamespace(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): NamespaceInfo =
        catalogOperation(catalog) {
            val ns = liveNamespace(catalog, namespace)
            namespaceFence?.checkRead(ns) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            return ns
        }

    /**
     * A contained namespace needs [mayDropContained]. The pre-flight row
     * refuses first. Postgres reads containment under the commit lock that
     * marking also takes. Here a guard in the drop transaction stands in
     * for that lock, so a mark that lands after the pre-flight read still
     * refuses the drop.
     */
    override fun dropNamespace(
        catalog: String,
        namespace: String,
        expectedNamespaceId: Long?,
        author: String?,
        message: String?,
        mayDropContained: Boolean,
        namespaceFence: NamespaceFence?,
    ): CommitResult =
        catalogOperation(catalog) {
            requireOperationMetadata(author, message)
            val ns = liveNamespace(catalog, namespace)
            if (expectedNamespaceId != null && ns.namespaceId != expectedNamespaceId) {
                throw HoglakeException.CommitConflict(
                    "namespace '${ns.name}' no longer has the expected identity",
                )
            }
            if (namespaceFence != null) {
                if (ns.namespaceId != namespaceFence.expectedNamespaceId) {
                    throw HoglakeException.CommitConflict(
                        "namespace '${ns.name}' no longer has the expected identity",
                    )
                }
                if (ns.containment != namespaceFence.expectedContainment) {
                    throw HoglakeException.Forbidden("access denied")
                }
            }
            val containedRefusal = {
                HoglakeException.Forbidden("namespace '${ns.name}' is contained; only an operator may drop it")
            }
            if (ns.containment != null && !mayDropContained) throw containedRefusal()
            val tx = HogliteTx()
            if (namespaceFence != null) {
                addNamespaceFence(tx, namespaceFence)
            } else if (!mayDropContained) {
                tx.expectZero(
                    "SELECT COUNT(*) FROM namespaces WHERE id = ? AND contained_field IS NOT NULL",
                    ns.namespaceId,
                    failure = containedRefusal,
                )
            }
            // Emptiness under hoglite's per-tenant serialization: the guard
            // runs IN the transaction that flips the flag, so the live set
            // it counts is the live set the drop commits against. The
            // refusal is worded after the rollback, as CatalogService words
            // it: the stored name and both counts, re-read.
            val notEmpty = {
                val counts =
                    queryCatalog(
                        catalog,
                        "SELECT (SELECT COUNT(*) FROM tables WHERE namespace_id = ? AND dropped_snapshot IS NULL), " +
                            "(SELECT COUNT(*) FROM views WHERE namespace_id = ? AND dropped_snapshot IS NULL)",
                        ns.namespaceId,
                        ns.namespaceId,
                    ).firstRow()!!
                val what =
                    buildList {
                        if (counts[0].asLong() > 0) add("${counts[0].asLong()} table(s)")
                        if (counts[1].asLong() > 0) add("${counts[1].asLong()} view(s)")
                    }.joinToString(" and ").ifEmpty { "live table(s) or view(s)" }
                HoglakeException.NamespaceNotEmpty(
                    "namespace '${ns.name}' in catalog '$catalog' is not empty: $what remain",
                )
            }
            tx.expectZero(
                "SELECT COUNT(*) FROM tables WHERE namespace_id = ? AND dropped_snapshot IS NULL",
                ns.namespaceId,
                failure = notEmpty,
            )
            tx.expectZero(
                "SELECT COUNT(*) FROM views WHERE namespace_id = ? AND dropped_snapshot IS NULL",
                ns.namespaceId,
                failure = notEmpty,
            )
            tx.expectOne(
                "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
                ns.namespaceId,
            ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            tx.allocateDdlSnapshot()
            tx.insertSnapshotRow(author, message)
            tx.affectOne(
                "UPDATE namespaces SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} WHERE id = ?",
                ns.namespaceId,
            ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'namespace_dropped', ?)",
                ns.namespaceId,
            )
            val readback = tx.add(HogliteSql.READBACK_DDL)
            val results = runTx(catalog, freshTxid("drop-ns"), null, tx, replay = WriteReplay.DDL)
            val row = results[readback].firstRow()!!
            return CommitResult(snapshotId = row[0].asLong(), schemaVersion = row[1].asLong())
        }

    // ==================== namespace containment ============================

    /**
     * CatalogService.setNamespaceContainment on hoglite: the same
     * refusals, with the same messages, in the same order.
     *
     * Postgres runs an unlocked pre-flight transaction with the prefix
     * scan, then re-checks under the commit lock. Here the pre-flight is
     * reads: one [readCatalog] snapshot, then the paged scan
     * ([foreignPathUnderPrefix]). The re-check is the guards of ONE
     * transaction. Its statements, after the drop fence:
     *
     *  - 0: the namespace is live, else NotFound.
     *  - A mark, 1: the namespace is still uncontained, else CommitConflict
     *    ("clear it first").
     *  - A mark, 2-4: the namespace never held a table or a view, and no
     *    other namespace has had its name.
     *  - A mark, 5: no file, DV or undrained removal registered after the
     *    scan sits under the prefix ([prefixRaceArms]).
     *  - A mark, 6: no other live namespace holds the same containment,
     *    else AlreadyExists. A unique-index violation would surface as a
     *    422 Validation, so this guard names the refusal. The
     *    `namespaces_live_containment` index stays as the backstop.
     *  - A clear, 1-2: no live table or view.
     *  - Last: the UPDATE.
     *
     * A clear has no state guard. Under the lock, Postgres clears the
     * containment the namespace has at that time, and an UPDATE to NULL
     * gives the same result. A mark that finds the namespace contained
     * with the same value by a concurrent mark refuses with the
     * "clear it first" conflict. Postgres returns the namespace for that
     * race.
     *
     * A mark or a clear allocates no snapshot and writes no change row:
     * on Postgres it is a plain UPDATE too. This store audits no
     * operation, so the namespace_containment_set and _clear events stay
     * with CatalogService.
     */
    override fun setNamespaceContainment(
        catalog: String,
        namespace: String,
        containment: NamespaceContainment?,
        author: String?,
    ): NamespaceInfo =
        catalogOperation(catalog) {
            containment?.let {
                if (!CONTAINMENT_FIELD.matches(it.field)) {
                    throw HoglakeException.Validation("containment field must match ${CONTAINMENT_FIELD.pattern}")
                }
                if (it.value <= 0) throw HoglakeException.Validation("containment value must be a positive id")
                if (it.org != null) {
                    throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
                }
            }
            // The namespace resolves by fold; its id below is the first
            // fold-equal candidate, which is the resolved one whenever
            // resolution answers (an ambiguous name throws first).
            val liveId = HogliteNames.LIVE_NAMESPACE_ID_FIRST
            val pre =
                readCatalog(
                    catalog,
                    listOf(
                        HogliteStatement(metaSql),
                        HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)),
                        // The scan watermark, read BEFORE the scan, so every
                        // row the scan cannot see sits above it.
                        HogliteStatement(
                            "SELECT (SELECT next_file_id FROM meta WHERE id = 1), " +
                                "(SELECT COALESCE(MAX(id), 0) FROM removals)",
                        ),
                        HogliteStatement(
                            "SELECT (SELECT COUNT(*) FROM table_versions WHERE namespace_id = $liveId) + " +
                                "(SELECT COUNT(*) FROM views WHERE namespace_id = $liveId)",
                            listOf(namespace, namespace, namespace, namespace),
                        ),
                        // The reused-name refusal FOLDS: a read at a past
                        // snapshot resolves a namespace by fold, so a dropped
                        // `Team_5` would be served to a reader of `team_5`.
                        HogliteStatement(
                            "SELECT COUNT(*) FROM namespaces WHERE name = ? COLLATE NOCASE AND id <> $liveId",
                            listOf(namespace, namespace, namespace),
                        ),
                    ),
                )
            val meta = metaRow(catalog, pre[0])
            val ns =
                resolveNamespace(namespace, pre[1].rows)
                    ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            if (ns.containment == containment) return ns
            if (containment != null && ns.containment != null) throw alreadyContained(ns.name, ns.containment)
            val tx = HogliteTx()
            tx.expectOne(
                "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
                ns.namespaceId,
            ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            if (containment != null) {
                // The cheap refusals first, as on Postgres: a namespace that
                // held tables is told so, not that its own files sit under
                // its prefix.
                if (pre[3].firstRow()!![0].asLong() > 0) throw heldRefusal(ns.name)
                if (pre[4].firstRow()!![0].asLong() > 0) throw nameReusedRefusal(ns.name)
                // The prefix is the STORED name's: paths are bytes.
                foreignPathUnderPrefix(catalog, meta.dataPath, ns.name)?.let { throw prefixTaken(ns.name, it) }

                tx.expectZero(
                    "SELECT COUNT(*) FROM namespaces WHERE id = ? AND contained_field IS NOT NULL",
                    ns.namespaceId,
                ) {
                    // Runs after the rollback: this read sees the containment
                    // that refused the mark. An if, not an Elvis: see
                    // HogliteTx.classify.
                    val now =
                        queryCatalog(
                            catalog,
                            "SELECT contained_field, contained_value FROM namespaces WHERE id = ?",
                            ns.namespaceId,
                        ).firstRow()?.takeIf { it[0] != null }
                    if (now != null) {
                        alreadyContained(ns.name, NamespaceContainment(now[0].asString(), now[1].asLong()))
                    } else {
                        HoglakeException.CommitConflict(
                            "namespace '$namespace' changed containment while it was being marked; retry",
                        )
                    }
                }
                tx.expectZero("SELECT COUNT(*) FROM table_versions WHERE namespace_id = ?", ns.namespaceId) {
                    heldRefusal(ns.name)
                }
                tx.expectZero("SELECT COUNT(*) FROM views WHERE namespace_id = ?", ns.namespaceId) {
                    heldRefusal(ns.name)
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM namespaces WHERE name = ? COLLATE NOCASE AND id <> ?",
                    ns.name,
                    ns.namespaceId,
                ) {
                    nameReusedRefusal(ns.name)
                }
                val watermark = pre[2].firstRow()!!
                val arms =
                    prefixRaceArms(
                        meta.dataPath,
                        ns.name,
                        fromFileId = watermark[0].asLong(),
                        fromRemovalId = watermark[1].asLong(),
                    )
                tx.expectZero(
                    "SELECT " + arms.joinToString(" + ") { "(SELECT COUNT(*) FROM ${it.first})" },
                    *arms.flatMap { it.second }.toTypedArray(),
                ) {
                    val hit =
                        queryCatalog(
                            catalog,
                            arms.joinToString(" UNION ALL ") { "SELECT path FROM ${it.first}" } + " LIMIT 1",
                            *arms.flatMap { it.second }.toTypedArray(),
                        ).firstRow()?.get(0)?.asString()
                    if (hit != null) {
                        prefixTaken(ns.name, hit)
                    } else {
                        HoglakeException.CommitConflict(
                            "cannot mark namespace '$namespace' contained: a file was registered under its prefix " +
                                "while it was being marked",
                        )
                    }
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM namespaces WHERE contained_field = ? AND contained_value = ? " +
                        "AND dropped_snapshot IS NULL AND id <> ?",
                    containment.field,
                    containment.value,
                    ns.namespaceId,
                ) {
                    HoglakeException.AlreadyExists(
                        "another namespace is already contained for ${containment.field} = ${containment.value}",
                    )
                }
            } else {
                val notEmpty = {
                    HoglakeException.NamespaceNotEmpty(
                        "namespace '${ns.name}' still holds tables or views; containment can only be " +
                            "cleared from an empty namespace",
                    )
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM tables WHERE namespace_id = ? AND dropped_snapshot IS NULL",
                    ns.namespaceId,
                    failure = notEmpty,
                )
                tx.expectZero(
                    "SELECT COUNT(*) FROM views WHERE namespace_id = ? AND dropped_snapshot IS NULL",
                    ns.namespaceId,
                    failure = notEmpty,
                )
            }
            tx.affectOne(
                "UPDATE namespaces SET contained_field = ?, contained_value = ? " +
                    "WHERE id = ? AND dropped_snapshot IS NULL",
                containment?.field,
                containment?.value,
                ns.namespaceId,
            ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            // Not replay-safe (#682): the guards check liveness and
            // emptiness, not the containment this write replaces, so a
            // replay after another operator re-marked (or cleared) the
            // namespace undoes that change.
            runTx(catalog, freshTxid("ns-containment"), null, tx, replay = WriteReplay.UNCONDITIONAL)
            return ns.copy(containment = containment)
        }

    /**
     * The namespace gate's read (auth/NamespaceGate.kt): one probe of the
     * `namespaces_live` index. Null when the catalog or the namespace is
     * missing, as CatalogService.liveContainment answers. The catch is
     * outside the operation: a bound tenant's 404 poisons the operation,
     * and its end raises that NotFound again.
     */
    override fun liveContainment(
        catalog: String,
        namespace: String,
    ): NamespaceContainment? = liveContainedNamespace(catalog, namespace)?.containment

    /** [liveContainment] with the stored name [namespace] resolved to by fold: a scoped upload claim's read. */
    override fun liveContainedNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo? =
        try {
            catalogOperation(catalog) {
                // The meta row rides along in the same read so the name
                // check costs no round trip: this is an auth read, and a
                // mis-mapped tenant must answer "no catalog", not another
                // catalog's containment.
                // By fold, as the handler resolves it: the gate authorizes
                // the resolved namespace, never the spelling. An ambiguous
                // name is not caught here; the gate decides what a scoped
                // caller sees for it.
                val (metaResult, rows) =
                    readCatalog(
                        catalog,
                        listOf(
                            HogliteStatement(metaSql),
                            HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)),
                        ),
                    )
                metaRow(catalog, metaResult)
                resolveNamespace(namespace, rows.rows)?.takeIf { it.containment != null }
            }
        } catch (_: HoglakeException.NotFound) {
            null
        }

    override fun namespaceIdAt(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Long? =
        catalogOperation(catalog) {
            val at = resolveRead(catalog, meta(catalog), snapshot, atTimestamp)
            resolveNamespace(
                namespace,
                queryCatalog(catalog, HogliteNames.NAMESPACE_AT_CANDIDATES, namespace, at, at, namespace).rows,
            )?.namespaceId
        }

    /**
     * Another table's file, DV, live upload claim or undrained removal
     * under [namespace]'s prefix, in any spelling that
     * [Containment.segments] resolves to it, or null. The unlocked pass of
     * CatalogService's foreignFileUnderPrefix.
     *
     * The literal prefix is one range read per table: SQLite's BINARY
     * collation keeps byte order, so `path >= p AND path < p'` walks the
     * path index. SQLite has no regex, so the escaped spellings are a
     * paged walk in path order over the paths under the root that hold a
     * `%`. Kotlin then keeps the paths that [Containment.segments]
     * resolves to [namespace]. The commit check uses the same decoder.
     * Pages resume at the last path, not at an id: the path index gives
     * the order, and a path repeated past a page edge has one verdict.
     *
     * hoglite has no per-statement timeout. The bound is a deadline of
     * [CatalogService.CONTAINMENT_SCAN_TIMEOUT_MS], checked before each
     * read, so one read can run past it by the client's retry budget. An
     * expired local deadline refuses the mark with ContainmentUnverified
     * (503 `containment_unverified`). Transport uncertainty has the same result.
     * Deterministic engine limits (`query_timeout`, `result_too_large`,
     * `out_of_memory`) remain final 422 refusals, including during this scan.
     * No failed scan marks the namespace.
     */
    private fun foreignPathUnderPrefix(
        catalog: String,
        dataPath: String,
        namespace: String,
    ): String? {
        val root = dataPath.trimEnd('/') + "/"
        val prefix = root + "data/" + namespace + "/"
        val deadline = System.nanoTime() + CatalogService.CONTAINMENT_SCAN_TIMEOUT_MS * 1_000_000

        fun unverified(cause: Throwable?) =
            HoglakeException.ContainmentUnverified(
                "could not check $prefix for other tables' files within its time bound; " +
                    "the namespace was not marked",
            ).also { e -> cause?.let { e.initCause(it) } }

        fun <T> bounded(read: () -> T): T {
            if (System.nanoTime() - deadline > 0) throw unverified(null)
            return try {
                read()
            } catch (e: HoglakeException.BackendTokenNotYetValid) {
                // The caller's token, not the scan: keep its Retry-After.
                throw e
            } catch (e: HoglakeException.CommitOutcomeUnknown) {
                // A request that partly applied, not a scan that ran out of time.
                throw e
            } catch (e: HoglakeException.BackendUnavailable) {
                throw unverified(e)
            }
        }
        // (table, the predicate that keeps its rows in scope). Claims and
        // removals count only while their object can still be there.
        val sources =
            listOf(
                "files" to "",
                "dvs" to "",
                "uploads" to " AND state = 'active'",
                "removals" to " AND drained_at IS NULL",
            )
        val literal =
            bounded {
                readCatalog(
                    catalog,
                    sources.map { (table, live) ->
                        HogliteStatement(
                            "SELECT path FROM $table WHERE path >= ? AND path < ?$live LIMIT 1",
                            listOf(prefix, pastPrefix(prefix)),
                        )
                    },
                )
            }
        literal.firstNotNullOfOrNull { it.firstRow()?.get(0)?.asString() }?.let { return it }
        for ((table, live) in sources) {
            var after: String? = null
            while (true) {
                val page =
                    bounded {
                        queryCatalog(
                            catalog,
                            "SELECT path FROM $table WHERE path ${if (after == null) ">=" else ">"} ? " +
                                "AND path < ?$live AND instr(path, '%') > 0 ORDER BY path LIMIT $CONTAINMENT_SCAN_PAGE",
                            after ?: root,
                            pastPrefix(root),
                        ).rows.map { it[0].asString() }
                    }
                page.firstOrNull { namespace in Containment.segments(dataPath, it) }?.let { return it }
                if (page.size < CONTAINMENT_SCAN_PAGE) break
                after = page.last()
            }
        }
        return null
    }

    /**
     * The mark transaction's prefix guard: (FROM clause, its arguments)
     * per arm. It closes the window between the scan and the transaction.
     * Postgres closes it with the locked pass of foreignFileUnderPrefix.
     *
     * The literal arms take every row under the prefix. The scan found
     * none, so each one there now is new. They walk the path indexes.
     *
     * No Kotlin runs between the statements of a hoglite transaction, so
     * the escaped arms are a SQL superset: any path under the root that
     * holds a `%`, on a row above the watermark. A hit refuses the mark,
     * and a retry scans again with a new watermark. The unary `+` keeps
     * SQLite off the path indexes: the id range is the narrow one. A DV
     * takes its delete_file_id from the files' allocator in the
     * transaction that registers it, so the DV arm takes the files'
     * watermark, through dvs_delete_file. Not rowid: expiry deletes DV
     * rows, and SQLite gives a new row the rowid of a deleted last row,
     * which can sit at or below a rowid watermark. Removal ids are
     * AUTOINCREMENT for the same reason: the drained-ledger purge
     * deletes the newest row too. Claims are not
     * re-read, as on Postgres: a claim cannot register a file into the
     * prefix, because the commit check refuses it.
     */
    private fun prefixRaceArms(
        dataPath: String,
        namespace: String,
        fromFileId: Long,
        fromRemovalId: Long,
    ): List<Pair<String, List<Any?>>> {
        val root = dataPath.trimEnd('/') + "/"
        val prefix = root + "data/" + namespace + "/"
        val literal = listOf(prefix, pastPrefix(prefix))
        val escaped = "+path >= ? AND +path < ? AND instr(path, '%') > 0"
        return listOf(
            "files WHERE path >= ? AND path < ?" to literal,
            "dvs WHERE path >= ? AND path < ?" to literal,
            "removals WHERE drained_at IS NULL AND path >= ? AND path < ?" to literal,
            "files WHERE id >= ? AND $escaped" to listOf(fromFileId, root, pastPrefix(root)),
            "dvs WHERE delete_file_id >= ? AND $escaped" to listOf(fromFileId, root, pastPrefix(root)),
            "removals WHERE drained_at IS NULL AND id > ? AND $escaped" to
                listOf(fromRemovalId, root, pastPrefix(root)),
        )
    }

    /** The least string above every string that starts with [prefix], which ends in `/`. */
    private fun pastPrefix(prefix: String): String {
        check(prefix.endsWith('/')) { "prefix '$prefix' must end with '/'" }
        // '0' follows '/' in byte order.
        return prefix.dropLast(1) + '0'
    }

    private fun alreadyContained(
        namespace: String,
        current: NamespaceContainment,
    ) = HoglakeException.CommitConflict(
        "namespace '$namespace' is already contained for ${current.field} = ${current.value}; clear it first",
    )

    private fun heldRefusal(namespace: String) =
        HoglakeException.NamespaceNotEmpty(
            "namespace '$namespace' has held a table or view; only a namespace that never has can be " +
                "marked contained",
        )

    private fun nameReusedRefusal(namespace: String) =
        HoglakeException.CommitConflict(
            "namespace name '$namespace' is held by another live namespace or has belonged to another, " +
                "dropped namespace in this catalog; only a name no other namespace has had can be marked contained",
        )

    private fun prefixTaken(
        namespace: String,
        path: String,
    ) = HoglakeException.CommitConflict(
        "cannot mark namespace '$namespace' contained: '$path' is already registered or claimed under its prefix",
    )

    // ==================== tables ===========================================

    override fun createTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): TableInfo =
        createOrReplaceTable(
            catalog = catalog,
            namespace = namespace,
            name = name,
            columns = columns,
            comment = null,
            replace = false,
            expectedTableUuid = null,
            initialFiles = emptyList(),
            author = author,
            message = message,
            namespaceFence = namespaceFence,
        )

    override fun createOrReplaceTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        comment: String?,
        replace: Boolean,
        expectedTableUuid: UUID?,
        initialFiles: List<FileRegistration>,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): TableInfo =
        catalogOperation(catalog) {
            Identifiers.validate("table", name)
            if (columns.isEmpty()) {
                throw HoglakeException.Validation("table '$name' must have at least one column")
            }
            if (expectedTableUuid != null && !replace) {
                throw HoglakeException.Validation("expected_table_uuid requires replace=true")
            }
            TableMetadata.validateComment(comment)
            // The column-tree rules (nesting depth, synthetic child names,
            // decimal params, duplicates) are hoglake's own object — same
            // refusals, same messages, as the Postgres path.
            ColumnTrees.validate(columns)
            val ns = liveNamespace(catalog, namespace)
            if (namespaceFence != null) {
                namespaceFence.check(ns)
            }
            // Again with the site, once the namespace is resolved: sibling
            // columns that differ only by case, and `_hog` in another case,
            // are staged against the namespace while the table has no id.
            ColumnTrees.validate(columns, colliding = collidingNames.at(catalog, ns.namespaceId))
            val assigned = assignFieldIds(columns, firstFieldId = 1)
            val tableUuid = UUID.randomUUID()
            val maxFieldId = assigned.flatMap { it.selfAndDescendants() }.maxOf { it.fieldId }

            // Validate initial CTAS files BEFORE allocating any snapshot or touching the DB.
            val m = if (initialFiles.isNotEmpty()) meta(catalog) else null
            val sanitizedFiles =
                if (initialFiles.isNotEmpty()) {
                    val dataPath = checkNotNull(m).dataPath
                    val liveColumnTypes =
                        assigned.flatMap { it.selfAndDescendants() }
                            .filter { !it.def.type.isNested }
                            .associate { it.fieldId to it.def.type }
                    val dataPrefix = StoragePrefix.of(dataPath)
                    val seenPaths = HashSet<String>(initialFiles.size)
                    initialFiles.map { f ->
                        if (f.path.isBlank()) {
                            throw HoglakeException.Validation("file path must not be blank")
                        }
                        if (!dataPrefix.admits(f.path)) {
                            throw HoglakeException.Validation("file path escapes the catalog's data_path: ${f.path}")
                        }
                        if (!seenPaths.add(f.path)) {
                            throw HoglakeException.Validation("duplicate file path in batch: ${f.path}")
                        }
                        f to HogliteCommit.validateFile(f, "${ns.name}.$name", null, liveColumnTypes)
                    }
                } else {
                    emptyList()
                }

            val initialPaths = sanitizedFiles.map { it.first.path }
            val containmentNames =
                if (initialPaths.isNotEmpty()) {
                    val dataPath = checkNotNull(m).dataPath
                    (listOf(ns.name) + initialPaths.flatMap { Containment.segments(dataPath, it) }).distinct()
                } else {
                    emptyList()
                }
            val containedNamespaces =
                if (containmentNames.isNotEmpty()) {
                    val namesJson = json.writeValueAsString(containmentNames)
                    val liveContained =
                        queryCatalog(
                            catalog,
                            "SELECT name FROM namespaces WHERE dropped_snapshot IS NULL " +
                                "AND contained_field IS NOT NULL AND name IN (SELECT value FROM json_each(?))",
                            namesJson,
                        ).rows.map { it[0].asString() }.toSet()
                    if (ns.containment != null) liveContained + ns.name else liveContained
                } else {
                    emptySet()
                }
            if (initialPaths.isNotEmpty() && containedNamespaces.isNotEmpty()) {
                val dataPath = checkNotNull(m).dataPath
                val refused =
                    initialPaths.mapNotNull { p ->
                        Containment.violation(dataPath, ns.name, p, containedNamespaces)?.let { p to it }
                    }
                if (refused.isNotEmpty()) {
                    val (first, why) = refused.first()
                    throw HoglakeException.ContainmentViolation(
                        "$why; refused ${ns.name}.$name path '$first'" +
                            (if (refused.size > 1) " (+${refused.size - 1} more)" else ""),
                        "${ns.name}.$name",
                    )
                }
            }

            val existing =
                if (replace) {
                    try {
                        liveTable(catalog, ns.name, name)
                    } catch (_: HoglakeException.NotFound) {
                        null
                    }
                } else {
                    null
                }
            if (expectedTableUuid != null && existing?.tableUuid != expectedTableUuid) {
                throw HoglakeException.CommitConflict("expected_table_uuid mismatch")
            }
            if (existing != null) {
                val hasLayout =
                    queryCatalog(
                        catalog,
                        "SELECT COUNT(*) FROM table_layouts WHERE table_id = ? AND end_snapshot IS NULL",
                        existing.tableId,
                    ).firstRow()?.get(0)?.asLong() ?: 0L
                if (hasLayout > 0L) {
                    throw HoglakeException.Validation(
                        "cannot replace table '${ns.name}.${existing.name}': it has the " +
                            "object-prefix layout (object_prefix_field), which a replacement would not carry " +
                            "over; drop the table and create it instead",
                    )
                }
            }

            val tx = HogliteTx()
            if (namespaceFence != null) {
                addNamespaceFence(tx, namespaceFence)
            } else {
                tx.expectOne(
                    "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
                    ns.namespaceId,
                ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            }
            if (!replace) {
                tx.expectZero(
                    "SELECT COUNT(*) FROM tables WHERE namespace = ? AND name = ? AND dropped_snapshot IS NULL",
                    ns.name,
                    name,
                ) { CollidingNames.tableExists(name, ns.name) }
            } else if (existing != null) {
                tx.expectOne(
                    "SELECT COUNT(*) FROM tables WHERE id = ? AND namespace_id = ? AND name = ? " +
                        "AND dropped_snapshot IS NULL AND table_uuid = ?",
                    existing.tableId,
                    ns.namespaceId,
                    existing.name,
                    existing.tableUuid.toString(),
                ) { HoglakeException.CommitConflict("table '${ns.name}.${existing.name}' changed concurrently") }
                tx.expectScalar(
                    existing.schemaVersion,
                    "SELECT schema_version FROM tables WHERE id = ?",
                    existing.tableId,
                ) { HoglakeException.CommitConflict("table '${ns.name}.${existing.name}' changed concurrently") }
            } else {
                tx.expectZero(
                    "SELECT COUNT(*) FROM tables WHERE namespace_id = ? AND name = ? AND dropped_snapshot IS NULL",
                    ns.namespaceId,
                    name,
                ) { HoglakeException.CommitConflict("table '${ns.name}.$name' changed concurrently") }
            }
            val retired = existing?.tableId
            val staged = stageTableName(catalog, tx, ns.namespaceId, ns.name, name, selfId = retired)
            if (sanitizedFiles.isNotEmpty()) {
                val uncontained = containmentNames.filter { it !in containedNamespaces }
                if (uncontained.isNotEmpty()) {
                    tx.expectZero(
                        "SELECT COUNT(*) FROM namespaces WHERE dropped_snapshot IS NULL " +
                            "AND contained_field IS NOT NULL AND name IN (SELECT value FROM json_each(?))",
                        json.writeValueAsString(uncontained),
                    ) {
                        val nowContained =
                            queryCatalog(
                                catalog,
                                "SELECT name FROM namespaces WHERE dropped_snapshot IS NULL " +
                                    "AND contained_field IS NOT NULL AND name IN (SELECT value FROM json_each(?))",
                                json.writeValueAsString(containmentNames),
                            ).rows.map { it[0].asString() }.toSet()
                        val refused =
                            initialPaths.mapNotNull { p ->
                                Containment.violation(checkNotNull(m).dataPath, ns.name, p, nowContained)
                                    ?.let { p to it }
                            }
                        if (refused.isNotEmpty()) {
                            val (first, why) = refused.first()
                            HoglakeException.ContainmentViolation(
                                "$why; refused ${ns.name}.$name path '$first'" +
                                    (if (refused.size > 1) " (+${refused.size - 1} more)" else ""),
                                "${ns.name}.$name",
                            )
                        } else {
                            HoglakeException.CommitConflict(
                                "a namespace this create names changed containment during the commit; retry",
                            )
                        }
                    }
                }
                val pathsJson = json.writeValueAsString(initialPaths)
                tx.expectZero(
                    "SELECT COUNT(*) FROM uploads WHERE path IN (SELECT value FROM json_each(?))",
                    pathsJson,
                ) {
                    HoglakeException.CommitConflict(
                        "upload is fenced, already registered, or belongs to another operation",
                    )
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM removals WHERE drained_at IS NULL " +
                        "AND path IN (SELECT value FROM json_each(?))",
                    pathsJson,
                ) {
                    HoglakeException.CommitConflict(
                        "path(s) scheduled for deletion by the cleanup queue; use fresh paths, " +
                            "or retry after the removal queue drains",
                    )
                }
                tx.expectZero(
                    "SELECT COUNT(*) FROM files WHERE path IN (SELECT value FROM json_each(?))",
                    pathsJson,
                ) { HoglakeException.CommitConflict("file path already exists in catalog '$catalog'") }
                tx.expectZero(
                    "SELECT COUNT(*) FROM dvs WHERE path IN (SELECT value FROM json_each(?))",
                    pathsJson,
                ) { HoglakeException.CommitConflict("file path already exists as a delete file in catalog '$catalog'") }
            }
            tx.allocateDdlSnapshot()
            tx.insertSnapshotRow(author, message)
            if (retired != null) {
                val retiredName = checkNotNull(existing).name
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_dropped', ?)",
                    retired,
                )
                tx.affectOne(
                    "UPDATE tables SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} " +
                        "WHERE id = ? AND namespace_id = ? AND name = ? AND dropped_snapshot IS NULL",
                    retired,
                    ns.namespaceId,
                    retiredName,
                ) { HoglakeException.CommitConflict("table '${ns.name}.$retiredName' changed concurrently") }
                tx.affectOne(
                    "UPDATE table_versions SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                        "WHERE table_id = ? AND end_snapshot IS NULL",
                    retired,
                ) { HoglakeException.CommitConflict("table '${ns.name}.$name' changed concurrently") }
                tx.add(
                    "UPDATE columns SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                        "WHERE table_id = ? AND end_snapshot IS NULL",
                    retired,
                )
            }
            val newIdSql = "(SELECT next_table_id - 1 FROM meta WHERE id = 1)"
            tx.affectOne(
                "UPDATE meta SET next_table_id = next_table_id + 1 WHERE id = 1",
            ) { HoglakeException.NotFound("catalog '$catalog'") }
            tx.add(
                "INSERT INTO tables(id, namespace_id, namespace, name, table_uuid, replaced_table_id, " +
                    "next_field_id, created_snapshot) " +
                    "VALUES ($newIdSql, ?, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                ns.namespaceId,
                ns.name,
                name,
                tableUuid.toString(),
                retired,
                maxFieldId + 1,
            )
            insertColumnRows(tx, newIdSql, assigned)
            tx.add(
                "INSERT INTO table_versions(table_id, namespace_id, namespace, name, comment, begin_snapshot) " +
                    "VALUES ($newIdSql, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                ns.namespaceId,
                ns.name,
                name,
                comment,
            )
            tx.add("INSERT INTO table_totals(table_id) VALUES ($newIdSql)")
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'table_created', $newIdSql)",
            )
            if (retired != null) {
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_altered', $newIdSql)",
                )
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_deleted_from', $newIdSql)",
                )
            }
            var totalRecords = 0L
            var totalBytes = 0L
            if (sanitizedFiles.isNotEmpty()) {
                tx.affectOne(
                    "UPDATE meta SET next_file_id = next_file_id + ${sanitizedFiles.size} WHERE id = 1",
                ) { HoglakeException.NotFound("catalog '$catalog'") }
                var rowOffset = 0L
                sanitizedFiles.forEachIndexed { i, (f, sanitized) ->
                    val idSql = "(SELECT next_file_id - ${sanitizedFiles.size} + $i FROM meta WHERE id = 1)"
                    tx.add(
                        "INSERT INTO files(id, table_id, path, record_count, file_size_bytes, footer_size, " +
                            "row_id_start, spec_id, partition_values_json, stats_state, stats_json, " +
                            "split_offsets_json, begin_snapshot) " +
                            "VALUES ($idSql, $newIdSql, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                        f.path,
                        f.recordCount,
                        f.fileSizeBytes,
                        f.footerSize,
                        rowOffset,
                        if (sanitized == null) "pending" else "provided",
                        sanitized?.let { json.writeValueAsString(it) },
                        f.splitOffsets?.let { json.writeValueAsString(it) },
                    )
                    try {
                        rowOffset = Math.addExact(rowOffset, f.recordCount)
                        totalRecords = Math.addExact(totalRecords, f.recordCount)
                        totalBytes = Math.addExact(totalBytes, f.fileSizeBytes)
                    } catch (_: ArithmeticException) {
                        throw HoglakeException.Validation("initial file totals overflow 64-bit integer")
                    }
                }
                tx.add("UPDATE tables SET next_row_id = next_row_id + $rowOffset WHERE id = $newIdSql")
                tx.add(
                    "UPDATE table_totals SET record_count = ?, file_count = ?, file_size_bytes = ? " +
                        "WHERE table_id = $newIdSql",
                    totalRecords,
                    sanitizedFiles.size.toLong(),
                    totalBytes,
                )
                tx.add(
                    "INSERT INTO changes(snapshot_id, kind, object_id) " +
                        "VALUES (${HogliteSchema.HEAD_SQL}, 'table_inserted_into', $newIdSql)",
                )
            }
            val readback = tx.add(HogliteSql.READBACK_DDL)
            val results = runTx(catalog, freshTxid("create-table"), null, tx, replay = WriteReplay.DDL)
            staged(results)
            val row = results[readback].firstRow()!!
            val snapshotId = row[0].asLong()
            return TableInfo(
                tableId = row[2].asLong(),
                tableUuid = tableUuid,
                namespace = ns.name,
                name = name,
                columns = assigned,
                comment = comment,
                readSnapshotId = snapshotId,
                recordCount = totalRecords,
                fileCount = sanitizedFiles.size.toLong(),
                fileSizeBytes = totalBytes,
                // snapshotId set ONLY here and in alter/creation receipts —
                // reads leave it null (the TableInfo KDoc's pyhoglake
                // contract).
                snapshotId = snapshotId,
            )
        }

    override fun getTable(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        totals: Boolean,
        namespaceFence: NamespaceFence?,
        maxMetadataBytes: Int?,
    ): TableInfo =
        catalogOperation(catalog) {
            if (snapshot == null && atTimestamp == null) {
                return headTable(catalog, namespace, table, totals, namespaceFence, maxMetadataBytes)
            }
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                // A pinned read resolves the namespace incarnation at its snapshot, as listTables does.
                val ns = namespaceAt(catalog, namespace, at)
                if (namespaceFence != null &&
                    (
                        ns.namespaceId != namespaceFence.expectedNamespaceId ||
                            ns.containment != namespaceFence.expectedContainment
                    )
                ) {
                    throw HoglakeException.NotFound("table")
                }
                val t = tableAt(catalog, ns.namespaceId, namespace, table, at, ns.name)
                // table_totals is exact at head only, so a pinned read
                // aggregates the files visible at `at`.
                val counts = if (totals) totalsAt(catalog, listOf(t.tableId), at).getValue(t.tableId) else null
                return tableInfo(catalog, t, at, counts, maxMetadataBytes)
            }
        }

    /**
     * The alter path's view of a table: meta (the head), the live namespace
     * and the table's version row AT that head, in ONE read-only
     * transaction, so from one engine snapshot — [headTable]'s read without
     * the totals. Read apart (a live-row read, then a meta read), a rename
     * and a declaration change committing between the two gave a no-op
     * receipt the table's OLD name and properties beside the NEW head's
     * columns: a state that existed at no snapshot. The identity, the
     * head, and every versioned row then read at that head agree.
     */
    internal fun headTableRow(
        catalog: String,
        namespace: String,
        table: String,
        namespaceFence: NamespaceFence? = null,
    ): Triple<MetaRow, NamespaceInfo, TableRow> {
        val (metaResult, nsResult, tableResult) =
            readCatalog(
                catalog,
                listOf(
                    HogliteStatement(metaSql),
                    HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)),
                    HogliteStatement(headTableSql(totals = false), HogliteNames.tableArgs(namespace, table)),
                ),
            )
        val m = metaRow(catalog, metaResult)
        val ns =
            resolveNamespace(namespace, nsResult.rows)
                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        namespaceFence?.checkRead(ns) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
        namespaceFence?.check(ns)
        val row =
            resolveTable(ns.name, table, tableResult.rows)
                ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
        check(
            row[9].asLong() == m.head,
        ) { "head read saw head ${row[9]} beside meta head ${m.head} in one transaction" }
        return Triple(m, ns, tableRowOf(row.subList(0, 9)))
    }

    /**
     * A head getTable: meta, the live namespace and the table row (with its
     * table_totals) in ONE read-only transaction, so from one engine
     * snapshot (#537). The head (meta.next_snapshot) and table_totals are
     * the only reads that no begin/end snapshot pins, so only the snapshot
     * that read the head can serve totals that describe it. Every `at` in
     * the table statement is the head inlined, and the namespace id is a
     * subselect, so no argument carries a value from another snapshot.
     * Later metadata requests use that head. The final retention check refuses a head that expired between requests.
     */
    private fun headTable(
        catalog: String,
        namespace: String,
        table: String,
        totals: Boolean,
        namespaceFence: NamespaceFence? = null,
        maxMetadataBytes: Int? = null,
    ): TableInfo {
        if (namespaceFence?.expectedContainment?.org != null) {
            throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
        }
        val stmts =
            buildList {
                add(HogliteStatement(metaSql))
                add(HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)))
                // Column 9 is the head the statement saw; the totals follow it.
                add(HogliteStatement(headTableSql(totals), HogliteNames.tableArgs(namespace, table)))
                if (namespaceFence != null) {
                    add(HogliteStatement("SELECT dropping FROM meta WHERE id = 1"))
                }
            }
        val results = readCatalog(catalog, stmts)
        val metaResult = results[0]
        val nsResult = results[1]
        val tableResult = results[2]
        val m = metaRow(catalog, metaResult)
        // A drop (1) hides the table; a migration's write freeze (2) does not (it serves reads).
        if (namespaceFence != null && (results[3].firstRow()?.get(0)?.asLong() ?: 1L) !in READABLE_DROPPING) {
            throw HoglakeException.NotFound("table")
        }
        val at = resolveRead(catalog, m, null, null)
        val ns =
            resolveNamespace(namespace, nsResult.rows)
                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        namespaceFence?.checkRead(ns) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
        if (namespaceFence != null &&
            (
                ns.namespaceId != namespaceFence.expectedNamespaceId ||
                    ns.containment != namespaceFence.expectedContainment
            )
        ) {
            throw HoglakeException.NotFound("table")
        }
        val row =
            resolveTable(ns.name, table, tableResult.rows)
                ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog' at snapshot $at")
        // One transaction is one engine snapshot, so a statement head that
        // differs from the meta row is an engine defect, never a race.
        check(row[9].asLong() == at) { "head read saw head ${row[9]} beside meta head $at in one transaction" }
        // Exact, maintained transactionally by every commit — the hoglite
        // backend has no sampler lag, so head totals are not a sample and
        // carry no freshness fields (null, per the TableInfo KDoc:
        // freshness fields are for samples). A table with no files has no
        // table_totals row.
        val counts = if (totals) (10..12).map { row[it].asLongOrNull() ?: 0L } else null
        return retainedRead(catalog, at) {
            tableInfo(catalog, tableRowOf(row.subList(0, 9)), at, counts, maxMetadataBytes)
        }
    }

    /**
     * The head read of one table by fold, for [headTableRow] and
     * [headTable]: [TABLE_ROW_COLUMNS], the head the statement saw (column
     * 9) and, with [totals], the table_totals (10-12). At head the live
     * version is the one with no end and the live incarnation the one
     * with no drop, so the table is found through `tables`' head name,
     * keyed on the namespace's STORED name ([HogliteNames]): the scan is
     * bounded by one namespace, and `tables_live_name_nocase` serves it
     * where the tenant has it. Args: [HogliteNames.tableArgs].
     */
    private fun headTableSql(totals: Boolean): String {
        val head = HogliteSchema.HEAD_SQL
        return "SELECT $TABLE_ROW_COLUMNS, $head" +
            (if (totals) ", tt.record_count, tt.file_count, tt.file_size_bytes" else "") +
            " FROM tables t JOIN table_versions v ON v.table_id = t.id AND v.end_snapshot IS NULL " +
            (if (totals) "LEFT JOIN table_totals tt ON tt.table_id = t.id " else "") +
            "WHERE t.namespace = ${HogliteNames.LIVE_NAMESPACE_NAME_FIRST} " +
            "AND t.name = ? COLLATE NOCASE AND t.dropped_snapshot IS NULL " +
            "ORDER BY t.name = ? DESC, t.name LIMIT ${NameResolution.CANDIDATE_LIMIT}"
    }

    /**
     * The rest of a getTable at [at]: each read is pinned at [at]. [counts] is record, file and byte totals.
     * The names are [t]'s STORED names at [at], whatever spelling the request resolved through.
     */
    private fun tableInfo(
        catalog: String,
        t: TableRow,
        at: Long,
        counts: List<Long>?,
        maxMetadataBytes: Int? = null,
    ): TableInfo {
        if (maxMetadataBytes != null) {
            val estColumnBytes =
                queryCatalog(
                    catalog,
                    "SELECT COALESCE(SUM(length(name) + COALESCE(length(type_params_json), 0) + " +
                        "COALESCE(length(comment), 0) + 64), 0) FROM columns " +
                        "WHERE table_id = ? AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
                    t.tableId,
                    at,
                    at,
                ).firstRow()?.get(0)?.asLong() ?: 0L
            val overhead =
                t.name.length + t.namespace.length + (t.comment?.length ?: 0) +
                    t.properties.entries.sumOf { (k, v) -> k.length + v.length + 8 }
            if (estColumnBytes + overhead > maxMetadataBytes) {
                throw HoglakeException.BackendResultTooLarge(
                    "table metadata exceeds the dedicated read budget ($maxMetadataBytes bytes)",
                )
            }
        }
        val columns = columnsAt(catalog, t.tableId, at)
        return TableInfo(
            tableId = t.tableId,
            tableUuid = t.tableUuid,
            namespace = t.namespace,
            name = t.name,
            columns = columns,
            readSnapshotId = at,
            recordCount = counts?.get(0),
            fileCount = counts?.get(1),
            fileSizeBytes = counts?.get(2),
            partitionSpec = specAt(catalog, t.tableId, at),
            sortSpec = sortSpecAt(catalog, t.tableId, at),
            comment = t.comment,
            properties = t.properties,
            // The option as it was at `at`, named by the column at `at`
            // (CatalogService.getTable): the field is top-level and can
            // be neither dropped nor renamed while the option is on.
            objectPrefixField =
                layoutAt(catalog, t.tableId, at)?.let { id ->
                    columns.single { it.fieldId == id }.def.name
                },
        )
    }

    override fun listTables(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): List<TableSummaryInfo> =
        catalogOperation(catalog) {
            if (snapshot == null && atTimestamp == null) {
                return headRetried(true) { headListing(catalog, namespace, namespaceFence) }
            }
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return pinnedListing(catalog, namespace, at, m.earliestSnapshotId, namespaceFence)
        }

    /**
     * A pinned listTables at [at], in keyset pages. snapshotCount and
     * earliestSnapshotId count retained change rows from the expiry
     * floor ([floor] when [at] was resolved), so a sweep between two pages that moves the floor but keeps
     * [at] leaves the later pages fewer to count (see
     * [headListingPages]): [retainedRead] refuses a floor other than the
     * first page's, and the listing reads [at] again in the new window,
     * up to [HEAD_READ_ATTEMPTS] times. A sweep that passes [at] is
     * final, as for any pinned read.
     */
    private fun pinnedListing(
        catalog: String,
        namespace: String,
        at: Long,
        floor: Long,
        namespaceFence: NamespaceFence? = null,
    ): List<TableSummaryInfo> {
        var attempt = 1
        var window = floor
        while (true) {
            try {
                return retainedRead(catalog, at, window) {
                    pinnedListingPages(catalog, namespace, at, window, namespaceFence)
                }
            } catch (e: HoglakeException.Expired) {
                val now = meta(catalog).earliestSnapshotId
                if (attempt == HEAD_READ_ATTEMPTS || at < now) throw e
                window = now
                attempt++
            }
        }
    }

    /** [pinnedListing]'s pages at [at], counting retained change rows from [floor]. */
    private fun pinnedListingPages(
        catalog: String,
        namespace: String,
        at: Long,
        floor: Long,
        namespaceFence: NamespaceFence? = null,
    ): List<TableSummaryInfo> {
        // A pinned listing resolves the namespace incarnation at its snapshot.
        val ns = namespaceForRead(catalog, namespace, at, headRead = false, namespaceFence = namespaceFence)
        // snapshotCount/earliestSnapshotId count RETAINED change rows, so
        // the window opens at the expiry floor [floor].
        // Object ids overlap across tables, namespaces, and views.
        val tableKinds = ChangeKind.TABLE_SCOPED.map { it.wire }.toTypedArray()
        val kindParams = tableKinds.joinToString(",") { "?" }
        // Columns 4-6 (the totals) are filled per page below, and
        // column 9 (the head) and the table_totals join are unused
        // here. They keep the pinned statement as it was before the
        // head listing moved to its own transaction (#537). Keyset
        // pages under hoglited's row cap (#686), all pinned at `at`.
        return keysetPages(null, TABLE_PAGE_SIZE) { last ->
            val page =
                queryCatalog(
                    catalog,
                    """SELECT t.id, t.table_uuid, v.name, v.comment, NULL, NULL, NULL,
                              (SELECT COUNT(DISTINCT c.snapshot_id) FROM changes c
                                WHERE c.object_id = t.id AND c.kind IN ($kindParams)
                                  AND c.snapshot_id >= ? AND c.snapshot_id <= ?),
                              (SELECT MIN(c.snapshot_id) FROM changes c
                                WHERE c.object_id = t.id AND c.kind IN ($kindParams)
                                  AND c.snapshot_id >= ? AND c.snapshot_id <= ?),
                              ${HogliteSchema.HEAD_SQL}
                         FROM tables t
                         JOIN table_versions v ON v.table_id = t.id
                          AND v.begin_snapshot <= ? AND (v.end_snapshot IS NULL OR v.end_snapshot > ?)
                         LEFT JOIN table_totals tt ON tt.table_id = t.id
                        WHERE v.namespace_id = ?
                          AND t.created_snapshot <= ? AND (t.dropped_snapshot IS NULL OR t.dropped_snapshot > ?)
                          ${if (last == null) "" else "AND (v.name, t.id) > (?, ?)"}
                        ORDER BY v.name, t.id LIMIT $TABLE_PAGE_SIZE""",
                    *tableKinds,
                    floor,
                    at,
                    *tableKinds,
                    floor,
                    at,
                    at,
                    at,
                    ns.namespaceId,
                    at,
                    at,
                    *(last?.let { arrayOf(it[2], it[0]) } ?: emptyArray()),
                ).rows
            // Totals are the files visible at `at`, as Postgres's
            // listing rolls them up at its snapshot: a PINNED listing
            // aggregates the manifest at `at`, never the head counters
            // (table_totals is exact at head only, see headListing).
            val totals = totalsAt(catalog, page.map { it[0].asLong() }, at)
            page.map { r -> r.take(4) + totals.getValue(r[0].asLong()) + r.drop(7) }
        }.map { tableSummaryOf(it) }
    }

    /**
     * A head listTables: meta, the live namespace and the listing in ONE
     * read-only transaction, so from one engine snapshot (#537). As in
     * [headTable], the head and table_totals are the only reads that no
     * begin/end snapshot pins, so they must come from the same snapshot.
     * Every `at`, the namespace id and the expiry floor are subselects in
     * the listing, so no argument carries a value from another snapshot.
     * The namespace statement tells a missing namespace (NotFound) from
     * an empty one (no rows).
     *
     * That transaction reads the first page; hoglited caps a read at 100k
     * rows (#686), so a larger namespace continues in [headListingPages].
     * Expiry can pass the first page's head before the last page, and
     * [listTables] then lists again from the new head ([headRetried]).
     */
    private fun headListing(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence? = null,
    ): List<TableSummaryInfo> {
        if (namespaceFence?.expectedContainment?.org != null) {
            throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
        }
        val head = HogliteSchema.HEAD_SQL
        // snapshotCount/earliestSnapshotId count RETAINED change rows, so the
        // window opens at the expiry floor. Object ids overlap across tables,
        // namespaces, and views.
        val floor = "(SELECT earliest_snapshot_id FROM meta WHERE id = 1)"
        val tableKinds = ChangeKind.TABLE_SCOPED.map { it.wire }
        val kindParams = tableKinds.joinToString(",") { "?" }
        val (metaResult, nsResult, listing) =
            readCatalog(
                catalog,
                listOf(
                    HogliteStatement(metaSql),
                    HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)),
                    // Column 9 is the head the statement saw.
                    HogliteStatement(
                        """SELECT t.id, t.table_uuid, v.name, v.comment,
                                  COALESCE(tt.record_count,0), COALESCE(tt.file_count,0), COALESCE(tt.file_size_bytes,0),
                                  (SELECT COUNT(DISTINCT c.snapshot_id) FROM changes c
                                    WHERE c.object_id = t.id AND c.kind IN ($kindParams)
                                      AND c.snapshot_id >= $floor AND c.snapshot_id <= $head),
                                  (SELECT MIN(c.snapshot_id) FROM changes c
                                    WHERE c.object_id = t.id AND c.kind IN ($kindParams)
                                      AND c.snapshot_id >= $floor AND c.snapshot_id <= $head),
                                  $head
                             FROM tables t
                             JOIN table_versions v ON v.table_id = t.id
                              AND v.begin_snapshot <= $head AND (v.end_snapshot IS NULL OR v.end_snapshot > $head)
                             LEFT JOIN table_totals tt ON tt.table_id = t.id
                            WHERE v.namespace_id = ${HogliteNames.LIVE_NAMESPACE_ID_FIRST}
                              AND t.created_snapshot <= $head AND (t.dropped_snapshot IS NULL OR t.dropped_snapshot > $head)
                            ORDER BY v.name, t.id LIMIT $TABLE_PAGE_SIZE""",
                        tableKinds + tableKinds + HogliteNames.nameArgs(namespace),
                    ),
                ),
            )
        val m = metaRow(catalog, metaResult)
        // The listing read the FIRST fold-equal namespace, which is the
        // resolved one whenever resolution succeeds; an ambiguous name
        // throws here, before the listing is used.
        val ns =
            resolveNamespace(namespace, nsResult.rows)
                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        namespaceFence?.checkRead(ns) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
        // One transaction is one engine snapshot, so a statement head that
        // differs from the meta row is an engine defect, never a race.
        check(listing.rows.all { it[9].asLong() == m.head }) {
            "head listing saw a head other than meta head ${m.head} in one transaction"
        }
        if (listing.rows.size < TABLE_PAGE_SIZE) return listing.rows.map { tableSummaryOf(it) }
        return (listing.rows + headListingPages(catalog, m, ns.namespaceId, listing.rows.last()))
            .map { tableSummaryOf(it) }
    }

    /**
     * The pages of a head listing after its first, pinned at the first
     * page's head [m], so a listing never mixes two heads (#537). Each
     * page is one statement. table_totals is exact at the CURRENT head
     * only, so a page takes it back to `at` by the files that began after
     * `at` and are live now (subtracted) and the files live at `at` that
     * ended since (added back). Both sets are the page's tables' commits
     * since the first page, never a table's whole manifest (the aggregate
     * over `files` the pinned listing runs is what #537 keeps off head
     * reads) and never another table's: a large truncate elsewhere in the
     * catalog costs this page nothing.
     *
     * snapshotCount and earliestSnapshotId count the change rows each
     * page reads: an expiry sweep deletes the change rows below its new
     * floor in the transaction that raises it, so a sweep between two
     * pages that does not pass `at` (which [retainedRead] catches) leaves
     * the later pages fewer retained snapshots to count. Re-reading the
     * floor per page would not change that, since the rows are gone, so
     * [retainedRead] refuses a floor other than the first page's [m]
     * floor after the last page, and [listTables] lists again from the
     * new head, as after an expiry that passes `at`.
     */
    private fun headListingPages(
        catalog: String,
        m: MetaRow,
        namespaceId: Long,
        after: List<Any?>,
    ): List<List<Any?>> {
        val at = m.head
        val tableKinds = ChangeKind.TABLE_SCOPED.map { it.wire }.toTypedArray()
        val kindParams = tableKinds.joinToString(",") { "?" }
        val begun = "FROM files f WHERE f.table_id = t.id AND f.begin_snapshot > ? AND f.end_snapshot IS NULL"
        // A seek of files_table_ended per table of the page (`end_snapshot
        // > ?` implies the partial index's NOT NULL). The unary `+` keeps
        // begin_snapshot off files_table, whose range would be every file
        // the table had at `at`.
        val ended = "FROM files f WHERE f.table_id = t.id AND f.end_snapshot > ? AND +f.begin_snapshot <= ?"
        return retainedRead(catalog, at, m.earliestSnapshotId) {
            keysetPages(after, TABLE_PAGE_SIZE) { last ->
                queryCatalog(
                    catalog,
                    // The files begun since `at` are subtracted before the
                    // ended ones are added back: both totals fit a Long,
                    // so the running sum does too.
                    """SELECT t.id, t.table_uuid, v.name, v.comment,
                              COALESCE(tt.record_count,0) - (SELECT COALESCE(SUM(f.record_count),0) $begun)
                                + (SELECT COALESCE(SUM(f.record_count),0) $ended),
                              COALESCE(tt.file_count,0) - (SELECT COUNT(*) $begun) + (SELECT COUNT(*) $ended),
                              COALESCE(tt.file_size_bytes,0) - (SELECT COALESCE(SUM(f.file_size_bytes),0) $begun)
                                + (SELECT COALESCE(SUM(f.file_size_bytes),0) $ended),
                              (SELECT COUNT(DISTINCT c.snapshot_id) FROM changes c
                                WHERE c.object_id = t.id AND c.kind IN ($kindParams)
                                  AND c.snapshot_id >= ? AND c.snapshot_id <= ?),
                              (SELECT MIN(c.snapshot_id) FROM changes c
                                WHERE c.object_id = t.id AND c.kind IN ($kindParams)
                                  AND c.snapshot_id >= ? AND c.snapshot_id <= ?)
                         FROM tables t
                         JOIN table_versions v ON v.table_id = t.id
                          AND v.begin_snapshot <= ? AND (v.end_snapshot IS NULL OR v.end_snapshot > ?)
                         LEFT JOIN table_totals tt ON tt.table_id = t.id
                        WHERE v.namespace_id = ?
                          AND t.created_snapshot <= ? AND (t.dropped_snapshot IS NULL OR t.dropped_snapshot > ?)
                          AND (v.name, t.id) > (?, ?)
                        ORDER BY v.name, t.id LIMIT $TABLE_PAGE_SIZE""",
                    // Per total: begun's `at`, then ended's two.
                    *Array(9) { at },
                    *tableKinds,
                    m.earliestSnapshotId,
                    at,
                    *tableKinds,
                    m.earliestSnapshotId,
                    at,
                    at,
                    at,
                    namespaceId,
                    at,
                    at,
                    last!![2],
                    last[0],
                ).rows
            }
        }
    }

    /**
     * Every row of a keyset-paged read. [page] gets the last row of the
     * page before ([after] for the first call) and returns at most
     * [pageSize] rows; a shorter page is the last. A page that ends on the
     * row it started after (a sort key that is not unique) fails the read
     * rather than read the same page forever.
     */
    internal inline fun keysetPages(
        after: List<Any?>?,
        pageSize: Int = LISTING_PAGE_SIZE,
        page: (List<Any?>?) -> List<List<Any?>>,
    ): List<List<Any?>> {
        val rows = mutableListOf<List<Any?>>()
        var last = after
        while (true) {
            val next = page(last)
            rows.addAll(next)
            if (next.size < pageSize) return rows
            check(next.last() != last) { "keyset page ended on the row it started after: $last" }
            last = next.last()
        }
    }

    /**
     * [keysetPages] for rows of no bounded width: [page] gets the last row
     * read and the page size, and a page refused as
     * [HoglakeException.BackendResultTooLarge] is asked again at half the
     * size from the same row, the pages after it staying that size. A
     * page of one row that is still too large is the error, and a page
     * that ends on the row it started after fails the read, as in
     * [keysetPages].
     */
    internal inline fun narrowingPages(
        pageSize: Int,
        page: (List<Any?>?, Int) -> List<List<Any?>>,
    ): List<List<Any?>> {
        val rows = mutableListOf<List<Any?>>()
        var last: List<Any?>? = null
        var size = pageSize
        while (true) {
            val next =
                try {
                    page(last, size)
                } catch (tooLarge: HoglakeException.BackendResultTooLarge) {
                    if (size == 1) throw tooLarge
                    size = maxOf(1, size / 2)
                    continue
                }
            rows.addAll(next)
            if (next.size < size) return rows
            check(next.last() != last) { "keyset page ended on the row it started after: $last" }
            last = next.last()
        }
    }

    /** A file's place in files_table's (table_id, begin_snapshot, id) order. */
    private data class FileKey(
        val tableId: Long,
        val begin: Long,
        val id: Long,
    ) : Comparable<FileKey> {
        override fun compareTo(other: FileKey) =
            compareValuesBy(this, other, FileKey::tableId, FileKey::begin, FileKey::id)
    }

    /**
     * Calls [read] once per range of at most [size] files of [tableIds]
     * that began by [at], in files_table's (table_id, begin_snapshot, id)
     * order, so each statement over a large manifest stays under
     * hoglited's 5 s query timeout and 100k-row cap (#686). A range of
     * several small tables is one range: a page of 1,000 tables with a few
     * files each is two statements, not two per table.
     *
     * [read] gets the range as arms: conditions on `files f`, each with
     * its arguments, that partition the range and that [filesIn] joins
     * into one statement. Each arm is an equality or a range on a prefix
     * of files_table, which the planner seeks on, where a row value
     * `(begin_snapshot, id) > (?, ?)` seeks on begin_snapshot only and
     * walks every file of a snapshot that a large commit wrote.
     *
     * The ranges cut the key space into consecutive intervals, each ended
     * by the key [size] files into it, so every file is in exactly one
     * range even when expiry deletes rows between two of them. No file
     * begins by [at] after [at] is resolved, so the ranges hold one
     * snapshot's files as long as [at] does not expire, which the
     * caller's [retainedRead] checks afterwards.
     *
     * A range end that does not pass the one before is an engine or
     * query defect, and fails the read rather than walk the same range
     * forever.
     *
     * [size] bounds a range's rows, not its bytes: a row's partition
     * values have no length limit of their own. When [read] fails with
     * [HoglakeException.BackendResultTooLarge], the same range is read
     * again at half the files, and the ranges after it stay that size,
     * as the hydrator narrows its pages; a range of one file that is
     * still too large is the error. So [read] must keep nothing of a
     * range until its every statement has answered.
     */
    internal fun fileRanges(
        catalog: String,
        tableIds: Collection<Long>,
        at: Long,
        size: Int,
        read: (List<Pair<String, List<Any?>>>) -> Unit,
    ) {
        val ids = tableIds.distinct().sorted()
        var lo: FileKey? = null
        var span = size
        while (true) {
            val rest = fileArms(ids, at, lo, null)
            if (rest.isEmpty()) return
            // An index-only walk of files_table to the range's last key:
            // the arms are in key order, which the compound's merge keeps.
            val (sql, args) = filesIn(rest, "f.table_id, f.begin_snapshot, f.id", indexed = true)
            val hi =
                queryCatalog(catalog, "$sql ORDER BY 1, 2, 3 LIMIT 1 OFFSET ${span - 1}", *args)
                    .firstRow()?.let { FileKey(it[0].asLong(), it[1].asLong(), it[2].asLong()) }
            check(hi == null || lo == null || hi > lo) {
                "file range end $hi in catalog '$catalog' does not pass the range start $lo"
            }
            try {
                if (hi == null) return read(rest)
                read(fileArms(ids, at, lo, hi))
            } catch (tooLarge: HoglakeException.BackendResultTooLarge) {
                // Never the same refused request again: a narrower range from the same start.
                if (span == 1) throw tooLarge
                span = maxOf(1, span / 2)
                continue
            }
            lo = hi
        }
    }

    /** The files of [ids] that began by [at] with a key in ([lo], [hi]], as [fileRanges]'s arms. */
    private fun fileArms(
        ids: List<Long>,
        at: Long,
        lo: FileKey?,
        hi: FileKey?,
    ): List<Pair<String, List<Any?>>> {
        val tie = "f.table_id = ? AND f.begin_snapshot = ?"
        if (lo != null && hi != null && lo.tableId == hi.tableId) {
            if (lo.begin == hi.begin) {
                return listOf("$tie AND f.id > ? AND f.id <= ?" to listOf(lo.tableId, lo.begin, lo.id, hi.id))
            }
            return listOf(
                "$tie AND f.id > ?" to listOf(lo.tableId, lo.begin, lo.id),
                "f.table_id = ? AND f.begin_snapshot > ? AND f.begin_snapshot < ?" to
                    listOf(lo.tableId, lo.begin, hi.begin),
                "$tie AND f.id <= ?" to listOf(hi.tableId, hi.begin, hi.id),
            )
        }
        val arms = mutableListOf<Pair<String, List<Any?>>>()
        if (lo != null) {
            arms += "$tie AND f.id > ?" to listOf(lo.tableId, lo.begin, lo.id)
            arms += "f.table_id = ? AND f.begin_snapshot > ? AND f.begin_snapshot <= ?" to
                listOf(lo.tableId, lo.begin, at)
        }
        val whole = ids.filter { (lo == null || it > lo.tableId) && (hi == null || it < hi.tableId) }
        if (whole.isNotEmpty()) {
            arms += "f.table_id IN (${whole.joinToString(",") { "?" }}) AND f.begin_snapshot <= ?" to whole + at
        }
        if (hi != null) {
            arms += "f.table_id = ? AND f.begin_snapshot < ?" to listOf(hi.tableId, hi.begin)
            arms += "$tie AND f.id <= ?" to listOf(hi.tableId, hi.begin, hi.id)
        }
        return arms
    }

    /**
     * [arms] as one statement: a `SELECT [columns]` from `files f` per
     * arm, each with [where] and its [whereArgs] appended, joined by
     * UNION ALL. [indexed] names files_table, for the index-only walk.
     */
    internal fun filesIn(
        arms: List<Pair<String, List<Any?>>>,
        columns: String,
        where: String = "",
        whereArgs: List<Any?> = emptyList(),
        indexed: Boolean = false,
    ): Pair<String, Array<Any?>> {
        val from = if (indexed) "files f INDEXED BY files_table" else "files f"
        return arms.joinToString(" UNION ALL ") { "SELECT $columns FROM $from WHERE ${it.first}$where" } to
            arms.flatMap { it.second + whereArgs }.toTypedArray()
    }

    /**
     * Record, file and byte totals of the files of each of [tableIds]
     * visible at [at], summed a [fileRanges] range at a time: the
     * aggregate a pinned getTable or listTables runs, which as one
     * statement crosses hoglited's 5 s query timeout at a few million
     * files (#686).
     */
    private fun totalsAt(
        catalog: String,
        tableIds: Collection<Long>,
        at: Long,
    ): Map<Long, List<Long>> {
        val sums = tableIds.associateWith { LongArray(3) }
        fileRanges(catalog, tableIds, at, totalsRangeSize) { arms ->
            val (sql, args) =
                filesIn(
                    arms,
                    "f.table_id, f.record_count, f.file_size_bytes",
                    " AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)",
                    listOf(at),
                )
            queryCatalog(
                catalog,
                "SELECT r.table_id, COALESCE(SUM(r.record_count),0), COUNT(*), " +
                    "COALESCE(SUM(r.file_size_bytes),0) FROM ($sql) r GROUP BY r.table_id",
                *args,
            ).rows.forEach { r ->
                val total = sums.getValue(r[0].asLong())
                for (i in total.indices) total[i] += r[i + 1].asLong()
            }
        }
        return sums.mapValues { it.value.toList() }
    }

    /**
     * SQLite's BINARY order of two strings, for a sort that must agree
     * with an `ORDER BY` of TEXT: UTF-8 byte order, which is code point
     * order, where [String.compareTo] compares UTF-16 units.
     */
    private fun binaryOrder(
        a: String,
        b: String,
    ): Int {
        var i = 0
        var j = 0
        while (i < a.length && j < b.length) {
            val x = a.codePointAt(i)
            val y = b.codePointAt(j)
            if (x != y) return x.compareTo(y)
            i += Character.charCount(x)
            j += Character.charCount(y)
        }
        return (i < a.length).compareTo(j < b.length)
    }

    /** One listing row: columns 0-8 of the head and the pinned listing alike. */
    private fun tableSummaryOf(r: List<Any?>): TableSummaryInfo =
        TableSummaryInfo(
            tableId = r[0].asLong(),
            tableUuid = UUID.fromString(r[1].asString()),
            name = r[2].asString(),
            comment = r[3] as? String,
            recordCount = r[4].asLong(),
            fileCount = r[5].asLong(),
            fileSizeBytes = r[6].asLong(),
            snapshotCount = r[7].asLong(),
            earliestSnapshotId = r[8].asLongOrNull(),
        )

    override fun listTablesPage(
        catalog: String,
        namespace: String,
        after: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
    ): Pair<List<TableSummaryInfo>, Boolean> =
        catalogOperation(catalog) {
            val bounded = limit.coerceIn(1, TABLE_PAGE_SIZE)
            val rows =
                if (namespaceFence != null) {
                    if (namespaceFence.expectedContainment?.org != null) {
                        throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
                    }
                    val stmts =
                        listOf(
                            HogliteStatement(
                                "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ? AND dropping IN (0, 2)",
                                listOf(catalog),
                            ),
                            HogliteStatement(
                                "SELECT id, name, contained_field, contained_value FROM namespaces " +
                                    "WHERE id = ? AND dropped_snapshot IS NULL",
                                listOf(namespaceFence.expectedNamespaceId),
                            ),
                            HogliteStatement(
                                "SELECT id, table_uuid, name FROM tables INDEXED BY tables_live " +
                                    "WHERE namespace = ? AND namespace_id = ? AND dropped_snapshot IS NULL" +
                                    (if (after == null) "" else " AND name > ?") +
                                    " ORDER BY name LIMIT ${bounded + 1}",
                                buildList {
                                    add(namespace)
                                    add(namespaceFence.expectedNamespaceId)
                                    if (after != null) add(after)
                                },
                            ),
                        )
                    val results = readCatalog(catalog, stmts)
                    if ((results[0].firstRow()?.get(0)?.asLong() ?: 0L) != 1L) {
                        throw missingCatalog(catalog)
                    }
                    val nsRow = results[1].firstRow() ?: throw HoglakeException.NotFound("namespace")
                    val liveNs = namespaceInfo(nsRow)
                    if (liveNs.name != namespace || liveNs.containment != namespaceFence.expectedContainment) {
                        throw HoglakeException.NotFound("namespace")
                    }
                    results[2].rows
                } else {
                    val ns = liveNamespace(catalog, namespace)
                    queryCatalog(
                        catalog,
                        "SELECT id, table_uuid, name FROM tables INDEXED BY tables_live " +
                            "WHERE namespace = ? AND namespace_id = ? AND dropped_snapshot IS NULL" +
                            (if (after == null) "" else " AND name > ?") +
                            " ORDER BY name LIMIT ${bounded + 1}",
                        ns.name,
                        ns.namespaceId,
                        *(if (after == null) emptyArray() else arrayOf(after)),
                    ).rows
                }
            val hasMore = rows.size > bounded
            val page =
                rows.take(bounded).map { r ->
                    TableSummaryInfo(
                        tableId = r[0].asLong(),
                        tableUuid = UUID.fromString(r[1].asString()),
                        name = r[2].asString(),
                        comment = null,
                        recordCount = 0,
                        fileCount = 0,
                        fileSizeBytes = 0,
                        snapshotCount = 0,
                        earliestSnapshotId = null,
                    )
                }
            return page to hasMore
        }

    override fun dropTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID?,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): CommitResult =
        catalogOperation(catalog) {
            requireOperationMetadata(author, message)
            val (_, _, t) = headTableRow(catalog, namespace, table, namespaceFence = namespaceFence)
            if (expectedTableUuid != null && t.tableUuid != expectedTableUuid) {
                throw HoglakeException.TableRecreated(
                    "table '${t.namespace}.${t.name}' no longer has the expected UUID: it was " +
                        "recreated; re-read it before retrying",
                    table = "${t.namespace}.${t.name}",
                    expectedTableUuid = expectedTableUuid,
                    currentTableUuid = t.tableUuid,
                )
            }
            // THE WHOLE DROP is the mark: file rows stay live on the dropped
            // table and HogliteRetirement, run after each successful manual
            // expiry (#674), ends + queues them in batches once the drop sinks
            // under the expiry floor (hoglake #193: ending 3M file rows under
            // the commit lock was an outage).
            val tx = HogliteTx()
            if (namespaceFence != null) addNamespaceFence(tx, namespaceFence)
            // Guard identity, resolved namespace, and stored name in-tx so a concurrent
            // rename cannot cause a delete against the old name to drop the renamed table.
            val dropGuardArgs =
                buildList<Any?> {
                    add(t.tableId)
                    add(t.namespaceId)
                    add(t.name)
                    if (expectedTableUuid != null) add(expectedTableUuid.toString())
                }
            tx.expectOne(
                "SELECT COUNT(*) FROM tables WHERE id = ? AND namespace_id = ? AND name = ? " +
                    "AND dropped_snapshot IS NULL" +
                    (if (expectedTableUuid != null) " AND table_uuid = ?" else ""),
                *dropGuardArgs.toTypedArray(),
            ) { HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'") }
            tx.allocateDdlSnapshot()
            tx.insertSnapshotRow(author, message)
            tx.affectOne(
                "UPDATE tables SET dropped_snapshot = ${HogliteSchema.HEAD_SQL} WHERE id = ?",
                t.tableId,
            ) { HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'") }
            tx.affectOne(
                "UPDATE table_versions SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                    "WHERE table_id = ? AND end_snapshot IS NULL",
                t.tableId,
            ) { HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'") }
            tx.add(
                "UPDATE columns SET end_snapshot = ${HogliteSchema.HEAD_SQL} " +
                    "WHERE table_id = ? AND end_snapshot IS NULL",
                t.tableId,
            )
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'table_dropped', ?)",
                t.tableId,
            )
            val readback = tx.add(HogliteSql.READBACK_DDL)
            val results = runTx(catalog, freshTxid("drop-table"), null, tx, replay = WriteReplay.DDL)
            val row = results[readback].firstRow()!!
            return CommitResult(snapshotId = row[0].asLong(), schemaVersion = row[1].asLong())
                .withDroppedObjectUuid(t.tableUuid)
        }

    override fun truncateTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): CommitResult =
        catalogOperation(catalog) {
            requireOperationMetadata(author, message)
            val (_, _, t) = headTableRow(catalog, namespace, table, namespaceFence = namespaceFence)
            if (t.tableUuid != expectedTableUuid) {
                throw HoglakeException.TableRecreated(
                    "table '${t.namespace}.${t.name}' no longer has the expected UUID: it was " +
                        "recreated; re-read it before retrying",
                    table = "${t.namespace}.${t.name}",
                    expectedTableUuid = expectedTableUuid,
                    currentTableUuid = t.tableUuid,
                )
            }
            val tx = HogliteTx()
            if (namespaceFence != null) addNamespaceFence(tx, namespaceFence)
            tx.expectOne(
                "SELECT COUNT(*) FROM tables WHERE id = ? AND dropped_snapshot IS NULL AND table_uuid = ?",
                t.tableId,
                expectedTableUuid.toString(),
            ) {
                HoglakeException.TableRecreated(
                    "table '${t.namespace}.${t.name}' was recreated under the truncate",
                    table = "${t.namespace}.${t.name}",
                    expectedTableUuid = expectedTableUuid,
                    currentTableUuid = t.tableUuid,
                )
            }
            // Guard resolved namespace and stored table name in-tx so a concurrent rename
            // (which preserves table_id and table_uuid) cannot truncate the renamed table.
            tx.expectOne(
                "SELECT COUNT(*) FROM tables WHERE id = ? AND namespace_id = ? AND name = ? " +
                    "AND dropped_snapshot IS NULL",
                t.tableId,
                t.namespaceId,
                t.name,
            ) { HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'") }
            tx.allocateDdlSnapshot()
            tx.insertSnapshotRow(author, message)
            // End every live file and DV at the new snapshot and zero the
            // totals. The OBJECTS are not queued for removal here — a
            // retained pre-truncate snapshot still references them; the
            // expiry loop queues removals once the floor passes the end
            // snapshot (same as the Postgres path, where truncate only
            // calls endLiveFiles/endLiveDeleteFiles). The row-id allocator
            // stays: truncation must never reuse historical row ids.
            tx.add(
                "UPDATE dvs SET end_snapshot = ${HogliteSchema.HEAD_SQL} WHERE table_id = ? AND end_snapshot IS NULL",
                t.tableId,
            )
            tx.add(
                "UPDATE files SET end_snapshot = ${HogliteSchema.HEAD_SQL} WHERE table_id = ? AND end_snapshot IS NULL",
                t.tableId,
            )
            tx.add(
                "UPDATE table_totals SET record_count = 0, file_count = 0, file_size_bytes = 0 WHERE table_id = ?",
                t.tableId,
            )
            // The changefeed barrier pair (hoglake writes the same two rows):
            // 'table_altered' + 'table_deleted_from' in one snapshot is what
            // changes() refuses to represent — a consumer must reconcile
            // from a full scan.
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'table_altered', ?)",
                t.tableId,
            )
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'table_deleted_from', ?)",
                t.tableId,
            )
            val readback = tx.add(HogliteSql.READBACK_DDL)
            val results = runTx(catalog, freshTxid("truncate"), null, tx, replay = WriteReplay.DDL)
            val row = results[readback].firstRow()!!
            return CommitResult(snapshotId = row[0].asLong(), schemaVersion = row[1].asLong())
        }

    // ==================== files + changefeed ===============================

    override fun listFiles(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        sort: FileRepo.FileSortColumn?,
        desc: Boolean,
        limit: Int?,
        offset: Int,
        partitionFilter: Map<Int, String>,
        namespaceFence: NamespaceFence?,
    ): List<DataFile> =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns =
                    namespaceForRead(
                        catalog,
                        namespace,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                        namespaceFence = namespaceFence,
                    )
                val t =
                    tableForRead(
                        catalog,
                        ns,
                        namespace,
                        table,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                    )
                if (partitionFilter.isNotEmpty()) {
                    // A filter on a key the table does not partition by at `at`
                    // can only be a client bug (or a stale spec), so refuse it
                    // rather than return an empty page that reads as "no files".
                    val arity = specAt(catalog, t.tableId, at)?.fields?.size ?: 0
                    val bad = partitionFilter.keys.firstOrNull { it < 0 || it >= arity }
                    if (bad != null) {
                        throw HoglakeException.Validation(
                            "partition key_index $bad is out of range for table '${t.namespace}.${t.name}' " +
                                "($arity partition keys)",
                        )
                    }
                }
                val dir = if (desc) "DESC" else "ASC"
                val orderBy =
                    if (sort == null) {
                        "begin_snapshot, row_id_start, id"
                    } else {
                        // Fixed ascending id tiebreak: a stable total order under
                        // paging regardless of the primary direction.
                        "${sortColumnSql(sort)} $dir, id ASC"
                    }
                val partitionWhere =
                    partitionFilter.entries.sortedBy { it.key }.joinToString("") { (keyIndex, _) ->
                        " AND EXISTS (SELECT 1 FROM json_each(f.partition_values_json) pv " +
                            "WHERE pv.key = $keyIndex AND pv.value = ?)"
                    }
                // Ordering bounds read one stats entry, the sort order's leading
                // field, and nothing reads split offsets: narrowing in the engine
                // keeps a page of wide files inside its response cap (#685). The
                // keyset subquery picks the page first, so the narrowing walks
                // only the page's stats_json.
                val sortSpec = sortSpecAt(catalog, t.tableId, at)
                val leadingFieldId = sortSpec?.fields?.firstOrNull()?.sourceFieldId
                val stats =
                    if (leadingFieldId == null) {
                        "NULL"
                    } else {
                        "(SELECT json_group_array(json(s.value)) FROM json_each(f.stats_json) s " +
                            "WHERE json_extract(s.value, '\$.fieldId') = ?)"
                    }
                val projection =
                    HogliteSql.FILE_COLUMNS
                        .replace("f.stats_json", stats)
                        .replace("f.split_offsets_json", "NULL")
                val prefix =
                    "SELECT $projection FROM (SELECT f.id AS fid FROM files f WHERE f.table_id = ? " +
                        "AND f.begin_snapshot <= ? AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)" + partitionWhere
                val baseArgs =
                    buildList<Any?> {
                        if (leadingFieldId != null) add(leadingFieldId)
                        add(t.tableId)
                        add(at)
                        add(at)
                        partitionFilter.entries.sortedBy { it.key }.forEach { add(it.value) }
                    }
                val page = mutableListOf<FileRow>()
                var last: List<Any?>? = null
                var remaining = limit ?: Int.MAX_VALUE
                var pageSize = SCAN_PAGE_SIZE
                // With a trusted data_path, `offset` and `limit` count SERVED
                // files: a row outside the prefix is withheld (audited and
                // counted), and a page cut from the raw rows would come back
                // short, which the paging contract reads as the last page. So
                // the offset is walked here, admitted file by admitted file,
                // rather than skipped in the engine. A legacy tenant withholds
                // nothing and keeps the engine's OFFSET.
                val admitting = m.dataPathTrusted && limit != null
                var skip = if (admitting) offset else 0
                // A fetch sized to what is still wanted would walk a run of
                // withheld rows one statement per row (limit=1). Each fetch
                // that withholds a row doubles the next one, up to the page
                // size, so a run of N costs O(log + N / page) statements.
                var widen = 1L
                while (remaining > 0) {
                    val cursor = last
                    val cursorArgs = mutableListOf<Any?>()
                    val after =
                        if (cursor == null) {
                            ""
                        } else if (sort == null) {
                            cursorArgs.addAll(listOf(cursor[14], cursor[7], cursor[0]))
                            " AND (f.begin_snapshot, f.row_id_start, f.id) > (?, ?, ?)"
                        } else {
                            val key =
                                cursor[
                                    when (sort) {
                                        FileRepo.FileSortColumn.ID -> 0
                                        FileRepo.FileSortColumn.PATH -> 2
                                        FileRepo.FileSortColumn.RECORD_COUNT -> 4
                                        FileRepo.FileSortColumn.SIZE -> 5
                                        FileRepo.FileSortColumn.STATS -> 11
                                        FileRepo.FileSortColumn.BEGIN_SNAPSHOT -> 14
                                    },
                                ]
                            cursorArgs.addAll(listOf(key, key, cursor[0]))
                            val comparison = if (desc) "<" else ">"
                            " AND (${sortColumnSql(sort)} $comparison ? OR (${sortColumnSql(sort)} = ? AND f.id > ?))"
                        }
                    val count = minOf((remaining.toLong() + skip) * widen, pageSize.toLong()).toInt()
                    val initialOffset = if (last == null && limit != null && !admitting) offset else 0
                    val rows =
                        try {
                            queryCatalog(
                                catalog,
                                prefix + after + " ORDER BY $orderBy LIMIT ? OFFSET ?) k " +
                                    "JOIN files f ON f.id = k.fid ORDER BY $orderBy",
                                *(baseArgs + cursorArgs + listOf(count, initialOffset)).toTypedArray(),
                            ).rows
                        } catch (tooLarge: HoglakeException.BackendResultTooLarge) {
                            // One stats entry per file can still exceed the cap: wide
                            // string bounds on the leading sort field. Narrow the next
                            // statement from the same cursor, never retry the refused one.
                            if (count == 1) throw tooLarge
                            pageSize = maxOf(1, count / 2)
                            continue
                        }
                    val served =
                        underTrustedPrefix(catalog, m, "files", rows.map { toFileRow(it) }) { listOf(it.file.path) }
                    if (served.size < rows.size) widen = minOf(widen * 2, pageSize.toLong())
                    val skipped = minOf(skip, served.size)
                    skip -= skipped
                    val taken = served.subList(skipped, served.size).take(remaining)
                    page.addAll(taken)
                    remaining -= taken.size
                    if (rows.size < count) break
                    last = rows.last()
                }
                return withOrderingBounds(catalog, t.tableId, at, sortSpec, page)
            }
        }

    override fun partitionValues(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): PartitionValues =
        catalogOperation(catalog) {
            val headRead = snapshot == null && atTimestamp == null
            // One bound for the request, across its head attempts.
            val started = System.nanoTime()
            return headRetried(headRead) {
                partitionValuesAt(catalog, namespace, table, snapshot, atTimestamp, started, namespaceFence)
            }
        }

    /**
     * [partitionValues] at one snapshot, counted a [fileRanges] range of
     * files at a time under hoglited's 5 s query timeout (#686) and
     * merged here, with the order and truncation the single statement
     * gave: frequency over every live file, `truncated` when a field has
     * more than [PartitionValues.PARTITION_VALUES_CAP] distinct values.
     * One statement per range counts up to [PARTITION_FIELDS_PER_READ]
     * fields: a range of [partitionRangeSize] files has at most that many
     * values per field, 40k rows under the 100k-row cap, and a range
     * whose values pass the 64 MiB cap is read again narrower
     * ([fileRanges]).
     *
     * The single statement held every distinct value of a field in
     * hoglited's heap; here the counts held at once are bounded by
     * [partitionValuesHeldBytes], shared among the fields still counting,
     * each field's share half for its counts so far and half for the
     * range being read. A statement's reply is held within those shares
     * before the next statement is sent, so a range holds one reply at a
     * time, never every field's. A range's counts join a field's only
     * once every statement of the range answered: a range refused as too
     * large is read again narrower, and must not count its files twice.
     * A field whose counts pass its share drops its greatest values
     * (BINARY order) and counts only values up to the greatest it kept
     * for the rest of the walk, so what it holds at the walk's end is
     * every value of a window of the value space, counted over every
     * file. The window's counts join the field's ranking, and a further
     * walk counts the values above the window. A field of N bytes of
     * distinct values costs about N / share walks of the manifest; one
     * whose values fit is one walk, as before.
     *
     * Walks have no bound of their own: at the default share (about
     * 200k short values) a 5M-distinct field over millions of files is
     * about twenty-five walks of several hundred statements, where PostgreSQL
     * runs one aggregate per field, each bounded by its request
     * session's 60 s `statement_timeout`, so about 60 s per field. So
     * the request has the same bound, [partitionValuesFieldDeadlineMs]
     * per field of the spec from [started] (System.nanoTime), checked
     * before each range's statements; a range already sent can run past
     * it by its own 5 s and the client's retry budget. It is one bound
     * for the request rather than one per field, as the fields share
     * the walks: a field that needs more than its 60 s still finishes
     * when the others finish sooner, where PostgreSQL's would time out.
     * A request that runs out refuses with
     * [HoglakeException.BackendQueryTimeout] (422
     * `backend_query_timeout`), never a partial ranking. The bound also
     * ends the walks of a caller that disconnected, which nothing else
     * here notices.
     */
    private fun partitionValuesAt(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        started: Long,
        namespaceFence: NamespaceFence? = null,
    ): PartitionValues {
        val m = meta(catalog)
        val at = resolveRead(catalog, m, snapshot, atTimestamp)
        return retainedRead(catalog, at) {
            val headRead = snapshot == null && atTimestamp == null
            val ns = namespaceForRead(catalog, namespace, at, headRead, namespaceFence)
            val t = tableForRead(catalog, ns, namespace, table, at, headRead)
            val spec = specAt(catalog, t.tableId, at) ?: return PartitionValues(-1, emptyList())
            val cap = PartitionValues.PARTITION_VALUES_CAP
            // The order the single statement's `ORDER BY n DESC,
            // pv.value` gave: NULL first, then BINARY.
            val byValue = nullsFirst(Comparator(::binaryOrder))
            val order = compareByDescending<Pair<String?, Long>> { it.second }.thenBy(byValue) { it.first }
            val windows = spec.fields.map { ValueWindow(byValue) }
            val budgetMs = partitionValuesFieldDeadlineMs * spec.fields.size
            val deadline = started + budgetMs * 1_000_000
            var walks = 0
            while (true) {
                val counting = windows.indices.filter { !windows[it].done }
                if (counting.isEmpty()) break
                // Half for the counts so far, half for a range's counts
                // before they join them ([ValueWindow.stage]).
                val share = partitionValuesHeldBytes / (2L * counting.size)
                walks++
                fileRanges(catalog, listOf(t.tableId), at, partitionRangeSize) { arms ->
                    if (System.nanoTime() - deadline > 0) {
                        throw HoglakeException.BackendQueryTimeout(
                            "partition values of '$namespace.$table' did not finish counting within " +
                                "$budgetMs ms (walk $walks of the manifest): " +
                                "its partition fields have more distinct values than one request counts",
                        )
                    }
                    val (sql, args) =
                        filesIn(
                            arms,
                            "f.partition_values_json",
                            " AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)",
                            listOf(at),
                        )
                    try {
                        for (keys in counting.chunked(PARTITION_FIELDS_PER_READ)) {
                            val conditions = keys.map { windows[it].condition(it) }
                            val rows =
                                queryCatalog(
                                    catalog,
                                    "SELECT pv.key, pv.value, COUNT(*) FROM ($sql) r, " +
                                        "json_each(r.partition_values_json) pv " +
                                        "WHERE ${conditions.joinToString(" OR ") { it.first }} " +
                                        "GROUP BY pv.key, pv.value",
                                    *args,
                                    *conditions.flatMap { it.second }.toTypedArray(),
                                ).rows
                            // Held within its share before the next statement,
                            // so a range never holds every field's reply.
                            for (r in rows) windows[r[0].asLong().toInt()].stage(r[1] as? String, r[2].asLong())
                            for (k in keys) windows[k].holdStaged(share)
                            partitionValuesHeld?.invoke(windows.sumOf { it.heldBytes + it.stagedBytes })
                        }
                    } catch (tooLarge: HoglakeException.BackendResultTooLarge) {
                        // The range is read again, narrower: what it staged
                        // would count its files twice.
                        for (k in counting) windows[k].discardStaged()
                        throw tooLarge
                    }
                    // Only once every statement of the range answered.
                    for (k in counting) windows[k].commit(share)
                }
                for (k in counting) windows[k].close(order, cap)
            }
            val fields =
                spec.fields.zip(windows) { field, w ->
                    PartitionFieldValues(
                        sourceFieldId = field.sourceFieldId,
                        transform = field.transform,
                        transformParam = field.transformParam,
                        values = w.top.map { it.first },
                        truncated = w.distinct > cap,
                    )
                }
            PartitionValues(spec.specId, fields)
        }
    }

    /**
     * One partition field's counting in [partitionValuesAt]: the counts of
     * the values in its current window of the value space (after [after]
     * when [started], up to [through] when [bounded]; NULL sorts first),
     * the counts of the range being read ([stage]), and the ranking of
     * the windows already closed.
     */
    private class ValueWindow(
        order: Comparator<String?>,
    ) {
        private val counts = java.util.TreeMap<String?, Long>(order)
        private val staged = java.util.TreeMap<String?, Long>(order)

        /** The heap estimate of the window's counts. */
        var heldBytes = 0L
            private set

        /** The heap estimate of the range's staged counts. */
        var stagedBytes = 0L
            private set
        private var stagedBounded = false
        private var stagedThrough: String? = null
        private var started = false
        private var after: String? = null
        private var bounded = false
        private var through: String? = null

        /** The closed windows' most frequent values, at most the cap, in the listing's order. */
        var top: List<Pair<String?, Long>> = emptyList()
            private set

        /** The closed windows' distinct values. */
        var distinct = 0L
            private set

        /** True once a window reached past the greatest value. */
        var done = false
            private set

        /** This field's (key [index]) window as a condition on `pv`, with its arguments. */
        fun condition(index: Int): Pair<String, List<Any?>> {
            val sql = StringBuilder("(pv.key = ?")
            val args = mutableListOf<Any?>(index)
            if (started) {
                if (after == null) {
                    sql.append(" AND pv.value IS NOT NULL")
                } else {
                    sql.append(" AND pv.value > ?")
                    args += after
                }
            }
            if (bounded) {
                if (through == null) {
                    sql.append(" AND pv.value IS NULL")
                } else {
                    sql.append(" AND (pv.value IS NULL OR pv.value <= ?)")
                    args += through
                }
            }
            return sql.append(")").toString() to args
        }

        /** Counts [n] files of the range being read with [value]; [commit] joins them to the window's. */
        fun stage(
            value: String?,
            n: Long,
        ) {
            val before = staged[value]
            if (before == null) stagedBytes += cost(value)
            staged[value] = (before ?: 0L) + n
        }

        /**
         * Drops the range's greatest staged values until they fit
         * [bytes], keeping at least one, and remembers the greatest kept:
         * the range has counted every value up to it, none above.
         */
        fun holdStaged(bytes: Long) {
            if (stagedBytes <= bytes) return
            while (stagedBytes > bytes && staged.size > 1) stagedBytes -= cost(staged.pollLastEntry().key)
            stagedBounded = true
            stagedThrough = staged.lastKey()
        }

        /** Forgets the range being read, which is read again. */
        fun discardStaged() {
            staged.clear()
            stagedBytes = 0
            stagedBounded = false
            stagedThrough = null
        }

        /**
         * Joins the range's staged counts to the window's, bounding the
         * window where the range stopped counting ([holdStaged]), then
         * drops the greatest values until the counts fit [bytes], keeping
         * at least one, and bounds the window at the greatest kept.
         */
        fun commit(bytes: Long) {
            if (stagedBounded) {
                // The staged values are the window's, so this bound is
                // never above the window's own.
                val above = counts.tailMap(stagedThrough, false)
                for (value in above.keys) heldBytes -= cost(value)
                above.clear()
                bounded = true
                through = stagedThrough
            }
            for ((value, n) in staged) {
                val before = counts[value]
                if (before == null) heldBytes += cost(value)
                counts[value] = (before ?: 0L) + n
            }
            discardStaged()
            if (heldBytes <= bytes) return
            while (heldBytes > bytes && counts.size > 1) heldBytes -= cost(counts.pollLastEntry().key)
            bounded = true
            through = counts.lastKey()
        }

        /** Joins the window's counts to the ranking and opens the window above it. */
        fun close(
            order: Comparator<Pair<String?, Long>>,
            cap: Int,
        ) {
            distinct += counts.size
            top = (top + counts.map { it.key to it.value }).sortedWith(order).take(cap)
            if (bounded) {
                started = true
                after = through
                bounded = false
                through = null
            } else {
                done = true
            }
            counts.clear()
            heldBytes = 0
        }

        /** A held count's heap estimate: the String's UTF-16 chars, the entry and the boxed count. */
        private fun cost(value: String?) = 2L * (value?.length ?: 0) + PARTITION_VALUE_ENTRY_BYTES
    }

    override fun fileStats(
        catalog: String,
        namespace: String,
        table: String,
        fileId: Long,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): FileStats =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns =
                    namespaceForRead(
                        catalog,
                        namespace,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                        namespaceFence = namespaceFence,
                    )
                val t =
                    tableForRead(
                        catalog,
                        ns,
                        namespace,
                        table,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                    )
                val row =
                    queryCatalog(
                        catalog,
                        "SELECT ${HogliteSql.FILE_COLUMNS} FROM files f " +
                            "WHERE f.id = ? AND f.table_id = ? AND f.begin_snapshot <= ? " +
                            "AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)",
                        fileId,
                        t.tableId,
                        at,
                        at,
                    ).firstRow()
                        ?: throw HoglakeException.NotFound(
                            "file $fileId in table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                        )
                val file = toFileRow(row)
                val columns = columnsAt(catalog, t.tableId, at)
                return FileStats(
                    dataFileId = file.file.dataFileId,
                    statsState = file.file.statsState,
                    columns = resolveStoredStats(file.statsJson, columnsByFieldId(columns), null),
                )
            }
        }

    override fun changes(
        catalog: String,
        namespace: String,
        table: String,
        fromSnapshot: Long,
        toSnapshot: Long?,
        namespaceFence: NamespaceFence?,
    ): ChangesPlan =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val to =
                when {
                    toSnapshot == null -> m.head
                    toSnapshot > m.head ->
                        throw HoglakeException.Validation(
                            "to_snapshot $toSnapshot is beyond head ${m.head}",
                        )
                    else -> toSnapshot
                }
            if (fromSnapshot < 0) throw HoglakeException.Validation("from_snapshot must be >= 0, got $fromSnapshot")
            if (fromSnapshot > to) {
                throw HoglakeException.Validation("from_snapshot $fromSnapshot is beyond to_snapshot $to")
            }

            fun requireRetained(floor: Long) {
                if (fromSnapshot < floor - 1) {
                    throw HoglakeException.Expired(
                        "from_snapshot $fromSnapshot reaches below the expiry floor " +
                            "(earliest retained snapshot is $floor); part of the range is " +
                            "gone; reconcile by re-reading from a full scan at a retained snapshot",
                    )
                }
            }
            requireRetained(m.earliestSnapshotId)
            // An explicit to_snapshot pins the feed: its table and namespace
            // are the ones alive at `to`, as for every other pinned read.
            val ns =
                namespaceForRead(catalog, namespace, to, headRead = toSnapshot == null, namespaceFence = namespaceFence)
            val t = tableForRead(catalog, ns, namespace, table, to, headRead = toSnapshot == null)
            // TRUNCATE / replacement barrier: a window that crosses a
            // table_altered + table_deleted_from pair, or a table_replaced
            // row, cannot be represented by an append-oriented feed.
            val truncated =
                queryCatalog(
                    catalog,
                    "SELECT c.snapshot_id FROM changes c WHERE c.object_id = ? " +
                        "AND c.snapshot_id > ? AND c.snapshot_id <= ? AND (c.kind = 'table_replaced' " +
                        "OR (c.kind = 'table_deleted_from' AND EXISTS (" +
                        "SELECT 1 FROM changes d WHERE d.object_id = c.object_id " +
                        "AND d.snapshot_id = c.snapshot_id AND d.kind = 'table_altered'))) " +
                        "ORDER BY c.snapshot_id LIMIT 1",
                    t.tableId,
                    fromSnapshot,
                    to,
                ).firstRow()
            if (truncated != null) {
                throw HoglakeException.ReconciliationRequired(
                    "table '${t.namespace}.${t.name}' was truncated or replaced at snapshot " +
                        "${truncated[0].asLong()}; " +
                        "changefeed window ($fromSnapshot, $to] cannot represent this deletion. " +
                        "Reconcile the destination from a full snapshot before advancing its checkpoint.",
                )
            }
            // Compaction outputs rewrite rows that consumers already receive through the original files.
            val files = mutableListOf<DataFile>()
            var fileCursor: Pair<Long, Long>? = null
            while (true) {
                val cursor = fileCursor
                val lower =
                    if (cursor == null) {
                        "f.begin_snapshot > ?"
                    } else {
                        "(f.begin_snapshot, f.id) > (?, ?)"
                    }
                val args =
                    buildList<Any?> {
                        add(t.tableId)
                        if (cursor == null) {
                            add(fromSnapshot)
                        } else {
                            add(cursor.first)
                            add(cursor.second)
                        }
                        add(to)
                        add(SCAN_PAGE_SIZE)
                    }
                val rows =
                    queryCatalog(
                        catalog,
                        "SELECT ${HogliteSql.CHANGEFEED_FILE_COLUMNS} FROM files f " +
                            "WHERE f.table_id = ? AND $lower AND f.begin_snapshot <= ? " +
                            "AND NOT EXISTS (SELECT 1 FROM changes c WHERE c.snapshot_id = f.begin_snapshot " +
                            "AND c.kind = 'table_compacted' AND c.object_id = f.table_id)" +
                            " ORDER BY f.begin_snapshot, f.id LIMIT ?",
                        *args.toTypedArray(),
                    ).rows
                files.addAll(rows.map { toDataFile(it) })
                if (rows.size < SCAN_PAGE_SIZE) break
                fileCursor = rows.last().let { it[14].asLong() to it[0].asLong() }
            }
            val dvs = mutableListOf<DeleteFile>()
            var dvCursor: Pair<Long, Long>? = null
            while (true) {
                val cursor = dvCursor
                val lower =
                    if (cursor == null) {
                        "begin_snapshot > ?"
                    } else {
                        "(begin_snapshot, delete_file_id) > (?, ?)"
                    }
                val args =
                    buildList<Any?> {
                        add(t.tableId)
                        if (cursor == null) {
                            add(fromSnapshot)
                        } else {
                            add(cursor.first)
                            add(cursor.second)
                        }
                        add(to)
                        add(SCAN_PAGE_SIZE)
                    }
                val rows =
                    queryCatalog(
                        catalog,
                        "SELECT delete_file_id, data_file_id, path, delete_count, file_size_bytes, begin_snapshot " +
                            "FROM dvs WHERE table_id = ? AND $lower AND begin_snapshot <= ?" +
                            " ORDER BY begin_snapshot, delete_file_id LIMIT ?",
                        *args.toTypedArray(),
                    ).rows
                dvs.addAll(
                    rows.map { r ->
                        DeleteFile(
                            deleteFileId = r[0].asLong(),
                            dataFileId = r[1].asLong(),
                            path = r[2].asString(),
                            fileFormat = DeleteFile.FORMAT,
                            deleteCount = r[3].asLong(),
                            fileSizeBytes = r[4].asLong(),
                            beginSnapshot = r[5].asLong(),
                        )
                    },
                )
                if (rows.size < SCAN_PAGE_SIZE) break
                dvCursor = rows.last().let { it[5].asLong() to it[0].asLong() }
            }
            // Expiry can purge barriers or ended files/DVs between these reads.
            // Their snapshots precede the floor. Recheck the exclusive lower bound before returning.
            requireRetained(meta(catalog).earliestSnapshotId)
            // A file or DV outside the trusted prefix is withheld (audited and
            // counted), and the WINDOW is refused: an answer without it, ending
            // at `to`, reads as complete, and a consumer would checkpoint past
            // an append or a deletion it never saw. The refusal names no path.
            val servedFiles = underTrustedPrefix(catalog, m, "changes", files) { listOf(it.path) }
            val servedDvs = underTrustedPrefix(catalog, m, "changes", dvs) { listOf(it.path) }
            val withheld = (files.size - servedFiles.size) + (dvs.size - servedDvs.size)
            if (withheld > 0) {
                throw HoglakeException.ReconciliationRequired(
                    "table '${t.namespace}.${t.name}': changefeed window ($fromSnapshot, $to] holds $withheld " +
                        "file or deletion vector row(s) whose path lies outside the catalog's data_path; they " +
                        "are withheld, so the window cannot be served complete. Reconcile the destination from " +
                        "a full snapshot before advancing its checkpoint, and have an operator repair the rows",
                )
            }
            return ChangesPlan(t.tableUuid, fromSnapshot, to, servedFiles, servedDvs)
        }

    // ==================== snapshots ========================================

    override fun resolveSnapshot(
        catalog: String,
        atTimestamp: Instant,
    ): SnapshotResolution =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveTimestamp(catalog, m, atTimestamp)
            val ts =
                queryCatalog(catalog, "SELECT ts FROM snapshots WHERE id = ?", at)
                    .firstRow()!![0].asString()
            return SnapshotResolution(at, HogliteSchema.parse(ts))
        }

    override fun listSnapshots(
        catalog: String,
        after: Long,
        limit: Int,
        before: Long?,
    ): Pair<List<Snapshot>, Boolean> =
        catalogOperation(catalog) {
            if (limit < 1) throw HoglakeException.Validation("limit must be >= 1, got $limit")
            if (before != null && after != 0L) {
                throw HoglakeException.Validation(
                    "'before' and a non-zero 'after' are mutually exclusive; supply at most one cursor",
                )
            }
            meta(catalog)
            // limit + 1 rows: the extra one answers "are there more".
            val rows =
                if (before != null) {
                    queryCatalog(
                        catalog,
                        "SELECT id, ts, schema_version, author, message FROM snapshots " +
                            "WHERE id < ? ORDER BY id DESC LIMIT ?",
                        before,
                        limit + 1,
                    )
                } else {
                    queryCatalog(
                        catalog,
                        "SELECT id, ts, schema_version, author, message FROM snapshots " +
                            "WHERE id > ? ORDER BY id ASC LIMIT ?",
                        after,
                        limit + 1,
                    )
                }
            val hasMore = rows.rows.size > limit
            val page = rows.rows.take(limit)
            if (page.isEmpty()) return Pair(emptyList(), false)
            val low = minOf(page.first()[0].asLong(), page.last()[0].asLong())
            val high = maxOf(page.first()[0].asLong(), page.last()[0].asLong())
            val changes =
                queryCatalog(
                    catalog,
                    "SELECT snapshot_id, kind, object_id FROM changes WHERE snapshot_id >= ? AND snapshot_id <= ? " +
                        "ORDER BY snapshot_id, kind, object_id",
                    low,
                    high,
                ).rows.groupBy(
                    { it[0].asLong() },
                ) { SnapshotChange(ChangeKind.fromWire(it[1].asString()), it[2].asLong()) }
            return Pair(
                page.map { r ->
                    Snapshot(
                        snapshotId = r[0].asLong(),
                        snapshotTime = HogliteSchema.parse(r[1].asString()),
                        schemaVersion = r[2].asLong(),
                        author = r[3] as? String,
                        message = r[4] as? String,
                        changes = changes[r[0].asLong()] ?: emptyList(),
                    )
                },
                hasMore,
            )
        }

    // ==================== read planning ====================================

    override fun planScan(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        validateFiles: ((List<ScanFile>) -> Unit)?,
        pageable: Boolean,
        expectedTableUuid: UUID?,
        maxFiles: Int?,
        maxBytes: Long?,
        failOnOffPrefix: Boolean,
        namespaceFence: NamespaceFence?,
    ): List<ScanFile> =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns =
                    if (namespaceFence != null) {
                        if (namespaceFence.expectedContainment?.org != null) {
                            throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
                        }
                        val fenced =
                            readCatalog(
                                catalog,
                                listOf(
                                    HogliteStatement(
                                        "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ? AND dropping IN (0, 2)",
                                        listOf(catalog),
                                    ),
                                    HogliteStatement(
                                        "SELECT id, name, contained_field, contained_value FROM namespaces " +
                                            "WHERE id = ? AND dropped_snapshot IS NULL",
                                        listOf(namespaceFence.expectedNamespaceId),
                                    ),
                                    HogliteStatement(
                                        HogliteNames.NAMESPACE_AT_CANDIDATES,
                                        listOf(namespace, at, at, namespace),
                                    ),
                                ),
                            )
                        if ((fenced[0].firstRow()?.get(0)?.asLong() ?: 0L) != 1L) {
                            throw HoglakeException.NotFound("table")
                        }
                        val liveNs =
                            fenced[1].firstRow()?.let(::namespaceInfo)
                                ?: throw HoglakeException.NotFound("table")
                        if (liveNs.name != namespace || liveNs.containment != namespaceFence.expectedContainment) {
                            throw HoglakeException.NotFound("table")
                        }
                        val atNs =
                            resolveNamespace(namespace, fenced[2].rows)
                                ?: throw HoglakeException.NotFound("table")
                        if (atNs.namespaceId != namespaceFence.expectedNamespaceId ||
                            atNs.containment != namespaceFence.expectedContainment
                        ) {
                            throw HoglakeException.NotFound("table")
                        }
                        atNs
                    } else {
                        namespaceForRead(catalog, namespace, at, headRead = snapshot == null && atTimestamp == null)
                    }
                val t =
                    tableForRead(
                        catalog,
                        ns,
                        namespace,
                        table,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                    )
                if (expectedTableUuid != null && t.tableUuid != expectedTableUuid) {
                    throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                }
                val reader = HogliteScanReader(this, catalog, t.tableId, at, columnStats, splitOffsets)
                // The scan wire contract is one list: refuse an oversized plan,
                // never truncate it. The budget is charged before a payload is
                // read alone, so an unaffordable one is never fetched.
                val budget =
                    HogliteScanBudget(
                        maxFiles = maxFiles ?: SCAN_MAX_FILES,
                        maxBytes = maxBytes ?: SCAN_MAX_BYTES,
                    )
                val collected = mutableListOf<Pair<ScanFile, FileRow>>()
                var afterRow = -1L
                var afterId = -1L
                while (true) {
                    val rows = reader.page(afterRow, afterId)
                    rows.forEach { budget.add(it.responseBytes, it.payloadBytes) }
                    collected += reader.toFiles(rows) { grown -> budget.grow(grown, grown) }
                    if (rows.size < SCAN_PAGE_SIZE) break
                    afterRow = rows.last().rowIdStart
                    afterId = rows.last().fileId
                }
                val admitted =
                    if (failOnOffPrefix) {
                        if (m.dataPathTrusted) {
                            val prefix = StoragePrefix.of(m.dataPath)
                            for ((sf, _) in collected) {
                                val paths = listOfNotNull(sf.dataFile.path, sf.deleteFile?.path)
                                val outside = paths.firstOrNull { !prefix.admits(it) }
                                if (outside != null) {
                                    Metrics.pathOutsideDataPath(catalog, "scan")
                                    Audit.event(
                                        "path_outside_data_path",
                                        catalog,
                                        outside,
                                        outcome = "invariant_violation",
                                        detail = "refused scoped scan: outside the catalog's data_path '${m.dataPath}'",
                                    )
                                    throw HoglakeException.Forbidden("access denied")
                                }
                            }
                        }
                        collected
                    } else {
                        // A file whose DV lies outside the prefix goes with it: serving
                        // the file without its vector would resurrect deleted rows.
                        underTrustedPrefix(catalog, m, "scan", collected) { (sf, _) ->
                            listOfNotNull(sf.dataFile.path, sf.deleteFile?.path)
                        }
                    }
                validateFiles?.invoke(admitted.map { it.first })
                return reader.attach(admitted)
            }
        }

    /**
     * One page of [planScan]'s plan, closing at the same files as
     * PostgreSQL's ([ScanService.planScanPage]): each file is charged
     * [ScanPageBudget.estimate] whole, statistics and offsets attached, in
     * key order, and the page ends at its file count or the first file the
     * budget refuses. The measured row sizes only decide how many rows are
     * completed (payloads read alone, statistics resolved) at a time, about
     * twice the room left, so a page never reads far past where it closes.
     *
     * Each statement examines a bounded window of keys
     * ([HogliteScanReader.window]) and selects visibility per key, so a run
     * of rows the snapshot does not see is passed over a window at a time,
     * charged to [ScanPageLimits.skipAllowance]; past it the page ends short
     * or empty and the token resumes after the last key examined.
     * `retainedRead`'s floor check, after every statement, makes a snapshot
     * expired since the first page a 410.
     */
    override fun planScanPage(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        namespaceFence: NamespaceFence?,
    ): ScanPage =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = paging.resolving { resolveRead(catalog, m, snapshot, atTimestamp) }
            val headRead = snapshot == null && atTimestamp == null
            return retainedRead(catalog, at) {
                val ns = namespaceForRead(catalog, namespace, at, headRead, namespaceFence)
                val t = tableForRead(catalog, ns, namespace, table, at, headRead)
                val pageSize = paging.requestedPageSize(scanPageLimits)
                val scope =
                    ScanPageToken.scopeOf(
                        HoglitePartitionLookup.incarnationId(boundTenant(catalog)),
                        t.tableId,
                        t.tableUuid,
                        at,
                        pageSize,
                        columnStats,
                        splitOffsets,
                    )
                paging.requireScope(scope)
                val reader = HogliteScanReader(this, catalog, t.tableId, at, columnStats, splitOffsets)
                val leafIds = if (columnStats != null) reader.leafFieldIds else emptySet()
                val limit = scanPageLimits.effectivePageSize(pageSize, columnStats, leafIds)
                val budget = ScanPageBudget(scanPageLimits.pageTargetBytes)
                val files = mutableListOf<ScanFile>()
                var afterRow = paging.token?.afterRow ?: -1L
                var afterId = paging.token?.afterId ?: -1L
                var complete = false
                // Rows the snapshot does not see that the page may still pass over.
                var skipLeft = scanPageLimits.skipAllowance.toLong()
                walk@ while (true) {
                    // A statement's last row is a look-ahead, never completed: when
                    // the statement comes back full it tells a full page from the
                    // last one, as PostgreSQL's window does, and is read again by
                    // the next statement when the page has room for it.
                    val remaining = limit - files.size
                    val want = minOf(SCAN_PAGE_SIZE, remaining + 1)
                    // Each statement examines at most SCAN_PAGE_SIZE keys past the rows
                    // it wants (and no more of the allowance than is left), so no
                    // statement walks an unbounded run of rows an old snapshot does not
                    // see, a table the snapshot sees whole costs each statement at most
                    // want + 256 keys, not the allowance, and a small page crosses such
                    // a run 256 keys at a time, not a few.
                    val examine = want + minOf(skipLeft, SCAN_PAGE_SIZE.toLong())
                    val window = reader.window(afterRow, afterId, want, examine)
                    val fetched = window.rows
                    val rows = fetched.take(want - 1)
                    var start = 0
                    while (start < rows.size) {
                        val room = scanPageLimits.pageTargetBytes - budget.bytes
                        var end = start + 1
                        var measured = rows[start].responseBytes
                        while (end < rows.size && measured + rows[end].responseBytes <= 2 * room) {
                            measured += rows[end].responseBytes
                            end++
                        }
                        val chunk = rows.subList(start, end)
                        // Growth since the rows were measured is in each file's estimate.
                        val completed = reader.attach(reader.toFiles(chunk) {}, enforceCap = false)
                        // A file (or its DV) outside the trusted prefix is dropped as
                        // [planScan] drops it; the page's cursor passes over it, and it
                        // is charged to the skip allowance like a row the snapshot does
                        // not see, so a long run of them ends the page short (or empty)
                        // with a token after the last one, rather than walking (and
                        // auditing) the whole run in one request.
                        for ((i, file) in completed.withIndex()) {
                            val served =
                                underTrustedPrefix(catalog, m, "scan", listOf(file)) {
                                    listOfNotNull(it.dataFile.path, it.deleteFile?.path)
                                }
                            if (served.isEmpty()) {
                                afterRow = chunk[i].rowIdStart
                                afterId = chunk[i].fileId
                                if (--skipLeft < 0) break@walk
                                continue
                            }
                            if (!budget.tryAdd(ScanPageBudget.estimate(file))) break@walk
                            files += file
                            afterRow = chunk[i].rowIdStart
                            afterId = chunk[i].fileId
                        }
                        start = end
                    }
                    if (fetched.size == want) {
                        // The look-ahead stays unread: the walk passed the unseen rows
                        // before the last row it took, at most what was left (want - 1
                        // rows taken within want + min(skipLeft, 256) keys).
                        skipLeft -= rows.last().pos - rows.size
                        // Rows outside the trusted prefix, charged above, can leave
                        // less than that: past the allowance the page ends here.
                        if (skipLeft < 0) break
                    } else {
                        // Every visible file of the window was taken: the same statement
                        // says where the window ends.
                        if (window.examined < examine) {
                            complete = true
                            break
                        }
                        // The walk passes the window's unseen tail too, and a page past
                        // its allowance ends there, short or empty, as on PostgreSQL.
                        afterRow = checkNotNull(window.lastRow) { "a full scan window has a last key" }
                        afterId = checkNotNull(window.lastId) { "a full scan window has a last key" }
                        skipLeft -= window.examined - fetched.size
                        if (skipLeft < 0) break
                    }
                    if (files.size == limit) break
                }
                val next = if (complete) null else ScanPageToken(at, afterRow, afterId, pageSize, scope).encode()
                return ScanPage(at, t.tableUuid, files, next)
            }
        }

    // ==================== consumer offsets =================================

    override fun listConsumers(catalog: String): List<ConsumerTableOffset> =
        catalogOperation(catalog) {
            meta(catalog)
            // Keyset pages under hoglited's row cap (#686) on the offsets
            // primary key, sorted into the listing's order here. A key with
            // the table's namespace and name would follow a rename or a
            // purge between pages, and skip or repeat that offset; the key
            // here cannot change, and each page is a walk of its index.
            // Offsets are not versioned, so as on any page boundary a commit
            // between pages shows in the pages read after it.
            val size = offsetPageSize
            val rows =
                keysetPages(null, size) { last ->
                    queryCatalog(
                        catalog,
                        """SELECT o.consumer_id, o.table_uuid, o.committed_snapshot, o.updated_at,
                              t.namespace, t.name, CASE WHEN t.dropped_snapshot IS NULL THEN 0 ELSE 1 END
                         FROM offsets o LEFT JOIN tables t ON t.table_uuid = o.table_uuid
                        ${if (last == null) "" else "WHERE (o.consumer_id, o.table_uuid) > (?, ?)"}
                        ORDER BY o.consumer_id, o.table_uuid
                        LIMIT $size""",
                        *(last?.let { arrayOf(it[0], it[1]) } ?: emptyArray()),
                    ).rows
                }.map { r ->
                    ConsumerTableOffset(
                        consumerId = r[0].asString(),
                        tableUuid = UUID.fromString(r[1].asString()),
                        committedSnapshot = r[2].asLong(),
                        updatedAt = HogliteSchema.parse(r[3].asString()),
                        namespace = r[4] as? String,
                        tableName = r[5] as? String,
                        tableDropped = r[6].asLongOrNull() == 1L,
                    )
                }
            // The order the single statement's `ORDER BY o.consumer_id,
            // t.namespace NULLS LAST, t.name NULLS LAST, o.table_uuid` gave:
            // BINARY, an offset with no table last.
            val binary = Comparator(::binaryOrder)
            return rows.sortedWith(
                compareBy(binary, ConsumerTableOffset::consumerId)
                    .thenBy(nullsLast(binary), ConsumerTableOffset::namespace)
                    .thenBy(nullsLast(binary), ConsumerTableOffset::tableName)
                    .thenBy(binary) { it.tableUuid.toString() },
            )
        }

    override fun listOffsets(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset> =
        catalogOperation(catalog) {
            meta(catalog)
            // Keyset pages under hoglited's row cap (#686).
            val size = offsetPageSize
            return keysetPages(null, size) { last ->
                queryCatalog(
                    catalog,
                    "SELECT consumer_id, table_uuid, committed_snapshot, updated_at FROM offsets " +
                        "WHERE consumer_id = ?" + (if (last == null) "" else " AND table_uuid > ?") +
                        " ORDER BY table_uuid LIMIT $size",
                    consumerId,
                    *(last?.let { arrayOf(it[1]) } ?: emptyArray()),
                ).rows
            }.map { r ->
                ConsumerOffset(
                    consumerId = r[0].asString(),
                    tableUuid = UUID.fromString(r[1].asString()),
                    committedSnapshot = r[2].asLong(),
                    updatedAt = HogliteSchema.parse(r[3].asString()),
                )
            }
        }

    override fun getOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
    ): ConsumerOffset =
        catalogOperation(catalog) {
            meta(catalog)
            val row =
                queryCatalog(
                    catalog,
                    "SELECT consumer_id, table_uuid, committed_snapshot, updated_at FROM offsets " +
                        "WHERE consumer_id = ? AND table_uuid = ?",
                    consumerId,
                    tableUuid.toString(),
                ).firstRow()
                    ?: throw HoglakeException.NotFound(
                        "no offset for consumer '$consumerId' on table $tableUuid in catalog '$catalog'",
                    )
            return ConsumerOffset(
                consumerId = row[0].asString(),
                tableUuid = UUID.fromString(row[1].asString()),
                committedSnapshot = row[2].asLong(),
                updatedAt = HogliteSchema.parse(row[3].asString()),
            )
        }

    override fun commitOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
    ): ConsumerOffset =
        catalogOperation(catalog) {
            // Postgres enforces the consumer id's 1..128 length as a CHECK;
            // here it is a typed refusal instead of a SQL error.
            if (consumerId.isEmpty() || consumerId.length > 128) {
                throw HoglakeException.Validation("consumer_id must be 1..128 characters, got ${consumerId.length}")
            }
            val m = meta(catalog)
            if (snapshotId < 0 || snapshotId > m.head) {
                throw HoglakeException.Validation("snapshot $snapshotId out of range [0, ${m.head}]")
            }
            // The floor guard (mirrors every read path's 410 contract): an
            // offset below earliest_snapshot_id is a position the consumer
            // can never read from.
            if (snapshotId < m.earliestSnapshotId) {
                throw HoglakeException.Expired(
                    "cannot commit offset at snapshot $snapshotId: it is below the expiry floor " +
                        "(earliest retained snapshot is ${m.earliestSnapshotId}); reconcile from a " +
                        "full scan at a retained snapshot",
                )
            }
            // The uuid must name a table this catalog has EVER had — any
            // incarnation, dropped included (offsets deliberately survive
            // drops so consumers SEE incarnation changes).
            val known =
                queryCatalog(catalog, "SELECT COUNT(*) FROM tables WHERE table_uuid = ?", tableUuid.toString())
                    .firstRow()!![0].asLong() > 0
            if (!known) {
                throw HoglakeException.Validation("unknown table_uuid $tableUuid in catalog '$catalog'")
            }
            val now = HogliteSchema.now()
            val tx = HogliteTx()
            // Monotonic: never move BACKWARDS. An EQUAL re-commit is the
            // Postgres upsert's `<= EXCLUDED` arm — accepted, a no-op. Yet
            // a client retry of a timed-out-but-applied call does not
            // converge (#682): each call carries a fresh txid, so behind an
            // offset another worker committed in between it answers 409
            // offset_regression for a write that applied, and an equal one
            // moves updated_at. So an unknown outcome invites no retry
            // (WriteReplay.UNCONDITIONAL at the runTx below).
            // The expiry floor, re-asserted IN the transaction: the preflight
            // read is a separate request, and a sweep that advanced the floor
            // in between must not let this offset land below it.
            tx.expectZero(
                "SELECT COUNT(*) FROM meta WHERE id = 1 AND earliest_snapshot_id > ?",
                snapshotId,
            ) {
                HoglakeException.Expired(
                    "cannot commit offset at snapshot $snapshotId: the expiry floor advanced past it; " +
                        "reconcile from a full scan at a retained snapshot",
                )
            }
            tx.expectZero(
                "SELECT COUNT(*) FROM offsets WHERE consumer_id = ? AND table_uuid = ? AND committed_snapshot > ?",
                consumerId,
                tableUuid.toString(),
                snapshotId,
            ) {
                HoglakeException.OffsetRegression(
                    "consumer '$consumerId' already committed past snapshot $snapshotId for table $tableUuid",
                )
            }
            tx.add(
                "INSERT INTO offsets(consumer_id, table_uuid, committed_snapshot, updated_at) VALUES (?, ?, ?, ?) " +
                    "ON CONFLICT(consumer_id, table_uuid) DO UPDATE SET " +
                    "committed_snapshot = excluded.committed_snapshot, updated_at = excluded.updated_at",
                consumerId,
                tableUuid.toString(),
                snapshotId,
                now,
            )
            // Reaching an incarnation at or past the snapshot that created it
            // is the consumer's statement that it has reconciled across the
            // replacement: release its offsets on the incarnations this one
            // replaced (they would otherwise pin the consumer_floor forever).
            tx.add(
                """WITH RECURSIVE ancestors(id, uuid, created, replaced) AS (
                 SELECT t.id, t.table_uuid, t.created_snapshot, t.replaced_table_id FROM tables t
                  WHERE t.table_uuid = ? AND ? >= t.created_snapshot
                 UNION ALL
                 SELECT a.id, a.table_uuid, a.created_snapshot, a.replaced_table_id
                   FROM ancestors l JOIN tables a
                     ON a.id = l.replaced AND a.created_snapshot < l.created
               )
               DELETE FROM offsets WHERE consumer_id = ? AND table_uuid <> ?
                 AND table_uuid IN (SELECT uuid FROM ancestors)""",
                tableUuid.toString(),
                snapshotId,
                consumerId,
                tableUuid.toString(),
            )
            runTx(catalog, freshTxid("offset"), null, tx, replay = WriteReplay.UNCONDITIONAL)
            return ConsumerOffset(consumerId, tableUuid, snapshotId, HogliteSchema.parse(now))
        }

    // ==================== commits ==========================================

    override fun commit(
        catalog: String,
        request: CommitRequest,
        userAgent: String?,
        allowedAppendTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
        namespaceFences: Map<String, NamespaceFence>,
    ): CommitResult {
        if (allowedAppendTableUuids != null) {
            throw HoglakeException.Forbidden("append-only table tokens are not supported on hoglite")
        }
        return catalogOperation(catalog) {
            HogliteCommit.commit(this, catalog, request, namespaceFence, namespaceFences)
        }
    }

    override fun receipt(
        catalog: String,
        operation: UUID,
    ): CommitResult =
        catalogOperation(catalog) {
            HogliteCommit.receipt(this, catalog, operation)
        }

    // ==================== shared internals =================================

    /**
     * Recheck retention after all dependent reads, including reads that
     * fail after expiry removes their rows. It detects an expiry that
     * passed [at] during [body]; nothing keeps [at] from expiring.
     *
     * With [floor], the expiry floor [body] counted retained change rows
     * from, a sweep that moved the floor without passing [at] is Expired
     * too: the reads before it counted rows the reads after it no longer
     * see, so the answer mixes two retention windows. A [headRetried]
     * read then reads again from the new head.
     */
    internal inline fun <T> retainedRead(
        catalog: String,
        at: Long,
        floor: Long? = null,
        body: () -> T,
    ): T =
        try {
            body()
        } finally {
            // A cutover between the body's reads and this one leaves no row: the migration's 503,
            // which the body's own failure (a renamed table) already raised, not a 404.
            val now =
                queryCatalog(catalog, "SELECT earliest_snapshot_id FROM meta WHERE id = 1").firstRow()
                    ?.get(0)?.asLong()
                    ?: throw migrationRefusalOr(catalog) { HoglakeException.NotFound("catalog '$catalog' not found") }
            if (at < now) {
                throw HoglakeException.Expired("snapshot $at expired while reading metadata")
            }
            if (floor != null && floor != now) {
                throw HoglakeException.Expired(
                    "the expiry floor moved from $floor to $now while reading snapshot $at",
                )
            }
        }

    /**
     * [read], once more from the new head when a [headRead] of several
     * statements ends [HoglakeException.Expired], at most
     * [HEAD_READ_ATTEMPTS] times (#686). Such a read pins the head its
     * first statement saw, and a commit plus an expiry sweep before its
     * last statement can move the floor past that head: on Postgres the
     * same listing is one statement and cannot expire. A pinned read's
     * Expired is final. The last attempt's Expired is too, which takes a
     * retention shorter than the read.
     */
    internal inline fun <T> headRetried(
        headRead: Boolean,
        read: () -> T,
    ): T {
        var attempt = 1
        while (true) {
            try {
                return read()
            } catch (e: HoglakeException.Expired) {
                if (!headRead || attempt == HEAD_READ_ATTEMPTS) throw e
                attempt++
            }
        }
    }

    /**
     * The one meta row of a catalog tenant. [dataPath] is the TRUSTED
     * value when [dataPathTrusted]: the one hoglite served from the tenant
     * manifest beside the row, not the row's own `meta.data_path`, which
     * any tenant writer can rewrite (#668). On a legacy tenant (a
     * manifest with no data_path) it is the row's value and
     * [dataPathTrusted] is false: reads and commits use it as before, and
     * every S3-acting path refuses through [trustedDataPath].
     */
    internal class MetaRow(
        val name: String,
        val dataPath: String,
        val head: Long,
        val schemaVersion: Long,
        val earliestSnapshotId: Long,
        val earliestSnapshotTime: Instant?,
        val retentionSeconds: Long?,
        val consumerFloor: Boolean,
        val dataPathTrusted: Boolean,
    ) {
        fun toCatalogInfo(): CatalogInfo =
            CatalogInfo(
                // hoglite tenants have no numeric id; the field is
                // internal-only, so a stable name hash keeps logs that
                // print it distinguishable without inventing a sequence.
                catalogId = name.hashCode().toLong() and 0x7fffffff,
                name = name,
                dataPath = dataPath,
                headSnapshotId = head,
                schemaVersion = schemaVersion,
                earliestSnapshotTime = earliestSnapshotTime,
                snapshotRetentionSeconds = retentionSeconds,
                consumerFloor = consumerFloor,
                earliestSnapshotId = earliestSnapshotId,
                orgMarkedContainment = false,
            )
    }

    internal val metaSql =
        "SELECT name, data_path, next_snapshot - 1, schema_version, earliest_snapshot_id, " +
            "earliest_snapshot_time, snapshot_retention_seconds, consumer_floor FROM meta WHERE id = 1"

    internal fun meta(catalog: String): MetaRow = metaRow(catalog, queryCatalog(catalog, metaSql))

    private sealed interface DropMetadata {
        data class Present(val meta: MetaRow) : DropMetadata

        /** The tenant exists and holds no catalog: no `meta` table at all. */
        data object Unbootstrapped : DropMetadata

        data object Absent : DropMetadata
    }

    /**
     * Only this drop-private probe permits proven absence without
     * poisoning an operation. The `meta` table is probed before the row
     * is read, so a tenant whose bootstrap never landed (the create
     * failed between the tenant PUT and its one transaction) is
     * [DropMetadata.Unbootstrapped] rather than a SQL error. A `meta`
     * table without its row is integrity damage (the bootstrap writes
     * both in one transaction; only raw SQL removes the row alone) and
     * is refused: the drop must not read it as "nothing here" and delete
     * a tenant whose other tables may still name live objects.
     */
    private fun dropMetadata(
        catalog: String,
        tenant: String,
    ): DropMetadata {
        fun read(sql: String): HogliteQueryResult? =
            try {
                client.query(tenant, sql, emptyList())
            } catch (r: HogliteRejected) {
                if (tenantAbsent(r)) null else throw mapRejected(catalog, r)
            }
        val probe = read(META_TABLE_EXISTS_SQL) ?: return DropMetadata.Absent
        if (probe.firstRow()!![0].asLong() == 0L) return DropMetadata.Unbootstrapped
        val result = read(metaSql) ?: return DropMetadata.Absent
        val row =
            result.firstRow()
                ?: throw migrationRefusalOr(catalog, tenant) {
                    HoglakeException.BackendUnavailable(
                        "catalog '$catalog' has no metadata row: its tenant holds hoglake's schema but `meta` is " +
                            "empty, which only raw SQL can do (the bootstrap writes both at once); refusing to drop " +
                            "a damaged tenant as an empty one — repair the row or remove the tenant by hand",
                    )
                }
        return DropMetadata.Present(metaRow(catalog, row, result.dataPath))
    }

    /**
     * [metaRow] of a [metaSql] answer; a missing row is the missing catalog,
     * unless the tenant was migrated to the converged schema ([migrationRefusal]).
     */
    internal fun metaRow(
        catalog: String,
        result: HogliteQueryResult,
    ): MetaRow =
        metaRow(
            catalog,
            result.firstRow()
                ?: throw migrationRefusalOr(catalog) { HoglakeException.NotFound("catalog '$catalog'") },
            result.dataPath,
        )

    /**
     * The refusal for a tenant that a converged-schema migration
     * ([HogliteMigrations]) holds, or null for any other tenant. Read only
     * after a fence guard or a meta read has already refused, so a healthy
     * request never pays for it, and every other refusal keeps its answer.
     *
     * Two states, both a retryable 503 (nothing about the request is wrong,
     * and no data is served from them), and both only for a tenant whose
     * catalog is [catalog] (a tenant holding another catalog keeps its 404):
     *  - frozen: `meta.dropping = 2` while the migration verifies and cuts
     *    over, `meta.name` = [catalog]. A real drop sets `1` and keeps its
     *    404 "being dropped".
     *  - cut over: the `meta` row is gone and `hog_catalog` names [catalog].
     *    The cutover deletes the row and renames every legacy data table in
     *    one transaction, so this code reads nothing from the tenant any more.
     * A legacy tenant has no `hog_catalog`, so the engine refuses the probe;
     * that, and any probe that cannot answer (the tenant gone), is null: the
     * caller's own answer stands.
     */
    internal fun migrationRefusal(
        catalog: String,
        tenant: String? = operationBindings.get()?.get(catalog)?.tenant,
    ): HoglakeException.BackendUnavailable? {
        if (tenant == null) return null
        val row =
            try {
                client.query(tenant, MIGRATION_PROBE_SQL, emptyList()).firstRow() ?: return null
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                return null
            } catch (_: Exception) {
                return null
            }
        val dropping = row.getOrNull(0)?.asLongOrNull()
        val metaName = row.getOrNull(1) as? String
        val convergedName = row.getOrNull(2) as? String
        return when {
            dropping == MIGRATING_DROP_FENCE && metaName == catalog ->
                HoglakeException.BackendUnavailable(
                    "catalog '$catalog' is being migrated to the converged tenant schema and refuses writes " +
                        "until the migration finishes or is abandoned; retry",
                )
            metaName == null && convergedName == catalog ->
                HoglakeException.BackendUnavailable(
                    "catalog '$catalog' was migrated to the converged tenant schema, which this server version " +
                        "does not read; retry against an upgraded server",
                )
            else -> null
        }
    }

    /** [migrationRefusal], else [fallback]'s refusal. */
    internal fun migrationRefusalOr(
        catalog: String,
        tenant: String? = operationBindings.get()?.get(catalog)?.tenant,
        fallback: () -> HoglakeException,
    ): HoglakeException = migrationRefusal(catalog, tenant) ?: fallback()

    /**
     * A [metaSql] row as the meta row of [catalog], and THE ONE PLACE the
     * tenant's data_path is read: [served] is the data_path hoglite sent
     * beside the row ([HogliteQueryResult.dataPath]). The served value
     * wins; the row's is compared and nothing more (see [servedDataPath]).
     *
     * The row's name must be [catalog]: [tenants] is the caller's mapping,
     * and a mapping error (a token whose `cat` names one catalog and whose
     * `rtg.t` is another catalog's tenant) must not serve, write or drop
     * the other catalog under the requested name (#670). The mismatch is
     * NotFound for the REQUESTED catalog, which names nothing about the
     * tenant's actual catalog to the caller; the warning carries both for
     * the operator. Every path that reads the meta row parses it here, and
     * the drop fence ([runTx]) guards the same equality for every
     * mutating transaction, so a write with no meta read is refused too.
     */
    internal fun addNamespaceFence(
        tx: HogliteTx,
        fence: NamespaceFence,
    ) {
        val c = fence.expectedContainment
        if (c == null) {
            tx.expectOne(
                "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL " +
                    "AND contained_field IS NULL AND contained_value IS NULL",
                fence.expectedNamespaceId,
            ) { HoglakeException.Forbidden("access denied") }
        } else {
            if (c.org != null) {
                throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
            }
            tx.expectOne(
                "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL " +
                    "AND contained_field = ? AND contained_value = ?",
                fence.expectedNamespaceId,
                c.field,
                c.value,
            ) { HoglakeException.Forbidden("access denied") }
        }
    }

    internal fun metaRow(
        catalog: String,
        row: List<Any?>,
        served: String?,
    ): MetaRow {
        val name = row[0].asString()
        if (name != catalog) {
            log.warn { "catalog '$catalog' resolved to a tenant whose meta names '$name'; refusing" }
            throw missingCatalog(catalog)
        }
        val rowDataPath = row[1].asString()
        val placed = dataPathTemplate?.let { HogliteHydrator.placement(it, catalog) }
        val (effectiveDataPath, trusted) =
            when {
                served != null -> servedDataPath(catalog, rowDataPath, served) to true
                placed != null && rowDataPath.trimEnd('/') == placed -> rowDataPath to true
                else -> rowDataPath to false
            }
        if (trusted || served != null) {
            operationBindings.get()?.get(catalog)?.tenant?.let { tid ->
                client.liveDataPaths[tid] = effectiveDataPath.trimEnd('/')
            }
        }
        return MetaRow(
            name = name,
            dataPath = effectiveDataPath,
            head = row[2].asLong(),
            schemaVersion = row[3].asLong(),
            earliestSnapshotId = row[4].asLong(),
            earliestSnapshotTime = (row[5] as? String)?.let { HogliteSchema.parse(it) },
            retentionSeconds = row[6].asLongOrNull(),
            consumerFloor = row[7].asLong() != 0L,
            dataPathTrusted = trusted,
        )
    }

    /**
     * The data_path hoglite [served] from the tenant manifest beside a
     * row carrying [rowDataPath] (`meta.data_path`), or null on a legacy
     * tenant. A row that differs from the manifest is a tenant writer
     * steering hoglake at another prefix, or a create that half-applied:
     * audited (`data_path_mismatch`, outcome `invariant_violation`) and
     * counted, never thrown — the served value is what every caller acts
     * on, and refusing the read would let the row deny service to the
     * catalog it belongs to. The two are compared without a trailing `/`,
     * as [placedDataPath] compares, so a row that names the same prefix
     * with or without one is not reported. The row's value is capped in
     * the audit detail ([Identifiers.cap], with its length): raw SQL
     * bypasses the create's length bound, and every meta read of the
     * catalog would otherwise copy whatever it holds into the audit log.
     */
    internal fun servedDataPath(
        catalog: String,
        rowDataPath: String,
        served: String?,
    ): String {
        if (served != null && served.trimEnd('/') != rowDataPath.trimEnd('/')) {
            Metrics.hogliteDataPathMismatch(catalog)
            Audit.event(
                "data_path_mismatch",
                catalog,
                null,
                outcome = "invariant_violation",
                detail =
                    "meta.data_path='${Identifiers.cap(rowDataPath)}' (${rowDataPath.length} chars) differs " +
                        "from the tenant manifest's '$served'; acting on the manifest's",
            )
            return served
        }
        return served ?: rowDataPath
    }

    /**
     * The catalog's verified data_path, for storage-acting paths (cleanup,
     * compaction, hydration, upload claims). Requires an independent trust
     * anchor: either `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE` matching `meta.data_path`
     * or a legacy engine-served `X-Hoglite-Data-Path`. Fails closed otherwise.
     */
    internal fun trustedDataPath(
        catalog: String,
        m: MetaRow,
        template: String? = dataPathTemplate,
    ): String {
        if (m.dataPathTrusted) return m.dataPath
        if (template != null) {
            // Let placedDataPath audit & surface the placement mismatch refusal.
            return m.dataPath
        }
        throw dataPathUnverified(catalog)
    }

    /** [trustedDataPath] for a row read outside [metaRow] (a join on `meta`). */
    internal fun trustedDataPath(
        catalog: String,
        rowDataPath: String,
        served: String?,
        template: String? = dataPathTemplate,
    ): String {
        val placed = template?.let { HogliteHydrator.placement(it, catalog) }
        if (placed != null) {
            val candidate = if (served != null) servedDataPath(catalog, rowDataPath, served) else rowDataPath
            return if (candidate.trimEnd('/') == placed) placed else candidate
        }
        return served?.let { servedDataPath(catalog, rowDataPath, it) } ?: throw dataPathUnverified(catalog)
    }

    /**
     * [trusted], a catalog's TRUSTED data_path ([trustedDataPath]: the
     * manifest's, never the row's), held to its placement under
     * [template] (HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE) when one is set:
     * the manifest is the authority, and the template is the operator's
     * statement of where every catalog lives, so a storage-acting path
     * runs only where BOTH agree. The placement (or [trusted], without a
     * template) is returned. A trusted path that is not the placement (a
     * catalog created before the template, or under another one) is
     * audited (`data_path_placement_mismatch`, outcome
     * `invariant_violation`), counted, and refused with [refuse]'s
     * exception, the [surface]'s own refusal. Callers resolve [trusted]
     * first, so a legacy tenant is [HoglakeException.DataPathUnverified]
     * whether or not a template is set.
     */
    internal fun placedDataPath(
        catalog: String,
        trusted: String,
        template: String?,
        surface: String,
        refuse: (placed: String) -> Throwable,
    ): String {
        if (template == null) return trusted
        val placed = HogliteHydrator.placement(template, catalog)
        if (trusted.trimEnd('/') == placed) return placed
        Metrics.hogliteDataPathPlacementMismatch(catalog, surface)
        Audit.event(
            "data_path_placement_mismatch",
            catalog,
            null,
            outcome = "invariant_violation",
            detail =
                "$surface refused: the tenant manifest's data_path '${Identifiers.cap(trusted)}' is not the " +
                    "catalog's placement '$placed' under HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE",
        )
        throw refuse(placed)
    }

    private fun dataPathUnverified(catalog: String): HoglakeException.DataPathUnverified =
        HoglakeException.DataPathUnverified(
            "catalog '$catalog' has no trusted data_path: its hoglite tenant was created before hoglite held " +
                "one, so nothing may delete or write under its prefix on the tenant's word; drop and recreate " +
                "the catalog (reads and commits are unaffected)",
        )

    /**
     * [items] whose object paths all lie under the catalog's trusted
     * data_path, for an answer that hands a reader file or DV paths
     * (scan plans, file listings, the changefeed). A row outside it was
     * written around hoglake's commit (which refuses such a path), so it
     * is dropped from the answer, audited and counted, rather than
     * served as the catalog's object or refused wholesale (a single such
     * row would otherwise deny every read of the table). Nothing is
     * dropped on a legacy tenant, whose only prefix is the row's own.
     * Compaction's planning uses the [String] form on its trusted prefix
     * (surface `compaction`), so a file outside it is skipped at planning
     * rather than failing the table's every run at the rewrite's open.
     */
    internal fun <T> underTrustedPrefix(
        catalog: String,
        m: MetaRow,
        surface: String,
        items: List<T>,
        paths: (T) -> List<String>,
    ): List<T> = if (m.dataPathTrusted) underTrustedPrefix(catalog, m.dataPath, surface, items, paths) else items

    /** [underTrustedPrefix] over [dataPath], a prefix the caller has already established as trusted. */
    internal fun <T> underTrustedPrefix(
        catalog: String,
        dataPath: String,
        surface: String,
        items: List<T>,
        paths: (T) -> List<String>,
    ): List<T> {
        val prefix = StoragePrefix.of(dataPath)
        return items.filter { item ->
            val outside = paths(item).filter { !prefix.admits(it) }
            if (outside.isEmpty()) return@filter true
            Metrics.pathOutsideDataPath(catalog, surface)
            Audit.event(
                "path_outside_data_path",
                catalog,
                outside.first(),
                outcome = "invariant_violation",
                detail = "dropped from the $surface answer: outside the catalog's data_path '$dataPath'",
            )
            false
        }
    }

    /** Resolve the read snapshot for a read path, with hoglake's guard order and typed refusals. */
    internal fun resolveRead(
        catalog: String,
        m: MetaRow,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Long {
        if (snapshot != null && atTimestamp != null) {
            throw HoglakeException.Validation("snapshot and at_timestamp are mutually exclusive")
        }
        if (snapshot != null) {
            if (snapshot < 0) throw HoglakeException.Validation("snapshot must be >= 0, got $snapshot")
            if (snapshot > m.head) {
                throw HoglakeException.Validation("snapshot $snapshot is ahead of head ${m.head}")
            }
            if (snapshot < m.earliestSnapshotId) {
                throw HoglakeException.Expired(
                    "snapshot $snapshot is below the expiry floor " +
                        "(earliest retained snapshot is ${m.earliestSnapshotId})",
                )
            }
            return snapshot
        }
        if (atTimestamp != null) return resolveTimestamp(catalog, m, atTimestamp)
        return m.head
    }

    /**
     * Largest retained snapshot with snapshot_time <= [atTimestamp]; before the floor -> Expired.
     *
     * ts never decreases as the id grows ([insertSnapshotRow]), so the newest
     * id with ts <= T is the answer. ORDER BY id walks the primary key
     * backwards and stops at the first match, as PostgreSQL's
     * RESOLVE_SNAPSHOT_SQL does. ts has no index: ORDER BY ts sorts every
     * retained snapshot.
     */
    internal fun resolveTimestamp(
        catalog: String,
        m: MetaRow,
        atTimestamp: Instant,
    ): Long =
        queryCatalog(
            catalog,
            "SELECT id FROM snapshots WHERE ts <= ? ORDER BY id DESC LIMIT 1",
            HogliteSchema.fmt(atTimestamp),
        ).firstRow()?.get(0)?.asLong()
            ?: throw HoglakeException.Expired(
                "no retained snapshot at or before $atTimestamp " +
                    "(earliest retained snapshot is ${m.earliestSnapshotId})",
            )

    /**
     * The live namespace named [namespace] AFTER FOLDING ASCII case
     * ([HogliteNames], [NameResolution]), read together with the meta
     * row; the answer carries the STORED name. This is the pre-flight
     * read of every namespace- and table-scoped write (dropNamespace,
     * dropTable, truncateTable, createTable, views) and of [liveTable],
     * and those writes answer from it before [runTx]'s name guard runs: a
     * stale expected id or UUID is a 409 carrying the live one, a
     * contained namespace a 403, an unknown name the namespace 404, two
     * fold-equal namespaces neither spelled as asked 422
     * `ambiguous_name`. Checking the meta row here keeps a mis-mapped
     * tenant (#670) the catalog 404 on those answers too, at no extra
     * round trip, in hoglake's check order (the catalog before the
     * namespace).
     */
    internal fun liveNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo {
        val (metaResult, nsResult) =
            readCatalog(
                catalog,
                listOf(
                    HogliteStatement(metaSql),
                    HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)),
                ),
            )
        metaRow(catalog, metaResult)
        return resolveNamespace(namespace, nsResult.rows)
            ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
    }

    /** [NameResolution] over namespace candidate rows read with [HogliteNames]' namespace columns. */
    internal fun resolveNamespace(
        requested: String,
        rows: List<List<Any?>>,
    ): NamespaceInfo? = NameResolution.resolve("namespace", requested, rows.map { namespaceInfo(it) }) { it.name }

    /** The namespace incarnation alive at [at], resolved by fold: created at or before it, not dropped by it. */
    internal fun namespaceAt(
        catalog: String,
        namespace: String,
        at: Long,
    ): NamespaceInfo =
        resolveNamespace(
            namespace,
            queryCatalog(catalog, HogliteNames.NAMESPACE_AT_CANDIDATES, namespace, at, at, namespace).rows,
        ) ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog' at snapshot $at")

    /**
     * The namespace a READ resolves [namespace] to: the live one for a
     * head read, else the incarnation alive at [at] ([namespaceAt]). A
     * pinned reader must still see a namespace dropped after its pin, and
     * must not see one recreated under the same name after it. The reads
     * that serve head and pinned requests from one body (listFiles,
     * partitionValues, fileStats, changes, planScan) resolve through here;
     * getTable and listTables, whose head requests take their own path
     * (headTable, headListing), call [namespaceAt] directly. So every
     * pinned read agrees on the incarnation. [at] alone cannot tell a head
     * read from a pinned read that names head, hence the flag.
     */
    internal fun namespaceForRead(
        catalog: String,
        namespace: String,
        at: Long,
        headRead: Boolean,
        namespaceFence: NamespaceFence? = null,
    ): NamespaceInfo {
        if (namespaceFence == null) {
            return if (headRead) liveNamespace(catalog, namespace) else namespaceAt(catalog, namespace, at)
        }
        if (namespaceFence.expectedContainment?.org != null) {
            throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
        }
        val missing = { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
        val fenced =
            readCatalog(
                catalog,
                listOf(
                    HogliteStatement(
                        "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ? AND dropping IN (0, 2)",
                        listOf(catalog),
                    ),
                    readFencedNamespaceStmt(namespaceFence),
                    HogliteStatement(
                        HogliteNames.NAMESPACE_AT_CANDIDATES,
                        listOf(namespace, at, at, namespace),
                    ),
                ),
            )
        if ((fenced[0].firstRow()?.get(0)?.asLong() ?: 0L) != 1L) throw missing()
        checkFencedNamespaceRow(fenced[1].firstRow(), namespace, namespaceFence, missing)
        val atNs = resolveNamespace(namespace, fenced[2].rows) ?: throw missing()
        namespaceFence.checkRead(atNs, missing)
        return atNs
    }

    internal fun readFencedNamespaceStmt(fence: NamespaceFence): HogliteStatement {
        if (fence.expectedContainment?.org != null) {
            throw HoglakeException.Validation("org-marked containment needs the Postgres backend")
        }
        return HogliteStatement(
            "SELECT $NAMESPACE_COLUMNS FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
            listOf(fence.expectedNamespaceId),
        )
    }

    internal fun checkFencedNamespaceRow(
        row: List<Any?>?,
        namespace: String,
        fence: NamespaceFence,
        missing: () -> HoglakeException,
    ): NamespaceInfo {
        val ns = row?.let(::namespaceInfo) ?: throw missing()
        if (ns.name != namespace || ns.containment != fence.expectedContainment) throw missing()
        return ns
    }

    /** A namespace row read with [NAMESPACE_COLUMNS]. */
    internal fun namespaceInfo(row: List<Any?>): NamespaceInfo =
        NamespaceInfo(
            row[0].asLong(),
            row[1].asString(),
            row[2]?.let { NamespaceContainment(it.asString(), row[3].asLong()) },
        )

    /** A live table row as the store uses one. [namespace] and [name] are the STORED names. */
    internal class TableRow(
        val tableId: Long,
        val tableUuid: UUID,
        val namespaceId: Long,
        val namespace: String,
        val name: String,
        val comment: String?,
        val properties: Map<String, String>,
        val nextRowId: Long,
        val schemaVersion: Long,
    )

    /**
     * [NameResolution] over table candidate rows read with
     * [TABLE_ROW_COLUMNS] first (the stored name at index 4). [namespace]
     * is the namespace's STORED name, for the ambiguity refusal.
     */
    internal fun resolveTable(
        namespace: String,
        requested: String,
        rows: List<List<Any?>>,
    ): List<Any?>? =
        NameResolution.resolve("table", requested, rows, NameResolution.inNamespace(namespace)) {
            it[4].asString()
        }

    /**
     * Resolve (namespace, name) at [at], by fold: the VERSION visible
     * then, of an incarnation alive then, so the answer carries the name
     * the table HAD at [at]. [namespace] is the requested spelling and
     * words the 404; [storedNamespace] is the resolved namespace's stored
     * name and words the ambiguity.
     *
     * Bounded by the namespace: `table_versions_name` leads with
     * namespace_id, and the NOCASE comparison filters that namespace's
     * versions, as an exact name at a snapshot already scans them on
     * PostgreSQL (docs/identifier-case.md: reads at a snapshot do not get
     * slower).
     */
    internal fun tableAt(
        catalog: String,
        namespaceId: Long,
        namespace: String,
        table: String,
        at: Long,
        storedNamespace: String,
    ): TableRow {
        val rows = queryCatalog(catalog, TABLE_AT_SQL, namespaceId, table, at, at, at, at, table).rows
        val row =
            resolveTable(storedNamespace, table, rows)
                ?: throw HoglakeException.NotFound(
                    "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                )
        return tableRowOf(row)
    }

    /**
     * [tableAt] for a read that may be at head ([headRead]: no snapshot or
     * timestamp asked for, [ns] the LIVE namespace). At head the table is
     * found through `tables`' head name ([TABLE_AT_HEAD_NAME_SQL]), so a
     * released tenant without `table_versions_name_nocase` scans one
     * namespace's live tables, not its version history; the version is
     * still the one visible at [at]. Nothing found falls back to [tableAt],
     * which is exact: a table renamed or dropped since [at] is no longer
     * under its head name but still has its version at [at].
     */
    internal fun tableForRead(
        catalog: String,
        ns: NamespaceInfo,
        namespace: String,
        table: String,
        at: Long,
        headRead: Boolean,
    ): TableRow {
        if (headRead) {
            val rows =
                queryCatalog(
                    catalog,
                    TABLE_AT_HEAD_NAME_SQL,
                    at,
                    at,
                    ns.name,
                    table,
                    ns.namespaceId,
                    at,
                    table,
                    table,
                ).rows
            resolveTable(ns.name, table, rows)?.let { return tableRowOf(it) }
        }
        return tableAt(catalog, ns.namespaceId, namespace, table, at, ns.name)
    }

    /**
     * The live table (namespace, name), both resolved by fold. The table
     * is read from `tables`' head name keyed on the namespace's STORED
     * name ([HogliteNames]), so the lookup is bounded by one namespace.
     */
    internal fun liveTable(
        catalog: String,
        namespace: String,
        table: String,
    ): TableRow {
        val ns = liveNamespace(catalog, namespace)
        val rows =
            queryCatalog(
                catalog,
                "SELECT $TABLE_ROW_COLUMNS FROM tables t " +
                    "JOIN table_versions v ON v.table_id = t.id AND v.end_snapshot IS NULL " +
                    "WHERE t.namespace = ? AND t.name = ? COLLATE NOCASE AND t.dropped_snapshot IS NULL " +
                    "ORDER BY t.name = ? DESC, t.name LIMIT ${NameResolution.CANDIDATE_LIMIT}",
                ns.name,
                table,
                table,
            ).rows
        val row =
            resolveTable(ns.name, table, rows)
                ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
        return tableRowOf(row)
    }

    @Suppress("UNCHECKED_CAST")
    internal fun tableRowOf(row: List<Any?>): TableRow =
        TableRow(
            tableId = row[0].asLong(),
            tableUuid = UUID.fromString(row[1].asString()),
            namespaceId = row[2].asLong(),
            namespace = row[3].asString(),
            name = row[4].asString(),
            comment = row[5] as? String,
            properties = json.readValue<Map<String, String>>(row[6].asString()),
            nextRowId = row[7].asLong(),
            schemaVersion = row[8].asLong(),
        )

    /** One column row as read back, before the tree is rebuilt. */
    private class ColumnRow(
        val fieldId: Long,
        val parentFieldId: Long?,
        val ordinal: Int,
        val name: String,
        val type: ColType,
        val typeParams: Map<String, Any?>?,
        val nullable: Boolean,
        val comment: String?,
    )

    /**
     * The column forest visible at [at], parents before children. With [latestTypes], each column's type
     * and type params are those of its field id's LATEST row, live or dropped: an id-less file's binding
     * (the Hoglite half of [com.posthog.hoglake.hydrator.Hydrator]'s `catalogColumns`). The names must be
     * [at]'s, but a width-changing promote after [at] re-encodes only the stats that existed when it ran,
     * and a promote then a drop leaves no live row while a snapshot between the two reads the promoted
     * type. One row per column visible at [at], each joined to its latest row by a primary-key probe, so
     * the result is as large as that schema, not the table's whole column history.
     */
    internal fun columnsAt(
        catalog: String,
        tableId: Long,
        at: Long,
        latestTypes: Boolean = false,
    ): List<Column> {
        val rows =
            queryCatalog(
                catalog,
                if (latestTypes) {
                    "SELECT c.field_id, c.parent_field_id, c.ordinal, c.name, l.type, l.type_params_json, " +
                        "c.nullable, c.comment FROM columns c JOIN columns l ON l.table_id = c.table_id " +
                        "AND l.field_id = c.field_id AND l.begin_snapshot = (SELECT MAX(m.begin_snapshot) " +
                        "FROM columns m WHERE m.table_id = c.table_id AND m.field_id = c.field_id) " +
                        "WHERE c.table_id = ? AND c.begin_snapshot <= ? " +
                        "AND (c.end_snapshot IS NULL OR c.end_snapshot > ?)"
                } else {
                    "SELECT field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment " +
                        "FROM columns WHERE table_id = ? AND begin_snapshot <= ? " +
                        "AND (end_snapshot IS NULL OR end_snapshot > ?)"
                },
                tableId,
                at,
                at,
            ).rows.map { r ->
                @Suppress("UNCHECKED_CAST")
                ColumnRow(
                    fieldId = r[0].asLong(),
                    parentFieldId = r[1].asLongOrNull(),
                    ordinal = r[2].asLong().toInt(),
                    name = r[3].asString(),
                    type = ColType.fromWire(r[4].asString()),
                    typeParams =
                        (r[5] as? String)
                            ?.trim()
                            ?.takeUnless { it.isEmpty() || it == "null" }
                            ?.let { json.readValue<Map<String, Any?>>(it) },
                    nullable = r[6].asLong() != 0L,
                    comment = r[7] as? String,
                )
            }

        // Group once, as TableRepo.assemble does. A filter per node is
        // quadratic: 10,000 flat columns cost 100 million comparisons.
        val byParent = rows.groupBy { it.parentFieldId }

        fun build(parent: Long?): List<Column> =
            byParent[parent].orEmpty().sortedBy { it.ordinal }.map { r ->
                Column(
                    fieldId = r.fieldId,
                    ordinal = r.ordinal,
                    def =
                        ColumnDef(
                            name = r.name,
                            type = r.type,
                            typeParams = r.typeParams,
                            nullable = r.nullable,
                            children = null,
                            comment = r.comment,
                        ),
                    children = build(r.fieldId),
                )
            }
        return build(null)
    }

    internal fun specAt(
        catalog: String,
        tableId: Long,
        at: Long,
    ): PartitionSpec? =
        queryCatalog(
            catalog,
            "SELECT spec_id, fields_json FROM partition_specs WHERE table_id = ? " +
                "AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) " +
                "ORDER BY spec_id DESC LIMIT 1",
            tableId,
            at,
            at,
        ).firstRow()?.let { r ->
            PartitionSpec(r[0].asLong(), json.readValue<List<PartitionFieldDef>>(r[1].asString()))
        }

    internal fun sortSpecAt(
        catalog: String,
        tableId: Long,
        at: Long,
    ): SortSpec? =
        queryCatalog(
            catalog,
            "SELECT spec_id, fields_json, begin_snapshot FROM sort_specs WHERE table_id = ? " +
                "AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?) " +
                "ORDER BY spec_id DESC LIMIT 1",
            tableId,
            at,
            at,
        ).firstRow()?.let { r ->
            SortSpec(r[0].asLong(), json.readValue<List<SortFieldDef>>(r[1].asString()), r[2].asLong())
        }

    /**
     * The table's object-prefix field id visible at [at] (`table_layouts`,
     * Postgres's LayoutRepo.layoutAt), or null when the option is off there.
     */
    internal fun layoutAt(
        catalog: String,
        tableId: Long,
        at: Long,
    ): Long? =
        queryCatalog(
            catalog,
            "SELECT object_prefix_field_id FROM table_layouts WHERE table_id = ? " +
                "AND begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)",
            tableId,
            at,
            at,
        ).firstRow()?.get(0)?.asLong()

    /** table_id -> live object-prefix field id, for every table whose option is on at head (LayoutRepo.live). */
    internal fun liveLayouts(catalog: String): Map<Long, Long> =
        queryCatalog(
            catalog,
            "SELECT table_id, object_prefix_field_id FROM table_layouts WHERE end_snapshot IS NULL",
        ).rows.associate { it[0].asLong() to it[1].asLong() }

    /**
     * The tenant the CURRENT operation on [catalog] is bound to. Only
     * valid inside [catalogOperation]; a value derived from it (a cursor
     * scope) is therefore scoped to that one incarnation of the name.
     */
    internal fun boundTenant(catalog: String): String {
        val binding =
            checkNotNull(operationBindings.get()?.get(catalog)) {
                "catalog '$catalog' has no operation binding"
            }
        binding.missing?.let { throw it }
        return binding.tenant
    }

    /** A file row plus its stored payloads, before per-endpoint projection. */
    internal class FileRow(
        val file: DataFile,
        val statsJson: String?,
        val splitOffsetsJson: String?,
    )

    internal fun toFileRow(r: List<Any?>): FileRow {
        val file =
            DataFile(
                dataFileId = r[0].asLong(),
                tableId = r[1].asLong(),
                path = r[2].asString(),
                fileFormat = r[3].asString(),
                recordCount = r[4].asLong(),
                fileSizeBytes = r[5].asLong(),
                footerSize = r[6].asLongOrNull(),
                rowIdStart = r[7].asLong(),
                explicitRowIds = r[8].asLong() != 0L,
                specId = r[9].asLongOrNull(),
                partitionValues = (r[10] as? String)?.let { json.readValue<List<String?>>(it) },
                statsState = StatsState.fromWire(r[11].asString()),
                beginSnapshot = r[14].asLong(),
            )
        return FileRow(file, r[12] as? String, r[13] as? String)
    }

    internal fun toDataFile(r: List<Any?>): DataFile = toFileRow(r).file

    /**
     * A file's stored stats rows ([statsJson]) resolved against the columns
     * visible at the read snapshot — one [FileColumnStats] per stored row
     * whose field id is a visible LEAF (and in [wanted], when given); a row
     * whose field id is not visible (a dropped column) is omitted.
     *
     * [byId] is [columnsByFieldId] of those columns. The caller builds it
     * ONCE per read, as ScanService does, not once per file.
     */
    internal fun resolveStoredStats(
        statsJson: String?,
        byId: Map<Long, Pair<String, Column>>,
        wanted: Set<Long>?,
    ): List<FileColumnStats> {
        val stored = statsJson?.let { json.readValue<List<ColumnStats>>(it) } ?: return emptyList()
        return stored.mapNotNull { stat ->
            if (wanted != null && stat.fieldId !in wanted) return@mapNotNull null
            val (path, col) = byId[stat.fieldId] ?: return@mapNotNull null
            if (col.def.type == ColType.VARIANT || col.def.type.isNested) return@mapNotNull null
            FileColumnStats(
                fieldId = stat.fieldId,
                name = col.def.name,
                path = path,
                type = col.def.type,
                typeParams = col.def.typeParams,
                stats = stat,
            )
        }
    }

    /** Attach each listed file's ordering-key range (RowIds for an unsorted table, SortKey for a sorted one). */
    private fun withOrderingBounds(
        catalog: String,
        tableId: Long,
        at: Long,
        sort: SortSpec?,
        page: List<FileRow>,
    ): List<DataFile> {
        if (page.isEmpty()) return emptyList()
        if (sort == null || sort.fields.isEmpty()) {
            return page.map { fr ->
                val f = fr.file
                if (f.recordCount <= 0) return@map f.copy(orderingBounds = null)
                f.copy(
                    orderingBounds =
                        FileOrderingBounds.RowIds(
                            lower = f.rowIdStart,
                            // Explicit row ids: row_id_start is only
                            // min(input row ids); the upper bound is
                            // arithmetic on a meaning the file lacks.
                            upper = if (f.explicitRowIds) null else f.rowIdStart + f.recordCount - 1,
                        ),
                )
            }
        }
        val leadingFieldId = sort.fields.first().sourceFieldId
        val byId = columnsByFieldId(columnsAt(catalog, tableId, at))
        val wanted = setOf(leadingFieldId)
        return page.map { fr ->
            // A file with no stored stats for the sort key carries no
            // bound — null is "unknown", not a computed lie.
            val bound = resolveStoredStats(fr.statsJson, byId, wanted).firstOrNull()
            fr.file.copy(orderingBounds = bound?.let { FileOrderingBounds.SortKey(it) })
        }
    }

    /**
     * Record each outcome after the run. Ledger failures never replace the task outcome, except a token
     * that lapsed at the ledger write ([HoglakeException.CommitOutcomeUnknown.tokenLapsed], #680): it
     * fails a run that succeeded, so the request answers 503, not 200, and takes the place of a failed
     * run's own failure, which it carries as suppressed: every route maps the exception it is thrown.
     *
     * The run is ONE catalog operation, so a manual sweep (`POST
     * .../maintenance/compact` and its kin, on the request thread) holds
     * its request's bulkhead permit from before its first call to after
     * the ledger write — across its rewrites and object-store work too,
     * since that is how long it holds the thread — and every store call
     * it makes runs under that permit rather than taking and returning
     * one of its own ([catalogOperation]). A background loop's sweep has
     * no admission and takes none (#679).
     */
    internal fun <T> recorded(
        catalog: String,
        task: com.posthog.hoglake.model.MaintenanceTask,
        trigger: com.posthog.hoglake.model.MaintenanceTrigger,
        body: () -> T,
    ): T =
        catalogOperation(catalog) {
            val startedAt = java.time.Instant.now()
            val result =
                try {
                    body()
                } catch (e: Throwable) {
                    recordRun(
                        catalog,
                        task,
                        trigger,
                        startedAt,
                        java.time.Instant.now(),
                        com.posthog.hoglake.model.MaintenanceRunStatus.FAILED,
                        // Never null (the ledger's CHECK ties `error` to a failed
                        // status), capped, from the root cause: MaintenanceRunStore's rule.
                        com.posthog.hoglake.persistence.MaintenanceRunStore.errorText(e),
                        (e as? com.posthog.hoglake.persistence.PartialResult)?.partial,
                    )?.let { lapse ->
                        // A run that failed by the lapse already answers it. Any other failure gives way:
                        // a route maps the exception it is thrown, and only the lapse says the request
                        // partly ran (#680). The run's own failure rides it, for the log.
                        if (!(e is HoglakeException.CommitOutcomeUnknown && e.tokenLapsed)) {
                            lapse.addSuppressed(e)
                            throw lapse
                        }
                    }
                    throw e
                }
            recordRun(
                catalog,
                task,
                trigger,
                startedAt,
                java.time.Instant.now(),
                com.posthog.hoglake.model.MaintenanceRunStatus.OK,
                null,
                result,
            )?.let { throw it }
            result
        }

    private val ledgerJson = com.posthog.hoglake.wireObjectMapper()

    /** Write one ledger row, best-effort: logs a failure and returns it only when it is a token lapse. */
    private fun recordRun(
        catalog: String,
        task: com.posthog.hoglake.model.MaintenanceTask,
        trigger: com.posthog.hoglake.model.MaintenanceTrigger,
        startedAt: java.time.Instant,
        finishedAt: java.time.Instant,
        status: com.posthog.hoglake.model.MaintenanceRunStatus,
        error: String?,
        result: Any?,
    ): HoglakeException.CommitOutcomeUnknown? {
        val binding = operationBindings.get()?.get(catalog)
        val taskMissing = binding?.missing
        try {
            return runCatching {
                val tx = HogliteTx()
                tx.add(
                    "INSERT INTO maintenance_runs(task, run_trigger, started_at, finished_at, status, error, " +
                        "result_json) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    task.wire,
                    trigger.wire,
                    HogliteSchema.fmt(startedAt),
                    // The pod clock can step back during a run; CHECK (finished_at >=
                    // started_at) would refuse the row and this warn-only path lose it.
                    HogliteSchema.fmt(maxOf(startedAt, finishedAt)),
                    status.wire,
                    error,
                    result?.let { ledgerJson.writeValueAsString(it) },
                )
                runTx(catalog, freshTxid("ledger"), null, tx)
            }.exceptionOrNull()?.let { e ->
                io.github.oshai.kotlinlogging.KotlinLogging.logger {}
                    .warn(e) { "maintenance ledger: failed to record $task run for catalog '$catalog'" }
                e as? HoglakeException.CommitOutcomeUnknown
            }?.takeIf { it.tokenLapsed }
        } finally {
            // Keep the tenant binding and any task-level absence. Do not retain absence found only by the ledger.
            binding?.missing = taskMissing
        }
    }

    // ---- backends over the same tenant -------------------------------------

    /** Upload claims (claim/renew/abandon/expiry sweep) on this store's tenant tables. */
    internal val uploads: HogliteUploads by lazy { HogliteUploads(this, ledgerRetentionSeconds) }

    /** Atomic table creations (prepare/publish/abort receipts) on this store's tenant tables. */
    internal val tableCreations: HogliteTableCreations by lazy { HogliteTableCreations(this) }

    /** ALTER TABLE on this store's tenant tables. */
    internal val alters: HogliteAlters by lazy { HogliteAlters(this) }
    internal val views: HogliteViews by lazy { HogliteViews(this) }
    internal val options: HogliteOptions by lazy { HogliteOptions(this) }
    internal val expiry: HogliteExpiry by lazy {
        HogliteExpiry(this, expiryPurgePage, expiryPurgeBudgetMs, retirement)
    }
    internal val retirement: HogliteRetirement by lazy {
        HogliteRetirement(this, retirementBatch, retirementQueueCeiling, cursors = retirementCursors)
    }
    internal val hydratorMaintenance: HogliteHydrator by lazy { HogliteHydrator(this) }

    /**
     * Load a receipt with logical expiry.
     * Write-side callers also persist lazy expiry.
     * Status reads never require write authority.
     */
    internal fun loadCreationOrThrow(
        catalog: String,
        operationId: UUID,
        persistExpiry: Boolean = true,
    ): com.posthog.hoglake.service.TableCreation {
        if (persistExpiry) {
            runTx(
                catalog,
                freshTxid("creation-expire"),
                null,
                HogliteTx().apply {
                    add(
                        "UPDATE table_creations SET state = 'aborted', reason = 'expired' " +
                            "WHERE operation = ? AND state = 'prepared' " +
                            "AND julianday(expires_at) <= ${HogliteSchema.CREATION_NOW_SQL}",
                        operationId.toString(),
                    )
                },
            )
        }
        // Complete the clock read before the receipt's snapshot can be pinned.
        // A later clock over an older prepared snapshot could falsely report terminal expiry.
        val expiryCut =
            if (persistExpiry) {
                null
            } else {
                (queryCatalog(catalog, "SELECT ${HogliteSchema.CREATION_NOW_SQL}").firstRow()!![0] as Number).toDouble()
            }
        val expiryView =
            if (expiryCut == null) {
                "0"
            } else {
                "CASE WHEN state = 'prepared' AND julianday(expires_at) <= ? THEN 1 ELSE 0 END"
            }
        val row =
            queryCatalog(
                catalog,
                "SELECT table_uuid, definition_json, write_path, state, expires_at, snapshot_id, " +
                    "schema_version, reason, $expiryView FROM table_creations WHERE operation = ?",
                *if (expiryCut == null) {
                    arrayOf<Any?>(operationId.toString())
                } else {
                    arrayOf<Any?>(expiryCut, operationId.toString())
                },
            ).firstRow()
                ?: throw HoglakeException.NotFound("table creation operation '$operationId'")
        val definition =
            com.posthog.hoglake.service.TableCreationDefinitionCodec.decode(
                row[1].asString(),
                "table creation operation $operationId",
            )
        val expires = HogliteSchema.parse(row[4].asString())
        val expired = row[8].asLong() == 1L
        return com.posthog.hoglake.service.TableCreation(
            operationId,
            UUID.fromString(row[0].asString()),
            definition,
            com.posthog.hoglake.model.initialColumns(definition.columns),
            row[2].asString(),
            if (expired) "aborted" else row[3].asString(),
            expires,
            row[5].asLongOrNull(),
            row[6].asLongOrNull(),
            if (expired) "expired" else row[7] as? String,
        )
    }

    internal val partitions: HoglitePartitions by lazy {
        HoglitePartitions(this, smallFileThresholdBytes, minInputFiles, maxInputFiles)
    }
    internal val partitionLookup: HoglitePartitionLookup by lazy {
        HoglitePartitionLookup(this, admission = partitionLookupAdmission)
    }

    // ---- transports --------------------------------------------------------

    /**
     * Run [tx] against [catalog]'s tenant.
     *
     * Every mutating tenant transaction carries the FENCE as its first
     * [FENCE_STATEMENTS] statements. Statement 0 is the NAME GUARD: the
     * tenant's meta names [catalog], so a tenant [tenants] mapped to the
     * wrong name is never written (the [metaRow] check for writes whose
     * pre-flight reads skip the meta row; #670). Statement 1 is the DROP
     * FENCE: dropCatalog's fencing phase sets `meta.dropping` under the
     * same guard set that proves the catalog empty, and this statement
     * is what stops any later write (namespace create, commit) from
     * landing between those checks and the tenant's deletion. Bootstrap
     * opts out (it is what CREATES the meta row).
     *
     * [txid] is fresh per call, so a transaction whose answer was lost
     * surfaces as [HoglakeException.CommitOutcomeUnknown] and the API
     * caller's retry is a NEW transaction. [replay] says what that retry
     * does (#682), and so whether the 503 invites one with `Retry-After`:
     * the default, [WriteReplay.CONVERGES], when a blind replay reaches
     * the same state and answers 200; [WriteReplay.KEYLESS_COMMIT],
     * [WriteReplay.UNCONDITIONAL] or [WriteReplay.DDL] when it would apply
     * a second time, undo a write that landed in between, or be refused.
     * The client raises every unknown outcome as a converging one; the
     * other classes re-raise it with the write's own (same txid and
     * detail, the client's as cause), so the 503 carries no `Retry-After`
     * and its detail says to read before deciding, as a lost COMMIT
     * acknowledgement on PostgreSQL (a 500) invites nothing.
     */
    internal fun runTx(
        catalog: String,
        txid: String,
        fp: String?,
        tx: HogliteTx,
        fenced: Boolean = true,
        replay: WriteReplay = WriteReplay.CONVERGES,
    ): List<HogliteQueryResult> =
        try {
            val statements =
                if (fenced) {
                    listOf(
                        HogliteStatement(NAME_GUARD_SQL, listOf(catalog), expectScalarInt = 1),
                        HogliteStatement(DROP_FENCE_SQL, emptyList(), expectScalarInt = 1),
                    ) + tx.statements()
                } else {
                    tx.statements()
                }
            val results =
                withBoundTenant(catalog) { tenant ->
                    client.tx(tenant, txid, fp, statements)
                }
            if (fenced) results.subList(FENCE_STATEMENTS, results.size) else results
        } catch (g: HogliteGuardFailure) {
            if (fenced) {
                when (g.statementIndex) {
                    0 -> {
                        migrationRefusal(catalog)?.let { throw it }
                        log.warn { "catalog '$catalog' resolved to a tenant holding another catalog; refused" }
                        throw missingCatalog(catalog)
                    }
                    1 -> throw migrationRefusal(catalog)
                        ?: missingCatalog(catalog, "catalog '$catalog' (it is being dropped)")
                }
                throw tx.classify(HogliteGuardFailure(g.statementIndex - FENCE_STATEMENTS, g.message ?: "guard failed"))
            }
            throw tx.classify(g)
        } catch (r: HogliteRejected) {
            throw mapRejected(catalog, r)
        } catch (u: HoglakeException.CommitOutcomeUnknown) {
            if (replay == WriteReplay.CONVERGES) throw u
            throw u.withReplay(replay)
        }

    internal fun queryCatalog(
        catalog: String,
        sql: String,
        vararg args: Any?,
    ): HogliteQueryResult =
        try {
            withBoundTenant(catalog) { tenant -> client.query(tenant, sql, args.toList()) }
        } catch (r: HogliteRejected) {
            throw mapRejected(catalog, r)
        }

    /**
     * Several reads of [catalog] as ONE read-only transaction on the bound
     * incarnation ([HogliteClient.readTx]): one snapshot, one reader slot,
     * one durability park. Same binding and error mapping as
     * [queryCatalog], so a failed batch raises what the failed single read
     * would have.
     */
    internal fun readCatalog(
        catalog: String,
        statements: List<HogliteStatement>,
    ): List<HogliteQueryResult> {
        return try {
            withBoundTenant(catalog) { tenant -> client.readTx(tenant, statements) }
        } catch (r: HogliteRejected) {
            throw mapRejected(catalog, r)
        }
    }

    /** No per-call refresh: a bound 404 aborts the entire plan. */
    private fun <T> withBoundTenant(
        catalog: String,
        call: (String) -> T,
    ): T {
        // Every tenant query/read/tx belongs to one already-entered operation.
        val tenant = boundTenant(catalog)
        try {
            return call(tenant)
        } catch (r: HogliteRejected) {
            if (r.status == 404) throw missingCatalog(catalog)
            throw r
        }
    }

    private inline fun <T> backendCall(
        catalog: String,
        call: () -> T,
    ): T =
        try {
            call()
        } catch (r: HogliteRejected) {
            if (r.status == 401 || r.status == 403) throw mapRejected(catalog, r)
            throw r
        }

    /**
     * The bootstrap's first look at a new tenant: `PRAGMA foreign_keys`,
     * read through [FOREIGN_KEYS_PROBE_SQL] on one of its connections. An
     * engine that refuses the statement (a build that denies the pragma)
     * or reads 0 is misconfigured for this schema: 503, never the
     * Validation the bootstrap transaction's generic refusal mapping would
     * make of a refused probe. Authority and tenant answers keep their
     * meaning, and an engine that cannot answer is 503 here rather than a
     * refused bootstrap later. Only a read-guard answer (result too large,
     * query timeout) says nothing about the flag; it is left to the
     * bootstrap transaction, which repeats the read on the writer
     * connection as its own guard.
     */
    private fun probeForeignKeys(
        catalog: String,
        tenantId: String,
    ) {
        val row =
            try {
                client.query(tenantId, FOREIGN_KEYS_PROBE_SQL).firstRow()
            } catch (r: HogliteRejected) {
                // Before the bootstrap: no migration can hold this tenant, so no probe for one.
                when (val mapped = mapRejected(catalog, r, probeMigration = false)) {
                    is HoglakeException.Validation ->
                        throw HoglakeException.BackendUnavailable(
                            "hoglite refused to report PRAGMA foreign_keys for tenant '$tenantId' " +
                                "(${r.status}: ${r.body}); the catalog schema relies on it, " +
                                "so the engine is misconfigured",
                        )
                    is HoglakeException.BackendResultTooLarge, is HoglakeException.BackendQueryTimeout -> return
                    else -> throw mapped
                }
            }
        if (row?.get(0).asLongOrNull() != 1L) throw HoglakeException.BackendUnavailable(foreignKeysOff(tenantId))
    }

    private fun foreignKeysOff(tenantId: String): String =
        "hoglite tenant '$tenantId' does not enforce foreign keys (PRAGMA foreign_keys is off); " +
            "the catalog schema relies on them, so the engine is misconfigured"

    /** The engine's `code` label on a rejection body, or null. */
    private fun rejectionCode(r: HogliteRejected): String? =
        runCatching { json.readTree(r.body) }.getOrNull()?.get("code")?.asText()

    /** The engine's `error` message on a rejection body, else the body. */
    private fun rejectionDetail(r: HogliteRejected): String =
        runCatching { json.readTree(r.body) }.getOrNull()?.get("error")?.asText() ?: r.body

    /**
     * The typed exception a deterministic hoglite refusal means. A
     * [HoglakeException] (a client-visible status) for everything the
     * caller could have caused or can act on; a [HogliteIntegrityViolation]
     * (500, logged with its stack) for a FOREIGN KEY refusal, which the
     * schema's constraints turn from silent corruption into a refused
     * transaction and which only a store bug can produce — every statement
     * the store sends resolves its parents under guards first. A "no such
     * table" refusal is first checked against a migration's cutover
     * ([migrationRefusal]) unless [probeMigration] is false (before a
     * bootstrap, where no migration can hold the tenant).
     */
    internal fun mapRejected(
        catalog: String,
        r: HogliteRejected,
        probeMigration: Boolean = true,
    ): RuntimeException {
        val body = runCatching { json.readTree(r.body) }.getOrNull()
        val code = body?.get("code")?.asText()
        val detail = body?.get("error")?.asText() ?: r.body
        return when {
            // Only before a tx of the request applied: the client makes a later 401 CommitOutcomeUnknown.
            // Under static DB auth (auth='none' or 'token'), 401/403 from the engine means backend
            // credential misconfiguration, not a caller token issue; classify as backend error so
            // clients do not retry with fresh caller JWTs.
            r.status == 401 ->
                if (client.usesStaticAuth) {
                    HoglakeException.BackendUnavailable("hoglite rejected backend credentials (401): $detail")
                } else {
                    client.authorityRefusal(r.backendClockSeconds)
                }
            r.status == 403 ->
                if (client.usesStaticAuth) {
                    HoglakeException.BackendUnavailable("hoglite rejected backend credentials (403): $detail")
                } else {
                    HoglakeException.Forbidden("backend refused request authority")
                }
            r.status == 404 -> missingCatalog(catalog)
            code == "result_too_large" ->
                HoglakeException.BackendResultTooLarge(
                    "hoglite result exceeds the engine limit; narrow the request: $detail",
                )
            code == "query_timeout" ->
                HoglakeException.BackendQueryTimeout(
                    "hoglite query exceeded the engine deadline; narrow the request: $detail",
                )
            FOREIGN_KEY_REFUSAL in detail && (code == "refused" || r.status in setOf(409, 422)) ->
                HogliteIntegrityViolation(catalog, detail)
            // A cut-over tenant's legacy tables are renamed away: the statement fails to prepare.
            probeMigration && "no such table" in detail && (code == "refused" || r.status in setOf(400, 409, 422)) ->
                migrationRefusalOr(catalog) { HoglakeException.Validation("hoglite refused the statement: $detail") }
            // /query's bare 409 is SQL refusal; readTx also normalizes refused 422 to 409.
            code in setOf("refused", "out_of_memory") || r.status in setOf(400, 409, 422) ->
                HoglakeException.Validation("hoglite refused the statement: $detail")
            // An unclassified engine/proxy server failure is not a deterministic request refusal.
            else -> HoglakeException.BackendUnavailable("hoglite answered ${r.status}: $detail")
        }
    }

    /**
     * hoglite's 404 for a tenant with no manifest. Matched on the engine's
     * message too: a 404 from anything else (a wrong URL, a proxy) must not
     * read as "no catalogs".
     */
    private fun tenantAbsent(r: HogliteRejected): Boolean = r.status == 404 && "tenant does not exist" in r.body

    // ---- small shared pieces ------------------------------------------------

    private fun sortColumnSql(sort: FileRepo.FileSortColumn): String =
        when (sort) {
            FileRepo.FileSortColumn.ID -> "id"
            FileRepo.FileSortColumn.PATH -> "path"
            FileRepo.FileSortColumn.RECORD_COUNT -> "record_count"
            FileRepo.FileSortColumn.SIZE -> "file_size_bytes"
            FileRepo.FileSortColumn.STATS -> "stats_state"
            FileRepo.FileSortColumn.BEGIN_SNAPSHOT -> "begin_snapshot"
        }

    internal fun insertColumnRows(
        tx: HogliteTx,
        tableIdSql: String,
        columns: List<Column>,
    ) {
        fun walk(
            cols: List<Column>,
            parent: Long?,
        ) {
            for (c in cols) {
                tx.add(
                    "INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, " +
                        "type_params_json, nullable, comment, begin_snapshot) " +
                        "VALUES ($tableIdSql, ?, ?, ?, ?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                    c.fieldId,
                    parent,
                    c.ordinal,
                    c.def.name,
                    c.def.type.wire,
                    c.def.typeParams?.let { json.writeValueAsString(it) },
                    if (c.def.nullable) 1L else 0L,
                    c.def.comment,
                )
                walk(c.children, c.fieldId)
            }
        }
        walk(columns, null)
    }

    internal fun validateCatalogName(name: String) {
        if (!CATALOG_NAME_REGEX.matches(name)) {
            throw HoglakeException.Validation(
                "invalid catalog name '${Identifiers.cap(name)}' (must match ${Identifiers.CATALOG_NAME_PATTERN})",
            )
        }
    }

    companion object {
        internal const val SCAN_PAGE_SIZE = 256
        internal const val SCAN_MAX_FILES = 1_000_000
        internal const val SCAN_MAX_BYTES = 512L * 1024 * 1024

        /** Largest payload a scan page carries inline; a larger one is read alone, never refused. */
        internal const val SCAN_MAX_ROW_JSON_BYTES = 64 * 1024

        /**
         * Summed stored length of the payloads one read-alone query carries:
         * a quarter of hoglited's 64 MiB response cap, which leaves room for
         * JSON escaping. A single larger payload still goes on its own query.
         */
        internal const val SCAN_ALONE_BATCH_BYTES = 16L * 1024 * 1024
        internal const val SCAN_MAX_METADATA_BYTES = 64L * 1024 * 1024

        /**
         * Rows per page of a listing ([listNamespaces], [listConsumers],
         * [listOffsets]; [listTables] pages by [TABLE_PAGE_SIZE]).
         * hoglited refuses a read of more than 100k rows or 64 MiB (#686).
         */
        internal const val LISTING_PAGE_SIZE = 1_000

        /**
         * Rows per page of [listTables]. A table row is the largest a
         * listing reads: a comment of 16,384 characters, each of which
         * the reply's JSON can escape to six bytes (`\u0001`), is about
         * 98 KB, so a page of 500 stays under the 64 MiB cap.
         */
        internal const val TABLE_PAGE_SIZE = 500

        /**
         * Files per statement of a pinned getTable's or listTables's
         * totals. A statement over every file of a table crosses
         * hoglited's 5 s query timeout at a few million files (#686);
         * 100k files sum in a fraction of a second.
         */
        internal const val TOTALS_RANGE_SIZE = 100_000

        /**
         * Files per statement of [partitionValues] and of the partition
         * reports' manifest read ([HoglitePartitions]), each returning up
         * to one row per file: a tenth of hoglited's 100k-row cap. A range
         * whose rows pass the 64 MiB cap is read again at half the files
         * ([fileRanges]).
         */
        internal const val PARTITION_RANGE_SIZE = 10_000

        /**
         * Heap estimate of the value counts one [partitionValues] request
         * holds at once, shared among its fields; past it a field counts
         * a window of its values per walk of the manifest.
         */
        internal const val PARTITION_VALUES_HELD_BYTES = 64L * 1024 * 1024

        /** [partitionValues]'s estimate of a held count's heap beside its value's chars. */
        internal const val PARTITION_VALUE_ENTRY_BYTES = 96L

        /**
         * Heap estimate of the groups and small-file sizes one partition
         * report ([HoglitePartitions]) holds; past it the report refuses
         * instead of holding more of the manifest.
         */
        internal const val PARTITION_REPORT_HELD_BYTES = 64L * 1024 * 1024

        /** A partition report's estimate of a held group's heap beside its partition values' chars. */
        internal const val PARTITION_GROUP_ENTRY_BYTES = 256L

        /**
         * A partition report's estimate of a held small file's heap: its
         * size, and the boxed, indexed copy the planner's pack sorts when
         * the debt of its group is computed.
         */
        internal const val PARTITION_SMALL_FILE_BYTES = 64L

        /**
         * Wall-clock bound of one [partitionValues] request's walks per
         * field of the table's spec: the 60 s `statement_timeout` of a
         * PostgreSQL request session, which bounds each of that store's
         * per-field aggregates.
         */
        internal const val PARTITION_VALUES_FIELD_DEADLINE_MS = 60_000L

        /**
         * Partition fields per statement of [partitionValues]: one
         * statement per range for a spec of up to this many fields.
         */
        internal const val PARTITION_FIELDS_PER_READ = 4

        /** Attempts of a head read that expiry outruns ([headRetried]). */
        internal const val HEAD_READ_ATTEMPTS = 3

        /**
         * Rows per statement of [storageUsage]'s sums: up to this many
         * `files` in id order (a rowid seek), this many `dvs` in
         * delete_file_id order (a dvs_delete_file seek), and this many
         * undrained removals of each cleanup queue in id order.
         */
        internal const val STORAGE_RANGE_SIZE = 100_000

        private val CATALOG_NAME_REGEX = Regex(Identifiers.CATALOG_NAME_PATTERN)

        /** The namespace columns [namespaceInfo] reads, in its order. */
        private const val NAMESPACE_COLUMNS = "id, name, contained_field, contained_value"

        /** The columns [tableRowOf] reads, in its order, over `tables t` joined to `table_versions v`. */
        internal const val TABLE_ROW_COLUMNS =
            "t.id, t.table_uuid, v.namespace_id, v.namespace, v.name, v.comment, " +
                "v.properties_json, t.next_row_id, t.schema_version"

        /**
         * [tableAt]'s read: the table versions of one namespace visible at a
         * snapshot, fold-equal to a name. Args: namespace id, name, at four
         * times, name.
         */
        internal const val TABLE_AT_SQL =
            "SELECT $TABLE_ROW_COLUMNS FROM table_versions v " +
                "JOIN tables t ON t.id = v.table_id " +
                "WHERE v.namespace_id = ? AND v.name = ? COLLATE NOCASE " +
                "AND v.begin_snapshot <= ? AND (v.end_snapshot IS NULL OR v.end_snapshot > ?) " +
                "AND t.created_snapshot <= ? AND (t.dropped_snapshot IS NULL OR t.dropped_snapshot > ?) " +
                "ORDER BY v.name = ? DESC, v.name LIMIT ${NameResolution.CANDIDATE_LIMIT}"

        /**
         * [tableForRead]'s head lookup: a live table of the namespace by its
         * head name (`tables_live_name_nocase`, keyed on the namespace's
         * STORED name), with its version visible at a snapshot, whose name
         * then is fold-equal too. Args: at, at, stored namespace, name,
         * namespace id, at, name, name.
         */
        internal const val TABLE_AT_HEAD_NAME_SQL =
            // CROSS JOIN fixes `tables` as the outer loop (SQLite's documented
            // join-order override): the planner otherwise drives from
            // table_versions_name_nocase, which a released tenant lacks.
            "SELECT $TABLE_ROW_COLUMNS FROM tables t " +
                "CROSS JOIN table_versions v ON v.table_id = t.id " +
                "AND v.begin_snapshot <= ? AND (v.end_snapshot IS NULL OR v.end_snapshot > ?) " +
                "WHERE t.namespace = ? AND t.name = ? COLLATE NOCASE AND t.dropped_snapshot IS NULL " +
                "AND v.namespace_id = ? AND t.created_snapshot <= ? AND v.name = ? COLLATE NOCASE " +
                "ORDER BY v.name = ? DESC, v.name LIMIT ${NameResolution.CANDIDATE_LIMIT}"

        /**
         * CatalogService's containment field rule (its CONTAINMENT_FIELD is
         * private). Keep the two the same: the hoglite CHECK has no regex,
         * so this is the only check of the field on this backend.
         */
        private val CONTAINMENT_FIELD = Regex("^[a-z][a-z0-9_]{0,62}$")

        /**
         * Rows per page of the escaped-spelling pass of the containment
         * scan. hoglite refuses a large result (413), and a path can be
         * about 1 KiB.
         */
        internal const val CONTAINMENT_SCAN_PAGE = 256

        /**
         * [storageUsage]'s sum of one range: for the files after an id,
         * the DVs after a delete_file_id, and the undrained removals of
         * each cleanup queue after an id, at most a limit of each, the
         * last key, the bytes (none for a removal) and the rows read. No
         * live-row predicate on files or DVs. The removal arms spell the
         * removals_staging_queue and removals_bulk_queue predicates, so
         * each is a walk of its partial index.
         */
        internal const val STORAGE_RANGE_SQL =
            "SELECT * FROM " +
                "(SELECT MAX(r.k), COALESCE(SUM(r.b),0), COUNT(*) FROM " +
                "(SELECT id AS k, file_size_bytes AS b FROM files WHERE id > ? ORDER BY id LIMIT ?) r), " +
                "(SELECT MAX(r.k), COALESCE(SUM(r.b),0), COUNT(*) FROM " +
                "(SELECT delete_file_id AS k, file_size_bytes AS b FROM dvs WHERE delete_file_id > ? " +
                "ORDER BY delete_file_id LIMIT ?) r), " +
                "(SELECT MAX(r.k), 0, COUNT(*) FROM (SELECT id AS k FROM removals WHERE drained_at IS NULL " +
                "AND reason = 'compaction_staging' AND id > ? ORDER BY id LIMIT ?) r), " +
                "(SELECT MAX(r.k), 0, COUNT(*) FROM (SELECT id AS k FROM removals WHERE drained_at IS NULL " +
                "AND reason <> 'compaction_staging' AND id > ? ORDER BY id LIMIT ?) r)"

        /** Catalogs per `/v1/query-batch` request in [listCatalogs]. */
        const val LIST_BATCH_SIZE = 250

        /** Concurrent single reads when the engine has no `/v1/query-batch`. */
        const val LIST_FALLBACK_PARALLELISM = 16

        /**
         * The bootstrap's enforcement probe: `PRAGMA foreign_keys` on the
         * connection running the transaction, read through its table-valued
         * form because hoglite refuses `PRAGMA` statements through `/tx`
         * and `/query` and lets the flag only be read. 1 = enforced.
         */
        internal const val FOREIGN_KEYS_PROBE_SQL = "SELECT foreign_keys FROM pragma_foreign_keys"

        /** SQLite's message for a refused FOREIGN KEY, immediate or at commit (deferred). */
        internal const val FOREIGN_KEY_REFUSAL = "FOREIGN KEY constraint failed"

        /** [runTx]'s fence, statement 0: the tenant's meta names the catalog being written (one `?`, the name). */
        internal const val NAME_GUARD_SQL = "SELECT COUNT(*) FROM meta WHERE id = 1 AND name = ?"

        /** [runTx]'s fence, statement 1: no drop has fenced the catalog. */
        internal const val DROP_FENCE_SQL = "SELECT COUNT(*) FROM meta WHERE id = 1 AND dropping = 0"

        /** The statements [runTx] prepends to a fenced transaction; its results are stripped from the answer. */
        internal const val FENCE_STATEMENTS = 2

        /**
         * `meta.dropping` while a converged-schema migration ([HogliteMigrations]) verifies and cuts
         * over: [DROP_FENCE_SQL] refuses writes as for a drop, [migrationRefusal] answers them 503.
         */
        internal const val MIGRATING_DROP_FENCE = 2L

        /** `meta.dropping` values under which a namespace-fenced read serves: none, or a migration's freeze. */
        internal val READABLE_DROPPING = setOf(0L, MIGRATING_DROP_FENCE)

        /**
         * [migrationRefusal]'s probe: `meta.dropping` and `meta.name` (NULL: no row), then
         * `hog_catalog.name`. A tenant no migration touched has no `hog_catalog`: refused.
         */
        internal const val MIGRATION_PROBE_SQL =
            "SELECT (SELECT dropping FROM meta WHERE id = 1), (SELECT name FROM meta WHERE id = 1), " +
                "(SELECT name FROM hog_catalog WHERE catalog_id = 1)"

        internal fun freshTxid(prefix: String): String = "$prefix:${UUID.randomUUID()}"

        /**
         * A token lapse ([HoglakeException.CommitOutcomeUnknown.tokenLapsed]) among [e]'s causes and
         * suppressed exceptions, where a wrapped partial result or [recorded]'s ledger write attaches one.
         */
        internal fun tokenLapse(e: Throwable): HoglakeException.CommitOutcomeUnknown? {
            val seen = java.util.Collections.newSetFromMap(java.util.IdentityHashMap<Throwable, Boolean>())
            val pending = ArrayDeque(listOf(e))
            while (pending.isNotEmpty() && seen.size < 32) {
                val next = pending.removeFirst()
                if (!seen.add(next)) continue
                if (next is HoglakeException.CommitOutcomeUnknown && next.tokenLapsed) return next
                next.cause?.let(pending::addLast)
                pending.addAll(next.suppressed)
            }
            return null
        }

        /** 1 when the tenant holds hoglake's schema (the bootstrap landed), else 0. */
        internal const val META_TABLE_EXISTS_SQL =
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'meta'"
    }
}
