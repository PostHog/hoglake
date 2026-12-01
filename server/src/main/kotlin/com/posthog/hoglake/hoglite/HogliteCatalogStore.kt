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
import com.posthog.hoglake.model.FileStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionFieldValues
import com.posthog.hoglake.model.PartitionSpec
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.ScanFile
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
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.NameResolution
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.columnsByFieldId
import com.posthog.hoglake.service.requireOperationMetadata
import com.posthog.hoglake.store.CatalogStore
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
 * data paths) belong to the component that owns the catalogs.
 *
 * It implements [CatalogStore], the seam used by the request-scoped backend selector.
 */
class HogliteCatalogStore(
    internal val client: HogliteClient,
    /** Catalog name -> tenant id. See [HogliteTenantResolver]. */
    private val tenants: HogliteTenantResolver,
    /** CommitService's blind-partitioned-append enforcement flag, for the commit port. */
    internal val refuseBlindPartitionedAppends: Boolean = false,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this store and its ports stage the
     * refusal of a name that collides with a live sibling after ASCII case
     * folding. The same class the PostgreSQL services take.
     */
    internal val collidingNames: com.posthog.hoglake.service.CollidingNames =
        com.posthog.hoglake.service.CollidingNames.ACCEPT,
    internal val ledgerRetentionSeconds: Long = com.posthog.hoglake.service.CleanupService.LEDGER_RETENTION_SECONDS,
    internal val smallFileThresholdBytes: Long = 512L * 1024 * 1024,
    internal val minInputFiles: Int = com.posthog.hoglake.compaction.CompactionGrouping.DEFAULT_MIN_INPUT_FILES,
    internal val maxInputFiles: Int = com.posthog.hoglake.compaction.CompactionGrouping.DEFAULT_MAX_INPUT_FILES,
    internal val partitionLookupAdmission: HoglitePartitionLookupAdmission = HoglitePartitionLookupAdmission(),
    private val operatorAuthority: Boolean = true,
    internal val expiryPurgePage: Int = com.posthog.hoglake.service.ExpiryService.PURGE_PAGE,
    internal val expiryPurgeBudgetMs: Long = com.posthog.hoglake.service.ExpiryService.PURGE_BUDGET_MS,
    /**
     * HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE, or null: every catalog's `data_path`, `{catalog}` its name.
     * [createCatalog] refuses any other, and [HogliteHydrator] reads footers only under it (#675).
     */
    internal val dataPathTemplate: String? = null,
) : CatalogStore {
    internal val json: ObjectMapper = jacksonObjectMapper()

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
     * [tenants]. The caller checks cross-catalog rules (unique names,
     * disjoint data paths) before it calls this function.
     *
     * A create on a tenant that already holds a catalog is AlreadyExists.
     * A fresh txid per CALL: a same-name create is a 409, so the guard,
     * not hoglite's dedup, answers a second create. The client's own
     * retries reuse the txid, so one call applies at most once.
     */
    override fun createCatalog(
        name: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): CatalogInfo =
        catalogOperation(name, creating = true) {
            validateCatalogName(name)
            CatalogService.validateDataPath(dataPath)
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
            val tenantId = boundTenant(name)
            backendCall(name) { client.createTenant(tenantId) }
            probeForeignKeys(name, tenantId)
            val boot = HogliteTx()
            // The schema is bootstrapped in ONE transaction, so the meta
            // table exists exactly when an earlier create committed.
            boot.expectZero("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'meta'") {
                HoglakeException.AlreadyExists("catalog '$name' already exists")
            }
            // The schema's FOREIGN KEYs and cascades hold only on a
            // connection with PRAGMA foreign_keys on, which hoglite sets for
            // every tenant connection and lets no client change. The guard
            // reads the flag on the very connection that lays the schema
            // down ([probeForeignKeys] read it on a reader a moment ago) and
            // refuses to bootstrap a tenant without it: a catalog whose
            // integrity rested on nothing would be a misconfigured backend,
            // not a catalog. 503, so a caller retries once the engine is
            // fixed; the tenant stays empty and a retry re-runs this
            // transaction (HogliteSchema, Referential integrity).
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
            return metaRow(name, results[created].firstRow()!!).toCatalogInfo()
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
            val row = metas[i]
            when {
                row == null -> {
                    log.warn { "catalog '$name' has no readable tenant; skipping" }
                    null
                }
                row[0] != name -> {
                    log.warn { "catalog '$name' resolved to a tenant whose meta names '${row[0]}'; skipping" }
                    null
                }
                else -> metaRow(name, row).toCatalogInfo()
            }
        }
    }

    /** Catalogs per `/v1/query-batch` request; a test hook, so a test can force several. */
    internal var listBatchSize: Int = LIST_BATCH_SIZE

    /**
     * The meta row of each (name, tenant) in [bound], in order: the row,
     * or null when that tenant does not exist (404) or has no meta row.
     * A 403 fails the call. Any other answer for an item is retried on its
     * own through [HogliteClient.query] (which owns re-routing and the
     * retry budget), and an item that still fails fails the call, as a
     * single [getCatalog] would. That covers a whale-class tenant: the
     * batch goes to the standard pool, which answers that item 421 with the
     * class, and the retry follows the hint to the whale pool. An item's
     * 401 carries no `Date`, so the first such item is re-read alone, and
     * its refusal fails the call with a `Date`. That is often a relaying
     * pod's, not the verifier's, so [HogliteClient.authorityRefusal] judges
     * each rule on the stricter of it and hoglake's clock. The other 401
     * items are retried only when that re-read succeeds, so a refused token
     * costs one read more, not one per item.
     */
    private fun readMetas(bound: List<Pair<String, String>>): List<List<Any?>?> {
        val out = arrayOfNulls<List<Any?>>(bound.size)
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
                    a.status == 200 -> out[i] = a.result!!.firstRow()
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
    ): List<Any?>? =
        try {
            client.query(tenant, sql, emptyList()).firstRow()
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
        fence.expectOne(NAME_GUARD_SQL, catalog) { missingCatalog(catalog) }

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
        ) { "$it removal(s) are not drained" }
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
        // THEN its durable state. hoglite routes
        // release AND delete to the owning pod (a 421/503 rides the
        // client's retry taxonomy) and answers release idempotently once
        // no live owner remains. The 409 catch is transitional: an old
        // engine (pre delete-routing) refuses a delete under a live
        // remote owner — release again and retry with a pause.
        //
        // The fence has applied, so a failure from here on is the fence's
        // unknown outcome, not a 503 that invites a replay (the replay
        // would meet the same hazard as the fence's own, above) nor a 4xx
        // or 500 that reads as the drop's own refusal. Only an authority
        // answer keeps its status. release answers 409 (not owned here)
        // as success, so a caught 409 is always the delete's.
        try {
            var fencingFailure: HogliteRejected? = null
            var deleted = false
            for (attempt in 0 until 3) {
                if (attempt > 0) Thread.sleep(200)
                try {
                    client.release(tenantId)
                    client.deleteTenant(tenantId)
                    deleted = true
                    break
                } catch (e: HogliteRejected) {
                    if (e.status == 409) fencingFailure = e else throw mapRejected(catalog, e)
                }
            }
            if (!deleted) {
                throw HoglakeException.BackendUnavailable(
                    "hoglite refused to delete tenant '$catalog' three times in a row (a live owner " +
                        "kept re-claiming it): ${fencingFailure?.body}",
                )
            }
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
        return DroppedCatalog(catalog, info.dataPath)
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
            val row = queryCatalog(catalog, STORAGE_USAGE_SQL).firstRow()!!
            return StorageUsage(
                trackedBytes = Math.addExact(row[0].asLong(), row[1].asLong()),
                pendingDeleteFiles = row[2].asLong(),
            )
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
                listOf(namespace, name),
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
    ): NamespaceInfo =
        catalogOperation(catalog) {
            Identifiers.validate("namespace", name)
            if (containment != null) {
                throw HoglakeException.Validation(
                    "creating a namespace with a containment mark needs the Postgres backend",
                )
            }
            meta(catalog) // 404 first, as on the Postgres path
            val tx = HogliteTx()
            // The exact duplicate is refused whatever the flag says; another
            // spelling of a live namespace is the staged refusal.
            tx.expectZero(
                "SELECT COUNT(*) FROM namespaces WHERE name = ? AND dropped_snapshot IS NULL",
                name,
            ) { CollidingNames.namespaceExists(name) }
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
                "INSERT INTO namespaces(id, name, created_snapshot) " +
                    "VALUES ((SELECT next_namespace_id - 1 FROM meta WHERE id = 1), ?, ${HogliteSchema.HEAD_SQL})",
                name,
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
            return NamespaceInfo(namespaceId = row[3].asLong(), name = name)
        }

    override fun listNamespaces(
        catalog: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): List<NamespaceInfo> =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val rows =
                if (snapshot == null && atTimestamp == null) {
                    queryCatalog(
                        catalog,
                        "SELECT $NAMESPACE_COLUMNS FROM namespaces WHERE dropped_snapshot IS NULL ORDER BY name",
                    )
                } else {
                    val at = resolveRead(catalog, m, snapshot, atTimestamp)
                    // The containment columns are not versioned: a pinned
                    // read gets the current containment, as on Postgres.
                    queryCatalog(
                        catalog,
                        "SELECT $NAMESPACE_COLUMNS FROM namespaces WHERE created_snapshot <= ? " +
                            "AND (dropped_snapshot IS NULL OR dropped_snapshot > ?) ORDER BY name",
                        at,
                        at,
                    )
                }
            return rows.rows.map { namespaceInfo(it) }
        }

    override fun getNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo =
        catalogOperation(catalog) {
            return liveNamespace(catalog, namespace)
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
    ): CommitResult =
        catalogOperation(catalog) {
            requireOperationMetadata(author, message)
            val ns = liveNamespace(catalog, namespace)
            if (expectedNamespaceId != null && ns.namespaceId != expectedNamespaceId) {
                throw HoglakeException.CommitConflict(
                    "namespace '${ns.name}' no longer has the expected identity",
                )
            }
            val containedRefusal = {
                HoglakeException.Forbidden("namespace '${ns.name}' is contained; only an operator may drop it")
            }
            if (ns.containment != null && !mayDropContained) throw containedRefusal()
            val tx = HogliteTx()
            if (!mayDropContained) {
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
                                "(SELECT COALESCE(MAX(rowid), 0) FROM dvs), " +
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
            val meta = metaRow(catalog, pre[0].firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'"))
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
                        fromDvRowid = watermark[1].asLong(),
                        fromRemovalId = watermark[2].asLong(),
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
                metaRow(catalog, metaResult.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'"))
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
     * SQLite off the path indexes: the id range is the narrow one. DVs
     * have no index on delete_file_id, so their arm uses rowid. A
     * rowid only grows while nothing deletes the DV with the largest
     * rowid, and no hoglite code deletes DV rows. Claims are not
     * re-read, as on Postgres: a claim cannot register a file into the
     * prefix, because the commit check refuses it.
     */
    private fun prefixRaceArms(
        dataPath: String,
        namespace: String,
        fromFileId: Long,
        fromDvRowid: Long,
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
            "dvs WHERE rowid > ? AND $escaped" to listOf(fromDvRowid, root, pastPrefix(root)),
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
    ): TableInfo =
        catalogOperation(catalog) {
            Identifiers.validate("table", name)
            if (columns.isEmpty()) {
                throw HoglakeException.Validation("table '$name' must have at least one column")
            }
            // The column-tree rules (nesting depth, synthetic child names,
            // decimal params, duplicates) are hoglake's own object — same
            // refusals, same messages, as the Postgres path.
            ColumnTrees.validate(columns)
            val ns = liveNamespace(catalog, namespace)
            // Again with the site, once the namespace is resolved: sibling
            // columns that differ only by case, and `_hog` in another case,
            // are staged against the namespace while the table has no id.
            ColumnTrees.validate(columns, colliding = collidingNames.at(catalog, ns.namespaceId))
            val assigned = assignFieldIds(columns, firstFieldId = 1)
            val tableUuid = UUID.randomUUID()
            val maxFieldId = assigned.flatMap { it.selfAndDescendants() }.maxOf { it.fieldId }

            val tx = HogliteTx()
            tx.expectOne(
                "SELECT COUNT(*) FROM namespaces WHERE id = ? AND dropped_snapshot IS NULL",
                ns.namespaceId,
            ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            tx.expectZero(
                "SELECT COUNT(*) FROM tables WHERE namespace = ? AND name = ? AND dropped_snapshot IS NULL",
                ns.name,
                name,
            ) { CollidingNames.tableExists(name, ns.name) }
            val staged = stageTableName(catalog, tx, ns.namespaceId, ns.name, name, selfId = null)
            tx.allocateDdlSnapshot()
            tx.insertSnapshotRow(author, message)
            tx.affectOne(
                "UPDATE meta SET next_table_id = next_table_id + 1 WHERE id = 1",
            ) { HoglakeException.NotFound("catalog '$catalog'") }
            tx.add(
                "INSERT INTO tables(id, namespace_id, namespace, name, table_uuid, next_field_id, created_snapshot) " +
                    "VALUES ((SELECT next_table_id - 1 FROM meta WHERE id = 1), " +
                    "?, ?, ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                ns.namespaceId,
                ns.name,
                name,
                tableUuid.toString(),
                maxFieldId + 1,
            )
            insertColumnRows(tx, "(SELECT next_table_id - 1 FROM meta WHERE id = 1)", assigned)
            tx.add(
                "INSERT INTO table_versions(table_id, namespace_id, namespace, name, begin_snapshot) " +
                    "VALUES ((SELECT next_table_id - 1 FROM meta WHERE id = 1), ?, ?, ?, ${HogliteSchema.HEAD_SQL})",
                ns.namespaceId,
                ns.name,
                name,
            )
            tx.add(
                "INSERT INTO table_totals(table_id) VALUES ((SELECT next_table_id - 1 FROM meta WHERE id = 1))",
            )
            tx.add(
                "INSERT INTO changes(snapshot_id, kind, object_id) " +
                    "VALUES (${HogliteSchema.HEAD_SQL}, 'table_created', " +
                    "(SELECT next_table_id - 1 FROM meta WHERE id = 1))",
            )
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
                readSnapshotId = snapshotId,
                recordCount = 0,
                fileCount = 0,
                fileSizeBytes = 0,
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
    ): TableInfo =
        catalogOperation(catalog) {
            if (snapshot == null && atTimestamp == null) return headTable(catalog, namespace, table, totals)
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                // A pinned read resolves the namespace incarnation at its snapshot, as listTables does.
                val ns = namespaceAt(catalog, namespace, at)
                val t = tableAt(catalog, ns.namespaceId, namespace, table, at, ns.name)
                // table_totals is exact at head only, so a pinned read
                // aggregates the files visible at `at`.
                val counts =
                    if (totals) {
                        val row =
                            queryCatalog(
                                catalog,
                                "SELECT COALESCE(SUM(record_count),0), COUNT(*), COALESCE(SUM(file_size_bytes),0) " +
                                    "FROM files WHERE table_id = ? AND begin_snapshot <= ? " +
                                    "AND (end_snapshot IS NULL OR end_snapshot > ?)",
                                t.tableId,
                                at,
                                at,
                            ).firstRow()!!
                        listOf(row[0].asLong(), row[1].asLong(), row[2].asLong())
                    } else {
                        null
                    }
                return tableInfo(catalog, t, at, counts)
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
        val m = metaRow(catalog, metaResult.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'"))
        val ns =
            resolveNamespace(namespace, nsResult.rows)
                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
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
    ): TableInfo {
        val (metaResult, nsResult, tableResult) =
            readCatalog(
                catalog,
                listOf(
                    HogliteStatement(metaSql),
                    HogliteStatement(HogliteNames.LIVE_NAMESPACE_CANDIDATES, HogliteNames.nameArgs(namespace)),
                    // Column 9 is the head the statement saw; the totals follow it.
                    HogliteStatement(headTableSql(totals), HogliteNames.tableArgs(namespace, table)),
                ),
            )
        val m = metaRow(catalog, metaResult.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'"))
        val at = resolveRead(catalog, m, null, null)
        val ns =
            resolveNamespace(namespace, nsResult.rows)
                ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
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
            tableInfo(catalog, tableRowOf(row.subList(0, 9)), at, counts)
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
    ): TableInfo {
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
    ): List<TableSummaryInfo> =
        catalogOperation(catalog) {
            if (snapshot == null && atTimestamp == null) return headListing(catalog, namespace)
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                // A pinned listing resolves the namespace incarnation at its snapshot.
                val ns = namespaceAt(catalog, namespace, at)
                // Totals are the files visible at `at`, as Postgres's listing
                // rolls them up at its snapshot: a PINNED listing aggregates the
                // manifest at `at` per table, never the head counters
                // (table_totals is exact at head only, see headListing).
                val visible =
                    "FROM files f WHERE f.table_id = t.id AND f.begin_snapshot <= ? " +
                        "AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)"
                val totalsSql =
                    "(SELECT COALESCE(SUM(f.record_count),0) $visible), (SELECT COUNT(*) $visible), " +
                        "(SELECT COALESCE(SUM(f.file_size_bytes),0) $visible)"
                // snapshotCount/earliestSnapshotId count RETAINED change rows, so
                // the window opens at the expiry floor — read from meta so the
                // day expiry lands the read is already right.
                // Object ids overlap across tables, namespaces, and views.
                val tableKinds = ChangeKind.TABLE_SCOPED.map { it.wire }.toTypedArray()
                val kindParams = tableKinds.joinToString(",") { "?" }
                // Column 9 (the head) and the table_totals join are unused here.
                // They keep the pinned statement as it was before the head
                // listing moved to its own transaction (#537).
                val rows =
                    queryCatalog(
                        catalog,
                        """SELECT t.id, t.table_uuid, v.name, v.comment, $totalsSql,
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
                            ORDER BY v.name""",
                        at,
                        at,
                        at,
                        at,
                        at,
                        at,
                        *tableKinds,
                        m.earliestSnapshotId,
                        at,
                        *tableKinds,
                        m.earliestSnapshotId,
                        at,
                        at,
                        at,
                        ns.namespaceId,
                        at,
                        at,
                    )
                return rows.rows.map { tableSummaryOf(it) }
            }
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
     */
    private fun headListing(
        catalog: String,
        namespace: String,
    ): List<TableSummaryInfo> {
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
                            ORDER BY v.name""",
                        tableKinds + tableKinds + HogliteNames.nameArgs(namespace),
                    ),
                ),
            )
        val m = metaRow(catalog, metaResult.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'"))
        // The listing read the FIRST fold-equal namespace, which is the
        // resolved one whenever resolution succeeds; an ambiguous name
        // throws here, before the listing is used.
        resolveNamespace(namespace, nsResult.rows)
            ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
        // One transaction is one engine snapshot, so a statement head that
        // differs from the meta row is an engine defect, never a race.
        check(listing.rows.all { it[9].asLong() == m.head }) {
            "head listing saw a head other than meta head ${m.head} in one transaction"
        }
        return listing.rows.map { tableSummaryOf(it) }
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

    override fun dropTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID?,
        author: String?,
        message: String?,
    ): CommitResult =
        catalogOperation(catalog) {
            requireOperationMetadata(author, message)
            val t = liveTable(catalog, namespace, table)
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
            // table and RetirementService ends + queues them in paced batches
            // once the drop sinks under the expiry floor (hoglake #193:
            // ending 3M file rows under the commit lock was an outage).
            val tx = HogliteTx()
            tx.expectOne(
                "SELECT COUNT(*) FROM tables WHERE id = ? AND dropped_snapshot IS NULL",
                t.tableId,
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
        }

    override fun truncateTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID,
        author: String?,
        message: String?,
    ): CommitResult =
        catalogOperation(catalog) {
            requireOperationMetadata(author, message)
            val t = liveTable(catalog, namespace, table)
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
    ): List<DataFile> =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns = namespaceForRead(catalog, namespace, at, headRead = snapshot == null && atTimestamp == null)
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
                    val count = minOf(remaining, pageSize)
                    val initialOffset = if (last == null && limit != null) offset else 0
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
                    page.addAll(rows.map { toFileRow(it) })
                    remaining -= rows.size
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
    ): PartitionValues =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns = namespaceForRead(catalog, namespace, at, headRead = snapshot == null && atTimestamp == null)
                val t =
                    tableForRead(
                        catalog,
                        ns,
                        namespace,
                        table,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                    )
                val spec = specAt(catalog, t.tableId, at) ?: return PartitionValues(-1, emptyList())
                val fields =
                    spec.fields.mapIndexed { keyIndex, field ->
                        val cap = PartitionValues.PARTITION_VALUES_CAP
                        // One past the cap, so "there are more" is
                        // distinguishable from "exactly cap values".
                        val rows =
                            queryCatalog(
                                catalog,
                                "SELECT pv.value, COUNT(*) AS n FROM files f, json_each(f.partition_values_json) pv " +
                                    "WHERE f.table_id = ? AND f.begin_snapshot <= ? " +
                                    "AND (f.end_snapshot IS NULL OR f.end_snapshot > ?) " +
                                    "AND pv.key = ? GROUP BY pv.value ORDER BY n DESC, pv.value LIMIT ?",
                                t.tableId,
                                at,
                                at,
                                keyIndex,
                                cap + 1,
                            )
                        PartitionFieldValues(
                            sourceFieldId = field.sourceFieldId,
                            transform = field.transform,
                            transformParam = field.transformParam,
                            values = rows.rows.take(cap).map { it[0] as? String },
                            truncated = rows.rows.size > cap,
                        )
                    }
                return PartitionValues(spec.specId, fields)
            }
        }

    override fun fileStats(
        catalog: String,
        namespace: String,
        table: String,
        fileId: Long,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): FileStats =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns = namespaceForRead(catalog, namespace, at, headRead = snapshot == null && atTimestamp == null)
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
            val ns = namespaceForRead(catalog, namespace, to, headRead = toSnapshot == null)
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
                            fileFormat = "puffin",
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
            return ChangesPlan(t.tableUuid, fromSnapshot, to, files, dvs)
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
    ): List<ScanFile> =
        catalogOperation(catalog) {
            val m = meta(catalog)
            val at = resolveRead(catalog, m, snapshot, atTimestamp)
            return retainedRead(catalog, at) {
                val ns = namespaceForRead(catalog, namespace, at, headRead = snapshot == null && atTimestamp == null)
                val t =
                    tableForRead(
                        catalog,
                        ns,
                        namespace,
                        table,
                        at,
                        headRead = snapshot == null && atTimestamp == null,
                    )
                // The DV join picks the newest epoch VISIBLE AT the pin: history-
                // preserving supersession means a pinned scan sees the vector
                // that was live then.
                // Only requested payload travels over the wire. Keyset pages share
                // one logical snapshot AND the operation's immutable tenant binding.
                // `stats_fields` narrows the stored stats IN the engine, so a
                // one-field request over a wide table costs one entry per file,
                // not the whole stats_json, against every budget below (#685).
                val fieldIds = columnStats?.fieldIds
                val wantedCte = if (fieldIds != null) "WITH wanted(id) AS (SELECT value FROM json_each(?)) " else ""
                val wantedArgs: Array<Any?> = fieldIds?.let { arrayOf(json.writeValueAsString(it)) } ?: emptyArray()
                val narrowFrom =
                    "FROM json_each(f.stats_json) s " +
                        "WHERE json_extract(s.value, '\$.fieldId') IN (SELECT id FROM wanted)"
                val narrowedAgg = "json_group_array(json(s.value))"
                val narrowed = if (fieldIds == null) "f.stats_json" else "(SELECT $narrowedAgg $narrowFrom)"
                // Narrowing walks the file's whole stats_json, so it runs ONCE
                // per row: the MATERIALIZED page keeps SQLite from copying it
                // into the length check, the CASE and the length column, and
                // its LIMITed keyset subquery from running it on rows past the
                // page. A page of 256 files of a 1,000-column table still costs
                // about 0.1 s of hoglited time, 10,000 columns about 1 s.
                // The page holds a narrowed payload only up to the per-row
                // share, and the length of a larger one in its place: never
                // 256 full payloads the CASE below then drops (128 of 2 MiB
                // took ~380 MiB of SQLite heap or temp files). SQLite computes
                // the three identical aggregate calls once.
                val pageNarrowed =
                    "(SELECT CASE WHEN length(CAST($narrowedAgg AS BLOB)) <= $SCAN_MAX_ROW_JSON_BYTES " +
                        "THEN $narrowedAgg ELSE length(CAST($narrowedAgg AS BLOB)) END $narrowFrom)"
                val statsColumn = if (fieldIds == null) "f.stats_json" else "p.ns"
                val statsBytes =
                    when {
                        columnStats == null -> "0"
                        fieldIds == null -> "length(CAST(f.stats_json AS BLOB))"
                        else -> "CASE WHEN typeof(p.ns) = 'integer' THEN p.ns ELSE length(CAST(p.ns AS BLOB)) END"
                    }
                val offsetBytes = if (splitOffsets) "length(CAST(f.split_offsets_json AS BLOB))" else "0"

                fun boundedJson(
                    column: String,
                    bytes: String,
                ): String =
                    if (bytes == "0") {
                        "NULL"
                    } else {
                        "CASE WHEN $bytes <= $SCAN_MAX_ROW_JSON_BYTES THEN $column ELSE NULL END"
                    }

                // A payload over the page's per-row share is not refused: it is
                // read outside the page, so a page stays inside the engine's
                // response cap and a file PostgreSQL serves (100k split offsets,
                // stats of a wide table) is served here too (#685). The page's
                // oversized payloads of one column share a query while their
                // summed length stays under SCAN_ALONE_BATCH_BYTES: one round
                // trip per batch, not per file.
                fun oversized(
                    column: String,
                    lengths: Map<Long, Long>,
                ): Map<Long, Any?> {
                    val payloads = HashMap<Long, Any?>()
                    val batch = mutableListOf<Long>()
                    var batchBytes = 0L

                    fun read() {
                        if (batch.isEmpty()) return
                        queryCatalog(
                            catalog,
                            "${wantedCte}SELECT f.id, $column FROM files f " +
                                "WHERE f.id IN (SELECT value FROM json_each(?))",
                            *wantedArgs,
                            json.writeValueAsString(batch),
                        ).rows.forEach { payloads[it[0].asLong()] = it[1] }
                        // A page's file is never missing here unless expiry purged
                        // it, which retainedRead reports as Expired; never read
                        // a missing payload as null.
                        check(payloads.keys.containsAll(batch)) {
                            "scan plan read-alone payloads missing for files ${batch - payloads.keys}"
                        }
                        batch.clear()
                        batchBytes = 0L
                    }
                    for ((fileId, length) in lengths) {
                        if (batchBytes + length > SCAN_ALONE_BATCH_BYTES) read()
                        batch += fileId
                        batchBytes += length
                    }
                    read()
                    return payloads
                }
                val projection =
                    HogliteSql.FILE_COLUMNS
                        .replace("f.stats_json", boundedJson(statsColumn, statsBytes))
                        .replace("f.split_offsets_json", boundedJson("f.split_offsets_json", offsetBytes))
                var afterRow = -1L
                var afterId = -1L
                val budget = HogliteScanBudget()
                var files: List<Pair<ScanFile, FileRow>>
                val collected = mutableListOf<Pair<ScanFile, FileRow>>()
                while (true) {
                    val rows =
                        queryCatalog(
                            catalog,
                            """${if (fieldIds != null) "$wantedCte," else "WITH"} page AS MATERIALIZED (
                               SELECT f.id AS id, ${if (fieldIds != null) pageNarrowed else "NULL"} AS ns
                                 FROM (SELECT f.id FROM files f
                                        WHERE f.table_id = ? AND f.begin_snapshot <= ?
                                          AND (f.end_snapshot IS NULL OR f.end_snapshot > ?)
                                          AND (f.row_id_start, f.id) > (?, ?)
                                        ORDER BY f.row_id_start, f.id LIMIT ?) k
                                 JOIN files f ON f.id = k.id)
                       SELECT $projection,
                              d.delete_file_id, d.path, d.delete_count, d.file_size_bytes, d.begin_snapshot,
                              $statsBytes, $offsetBytes
                         FROM page p
                         JOIN files f ON f.id = p.id
                         LEFT JOIN dvs d ON d.data_file_id = f.id
                           AND d.begin_snapshot <= ? AND (d.end_snapshot IS NULL OR d.end_snapshot > ?)
                           AND d.epoch = (SELECT MAX(d2.epoch) FROM dvs d2
                                           WHERE d2.data_file_id = f.id AND d2.begin_snapshot <= ?
                                             AND (d2.end_snapshot IS NULL OR d2.end_snapshot > ?))
                        ORDER BY f.row_id_start, f.id""",
                            *wantedArgs,
                            t.tableId,
                            at,
                            at,
                            afterRow,
                            afterId,
                            SCAN_PAGE_SIZE,
                            at,
                            at,
                            at,
                            at,
                        )
                    val statsAlone = LinkedHashMap<Long, Long>()
                    val offsetsAlone = LinkedHashMap<Long, Long>()
                    for (row in rows.rows) {
                        val statsLength = row[20].asLongOrNull() ?: 0L
                        val offsetsLength = row[21].asLongOrNull() ?: 0L
                        if (statsLength > SCAN_MAX_ROW_JSON_BYTES) statsAlone[row[0].asLong()] = statsLength
                        if (offsetsLength > SCAN_MAX_ROW_JSON_BYTES) offsetsAlone[row[0].asLong()] = offsetsLength
                        // Conservative UTF-8 + JSON envelope budget, independent of
                        // HTTP timeouts. Refuse, never return a truncated scan. It
                        // runs before a payload is read alone, so an unaffordable
                        // one is never fetched.
                        budget.add(
                            512L + json.writeValueAsBytes(row).size +
                                (statsAlone[row[0].asLong()] ?: 0L) + (offsetsAlone[row[0].asLong()] ?: 0L),
                            statsLength + offsetsLength,
                        )
                    }
                    val stats = oversized(narrowed, statsAlone)
                    val offsets = oversized("f.split_offsets_json", offsetsAlone)
                    // The budget charged the lengths the page measured. A payload
                    // rewritten in place since (a concurrent INT -> LONG promotion
                    // widens stats_json) comes back longer: charge the difference
                    // before the page is accepted, or the caps stop being caps.
                    for ((charged, fetched) in listOf(statsAlone to stats, offsetsAlone to offsets)) {
                        for ((fileId, length) in charged) {
                            val payload = fetched[fileId] as? String ?: continue
                            val grown = payload.toByteArray(Charsets.UTF_8).size - length
                            if (grown > 0) budget.grow(grown, grown)
                        }
                    }
                    val page =
                        rows.rows.map { row ->
                            val fileId = row[0].asLong()
                            if (fileId !in statsAlone && fileId !in offsetsAlone) return@map row
                            row.toMutableList().apply {
                                if (fileId in statsAlone) this[12] = stats[fileId]
                                if (fileId in offsetsAlone) this[13] = offsets[fileId]
                            }
                        }
                    collected.addAll(
                        page.map { r ->
                            val fr = toFileRow(r)
                            val dv =
                                if (r[15] == null) {
                                    null
                                } else {
                                    DeleteFile(
                                        deleteFileId = r[15].asLong(),
                                        dataFileId = fr.file.dataFileId,
                                        path = r[16].asString(),
                                        fileFormat = "puffin",
                                        deleteCount = r[17].asLong(),
                                        fileSizeBytes = r[18].asLong(),
                                        beginSnapshot = r[19].asLong(),
                                    )
                                }
                            ScanFile(fr.file, dv) to fr
                        },
                    )
                    if (rows.rows.size < SCAN_PAGE_SIZE) break
                    val last = rows.rows.last()
                    afterRow = last[7].asLong()
                    afterId = last[0].asLong()
                }
                files = collected
                val providedFiles =
                    if (columnStats == null) {
                        0L
                    } else {
                        files.count { it.first.dataFile.statsState == StatsState.PROVIDED }.toLong()
                    }
                if (columnStats != null && providedFiles > 0) {
                    val columns = columnsAt(catalog, t.tableId, at)
                    // Match PostgreSQL's column-tree contract, including childless
                    // VARIANTs in the conservative cap. This does not generate rows
                    // for columns with no stored statistics.
                    val leaves = columns.flatMap { it.selfAndDescendants() }.filter { it.children.isEmpty() }
                    val leafIds = leaves.map { it.fieldId }.toSet()
                    com.posthog.hoglake.service.enforceScanColumnStatsEntryCap(providedFiles, leafIds, columnStats)
                    val wanted = columnStats.fieldIds?.intersect(leafIds) ?: leafIds
                    val byId = columnsByFieldId(columns)
                    files =
                        files.map { (sf, fr) ->
                            // Eligibility is the state captured with the selected file,
                            // never a later hydration result. Payloads across queries
                            // are not a new frozen statistics snapshot.
                            if (sf.dataFile.statsState != StatsState.PROVIDED) {
                                sf to fr
                            } else {
                                val stats = resolveStoredStats(fr.statsJson, byId, wanted)
                                sf.copy(dataFile = sf.dataFile.copy(columnStats = stats)) to fr
                            }
                        }
                }
                if (splitOffsets) {
                    files =
                        files.map { (sf, fr) ->
                            val offsets = fr.splitOffsetsJson?.let { json.readValue<List<Long>>(it) }
                            sf.copy(dataFile = sf.dataFile.copy(splitOffsets = offsets)) to fr
                        }
                }
                return files.map { it.first }
            }
        }

    // ==================== consumer offsets =================================

    override fun listConsumers(catalog: String): List<ConsumerTableOffset> =
        catalogOperation(catalog) {
            meta(catalog)
            return queryCatalog(
                catalog,
                """SELECT o.consumer_id, o.table_uuid, o.committed_snapshot, o.updated_at,
                      t.namespace, t.name, CASE WHEN t.dropped_snapshot IS NULL THEN 0 ELSE 1 END
                 FROM offsets o LEFT JOIN tables t ON t.table_uuid = o.table_uuid
                ORDER BY o.consumer_id, t.namespace NULLS LAST, t.name NULLS LAST, o.table_uuid""",
            ).rows.map { r ->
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
        }

    override fun listOffsets(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset> =
        catalogOperation(catalog) {
            meta(catalog)
            return queryCatalog(
                catalog,
                "SELECT consumer_id, table_uuid, committed_snapshot, updated_at FROM offsets " +
                    "WHERE consumer_id = ? ORDER BY table_uuid",
                consumerId,
            ).rows.map { r ->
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
    ): CommitResult =
        catalogOperation(catalog) {
            HogliteCommit.commit(this, catalog, request)
        }

    override fun receipt(
        catalog: String,
        operation: UUID,
    ): CommitResult =
        catalogOperation(catalog) {
            HogliteCommit.receipt(this, catalog, operation)
        }

    // ==================== shared internals =================================

    /** Recheck retention after all dependent reads, including reads that fail after expiry removes their rows. */
    private inline fun <T> retainedRead(
        catalog: String,
        at: Long,
        body: () -> T,
    ): T =
        try {
            body()
        } finally {
            val floor =
                queryCatalog(catalog, "SELECT earliest_snapshot_id FROM meta WHERE id = 1").firstRow()
                    ?: throw HoglakeException.NotFound("catalog '$catalog' not found")
            if (at < floor[0].asLong()) {
                throw HoglakeException.Expired("snapshot $at expired while reading metadata")
            }
        }

    /** The one meta row of a catalog tenant. */
    internal class MetaRow(
        val name: String,
        val dataPath: String,
        val head: Long,
        val schemaVersion: Long,
        val earliestSnapshotId: Long,
        val earliestSnapshotTime: Instant?,
        val retentionSeconds: Long?,
        val consumerFloor: Boolean,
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

    internal fun meta(catalog: String): MetaRow {
        val row =
            queryCatalog(catalog, metaSql).firstRow()
                ?: throw HoglakeException.NotFound("catalog '$catalog'")
        return metaRow(catalog, row)
    }

    private sealed interface DropMetadata {
        data class Present(val meta: MetaRow) : DropMetadata

        data object Absent : DropMetadata
    }

    /** Only this drop-private probe permits proven absence without poisoning an operation. */
    private fun dropMetadata(
        catalog: String,
        tenant: String,
    ): DropMetadata {
        val row =
            try {
                client.query(tenant, metaSql, emptyList()).firstRow()
            } catch (r: HogliteRejected) {
                if (tenantAbsent(r)) return DropMetadata.Absent
                throw mapRejected(catalog, r)
            } ?: throw HoglakeException.BackendUnavailable("catalog '$catalog' has no metadata row")
        return DropMetadata.Present(metaRow(catalog, row))
    }

    /**
     * A [metaSql] row as the meta row of [catalog]. The row's name must
     * be [catalog]: [tenants] is the caller's mapping, and a mapping
     * error (a token whose `cat` names one catalog and whose `rtg.t` is
     * another catalog's tenant) must not serve, write or drop the other
     * catalog under the requested name (#670). The mismatch is NotFound
     * for the REQUESTED catalog, which names nothing about the tenant's
     * actual catalog to the caller; the warning carries both for the
     * operator. Every path that reads the meta row parses it here, and
     * the drop fence ([runTx]) guards the same equality for every
     * mutating transaction, so a write with no meta read is refused too.
     */
    internal fun metaRow(
        catalog: String,
        row: List<Any?>,
    ): MetaRow {
        val name = row[0].asString()
        if (name != catalog) {
            log.warn { "catalog '$catalog' resolved to a tenant whose meta names '$name'; refusing" }
            throw missingCatalog(catalog)
        }
        return MetaRow(
            name = name,
            dataPath = row[1].asString(),
            head = row[2].asLong(),
            schemaVersion = row[3].asLong(),
            earliestSnapshotId = row[4].asLong(),
            earliestSnapshotTime = (row[5] as? String)?.let { HogliteSchema.parse(it) },
            retentionSeconds = row[6].asLongOrNull(),
            consumerFloor = row[7].asLong() != 0L,
        )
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
        metaRow(catalog, metaResult.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'"))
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
    private fun namespaceForRead(
        catalog: String,
        namespace: String,
        at: Long,
        headRead: Boolean,
    ): NamespaceInfo = if (headRead) liveNamespace(catalog, namespace) else namespaceAt(catalog, namespace, at)

    /** A namespace row read with [NAMESPACE_COLUMNS]. */
    private fun namespaceInfo(row: List<Any?>): NamespaceInfo =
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

    /** The column forest visible at [at], parents before children. */
    internal fun columnsAt(
        catalog: String,
        tableId: Long,
        at: Long,
    ): List<Column> {
        val rows =
            queryCatalog(
                catalog,
                "SELECT field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment " +
                    "FROM columns WHERE table_id = ? AND begin_snapshot <= ? " +
                    "AND (end_snapshot IS NULL OR end_snapshot > ?)",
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
                    typeParams = (r[5] as? String)?.let { json.readValue<Map<String, Any?>>(it) },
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
     * Record each outcome after the run. Ledger failures never replace the task outcome.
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
            try {
                val result = body()
                recordRun(
                    catalog,
                    task,
                    trigger,
                    startedAt,
                    java.time.Instant.now(),
                    com.posthog.hoglake.model.MaintenanceRunStatus.OK,
                    null,
                    result,
                )
                return result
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
                )
                throw e
            }
        }

    private val ledgerJson = com.posthog.hoglake.wireObjectMapper()

    private fun recordRun(
        catalog: String,
        task: com.posthog.hoglake.model.MaintenanceTask,
        trigger: com.posthog.hoglake.model.MaintenanceTrigger,
        startedAt: java.time.Instant,
        finishedAt: java.time.Instant,
        status: com.posthog.hoglake.model.MaintenanceRunStatus,
        error: String?,
        result: Any?,
    ) {
        val binding = operationBindings.get()?.get(catalog)
        val taskMissing = binding?.missing
        try {
            runCatching {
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
            }.onFailure { e ->
                io.github.oshai.kotlinlogging.KotlinLogging.logger {}
                    .warn(e) { "maintenance ledger: failed to record $task run for catalog '$catalog'" }
            }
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
    internal val expiry: HogliteExpiry by lazy { HogliteExpiry(this, expiryPurgePage, expiryPurgeBudgetMs) }
    internal val retirement: HogliteRetirement by lazy { HogliteRetirement(this) }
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
                        log.warn { "catalog '$catalog' resolved to a tenant holding another catalog; refused" }
                        throw missingCatalog(catalog)
                    }
                    1 -> throw missingCatalog(catalog, "catalog '$catalog' (it is being dropped)")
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
                when (val mapped = mapRejected(catalog, r)) {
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

    /**
     * The typed exception a deterministic hoglite refusal means. A
     * [HoglakeException] (a client-visible status) for everything the
     * caller could have caused or can act on; a [HogliteIntegrityViolation]
     * (500, logged with its stack) for a FOREIGN KEY refusal, which the
     * schema's constraints turn from silent corruption into a refused
     * transaction and which only a store bug can produce — every statement
     * the store sends resolves its parents under guards first.
     */
    internal fun mapRejected(
        catalog: String,
        r: HogliteRejected,
    ): RuntimeException {
        val body = runCatching { json.readTree(r.body) }.getOrNull()
        val code = body?.get("code")?.asText()
        val detail = body?.get("error")?.asText() ?: r.body
        return when {
            // Only before a tx of the request applied: the client makes a later 401 CommitOutcomeUnknown.
            r.status == 401 -> client.authorityRefusal(r.backendClockSeconds)
            r.status == 403 -> HoglakeException.Forbidden("backend refused request authority")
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

        /** [storageUsage]'s read: no live-row predicate on files or DVs. */
        internal const val STORAGE_USAGE_SQL =
            "SELECT (SELECT COALESCE(SUM(file_size_bytes),0) FROM files), " +
                "(SELECT COALESCE(SUM(file_size_bytes),0) FROM dvs), " +
                "(SELECT COUNT(*) FROM removals WHERE drained_at IS NULL)"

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

        internal fun freshTxid(prefix: String): String = "$prefix:${UUID.randomUUID()}"
    }
}
