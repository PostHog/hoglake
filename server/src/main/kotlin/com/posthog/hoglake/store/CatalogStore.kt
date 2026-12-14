package com.posthog.hoglake.store

import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ChangesPlan
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.ConsumerTableOffset
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DroppedCatalog
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.FileStats
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.Snapshot
import com.posthog.hoglake.model.SnapshotResolution
import com.posthog.hoglake.model.StorageUsage
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import java.time.Instant
import java.util.UUID

/**
 * Transactional namespace authorization fence checked inside a mutating
 * transaction so a concurrent drop+recreate or containment mark change
 * between pre-flight authorization and commit cannot slip past authorization.
 */
data class NamespaceFence(
    val expectedNamespaceId: Long,
    val expectedContainment: NamespaceContainment?,
) {
    fun check(ns: NamespaceInfo) {
        if (ns.containment != expectedContainment) {
            throw com.posthog.hoglake.model.HoglakeException.Forbidden("access denied")
        }
        if (ns.namespaceId != expectedNamespaceId) {
            throw com.posthog.hoglake.model.HoglakeException.CommitConflict(
                "namespace '${ns.name}' no longer has the expected identity",
            )
        }
    }

    fun checkRead(
        ns: NamespaceInfo,
        missing: () -> com.posthog.hoglake.model.HoglakeException,
    ) {
        if (ns.namespaceId != expectedNamespaceId || ns.containment != expectedContainment) {
            throw missing()
        }
    }
}

/**
 * Optional backend-side containment predicate for [CatalogStore.listNamespacesPage].
 * Matches namespaces whose containment is either absent (when [includeUncontained] is true)
 * or has `contained_org IS NULL`, `contained_value > 0`, and either `contained_field` in
 * [allowedAllValueFields] or `(contained_field, contained_value)` in [allowedFieldValues].
 */
data class NamespaceContainmentFilter(
    val includeUncontained: Boolean,
    val allowedAllValueFields: Set<String> = emptySet(),
    val allowedFieldValues: Map<String, Set<Long>> = emptyMap(),
) {
    fun matches(containment: NamespaceContainment?): Boolean {
        if (containment == null) return includeUncontained
        if (containment.org != null || containment.value <= 0L) return false
        if (containment.field in allowedAllValueFields) return true
        return allowedFieldValues[containment.field]?.contains(containment.value) == true
    }

    fun isEmpty(): Boolean =
        !includeUncontained &&
            allowedAllValueFields.isEmpty() &&
            allowedFieldValues.values.all { it.isEmpty() }
}

/**
 * The catalog persistence seam. The core `/v1` catalog routes and the
 * scan route call these operations and nothing else.
 *
 * The seam is the service surface, not a SQL abstraction. Some backends
 * accept only one-shot transactions with declarative guards, so an
 * interactive "open a handle, run statements" seam cannot work for them.
 *
 * Implementations:
 *
 *  - [PostgresCatalogStore] delegates to CatalogService, CommitService and
 *    ScanService. The server uses only this implementation.
 *  - The hoglite adapter implements the same surface against the hoglite
 *    engine. Nothing constructs it in the server yet.
 *
 * The parameter defaults are the defaults of the PostgreSQL services. A
 * route that leaves out an argument thus gets the same value as before.
 *
 * The surface contains only operations that both implementations have.
 * Routes for backend-specific features (alters, uploads, table creations,
 * views, maintenance) keep their own services.
 */
interface CatalogStore {
    // ---- catalogs -------------------------------------------------------

    fun createCatalog(
        name: String,
        dataPath: String,
        author: String? = null,
        message: String? = null,
    ): CatalogInfo

    fun getCatalog(name: String): CatalogInfo

    /**
     * All catalogs when [visible] is null, else only the named catalogs that exist.
     * The hoglite adapter refuses a null [visible]. See TODO(wiring) there.
     */
    fun listCatalogs(visible: Set<String>? = null): List<CatalogInfo>

    fun dropCatalog(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog

    fun storageUsage(catalog: String): StorageUsage

    // ---- namespaces ------------------------------------------------------

    /**
     * A non-null [containment] creates the namespace already marked, in the one
     * transaction: it is never visible unmarked, and a refused mark creates
     * nothing. Operator-only: the route refuses other callers.
     */
    fun createNamespace(
        catalog: String,
        name: String,
        author: String? = null,
        message: String? = null,
        containment: NamespaceContainment? = null,
        maxLiveForContainment: Int? = null,
    ): NamespaceInfo

    fun listNamespaces(
        catalog: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
    ): List<NamespaceInfo>

    /** Keyset-paginated live namespaces ordered by name, plus whether more rows exist. */
    fun listNamespacesPage(
        catalog: String,
        after: String? = null,
        limit: Int = 100,
        containmentFilter: NamespaceContainmentFilter? = null,
    ): Pair<List<NamespaceInfo>, Boolean> {
        if (containmentFilter != null && containmentFilter.isEmpty()) return emptyList<NamespaceInfo>() to false
        val filtered =
            listNamespaces(catalog)
                .sortedBy { it.name }
                .let { list -> if (after != null) list.filter { it.name > after } else list }
                .let { list ->
                    if (containmentFilter != null) list.filter { containmentFilter.matches(it.containment) } else list
                }
        val hasMore = filtered.size > limit
        return filtered.take(limit) to hasMore
    }

    fun getNamespace(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence? = null,
    ): NamespaceInfo

    /** [mayDropContained] is false for a non-operator caller. A contained namespace is then refused. */
    fun dropNamespace(
        catalog: String,
        namespace: String,
        expectedNamespaceId: Long? = null,
        author: String? = null,
        message: String? = null,
        mayDropContained: Boolean = true,
        namespaceFence: NamespaceFence? = null,
    ): CommitResult

    /**
     * Mark [namespace] contained for `field = value`, or clear it with a
     * null [containment]. Operator-only: AuthPolicy refuses other callers.
     */
    fun setNamespaceContainment(
        catalog: String,
        namespace: String,
        containment: NamespaceContainment?,
        author: String? = null,
    ): NamespaceInfo

    /**
     * The live containment of [namespace], or null. Also null when the
     * catalog or the namespace does not exist: the namespace gate
     * (auth/NamespaceGate.kt) then answers 404 with its own error shape.
     * [namespace] resolves by fold, as a handler resolves it
     * (docs/identifier-case.md, "Authorization"), so a legacy pair asked
     * for in neither spelling throws [com.posthog.hoglake.model.HoglakeException.AmbiguousName];
     * what a scoped caller sees for that is the gate's to decide.
     */
    fun liveContainment(
        catalog: String,
        namespace: String,
    ): NamespaceContainment?

    /**
     * The live namespace [namespace] resolves to, with its STORED name (which
     * may differ from [namespace] in ASCII case) and its id, when it is
     * contained; null as [liveContainment] answers null. A scoped upload
     * claim reads the name: an object prefix is bytes, so a claim under
     * `data/team_5/` is not under the prefix of a namespace stored as
     * `Team_5` (auth/ScopedWrites.kt, `scopedClaimNamespace`). The grant
     * keeps the id, which a pinned read must resolve to ([namespaceIdAt]).
     */
    fun liveContainedNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo?

    /**
     * The id of the namespace a read pinned at [snapshot] or [atTimestamp]
     * (at most one; neither is head) resolves [namespace] to, as that read
     * resolves it (exact spelling first, then by fold), or null when it
     * resolves to none. Throws as the pinned read would for the pin itself
     * (expired, out of range) and for a legacy pair (AmbiguousName). One
     * namespace lookup: the scoped grant asks it before a pinned read, so the
     * read acts on the namespace it authorized at head and on no other
     * incarnation or fold-equal twin.
     */
    fun namespaceIdAt(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Long?

    /**
     * The live namespace contained for `field = value`, with its
     * containment, or null. An org-marked prefix names no namespace, so a
     * scoped upload claim under one is attributed to its namespace by this.
     * A backend without org marks has none to find.
     */
    fun liveContainedFor(
        catalog: String,
        field: String,
        value: Long,
    ): Pair<String, NamespaceContainment>? = null

    // ---- tables ----------------------------------------------------------

    fun createTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): TableInfo

    /**
     * Atomically create or replace a table — with optional comment and initial
     * CTAS files — inside a single backend transaction.
     */
    fun createOrReplaceTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        comment: String? = null,
        replace: Boolean = false,
        expectedTableUuid: UUID? = null,
        initialFiles: List<FileRegistration> = emptyList(),
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): TableInfo =
        createTable(
            catalog = catalog,
            namespace = namespace,
            name = name,
            columns = columns,
            author = author,
            message = message,
            namespaceFence = namespaceFence,
        )

    fun getTable(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        totals: Boolean = true,
        namespaceFence: NamespaceFence? = null,
        maxMetadataBytes: Int? = null,
    ): TableInfo

    fun listTables(
        catalog: String,
        namespace: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): List<TableSummaryInfo>

    /** Keyset-paginated live tables in [namespace] ordered by name, plus whether more rows exist. */
    fun listTablesPage(
        catalog: String,
        namespace: String,
        after: String? = null,
        limit: Int = 100,
        namespaceFence: NamespaceFence? = null,
    ): Pair<List<TableSummaryInfo>, Boolean> {
        val filtered =
            listTables(catalog, namespace)
                .sortedBy { it.name }
                .let { list -> if (after != null) list.filter { it.name > after } else list }
        val hasMore = filtered.size > limit
        return filtered.take(limit) to hasMore
    }

    fun dropTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID? = null,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): CommitResult

    fun truncateTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): CommitResult

    // ---- files and changefeed --------------------------------------------

    fun listFiles(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        sort: FileRepo.FileSortColumn? = null,
        desc: Boolean = false,
        limit: Int? = null,
        offset: Int = 0,
        partitionFilter: Map<Int, String> = emptyMap(),
        namespaceFence: NamespaceFence? = null,
    ): List<DataFile>

    fun partitionValues(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): PartitionValues

    fun fileStats(
        catalog: String,
        namespace: String,
        table: String,
        fileId: Long,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): FileStats

    fun changes(
        catalog: String,
        namespace: String,
        table: String,
        fromSnapshot: Long,
        toSnapshot: Long? = null,
        namespaceFence: NamespaceFence? = null,
    ): ChangesPlan

    // ---- snapshots -------------------------------------------------------

    fun resolveSnapshot(
        catalog: String,
        atTimestamp: Instant,
    ): SnapshotResolution

    /** One page of snapshots, and whether more pages exist. */
    fun listSnapshots(
        catalog: String,
        after: Long,
        limit: Int,
        before: Long? = null,
    ): Pair<List<Snapshot>, Boolean>

    // ---- commits ---------------------------------------------------------

    /**
     * [userAgent] is a parameter and not a [CommitRequest] field. The
     * receipt fingerprint covers the whole request, so a user agent in it
     * would make a replay from a different client fail.
     */
    fun commit(
        catalog: String,
        request: CommitRequest,
        userAgent: String? = null,
        allowedAppendTableUuids: Set<String>? = null,
        namespaceFence: NamespaceFence? = null,
        namespaceFences: Map<String, NamespaceFence> = emptyMap(),
    ): CommitResult

    fun receipt(
        catalog: String,
        operation: UUID,
    ): CommitResult

    // ---- read planning ---------------------------------------------------

    fun planScan(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        columnStats: ScanService.ColumnStatsRequest? = null,
        splitOffsets: Boolean = false,
        validateFiles: ((List<ScanFile>) -> Unit)? = null,
        pageable: Boolean = true,
        expectedTableUuid: UUID? = null,
        maxFiles: Int? = null,
        maxBytes: Long? = null,
        failOnOffPrefix: Boolean = false,
        namespaceFence: NamespaceFence? = null,
    ): List<ScanFile>

    /**
     * One page of [planScan]'s plan (GET .../scan/pages). The first page
     * ([ScanPaging.token] null) resolves the snapshot as [planScan] does;
     * a continuation reads at its token's snapshot, as an explicit pin, and
     * must repeat the request it was minted for. A snapshot that expired
     * since the first page is [com.posthog.hoglake.model.HoglakeException.Expired].
     */
    fun planScanPage(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        namespaceFence: NamespaceFence? = null,
    ): ScanPage

    // ---- consumer offsets ------------------------------------------------

    fun listConsumers(catalog: String): List<ConsumerTableOffset>

    fun listOffsets(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset>

    fun getOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
    ): ConsumerOffset

    fun commitOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
    ): ConsumerOffset
}
