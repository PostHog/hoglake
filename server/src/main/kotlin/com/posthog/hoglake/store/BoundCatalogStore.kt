package com.posthog.hoglake.store

import com.posthog.hoglake.auth.StoreGrant
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ChangesPlan
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.ConsumerTableOffset
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DroppedCatalog
import com.posthog.hoglake.model.FileStats
import com.posthog.hoglake.model.HoglakeException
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
 * A request's view of a catalog store: what [CatalogStoreSelector] hands a
 * handler in place of the store itself, under every auth mode that resolves
 * a caller. The first line of each method is its rule; the rules are
 * [StoreGrant]'s.
 */
internal class BoundCatalogStore(
    private val grant: StoreGrant,
    private val inner: CatalogStore,
) : CatalogStore {
    // ---- catalogs -------------------------------------------------------

    override fun createCatalog(
        name: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): CatalogInfo {
        grant.mutation(name)
        return try {
            inner.createCatalog(name, dataPath, author, message)
        } catch (e: HoglakeException.Validation) {
            throw grant.createRefusal(e)
        }
    }

    /** Open to a scoped caller: it is what its catalog listing shows, and where an upload claim's check reads. */
    override fun getCatalog(name: String): CatalogInfo {
        grant.open(name)
        return inner.getCatalog(name).also { grant.dataPath(it.dataPath) }
    }

    override fun listCatalogs(visible: Set<String>?): List<CatalogInfo> {
        grant.catalogs(visible)
        return inner.listCatalogs(visible)
    }

    override fun dropCatalog(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog {
        grant.mutation(catalog)
        return inner.dropCatalog(catalog, author, message)
    }

    override fun storageUsage(catalog: String): StorageUsage {
        grant.closed(catalog)
        return inner.storageUsage(catalog)
    }

    // ---- namespaces ------------------------------------------------------

    override fun createNamespace(
        catalog: String,
        name: String,
        author: String?,
        message: String?,
        containment: NamespaceContainment?,
        maxLiveForContainment: Int?,
    ): NamespaceInfo {
        grant.mutation(catalog)
        return inner.createNamespace(catalog, name, author, message, containment, maxLiveForContainment)
    }

    override fun listNamespaces(
        catalog: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): List<NamespaceInfo> {
        grant.open(catalog)
        return grant.readable(catalog, inner.listNamespaces(catalog, snapshot, atTimestamp)) { it.containment }
    }

    override fun listNamespacesPage(
        catalog: String,
        after: String?,
        limit: Int,
        containmentFilter: NamespaceContainmentFilter?,
    ): Pair<List<NamespaceInfo>, Boolean> {
        grant.open(catalog)
        val (page, more) = inner.listNamespacesPage(catalog, after, limit, containmentFilter)
        return grant.readable(catalog, page) { it.containment } to more
    }

    override fun getNamespace(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): NamespaceInfo {
        val (stored, grantFence) = grant.readWithFence(catalog, namespace)
        val fence = namespaceFence ?: grantFence
        return inner.getNamespace(catalog, stored, fence)
    }

    override fun dropNamespace(
        catalog: String,
        namespace: String,
        expectedNamespaceId: Long?,
        author: String?,
        message: String?,
        mayDropContained: Boolean,
        namespaceFence: NamespaceFence?,
    ): CommitResult {
        grant.mutation(catalog)
        return inner.dropNamespace(
            catalog,
            namespace,
            expectedNamespaceId,
            author,
            message,
            mayDropContained,
            namespaceFence,
        )
    }

    override fun setNamespaceContainment(
        catalog: String,
        namespace: String,
        containment: NamespaceContainment?,
        author: String?,
    ): NamespaceInfo {
        grant.mutation(catalog)
        return inner.setNamespaceContainment(catalog, namespace, containment, author)
    }

    /** What the checks read. The grant reads it from the store, once per request for a scoped caller. */
    override fun liveContainment(
        catalog: String,
        namespace: String,
    ): NamespaceContainment? = grant.containment(catalog, namespace)

    override fun liveContainedNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo? = grant.containedNamespace(catalog, namespace)

    override fun namespaceIdAt(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Long? {
        val stored = grant.readAt(catalog, namespace, snapshot, atTimestamp)
        return inner.namespaceIdAt(catalog, stored, snapshot, atTimestamp)
    }

    override fun liveContainedFor(
        catalog: String,
        field: String,
        value: Long,
    ): Pair<String, NamespaceContainment>? = grant.containedFor(catalog, field, value)

    // ---- tables ----------------------------------------------------------

    override fun createTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): TableInfo {
        val (stored, grantFence) = grant.writeWithFence(catalog, namespace)
        val fence = namespaceFence ?: grantFence
        return inner.createTable(catalog, stored, name, columns, author, message, fence)
    }

    override fun createOrReplaceTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        comment: String?,
        replace: Boolean,
        expectedTableUuid: UUID?,
        initialFiles: List<com.posthog.hoglake.model.FileRegistration>,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): TableInfo {
        val (stored, grantFence) = grant.writeWithFence(catalog, namespace)
        val fence = namespaceFence ?: grantFence
        return inner.createOrReplaceTable(
            catalog,
            stored,
            name,
            columns,
            comment,
            replace,
            expectedTableUuid,
            initialFiles,
            author,
            message,
            fence,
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
    ): TableInfo {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp)
        val fence = namespaceFence ?: grantFence
        return inner.getTable(catalog, stored, table, snapshot, atTimestamp, totals, fence, maxMetadataBytes)
    }

    override fun listTables(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): List<TableSummaryInfo> {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp)
        val fence = namespaceFence ?: grantFence
        return inner.listTables(catalog, stored, snapshot, atTimestamp, fence)
    }

    override fun listTablesPage(
        catalog: String,
        namespace: String,
        after: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
    ): Pair<List<TableSummaryInfo>, Boolean> {
        val (stored, grantFence) = grant.readWithFence(catalog, namespace)
        val fence = namespaceFence ?: grantFence
        return inner.listTablesPage(catalog, stored, after, limit, fence)
    }

    override fun dropTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID?,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): CommitResult {
        val (stored, grantFence) = grant.writeWithFence(catalog, namespace)
        val fence = namespaceFence ?: grantFence
        return inner.dropTable(catalog, stored, table, expectedTableUuid, author, message, fence)
    }

    override fun truncateTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID,
        author: String?,
        message: String?,
        namespaceFence: NamespaceFence?,
    ): CommitResult {
        val (stored, grantFence) = grant.writeWithFence(catalog, namespace)
        val fence = namespaceFence ?: grantFence
        return inner.truncateTable(catalog, stored, table, expectedTableUuid, author, message, fence)
    }

    // ---- files and changefeed --------------------------------------------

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
    ): List<DataFile> {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp)
        val fence = namespaceFence ?: grantFence
        return inner.listFiles(
            catalog, stored, table, snapshot, atTimestamp, sort, desc, limit, offset, partitionFilter, fence,
        )
    }

    override fun partitionValues(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): PartitionValues {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp)
        val fence = namespaceFence ?: grantFence
        return inner.partitionValues(catalog, stored, table, snapshot, atTimestamp, fence)
    }

    override fun fileStats(
        catalog: String,
        namespace: String,
        table: String,
        fileId: Long,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): FileStats {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp)
        val fence = namespaceFence ?: grantFence
        return inner.fileStats(catalog, stored, table, fileId, snapshot, atTimestamp, fence)
    }

    override fun changes(
        catalog: String,
        namespace: String,
        table: String,
        fromSnapshot: Long,
        toSnapshot: Long?,
        namespaceFence: NamespaceFence?,
    ): ChangesPlan {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, toSnapshot, null)
        val fence = namespaceFence ?: grantFence
        return inner.changes(catalog, stored, table, fromSnapshot, toSnapshot, fence)
    }

    // ---- snapshots -------------------------------------------------------

    override fun resolveSnapshot(
        catalog: String,
        atTimestamp: Instant,
    ): SnapshotResolution {
        grant.closed(catalog)
        return inner.resolveSnapshot(catalog, atTimestamp)
    }

    override fun listSnapshots(
        catalog: String,
        after: Long,
        limit: Int,
        before: Long?,
    ): Pair<List<Snapshot>, Boolean> {
        grant.closed(catalog)
        return inner.listSnapshots(catalog, after, limit, before)
    }

    // ---- commits ---------------------------------------------------------

    /** Every namespace the request names, before the store: a receipt replays a commit's stored result. */
    override fun commit(
        catalog: String,
        request: CommitRequest,
        userAgent: String?,
        allowedAppendTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
        namespaceFences: Map<String, NamespaceFence>,
    ): CommitResult {
        grant.mutation(catalog, scopedAllowed = true)
        val grantedFences = LinkedHashMap<String, NamespaceFence>()
        for (append in request.appends) {
            val (stored, fence) = grant.writeWithFence(catalog, append.namespace)
            if (fence != null) grantedFences[stored] = fence
        }
        for (delete in request.deletes) {
            val (stored, fence) = grant.writeWithFence(catalog, delete.namespace)
            if (fence != null) grantedFences[stored] = fence
        }
        for (ends in request.fileEnds.orEmpty()) {
            val (stored, fence) = grant.writeWithFence(catalog, ends.namespace)
            if (fence != null) grantedFences[stored] = fence
        }
        val effectiveFences = if (namespaceFences.isNotEmpty()) namespaceFences else grantedFences
        val effectiveFence = namespaceFence ?: grantedFences.values.singleOrNull()
        return inner.commit(catalog, request, userAgent, allowedAppendTableUuids, effectiveFence, effectiveFences)
    }

    /** A receipt names an operation and no namespace. */
    override fun receipt(
        catalog: String,
        operation: UUID,
    ): CommitResult {
        grant.closed(catalog)
        return inner.receipt(catalog, operation)
    }

    // ---- read planning ---------------------------------------------------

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
    ): List<ScanFile> {
        val (stored, grantFence) = grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp)
        val fence = namespaceFence ?: grantFence
        return inner.planScan(
            catalog,
            stored,
            table,
            snapshot,
            atTimestamp,
            columnStats,
            splitOffsets,
            validateFiles,
            pageable,
            expectedTableUuid,
            maxFiles,
            maxBytes,
            failOnOffPrefix,
            fence,
        )
    }

    /** As [planScan], per page: the grant is checked at each page's snapshot, the continuation's included. */
    override fun planScanPage(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        columnStats: ScanService.ColumnStatsRequest?,
        splitOffsets: Boolean,
        paging: ScanPaging,
        partitionFilter: Map<Int, String>,
        minBeginSnapshot: Long?,
        namespaceFence: NamespaceFence?,
    ): ScanPage {
        // The grant resolves the snapshot first: a token past head is refused as the store refuses it.
        val (stored, grantFence) = paging.resolving { grant.readAtWithFence(catalog, namespace, snapshot, atTimestamp) }
        val fence = namespaceFence ?: grantFence
        return inner.planScanPage(
            catalog,
            stored,
            table,
            snapshot,
            atTimestamp,
            columnStats,
            splitOffsets,
            paging,
            partitionFilter,
            minBeginSnapshot,
            fence,
        )
    }

    // ---- consumer offsets ------------------------------------------------

    override fun listConsumers(catalog: String): List<ConsumerTableOffset> {
        grant.closed(catalog)
        return inner.listConsumers(catalog)
    }

    override fun listOffsets(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset> {
        grant.closed(catalog)
        return inner.listOffsets(catalog, consumerId)
    }

    override fun getOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
    ): ConsumerOffset {
        grant.closed(catalog)
        return inner.getOffset(catalog, consumerId, tableUuid)
    }

    override fun commitOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
    ): ConsumerOffset {
        grant.mutation(catalog)
        return inner.commitOffset(catalog, consumerId, tableUuid, snapshotId)
    }
}
