package com.posthog.hoglake.store

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.commit.CommitProtocol
import com.posthog.hoglake.commit.MetadataDbCommitService
import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.MetadataTxBuilder
import com.posthog.hoglake.db.TypedNull
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.CatalogNotEmptyReason
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ChangesPlan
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
import com.posthog.hoglake.model.PartitionFieldValues
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.ScanFile
import com.posthog.hoglake.model.ScanPage
import com.posthog.hoglake.model.Snapshot
import com.posthog.hoglake.model.SnapshotChange
import com.posthog.hoglake.model.SnapshotResolution
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.StorageUsage
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.model.initialColumns
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.persistence.MetadataDbCatalogReader
import com.posthog.hoglake.persistence.MetadataDbOffsetStore
import com.posthog.hoglake.persistence.StorageUsageRepo
import com.posthog.hoglake.persistence.TierTotalsRepo
import com.posthog.hoglake.service.AlterBackend
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.CollidingNames
import com.posthog.hoglake.service.ColumnTrees
import com.posthog.hoglake.service.ExpiryBackend
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.service.MaintenanceSummarySampler
import com.posthog.hoglake.service.MetadataDbAlterBackend
import com.posthog.hoglake.service.MetadataDbExpiryBackend
import com.posthog.hoglake.service.MetadataDbFences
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
import com.posthog.hoglake.service.PartitionLookupBackend
import com.posthog.hoglake.service.PartitionStatsBackend
import com.posthog.hoglake.service.RetirementBackend
import com.posthog.hoglake.service.ScanPaging
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.service.TableCreationBackend
import com.posthog.hoglake.service.TableMetadata
import com.posthog.hoglake.service.UploadBackend
import com.posthog.hoglake.service.ViewBackend
import com.posthog.hoglake.service.requireOperationMetadata
import com.posthog.hoglake.storage.StoragePrefix
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Instant
import java.util.UUID

/**
 * Pluggable catalog-container lifecycle seam for [MetadataDbCatalogStore].
 *
 * Isolates the three operations whose mechanics differ between a shared
 * multi-catalog PostgreSQL database and a per-catalog single-tenant SQLite
 * engine: creating the catalog container, enumerating catalogs, and deleting
 * the catalog container after verifying [MetadataDbCatalogStore.dropBlockers].
 */
interface MetadataDbCatalogLifecycle {
    fun createCatalog(
        name: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): CatalogInfo

    fun listCatalogs(visible: Set<String>?): List<CatalogInfo>

    fun dropCatalog(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog
}

/**
 * Unified [CatalogStore] and [CatalogSubBackends] implementation over
 * [MetadataDb] on the converged `hog_*` schema.
 *
 * Composes all shared `MetadataDb*` services (`MetadataDbCommitService`,
 * `MetadataDbScanService`, `MetadataDbOffsetStore`, `MetadataDbAlterBackend`,
 * `MetadataDbViewBackend`, `MetadataDbUploadBackend`, `MetadataDbPartitionsBackend`,
 * `MetadataDbPartitionLookupBackend`, `MetadataDbTableCreationBackend`,
 * `MetadataDbExpiryBackend`, `MetadataDbRetirementBackend`, and `OptionsService`)
 * alongside portable catalog, namespace, table, file, changefeed, and snapshot
 * operations running identical SQL on PostgreSQL and converged SQLite.
 */
class MetadataDbCatalogStore internal constructor(
    private val db: MetadataDb,
    private val lifecycle: MetadataDbCatalogLifecycle = DefaultCatalogLifecycle(db),
    private val collidingNames: CollidingNames = CollidingNames(),
    private val refuseBlindPartitionedAppends: Boolean = false,
    private val resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
    private val resolveTrustedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String?)? = null,
    override val enforcesGrantAlways: Boolean = false,
    override val supportsPostgresOnlyOps: Boolean = false,
    private val useExactHeadTotals: Boolean = db.dialect.engine == DbEngine.SQLITE,
    private val smallFileThresholdBytes: Long = DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
    private val uploads: UploadBackend = MetadataDbUploadBackend(db),
    private val tableCreations: TableCreationBackend = MetadataDbTableCreationBackend(db, collidingNames),
    private val alters: AlterBackend = MetadataDbAlterBackend(db, collidingNames),
    private val views: ViewBackend = MetadataDbViewBackend(db, collidingNames),
    private val partitions: MetadataDbPartitionsBackend =
        MetadataDbPartitionsBackend(db, smallFileThresholdBytes = smallFileThresholdBytes),
    private val partitionLookup: PartitionLookupBackend = MetadataDbPartitionLookupBackend(db),
    private val options: OptionsBackend = OptionsService(MetadataDbOptionsStorage(db)),
    private val expiry: ExpiryBackend = MetadataDbExpiryBackend(db),
    private val retirement: RetirementBackend = MetadataDbRetirementBackend(db),
    private val scan: MetadataDbScanService = MetadataDbScanService(db),
    private val commits: MetadataDbCommitService =
        MetadataDbCommitService(db, refuseBlindPartitionedAppends, resolveExpectedDataPath),
    private val offsets: MetadataDbOffsetStore = MetadataDbOffsetStore(db),
) : CatalogStore, CatalogSubBackends {
    constructor(
        db: MetadataDb,
        lifecycle: MetadataDbCatalogLifecycle = DefaultCatalogLifecycle(db),
        refuseBlindPartitionedAppends: Boolean = false,
        resolveExpectedDataPath: ((String, MetadataDbCatalogReader.CatalogRow) -> String)? = null,
        enforcesGrantAlways: Boolean = false,
        supportsPostgresOnlyOps: Boolean = false,
        useExactHeadTotals: Boolean = db.dialect.engine == DbEngine.SQLITE,
    ) : this(
        db = db,
        lifecycle = lifecycle,
        collidingNames = CollidingNames(),
        refuseBlindPartitionedAppends = refuseBlindPartitionedAppends,
        resolveExpectedDataPath = resolveExpectedDataPath,
        enforcesGrantAlways = enforcesGrantAlways,
        supportsPostgresOnlyOps = supportsPostgresOnlyOps,
        useExactHeadTotals = useExactHeadTotals,
    )

    private val reader = MetadataDbCatalogReader(db)

    internal val metadataDb: MetadataDb get() = db

    internal val catalogLifecycle: MetadataDbCatalogLifecycle get() = lifecycle

    internal val expectedDataPathResolver: ((String, MetadataDbCatalogReader.CatalogRow) -> String)?
        get() = resolveExpectedDataPath

    internal val altersBackendDirect: AlterBackend get() = alters

    internal val viewsBackendDirect: ViewBackend get() = views

    // ---- CatalogSubBackends ------------------------------------------------

    override fun uploadsBackend(): UploadBackend = uploads

    override fun tableCreationsBackend(): TableCreationBackend = tableCreations

    override fun altersBackend(): AlterBackend = alters

    override fun viewsBackend(): ViewBackend = views

    override fun partitionStatsBackend(): PartitionStatsBackend = partitions

    override fun partitionListingBackend(): PartitionListingBackend = partitions

    override fun partitionLookupBackend(): PartitionLookupBackend = partitionLookup

    override fun optionsBackend(): OptionsBackend = options

    override fun expiryBackend(): ExpiryBackend = expiry

    override fun retirementBackend(): RetirementBackend = retirement

    // ---- catalogs ----------------------------------------------------------

    override fun createCatalog(
        name: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): CatalogInfo = lifecycle.createCatalog(name, dataPath, author, message)

    override fun getCatalog(name: String): CatalogInfo =
        db.inOperation(name, "get catalog") {
            val cat = reader.requireCatalog(name)
            val dataPath = resolveExpectedDataPath?.invoke(name, cat) ?: cat.dataPath
            toCatalogInfo(cat, dataPath)
        }

    override fun listCatalogs(visible: Set<String>?): List<CatalogInfo> = lifecycle.listCatalogs(visible)

    override fun dropCatalog(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog = lifecycle.dropCatalog(catalog, author, message)

    override fun storageUsage(catalog: String): StorageUsage =
        db.inOperation(catalog, "storage usage") {
            val deadline = System.nanoTime() + StorageUsageRepo.QUERY_TIMEOUT_SECONDS * 1_000_000_000L
            db.withDeadline(deadline) {
                val cat = reader.requireCatalog(catalog)
                val row =
                    db.query(
                        catalog,
                        StorageUsageRepo.SQL,
                        mapOf("catalogId" to cat.catalogId),
                    ).firstRow()!!
                StorageUsage(
                    trackedBytes = exactLong(row["tracked_bytes"]),
                    pendingDeleteFiles = row.long("pending_delete_files"),
                )
            }
        }

    // ---- namespaces --------------------------------------------------------

    override fun createNamespace(
        catalog: String,
        name: String,
        author: String?,
        message: String?,
        containment: NamespaceContainment?,
        maxLiveForContainment: Int?,
    ): NamespaceInfo =
        Audit.audited(
            "namespace_create",
            catalog,
            name,
            detail = { created -> created.containment?.let { "containment=${auditDetail(it)}" } },
            actor = { author },
            message = { message },
        ) {
            Identifiers.validate("namespace", name)
            containment?.let(::requireValidContainment)
            db.inOperation(catalog, "create namespace") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val dataPath = resolveExpectedDataPath?.invoke(catalog, cat) ?: cat.dataPath
                val d = db.dialect

                val existing = findLiveNamespacesFolded(catalog, cid, name)
                existing.firstOrNull { it.name == name }?.let { throw CollidingNames.namespaceExists(it.name) }
                val site = collidingNames.at(cat.name, null)
                val postCommitWarnings = mutableListOf<() -> Unit>()
                existing.firstOrNull { it.name != name }?.let { other ->
                    if (collidingNames.refuse) {
                        site.found(CollidingNames.Kind.NAMESPACE) { CollidingNames.namespaceExists(other.name) }
                    } else {
                        postCommitWarnings += {
                            site.found(CollidingNames.Kind.NAMESPACE) { CollidingNames.namespaceExists(other.name) }
                        }
                    }
                }

                val watermark =
                    if (containment != null) {
                        val wm = readScanWatermark(catalog, cid)
                        foreignFileUnderPrefix(catalog, cid, dataPath, name, containment, null)?.let { path ->
                            throw prefixTaken(name, path)
                        }
                        wm
                    } else {
                        null
                    }

                val clockSql = d.clockNowSql()
                val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
                val nsIdSql = "(SELECT next_namespace_id - 1 FROM hog_catalog WHERE catalog_id = :cid)"

                val results =
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = "create-ns",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DDL,
                    ) {
                        // Guard name freedom under the write lock.
                        if (collidingNames.refuse) {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_namespace
                                 WHERE catalog_id = :cid
                                   AND dropped = ${d.boolLit(false)}
                                   AND ${d.foldedEquals("name", "name")}
                                """,
                                mapOf("cid" to cid, "name" to name),
                            ) { CollidingNames.namespaceExists(name) }
                        } else {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_namespace
                                 WHERE catalog_id = :cid
                                   AND dropped = ${d.boolLit(false)}
                                   AND name = :name
                                """,
                                mapOf("cid" to cid, "name" to name),
                            ) { CollidingNames.namespaceExists(name) }
                        }

                        if (containment != null) {
                            if (maxLiveForContainment != null) {
                                expectZero(
                                    """
                                    SELECT CASE WHEN COUNT(*) >= :cap THEN 1 ELSE 0 END
                                      FROM hog_namespace
                                     WHERE catalog_id = :cid
                                       AND dropped = ${d.boolLit(false)}
                                       AND contained_field = :cf
                                       AND contained_value = :cv
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "cf" to containment.field,
                                        "cv" to containment.value,
                                        "cap" to maxLiveForContainment.toLong(),
                                    ),
                                ) { HoglakeException.Forbidden("live namespace limit reached") }
                            } else {
                                expectZero(
                                    """
                                    SELECT COUNT(*) FROM hog_namespace
                                     WHERE catalog_id = :cid
                                       AND dropped = ${d.boolLit(false)}
                                       AND contained_field = :cf
                                       AND contained_value = :cv
                                    """,
                                    mapOf("cid" to cid, "cf" to containment.field, "cv" to containment.value),
                                ) {
                                    HoglakeException.CommitConflict(
                                        "another namespace is already contained for " +
                                            "${containment.field} = ${containment.value}",
                                    )
                                }
                            }
                            emitPrefixFreeGuard(this, cid, dataPath, name, containment, checkNotNull(watermark))
                        }

                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1,
                                   next_namespace_id = next_namespace_id + 1
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }

                        emitInsertSnapshot(this, cid, clockSql, author, message)

                        execute(
                            """
                            INSERT INTO hog_namespace
                                (catalog_id, namespace_id, name, dropped,
                                 contained_field, contained_value, contained_org, created_at)
                            VALUES (:cid, $nsIdSql, :name, ${d.boolLit(false)}, :cf, :cv, :co, $clockSql)
                            """,
                            mapOf(
                                "cid" to cid,
                                "name" to name,
                                "cf" to (containment?.field ?: TypedNull.VARCHAR),
                                "cv" to (containment?.value ?: TypedNull.BIGINT),
                                "co" to (containment?.org ?: TypedNull.VARCHAR),
                            ),
                        )

                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, $nsIdSql)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.NAMESPACE_CREATED.wire),
                        )

                        query(
                            "SELECT next_namespace_id - 1 AS ns_id FROM hog_catalog WHERE catalog_id = :cid",
                            mapOf("cid" to cid),
                        )
                    }
                postCommitWarnings.forEach { it() }
                val nsId = results.last().firstRow()!!.long("ns_id")
                NamespaceInfo(namespaceId = nsId, name = name, containment = containment)
            }
        }

    override fun listNamespaces(
        catalog: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): List<NamespaceInfo> =
        db.inOperation(catalog, "list namespaces") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val d = db.dialect
            if (snapshot == null && atTimestamp == null) {
                return@inOperation db.query(
                    catalog,
                    """
                    SELECT namespace_id, name, contained_field, contained_value, contained_org
                      FROM hog_namespace
                     WHERE catalog_id = :cid AND dropped = ${d.boolLit(false)}
                     ORDER BY name ASC
                    """,
                    mapOf("cid" to cid),
                ).rows.map(MetadataDbFences::mapNamespace)
            }
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val batch =
                db.readBatch(catalog) {
                    query(
                        """
                        SELECT n.namespace_id, n.name, n.contained_field, n.contained_value, n.contained_org
                          FROM hog_namespace n
                         WHERE n.catalog_id = :cid
                           AND ${MetadataDbCatalogReader.namespaceVisibleAtPredicate(d, "n")}
                         ORDER BY n.name ASC
                        """,
                        mapOf("cid" to cid, "snapshot" to at),
                    )
                    query(
                        "SELECT earliest_snapshot_id, earliest_snapshot_time FROM hog_catalog WHERE catalog_id = :cid",
                        mapOf("cid" to cid),
                    )
                }
            val floorRow = batch[1].firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
            val floor = floorRow.long("earliest_snapshot_id")
            if (at < floor) {
                throw HoglakeException.Expired(
                    "snapshot $at has expired (earliest retained snapshot is $floor)",
                )
            }
            batch[0].rows.map(MetadataDbFences::mapNamespace)
        }

    override fun listNamespacesPage(
        catalog: String,
        after: String?,
        limit: Int,
        containmentFilter: NamespaceContainmentFilter?,
    ): Pair<List<NamespaceInfo>, Boolean> =
        db.inOperation(catalog, "list namespaces page") {
            if (containmentFilter != null && containmentFilter.isEmpty()) {
                return@inOperation emptyList<NamespaceInfo>() to false
            }
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val d = db.dialect
            val bounded = limit.coerceIn(1, 1000)
            val params = LinkedHashMap<String, Any?>()
            params["cid"] = cid
            params["limit"] = (bounded + 1).toLong()
            val afterClause =
                if (after != null) {
                    params["after"] = after
                    "AND name > :after"
                } else {
                    ""
                }
            val filterClause = buildContainmentFilterSql(containmentFilter, params)
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT namespace_id, name, contained_field, contained_value, contained_org
                      FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       $afterClause
                       $filterClause
                     ORDER BY name ASC
                     LIMIT :limit
                    """,
                    params,
                ).rows.map(MetadataDbFences::mapNamespace)
            rows.take(bounded) to (rows.size > bounded)
        }

    override fun getNamespace(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence?,
    ): NamespaceInfo =
        db.inOperation(catalog, "get namespace") {
            val cat = reader.requireCatalog(catalog)
            val ns =
                reader.findLiveNamespace(catalog, cat.catalogId, namespace)
                    ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            namespaceFence?.checkRead(ns) {
                HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            }
            ns
        }

    override fun dropNamespace(
        catalog: String,
        namespace: String,
        expectedNamespaceId: Long?,
        author: String?,
        message: String?,
        mayDropContained: Boolean,
        namespaceFence: NamespaceFence?,
    ): CommitResult =
        Audit.audited(
            "namespace_drop",
            catalog,
            namespace,
            detail = { "snapshot=${it.snapshotId}" },
            actor = { author },
            message = { message },
        ) {
            requireOperationMetadata(author, message)
            db.inOperation(catalog, "drop namespace") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val d = db.dialect
                val ns =
                    reader.findLiveNamespace(catalog, cid, namespace)
                        ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                if (expectedNamespaceId != null && ns.namespaceId != expectedNamespaceId) {
                    throw HoglakeException.CommitConflict(
                        "namespace '${ns.name}' no longer has the expected identity",
                    )
                }
                namespaceFence?.check(ns)
                if (ns.containment != null && !mayDropContained) {
                    throw HoglakeException.Forbidden(
                        "namespace '${ns.name}' is contained; only an operator may drop it",
                    )
                }

                val clockSql = d.clockNowSql()
                val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
                val results =
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = "drop-ns",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DROP,
                    ) {
                        namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND namespace_id = :nsId
                               AND dropped = ${d.boolLit(false)}
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId),
                        ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }

                        if (!mayDropContained) {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_namespace
                                 WHERE catalog_id = :cid
                                   AND namespace_id = :nsId
                                   AND contained_field IS NOT NULL
                                """,
                                mapOf("cid" to cid, "nsId" to ns.namespaceId),
                            ) {
                                HoglakeException.Forbidden(
                                    "namespace '${ns.name}' is contained; only an operator may drop it",
                                )
                            }
                        }

                        expectZero(
                            """
                            SELECT (
                                SELECT COUNT(*) FROM hog_table t
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = t.catalog_id
                                   AND tv.table_id = t.table_id
                                   AND tv.end_snapshot IS NULL
                                 WHERE t.catalog_id = :cid
                                   AND tv.namespace_id = :nsId
                                   AND t.dropped_snapshot IS NULL
                            ) + (
                                SELECT COUNT(*) FROM hog_view
                                 WHERE catalog_id = :cid
                                   AND namespace_id = :nsId
                                   AND end_snapshot IS NULL
                            )
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId),
                        ) {
                            HoglakeException.NamespaceNotEmpty(
                                "namespace '${ns.name}' in catalog '$catalog' is not empty",
                            )
                        }

                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }

                        emitInsertSnapshot(this, cid, clockSql, author, message)

                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, :nsId)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.NAMESPACE_DROPPED.wire, "nsId" to ns.namespaceId),
                        )

                        execute(
                            """
                            UPDATE hog_namespace
                               SET dropped = ${d.boolLit(true)}
                             WHERE catalog_id = :cid AND namespace_id = :nsId
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId),
                        )

                        query(
                            "SELECT last_snapshot_id, schema_version FROM hog_catalog WHERE catalog_id = :cid",
                            mapOf("cid" to cid),
                        )
                    }
                val rb = results.last().firstRow()!!
                CommitResult(snapshotId = rb.long("last_snapshot_id"), schemaVersion = rb.long("schema_version"))
            }
        }

    override fun setNamespaceContainment(
        catalog: String,
        namespace: String,
        containment: NamespaceContainment?,
        author: String?,
    ): NamespaceInfo =
        Audit.audited(
            if (containment == null) "namespace_containment_clear" else "namespace_containment_set",
            catalog,
            namespace,
            detail = { "containment=${containment?.let(::auditDetail)}" },
            actor = { author },
        ) {
            containment?.let(::requireValidContainment)
            db.inOperation(catalog, "set namespace containment") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val dataPath = resolveExpectedDataPath?.invoke(catalog, cat) ?: cat.dataPath
                val d = db.dialect
                val ns =
                    reader.findLiveNamespace(catalog, cid, namespace)
                        ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                if (ns.containment == containment) return@inOperation ns
                val current = ns.containment
                val watermark = readScanWatermark(catalog, cid)
                if (current?.org != null && current != containment) {
                    requireOrgMarkReplaceable(catalog, cid, dataPath, ns, current, null)
                }
                if (containment != null) {
                    if (current != null && current.org == null) {
                        throw HoglakeException.CommitConflict(
                            "namespace '${ns.name}' is already contained for " +
                                "${current.field} = ${current.value}; clear it first",
                        )
                    }
                    requireNeverHeld(catalog, cid, ns)
                    foreignFileUnderPrefix(catalog, cid, dataPath, ns.name, containment, null)?.let { path ->
                        throw prefixTaken(ns.name, path)
                    }
                }

                db.writeBatch(
                    catalog = catalog,
                    txidPrefix = "set-ns-containment",
                    replay = WriteReplay.DDL,
                    commitLock = CommitLockPath.DDL,
                ) {
                    expectOne(
                        """
                        SELECT COUNT(*) FROM hog_namespace
                         WHERE catalog_id = :cid
                           AND namespace_id = :nsId
                           AND dropped = ${d.boolLit(false)}
                        """,
                        mapOf("cid" to cid, "nsId" to ns.namespaceId),
                    ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }

                    // Guard expected containment mark under the lock so a concurrent mark/clear cannot be overwritten.
                    if (current == null) {
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND namespace_id = :nsId
                               AND contained_field IS NULL
                               AND contained_value IS NULL
                               AND contained_org IS NULL
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId),
                        ) {
                            HoglakeException.CommitConflict(
                                "namespace '${ns.name}' containment changed concurrently; retry",
                            )
                        }
                    } else if (current.org == null) {
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND namespace_id = :nsId
                               AND contained_field = :ecf
                               AND contained_value = :ecv
                               AND contained_org IS NULL
                            """,
                            mapOf(
                                "cid" to cid,
                                "nsId" to ns.namespaceId,
                                "ecf" to current.field,
                                "ecv" to current.value,
                            ),
                        ) {
                            HoglakeException.CommitConflict(
                                "namespace '${ns.name}' containment changed concurrently; retry",
                            )
                        }
                    } else {
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND namespace_id = :nsId
                               AND contained_field = :ecf
                               AND contained_value = :ecv
                               AND contained_org = :eco
                            """,
                            mapOf(
                                "cid" to cid,
                                "nsId" to ns.namespaceId,
                                "ecf" to current.field,
                                "ecv" to current.value,
                                "eco" to current.org,
                            ),
                        ) {
                            HoglakeException.CommitConflict(
                                "namespace '${ns.name}' containment changed concurrently; retry",
                            )
                        }
                        emitNeverHeldGuard(
                            this,
                            cid,
                            ns.namespaceId,
                        ) {
                            HoglakeException.CommitConflict(
                                "namespace '${ns.name}' carries an org mark and has held a table or view; " +
                                    "drop the namespace instead of changing its containment",
                            )
                        }
                        emitPrefixFreeGuard(this, cid, dataPath, ns.name, current, watermark)
                    }

                    if (containment != null) {
                        emitNeverHeldGuard(this, cid, ns.namespaceId) {
                            HoglakeException.CommitConflict(
                                "namespace '${ns.name}' has held tables or views and cannot be marked contained",
                            )
                        }
                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid
                               AND dropped = ${d.boolLit(false)}
                               AND namespace_id <> :nsId
                               AND contained_field = :cf
                               AND contained_value = :cv
                            """,
                            mapOf(
                                "cid" to cid,
                                "nsId" to ns.namespaceId,
                                "cf" to containment.field,
                                "cv" to containment.value,
                            ),
                        ) {
                            HoglakeException.CommitConflict(
                                "another namespace is already contained for " +
                                    "${containment.field} = ${containment.value}",
                            )
                        }
                        emitPrefixFreeGuard(this, cid, dataPath, ns.name, containment, watermark)
                    } else {
                        expectZero(
                            """
                            SELECT (
                                SELECT COUNT(*) FROM hog_table t
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = t.catalog_id
                                   AND tv.table_id = t.table_id
                                   AND tv.end_snapshot IS NULL
                                 WHERE t.catalog_id = :cid
                                   AND tv.namespace_id = :nsId
                                   AND t.dropped_snapshot IS NULL
                            ) + (
                                SELECT COUNT(*) FROM hog_view
                                 WHERE catalog_id = :cid
                                   AND namespace_id = :nsId
                                   AND end_snapshot IS NULL
                            )
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId),
                        ) {
                            HoglakeException.NamespaceNotEmpty(
                                "namespace '${ns.name}' still holds tables or views; containment can only be " +
                                    "cleared from an empty namespace",
                            )
                        }
                    }

                    execute(
                        """
                        UPDATE hog_namespace
                           SET contained_field = :cf,
                               contained_value = :cv,
                               contained_org = :co
                         WHERE catalog_id = :cid AND namespace_id = :nsId
                        """,
                        mapOf(
                            "cid" to cid,
                            "nsId" to ns.namespaceId,
                            "cf" to (containment?.field ?: TypedNull.VARCHAR),
                            "cv" to (containment?.value ?: TypedNull.BIGINT),
                            "co" to (containment?.org ?: TypedNull.VARCHAR),
                        ),
                    )
                }
                ns.copy(containment = containment)
            }
        }

    override fun liveContainment(
        catalog: String,
        namespace: String,
    ): NamespaceContainment? = liveContainedNamespace(catalog, namespace)?.containment

    override fun liveContainedNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo? =
        try {
            db.inOperation(catalog, "live contained namespace") {
                val cat = reader.requireCatalog(catalog)
                reader.findLiveNamespace(catalog, cat.catalogId, namespace)?.takeIf { it.containment != null }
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
        db.inOperation(catalog, "namespace id at") {
            val cat = reader.requireCatalog(catalog)
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val pinned = snapshot != null || atTimestamp != null
            val ns =
                if (pinned) {
                    reader.findNamespaceAt(catalog, cat.catalogId, namespace, at)
                } else {
                    reader.findLiveNamespace(catalog, cat.catalogId, namespace)
                }
            ns?.namespaceId
        }

    override fun liveContainedFor(
        catalog: String,
        field: String,
        value: Long,
    ): Pair<String, NamespaceContainment>? =
        try {
            db.inOperation(catalog, "live contained for") {
                val cat = reader.requireCatalog(catalog)
                val d = db.dialect
                val row =
                    db.query(
                        catalog,
                        """
                        SELECT name, contained_field, contained_value, contained_org
                          FROM hog_namespace
                         WHERE catalog_id = :cid
                           AND dropped = ${d.boolLit(false)}
                           AND contained_field = :cf
                           AND contained_value = :cv
                         LIMIT 1
                        """,
                        mapOf("cid" to cat.catalogId, "cf" to field, "cv" to value),
                    ).firstRow() ?: return@inOperation null
                row.string("name") to
                    NamespaceContainment(
                        field = row.string("contained_field"),
                        value = row.long("contained_value"),
                        org = row.stringOrNull("contained_org"),
                    )
            }
        } catch (_: HoglakeException.NotFound) {
            null
        }

    // ---- tables ------------------------------------------------------------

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
        Audit.audited(
            if (replace) "table_replace" else "table_create",
            catalog,
            "$namespace.$name",
            detail = { "table_uuid=${it.tableUuid}" },
            actor = { author },
            message = { message },
        ) {
            Identifiers.validate("table", name)
            TableMetadata.validateComment(comment)
            if (columns.isEmpty()) throw HoglakeException.Validation("table must have at least one column")
            if (!replace && expectedTableUuid != null) {
                throw HoglakeException.Validation("expected_table_uuid is only allowed when replace=true")
            }
            if (replace) requireOperationMetadata(author, message)
            db.inOperation(catalog, if (replace) "replace table" else "create table") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val dataPath = resolveExpectedDataPath?.invoke(catalog, cat) ?: cat.dataPath
                val dataPathPrefix = dataPath.trimEnd('/') + "/"
                val d = db.dialect

                val ns =
                    reader.findLiveNamespace(catalog, cid, namespace)
                        ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                namespaceFence?.check(ns)
                ColumnTrees.validate(columns, colliding = collidingNames.at(cat.name, ns.namespaceId))
                val assignedCols = initialColumns(columns)
                val maxFieldId = assignedCols.flatMap { it.selfAndDescendants() }.maxOf { it.fieldId }
                val liveColTypes =
                    assignedCols.flatMap { it.selfAndDescendants() }
                        .filter { !it.def.type.isNested }
                        .associate { it.fieldId to it.def.type }

                val seenInitialPaths = HashSet<String>(initialFiles.size)
                val sanitizedFiles =
                    initialFiles.map { f ->
                        if (!pathStaysUnder(f.path, dataPathPrefix)) {
                            throw HoglakeException.Validation("file path escapes the catalog's data_path: ${f.path}")
                        }
                        if (!seenInitialPaths.add(f.path)) {
                            throw HoglakeException.Validation("duplicate file path in request: ${f.path}")
                        }
                        f to CommitProtocol.validateFile(f, "${ns.name}.$name", null, liveColTypes)
                    }
                val initialPaths = sanitizedFiles.map { it.first.path }
                val containmentGuard =
                    if (sanitizedFiles.isNotEmpty()) {
                        validateAndPlanInitialContainment(
                            catalog = catalog,
                            cid = cid,
                            dataPath = dataPath,
                            ns = ns,
                            tableName = name,
                            paths = initialPaths,
                        )
                    } else {
                        null
                    }

                // Check existing table/view names in the namespace.
                val existingTables = findLiveTablesFolded(catalog, cid, ns.namespaceId, name)
                val existingViews = findLiveViewsFolded(catalog, cid, ns.namespaceId, name)
                val existingTarget = existingTables.firstOrNull { it.name == name } ?: existingTables.firstOrNull()
                if (!replace && existingTarget != null) {
                    if (existingTarget.name == name || collidingNames.refuse) {
                        throw CollidingNames.tableExists(existingTarget.name, ns.name)
                    }
                }
                if (existingViews.isNotEmpty()) {
                    val v = existingViews.first()
                    if (v.name == name || collidingNames.refuse) {
                        throw CollidingNames.viewExists(v.name, ns.name)
                    }
                }
                if (replace && expectedTableUuid != null) {
                    if (existingTarget == null || existingTarget.tableUuid != expectedTableUuid) {
                        throw HoglakeException.TableRecreated(
                            "table '${ns.name}.$name' no longer has the expected UUID: it was recreated; " +
                                "re-read it before retrying",
                            table = "${ns.name}.$name",
                            expectedTableUuid = expectedTableUuid,
                            currentTableUuid = existingTarget?.tableUuid ?: UUID(0, 0),
                        )
                    }
                }
                val retiredId = if (replace) existingTarget?.tableId else null
                if (retiredId != null) {
                    val hasLayout =
                        db.query(
                            catalog,
                            """
                            SELECT COUNT(*) AS n FROM hog_table_layout
                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "tid" to retiredId),
                        ).firstRow()!!.long("n") > 0L
                    if (hasLayout) {
                        throw HoglakeException.Validation(
                            "cannot replace table '${ns.name}.$name': it has the object-prefix layout, " +
                                "which a replacement would not carry over",
                        )
                    }
                }

                val newTableUuid = UUID.randomUUID()
                val clockSql = d.clockNowSql()
                val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
                val newTableIdSql = "(SELECT next_table_id - 1 FROM hog_catalog WHERE catalog_id = :cid)"
                val totalInitialRows = sanitizedFiles.fold(0L) { acc, (f, _) -> Math.addExact(acc, f.recordCount) }
                val totalInitialBytes = sanitizedFiles.fold(0L) { acc, (f, _) -> Math.addExact(acc, f.fileSizeBytes) }

                val results =
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = if (replace) "replace-table" else "create-table",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DDL,
                    ) {
                        namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                             WHERE catalog_id = :cid AND namespace_id = :nsId AND dropped = ${d.boolLit(false)}
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId),
                        ) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }

                        if (retiredId != null) {
                            val targetStoredName = checkNotNull(existingTarget).name
                            expectOne(
                                """
                                SELECT COUNT(*) FROM hog_table t
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = t.catalog_id
                                   AND tv.table_id = t.table_id
                                   AND tv.end_snapshot IS NULL
                                 WHERE t.catalog_id = :cid
                                   AND t.table_id = :tid
                                   AND tv.namespace_id = :nsId
                                   AND tv.name = :targetName
                                   AND t.dropped_snapshot IS NULL
                                """,
                                mapOf(
                                    "cid" to cid,
                                    "tid" to retiredId,
                                    "nsId" to ns.namespaceId,
                                    "targetName" to targetStoredName,
                                ),
                            ) {
                                HoglakeException.CommitConflict(
                                    "table '${ns.name}.$name' changed concurrently; retry",
                                )
                            }
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_table_layout
                                 WHERE catalog_id = :cid
                                   AND table_id = :tid
                                   AND end_snapshot IS NULL
                                """,
                                mapOf("cid" to cid, "tid" to retiredId),
                            ) {
                                HoglakeException.Validation(
                                    "cannot replace table '${ns.name}.$name': it has the object-prefix layout, " +
                                        "which a replacement would not carry over",
                                )
                            }
                        } else {
                            expectZero(
                                """
                                SELECT COUNT(*) FROM hog_table t
                                  JOIN hog_table_version tv
                                    ON tv.catalog_id = t.catalog_id
                                   AND tv.table_id = t.table_id
                                   AND tv.end_snapshot IS NULL
                                 WHERE t.catalog_id = :cid
                                   AND tv.namespace_id = :nsId
                                   AND t.dropped_snapshot IS NULL
                                   AND ${if (collidingNames.refuse) {
                                    d.foldedEquals(
                                        "tv.name",
                                        "name",
                                    )
                                } else {
                                    "tv.name = :name"
                                }}
                                """,
                                mapOf("cid" to cid, "nsId" to ns.namespaceId, "name" to name),
                            ) { CollidingNames.tableExists(name, ns.name) }
                        }

                        expectZero(
                            """
                            SELECT COUNT(*) FROM hog_view
                             WHERE catalog_id = :cid
                               AND namespace_id = :nsId
                               AND end_snapshot IS NULL
                               AND ${if (collidingNames.refuse) d.foldedEquals("name", "name") else "name = :name"}
                            """,
                            mapOf("cid" to cid, "nsId" to ns.namespaceId, "name" to name),
                        ) { CollidingNames.viewExists(name, ns.name) }

                        if (containmentGuard != null) {
                            emitInitialContainmentGuards(this, cid, containmentGuard)
                        }
                        if (initialPaths.isNotEmpty()) {
                            emitInitialFileRegistrationGuards(this, cid, initialPaths)
                        }

                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1,
                                   next_table_id = next_table_id + 1,
                                   next_file_id = next_file_id + :fileCount
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid, "fileCount" to sanitizedFiles.size.toLong()),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }

                        emitInsertSnapshot(this, cid, clockSql, author, message)

                        if (retiredId != null) {
                            emitMarkTableDropped(this, cid, retiredId, headSql)
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, :tid)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_DROPPED.wire, "tid" to retiredId),
                            )
                        }

                        execute(
                            """
                            INSERT INTO hog_table
                                (catalog_id, table_id, table_uuid, created_snapshot, next_field_id, replaced_table_id)
                            VALUES (:cid, $newTableIdSql, :tuuid, $headSql, :nextFid, :replacedId)
                            """,
                            mapOf(
                                "cid" to cid,
                                "tuuid" to d.bindUuid(newTableUuid),
                                "nextFid" to (maxFieldId + 1),
                                "replacedId" to (retiredId ?: TypedNull.BIGINT),
                            ),
                        )

                        execute(
                            """
                            INSERT INTO hog_table_version
                                (catalog_id, table_id, begin_snapshot, namespace_id, name, comment, properties)
                            VALUES (:cid, $newTableIdSql, $headSql, :nsId, :name, :comment, ${d.jsonParam("props")})
                            """,
                            mapOf(
                                "cid" to cid,
                                "nsId" to ns.namespaceId,
                                "name" to name,
                                "comment" to (comment ?: TypedNull.VARCHAR),
                                "props" to "{}",
                            ),
                        )

                        emitInsertColumns(this, cid, newTableIdSql, headSql, assignedCols, null)

                        execute(
                            """
                            INSERT INTO hog_table_stats (catalog_id, table_id, record_count, file_size_bytes, next_row_id)
                            VALUES (:cid, $newTableIdSql, :rows, :bytes, :rows)
                            """,
                            mapOf("cid" to cid, "rows" to totalInitialRows, "bytes" to totalInitialBytes),
                        )

                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, $newTableIdSql)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.TABLE_CREATED.wire),
                        )
                        if (retiredId != null) {
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, $newTableIdSql)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_ALTERED.wire),
                            )
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, $newTableIdSql)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_DELETED_FROM.wire),
                            )
                        }

                        if (sanitizedFiles.isNotEmpty()) {
                            var rowOffset = 0L
                            sanitizedFiles.forEachIndexed { i, (f, stats) ->
                                val offset = sanitizedFiles.size - i
                                val fileIdSql =
                                    "(SELECT next_file_id - $offset FROM hog_catalog WHERE catalog_id = :cid)"
                                execute(
                                    """
                                    INSERT INTO hog_data_file
                                        (catalog_id, data_file_id, table_id, begin_snapshot, path, file_format,
                                         record_count, file_size_bytes, footer_size, row_id_start,
                                         spec_id, stats_state, split_offsets)
                                    VALUES (
                                        :cid, $fileIdSql, $newTableIdSql, $headSql, :path, 'parquet',
                                        :rc, :bytes, :footer, :rowStart, NULL, :statsState, :splits
                                    )
                                    """,
                                    mapOf(
                                        "cid" to cid,
                                        "path" to f.path,
                                        "rc" to f.recordCount,
                                        "bytes" to f.fileSizeBytes,
                                        "footer" to (f.footerSize ?: TypedNull.BIGINT),
                                        "rowStart" to rowOffset,
                                        "statsState" to (if (stats == null) "pending" else "provided"),
                                        "splits" to d.bindLongList(f.splitOffsets),
                                    ),
                                )
                                stats?.forEach { st ->
                                    execute(
                                        """
                                        INSERT INTO hog_file_column_stats
                                            (catalog_id, data_file_id, field_id, value_count, null_count,
                                             nan_count, size_bytes, lower_bound, upper_bound)
                                        VALUES (:cid, $fileIdSql, :fid, :vc, :nc, :nan, :sb, :lo, :hi)
                                        """,
                                        mapOf(
                                            "cid" to cid,
                                            "fid" to st.fieldId,
                                            "vc" to st.valueCount,
                                            "nc" to st.nullCount,
                                            "nan" to (st.nanCount ?: TypedNull.BIGINT),
                                            "sb" to (st.sizeBytes ?: TypedNull.BIGINT),
                                            "lo" to (st.lowerBound?.let(d::bindBytes) ?: TypedNull.BINARY),
                                            "hi" to (st.upperBound?.let(d::bindBytes) ?: TypedNull.BINARY),
                                        ),
                                    )
                                }
                                rowOffset = Math.addExact(rowOffset, f.recordCount)
                            }
                            execute(
                                """
                                INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                                VALUES (:cid, $headSql, :kind, $newTableIdSql)
                                """,
                                mapOf("cid" to cid, "kind" to ChangeKind.TABLE_INSERTED_INTO.wire),
                            )
                        }

                        query(
                            """
                            SELECT last_snapshot_id, next_table_id - 1 AS table_id
                              FROM hog_catalog
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid),
                        )
                    }
                val rb = results.last().firstRow()!!
                val snapId = rb.long("last_snapshot_id")
                val tableId = rb.long("table_id")
                TableInfo(
                    tableId = tableId,
                    tableUuid = newTableUuid,
                    namespace = ns.name,
                    name = name,
                    comment = comment,
                    properties = emptyMap(),
                    columns = assignedCols,
                    snapshotId = snapId,
                    readSnapshotId = snapId,
                    recordCount = totalInitialRows,
                    fileCount = sanitizedFiles.size.toLong(),
                    fileSizeBytes = totalInitialBytes,
                )
            }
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
        db.inOperation(catalog, "get table") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val timeTravel = snapshot != null || atTimestamp != null
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val (ns, t) =
                reader.resolveTableAt(
                    catalog = catalog,
                    catalogId = cid,
                    namespace = namespace,
                    table = table,
                    snapshot = at,
                    headRead = !timeTravel,
                    namespaceFence = namespaceFence,
                )
            if (maxMetadataBytes != null) {
                val estBytes =
                    db.query(
                        catalog,
                        """
                        SELECT COALESCE(SUM(
                            length(name) + COALESCE(length(CAST(type_params AS text)), 0) +
                            COALESCE(length(comment), 0) + 64
                        ), 0) AS est
                          FROM hog_column
                         WHERE catalog_id = :cid
                           AND table_id = :tid
                           AND begin_snapshot <= :at
                           AND (end_snapshot IS NULL OR end_snapshot > :at)
                        """,
                        mapOf("cid" to cid, "tid" to t.tableId, "at" to at),
                    ).firstRow()?.longOrNull("est") ?: 0L
                val overhead =
                    t.name.length + ns.name.length + (t.comment?.length ?: 0) +
                        t.properties.entries.sumOf { (k, v) -> k.length + v.length + 8 }
                if (estBytes + overhead > maxMetadataBytes) {
                    throw HoglakeException.BackendResultTooLarge(
                        "table metadata exceeds the dedicated read budget ($maxMetadataBytes bytes)",
                    )
                }
            }

            val exactTotals =
                if (totals && (timeTravel || useExactHeadTotals)) {
                    aggregateFilesAt(catalog, cid, t.tableId, at)
                } else {
                    null
                }
            val sampledTotals =
                if (totals && !timeTravel && !useExactHeadTotals) {
                    readSampledTotals(catalog, cid, t.tableId, t.createdSnapshot)
                } else {
                    null
                }

            val columns = reader.loadColumnsAt(catalog, cid, t.tableId, at)
            val partSpec = reader.loadPartitionSpecAt(catalog, cid, t.tableId, at)
            val sortSpec = reader.loadSortSpecAt(catalog, cid, t.tableId, at)
            val prefixFieldId = reader.loadLayoutAt(catalog, cid, t.tableId, at)
            if (timeTravel) {
                recheckRetainedFloor(catalog, cid, at)
            }
            TableInfo(
                tableId = t.tableId,
                tableUuid = t.tableUuid,
                comment = t.comment,
                properties = t.properties,
                namespace = ns.name,
                name = t.name,
                columns = columns,
                readSnapshotId = at,
                recordCount = exactTotals?.recordCount ?: sampledTotals?.recordCount,
                fileCount = exactTotals?.fileCount ?: sampledTotals?.fileCount,
                fileSizeBytes = exactTotals?.fileSizeBytes ?: sampledTotals?.fileSizeBytes,
                totalsSnapshotId = sampledTotals?.snapshotId,
                totalsAsOf = sampledTotals?.asOf,
                partitionSpec = partSpec,
                sortSpec = sortSpec,
                objectPrefixField = prefixFieldId?.let { id -> columns.single { it.fieldId == id }.def.name },
            )
        }

    override fun listTables(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): List<TableSummaryInfo> =
        db.inOperation(catalog, "list tables") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val pinned = snapshot != null || atTimestamp != null
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val nsMissing = {
                if (pinned) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog' at snapshot $at")
                } else {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
            }
            val ns =
                (
                    if (pinned) {
                        reader.findNamespaceAt(catalog, cid, namespace, at)
                    } else {
                        reader.findLiveNamespace(catalog, cid, namespace)
                    }
                ) ?: throw nsMissing()
            namespaceFence?.checkRead(ns, nsMissing)

            val batch =
                db.readBatch(catalog) {
                    query(
                        """
                        SELECT t.table_id, t.table_uuid, tv.name, tv.comment,
                               COALESCE((
                                   SELECT SUM(f.record_count) FROM hog_data_file f
                                    WHERE f.catalog_id = t.catalog_id
                                      AND f.table_id = t.table_id
                                      AND f.begin_snapshot <= :at
                                      AND (f.end_snapshot IS NULL OR f.end_snapshot > :at)
                               ), 0) AS record_count,
                               (
                                   SELECT COUNT(*) FROM hog_data_file f
                                    WHERE f.catalog_id = t.catalog_id
                                      AND f.table_id = t.table_id
                                      AND f.begin_snapshot <= :at
                                      AND (f.end_snapshot IS NULL OR f.end_snapshot > :at)
                               ) AS file_count,
                               COALESCE((
                                   SELECT SUM(f.file_size_bytes) FROM hog_data_file f
                                    WHERE f.catalog_id = t.catalog_id
                                      AND f.table_id = t.table_id
                                      AND f.begin_snapshot <= :at
                                      AND (f.end_snapshot IS NULL OR f.end_snapshot > :at)
                               ), 0) AS file_size_bytes,
                               (
                                   SELECT COUNT(DISTINCT sc.snapshot_id) FROM hog_snapshot_change sc
                                    WHERE sc.catalog_id = t.catalog_id
                                      AND sc.object_id = t.table_id
                                      AND sc.snapshot_id >= c.earliest_snapshot_id
                                      AND sc.snapshot_id <= :at
                                      AND sc.kind IN ('table_created', 'table_inserted_into', 'table_deleted_from',
                                                      'table_altered', 'table_dropped', 'table_compacted',
                                                      'table_replaced')
                               ) AS snapshot_count,
                               (
                                   SELECT MIN(sc.snapshot_id) FROM hog_snapshot_change sc
                                    WHERE sc.catalog_id = t.catalog_id
                                      AND sc.object_id = t.table_id
                                      AND sc.snapshot_id >= c.earliest_snapshot_id
                                      AND sc.snapshot_id <= :at
                                      AND sc.kind IN ('table_created', 'table_inserted_into', 'table_deleted_from',
                                                      'table_altered', 'table_dropped', 'table_compacted',
                                                      'table_replaced')
                               ) AS earliest_snapshot_id
                          FROM hog_table_version tv
                          JOIN hog_table t
                            ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
                          JOIN hog_catalog c
                            ON c.catalog_id = t.catalog_id
                         WHERE tv.catalog_id = :cid
                           AND tv.namespace_id = :nsId
                           AND tv.begin_snapshot <= :at
                           AND (tv.end_snapshot IS NULL OR tv.end_snapshot > :at)
                           AND t.created_snapshot <= :at
                           AND (t.dropped_snapshot IS NULL OR t.dropped_snapshot > :at)
                         ORDER BY tv.name ASC
                        """,
                        mapOf("cid" to cid, "nsId" to ns.namespaceId, "at" to at),
                    )
                    query("SELECT earliest_snapshot_id FROM hog_catalog WHERE catalog_id = :cid", mapOf("cid" to cid))
                }
            if (pinned) {
                val floor = batch[1].firstRow()!!.long("earliest_snapshot_id")
                if (at < floor) {
                    throw HoglakeException.Expired("snapshot $at has expired (earliest retained snapshot is $floor)")
                }
            }
            batch[0].rows.map { r ->
                TableSummaryInfo(
                    tableId = r.long("table_id"),
                    tableUuid = r.uuid("table_uuid"),
                    name = r.string("name"),
                    comment = r.stringOrNull("comment"),
                    recordCount = r.long("record_count"),
                    fileCount = r.long("file_count"),
                    fileSizeBytes = r.long("file_size_bytes"),
                    snapshotCount = r.long("snapshot_count"),
                    earliestSnapshotId = r.longOrNull("earliest_snapshot_id"),
                )
            }
        }

    override fun listTablesPage(
        catalog: String,
        namespace: String,
        after: String?,
        limit: Int,
        namespaceFence: NamespaceFence?,
    ): Pair<List<TableSummaryInfo>, Boolean> =
        db.inOperation(catalog, "list tables page") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val ns =
                reader.findLiveNamespace(catalog, cid, namespace)
                    ?: throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            namespaceFence?.checkRead(ns) {
                HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            }
            val bounded = limit.coerceIn(1, 1000)
            val params = LinkedHashMap<String, Any?>()
            params["cid"] = cid
            params["nsId"] = ns.namespaceId
            params["limit"] = (bounded + 1).toLong()
            val afterClause =
                if (after != null) {
                    params["after"] = after
                    "AND tv.name > :after"
                } else {
                    ""
                }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT t.table_id, t.table_uuid, tv.name, tv.comment
                      FROM hog_table_version tv
                      JOIN hog_table t
                        ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
                     WHERE tv.catalog_id = :cid
                       AND tv.namespace_id = :nsId
                       AND tv.end_snapshot IS NULL
                       AND t.dropped_snapshot IS NULL
                       $afterClause
                     ORDER BY tv.name ASC
                     LIMIT :limit
                    """,
                    params,
                ).rows.map { r ->
                    TableSummaryInfo(
                        tableId = r.long("table_id"),
                        tableUuid = r.uuid("table_uuid"),
                        name = r.string("name"),
                        comment = r.stringOrNull("comment"),
                        recordCount = 0,
                        fileCount = 0,
                        fileSizeBytes = 0,
                        snapshotCount = 0,
                        earliestSnapshotId = null,
                    )
                }
            rows.take(bounded) to (rows.size > bounded)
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
        Audit.audited(
            "table_drop",
            catalog,
            "$namespace.$table",
            detail = { "snapshot=${it.snapshotId}" },
            actor = { author },
            message = { message },
        ) {
            requireOperationMetadata(author, message)
            db.inOperation(catalog, "drop table") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val d = db.dialect
                val (ns, t) =
                    reader.resolveTableAt(
                        catalog = catalog,
                        catalogId = cid,
                        namespace = namespace,
                        table = table,
                        snapshot = cat.headSnapshotId,
                        headRead = true,
                        namespaceFence = namespaceFence,
                    )
                namespaceFence?.check(ns)
                if (expectedTableUuid != null && t.tableUuid != expectedTableUuid) {
                    throw HoglakeException.TableRecreated(
                        "table '${ns.name}.${t.name}' no longer has the expected UUID: it was " +
                            "recreated; re-read it before retrying",
                        table = "${ns.name}.${t.name}",
                        expectedTableUuid = expectedTableUuid,
                        currentTableUuid = t.tableUuid,
                    )
                }

                val clockSql = d.clockNowSql()
                val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
                val results =
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = "drop-table",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DROP,
                    ) {
                        namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_table t
                              JOIN hog_table_version tv
                                ON tv.catalog_id = t.catalog_id
                               AND tv.table_id = t.table_id
                               AND tv.end_snapshot IS NULL
                             WHERE t.catalog_id = :cid
                               AND t.table_id = :tid
                               AND t.dropped_snapshot IS NULL
                               AND t.table_uuid = :tuuid
                               AND tv.namespace_id = :nsId
                               AND tv.name = :tname
                            """,
                            mapOf(
                                "cid" to cid,
                                "tid" to t.tableId,
                                "tuuid" to d.bindUuid(t.tableUuid),
                                "nsId" to ns.namespaceId,
                                "tname" to t.name,
                            ),
                        ) { HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'") }

                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }

                        emitInsertSnapshot(this, cid, clockSql, author, message)

                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, :tid)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.TABLE_DROPPED.wire, "tid" to t.tableId),
                        )

                        emitMarkTableDropped(this, cid, t.tableId, headSql)

                        query(
                            "SELECT last_snapshot_id, schema_version FROM hog_catalog WHERE catalog_id = :cid",
                            mapOf("cid" to cid),
                        )
                    }
                val rb = results.last().firstRow()!!
                CommitResult(
                    snapshotId = rb.long("last_snapshot_id"),
                    schemaVersion = rb.long("schema_version"),
                ).withDroppedObjectUuid(t.tableUuid)
            }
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
        Audit.audited(
            "table_truncate",
            catalog,
            "$namespace.$table",
            detail = { "snapshot=${it.snapshotId}" },
            actor = { author },
            message = { message },
        ) {
            requireOperationMetadata(author, message)
            db.inOperation(catalog, "truncate table") {
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val d = db.dialect
                val (ns, t) =
                    reader.resolveTableAt(
                        catalog = catalog,
                        catalogId = cid,
                        namespace = namespace,
                        table = table,
                        snapshot = cat.headSnapshotId,
                        headRead = true,
                        namespaceFence = namespaceFence,
                    )
                namespaceFence?.check(ns)
                if (t.tableUuid != expectedTableUuid) {
                    throw HoglakeException.TableRecreated(
                        "table '${ns.name}.${t.name}' no longer has the expected UUID: it was " +
                            "recreated; re-read it before retrying",
                        table = "${ns.name}.${t.name}",
                        expectedTableUuid = expectedTableUuid,
                        currentTableUuid = t.tableUuid,
                    )
                }

                val clockSql = d.clockNowSql()
                val headSql = "(SELECT last_snapshot_id FROM hog_catalog WHERE catalog_id = :cid)"
                val results =
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = "truncate-table",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DDL,
                    ) {
                        namespaceFence?.let { MetadataDbFences.addNamespaceFence(this, d, cid, it) }
                        expectOne(
                            """
                            SELECT COUNT(*) FROM hog_table t
                              JOIN hog_table_version tv
                                ON tv.catalog_id = t.catalog_id
                               AND tv.table_id = t.table_id
                               AND tv.end_snapshot IS NULL
                             WHERE t.catalog_id = :cid
                               AND t.table_id = :tid
                               AND t.dropped_snapshot IS NULL
                               AND t.table_uuid = :tuuid
                               AND tv.namespace_id = :nsId
                               AND tv.name = :tname
                            """,
                            mapOf(
                                "cid" to cid,
                                "tid" to t.tableId,
                                "tuuid" to d.bindUuid(expectedTableUuid),
                                "nsId" to ns.namespaceId,
                                "tname" to t.name,
                            ),
                        ) { HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'") }

                        affectOne(
                            """
                            UPDATE hog_catalog
                               SET last_snapshot_id = last_snapshot_id + 1,
                                   schema_version = schema_version + 1
                             WHERE catalog_id = :cid
                            """,
                            mapOf("cid" to cid),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }

                        emitInsertSnapshot(this, cid, clockSql, author, message)

                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, :tid)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.TABLE_ALTERED.wire, "tid" to t.tableId),
                        )
                        execute(
                            """
                            INSERT INTO hog_snapshot_change (catalog_id, snapshot_id, kind, object_id)
                            VALUES (:cid, $headSql, :kind, :tid)
                            """,
                            mapOf("cid" to cid, "kind" to ChangeKind.TABLE_DELETED_FROM.wire, "tid" to t.tableId),
                        )

                        execute(
                            """
                            UPDATE hog_delete_file
                               SET end_snapshot = $headSql
                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "tid" to t.tableId),
                        )
                        execute(
                            """
                            UPDATE hog_data_file
                               SET end_snapshot = $headSql
                             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
                            """,
                            mapOf("cid" to cid, "tid" to t.tableId),
                        )
                        execute(
                            """
                            UPDATE hog_table_stats
                               SET record_count = 0, file_size_bytes = 0
                             WHERE catalog_id = :cid AND table_id = :tid
                            """,
                            mapOf("cid" to cid, "tid" to t.tableId),
                        )

                        query(
                            "SELECT last_snapshot_id, schema_version FROM hog_catalog WHERE catalog_id = :cid",
                            mapOf("cid" to cid),
                        )
                    }
                val rb = results.last().firstRow()!!
                CommitResult(snapshotId = rb.long("last_snapshot_id"), schemaVersion = rb.long("schema_version"))
            }
        }

    // ---- files, partition values, stats, changefeed ------------------------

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
        db.inOperation(catalog, "list files") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val pinned = snapshot != null || atTimestamp != null
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val (ns, t) =
                reader.resolveTableAt(
                    catalog = catalog,
                    catalogId = cid,
                    namespace = namespace,
                    table = table,
                    snapshot = at,
                    headRead = !pinned,
                    namespaceFence = namespaceFence,
                )
            if (partitionFilter.isNotEmpty()) {
                val arity = reader.loadPartitionSpecAt(catalog, cid, t.tableId, at)?.fields?.size ?: 0
                val bad = partitionFilter.keys.firstOrNull { it < 0 || it >= arity }
                if (bad != null) {
                    throw HoglakeException.Validation(
                        "partition key_index $bad is out of range for table " +
                            "'${ns.name}.${t.name}' ($arity partition keys)",
                    )
                }
            }

            val params = LinkedHashMap<String, Any?>()
            params["cid"] = cid
            params["tid"] = t.tableId
            params["at"] = at
            val filterSql =
                partitionFilter.entries.mapIndexed { i, (ki, value) ->
                    params["fki$i"] = ki
                    params["fval$i"] = value
                    """
                    AND EXISTS (
                        SELECT 1 FROM hog_file_partition_value pv
                         WHERE pv.catalog_id = f.catalog_id
                           AND pv.data_file_id = f.data_file_id
                           AND pv.key_index = :fki$i
                           AND pv.value = :fval$i
                    )
                    """.trimIndent()
                }.joinToString("\n")
            val dir = if (desc) "DESC" else "ASC"
            val orderSql =
                if (sort != null) {
                    "ORDER BY f.${sort.sql} $dir, f.data_file_id ASC"
                } else {
                    "ORDER BY f.row_id_start ASC, f.data_file_id ASC"
                }
            val limitSql =
                if (limit != null) {
                    params["limit"] = limit.toLong()
                    params["offset"] = offset.toLong()
                    "LIMIT :limit OFFSET :offset"
                } else if (offset > 0) {
                    params["offset"] = offset.toLong()
                    "LIMIT 2147483647 OFFSET :offset"
                } else {
                    ""
                }

            val rows =
                db.query(
                    catalog,
                    """
                    SELECT f.data_file_id, f.table_id, f.path, f.file_format, f.record_count,
                           f.file_size_bytes, f.footer_size, f.row_id_start, f.stats_state,
                           f.begin_snapshot, f.spec_id, f.explicit_row_ids, f.missing_field_ids,
                           f.prefix_quarantined
                      FROM hog_data_file f
                     WHERE f.catalog_id = :cid
                       AND f.table_id = :tid
                       AND f.begin_snapshot <= :at
                       AND (f.end_snapshot IS NULL OR f.end_snapshot > :at)
                       $filterSql
                     $orderSql
                     $limitSql
                    """,
                    params,
                ).rows
            if (pinned) recheckRetainedFloor(catalog, cid, at)
            if (rows.isEmpty()) return@inOperation emptyList()

            val partitionedIds =
                rows.mapNotNull { r -> if (r.longOrNull("spec_id") != null) r.long("data_file_id") else null }
            val pvsByFile = reader.loadPartitionValues(catalog, cid, partitionedIds)
            val trustedPrefix = trustedDataPathForRead(catalog, cat)
            val files =
                filterUnderTrustedPrefix(
                    catalog,
                    trustedPrefix,
                    "list_files",
                    rows.map {
                            r ->
                        mapDataFile(r, pvsByFile)
                    },
                ) {
                    listOf(it.path)
                }
            val result = attachOrderingBounds(catalog, cid, t.tableId, at, files)
            if (pinned) recheckRetainedFloor(catalog, cid, at)
            result
        }

    override fun partitionValues(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long?,
        atTimestamp: Instant?,
        namespaceFence: NamespaceFence?,
    ): PartitionValues =
        db.inOperation(catalog, "partition values") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val pinned = snapshot != null || atTimestamp != null
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val (_, t) =
                reader.resolveTableAt(
                    catalog = catalog,
                    catalogId = cid,
                    namespace = namespace,
                    table = table,
                    snapshot = at,
                    headRead = !pinned,
                    namespaceFence = namespaceFence,
                )
            val spec =
                reader.loadPartitionSpecAt(catalog, cid, t.tableId, at)
                    ?: return@inOperation PartitionValues(-1, emptyList())
            val cap = PartitionValues.PARTITION_VALUES_CAP
            val fields =
                spec.fields.mapIndexed { keyIndex, field ->
                    val values =
                        db.query(
                            catalog,
                            """
                            SELECT pv.value
                              FROM hog_data_file f
                              JOIN hog_file_partition_value pv
                                ON pv.catalog_id = f.catalog_id
                               AND pv.data_file_id = f.data_file_id
                               AND pv.key_index = :ki
                             WHERE f.catalog_id = :cid
                               AND f.table_id = :tid
                               AND f.begin_snapshot <= :at
                               AND (f.end_snapshot IS NULL OR f.end_snapshot > :at)
                             GROUP BY pv.value
                             ORDER BY COUNT(*) DESC, pv.value ASC
                             LIMIT :limit
                            """,
                            mapOf(
                                "cid" to cid,
                                "tid" to t.tableId,
                                "at" to at,
                                "ki" to keyIndex,
                                "limit" to (cap + 1).toLong(),
                            ),
                        ).rows.map { it.stringOrNull("value") }
                    PartitionFieldValues(
                        sourceFieldId = field.sourceFieldId,
                        transform = field.transform,
                        transformParam = field.transformParam,
                        values = values.take(cap),
                        truncated = values.size > cap,
                    )
                }
            if (pinned) recheckRetainedFloor(catalog, cid, at)
            PartitionValues(spec.specId, fields)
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
        db.inOperation(catalog, "file stats") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val pinned = snapshot != null || atTimestamp != null
            val (_, at) = reader.resolveAt(catalog, snapshot, atTimestamp)
            val (ns, t) =
                reader.resolveTableAt(
                    catalog = catalog,
                    catalogId = cid,
                    namespace = namespace,
                    table = table,
                    snapshot = at,
                    headRead = !pinned,
                    namespaceFence = namespaceFence,
                )
            val fileRow =
                db.query(
                    catalog,
                    """
                    SELECT stats_state
                      FROM hog_data_file
                     WHERE catalog_id = :cid
                       AND table_id = :tid
                       AND data_file_id = :fid
                       AND begin_snapshot <= :at
                       AND (end_snapshot IS NULL OR end_snapshot > :at)
                    """,
                    mapOf("cid" to cid, "tid" to t.tableId, "fid" to fileId, "at" to at),
                ).firstRow()
                    ?: throw HoglakeException.NotFound(
                        "data file $fileId of table '${ns.name}.${t.name}' in catalog '$catalog' at snapshot $at",
                    )
            val statsState = StatsState.fromWire(fileRow.string("stats_state"))
            if (statsState != StatsState.PROVIDED) {
                if (pinned) recheckRetainedFloor(catalog, cid, at)
                return@inOperation FileStats(fileId, statsState, emptyList())
            }
            val byFieldId = columnsByFieldId(reader.loadColumnsAt(catalog, cid, t.tableId, at))
            val statRows =
                db.query(
                    catalog,
                    """
                    SELECT field_id, value_count, null_count, nan_count, size_bytes, lower_bound, upper_bound
                      FROM hog_file_column_stats
                     WHERE catalog_id = :cid AND data_file_id = :fid
                     ORDER BY field_id ASC
                    """,
                    mapOf("cid" to cid, "fid" to fileId),
                ).rows
            if (pinned) recheckRetainedFloor(catalog, cid, at)
            val resolved =
                statRows.mapNotNull { r ->
                    val fieldId = r.long("field_id")
                    val (path, col) = byFieldId[fieldId] ?: return@mapNotNull null
                    FileColumnStats(
                        fieldId = fieldId,
                        name = col.def.name,
                        path = path,
                        type = col.def.type,
                        typeParams = col.def.typeParams,
                        stats =
                            ColumnStats(
                                fieldId = fieldId,
                                valueCount = r.long("value_count"),
                                nullCount = r.long("null_count"),
                                nanCount = r.longOrNull("nan_count"),
                                sizeBytes = r.longOrNull("size_bytes"),
                                lowerBound = r.bytesOrNull("lower_bound"),
                                upperBound = r.bytesOrNull("upper_bound"),
                            ),
                    )
                }
            FileStats(fileId, statsState, resolved)
        }

    override fun changes(
        catalog: String,
        namespace: String,
        table: String,
        fromSnapshot: Long,
        toSnapshot: Long?,
        namespaceFence: NamespaceFence?,
    ): ChangesPlan =
        db.inOperation(catalog, "changes") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val to = toSnapshot ?: cat.headSnapshotId
            if (to < 0) throw HoglakeException.Validation("to_snapshot must be >= 0, got $to")
            if (to > cat.headSnapshotId) {
                throw HoglakeException.Validation("to_snapshot $to is ahead of catalog head ${cat.headSnapshotId}")
            }
            if (fromSnapshot < 0) throw HoglakeException.Validation("from_snapshot must be >= 0, got $fromSnapshot")
            if (fromSnapshot > to) {
                throw HoglakeException.Validation("from_snapshot $fromSnapshot is beyond to_snapshot $to")
            }
            if (fromSnapshot < cat.earliestSnapshotId - 1) {
                throw HoglakeException.Expired(
                    "from_snapshot $fromSnapshot reaches below the expiry floor " +
                        "(earliest retained snapshot is ${cat.earliestSnapshotId}" +
                        "${cat.reachedAtSuffix()}): part of the range is gone; reconcile by re-reading " +
                        "from a full scan at a retained snapshot instead of consuming this feed",
                )
            }
            val (ns, t) =
                reader.resolveTableAt(
                    catalog = catalog,
                    catalogId = cid,
                    namespace = namespace,
                    table = table,
                    snapshot = to,
                    headRead = toSnapshot == null,
                    namespaceFence = namespaceFence,
                )

            val batch =
                db.readBatch(catalog) {
                    query(
                        "SELECT earliest_snapshot_id, earliest_snapshot_time FROM hog_catalog WHERE catalog_id = :cid",
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT c.snapshot_id
                          FROM hog_snapshot_change c
                         WHERE c.catalog_id = :cid
                           AND c.object_id = :tid
                           AND c.snapshot_id > :fromSnap
                           AND c.snapshot_id <= :toSnap
                           AND (
                               c.kind = 'table_replaced'
                               OR (
                                   c.kind = 'table_deleted_from'
                                   AND EXISTS (
                                       SELECT 1 FROM hog_snapshot_change ddl
                                        WHERE ddl.catalog_id = c.catalog_id
                                          AND ddl.object_id = c.object_id
                                          AND ddl.snapshot_id = c.snapshot_id
                                          AND ddl.kind = 'table_altered'
                                   )
                               )
                           )
                         ORDER BY c.snapshot_id ASC
                         LIMIT 1
                        """,
                        mapOf("cid" to cid, "tid" to t.tableId, "fromSnap" to fromSnapshot, "toSnap" to to),
                    )
                    query(
                        """
                        SELECT f.data_file_id, f.table_id, f.path, f.file_format, f.record_count,
                               f.file_size_bytes, f.footer_size, f.row_id_start, f.stats_state,
                               f.begin_snapshot, f.spec_id, f.explicit_row_ids, f.missing_field_ids,
                               f.prefix_quarantined
                          FROM hog_data_file f
                         WHERE f.catalog_id = :cid
                           AND f.table_id = :tid
                           AND f.begin_snapshot > :fromSnap
                           AND f.begin_snapshot <= :toSnap
                           AND NOT EXISTS (
                               SELECT 1 FROM hog_snapshot_change c
                                WHERE c.catalog_id = f.catalog_id
                                  AND c.object_id = f.table_id
                                  AND c.snapshot_id = f.begin_snapshot
                                  AND c.kind = 'table_compacted'
                           )
                         ORDER BY f.begin_snapshot ASC, f.row_id_start ASC, f.data_file_id ASC
                        """,
                        mapOf("cid" to cid, "tid" to t.tableId, "fromSnap" to fromSnapshot, "toSnap" to to),
                    )
                    query(
                        """
                        SELECT delete_file_id, data_file_id, path, file_format, delete_count,
                               file_size_bytes, begin_snapshot
                          FROM hog_delete_file
                         WHERE catalog_id = :cid
                           AND table_id = :tid
                           AND begin_snapshot > :fromSnap
                           AND begin_snapshot <= :toSnap
                         ORDER BY begin_snapshot ASC, delete_file_id ASC
                        """,
                        mapOf("cid" to cid, "tid" to t.tableId, "fromSnap" to fromSnapshot, "toSnap" to to),
                    )
                }

            val floor = batch[0].firstRow()!!.long("earliest_snapshot_id")
            if (fromSnapshot < floor - 1) {
                throw HoglakeException.Expired(
                    "from_snapshot $fromSnapshot reaches below the expiry floor (earliest retained snapshot is $floor)",
                )
            }
            batch[1].firstRow()?.long("snapshot_id")?.let { truncSnap ->
                throw HoglakeException.ReconciliationRequired(
                    "table '${ns.name}.${t.name}' was truncated or replaced at snapshot $truncSnap; " +
                        "changefeed window ($fromSnapshot, $to] cannot represent this deletion. " +
                        "Reconcile the destination from a full snapshot before advancing its checkpoint.",
                )
            }
            val fileRows = batch[2].rows
            val partitionedIds =
                fileRows.mapNotNull { r -> if (r.longOrNull("spec_id") != null) r.long("data_file_id") else null }
            val pvsByFile = reader.loadPartitionValues(catalog, cid, partitionedIds)
            val rawFiles = fileRows.map { r -> mapDataFile(r, pvsByFile) }
            val rawDeleteFiles =
                batch[3].rows.map { r ->
                    DeleteFile(
                        deleteFileId = r.long("delete_file_id"),
                        dataFileId = r.long("data_file_id"),
                        path = r.string("path"),
                        fileFormat = r.string("file_format"),
                        deleteCount = r.long("delete_count"),
                        fileSizeBytes = r.long("file_size_bytes"),
                        beginSnapshot = r.long("begin_snapshot"),
                    )
                }
            val trustedPrefix = trustedDataPathForRead(catalog, cat)
            val files = filterUnderTrustedPrefix(catalog, trustedPrefix, "changes", rawFiles) { listOf(it.path) }
            val deleteFiles =
                filterUnderTrustedPrefix(catalog, trustedPrefix, "changes", rawDeleteFiles) { listOf(it.path) }
            val withheld = (rawFiles.size - files.size) + (rawDeleteFiles.size - deleteFiles.size)
            if (withheld > 0) {
                throw HoglakeException.ReconciliationRequired(
                    "table '${ns.name}.${t.name}': changefeed window ($fromSnapshot, $to] holds $withheld " +
                        "file or deletion vector row(s) whose path lies outside the catalog's data_path; they " +
                        "are withheld, so the window cannot be served complete. Reconcile the destination from " +
                        "a full snapshot before advancing its checkpoint, and have an operator repair the rows",
                )
            }
            ChangesPlan(
                tableUuid = t.tableUuid,
                fromSnapshot = fromSnapshot,
                toSnapshot = to,
                files = files,
                deleteFiles = deleteFiles,
            )
        }

    // ---- snapshots ---------------------------------------------------------

    override fun resolveSnapshot(
        catalog: String,
        atTimestamp: Instant,
    ): SnapshotResolution =
        db.inOperation(catalog, "resolve snapshot") {
            val (cat, snapId) = reader.resolveAt(catalog, snapshot = null, atTimestamp = atTimestamp)
            val row =
                db.query(
                    catalog,
                    """
                    SELECT snapshot_time FROM hog_snapshot
                     WHERE catalog_id = :cid AND snapshot_id = :sid
                    """,
                    mapOf("cid" to cat.catalogId, "sid" to snapId),
                ).firstRow() ?: throw HoglakeException.NotFound("snapshot $snapId in catalog '$catalog'")
            SnapshotResolution(snapshotId = snapId, snapshotTime = row.instant("snapshot_time"))
        }

    override fun listSnapshots(
        catalog: String,
        after: Long,
        limit: Int,
        before: Long?,
    ): Pair<List<Snapshot>, Boolean> {
        if (limit < 1) throw HoglakeException.Validation("limit must be >= 1, got $limit")
        if (before != null && after != 0L) {
            throw HoglakeException.Validation(
                "'before' and a non-zero 'after' are mutually exclusive; supply at most one cursor",
            )
        }
        return db.inOperation(catalog, "list snapshots") {
            val cat = reader.requireCatalog(catalog)
            val cid = cat.catalogId
            val raw =
                if (before != null) {
                    db.query(
                        catalog,
                        """
                        SELECT snapshot_id, snapshot_time, schema_version, author, commit_message
                          FROM hog_snapshot
                         WHERE catalog_id = :cid AND snapshot_id < :before
                         ORDER BY snapshot_id DESC
                         LIMIT :limit
                        """,
                        mapOf("cid" to cid, "before" to before, "limit" to (limit + 1).toLong()),
                    ).rows
                } else {
                    db.query(
                        catalog,
                        """
                        SELECT snapshot_id, snapshot_time, schema_version, author, commit_message
                          FROM hog_snapshot
                         WHERE catalog_id = :cid AND snapshot_id > :after
                         ORDER BY snapshot_id ASC
                         LIMIT :limit
                        """,
                        mapOf("cid" to cid, "after" to after, "limit" to (limit + 1).toLong()),
                    ).rows
                }
            val hasMore = raw.size > limit
            val pageRows = raw.take(limit)
            if (pageRows.isEmpty()) return@inOperation emptyList<Snapshot>() to false
            val snapshots =
                pageRows.map { r ->
                    Snapshot(
                        snapshotId = r.long("snapshot_id"),
                        snapshotTime = r.instant("snapshot_time"),
                        schemaVersion = r.long("schema_version"),
                        author = r.stringOrNull("author"),
                        message = r.stringOrNull("commit_message"),
                    )
                }
            val minId = minOf(snapshots.first().snapshotId, snapshots.last().snapshotId)
            val maxId = maxOf(snapshots.first().snapshotId, snapshots.last().snapshotId)
            val changesBySnap =
                db.query(
                    catalog,
                    """
                    SELECT snapshot_id, kind, object_id
                      FROM hog_snapshot_change
                     WHERE catalog_id = :cid AND snapshot_id >= :minId AND snapshot_id <= :maxId
                     ORDER BY snapshot_id ASC, kind ASC, object_id ASC
                    """,
                    mapOf("cid" to cid, "minId" to minId, "maxId" to maxId),
                ).rows.groupBy({ it.long("snapshot_id") }) { r ->
                    SnapshotChange(
                        kind = ChangeKind.fromWire(r.string("kind")),
                        objectId = r.long("object_id"),
                    )
                }
            snapshots.map { s -> s.copy(changes = changesBySnap[s.snapshotId].orEmpty()) } to hasMore
        }
    }

    // ---- commits, scan, offsets (delegated) --------------------------------

    override fun commit(
        catalog: String,
        request: CommitRequest,
        userAgent: String?,
        allowedAppendTableUuids: Set<String>?,
        namespaceFence: NamespaceFence?,
        namespaceFences: Map<String, NamespaceFence>,
    ): CommitResult =
        commits.commit(
            catalog = catalog,
            request = request,
            userAgent = userAgent,
            allowedAppendTableUuids = allowedAppendTableUuids,
            namespaceFence = namespaceFence,
            namespaceFences = namespaceFences,
        )

    override fun receipt(
        catalog: String,
        operation: UUID,
    ): CommitResult = commits.receipt(catalog, operation)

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
        db.inOperation(catalog, "plan scan") {
            val cat = reader.requireCatalog(catalog)
            val trustedPrefix = trustedDataPathForRead(catalog, cat)
            val files =
                scan.planScan(
                    catalog = catalog,
                    namespace = namespace,
                    table = table,
                    snapshot = snapshot,
                    atTimestamp = atTimestamp,
                    columnStats = columnStats,
                    splitOffsets = splitOffsets,
                    validateFiles = null,
                    pageable = pageable,
                    expectedTableUuid = expectedTableUuid,
                    maxFiles = maxFiles,
                    maxBytes = maxBytes,
                    namespaceFence = namespaceFence,
                )
            val admitted =
                if (trustedPrefix == null) {
                    files
                } else if (failOnOffPrefix) {
                    val prefix = StoragePrefix.of(trustedPrefix)
                    for (sf in files) {
                        val paths = listOfNotNull(sf.dataFile.path, sf.deleteFile?.path)
                        val outside = paths.firstOrNull { !prefix.admits(it) }
                        if (outside != null) {
                            Metrics.pathOutsideDataPath(catalog, "scan")
                            Audit.event(
                                "path_outside_data_path",
                                catalog,
                                outside,
                                outcome = "invariant_violation",
                                detail = "refused scoped scan: outside the catalog's data_path '$trustedPrefix'",
                            )
                            throw HoglakeException.Forbidden("access denied")
                        }
                    }
                    files
                } else {
                    filterUnderTrustedPrefix(catalog, trustedPrefix, "scan", files) { sf ->
                        listOfNotNull(sf.dataFile.path, sf.deleteFile?.path)
                    }
                }
            validateFiles?.invoke(admitted)
            admitted
        }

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
    ): ScanPage =
        db.inOperation(catalog, "plan scan page") {
            val cat = reader.requireCatalog(catalog)
            val trustedPrefix = trustedDataPathForRead(catalog, cat)
            val page =
                scan.planScanPage(
                    catalog = catalog,
                    namespace = namespace,
                    table = table,
                    snapshot = snapshot,
                    atTimestamp = atTimestamp,
                    columnStats = columnStats,
                    splitOffsets = splitOffsets,
                    paging = paging,
                    partitionFilter = partitionFilter,
                    minBeginSnapshot = minBeginSnapshot,
                    namespaceFence = namespaceFence,
                )
            if (trustedPrefix == null) {
                page
            } else {
                val filtered =
                    filterUnderTrustedPrefix(catalog, trustedPrefix, "scan", page.files) { sf ->
                        listOfNotNull(sf.dataFile.path, sf.deleteFile?.path)
                    }
                page.copy(files = filtered)
            }
        }

    override fun listConsumers(catalog: String): List<ConsumerTableOffset> = offsets.listAll(catalog)

    override fun listOffsets(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset> = offsets.list(catalog, consumerId)

    override fun getOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
    ): ConsumerOffset =
        offsets.find(catalog, consumerId, tableUuid)
            ?: throw HoglakeException.NotFound(
                "no offset for consumer '$consumerId' on table $tableUuid in catalog '$catalog'",
            )

    override fun commitOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
        snapshotId: Long,
    ): ConsumerOffset =
        Audit.audited(
            "offset_commit",
            catalog,
            "$consumerId/$tableUuid",
            detail = { "snapshot=$snapshotId" },
        ) {
            db.inOperation(catalog, "commit offset") {
                val cat = reader.requireCatalog(catalog)
                if (snapshotId < 0 || snapshotId > cat.headSnapshotId) {
                    throw HoglakeException.Validation(
                        "snapshot $snapshotId out of range [0, ${cat.headSnapshotId}]",
                    )
                }
                if (snapshotId < cat.earliestSnapshotId) {
                    throw HoglakeException.Expired(
                        "cannot commit offset at snapshot $snapshotId: it is below the " +
                            "expiry floor (earliest retained snapshot is " +
                            "${cat.earliestSnapshotId}${cat.reachedAtSuffix()}); " +
                            "reconcile from a full scan at a retained snapshot",
                    )
                }
                val known =
                    db.query(
                        catalog,
                        "SELECT 1 FROM hog_table WHERE catalog_id = :cid AND table_uuid = :tuuid",
                        mapOf("cid" to cat.catalogId, "tuuid" to db.dialect.bindUuid(tableUuid)),
                    ).firstRow() != null
                if (!known) {
                    throw HoglakeException.Validation("unknown table_uuid $tableUuid in catalog '$catalog'")
                }
                offsets.upsertAndReleaseAncestors(
                    catalog = catalog,
                    consumerId = consumerId,
                    tableUuid = tableUuid,
                    snapshotId = snapshotId,
                    requireRetainedFloor = true,
                    onExpired = {
                        HoglakeException.Expired(
                            "cannot commit offset at snapshot $snapshotId: it is below the " +
                                "expiry floor; reconcile from a full scan at a retained snapshot",
                        )
                    },
                    onRegression = {
                        HoglakeException.OffsetRegression(
                            "cannot commit offset at snapshot $snapshotId for consumer '$consumerId' on " +
                                "table $tableUuid: stored offset is already ahead",
                        )
                    },
                )
            }
        }

    // ---- helpers -----------------------------------------------------------

    private data class FileAggregate(
        val recordCount: Long,
        val fileCount: Long,
        val fileSizeBytes: Long,
    )

    private data class SampledTotals(
        val recordCount: Long,
        val fileCount: Long,
        val fileSizeBytes: Long,
        val snapshotId: Long,
        val asOf: Instant,
    )

    private fun aggregateFilesAt(
        catalog: String,
        cid: Long,
        tableId: Long,
        at: Long,
    ): FileAggregate {
        val r =
            db.query(
                catalog,
                """
                SELECT COALESCE(SUM(record_count), 0) AS rc,
                       COUNT(*) AS fc,
                       COALESCE(SUM(file_size_bytes), 0) AS bytes
                  FROM hog_data_file
                 WHERE catalog_id = :cid
                   AND table_id = :tid
                   AND begin_snapshot <= :at
                   AND (end_snapshot IS NULL OR end_snapshot > :at)
                """,
                mapOf("cid" to cid, "tid" to tableId, "at" to at),
            ).firstRow()!!
        return FileAggregate(r.long("rc"), r.long("fc"), r.long("bytes"))
    }

    private fun readSampledTotals(
        catalog: String,
        cid: Long,
        tableId: Long,
        createdSnapshot: Long,
    ): SampledTotals? {
        if (db.dialect.engine != DbEngine.POSTGRES) return null
        val row =
            db.query(
                catalog,
                TierTotalsRepo.PER_TABLE_SQL,
                mapOf("catalogId" to cid, "tableId" to tableId),
            ).firstRow() ?: return null
        val publishedGen = row.long("published_generation")
        val measuresGen = row.long("measures_generation")
        val measured = measuresGen == publishedGen
        val sample = MaintenanceSummarySampler.sampleFrom(row.stringOrNull("sample")) ?: return null
        if (!measured || createdSnapshot > sample.snapshotId) return null
        return SampledTotals(
            recordCount = row.long("record_count"),
            fileCount = row.long("file_count"),
            fileSizeBytes = row.long("file_size_bytes"),
            snapshotId = sample.snapshotId,
            asOf = sample.startedAt,
        )
    }

    private fun attachOrderingBounds(
        catalog: String,
        cid: Long,
        tableId: Long,
        at: Long,
        files: List<DataFile>,
    ): List<DataFile> {
        val leading =
            reader.loadSortSpecAt(catalog, cid, tableId, at)?.fields?.firstOrNull()
                ?: return files.map { f ->
                    val bounds =
                        if (f.recordCount <= 0L) {
                            null
                        } else {
                            FileOrderingBounds.RowIds(
                                lower = f.rowIdStart,
                                upper = if (f.explicitRowIds) null else f.rowIdStart + f.recordCount - 1,
                            )
                        }
                    f.copy(orderingBounds = bounds)
                }
        val (path, column) =
            columnsByFieldId(reader.loadColumnsAt(catalog, cid, tableId, at))[leading.sourceFieldId]
                ?: return files
        val statsByFile = HashMap<Long, ColumnStats>()
        for (chunk in files.map { it.dataFileId }.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 2) {
                    put("cid", cid)
                    put("fieldId", leading.sourceFieldId)
                    chunk.forEachIndexed { i, id -> put("f$i", id) }
                }
            val ph = chunk.indices.joinToString(", ") { ":f$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT data_file_id, value_count, null_count, nan_count, size_bytes, lower_bound, upper_bound
                      FROM hog_file_column_stats
                     WHERE catalog_id = :cid AND field_id = :fieldId AND data_file_id IN ($ph)
                    """,
                    params,
                ).rows
            for (r in rows) {
                statsByFile[r.long("data_file_id")] =
                    ColumnStats(
                        fieldId = leading.sourceFieldId,
                        valueCount = r.long("value_count"),
                        nullCount = r.long("null_count"),
                        nanCount = r.longOrNull("nan_count"),
                        sizeBytes = r.longOrNull("size_bytes"),
                        lowerBound = r.bytesOrNull("lower_bound"),
                        upperBound = r.bytesOrNull("upper_bound"),
                    )
            }
        }
        return files.map { f ->
            val st = statsByFile[f.dataFileId] ?: return@map f
            f.copy(
                orderingBounds =
                    FileOrderingBounds.SortKey(
                        FileColumnStats(
                            fieldId = leading.sourceFieldId,
                            name = column.def.name,
                            path = path,
                            type = column.def.type,
                            typeParams = column.def.typeParams,
                            stats = st,
                        ),
                    ),
            )
        }
    }

    private fun mapDataFile(
        r: MetadataRow,
        pvsByFile: Map<Long, List<String?>>,
    ): DataFile {
        val fid = r.long("data_file_id")
        val specId = r.longOrNull("spec_id")
        return DataFile(
            dataFileId = fid,
            tableId = r.long("table_id"),
            path = r.string("path"),
            fileFormat = r.string("file_format"),
            recordCount = r.long("record_count"),
            fileSizeBytes = r.long("file_size_bytes"),
            footerSize = r.longOrNull("footer_size"),
            rowIdStart = r.long("row_id_start"),
            statsState = StatsState.fromWire(r.string("stats_state")),
            beginSnapshot = r.long("begin_snapshot"),
            specId = specId,
            partitionValues = if (specId != null) pvsByFile[fid].orEmpty() else null,
            explicitRowIds = r.bool("explicit_row_ids"),
        )
    }

    private data class LiveTableCandidate(
        val tableId: Long,
        val tableUuid: UUID,
        val name: String,
    )

    private data class LiveViewCandidate(
        val name: String,
    )

    private fun findLiveNamespacesFolded(
        catalog: String,
        cid: Long,
        name: String,
    ): List<NamespaceInfo> {
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT namespace_id, name, contained_field, contained_value, contained_org
              FROM hog_namespace
             WHERE catalog_id = :cid
               AND dropped = ${d.boolLit(false)}
               AND ${d.foldedEquals("name", "name")}
             ORDER BY (name = :name) DESC, name ASC
            """,
            mapOf("cid" to cid, "name" to name),
        ).rows.map(MetadataDbFences::mapNamespace)
    }

    private fun findLiveTablesFolded(
        catalog: String,
        cid: Long,
        namespaceId: Long,
        name: String,
    ): List<LiveTableCandidate> {
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT t.table_id, t.table_uuid, tv.name
              FROM hog_table t
              JOIN hog_table_version tv
                ON tv.catalog_id = t.catalog_id AND tv.table_id = t.table_id AND tv.end_snapshot IS NULL
             WHERE t.catalog_id = :cid
               AND tv.namespace_id = :nsId
               AND t.dropped_snapshot IS NULL
               AND ${d.foldedEquals("tv.name", "name")}
             ORDER BY (tv.name = :name) DESC, tv.name ASC
            """,
            mapOf("cid" to cid, "nsId" to namespaceId, "name" to name),
        ).rows.map { r ->
            LiveTableCandidate(r.long("table_id"), r.uuid("table_uuid"), r.string("name"))
        }
    }

    private fun findLiveViewsFolded(
        catalog: String,
        cid: Long,
        namespaceId: Long,
        name: String,
    ): List<LiveViewCandidate> {
        val d = db.dialect
        return db.query(
            catalog,
            """
            SELECT name
              FROM hog_view
             WHERE catalog_id = :cid
               AND namespace_id = :nsId
               AND end_snapshot IS NULL
               AND ${d.foldedEquals("name", "name")}
             ORDER BY (name = :name) DESC, name ASC
            """,
            mapOf("cid" to cid, "nsId" to namespaceId, "name" to name),
        ).rows.map { r -> LiveViewCandidate(r.string("name")) }
    }

    private fun columnsByFieldId(columns: List<Column>): Map<Long, Pair<String, Column>> {
        val out = LinkedHashMap<Long, Pair<String, Column>>()

        fun walk(
            cols: List<Column>,
            prefix: String,
        ) {
            for (c in cols) {
                val p = if (prefix.isEmpty()) c.def.name else "$prefix.${c.def.name}"
                out[c.fieldId] = p to c
                if (c.children.isNotEmpty()) walk(c.children, p)
            }
        }
        walk(columns, "")
        return out
    }

    private data class ScanWatermark(
        val fileId: Long,
        val removalId: Long,
    )

    private data class InitialContainmentGuard(
        val containedByName: Map<String, NamespaceContainment>,
        val uncontainedNames: Set<String>,
        val watchedHiveHeads: Set<Containment.HiveHead>,
    )

    private fun readScanWatermark(
        catalog: String,
        cid: Long,
    ): ScanWatermark {
        val batch =
            db.readBatch(catalog) {
                query("SELECT next_file_id FROM hog_catalog WHERE catalog_id = :cid", mapOf("cid" to cid))
                query(
                    "SELECT COALESCE(MAX(removal_id), 0) AS max_id FROM hog_file_removal WHERE catalog_id = :cid",
                    mapOf("cid" to cid),
                )
            }
        return ScanWatermark(
            fileId = batch[0].firstRow()!!.long("next_file_id"),
            removalId = batch[1].firstRow()!!.long("max_id"),
        )
    }

    private fun requireNeverHeld(
        catalog: String,
        cid: Long,
        ns: NamespaceInfo,
    ) {
        if (everHeld(catalog, cid, ns.namespaceId)) {
            throw HoglakeException.CommitConflict(
                "namespace '${ns.name}' has held tables or views and cannot be marked contained",
            )
        }
    }

    private fun everHeld(
        catalog: String,
        cid: Long,
        nsId: Long,
    ): Boolean {
        val row =
            db.query(
                catalog,
                """
                SELECT (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_table_version WHERE catalog_id = :cid AND namespace_id = :nsId
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_view WHERE catalog_id = :cid AND namespace_id = :nsId
                    ) THEN 1 ELSE 0 END
                ) AS held
                """,
                mapOf("cid" to cid, "nsId" to nsId),
            ).firstRow()!!
        return row.long("held") > 0L
    }

    private fun emitNeverHeldGuard(
        tx: MetadataTxBuilder,
        cid: Long,
        nsId: Long,
        onFailure: () -> HoglakeException,
    ) {
        tx.expectZero(
            """
            SELECT (
                SELECT CASE WHEN EXISTS (
                    SELECT 1 FROM hog_table_version WHERE catalog_id = :cid AND namespace_id = :nsId
                ) THEN 1 ELSE 0 END
            ) + (
                SELECT CASE WHEN EXISTS (
                    SELECT 1 FROM hog_view WHERE catalog_id = :cid AND namespace_id = :nsId
                ) THEN 1 ELSE 0 END
            )
            """,
            mapOf("cid" to cid, "nsId" to nsId),
            onFailure = onFailure,
        )
    }

    private fun requireOrgMarkReplaceable(
        catalog: String,
        cid: Long,
        dataPath: String,
        ns: NamespaceInfo,
        current: NamespaceContainment,
        from: ScanWatermark?,
    ) {
        if (everHeld(catalog, cid, ns.namespaceId)) {
            throw HoglakeException.CommitConflict(
                "namespace '${ns.name}' carries an org mark and has held a table or view; " +
                    "drop the namespace instead of changing its containment",
            )
        }
        foreignFileUnderPrefix(catalog, cid, dataPath, ns.name, current, from)?.let { path ->
            throw HoglakeException.CommitConflict(
                "namespace '${ns.name}' carries an org mark whose prefix already contains tracked path '$path'; " +
                    "drop the namespace instead of changing its containment",
            )
        }
    }

    private fun foreignFileUnderPrefix(
        catalog: String,
        cid: Long,
        dataPath: String,
        namespace: String,
        containment: NamespaceContainment,
        from: ScanWatermark?,
    ): String? {
        val root = dataPath.trimEnd('/') + "/"
        val prefix = Containment.namespaceRoot(dataPath, namespace, containment)
        val targets = mapOf(namespace to containment)

        if (db.dialect.engine == DbEngine.POSTGRES) {
            val spelled =
                if (containment.org == null) {
                    "^" + spelledAs("data") + "/" + spelledAs(namespace) + "/"
                } else {
                    "^" + spelledAs("org_id=${containment.org}") + "/" +
                        spelledAs("${containment.field}=${containment.value}") + "/"
                }
            val idFilterData = if (from != null) "AND data_file_id >= :fromFile" else ""
            val idFilterDel = if (from != null) "AND delete_file_id >= :fromFile" else ""
            val idFilterRem = if (from != null) "AND removal_id > :fromRem" else ""
            val match =
                "(starts_with(path, :prefix) OR (starts_with(path, :root) AND " +
                    "position('%' IN path) > 0 AND substr(path, length(:root) + 1) ~ :spelled))"
            val params =
                buildMap<String, Any?> {
                    put("cid", cid)
                    put("prefix", prefix)
                    put("root", root)
                    put("spelled", spelled)
                    if (from != null) {
                        put("fromFile", from.fileId)
                        put("fromRem", from.removalId)
                    }
                }
            val batch =
                db.readBatch(catalog) {
                    query(
                        "SELECT path FROM hog_data_file WHERE catalog_id = :cid $idFilterData AND $match LIMIT 1",
                        params,
                    )
                    query(
                        "SELECT path FROM hog_delete_file WHERE catalog_id = :cid $idFilterDel AND $match LIMIT 1",
                        params,
                    )
                    query(
                        "SELECT path FROM hog_upload WHERE catalog_id = :cid AND state = 'active' AND $match LIMIT 1",
                        params,
                    )
                    query(
                        "SELECT path FROM hog_file_removal " +
                            "WHERE catalog_id = :cid AND drained_at IS NULL $idFilterRem AND $match LIMIT 1",
                        params,
                    )
                }
            return batch.firstNotNullOfOrNull { it.firstRow()?.string("path") }
        }

        // SQLite: index-selective range scan on literal prefix plus bounded percent-escaped probe.
        val prefixEnd = pastPrefix(prefix)
        val rootEnd = pastPrefix(root)
        val idFilterData = if (from != null) "AND data_file_id >= :fromFile" else ""
        val idFilterDel = if (from != null) "AND delete_file_id >= :fromFile" else ""
        val idFilterRem = if (from != null) "AND removal_id > :fromRem" else ""
        val literalParams =
            buildMap<String, Any?> {
                put("cid", cid)
                put("pLo", prefix)
                put("pHi", prefixEnd)
                if (from != null) {
                    put("fromFile", from.fileId)
                    put("fromRem", from.removalId)
                }
            }
        val literalBatch =
            db.readBatch(catalog) {
                query(
                    "SELECT path FROM hog_data_file " +
                        "WHERE catalog_id = :cid $idFilterData AND path >= :pLo AND path < :pHi LIMIT 1",
                    literalParams,
                )
                query(
                    "SELECT path FROM hog_delete_file " +
                        "WHERE catalog_id = :cid $idFilterDel AND path >= :pLo AND path < :pHi LIMIT 1",
                    literalParams,
                )
                query(
                    "SELECT path FROM hog_upload " +
                        "WHERE catalog_id = :cid AND state = 'active' AND path >= :pLo AND path < :pHi LIMIT 1",
                    literalParams,
                )
                query(
                    "SELECT path FROM hog_file_removal " +
                        "WHERE catalog_id = :cid AND drained_at IS NULL $idFilterRem " +
                        "AND path >= :pLo AND path < :pHi LIMIT 1",
                    literalParams,
                )
            }
        literalBatch.firstNotNullOfOrNull { it.firstRow()?.string("path") }?.let { return it }

        // Bounded percent-escaped spelling probe under root (paths containing '%').
        val escapedParams =
            buildMap<String, Any?> {
                put("cid", cid)
                put("rLo", root)
                put("rHi", rootEnd)
                put("lim", ESCAPED_PROBE_LIMIT)
                if (from != null) {
                    put("fromFile", from.fileId)
                    put("fromRem", from.removalId)
                }
            }
        val escapedBatch =
            db.readBatch(catalog) {
                query(
                    "SELECT path FROM hog_data_file " +
                        "WHERE catalog_id = :cid $idFilterData AND path >= :rLo AND path < :rHi " +
                        "AND instr(path, '%') > 0 LIMIT :lim",
                    escapedParams,
                )
                query(
                    "SELECT path FROM hog_delete_file " +
                        "WHERE catalog_id = :cid $idFilterDel AND path >= :rLo AND path < :rHi " +
                        "AND instr(path, '%') > 0 LIMIT :lim",
                    escapedParams,
                )
                query(
                    "SELECT path FROM hog_upload " +
                        "WHERE catalog_id = :cid AND state = 'active' AND path >= :rLo AND path < :rHi " +
                        "AND instr(path, '%') > 0 LIMIT :lim",
                    escapedParams,
                )
                query(
                    "SELECT path FROM hog_file_removal " +
                        "WHERE catalog_id = :cid AND drained_at IS NULL $idFilterRem " +
                        "AND path >= :rLo AND path < :rHi AND instr(path, '%') > 0 LIMIT :lim",
                    escapedParams,
                )
            }
        for (res in escapedBatch) {
            for (r in res.rows) {
                val p = r.string("path")
                if (pathMatchesContainment(dataPath, namespace, containment, targets, p)) {
                    return p
                }
            }
        }
        return null
    }

    private fun pathMatchesContainment(
        dataPath: String,
        namespace: String,
        containment: NamespaceContainment,
        targets: Map<String, NamespaceContainment>,
        path: String,
    ): Boolean =
        if (containment.org == null) {
            namespace in Containment.segments(dataPath, path) ||
                Containment.violation(dataPath, "__other__", path, targets) != null
        } else {
            Containment.HiveHead(containment.org, containment.field, containment.value) in
                Containment.hiveHeads(dataPath, path) ||
                Containment.violation(dataPath, "__other__", path, targets) != null
        }

    private fun emitPrefixFreeGuard(
        tx: MetadataTxBuilder,
        cid: Long,
        dataPath: String,
        namespace: String,
        containment: NamespaceContainment,
        watermark: ScanWatermark,
    ) {
        val root = dataPath.trimEnd('/') + "/"
        val prefix = Containment.namespaceRoot(dataPath, namespace, containment)
        val conflict = {
            HoglakeException.CommitConflict(
                "namespace '$namespace' prefix received a concurrent file, upload, or removal registration; retry",
            )
        }
        if (db.dialect.engine == DbEngine.POSTGRES) {
            val spelled =
                if (containment.org == null) {
                    "^" + spelledAs("data") + "/" + spelledAs(namespace) + "/"
                } else {
                    "^" + spelledAs("org_id=${containment.org}") + "/" +
                        spelledAs("${containment.field}=${containment.value}") + "/"
                }
            val match =
                "(starts_with(path, :prefix) OR (starts_with(path, :root) AND " +
                    "position('%' IN path) > 0 AND substr(path, length(:root) + 1) ~ :spelled))"
            val params =
                mapOf(
                    "cid" to cid,
                    "prefix" to prefix,
                    "root" to root,
                    "spelled" to spelled,
                    "fromFile" to watermark.fileId,
                    "fromRem" to watermark.removalId,
                )
            tx.expectZero(
                """
                SELECT (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_data_file
                         WHERE catalog_id = :cid AND data_file_id >= :fromFile AND $match
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_delete_file
                         WHERE catalog_id = :cid AND delete_file_id >= :fromFile AND $match
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_file_removal
                         WHERE catalog_id = :cid AND drained_at IS NULL AND removal_id > :fromRem AND $match
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_upload
                         WHERE catalog_id = :cid AND state = 'active' AND $match
                    ) THEN 1 ELSE 0 END
                )
                """,
                params,
                onFailure = conflict,
            )
        } else {
            val prefixEnd = pastPrefix(prefix)
            val rootEnd = pastPrefix(root)
            val params =
                mapOf(
                    "cid" to cid,
                    "pLo" to prefix,
                    "pHi" to prefixEnd,
                    "rLo" to root,
                    "rHi" to rootEnd,
                    "fromFile" to watermark.fileId,
                    "fromRem" to watermark.removalId,
                )
            val match = "((path >= :pLo AND path < :pHi) OR (path >= :rLo AND path < :rHi AND instr(path, '%') > 0))"
            tx.expectZero(
                """
                SELECT (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_data_file
                         WHERE catalog_id = :cid AND data_file_id >= :fromFile AND $match
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_delete_file
                         WHERE catalog_id = :cid AND delete_file_id >= :fromFile AND $match
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_file_removal
                         WHERE catalog_id = :cid AND drained_at IS NULL AND removal_id > :fromRem AND $match
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_upload
                         WHERE catalog_id = :cid AND state = 'active' AND $match
                    ) THEN 1 ELSE 0 END
                )
                """,
                params,
                onFailure = conflict,
            )
        }
    }

    private fun validateAndPlanInitialContainment(
        catalog: String,
        cid: Long,
        dataPath: String,
        ns: NamespaceInfo,
        tableName: String,
        paths: List<String>,
    ): InitialContainmentGuard {
        val d = db.dialect
        val candidateNames = linkedSetOf(ns.name)
        val candidateHeads = linkedSetOf<Containment.HiveHead>()
        for (p in paths) {
            candidateNames += Containment.segments(dataPath, p)
            candidateHeads += Containment.hiveHeads(dataPath, p)
        }
        val containedByName = LinkedHashMap<String, NamespaceContainment>()
        ns.containment?.let { containedByName[ns.name] = it }

        val nameList = candidateNames.toList()
        for (chunk in nameList.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("cid", cid)
                    chunk.forEachIndexed { i, n -> put("n$i", n) }
                }
            val ph = chunk.indices.joinToString(", ") { ":n$it" }
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT name, contained_field, contained_value, contained_org
                      FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       AND name IN ($ph)
                       AND contained_field IS NOT NULL
                    """,
                    params,
                ).rows
            for (r in rows) {
                containedByName[r.string("name")] =
                    NamespaceContainment(
                        field = r.string("contained_field"),
                        value = r.long("contained_value"),
                        org = r.stringOrNull("contained_org"),
                    )
            }
        }
        for (head in candidateHeads) {
            val rows =
                db.query(
                    catalog,
                    """
                    SELECT name, contained_field, contained_value, contained_org
                      FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       AND contained_org = :org
                       AND contained_field = :field
                       AND contained_value = :value
                    """,
                    mapOf("cid" to cid, "org" to head.org, "field" to head.field, "value" to head.value),
                ).rows
            for (r in rows) {
                containedByName[r.string("name")] =
                    NamespaceContainment(
                        field = r.string("contained_field"),
                        value = r.long("contained_value"),
                        org = r.stringOrNull("contained_org"),
                    )
            }
        }

        for (p in paths) {
            Containment.violation(dataPath, ns.name, p, containedByName)?.let { why ->
                throw HoglakeException.ContainmentViolation(
                    "$why; refused ${ns.name}.$tableName path '$p'",
                    "${ns.name}.$tableName",
                )
            }
        }
        val uncontainedNames = candidateNames - containedByName.keys
        val watchedHiveHeads =
            candidateHeads.filter { h ->
                containedByName.values.none { c -> c.org == h.org && c.field == h.field && c.value == h.value }
            }.toSet()
        return InitialContainmentGuard(containedByName, uncontainedNames, watchedHiveHeads)
    }

    private fun emitInitialContainmentGuards(
        tx: MetadataTxBuilder,
        cid: Long,
        guard: InitialContainmentGuard,
    ) {
        val d = db.dialect
        val changed = {
            HoglakeException.CommitConflict("namespace containment changed concurrently; retry")
        }
        for ((name, c) in guard.containedByName) {
            if (c.org == null) {
                tx.expectOne(
                    """
                    SELECT COUNT(*) FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       AND name = :name
                       AND contained_field = :cf
                       AND contained_value = :cv
                       AND contained_org IS NULL
                    """,
                    mapOf("cid" to cid, "name" to name, "cf" to c.field, "cv" to c.value),
                    onFailure = changed,
                )
            } else {
                tx.expectOne(
                    """
                    SELECT COUNT(*) FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       AND name = :name
                       AND contained_field = :cf
                       AND contained_value = :cv
                       AND contained_org = :co
                    """,
                    mapOf("cid" to cid, "name" to name, "cf" to c.field, "cv" to c.value, "co" to c.org),
                    onFailure = changed,
                )
            }
        }
        if (guard.uncontainedNames.isNotEmpty()) {
            for (chunk in guard.uncontainedNames.toList().chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
                val params =
                    buildMap<String, Any?>(chunk.size + 1) {
                        put("cid", cid)
                        chunk.forEachIndexed { i, n -> put("u$i", n) }
                    }
                val ph = chunk.indices.joinToString(", ") { ":u$it" }
                tx.expectZero(
                    """
                    SELECT COUNT(*) FROM hog_namespace
                     WHERE catalog_id = :cid
                       AND dropped = ${d.boolLit(false)}
                       AND name IN ($ph)
                       AND contained_field IS NOT NULL
                    """,
                    params,
                    onFailure = changed,
                )
            }
        }
        for (head in guard.watchedHiveHeads) {
            tx.expectZero(
                """
                SELECT COUNT(*) FROM hog_namespace
                 WHERE catalog_id = :cid
                   AND dropped = ${d.boolLit(false)}
                   AND contained_org = :org
                   AND contained_field = :field
                   AND contained_value = :value
                """,
                mapOf("cid" to cid, "org" to head.org, "field" to head.field, "value" to head.value),
                onFailure = changed,
            )
        }
    }

    private fun emitInitialFileRegistrationGuards(
        tx: MetadataTxBuilder,
        cid: Long,
        paths: List<String>,
    ) {
        for (chunk in paths.chunked(MetadataDbCatalogReader.IN_CHUNK_SIZE)) {
            val params =
                buildMap<String, Any?>(chunk.size + 1) {
                    put("cid", cid)
                    chunk.forEachIndexed { i, p -> put("p$i", p) }
                }
            val ph = chunk.indices.joinToString(", ") { ":p$it" }
            tx.expectZero(
                """
                SELECT (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_data_file WHERE catalog_id = :cid AND path IN ($ph)
                    ) THEN 1 ELSE 0 END
                ) + (
                    SELECT CASE WHEN EXISTS (
                        SELECT 1 FROM hog_delete_file WHERE catalog_id = :cid AND path IN ($ph)
                    ) THEN 1 ELSE 0 END
                )
                """,
                params,
            ) {
                HoglakeException.CommitConflict(
                    "one or more initial file paths are already registered in catalog",
                )
            }
            tx.expectZero(
                """
                SELECT CASE WHEN EXISTS (
                    SELECT 1 FROM hog_file_removal
                     WHERE catalog_id = :cid AND drained_at IS NULL AND path IN ($ph)
                ) THEN 1 ELSE 0 END
                """,
                params,
            ) {
                HoglakeException.CommitConflict(
                    "one or more initial file paths are queued for removal in catalog",
                )
            }
            tx.expectZero(
                """
                SELECT CASE WHEN EXISTS (
                    SELECT 1 FROM hog_upload
                     WHERE catalog_id = :cid AND state = 'active' AND path IN ($ph)
                ) THEN 1 ELSE 0 END
                """,
                params,
            ) {
                HoglakeException.CommitConflict(
                    "one or more initial file paths have active upload claims",
                )
            }
        }
    }

    private fun recheckRetainedFloor(
        catalog: String,
        cid: Long,
        at: Long,
    ) {
        val floor =
            db.query(
                catalog,
                "SELECT earliest_snapshot_id FROM hog_catalog WHERE catalog_id = :cid",
                mapOf("cid" to cid),
            ).firstRow()?.long("earliest_snapshot_id")
                ?: throw HoglakeException.NotFound("catalog '$catalog'")
        if (at < floor) {
            throw HoglakeException.Expired(
                "snapshot $at has expired (earliest retained snapshot is $floor)",
            )
        }
    }

    private fun trustedDataPathForRead(
        catalog: String,
        cat: MetadataDbCatalogReader.CatalogRow,
    ): String? {
        if (resolveTrustedDataPath != null) return resolveTrustedDataPath.invoke(catalog, cat)
        val resolver = resolveExpectedDataPath ?: return null
        return try {
            resolver.invoke(catalog, cat)
        } catch (_: HoglakeException.DataPathUnverified) {
            null
        }
    }

    private fun <T> filterUnderTrustedPrefix(
        catalog: String,
        trustedDataPath: String?,
        surface: String,
        items: List<T>,
        paths: (T) -> List<String>,
    ): List<T> {
        if (trustedDataPath == null) return items
        val prefix = StoragePrefix.of(trustedDataPath)
        return items.filter { item ->
            val outside = paths(item).filter { !prefix.admits(it) }
            if (outside.isEmpty()) return@filter true
            Metrics.pathOutsideDataPath(catalog, surface)
            Audit.event(
                "path_outside_data_path",
                catalog,
                outside.first(),
                outcome = "invariant_violation",
                detail = "dropped from the $surface answer: outside the catalog's data_path '$trustedDataPath'",
            )
            false
        }
    }

    private fun exactLong(v: Any?): Long =
        when (v) {
            is BigDecimal -> v.longValueExact()
            is BigInteger -> v.longValueExact()
            is Long -> v
            is Int -> v.toLong()
            is Number -> v.toLong()
            else -> throw IllegalStateException("expected numeric value, got $v")
        }

    private fun pastPrefix(prefix: String): String {
        val last = prefix.last()
        return prefix.dropLast(1) + (last.code + 1).toChar()
    }

    private fun spelledAs(word: String): String =
        word.toList().joinToString("") { c ->
            val hex = "%02X".format(c.code)
            val low = hex[1].lowercaseChar()
            val second = if (low == hex[1]) "${hex[1]}" else "[${hex[1]}$low]"
            "(?:$c|%${hex[0]}$second)"
        }

    private fun buildContainmentFilterSql(
        filter: NamespaceContainmentFilter?,
        params: MutableMap<String, Any?>,
    ): String {
        if (filter == null) return ""
        val arms = mutableListOf<String>()
        if (filter.includeUncontained) {
            arms += "contained_field IS NULL"
        }
        if (filter.allowedAllValueFields.isNotEmpty()) {
            val fields = filter.allowedAllValueFields.toList()
            val ph =
                fields.mapIndexed { i, f ->
                    params["caf$i"] = f
                    ":caf$i"
                }.joinToString(", ")
            arms += "(contained_org IS NULL AND contained_value > 0 AND contained_field IN ($ph))"
        }
        var pairIdx = 0
        for ((field, values) in filter.allowedFieldValues) {
            if (values.isEmpty()) continue
            val fk = "cfv_f$pairIdx"
            params[fk] = field
            val vph =
                values.mapIndexed { j, v ->
                    val vk = "cfv_v${pairIdx}_$j"
                    params[vk] = v
                    ":$vk"
                }.joinToString(", ")
            arms += "(contained_org IS NULL AND contained_field = :$fk AND contained_value IN ($vph))"
            pairIdx++
        }
        return if (arms.isEmpty()) "AND 1 = 0" else "AND (${arms.joinToString(" OR ")})"
    }

    private fun emitInsertSnapshot(
        tx: MetadataTxBuilder,
        cid: Long,
        clockSql: String,
        author: String?,
        message: String?,
    ) {
        tx.execute(
            """
            INSERT INTO hog_snapshot (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
            SELECT :cid,
                   c.last_snapshot_id,
                   CASE
                       WHEN COALESCE(prev.snapshot_time, $clockSql) > $clockSql
                       THEN prev.snapshot_time
                       ELSE $clockSql
                   END,
                   c.schema_version,
                   :author,
                   :message
              FROM hog_catalog c
              LEFT JOIN hog_snapshot prev
                ON prev.catalog_id = c.catalog_id
               AND prev.snapshot_id = c.last_snapshot_id - 1
             WHERE c.catalog_id = :cid
            """,
            mapOf(
                "cid" to cid,
                "author" to (author ?: TypedNull.VARCHAR),
                "message" to (message ?: TypedNull.VARCHAR),
            ),
        )
    }

    private fun emitMarkTableDropped(
        tx: MetadataTxBuilder,
        cid: Long,
        tableId: Long,
        headSql: String,
    ) {
        val params = mapOf("cid" to cid, "tid" to tableId)
        tx.execute(
            "UPDATE hog_table SET dropped_snapshot = $headSql WHERE catalog_id = :cid AND table_id = :tid",
            params,
        )
        tx.execute(
            """
            UPDATE hog_table_version
               SET end_snapshot = $headSql
             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
            """,
            params,
        )
        tx.execute(
            """
            UPDATE hog_column
               SET end_snapshot = $headSql
             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
            """,
            params,
        )
        tx.execute(
            """
            UPDATE hog_partition_spec
               SET end_snapshot = $headSql
             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
            """,
            params,
        )
        tx.execute(
            """
            UPDATE hog_sort_spec
               SET end_snapshot = $headSql
             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
            """,
            params,
        )
        tx.execute(
            """
            UPDATE hog_table_layout
               SET end_snapshot = $headSql
             WHERE catalog_id = :cid AND table_id = :tid AND end_snapshot IS NULL
            """,
            params,
        )
    }

    private fun emitInsertColumns(
        tx: MetadataTxBuilder,
        cid: Long,
        tableIdSql: String,
        headSql: String,
        cols: List<Column>,
        parentFieldId: Long?,
    ) {
        val d = db.dialect
        for (c in cols) {
            val typeParamsJson = c.def.typeParams?.let { JSON.writeValueAsString(it) }
            val typeParamsExpr = if (typeParamsJson != null) d.jsonParam("typeParams") else "NULL"
            tx.execute(
                """
                INSERT INTO hog_column
                    (catalog_id, table_id, field_id, begin_snapshot, name, col_type,
                     type_params, nullable, ordinal, comment, parent_field_id)
                VALUES (
                    :cid, $tableIdSql, :fid, $headSql, :name, :colType,
                    $typeParamsExpr, :nullable, :ordinal, :comment, :parentFieldId
                )
                """,
                buildMap<String, Any?> {
                    put("cid", cid)
                    put("fid", c.fieldId)
                    put("name", c.def.name)
                    put("colType", c.def.type.wire)
                    if (typeParamsJson != null) put("typeParams", typeParamsJson)
                    put("nullable", d.bindBool(c.def.nullable))
                    put("ordinal", c.ordinal)
                    put("comment", c.def.comment ?: TypedNull.VARCHAR)
                    put("parentFieldId", parentFieldId ?: TypedNull.BIGINT)
                },
            )
            if (c.children.isNotEmpty()) {
                emitInsertColumns(tx, cid, tableIdSql, headSql, c.children, c.fieldId)
            }
        }
    }

    private fun requireValidContainment(containment: NamespaceContainment) {
        if (!CONTAINMENT_FIELD.matches(containment.field)) {
            throw HoglakeException.Validation("containment field must match ${CONTAINMENT_FIELD.pattern}")
        }
        if (containment.value <= 0L) {
            throw HoglakeException.Validation("containment value must be > 0, got ${containment.value}")
        }
        if (containment.org != null && !CONTAINMENT_ORG.matches(containment.org)) {
            throw HoglakeException.Validation("containment org must match ${CONTAINMENT_ORG.pattern}")
        }
    }

    private fun prefixTaken(
        namespace: String,
        path: String,
    ): HoglakeException.CommitConflict =
        HoglakeException.CommitConflict(
            "namespace '$namespace' prefix already contains tracked path '$path'",
        )

    private fun auditDetail(c: NamespaceContainment): String =
        if (c.org != null) "${c.field}=${c.value} org=${c.org}" else "${c.field}=${c.value}"

    private fun toCatalogInfo(
        row: MetadataDbCatalogReader.CatalogRow,
        dataPath: String,
    ): CatalogInfo =
        CatalogInfo(
            catalogId = row.catalogId,
            name = row.name,
            dataPath = dataPath,
            headSnapshotId = row.headSnapshotId,
            schemaVersion = row.schemaVersion,
            earliestSnapshotTime = row.earliestSnapshotTime,
            snapshotRetentionSeconds = row.snapshotRetentionSeconds,
            consumerFloor = row.consumerFloor,
            earliestSnapshotId = row.earliestSnapshotId,
        )

    /**
     * Default multi-catalog [MetadataDbCatalogLifecycle] for PostgreSQL.
     */
    class DefaultCatalogLifecycle(
        private val db: MetadataDb,
    ) : MetadataDbCatalogLifecycle {
        private val reader = MetadataDbCatalogReader(db)

        override fun createCatalog(
            name: String,
            dataPath: String,
            author: String?,
            message: String?,
        ): CatalogInfo =
            Audit.audited(
                "catalog_create",
                name,
                null,
                detail = { "data_path=${it.dataPath}" },
                actor = { author },
                message = { message },
            ) {
                Identifiers.validate("catalog", name)
                CatalogService.validateDataPath(dataPath)
                val d = db.dialect
                val normalized = dataPath.trimEnd('/')
                val prefix = "$normalized/"
                listCatalogs(null).forEach { existing ->
                    CatalogService.refuseDataPathOverlap(normalized, existing)
                }
                val results =
                    db.writeBatch(name, "create-catalog", replay = WriteReplay.DDL) {
                        expectZero(
                            "SELECT COUNT(*) FROM hog_catalog WHERE name = :name",
                            mapOf("name" to name),
                        ) { HoglakeException.AlreadyExists("catalog '$name' already exists") }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_catalog
                                 WHERE rtrim(data_path, '/') = :dp
                                    OR substr(rtrim(data_path, '/'), 1, length(:dpPrefix)) = :dpPrefix
                                    OR substr(:dp, 1, length(rtrim(data_path, '/')) + 1) = (rtrim(data_path, '/') || '/')
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("dp" to normalized, "dpPrefix" to prefix),
                        ) {
                            HoglakeException.Validation(
                                "data_path '${Identifiers.cap(normalized)}' overlaps another catalog's; " +
                                    "catalog data_paths must be disjoint",
                            )
                        }
                        query(
                            """
                            INSERT INTO hog_catalog (name, data_path)
                            VALUES (:name, :dataPath) RETURNING catalog_id
                            """,
                            mapOf("name" to name, "dataPath" to normalized),
                        )
                        execute(
                            """
                            INSERT INTO hog_snapshot
                                (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                            SELECT catalog_id, 0, ${d.clockNowSql()}, 0, :author, :message
                              FROM hog_catalog
                             WHERE name = :name
                            """,
                            mapOf(
                                "name" to name,
                                "author" to (author ?: TypedNull.VARCHAR),
                                "message" to (message ?: TypedNull.VARCHAR),
                            ),
                        )
                    }
                val cid = results[2].firstRow()!!.long("catalog_id")
                CatalogInfo(
                    catalogId = cid,
                    name = name,
                    dataPath = normalized,
                    headSnapshotId = 0L,
                    schemaVersion = 0L,
                )
            }

        override fun listCatalogs(visible: Set<String>?): List<CatalogInfo> {
            if (visible != null && visible.isEmpty()) return emptyList()
            val params = LinkedHashMap<String, Any?>()
            val where =
                if (visible != null) {
                    val list = visible.toList()
                    val ph =
                        list.mapIndexed { i, n ->
                            params["c$i"] = n
                            ":c$i"
                        }.joinToString(", ")
                    "WHERE name IN ($ph)"
                } else {
                    ""
                }
            val rows =
                db.query(
                    visible?.firstOrNull() ?: "",
                    """
                    SELECT catalog_id, name, data_path, last_snapshot_id, schema_version,
                           earliest_snapshot_id, earliest_snapshot_time,
                           snapshot_retention_seconds, consumer_floor
                      FROM hog_catalog
                     $where
                     ORDER BY name ASC
                    """,
                    params,
                ).rows
            return rows.map { r ->
                CatalogInfo(
                    catalogId = r.long("catalog_id"),
                    name = r.string("name"),
                    dataPath = r.string("data_path"),
                    headSnapshotId = r.long("last_snapshot_id"),
                    schemaVersion = r.long("schema_version"),
                    earliestSnapshotTime = r.instantOrNull("earliest_snapshot_time"),
                    snapshotRetentionSeconds = r.longOrNull("snapshot_retention_seconds"),
                    consumerFloor = r.bool("consumer_floor"),
                    earliestSnapshotId = r.long("earliest_snapshot_id"),
                )
            }
        }

        override fun dropCatalog(
            catalog: String,
            author: String?,
            message: String?,
        ): DroppedCatalog =
            Audit.audited(
                "catalog_drop",
                catalog,
                null,
                detail = { "data_path=${it.dataPath}" },
                actor = { author },
                message = { message },
            ) {
                requireOperationMetadata(author, message)
                val cat = reader.requireCatalog(catalog)
                val cid = cat.catalogId
                val d = db.dialect
                val clockSql = d.clockNowSql()
                val results =
                    db.writeBatch(
                        catalog = catalog,
                        txidPrefix = "drop-catalog",
                        replay = WriteReplay.DDL,
                        commitLock = CommitLockPath.DROP,
                    ) {
                        // Lock order matches CatalogService.dropCatalog: commit lock ->
                        // summary row -> catalog row, then check blockers and delete in one tx.
                        query(
                            "SELECT catalog_id FROM hog_maintenance_summary WHERE catalog_id = :cid${d.forUpdate()}",
                            mapOf("cid" to cid),
                        )
                        query(
                            "SELECT data_path FROM hog_catalog WHERE catalog_id = :cid${d.forUpdate()}",
                            mapOf("cid" to cid),
                        )
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_namespace
                                 WHERE catalog_id = :cid AND dropped = ${d.boolLit(false)}
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: live namespace(s) remain",
                                CatalogNotEmptyReason.LIVE_NAMESPACES,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_data_file
                                 WHERE catalog_id = :cid AND end_snapshot IS NULL
                            ) OR EXISTS (
                                SELECT 1 FROM hog_delete_file
                                 WHERE catalog_id = :cid AND end_snapshot IS NULL
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: live file rows remain on dropped tables",
                                CatalogNotEmptyReason.TABLES_PENDING_RETIREMENT,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_data_file
                                 WHERE catalog_id = :cid AND end_snapshot IS NOT NULL
                            ) OR EXISTS (
                                SELECT 1 FROM hog_delete_file
                                 WHERE catalog_id = :cid AND end_snapshot IS NOT NULL
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: ended file rows await expiry",
                                CatalogNotEmptyReason.FILES_PENDING_EXPIRY,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_file_removal
                                 WHERE catalog_id = :cid AND drained_at IS NULL
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: undrained removal tickets remain",
                                CatalogNotEmptyReason.REMOVALS_PENDING,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_compaction_claim
                                 WHERE catalog_id = :cid AND expires_at > $clockSql
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: active compaction claim(s) remain",
                                CatalogNotEmptyReason.ACTIVE_COMPACTION_CLAIMS,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_consumer_offset WHERE catalog_id = :cid
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: consumer offset(s) remain",
                                CatalogNotEmptyReason.CONSUMER_OFFSETS,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_upload
                                 WHERE catalog_id = :cid AND state = 'active'
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: active upload claim(s) remain",
                                CatalogNotEmptyReason.ACTIVE_UPLOADS,
                            )
                        }
                        expectZero(
                            """
                            SELECT CASE WHEN EXISTS (
                                SELECT 1 FROM hog_upload
                                 WHERE catalog_id = :cid
                                   AND state = 'abandoned'
                                   AND (last_scheduled_at IS NULL OR expires_at > $clockSql)
                            ) THEN 1 ELSE 0 END
                            """,
                            mapOf("cid" to cid),
                        ) {
                            HoglakeException.CatalogNotEmpty(
                                "catalog '$catalog' is not empty: abandoned upload claim(s) remain unsettled",
                                CatalogNotEmptyReason.ABANDONED_UPLOADS_UNSETTLED,
                            )
                        }
                        affectOne(
                            "DELETE FROM hog_catalog WHERE catalog_id = :cid",
                            mapOf("cid" to cid),
                        ) { HoglakeException.NotFound("catalog '$catalog'") }
                    }
                val lockedPath = results[1].firstRow()?.string("data_path") ?: cat.dataPath
                DroppedCatalog(cat.name, lockedPath)
            }
    }

    companion object {
        private const val DEFAULT_SMALL_FILE_THRESHOLD_BYTES: Long = 128L * 1024 * 1024
        private const val ESCAPED_PROBE_LIMIT: Long = 1000L
        private val JSON: ObjectMapper = jacksonObjectMapper()
        private val CONTAINMENT_FIELD = Regex("^[a-z][a-z0-9_]{0,62}$")
        private val CONTAINMENT_ORG = Regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

        /**
         * Portable [CatalogRepo.DropBlockers] check over [MetadataDb] usable by both
         * PostgreSQL and single-tenant Hoglite [MetadataDbCatalogLifecycle]
         * implementations.
         */
        fun readDropBlockers(
            db: MetadataDb,
            catalog: String,
            cid: Long,
        ): CatalogRepo.DropBlockers {
            val d = db.dialect
            val clockSql = d.clockNowSql()
            val sampleLimit = (CatalogRepo.DROP_BLOCKER_SAMPLE + 1).toLong()
            val batch =
                db.readBatch(catalog) {
                    query(
                        """
                        SELECT COUNT(*) AS cnt FROM hog_namespace
                         WHERE catalog_id = :cid AND dropped = ${d.boolLit(false)}
                        """,
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT name FROM hog_namespace
                         WHERE catalog_id = :cid AND dropped = ${d.boolLit(false)}
                         ORDER BY name ASC LIMIT :lim
                        """,
                        mapOf("cid" to cid, "lim" to sampleLimit),
                    )
                    query(
                        """
                        SELECT CASE WHEN EXISTS (
                            SELECT 1 FROM hog_data_file
                             WHERE catalog_id = :cid AND end_snapshot IS NULL
                        ) OR EXISTS (
                            SELECT 1 FROM hog_delete_file
                             WHERE catalog_id = :cid AND end_snapshot IS NULL
                        ) THEN 1 ELSE 0 END AS present
                        """,
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT CASE WHEN EXISTS (
                            SELECT 1 FROM hog_data_file
                             WHERE catalog_id = :cid AND end_snapshot IS NOT NULL
                        ) OR EXISTS (
                            SELECT 1 FROM hog_delete_file
                             WHERE catalog_id = :cid AND end_snapshot IS NOT NULL
                        ) THEN 1 ELSE 0 END AS present
                        """,
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT CASE WHEN EXISTS (
                            SELECT 1 FROM hog_file_removal
                             WHERE catalog_id = :cid AND drained_at IS NULL
                        ) THEN 1 ELSE 0 END AS present
                        """,
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT CASE WHEN EXISTS (
                            SELECT 1 FROM hog_compaction_claim
                             WHERE catalog_id = :cid AND expires_at > $clockSql
                        ) THEN 1 ELSE 0 END AS present
                        """,
                        mapOf("cid" to cid),
                    )
                    query(
                        "SELECT COUNT(DISTINCT consumer_id) AS cnt FROM hog_consumer_offset WHERE catalog_id = :cid",
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT DISTINCT consumer_id FROM hog_consumer_offset
                         WHERE catalog_id = :cid
                         ORDER BY consumer_id ASC LIMIT :lim
                        """,
                        mapOf("cid" to cid, "lim" to sampleLimit),
                    )
                    query(
                        "SELECT COUNT(*) AS cnt FROM hog_upload WHERE catalog_id = :cid AND state = 'active'",
                        mapOf("cid" to cid),
                    )
                    query(
                        """
                        SELECT COUNT(*) AS cnt FROM hog_upload
                         WHERE catalog_id = :cid
                           AND state = 'abandoned'
                           AND (last_scheduled_at IS NULL OR expires_at > $clockSql)
                        """,
                        mapOf("cid" to cid),
                    )
                }
            return CatalogRepo.DropBlockers(
                liveNamespaces = batch[0].firstRow()!!.long("cnt"),
                liveNamespaceSample = batch[1].rows.map { it.string("name") },
                liveFiles = batch[2].firstRow()!!.long("present") > 0L,
                endedFiles = batch[3].firstRow()!!.long("present") > 0L,
                undrainedRemovals = batch[4].firstRow()!!.long("present") > 0L,
                activeCompactionClaims = batch[5].firstRow()!!.long("present") > 0L,
                consumerOffsets = batch[6].firstRow()!!.long("cnt"),
                consumerSample = batch[7].rows.map { it.string("consumer_id") },
                activeUploads = batch[8].firstRow()!!.long("cnt"),
                abandonedUploadsUnsettled = batch[9].firstRow()!!.long("cnt"),
            )
        }
    }
}
