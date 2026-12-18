package com.posthog.hoglake.hoglite

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.posthog.hoglake.RequestAdmission
import com.posthog.hoglake.db.HogliteMetadataDb
import com.posthog.hoglake.db.SqliteSqlDialect
import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.CatalogNotEmptyReason
import com.posthog.hoglake.model.DroppedCatalog
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.WriteReplay
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.Identifiers
import com.posthog.hoglake.store.MetadataDbCatalogLifecycle
import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Single-tenant Hoglite [MetadataDbCatalogLifecycle] over the converged
 * `hog_*` schema (`HogliteMigrations.bootstrapTx` / `HogliteMigrations.ensureMigrated`).
 *
 * Preserves all Hoglite tenant lifecycle invariants:
 * - `createCatalog`: placement template enforcement, peer + live overlap checks,
 *   per-backend `client.createLock` serialization, `PRAGMA foreign_keys` verification,
 *   atomic single-transaction bootstrap directly onto converged schema version 1,
 *   and never deleting a tenant on failed create.
 * - `listCatalogs`: refuses null `visible`, executes bounded `/v1/query-batch`
 *   reads with single-read fallback and transparent auto-migration of legacy
 *   tenants on `no such table: hog_catalog`.
 * - `dropCatalog`: enforces `operatorAuthority`, refuses unbootstrapped tenants
 *   without deleting them, atomically verifies emptiness preconditions in
 *   [CatalogNotEmptyReason] order while setting `hog_catalog.dropping = 1`, then
 *   releases and deletes the tenant with full unknown-outcome classification.
 */
class HogliteCatalogLifecycle(
    private val db: HogliteMetadataDb,
    private val peerCatalogs: () -> List<CatalogInfo> = { emptyList() },
    private val operatorAuthority: Boolean = true,
    private val dataPathTemplate: String? = null,
    private val listBatchSize: Int = LIST_BATCH_SIZE,
) : MetadataDbCatalogLifecycle {
    private val client: HogliteClient get() = db.hogliteClient
    private val tenants: HogliteTenantResolver get() = db.tenantResolver

    override fun createCatalog(
        name: String,
        dataPath: String,
        author: String?,
        message: String?,
    ): CatalogInfo {
        validateCatalogName(name)
        CatalogService.validateDataPath(dataPath)
        CatalogService.validateHogliteDataPath(dataPath)
        dataPathTemplate?.let { HogliteDataPath.placement(it, name) }?.let { placed ->
            if (dataPath.trimEnd('/') != placed) {
                throw HoglakeException.Validation(
                    "data_path '${Identifiers.cap(dataPath)}' is not this server's Hoglite placement for " +
                        "catalog '$name', '$placed' (HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE)",
                )
            }
        }
        peerCatalogs().forEach { CatalogService.refuseDataPathOverlap(dataPath, it) }
        return db.inOperation(name, "create catalog") {
            val tenantId = db.resolveTenantId(name)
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
                if (before is TenantProbe.Bootstrapped) {
                    throw alreadyExists(name, dataPath, before.dataPath)
                }
                val createdTenant =
                    try {
                        val createDataPath = if (before is TenantProbe.Unbootstrapped) null else dataPath
                        client.createTenant(tenantId, createDataPath)
                    } catch (r: HogliteRejected) {
                        throw createRefusal(name, dataPath, r)
                    }
                val servedPath = createdTenant.dataPath
                if (servedPath != null && servedPath.trimEnd('/') != dataPath.trimEnd('/')) {
                    throw alreadyExists(name, dataPath, servedPath)
                }
                if (dataPathTemplate == null && servedPath == null) {
                    throw HoglakeException.BackendUnavailable(
                        "cannot create Hoglite catalog '$name' without HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE: " +
                            "the engine returned no ${HogliteClient.DATA_PATH_HEADER} and no placement template " +
                            "is configured",
                    )
                }
                probeForeignKeys(name, tenantId)
                val normalized = dataPath.trimEnd('/')
                val (boot, _) = HogliteMigrations.bootstrapTx(name, normalized, author, message)
                val readIdx = boot.add(CATALOG_ROW_SQL)
                val results =
                    try {
                        client.tx(tenantId, HogliteDataPath.freshTxid("create-catalog"), null, boot.statements())
                    } catch (g: HogliteGuardFailure) {
                        throw boot.classify(g)
                    } catch (r: HogliteRejected) {
                        throw db.mapRejection(name, r)
                    } catch (u: HoglakeException.CommitOutcomeUnknown) {
                        throw u.withReplay(WriteReplay.DDL)
                    }
                val created = parseCatalogInfo(name, results[readIdx])
                db.markMigrated(tenantId)
                client.liveDataPaths[tenantId] = created.dataPath.trimEnd('/')
                created
            }
        }
    }

    override fun listCatalogs(visible: Set<String>?): List<CatalogInfo> {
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
        if (bound.isEmpty()) return emptyList()
        val rows = client.underRequestPermit("list of ${bound.size} catalogs") { readCatalogRows(bound) }
        return bound.indices.mapNotNull { i ->
            val name = bound[i].first
            val result = rows[i]
            val row = result?.firstRow()
            when {
                row == null -> {
                    log.warn { "catalog '$name' has no readable tenant; skipping" }
                    null
                }
                row[0]?.toString() != name -> {
                    log.warn { "catalog '$name' resolved to a tenant whose row names '${row[0]}'; skipping" }
                    null
                }
                else -> parseCatalogInfo(name, result)
            }
        }
    }

    override fun dropCatalog(
        catalog: String,
        author: String?,
        message: String?,
    ): DroppedCatalog {
        if (!operatorAuthority) {
            throw HoglakeException.Forbidden("hoglite catalog deletion requires operator authority")
        }
        return db.inOperation(catalog, "drop catalog") {
            val tenantId = db.resolveTenantId(catalog)
            val info =
                when (val probe = loadDropCatalogInfo(catalog, tenantId)) {
                    DropProbe.Absent -> throw HoglakeException.NotFound("catalog '$catalog'")
                    DropProbe.Unbootstrapped -> {
                        log.warn { "catalog '$catalog': its tenant holds no catalog; refusing the drop" }
                        throw HoglakeException.NotFound(
                            "catalog '$catalog': its hoglite tenant holds no catalog (a create failed before its " +
                                "bootstrap, or one is bootstrapping it now). A create with the same data_path " +
                                "completes it; the API never deletes such a tenant, because it cannot fence a " +
                                "create on another replica. To free the name, an operator removes the tenant " +
                                "(server/README.md, Hoglite cleanup)",
                        )
                    }
                    is DropProbe.Present -> probe
                }

            val dataPathTrusted = info.servedDataPath != null || dataPathTemplate != null

            fun countNow(sql: String): Long =
                try {
                    (client.query(tenantId, sql, emptyList()).firstRow()!![0] as Number).toLong()
                } catch (r: HogliteRejected) {
                    throw db.mapRejection(catalog, r)
                }

            val clockSql = SqliteSqlDialect.clockNowSql()
            val fence = HogliteTx()
            fence.expectOne(
                "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = 1 AND name = ?",
                catalog,
            ) { HoglakeException.NotFound("catalog '$catalog'") }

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
                "SELECT COUNT(*) FROM hog_namespace WHERE catalog_id = 1 AND dropped = 0",
                CatalogNotEmptyReason.LIVE_NAMESPACES,
            ) { "$it live namespace(s) remain" }
            emptyGuard(
                "SELECT (SELECT COUNT(*) FROM hog_data_file WHERE catalog_id = 1 AND end_snapshot IS NULL) + " +
                    "(SELECT COUNT(*) FROM hog_delete_file WHERE catalog_id = 1 AND end_snapshot IS NULL)",
                CatalogNotEmptyReason.TABLES_PENDING_RETIREMENT,
            ) { "$it live file row(s) await retirement" }
            emptyGuard(
                "SELECT (SELECT COUNT(*) FROM hog_data_file WHERE catalog_id = 1) + " +
                    "(SELECT COUNT(*) FROM hog_delete_file WHERE catalog_id = 1)",
                CatalogNotEmptyReason.FILES_PENDING_EXPIRY,
            ) { "$it ended file row(s) await expiry" }
            emptyGuard(
                "SELECT COUNT(*) FROM hog_file_removal WHERE catalog_id = 1 AND drained_at IS NULL",
                CatalogNotEmptyReason.REMOVALS_PENDING,
            ) {
                if (dataPathTrusted) {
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
                "SELECT COUNT(*) FROM hog_compaction_claim WHERE catalog_id = 1 AND expires_at > $clockSql",
                CatalogNotEmptyReason.ACTIVE_COMPACTION_CLAIMS,
            ) { "$it live compaction claim(s); a compactor may be mid-rewrite" }
            emptyGuard(
                "SELECT COUNT(*) FROM hog_consumer_offset WHERE catalog_id = 1",
                CatalogNotEmptyReason.CONSUMER_OFFSETS,
            ) { "$it consumer offset(s) remain" }
            emptyGuard(
                "SELECT COUNT(*) FROM hog_upload WHERE catalog_id = 1 AND state = 'active'",
                CatalogNotEmptyReason.ACTIVE_UPLOADS,
            ) { "$it active upload claim(s) remain" }
            emptyGuard(
                "SELECT COUNT(*) FROM hog_upload WHERE catalog_id = 1 AND state = 'abandoned' " +
                    "AND (last_scheduled_at IS NULL OR expires_at > $clockSql)",
                CatalogNotEmptyReason.ABANDONED_UPLOADS_UNSETTLED,
            ) {
                "$it abandoned upload(s) are not settled (schedule them with POST .../uploads/schedule-expired, " +
                    "or wait out their expiry window)"
            }
            fence.add("UPDATE hog_catalog SET dropping = 1 WHERE catalog_id = 1")

            val fenceTxid = HogliteDataPath.freshTxid("drop-fence")
            try {
                client.tx(tenantId, fenceTxid, null, fence.statements())
            } catch (g: HogliteGuardFailure) {
                throw fence.classify(g)
            } catch (r: HogliteRejected) {
                throw db.mapRejection(catalog, r)
            } catch (u: HoglakeException.CommitOutcomeUnknown) {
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

            try {
                deleteTenant(catalog, tenantId)
            } catch (e: HogliteDeleteOutcomeUnknown) {
                val failure = e.failure
                throw HoglakeException.CommitOutcomeUnknown(
                    fenceTxid,
                    "the catalog was fenced and the delete of its tenant may have applied: an attempt's answer was " +
                        "lost or did not say, and the call ended with: ${failure.message}. If GET of the catalog " +
                        "answers 404 the drop finished. Otherwise POST a namespace create to it (a write that " +
                        "reaches the catalog's fence): only a 404 whose detail says 'being dropped' means it is " +
                        "this catalog, still fenced, and sending DELETE again finishes the drop. Any other answer " +
                        "(a 201, or a 409 because the namespace already exists) means it is a replacement created " +
                        "since: do not send DELETE for the catalog, and drop the probe namespace only if the probe " +
                        "answered 201. The probe and the DELETE are not atomic: a replacement created between them " +
                        "is refused by the DELETE only if it is not empty (409 catalog_not_empty)",
                    WriteReplay.DDL,
                    applied = true,
                    tokenLapsed =
                        (failure as? HoglakeException.CommitOutcomeUnknown)?.tokenLapsed == true ||
                            (failure as? HogliteRejected)?.status == 401,
                ).apply { initCause(e) }
            } catch (e: RuntimeException) {
                val fenced =
                    "the catalog is fenced (a namespace create, a write that reaches the fence, answers 404 " +
                        "'being dropped'), but releasing or deleting its tenant failed"
                val reauthorize =
                    "$fenced; sending DELETE again with valid authority finishes the drop: ${e.message}"
                throw when (e) {
                    is HoglakeException.Unauthenticated -> HoglakeException.Unauthenticated(e.reason, reauthorize)
                    is HoglakeException.BackendRefusedAuthority ->
                        HoglakeException.BackendRefusedAuthority(reauthorize)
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
            db.evictMigrated(tenantId)
            DroppedCatalog(catalog, info.info.dataPath)
        }
    }

    // ---- helpers -----------------------------------------------------------

    private sealed interface TenantProbe {
        data object Absent : TenantProbe

        data object Unbootstrapped : TenantProbe

        data class Bootstrapped(val dataPath: String?) : TenantProbe
    }

    private sealed interface DropProbe {
        data object Absent : DropProbe

        data object Unbootstrapped : DropProbe

        data class Present(val info: CatalogInfo, val servedDataPath: String?) : DropProbe
    }

    private fun probeTenant(
        catalog: String,
        tenant: String,
    ): TenantProbe {
        val result =
            try {
                client.query(tenant, ANY_SCHEMA_EXISTS_SQL, emptyList())
            } catch (r: HogliteRejected) {
                if (tenantAbsent(r)) return TenantProbe.Absent
                if (r.status == 401 || r.status == 403) throw db.mapRejection(catalog, r)
                if (db.mapRejection(catalog, r) is HoglakeException.Validation) {
                    throw HoglakeException.BackendUnavailable(
                        "hoglite refused to read tenant '$tenant' before the create (${r.status}: ${r.body}); " +
                            "the create cannot tell whether it already holds a catalog",
                    )
                }
                throw r
            }
        val row = result.firstRow()!!
        val hasConverged = (row[0] as Number).toLong() > 0L
        val hasLegacy = (row[1] as Number).toLong() > 0L
        if (!hasConverged && !hasLegacy) return TenantProbe.Unbootstrapped
        val held =
            if (hasConverged) {
                runCatching {
                    val r = client.query(tenant, "SELECT data_path FROM hog_catalog WHERE catalog_id = 1", emptyList())
                    r.dataPath ?: r.firstRow()?.get(0)?.toString()
                }.getOrNull()
            } else {
                runCatching {
                    val r = client.query(tenant, "SELECT data_path FROM meta WHERE id = 1", emptyList())
                    r.dataPath ?: r.firstRow()?.get(0)?.toString()
                }.getOrNull()
            }
        return TenantProbe.Bootstrapped(held)
    }

    private fun loadDropCatalogInfo(
        catalog: String,
        tenant: String,
    ): DropProbe {
        val state =
            try {
                HogliteMigrations.inspectState(client, tenant)
            } catch (r: HogliteRejected) {
                if (tenantAbsent(r)) return DropProbe.Absent
                throw db.mapRejection(catalog, r)
            }
        when (state) {
            TenantSchemaState.Unbootstrapped -> return DropProbe.Unbootstrapped
            TenantSchemaState.UnsupportedLegacy ->
                throw HoglakeException.BackendUnavailable(
                    "hoglite tenant '$tenant' is on an unsupported legacy schema below v1",
                )
            is TenantSchemaState.NeedsMigration -> {
                db.ensureMigrated(catalog, tenant)
            }
            is TenantSchemaState.Current -> db.markMigrated(tenant)
            is TenantSchemaState.UnsupportedFutureVersion ->
                throw HoglakeException.BackendUnavailable(
                    "hoglite tenant '$tenant' has unsupported future schema version ${state.version}",
                )
        }
        val res =
            try {
                client.query(tenant, CATALOG_ROW_SQL, emptyList())
            } catch (r: HogliteRejected) {
                if (tenantAbsent(r)) return DropProbe.Absent
                throw db.mapRejection(catalog, r)
            }
        val row =
            res.firstRow()
                ?: throw HoglakeException.BackendUnavailable(
                    "hoglite tenant '$tenant' has hog_catalog table but no catalog row",
                )
        if (row[0]?.toString() != catalog) {
            return DropProbe.Absent
        }
        return DropProbe.Present(parseCatalogInfo(catalog, res), res.dataPath)
    }

    private fun readCatalogRows(bound: List<Pair<String, String>>): List<HogliteQueryResult?> {
        val out = arrayOfNulls<HogliteQueryResult>(bound.size)
        val retry = mutableListOf<Int>()
        val refused = mutableListOf<Int>()
        val chunks = bound.indices.chunked(listBatchSize.coerceIn(1, HogliteClient.MAX_BATCH_READS))
        val chunkAnswers =
            parallelReads(chunks.indices.toList()) { c ->
                try {
                    client.queryBatch(chunks[c].map { HogliteClient.BatchRead(bound[it].second, CATALOG_ROW_SQL) })
                } catch (r: HogliteRejected) {
                    throw db.mapRejection(bound[chunks[c].first()].first, r)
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
                    a.status == 200 && a.result!!.firstRow() != null -> out[i] = a.result!!
                    a.status == 200 -> retry += i
                    a.status == 404 -> out[i] = null
                    a.status == 403 -> throw db.mapRejection(bound[i].first, HogliteRejected(a.status, a.body))
                    a.status == 401 -> refused += i
                    else -> retry += i
                }
            }
        }
        refused.firstOrNull()?.let { i ->
            out[i] = readCatalogOne(bound[i].first, bound[i].second)
            retry += refused.drop(1)
        }
        if (retry.isNotEmpty()) {
            val rows = parallelReads(retry) { i -> readCatalogOne(bound[i].first, bound[i].second) }
            for ((k, i) in retry.withIndex()) out[i] = rows[k]
        }
        return out.toList()
    }

    private fun readCatalogOne(
        catalog: String,
        tenant: String,
    ): HogliteQueryResult? =
        try {
            val res = client.query(tenant, CATALOG_ROW_SQL, emptyList())
            if (res.firstRow() != null) {
                res
            } else {
                // Either unbootstrapped or mid-migration staging copy without version marker:
                // run ensureMigrated (which refuses unbootstrapped cleanly) and re-read.
                migrateAndReadCatalog(catalog, tenant)
            }
        } catch (r: HogliteRejected) {
            if (r.status == 404) {
                null
            } else if (isMissingConvergedTable(r)) {
                migrateAndReadCatalog(catalog, tenant)
            } else {
                throw db.mapRejection(catalog, r)
            }
        }

    private fun migrateAndReadCatalog(
        catalog: String,
        tenant: String,
    ): HogliteQueryResult? =
        try {
            db.evictMigrated(tenant)
            db.ensureMigrated(catalog, tenant)
            client.query(tenant, CATALOG_ROW_SQL, emptyList())
        } catch (_: HoglakeException.NotFound) {
            null
        } catch (r2: HogliteRejected) {
            if (r2.status == 404) null else throw db.mapRejection(catalog, r2)
        }

    private fun parseCatalogInfo(
        catalog: String,
        result: HogliteQueryResult,
    ): CatalogInfo {
        val row = result.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
        val storedPath = row[1].toString()
        val effectivePath = HogliteDataPath.servedDataPath(catalog, storedPath, result.dataPath)
        val earliestId = (row[4] as Number).toLong()
        val earliestTime = row[5]?.let { SqliteSqlDialect.readInstant(it) }
        val retention = (row[6] as? Number)?.toLong()
        val consumerFloor = SqliteSqlDialect.readBool(row[7])
        return CatalogInfo(
            catalogId = HogliteMetadataDb.SINGLE_TENANT_CATALOG_ID,
            name = row[0].toString(),
            dataPath = effectivePath,
            headSnapshotId = (row[2] as Number).toLong(),
            schemaVersion = (row[3] as Number).toLong(),
            earliestSnapshotTime = earliestTime,
            snapshotRetentionSeconds = retention,
            consumerFloor = consumerFloor,
            earliestSnapshotId = earliestId,
        )
    }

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
                if (e.status == 409) fencingFailure = e else throw db.mapRejection(catalog, e)
            }
        }
        throw HoglakeException.BackendUnavailable(
            "hoglite refused to delete tenant '$catalog' three times in a row (a live owner " +
                "kept re-claiming it): ${fencingFailure?.body}",
        )
    }

    private fun probeForeignKeys(
        catalog: String,
        tenantId: String,
    ) {
        val row =
            try {
                client.query(tenantId, HogliteDataPath.FOREIGN_KEYS_PROBE_SQL, emptyList()).firstRow()
            } catch (r: HogliteRejected) {
                when (val mapped = db.mapRejection(catalog, r)) {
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
        if ((row?.get(0) as? Number)?.toLong() != 1L) {
            throw HoglakeException.BackendUnavailable(
                "hoglite tenant '$tenantId' does not enforce foreign keys (PRAGMA foreign_keys is off); " +
                    "the catalog schema relies on them, so the engine is misconfigured",
            )
        }
    }

    private fun validateCatalogName(name: String) {
        if (!CATALOG_NAME_REGEX.matches(name)) {
            throw HoglakeException.Validation(
                "invalid catalog name '${Identifiers.cap(name)}' (must match ${Identifiers.CATALOG_NAME_PATTERN})",
            )
        }
    }

    private fun alreadyExists(
        name: String,
        dataPath: String,
        held: String?,
    ): HoglakeException.AlreadyExists =
        if (held != null && held.trimEnd('/') == dataPath.trimEnd('/')) {
            HoglakeException.AlreadyExists("catalog '$name' already exists")
        } else {
            HoglakeException.AlreadyExists(
                "catalog '$name' already has a tenant whose data_path is not '$dataPath' " +
                    "(a tenant's data_path is set at create and never changes; drop the catalog first)",
            )
        }

    private fun createRefusal(
        name: String,
        dataPath: String,
        r: HogliteRejected,
    ): Throwable {
        val body = runCatching { JSON.readTree(r.body) }.getOrNull()
        val code = body?.get("code")?.asText()
        val detail = body?.get("error")?.asText() ?: r.body
        return when {
            r.status == 409 && code == HogliteClient.CODE_DATA_PATH_MISMATCH ->
                HoglakeException.AlreadyExists(
                    "catalog '$name' has a hoglite tenant with no catalog in it whose data_path is not " +
                        "'${Identifiers.cap(dataPath)}' (a create that failed, perhaps on an engine from " +
                        "before the trusted data_path); a tenant's data_path is set at create and never " +
                        "changes, so an operator removes the tenant before the catalog can be created " +
                        "(server/README.md, Hoglite cleanup)",
                )
            r.status == 400 && code == HogliteClient.CODE_INVALID_DATA_PATH ->
                HoglakeException.Validation(
                    "hoglite refused data_path '${Identifiers.cap(dataPath)}' for catalog '$name': $detail",
                )
            r.status == 409 && code == HogliteClient.CODE_DATA_PATH_OVERLAP -> {
                log.warn { "catalog '$name': hoglite refused data_path as overlapping: $detail" }
                HoglakeException.Validation(
                    "data_path '${Identifiers.cap(dataPath)}' overlaps another catalog's; " +
                        "catalog data_paths must be disjoint",
                )
            }
            else -> r
        }
    }

    private fun tenantAbsent(r: HogliteRejected): Boolean = r.status == 404 && "tenant does not exist" in r.body

    private fun isMissingConvergedTable(r: HogliteRejected): Boolean =
        r.status in setOf(400, 409, 422) && "no such table: hog_catalog" in r.body

    private fun <T> parallelReads(
        items: List<Int>,
        read: (Int) -> T,
    ): List<T> {
        if (items.size == 1) return listOf(read(items[0]))
        val admission = RequestAdmission.current()
        val abandoned = AtomicBoolean()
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
                    } catch (e: ExecutionException) {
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

    companion object {
        private val log = KotlinLogging.logger {}
        private val JSON: ObjectMapper = jacksonObjectMapper()
        private val CATALOG_NAME_REGEX = Regex(Identifiers.CATALOG_NAME_PATTERN)
        private const val LIST_BATCH_SIZE: Int = HogliteClient.MAX_BATCH_READS
        private const val LIST_FALLBACK_PARALLELISM: Int = 8

        private const val ANY_SCHEMA_EXISTS_SQL: String =
            "SELECT " +
                "(SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'hog_catalog'), " +
                "(SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'meta')"

        private const val CATALOG_ROW_SQL: String =
            "SELECT name, data_path, last_snapshot_id, schema_version, earliest_snapshot_id, " +
                "earliest_snapshot_time, snapshot_retention_seconds, consumer_floor " +
                "FROM hog_catalog WHERE catalog_id = 1 " +
                "AND EXISTS (SELECT 1 FROM hog_schema_migrations WHERE version >= ${HogliteMigrations.LATEST_VERSION})"

        private val fanoutPool: ExecutorService by lazy {
            val n = AtomicInteger()
            Executors.newFixedThreadPool(LIST_FALLBACK_PARALLELISM) { r ->
                Thread(r, "hoglite-lifecycle-list-${n.incrementAndGet()}").apply { isDaemon = true }
            }
        }
    }
}
