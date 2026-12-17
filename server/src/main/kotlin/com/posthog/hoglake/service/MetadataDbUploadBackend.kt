package com.posthog.hoglake.service

import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.db.SqlDialect
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import java.util.UUID

/**
 * Shared [UploadBackend] backed by [MetadataDb] on the converged `hog_upload`
 * and `hog_file_removal` schema.
 *
 * Implements the full upload-claim state machine (`claim`, `renew`, `abandon`,
 * `scheduleExpired`) across PostgreSQL and converged SQLite. Optional
 * [resolveDataPath] and [verifyClaimPath] hooks let embedded single-tenant
 * backends enforce placement `data_path` without duplicating the state machine.
 *
 * On PostgreSQL, claim/renew/abandon run in a single JDBI transaction without
 * taking the per-catalog commit lock, using two-statement `upload_id`-ordered
 * row locking (`PG_LOCK_OWNER_CLAIMS_SQL` / `PG_LOCK_OWNER_PATHS_SQL` followed
 * by `PG_RENEW_SQL` / `PG_ABANDON_SQL`) so concurrent renewals do not deadlock
 * or re-check rewritten rows quadratically.
 */
class MetadataDbUploadBackend(
    private val db: MetadataDb,
    internal val ledgerRetentionSeconds: Long = CleanupService.LEDGER_RETENTION_SECONDS,
    private val resolveDataPath: (catalog: String, rowDataPath: String) -> String = { _, path -> path },
    private val resolveServedDataPath: (
        (catalog: String, rowDataPath: String, servedDataPath: String?) -> String
    )? = null,
    private val verifyClaimPath: (
        catalog: String,
        dataPath: String,
        claim: UploadClaim,
    ) -> Boolean = { _, _, _ -> true },
) : UploadBackend {
    override fun claim(
        catalog: String,
        id: UUID,
        owner: UUID,
        prefix: String,
        kind: String,
        namespaceFence: NamespaceFence?,
    ): UploadClaim =
        UploadProtocol.audited("upload_claim", catalog) {
            if (db is PostgresMetadataDb) {
                return@audited claimPg(db, catalog, id, owner, prefix, kind, namespaceFence)
            }
            val catalogId = db.resolveCatalogId(catalog)
            val d = db.dialect
            val catRes =
                db.query(
                    catalog,
                    "SELECT data_path FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                )
            val catRow = catRes.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
            UploadProtocol.validateKind(kind)
            val rowPath = catRow.string("data_path")
            val dataPath =
                resolveServedDataPath?.invoke(catalog, rowPath, catRes.servedDataPath)
                    ?: resolveDataPath(catalog, rowPath)
            val (normalized, path) = UploadProtocol.buildUploadTarget(prefix, kind, dataPath)
            var readIdx = -1
            val results =
                db.writeBatch(catalog, "upload-claim") {
                    expectOne(
                        "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                        mapOf("catalogId" to catalogId, "catalog" to catalog),
                    ) { HoglakeException.NotFound("catalog '$catalog'") }
                    if (namespaceFence != null) {
                        MetadataDbFences.addNamespaceFence(this, d, catalogId, namespaceFence)
                    }
                    execute(
                        """
                        ${d.insertIgnorePrefix()} hog_upload
                            (catalog_id, upload_id, owner, prefix, path, file_kind, state, expires_at)
                        VALUES (:catalogId, :uploadId, :owner, :prefix, :path, :kind, 'active',
                                ${d.nowPlusSecondsSql("ttl")})
                        ${d.insertIgnoreSuffix("catalog_id, upload_id")}
                        """,
                        mapOf(
                            "catalogId" to catalogId,
                            "uploadId" to d.bindUuid(id),
                            "owner" to d.bindUuid(owner),
                            "prefix" to normalized,
                            "path" to path,
                            "kind" to kind,
                            "ttl" to CLAIM_TTL_SECONDS,
                        ),
                    )
                    readIdx =
                        query(
                            """
                            SELECT upload_id, owner, prefix, path, file_kind, state, expires_at
                              FROM hog_upload
                             WHERE catalog_id = :catalogId AND upload_id = :uploadId
                            """,
                            mapOf("catalogId" to catalogId, "uploadId" to d.bindUuid(id)),
                        )
                }
            val claim =
                results[readIdx].firstRow()?.let(::mapClaim)
                    ?: throw HoglakeException.NotFound("upload '$id'")
            verifyStoredClaim(catalog, id, owner, normalized, kind, dataPath, claim)
            claim
        }

    private fun claimPg(
        pg: PostgresMetadataDb,
        catalog: String,
        id: UUID,
        owner: UUID,
        prefix: String,
        kind: String,
        namespaceFence: NamespaceFence?,
    ): UploadClaim =
        pg.inTransaction(catalog) { h ->
            val cat = CatalogRepo.require(h, catalog)
            UploadProtocol.validateKind(kind)
            if (namespaceFence != null) {
                val fencedNs =
                    h.createQuery(
                        """
                        SELECT namespace_id, name, contained_field, contained_value, contained_org
                        FROM hog_namespace
                        WHERE catalog_id = :catalogId AND namespace_id = :namespaceId AND NOT dropped
                        FOR SHARE
                        """,
                    )
                        .bind("catalogId", cat.catalogId)
                        .bind("namespaceId", namespaceFence.expectedNamespaceId)
                        .map { rs, _ ->
                            val field = rs.getString("contained_field")
                            val containment =
                                if (field == null) {
                                    null
                                } else {
                                    NamespaceContainment(
                                        field = field,
                                        value = rs.getLong("contained_value"),
                                        org = rs.getString("contained_org"),
                                    )
                                }
                            NamespaceInfo(
                                namespaceId = rs.getLong("namespace_id"),
                                name = rs.getString("name"),
                                containment = containment,
                            )
                        }
                        .findOne()
                        .orElseThrow { HoglakeException.Forbidden("access denied") }
                namespaceFence.check(fencedNs)
            }
            val dataPath = resolveDataPath(catalog, cat.dataPath)
            val (normalized, path) = UploadProtocol.buildUploadTarget(prefix, kind, dataPath)
            h.createUpdate(
                """
                INSERT INTO hog_upload (catalog_id, upload_id, owner, prefix, path, file_kind)
                VALUES (:catalog, :id, :owner, :prefix, :path, :kind)
                ON CONFLICT (catalog_id, upload_id) DO NOTHING
                """,
            ).bind("catalog", cat.catalogId).bind("id", id).bind("owner", owner)
                .bind("prefix", normalized).bind("path", path).bind("kind", kind).execute()
            val claim =
                h.createQuery(
                    """
                    SELECT upload_id, owner, prefix, path, file_kind, state, expires_at
                    FROM hog_upload
                    WHERE catalog_id = :catalog AND upload_id = :id
                    """,
                ).bind("catalog", cat.catalogId).bind("id", id).map(pgClaimMapper).one()
            verifyStoredClaim(catalog, id, owner, normalized, kind, dataPath, claim)
            claim
        }

    private fun verifyStoredClaim(
        catalog: String,
        id: UUID,
        owner: UUID,
        normalized: String,
        kind: String,
        dataPath: String,
        claim: UploadClaim,
    ) {
        UploadProtocol.verifyClaimIdentity(claim, owner, normalized, kind)
        if (!verifyClaimPath(catalog, dataPath, claim) || !pathStaysUnder(claim.path, "$normalized/")) {
            throw HoglakeException.CommitConflict(
                "upload '$id' has a stored path outside its prefix or the catalog data_path; " +
                    "claim a new upload id",
            )
        }
    }

    override fun renew(
        catalog: String,
        owner: UUID,
    ): Int =
        UploadProtocol.audited("upload_renew", catalog) {
            if (db is PostgresMetadataDb) {
                return@audited db.inTransaction(catalog) { h ->
                    val catalogId = CatalogRepo.require(h, catalog).catalogId
                    renewClaimsPg(h, catalogId, owner)
                }
            }
            val catalogId = db.resolveCatalogId(catalog)
            val d = db.dialect
            val boundOwner = d.bindUuid(owner)
            var updateIdx = -1
            val results =
                db.writeBatch(catalog, "upload-renew") {
                    expectOne(
                        "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                        mapOf("catalogId" to catalogId, "catalog" to catalog),
                    ) { HoglakeException.NotFound("catalog '$catalog'") }
                    updateIdx =
                        execute(
                            """
                            UPDATE hog_upload
                               SET expires_at = ${d.nowPlusSecondsSql("ttl")}
                             WHERE catalog_id = :catalogId AND owner = :owner AND state = 'active'
                            """,
                            mapOf(
                                "catalogId" to catalogId,
                                "owner" to boundOwner,
                                "ttl" to CLAIM_TTL_SECONDS,
                            ),
                        )
                }
            results[updateIdx].affected.toInt()
        }

    override fun abandon(
        catalog: String,
        owner: UUID,
        paths: List<String>,
    ): Int =
        UploadProtocol.audited("upload_abandon", catalog) {
            if (db is PostgresMetadataDb) {
                return@audited db.inTransaction(catalog) { h ->
                    val catalogId = CatalogRepo.require(h, catalog).catalogId
                    UploadProtocol.validateAbandonPaths(paths)
                    if (paths.isEmpty()) return@inTransaction 0
                    val ids =
                        h.createQuery(PG_LOCK_OWNER_PATHS_SQL)
                            .bind("catalog", catalogId)
                            .bind("owner", owner)
                            .bindArray("paths", String::class.java, paths)
                            .mapTo(UUID::class.java)
                            .list()
                    updateLockedPg(h, catalogId, PG_ABANDON_SQL, ids)
                }
            }
            val catalogId = db.resolveCatalogId(catalog)
            UploadProtocol.validateAbandonPaths(paths)
            if (paths.isEmpty()) {
                db.query(
                    catalog,
                    "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                ).firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
                return@audited 0
            }
            val d = db.dialect
            val boundOwner = d.bindUuid(owner)
            val distinctPaths = paths.distinct()
            val updateIndices = mutableListOf<Int>()
            val results =
                db.writeBatch(catalog, "upload-abandon") {
                    expectOne(
                        "SELECT COUNT(*) FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                        mapOf("catalogId" to catalogId, "catalog" to catalog),
                    ) { HoglakeException.NotFound("catalog '$catalog'") }
                    for (chunk in distinctPaths.chunked(PATH_IN_CHUNK_SIZE)) {
                        val params =
                            buildMap<String, Any?>(chunk.size + 2) {
                                put("catalogId", catalogId)
                                put("owner", boundOwner)
                                chunk.forEachIndexed { i, p -> put("p$i", p) }
                            }
                        val placeholders = chunk.indices.joinToString(", ") { ":p$it" }
                        updateIndices +=
                            execute(
                                """
                                UPDATE hog_upload
                                   SET state = 'abandoned'
                                 WHERE catalog_id = :catalogId
                                   AND owner = :owner
                                   AND state = 'active'
                                   AND path IN ($placeholders)
                                """,
                                params,
                            )
                    }
                }
            updateIndices.sumOf { results[it].affected.toInt() }
        }

    override fun scheduleExpired(
        catalog: String,
        limit: Int,
    ): Int =
        UploadProtocol.audited("upload_schedule_expired", catalog) {
            UploadProtocol.validateScheduleLimit(limit)
            db.inOperation(catalog, "upload schedule expired") {
                val catalogId = db.resolveCatalogId(catalog)
                val d = db.dialect
                val predicate = candidatePredicate(d)
                val readResults =
                    db.readBatch(catalog) {
                        query(
                            "SELECT catalog_id FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                            mapOf("catalogId" to catalogId, "catalog" to catalog),
                        )
                        query(
                            """
                            SELECT upload_id FROM hog_upload
                             WHERE catalog_id = :catalogId AND $predicate
                             ORDER BY last_scheduled_at NULLS FIRST, upload_id
                             LIMIT :limit
                            """,
                            mapOf(
                                "catalogId" to catalogId,
                                "retention" to ledgerRetentionSeconds,
                                "limit" to limit,
                            ),
                        )
                    }
                if (readResults[0].firstRow() == null) {
                    throw HoglakeException.NotFound("catalog '$catalog'")
                }
                val candidateIds = readResults[1].rows.map { it.uuid("upload_id") }
                if (db is PostgresMetadataDb) {
                    candidateIds.sumOf { id ->
                        db.inTransaction(catalog) { h -> fenceAndQueuePg(h, catalogId, id) }
                    }
                } else {
                    candidateIds.sumOf { id -> fenceAndQueue(catalog, catalogId, id) }
                }
            }
        }

    private fun fenceAndQueuePg(
        h: Handle,
        catalogId: Long,
        id: UUID,
    ): Int {
        val fenced =
            h.createQuery(
                """
                UPDATE hog_upload SET state = 'abandoned', last_scheduled_at = now()
                WHERE catalog_id = :catalog AND upload_id = :id AND $PG_CANDIDATE_PREDICATE
                RETURNING path, file_kind
                """,
            ).bind("catalog", catalogId).bind("id", id).bind("retention", ledgerRetentionSeconds)
                .map { rs, _ -> rs.getString("path") to rs.getString("file_kind") }
                .findOne().orElse(null) ?: return 0
        val (path, kind) = fenced
        h.createUpdate(PG_QUEUE_ABANDONED_UPLOAD_SQL)
            .bind("catalog", catalogId).bind("path", path).bind("kind", kind).execute()
        return 1
    }

    private fun fenceAndQueue(
        catalog: String,
        catalogId: Long,
        id: UUID,
    ): Int {
        val d = db.dialect
        val predicate = candidatePredicate(d)
        val boundId = d.bindUuid(id)
        val notQualified = HoglakeException.CommitConflict("upload candidate no longer qualifies")
        return try {
            db.writeBatch(catalog, "upload-sweep") {
                affectOne(
                    """
                    UPDATE hog_upload
                       SET state = 'abandoned', last_scheduled_at = ${d.nowSql()}
                     WHERE catalog_id = :catalogId
                       AND upload_id = :uploadId
                       AND $predicate
                    """,
                    mapOf(
                        "catalogId" to catalogId,
                        "uploadId" to boundId,
                        "retention" to ledgerRetentionSeconds,
                    ),
                ) { notQualified }
                execute(
                    """
                    INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason, scheduled_at)
                    SELECT :catalogId, u.path, u.file_kind, 'trino_upload', ${d.nowSql()}
                      FROM hog_upload u
                     WHERE u.catalog_id = :catalogId
                       AND u.upload_id = :uploadId
                       AND NOT EXISTS (
                           SELECT 1 FROM hog_file_removal r
                            WHERE r.catalog_id = :catalogId
                              AND r.path = u.path
                              AND r.drained_at IS NULL
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM hog_data_file f
                            WHERE f.catalog_id = :catalogId
                              AND f.path = u.path
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM hog_delete_file df
                            WHERE df.catalog_id = :catalogId
                              AND df.path = u.path
                       )
                    """,
                    mapOf(
                        "catalogId" to catalogId,
                        "uploadId" to boundId,
                    ),
                )
            }
            1
        } catch (e: HoglakeException.CommitConflict) {
            if (e === notQualified) 0 else throw e
        }
    }

    private fun mapClaim(row: MetadataRow): UploadClaim =
        UploadClaim(
            uploadId = row.uuid("upload_id"),
            owner = row.uuid("owner"),
            prefix = row.string("prefix"),
            path = row.string("path"),
            fileKind = row.string("file_kind"),
            state = row.string("state"),
            expiresAt = row.instant("expires_at"),
        )

    internal companion object {
        private const val CLAIM_TTL_SECONDS: Long = 24L * 60L * 60L
        private const val PATH_IN_CHUNK_SIZE: Int = 200

        private const val PG_CANDIDATE_PREDICATE =
            """
            ((state = 'active' AND expires_at <= now())
             OR (state = 'abandoned'
                 AND (last_scheduled_at IS NULL
                      OR last_scheduled_at <= now() - make_interval(secs => :retention))))
            """

        /**
         * Locks the active claims of `:owner` in `upload_id` order and returns
         * their ids (`FOR NO KEY UPDATE`). EXPLAINed directly by
         * `UploadLockPlanIntegrationTest`.
         */
        internal const val PG_LOCK_OWNER_CLAIMS_SQL: String =
            """
            SELECT upload_id FROM hog_upload
            WHERE catalog_id = :catalog AND owner = :owner AND state = 'active'
            ORDER BY upload_id
            FOR NO KEY UPDATE
            """

        /**
         * Locks the active claims of `:owner` among `:paths` in `upload_id`
         * order (`FOR NO KEY UPDATE`). EXPLAINed by
         * `UploadLockPlanIntegrationTest`.
         */
        internal const val PG_LOCK_OWNER_PATHS_SQL: String =
            """
            SELECT upload_id FROM hog_upload
            WHERE catalog_id = :catalog AND owner = :owner AND path = ANY(:paths) AND state = 'active'
            ORDER BY upload_id
            FOR NO KEY UPDATE
            """

        /**
         * Pushes out the expiry of the locked claims `:ids` via the primary
         * key. Kept as a separate statement after [PG_LOCK_OWNER_CLAIMS_SQL] so
         * concurrent renewals of one owner do not re-check rewritten rows
         * quadratically. EXPLAINed by `UploadLockPlanIntegrationTest`.
         */
        internal const val PG_RENEW_SQL: String =
            """
            UPDATE hog_upload SET expires_at = now() + interval '24 hours'
            WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """

        /**
         * Fences the locked claims `:ids` via the primary key, like
         * [PG_RENEW_SQL]. EXPLAINed by `UploadLockPlanIntegrationTest`.
         */
        internal const val PG_ABANDON_SQL: String =
            """
            UPDATE hog_upload SET state = 'abandoned'
            WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """

        /**
         * Reclaim insert for a fenced upload claim on PostgreSQL. EXPLAINed by
         * `V16FileRemovalPathIndexMigrationIntegrationTest`.
         */
        internal const val PG_QUEUE_ABANDONED_UPLOAD_SQL: String =
            """
            INSERT INTO hog_file_removal (catalog_id, path, file_kind, reason)
            SELECT :catalog, :path, :kind, 'trino_upload'
            WHERE NOT EXISTS (SELECT 1 FROM hog_file_removal
                    WHERE catalog_id = :catalog AND path = :path AND drained_at IS NULL)
              AND NOT EXISTS (SELECT 1 FROM hog_data_file
                    WHERE catalog_id = :catalog AND path = :path)
              AND NOT EXISTS (SELECT 1 FROM hog_delete_file
                    WHERE catalog_id = :catalog AND path = :path)
            """

        private val pgClaimMapper =
            org.jdbi.v3.core.mapper.RowMapper { rs, _ ->
                UploadClaim(
                    rs.getObject("upload_id", UUID::class.java),
                    rs.getObject("owner", UUID::class.java),
                    rs.getString("prefix"),
                    rs.getString("path"),
                    rs.getString("file_kind"),
                    rs.getString("state"),
                    rs.getTimestamp("expires_at").toInstant(),
                )
            }

        internal fun renewClaimsPg(
            h: Handle,
            catalogId: Long,
            owner: UUID,
        ): Int {
            val ids =
                h.createQuery(PG_LOCK_OWNER_CLAIMS_SQL).bind("catalog", catalogId).bind("owner", owner)
                    .mapTo(UUID::class.java).list()
            return updateLockedPg(h, catalogId, PG_RENEW_SQL, ids)
        }

        private fun updateLockedPg(
            h: Handle,
            catalogId: Long,
            sql: String,
            ids: List<UUID>,
        ): Int {
            if (ids.isEmpty()) return 0
            return h.createUpdate(sql).bind("catalog", catalogId).bindArray("ids", UUID::class.java, ids).execute()
        }

        private fun candidatePredicate(d: SqlDialect): String =
            """
            ((state = 'active' AND expires_at <= ${d.nowSql()})
             OR (state = 'abandoned'
                 AND (last_scheduled_at IS NULL
                      OR last_scheduled_at <= ${d.nowMinusSecondsSql("retention")})))
            """
    }
}
