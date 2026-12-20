package com.posthog.hoglake.service

import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.db.PostgresSqlDialect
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
 * ## PostgreSQL locking contract
 * None of the claim transitions take the per-catalog commit lock, and they
 * must not: a writer claims one upload per OUTPUT FILE, so taking the commit
 * lock here would serialize the catalog's commit tail once per file with no
 * backpressure. Claim paths are server-generated random UUIDs, the claim
 * INSERT is `ON CONFLICT DO NOTHING`, and the one transition that must not
 * race — [UploadService.register], settling a claim as part of a publication —
 * runs inside the commit transaction and takes the claim rows `FOR UPDATE`.
 *
 * What replaces the commit lock is row-level semantics: every transition
 * re-checks `state` in the statement that takes the claim's row lock, so under
 * READ COMMITTED one that waited on [UploadService.register]'s row lock
 * re-evaluates the predicate against the committed row and declines to clobber
 * a settled claim.
 *
 * With no commit lock above them, every PostgreSQL statement that locks more
 * than one claim row ([renew], [abandon], [UploadService.register]) takes them
 * in `upload_id` order (`PG_LOCK_OWNER_CLAIMS_SQL` / `PG_LOCK_OWNER_PATHS_SQL`
 * followed by `PG_RENEW_SQL` / `PG_ABANDON_SQL`). A plain multi-row UPDATE
 * locks rows in plan order, which is unstable across row moves and causes
 * concurrent renewals of one owner to deadlock (40P01).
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
            UploadProtocol.validateKind(kind)
            val catalogId = db.resolveCatalogId(catalog)
            val d = db.dialect
            val catRes =
                db.query(
                    catalog,
                    "SELECT data_path FROM hog_catalog WHERE catalog_id = :catalogId AND name = :catalog",
                    mapOf("catalogId" to catalogId, "catalog" to catalog),
                )
            val catRow = catRes.firstRow() ?: throw HoglakeException.NotFound("catalog '$catalog'")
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
            val dataPath =
                resolveServedDataPath?.invoke(catalog, cat.dataPath, null)
                    ?: resolveDataPath(catalog, cat.dataPath)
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
            val d = db.dialect
            require(d.engine != DbEngine.POSTGRES) {
                "PostgreSQL upload renew requires PostgresMetadataDb for upload_id-ordered row locking"
            }
            val catalogId = db.resolveCatalogId(catalog)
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
            val d = db.dialect
            require(d.engine != DbEngine.POSTGRES) {
                "PostgreSQL upload abandon requires PostgresMetadataDb for upload_id-ordered row locking"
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
        val predicate = candidatePredicate(PostgresSqlDialect)
        val fenced =
            h.createQuery(
                """
                UPDATE hog_upload SET state = 'abandoned', last_scheduled_at = now()
                WHERE catalog_id = :catalog AND upload_id = :id AND $predicate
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
        var notQualified: HoglakeException.CommitConflict? = null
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
                ) {
                    HoglakeException.CommitConflict("upload candidate no longer qualifies").also {
                        notQualified = it
                    }
                }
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

        /**
         * Locks the active claims of `:owner` in `upload_id` order and returns
         * their ids (`FOR NO KEY UPDATE`, the lock the UPDATE that follows
         * takes).
         *
         * Binds `:catalog` and `:owner`. `internal`, like the other statements
         * here, so `UploadLockPlanIntegrationTest` can EXPLAIN what production
         * runs.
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
         * order, like [PG_LOCK_OWNER_CLAIMS_SQL].
         *
         * Binds `:catalog`, `:owner`, and `:paths`.
         */
        internal const val PG_LOCK_OWNER_PATHS_SQL: String =
            """
            SELECT upload_id FROM hog_upload
            WHERE catalog_id = :catalog AND owner = :owner AND path = ANY(:paths) AND state = 'active'
            ORDER BY upload_id
            FOR NO KEY UPDATE
            """

        /**
         * Pushes out the expiry of the locked claims `:ids`. No `state`
         * predicate: the lock step re-checked it, and the rows cannot change
         * while this transaction holds them. A `state` predicate here would
         * also make the partial indexes eligible, and with statistics taken
         * while no claim was active, the planner then drives the UPDATE from
         * `hog_upload_owner` on `catalog_id` alone and filters every active
         * claim of the catalog against the ids. Without one, the primary key is
         * the only index on both columns.
         *
         * Kept as a separate statement after [PG_LOCK_OWNER_CLAIMS_SQL] so
         * concurrent renewals of one owner do not re-check rewritten rows
         * quadratically. Binds `:catalog` and `:ids`. EXPLAINed by
         * `UploadLockPlanIntegrationTest`.
         */
        internal const val PG_RENEW_SQL: String =
            """
            UPDATE hog_upload SET expires_at = now() + interval '24 hours'
            WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """

        /**
         * Fences the locked claims `:ids` via the primary key, like
         * [PG_RENEW_SQL] (no `state` predicate for the same plan reason).
         *
         * Binds `:catalog` and `:ids`. EXPLAINed by
         * `UploadLockPlanIntegrationTest`.
         */
        internal const val PG_ABANDON_SQL: String =
            """
            UPDATE hog_upload SET state = 'abandoned'
            WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """

        /**
         * The reclaim insert for a fenced upload claim (formerly
         * `UploadService.QUEUE_ABANDONED_UPLOAD_SQL`, referenced under that
         * name in V16/V17/V21 migration comments): queue the abandoned object's
         * path, unless the queue already owns it or a file row still claims it.
         * `internal` so `V16FileRemovalPathIndexMigrationIntegrationTest` can
         * EXPLAIN what production runs rather than a restatement of it.
         *
         * The first `NOT EXISTS` is indexed by V16 (`hog_file_removal_undrained_path`
         * on `(catalog_id, path) WHERE drained_at IS NULL`); it is a guard and
         * not a uniqueness constraint, so two concurrent sweeps can both pass
         * it under READ COMMITTED. The other two probe `hog_data_file` /
         * `hog_delete_file` via V17's `hog_data_file_path` / `hog_delete_file_path`.
         *
         * Binds `:catalog`, `:path`, `:kind`. No interpolated values.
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

        /**
         * Single definition of the sweep candidate predicate, shared between
         * candidate selection in [scheduleExpired] and the per-row fence in
         * [fenceAndQueuePg] / [fenceAndQueue]. Keeping both derived from this
         * one function prevents the fence from ever checking a weaker condition
         * than the select (which would silently abandon a claim renewed in the
         * gap between select and fence).
         */
        private fun candidatePredicate(d: SqlDialect): String =
            """
            ((state = 'active' AND expires_at <= ${d.nowSql()})
             OR (state = 'abandoned'
                 AND (last_scheduled_at IS NULL
                      OR last_scheduled_at <= ${d.nowMinusSecondsSql("retention")})))
            """
    }
}
