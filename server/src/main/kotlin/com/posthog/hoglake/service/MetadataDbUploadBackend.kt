package com.posthog.hoglake.service

import com.posthog.hoglake.db.DbEngine
import com.posthog.hoglake.db.MetadataDb
import com.posthog.hoglake.db.MetadataRow
import com.posthog.hoglake.db.SqlDialect
import com.posthog.hoglake.db.StringArrayParam
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.store.NamespaceFence
import java.util.UUID

/**
 * Shared [UploadBackend] backed by [MetadataDb] on the converged `hog_upload`
 * and `hog_file_removal` schema.
 *
 * Implements the full upload-claim state machine (`claim`, `renew`, `abandon`,
 * `scheduleExpired`) identically on PostgreSQL and converged SQLite. Optional
 * [resolveDataPath] and [verifyClaimPath] hooks let Hoglite enforce its
 * trusted manifest `data_path` placement without duplicating the state machine.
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
            UploadProtocol.verifyClaimIdentity(claim, owner, normalized, kind)
            if (!verifyClaimPath(catalog, dataPath, claim) || !pathStaysUnder(claim.path, "$normalized/")) {
                throw HoglakeException.CommitConflict(
                    "upload '$id' has a stored path outside its prefix or the catalog data_path; " +
                        "claim a new upload id",
                )
            }
            claim
        }

    override fun renew(
        catalog: String,
        owner: UUID,
    ): Int =
        UploadProtocol.audited("upload_renew", catalog) {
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
                        if (d.engine == DbEngine.POSTGRES) {
                            // Lock active claims in upload_id order and update ONLY the locked
                            // rows so newly inserted claims cannot be touched out of lock order.
                            execute(
                                """
                                WITH locked AS (
                                    SELECT upload_id FROM hog_upload
                                     WHERE catalog_id = :catalogId AND owner = :owner AND state = 'active'
                                     ORDER BY upload_id
                                     FOR NO KEY UPDATE
                                )
                                UPDATE hog_upload u
                                   SET expires_at = ${d.nowPlusSecondsSql("ttl")}
                                  FROM locked
                                 WHERE u.catalog_id = :catalogId AND u.upload_id = locked.upload_id
                                """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "owner" to boundOwner,
                                    "ttl" to CLAIM_TTL_SECONDS,
                                ),
                            )
                        } else {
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
                }
            results[updateIdx].affected.toInt()
        }

    override fun abandon(
        catalog: String,
        owner: UUID,
        paths: List<String>,
    ): Int =
        UploadProtocol.audited("upload_abandon", catalog) {
            UploadProtocol.validateAbandonPaths(paths)
            val catalogId = db.resolveCatalogId(catalog)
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
                    if (d.engine == DbEngine.POSTGRES) {
                        // Lock all matching rows for the entire request in catalog-wide
                        // upload_id order and update ONLY those locked rows in one statement.
                        updateIndices +=
                            execute(
                                """
                                WITH locked AS (
                                    SELECT upload_id FROM hog_upload
                                     WHERE catalog_id = :catalogId
                                       AND owner = :owner
                                       AND state = 'active'
                                       AND path = ANY(:paths)
                                     ORDER BY upload_id
                                     FOR NO KEY UPDATE
                                )
                                UPDATE hog_upload u
                                   SET state = 'abandoned'
                                  FROM locked
                                 WHERE u.catalog_id = :catalogId AND u.upload_id = locked.upload_id
                                """,
                                mapOf(
                                    "catalogId" to catalogId,
                                    "owner" to boundOwner,
                                    "paths" to StringArrayParam(distinctPaths),
                                ),
                            )
                    } else {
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
                candidateIds.sumOf { id -> fenceAndQueue(catalog, catalogId, id) }
            }
        }

    private fun fenceAndQueue(
        catalog: String,
        catalogId: Long,
        id: UUID,
    ): Int {
        val d = db.dialect
        val predicate = candidatePredicate(d)
        val boundId = d.bindUuid(id)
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
                ) { NOT_QUALIFIED }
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
            if (e === NOT_QUALIFIED) 0 else throw e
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

    private companion object {
        private const val CLAIM_TTL_SECONDS: Long = 24L * 60L * 60L
        private const val PATH_IN_CHUNK_SIZE: Int = 200
        private val NOT_QUALIFIED = HoglakeException.CommitConflict("upload candidate no longer qualifies")

        private fun candidatePredicate(d: SqlDialect): String =
            """
            ((state = 'active' AND expires_at <= ${d.nowSql()})
             OR (state = 'abandoned'
                 AND (last_scheduled_at IS NULL
                      OR last_scheduled_at <= ${d.nowMinusSecondsSql("retention")})))
            """
    }
}
