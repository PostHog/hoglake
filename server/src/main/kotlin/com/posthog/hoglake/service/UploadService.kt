package com.posthog.hoglake.service

import com.posthog.hoglake.db.PostgresMetadataDb
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import java.time.Instant
import java.util.UUID

data class UploadClaim(
    val uploadId: UUID,
    val owner: UUID,
    val prefix: String,
    val path: String,
    val fileKind: String,
    val state: String,
    val expiresAt: Instant,
)

/**
 * Durable ownership before PUT. Every transition serializes with publication and physical cleanup.
 *
 * Delegates the [UploadBackend] operations (`claim`, `renew`, `abandon`, `scheduleExpired`)
 * to [MetadataDbUploadBackend] over [PostgresMetadataDb], and retains the in-transaction
 * [register] helper used by [com.posthog.hoglake.commit.CommitService] /
 * [com.posthog.hoglake.commit.CommitTail].
 *
 * None of the claim transitions take the per-catalog commit lock (see
 * [MetadataDbUploadBackend]'s KDoc for the full lock-ordering rationale):
 * [register] runs inside the commit transaction and takes the claim rows
 * `FOR UPDATE` in `upload_id` order, while `renew` and `abandon` lock in the
 * same `upload_id` order with `FOR NO KEY UPDATE` and re-check `state`.
 */
class UploadService(
    jdbi: Jdbi,
    ledgerRetentionSeconds: Long = CleanupService.LEDGER_RETENTION_SECONDS,
) : UploadBackend {
    private val delegate =
        MetadataDbUploadBackend(
            db = PostgresMetadataDb(jdbi),
            ledgerRetentionSeconds = ledgerRetentionSeconds,
        )

    override fun claim(
        catalog: String,
        id: UUID,
        owner: UUID,
        prefix: String,
        kind: String,
        namespaceFence: NamespaceFence?,
    ): UploadClaim = delegate.claim(catalog, id, owner, prefix, kind, namespaceFence)

    /** Renewal may win against expiry, but can never revive a fenced claim. */
    override fun renew(
        catalog: String,
        owner: UUID,
    ): Int = delegate.renew(catalog, owner)

    override fun abandon(
        catalog: String,
        owner: UUID,
        paths: List<String>,
    ): Int = delegate.abandon(catalog, owner, paths)

    /** Explicit operator action only. No new background sweep is enabled by this feature. */
    override fun scheduleExpired(
        catalog: String,
        limit: Int,
    ): Int = delegate.scheduleExpired(catalog, limit)

    companion object {
        /**
         * In-transaction renewal entry point used by tests that interleave a
         * renewal between two steps of a sweep; runs the exact same production
         * SQL as [MetadataDbUploadBackend.renew].
         */
        internal fun renewClaims(
            h: Handle,
            catalogId: Long,
            owner: UUID,
        ): Int = MetadataDbUploadBackend.renewClaimsPg(h, catalogId, owner)

        /**
         * [register]: reads and locks the claims of a publication's `:paths`,
         * in `upload_id` order. A commit runs it VERBATIM as the `claims` CTE
         * of `CommitTail.READ_SQL`, so its plan test covers both.
         *
         * Binds `:catalog` and `:paths`.
         */
        internal const val REGISTER_CLAIMS_SQL: String =
            """
            SELECT upload_id, owner, prefix, path, file_kind, state, expires_at
            FROM hog_upload WHERE catalog_id = :catalog AND path = ANY(:paths)
            ORDER BY upload_id
            FOR UPDATE
            """

        private val claimMapper =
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

        /**
         * Called in the same transaction/lock as file registration and durable
         * publication receipts. Locks the claim rows `FOR UPDATE` in `upload_id`
         * order ([REGISTER_CLAIMS_SQL]) so concurrent `renew`/`abandon`/sweep
         * transitions waiting on the row lock re-evaluate their predicate
         * against the committed `'registered'` row and never clobber a settled
         * claim.
         */
        internal fun register(
            h: Handle,
            catalogId: Long,
            owner: UUID?,
            files: List<Pair<String, String>>,
        ) {
            if (files.isEmpty()) return
            val kinds = registrationKinds(files)
            val claims =
                h.createQuery(REGISTER_CLAIMS_SQL)
                    .bind("catalog", catalogId).bindArray("paths", String::class.java, kinds.keys)
                    .map(claimMapper).list()
            val retained =
                h.createQuery(
                    """
                SELECT path, 'data' AS file_kind FROM hog_data_file
                WHERE catalog_id = :catalog AND path = ANY(:paths)
                UNION
                SELECT path, 'delete' AS file_kind FROM hog_delete_file
                WHERE catalog_id = :catalog AND path = ANY(:paths)
            """,
                ).bind("catalog", catalogId).bindArray(
                    "paths",
                    String::class.java,
                    claims.filter { it.state == "registered" }.map { it.path },
                )
                    .map { rs, _ -> rs.getString("path") to rs.getString("file_kind") }.list().toSet()
            val settle = claimsToSettle(claims, retained, kinds, owner)
            h.createUpdate(
                """
                UPDATE hog_upload SET state = 'registered'
                WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """,
            ).bind("catalog", catalogId).bindArray("ids", UUID::class.java, settle).execute()
        }

        /**
         * The path -> file kind map [register] settles, refusing a path
         * registered as both. Request-only: no claim row is read.
         */
        internal fun registrationKinds(files: List<Pair<String, String>>): Map<String, String> {
            val kinds = files.toMap()
            if (files.any { (path, kind) -> kinds[path] != kind }) {
                throw HoglakeException.Validation("one upload path cannot hold both data and deletion vectors")
            }
            return kinds
        }

        /**
         * [register]'s decision over the claim rows of [kinds]' paths, which
         * the caller has LOCKED (`REGISTER_CLAIMS_SQL`'s `FOR UPDATE`), and
         * the subset of their registered paths a file row still claims
         * ([retained], as (path, file kind)): the ids of the active claims
         * to settle as 'registered', or the refusal. Shared with the commit
         * tail (`CommitTail`), which reads the same rows in its one read
         * statement and settles them in its one write statement.
         */
        internal fun claimsToSettle(
            claims: List<UploadClaim>,
            retained: Set<Pair<String, String>>,
            kinds: Map<String, String>,
            owner: UUID?,
        ): List<UUID> =
            com.posthog.hoglake.commit.CommitProtocol.claimsToSettle(
                claims =
                    claims.map {
                        com.posthog.hoglake.commit.ClaimSettlementRow(
                            id = it.uploadId,
                            owner = it.owner.toString(),
                            path = it.path,
                            fileKind = it.fileKind,
                            state = it.state,
                        )
                    },
                retained = retained,
                kinds = kinds,
                owner = owner,
            )
    }
}
