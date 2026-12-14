package com.posthog.hoglake.service

import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.pathStaysUnder
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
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
 * None of the claim transitions take the per-catalog commit lock, and
 * they must not: a writer claims one upload per OUTPUT FILE, so a wide
 * INSERT took the lock that serializes the whole catalog's commit tail
 * once per file, with an unbounded wait (no lock_timeout, so no
 * backpressure either) — the one lock whose hold time is the catalog's
 * write throughput. It bought nothing. Claim paths are server-generated
 * random UUIDs, the claim INSERT is ON CONFLICT DO NOTHING, and the one
 * transition that must not race — [register], settling a claim as part
 * of a publication — runs inside the commit transaction and takes the
 * claim rows FOR UPDATE.
 *
 * What replaces the lock is row-level semantics: every transition
 * re-checks `state` in the statement that takes the claim's row lock, so
 * under READ COMMITTED one that waited on [register]'s row lock
 * re-evaluates the predicate against the committed row and declines to
 * clobber a settled claim.
 *
 * And with no lock above them, the row locks need an order of their own:
 * every statement here that locks more than one claim row ([renew],
 * [abandon], [register]) takes them in `upload_id` order. A plain
 * multi-row UPDATE locks rows in the order its plan reaches them, and
 * that order is not stable: updates move rows, and two plans of one
 * statement can visit them differently. Two renewals of one owner each
 * held a row the other waited on, and Postgres aborted one as a
 * deadlock, which the writer saw as a 500. Every writer of an operation
 * renews the claims of the same owner when it finishes, so this is the
 * common case, not a corner.
 */
class UploadService(
    private val jdbi: Jdbi,
    /**
     * How long an abandoned tombstone rests between [scheduleExpired]
     * sweeps. Deliberately the DRAINED-LEDGER retention: a tombstone is
     * re-offered only once the removal ledger row from the previous
     * offer could have been purged, so the sweep cannot spin on the same
     * rows (CleanupService, HOGLAKE_REMOVAL_LEDGER_RETENTION_SECONDS).
     */
    private val ledgerRetentionSeconds: Long = CleanupService.LEDGER_RETENTION_SECONDS,
) : UploadBackend {
    override fun claim(
        catalog: String,
        id: UUID,
        owner: UUID,
        prefix: String,
        kind: String,
        namespaceFence: NamespaceFence?,
    ): UploadClaim =
        inCatalog(catalog, "upload_claim") { h, catalogId ->
            if (kind !in setOf("data", "delete")) throw HoglakeException.Validation("invalid upload file_kind")
            val normalized = prefix.trimEnd('/')
            val cat = CatalogRepo.require(h, catalog)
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
                        .bind("catalogId", catalogId)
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
            val path = "$normalized/trino-upload/${UUID.randomUUID()}.${if (kind == "data") "parquet" else "puffin"}"
            val root = cat.dataPath.trimEnd('/') + "/"
            if (!pathStaysUnder(path, root)) {
                throw HoglakeException.Validation("upload prefix must stay under the catalog data_path")
            }
            // The path is a fresh random UUID, so this INSERT races nothing;
            // ON CONFLICT DO NOTHING makes a retry of the SAME upload_id
            // idempotent, and the identity check below rejects a reuse that
            // changed the definition.
            h.createUpdate(
                """
                INSERT INTO hog_upload (catalog_id, upload_id, owner, prefix, path, file_kind)
                VALUES (:catalog, :id, :owner, :prefix, :path, :kind)
                ON CONFLICT (catalog_id, upload_id) DO NOTHING
            """,
            ).bind("catalog", catalogId).bind("id", id).bind("owner", owner)
                .bind("prefix", normalized).bind("path", path).bind("kind", kind).execute()
            val claim = load(h, catalogId, id)
            if (claim.owner != owner || claim.prefix != normalized || claim.fileKind != kind) {
                throw HoglakeException.CommitConflict("upload identity was reused with a different definition")
            }
            claim
        }

    /** Renewal may win against expiry, but can never revive a fenced claim. */
    override fun renew(
        catalog: String,
        owner: UUID,
    ): Int = inCatalog(catalog, "upload_renew") { h, catalogId -> renewClaims(h, catalogId, owner) }

    override fun abandon(
        catalog: String,
        owner: UUID,
        paths: List<String>,
    ): Int =
        inCatalog(catalog, "upload_abandon") { h, catalogId ->
            if (paths.size > 10000) throw HoglakeException.Validation("too many upload paths")
            // Registered claims are immutable: abort cannot retract a publication with an unknown response.
            // The state predicate is what enforces that without the commit lock (see [renewClaims]).
            val ids =
                h.createQuery(LOCK_OWNER_PATHS_SQL)
                    .bind("catalog", catalogId).bind("owner", owner).bindArray("paths", String::class.java, paths)
                    .mapTo(UUID::class.java).list()
            updateLocked(h, catalogId, ABANDON_SQL, ids)
        }

    /** Explicit operator action only. No new background sweep is enabled by this feature. */
    override fun scheduleExpired(
        catalog: String,
        limit: Int,
    ): Int =
        com.posthog.hoglake.observability.Audit.audited("upload_schedule_expired", catalog, null) {
            if (limit !in 1..10000) throw HoglakeException.Validation("limit must be between 1 and 10000")
            val catalogId =
                jdbi.withHandleUnchecked { h -> CatalogRepo.require(h, catalog).catalogId }
            // Candidates: expired active claims, plus abandoned tombstones
            // that have RESTED. Re-offering every tombstone on every sweep
            // made the sweep's cost grow with the catalog's whole upload
            // history and re-queued paths whose previous removal row was
            // still in the ledger; resting them for the ledger retention
            // means a tombstone is re-offered only once the earlier row
            // could have been purged. (A PUT already in flight when the
            // claim was fenced can still land after an earlier DELETE, so
            // tombstones stay re-offerable — just not every sweep.)
            val claims =
                jdbi.withHandleUnchecked { h ->
                    h.createQuery(
                        """
                SELECT upload_id FROM hog_upload
                WHERE catalog_id = :catalog AND $CANDIDATE_PREDICATE
                ORDER BY last_scheduled_at NULLS FIRST, upload_id LIMIT :limit
            """,
                    ).bind("catalog", catalogId).bind("limit", limit)
                        .bind("retention", ledgerRetentionSeconds).mapTo(UUID::class.java).list()
                }
            // ONE SHORT TRANSACTION PER CANDIDATE, deliberately not one
            // transaction over all of them. Each fence takes that claim's
            // row lock, and a publication registering that very path waits
            // on it WHILE HOLDING the catalog commit lock — so a single
            // transaction spanning up to 10,000 rows would convoy the whole
            // catalog behind this sweep, which is the opposite of the point
            // of taking the commit lock off this path. Selection above is
            // still one query; a candidate that stops qualifying between
            // the two is rejected by the fence, not by the snapshot.
            try {
                claims.sumOf { id -> jdbi.inTransactionUnchecked { h -> fenceAndQueue(h, catalogId, id) } }
            } catch (e: org.jdbi.v3.core.statement.UnableToExecuteStatementException) {
                // The queue INSERT after a fence takes no commit lock either:
                // a catalog drop that commits mid-sweep fails its foreign key.
                // (Or deadlocks it first — CatalogService.dropCatalog's LOCK
                // ORDER — which stays a 500 to retry.)
                if (Pg.isCatalogForeignKeyViolation(e)) throw HoglakeException.NotFound("catalog '$catalog'")
                throw e
            }
        }

    /**
     * Fence one claim and queue its path. Returns 1 if the claim was
     * fenced, 0 if it stopped qualifying.
     */
    private fun fenceAndQueue(
        h: Handle,
        catalogId: Long,
        id: UUID,
    ): Int {
        // Fence and read in ONE statement that RE-CHECKS the candidate
        // predicate — not merely `state <> 'registered'`. Under READ
        // COMMITTED this UPDATE waits on any concurrent transaction's row
        // lock and then re-evaluates its WHERE against the committed row,
        // which is what the catalog commit lock used to buy. Two things
        // can have happened since the candidate query: a publication
        // settled the claim ('registered'), or a RENEW pushed expires_at
        // out by 24 hours. Both must win — renewUploads promises a
        // renewal beats expiry, and abandoning a just-renewed claim would
        // queue a path whose writer is still going to register it.
        val fenced =
            h.createQuery(
                """
            UPDATE hog_upload SET state = 'abandoned', last_scheduled_at = now()
            WHERE catalog_id = :catalog AND upload_id = :id AND $CANDIDATE_PREDICATE
            RETURNING path, file_kind
        """,
            ).bind("catalog", catalogId).bind("id", id).bind("retention", ledgerRetentionSeconds)
                .map { rs, _ -> rs.getString("path") to rs.getString("file_kind") }
                .findOne().orElse(null) ?: return 0
        val (path, kind) = fenced
        // Queue membership is never authorization (CleanupService
        // liveness-checks every path at drain time), but a path a file row
        // already claims must not even be OFFERED: it would show up in the
        // drain as a still_referenced invariant violation, which is an
        // alert, every run, forever.
        h.createUpdate(QUEUE_ABANDONED_UPLOAD_SQL)
            .bind("catalog", catalogId).bind("path", path).bind("kind", kind).execute()
        return 1
    }

    private fun <T> inCatalog(
        catalog: String,
        action: String,
        block: (Handle, Long) -> T,
    ): T =
        com.posthog.hoglake.observability.Audit.audited(action, catalog, null) {
            try {
                jdbi.inTransactionUnchecked { h ->
                    val catalogId = CatalogRepo.require(h, catalog).catalogId
                    block(h, catalogId)
                }
            } catch (e: org.jdbi.v3.core.statement.UnableToExecuteStatementException) {
                // These transitions take no commit lock, so a claim that
                // resolved the catalog and then queued on a catalog drop's
                // row lock (CatalogRepo.lockForDrop) fails its foreign key
                // once the drop commits. That is the drop winning a race —
                // a 404, the same answer the request gets one millisecond
                // later — not a server fault.
                if (Pg.isCatalogForeignKeyViolation(e)) {
                    throw HoglakeException.NotFound("catalog '$catalog'")
                }
                throw e
            }
        }

    companion object {
        /**
         * What makes a claim sweepable, used VERBATIM by both the
         * candidate query and the fence that re-checks it. One constant,
         * because the two drifting apart is the bug: the fence used to
         * check only `state <> 'registered'`, so a renewal that landed
         * between them was silently abandoned. A compile-time fragment
         * with no interpolated values (invariant 9 intact); :retention is
         * a bound parameter.
         */
        private const val CANDIDATE_PREDICATE =
            """
            ((state = 'active' AND expires_at <= now())
             OR (state = 'abandoned'
                 AND (last_scheduled_at IS NULL
                      OR last_scheduled_at <= now() - make_interval(secs => :retention))))
            """

        /**
         * [renew], in the transaction of [h]: pushes out the expiry of the
         * active claims of [owner], and returns how many it renewed.
         *
         * [LOCK_OWNER_CLAIMS_SQL] locks them in `upload_id` order (see the
         * class comment). Its `state = 'active'` is the fence, re-evaluated
         * after any row-lock wait (READ COMMITTED), so a claim that a
         * concurrent publication settled as 'registered' — or a sweep fenced
         * as 'abandoned' — is never revived by a renewal that read it first.
         * [RENEW_SQL] then updates the rows this transaction holds. `internal`
         * so a test can place a renewal between two steps of another
         * transition.
         */
        internal fun renewClaims(
            h: Handle,
            catalogId: Long,
            owner: UUID,
        ): Int {
            val ids =
                h.createQuery(LOCK_OWNER_CLAIMS_SQL).bind("catalog", catalogId).bind("owner", owner)
                    .mapTo(UUID::class.java).list()
            return updateLocked(h, catalogId, RENEW_SQL, ids)
        }

        /**
         * Runs [sql], an UPDATE of claim rows by `:ids`, over the [ids] this
         * transaction has locked. A statement of its own, after the lock:
         * its snapshot is taken after the rows were locked, so it reads them
         * as they are and re-checks nothing. In the statement that locks
         * them, a renewal that waited behind another one would re-check every
         * row that the first had rewritten against the whole id array, which
         * Postgres does not hash when a sub-select makes it: quadratic in the
         * owner's claims (eight renewals of 40,000 claims took 13-15 s, and
         * take 5-7 s this way).
         */
        private fun updateLocked(
            h: Handle,
            catalogId: Long,
            sql: String,
            ids: List<UUID>,
        ): Int {
            if (ids.isEmpty()) return 0
            return h.createUpdate(sql).bind("catalog", catalogId).bindArray("ids", UUID::class.java, ids).execute()
        }

        /**
         * [renewClaims]: locks the active claims of `:owner` in `upload_id`
         * order and returns their ids. `FOR NO KEY UPDATE`, the lock that the
         * UPDATE that follows takes.
         *
         * Binds `:catalog` and `:owner`. `internal`, like the other
         * statements here, so `UploadLockPlanIntegrationTest` can EXPLAIN
         * what production runs.
         */
        internal const val LOCK_OWNER_CLAIMS_SQL: String =
            """
            SELECT upload_id FROM hog_upload
            WHERE catalog_id = :catalog AND owner = :owner AND state = 'active'
            ORDER BY upload_id
            FOR NO KEY UPDATE
            """

        /**
         * [abandon]: locks the active claims of `:owner` among `:paths`, like
         * [LOCK_OWNER_CLAIMS_SQL].
         *
         * Binds `:catalog`, `:owner` and `:paths`.
         */
        internal const val LOCK_OWNER_PATHS_SQL: String =
            """
            SELECT upload_id FROM hog_upload
            WHERE catalog_id = :catalog AND owner = :owner AND path = ANY(:paths) AND state = 'active'
            ORDER BY upload_id
            FOR NO KEY UPDATE
            """

        /**
         * [renewClaims]: pushes out the expiry of the locked claims `:ids`.
         * No `state` predicate: the lock re-checked it, and the rows cannot
         * change while this transaction holds them. A `state` predicate here
         * would also make the partial indexes eligible, and with statistics
         * taken while no claim was active, the planner then drives the UPDATE
         * from `hog_upload_owner` on `catalog_id` alone and filters every
         * active claim of the catalog against the ids. Without one, the
         * primary key is the only index on both columns.
         *
         * Binds `:catalog` and `:ids`.
         */
        internal const val RENEW_SQL: String =
            """
            UPDATE hog_upload SET expires_at = now() + interval '24 hours'
            WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """

        /**
         * [abandon]: fences the locked claims `:ids`, like [RENEW_SQL].
         *
         * Binds `:catalog` and `:ids`.
         */
        internal const val ABANDON_SQL: String =
            """
            UPDATE hog_upload SET state = 'abandoned'
            WHERE catalog_id = :catalog AND upload_id = ANY(:ids)
            """

        /**
         * [register]: reads and locks the claims of a publication's
         * `:paths`, in `upload_id` order. A commit runs it VERBATIM as the
         * `claims` CTE of `CommitTail.READ_SQL`, so its plan test covers
         * both.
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

        /**
         * The reclaim insert for a fenced upload claim: queue the
         * abandoned object's path, unless the queue already owns it or a
         * file row still claims it. `internal` so
         * `V16FileRemovalPathIndexMigrationIntegrationTest` can EXPLAIN
         * what production runs rather than a restatement of it.
         *
         * The FIRST `NOT EXISTS` is the one V16 indexes — it shares the
         * commit guard's `(catalog_id, path) WHERE drained_at IS NULL`
         * predicate, and rode the same sequential scan of the catalog's
         * whole queue (#199). It is a GUARD and never a constraint: two
         * concurrent sweeps can both pass it under READ COMMITTED, which
         * is one of the reasons `hog_file_removal_undrained_path` is not
         * unique.
         *
         * The other two probe `hog_data_file` / `hog_delete_file` by
         * path, and V17 indexes those as well —
         * `hog_data_file_path` / `hog_delete_file_path` (catalog_id,
         * path). They were deliberately sequential until then ("a path
         * index there would be paid for by every commit, on the hottest
         * insert in the system, to serve an hourly read"), and what
         * re-decided it was finding the SAME scan on the cleanup
         * drain's commit-lock hold, once per sub-batch, rather than
         * hourly.
         *
         * Binds `:catalog`, `:path`, `:kind`. No interpolated values
         * (invariant 9 intact).
         */
        internal const val QUEUE_ABANDONED_UPLOAD_SQL: String =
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

        private fun load(
            h: Handle,
            catalogId: Long,
            id: UUID,
        ): UploadClaim =
            h.createQuery(
                """
            SELECT upload_id, owner, prefix, path, file_kind, state, expires_at FROM hog_upload
            WHERE catalog_id = :catalog AND upload_id = :id
        """,
            ).bind("catalog", catalogId).bind("id", id).map(claimMapper).one()

        /** Called in the same transaction/lock as file registration and durable publication receipts. */
        internal fun register(
            h: Handle,
            catalogId: Long,
            owner: UUID?,
            files: List<Pair<String, String>>,
        ) {
            if (files.isEmpty()) return
            val kinds = registrationKinds(files)
            // FOR UPDATE: the claim transitions no longer serialize on the
            // catalog commit lock, so this read-then-settle pair holds the
            // rows itself. Without it, abort/expiry could flip a row to
            // 'abandoned' between the state check below and the UPDATE at
            // the end, and the UPDATE — keyed on upload_id alone — would
            // silently revive it. In upload_id order, like every lock on
            // these rows (see the class comment): renewals and aborts do not
            // take the commit lock this transaction holds, so they can lock
            // the same rows at the same time.
            val claims =
                h.createQuery(REGISTER_CLAIMS_SQL)
                    .bind("catalog", catalogId).bindArray("paths", String::class.java, kinds.keys)
                    .map(claimMapper).list()
            // Preserve the existing catalog contract: immutable objects still referenced
            // at a retained snapshot may be referenced again. Ownership never permits
            // rewriting them, and an expired object with no retained reference stays fenced.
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
        ): List<UUID> {
            for (claim in claims) {
                if (claim.state == "registered" && claim.fileKind == kinds[claim.path] &&
                    (claim.path to claim.fileKind) in retained
                ) {
                    continue
                }
                if (claim.state != "active" || claim.owner != owner || claim.fileKind != kinds[claim.path]) {
                    throw HoglakeException.CommitConflict(
                        "upload is fenced, already registered, or belongs to another operation",
                    )
                }
            }
            return claims.filter { it.state == "active" }.map { it.uploadId }
        }
    }
}
