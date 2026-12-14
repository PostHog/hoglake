package com.posthog.hoglake.service

import com.posthog.hoglake.model.CatalogInfo
import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.ChangesPlan
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitResult
import com.posthog.hoglake.model.ConsumerOffset
import com.posthog.hoglake.model.Containment
import com.posthog.hoglake.model.DataFile
import com.posthog.hoglake.model.DroppedCatalog
import com.posthog.hoglake.model.FileColumnStats
import com.posthog.hoglake.model.FileOrderingBounds
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.FileStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.NamespaceInfo
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.PartitionFieldValues
import com.posthog.hoglake.model.PartitionValues
import com.posthog.hoglake.model.Snapshot
import com.posthog.hoglake.model.SnapshotResolution
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.StatsState
import com.posthog.hoglake.model.StorageUsage
import com.posthog.hoglake.model.TableInfo
import com.posthog.hoglake.model.TableSummaryInfo
import com.posthog.hoglake.model.initialColumns
import com.posthog.hoglake.model.nodeCount
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.DeleteFileReadRepo
import com.posthog.hoglake.persistence.FileRepo
import com.posthog.hoglake.persistence.LayoutRepo
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.OffsetRepo
import com.posthog.hoglake.persistence.Pg
import com.posthog.hoglake.persistence.SnapshotRepo
import com.posthog.hoglake.persistence.SortRepo
import com.posthog.hoglake.persistence.SpecRepo
import com.posthog.hoglake.persistence.StorageUsageRepo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.TierTotalsRepo
import com.posthog.hoglake.persistence.TimeTravelRepo
import com.posthog.hoglake.persistence.ViewRepo
import com.posthog.hoglake.store.NamespaceFence
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.jdbi.v3.core.statement.UnableToExecuteStatementException
import org.jdbi.v3.core.transaction.TransactionIsolationLevel
import java.time.Instant
import java.util.UUID

/**
 * Catalog DDL + read paths. Every DDL operation is one transaction that
 * (1) takes the per-catalog commit lock, (2) allocates the next
 * snapshot id / schema version off hog_catalog, (3) records the
 * snapshot + typed change row, then (4) writes the object rows. The
 * append-commit tail (commit/) follows the same shape.
 *
 * Reads honor the versioned-row rule: visible at S iff
 * begin_snapshot <= S AND (end_snapshot IS NULL OR S < end_snapshot).
 */
class CatalogService(
    private val jdbi: Jdbi,
    /**
     * HOGLAKE_REFUSE_COLLIDING_NAMES: where this service stages the
     * refusal of a name that collides with a live sibling after ASCII
     * case folding. See [CollidingNames].
     */
    internal val collidingNames: CollidingNames = CollidingNames(),
) {
    companion object {
        /** The prefix scan's bound when marking a namespace contained; see setNamespaceContainment. */
        const val CONTAINMENT_SCAN_TIMEOUT_MS = 10_000L
        private val CONTAINMENT_FIELD = Regex("^[a-z][a-z0-9_]{0,62}$")
        private val CONTAINMENT_ORG = Regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

        /**
         * Ceiling on a catalog's `data_path`.
         *
         * S3 keys stop at 1024 bytes and a data_path is only the PREFIX
         * under which keys are built, so anything near this is already
         * unusable — the bound exists because nothing else provided one
         * (the column is `text` with no CHECK, the OpenAPI schema is a
         * bare string), and an unbounded value registered once is echoed
         * by every overlap refusal afterwards.
         */
        const val MAX_DATA_PATH_LENGTH = 512

        /** The characters a Hoglite data_path may hold: see [validateHogliteDataPath]. */
        private val PRINTABLE_ASCII = 0x21..0x7E

        /**
         * data_path shape: `s3://<bucket>[/<key-prefix>]` with a non-empty
         * bucket, no whitespace/control chars, no dot segments. The
         * commit-time path guard is a prefix comparison against this
         * value, so a degenerate data_path is a guard bypass: `s3://`
         * normalizes to a prefix every s3 URI starts with. A bucket-ROOT
         * data_path is legal — it is the fleet convention (a catalog owns
         * its bucket); the overlap check in [createCatalog] keeps other
         * catalogs off it. Non-s3 schemes are refused because the
         * hydrator/cleanup object store only speaks s3 — a catalog with an
         * unparseable data_path poisons the removal queue (rows retry
         * forever). Both catalog stores call it; the Hoglite store adds
         * [validateHogliteDataPath].
         */
        internal fun validateDataPath(dataPath: String) {
            if (dataPath.isBlank()) throw HoglakeException.Validation("data_path must not be blank")
            // A LENGTH BOUND, which nothing provided: the column is `text`
            // with no CHECK, validateDataPath tested shape but never size,
            // and the OpenAPI schema is a bare string. A 100 KB data_path
            // registered fine and then rode into every overlap 422 any later
            // catalog triggered — capping the echo only shortens the
            // message, it does not stop the value being stored.
            if (dataPath.length > MAX_DATA_PATH_LENGTH) {
                throw HoglakeException.Validation(
                    "data_path is ${dataPath.length} characters, over the maximum $MAX_DATA_PATH_LENGTH",
                )
            }
            if (dataPath.any { it.isWhitespace() || it.isISOControl() }) {
                throw HoglakeException.Validation("data_path must not contain whitespace or control characters")
            }
            val rest =
                dataPath.removePrefix("s3://").takeIf { it != dataPath }
                    ?: throw HoglakeException.Validation("data_path must be an s3://<bucket>[/<prefix>] URI")
            val bucket = rest.substringBefore('/')
            if (bucket.isEmpty()) {
                throw HoglakeException.Validation(
                    "data_path must be s3://<bucket>[/<prefix>] with a non-empty bucket, " +
                        "got '${Identifiers.cap(dataPath)}'",
                )
            }
            if (rest.split('/').any { it == "." || it == ".." }) {
                throw HoglakeException.Validation("data_path must not contain '.' or '..' segments")
            }
        }

        /**
         * The Hoglite create's rule on top of [validateDataPath]: PRINTABLE
         * ASCII ONLY (0x21..0x7E), checked before the tenant PUT. On that
         * backend the value travels in an HTTP header
         * (`X-Hoglite-Data-Path`, #668): hoglite writes header bytes as
         * UTF-8 and Java's HttpClient reads them as ISO-8859-1, so any
         * other character fails to round-trip and the create refuses the
         * echo as "not the requested path". hoglite itself accepts any
         * valid UTF-8 there, so this rule is hoglake's and is stricter than
         * the engine's. A PostgreSQL catalog never sends its data_path in a
         * header and keeps the rule it had.
         */
        internal fun validateHogliteDataPath(dataPath: String) {
            if (dataPath.any { it.code !in PRINTABLE_ASCII }) {
                throw HoglakeException.Validation(
                    "data_path must be printable ASCII on the Hoglite backend (it travels in an HTTP header), " +
                        "got '${Identifiers.cap(dataPath)}'",
                )
            }
        }

        /**
         * Refuse a new catalog at [dataPath] whose prefix overlaps
         * [existing]'s in either direction: equal, nested under it, or a
         * parent of it. Prefixes are compared whole, ending in `/`, so the
         * trailing-slash form is the same prefix and a sibling that shares a
         * string prefix (`.../base` and `.../base2`) stays legal.
         *
         * One predicate for both stores: [createCatalog] runs it over the
         * PostgreSQL catalogs and the hoglite store over the catalogs its
         * selector can see (HogliteCatalogStore.createCatalog), so the two
         * refuse the same overlaps with the same 422. The message quotes
         * neither path whole ([Identifiers.cap]); [HoglakeException.Validation.overlaps]
         * names the other catalog, so a caller whose token does not name it
         * reads [HoglakeException.Validation.redacted] instead (StoreGrant.createRefusal).
         */
        internal fun refuseDataPathOverlap(
            dataPath: String,
            existing: CatalogInfo,
        ) {
            val newPrefix = dataPath.trimEnd('/') + "/"
            val theirPrefix = existing.dataPath.trimEnd('/') + "/"
            if (newPrefix.startsWith(theirPrefix) || theirPrefix.startsWith(newPrefix)) {
                throw HoglakeException.Validation(
                    detail =
                        "data_path '${Identifiers.cap(dataPath)}' overlaps catalog " +
                            "'${existing.name}' (data_path " +
                            "'${Identifiers.cap(existing.dataPath)}'); " +
                            "catalog data_paths must be disjoint",
                    overlaps = existing.name,
                    redacted =
                        "data_path '${Identifiers.cap(dataPath)}' overlaps another catalog's; " +
                            "catalog data_paths must be disjoint",
                )
            }
        }
    }

    // ---- catalogs --------------------------------------------------------

    fun createCatalog(
        name: String,
        dataPath: String,
        author: String? = null,
        message: String? = null,
    ): CatalogInfo =
        Audit.audited(
            "catalog_create",
            name,
            null,
            detail = { "data_path=$dataPath" },
            actor = { author },
            message = { message },
        ) {
            validateDataPath(dataPath)
            jdbi.inTransactionUnchecked { h ->
                // data_path prefix-overlap with ANY existing catalog is
                // refused, both directions: cleanup's drain-time liveness
                // check is per-catalog, so two catalogs sharing a prefix
                // let catalog A's drain physically delete an object
                // catalog B still references (invariant 4, made global
                // here at the only place overlap can be introduced).
                // Runs inside the insert transaction, as a plain read: it
                // takes no lock and hog_catalog is unique on name, not
                // prefix, so two concurrent creates with different names
                // can both pass it (docs/auth-tenancy.md §1.3; operators
                // serialize such creates). This list is PostgreSQL's own:
                // a hoglite catalog is not in it, and the hoglite store
                // checks its creates against this list in turn (#666).
                CatalogRepo.listAll(h).forEach { existing ->
                    // Same-name recreate falls through to the insert's
                    // unique constraint -> AlreadyExists (409), the
                    // canonical duplicate answer; overlap 422s are for
                    // OTHER catalogs' prefixes.
                    if (existing.name == name) return@forEach
                    refuseDataPathOverlap(dataPath, existing)
                }
                val info = CatalogRepo.insert(h, name, dataPath)
                // Snapshot 0: the empty catalog at schema_version 0, no changes.
                SnapshotRepo.insert(h, info.catalogId, 0, 0, author, message)
                info
            }
        }

    fun getCatalog(name: String): CatalogInfo = jdbi.withHandleUnchecked { h -> requireCatalog(h, name) }

    /**
     * Every catalog this caller may see.
     *
     * [visible] is the caller's allowlist, or null for an operator. The filter is
     * applied HERE, in Kotlin, rather than as a `WHERE catalog_id IN (…)` — the
     * listing reads every catalog row anyway (it is one indexed scan of a table
     * with one row per tenant, thousands at most), and a parameterized IN-list
     * of arbitrary length would put a statement-plan cache miss in front of a
     * request every tenant makes on load. If catalogs ever number enough for
     * that to change, this is the line to revisit.
     *
     * The DEFAULT is "everything", which is the operator path and the
     * `HOGLAKE_AUTH_MODE=off` path; every caller that has a tenant passes its own
     * allowlist explicitly, so forgetting to pass one is a compile error rather
     * than a leak.
     */
    fun listCatalogs(visible: Set<String>? = null): List<CatalogInfo> =
        jdbi.withHandleUnchecked { h ->
            val all = CatalogRepo.listAll(h)
            if (visible == null) all else all.filter { it.name in visible }
        }

    /**
     * Every catalog, read on a connection whose socket reads time out after
     * [networkTimeoutMs]: for a caller that must answer while PostgreSQL may
     * have stopped responding, the hoglite create's data_path check
     * (CatalogStoreSelector). The pool's acquisition timeout bounds only
     * getting a connection, and `statement_timeout` is enforced by the
     * server, so neither bounds a read on a connection whose peer went
     * silent; this does. PgJDBC answers a read that times out with SQLSTATE
     * 08006 and closes the connection, and Hikari, which records the timeout
     * as it does any session change, evicts it or restores the pool's own
     * timeout when it is returned (CatalogServiceIntegrationTest checks the
     * restore).
     */
    fun listCatalogsWithin(networkTimeoutMs: Int): List<CatalogInfo> =
        jdbi.withHandleUnchecked { h ->
            h.connection.setNetworkTimeout({ it.run() }, networkTimeoutMs)
            CatalogRepo.listAll(h)
        }

    /**
     * Drop an EMPTY catalog: `DELETE /v1/catalogs/{catalog}` (#412).
     * Emptiness preconditions, no recursion — the same position as
     * [dropNamespace] and dropTable, one level up. Dropping a catalog that
     * still has tables is `drop table` × N, the namespaces, then this.
     *
     * THE SHAPE. One transaction: resolve, take the per-catalog commit
     * lock, row-lock the catalog ([CatalogRepo.lockForDrop] says why the
     * commit lock alone does not fence every writer), read every
     * precondition in one statement ([CatalogRepo.DROP_BLOCKERS_SQL]),
     * refuse with 409 `catalog_not_empty` naming the first failing one as
     * `reason`, else `DELETE FROM hog_catalog` and let the thirteen
     * `ON DELETE CASCADE` foreign keys take the rest. Three statements
     * under the lock on the success path.
     *
     * WHAT THE PRECONDITIONS PROTECT, which is the whole design: the
     * cascade deletes rows and queues nothing, so it must not run while
     * any row still stands for work in flight or an object nobody has
     * queued.
     *  - live namespaces: live tables and views are data, not leftovers.
     *  - file rows, live or ended: each names an object that is queued
     *    only when retirement or expiry deletes the row. Any file row,
     *    not `RetirementService.ELIGIBLE_PREDICATE`: see the SQL's KDoc
     *    for the two populations that predicate misses.
     *  - undrained removal rows: the queue IS the record of objects still
     *    to delete; cascading it orphans them. This includes compaction
     *    staging tickets, so a compactor mid-upload refuses the drop too.
     *  - consumer offsets: a consumer's position is the one piece of
     *    state here owned by somebody outside the catalog, and offsets
     *    survive table drops on purpose (AGENTS.md: whatever mints a new
     *    identity releases the old one's consumers — a drop mints
     *    nothing). THERE IS NO OFFSET-DELETE API, so today an operator
     *    clears these by hand; the refusal names the consumers.
     *  - active upload claims: a writer may be mid-PUT, and its object
     *    would land under a prefix nothing tracks.
     *  - abandoned uploads that are not SETTLED (`abandoned_uploads_unsettled`):
     *    one never offered to cleanup (`last_scheduled_at IS NULL`), whose
     *    object may exist with no removal row for it yet; or one still
     *    inside its claim's expiry window (`expires_at > now()`), because
     *    the writer's PUT can land until then — after the DELETE cleanup
     *    already made — and after the drop nothing would ever re-offer it.
     *    NOT in #412's list; added because the cascade would orphan exactly
     *    what the removal-queue precondition protects, one step earlier in
     *    the same pipeline. A tombstone scheduled once AND past its expiry
     *    does not block: no PUT can land any more, and requiring none
     *    would make any catalog that ever abandoned an upload undroppable.
     *    The window costs a drop at most the claim's lifetime (24 h).
     *
     * WHAT IS LEFT TO CASCADE, decided rather than inherited:
     *  - `hog_snapshot` / `hog_snapshot_change`, versioned DDL rows,
     *    `hog_table` identities: the catalog's history, which goes with it.
     *    That is also why there is NO SNAPSHOT for this operation: there is
     *    no catalog left to record one in. The audit event is the record
     *    (`catalog_drop`, actor = author, operation_message = message).
     *  - `hog_compaction_claim`, but only EXPIRED claims. An unexpired one
     *    refuses the drop (`active_compaction_claims`), because the staging
     *    ticket is not enough: cleanup may drain a ticket `absent` while a
     *    streaming rewrite is still uploading, and the compactor re-stages
     *    at commit (CompactionService's group commit). A drop between that
     *    settle and the commit would pass every other check, and the
     *    re-stage would then fail its foreign key and orphan the output
     *    under the data path. The cost: a crashed compactor's claim delays
     *    a drop by up to its TTL (one hour), a committed group's by its
     *    committed TTL (ten minutes).
     *  - `hog_table_creation`: a `prepared` receipt can no longer publish
     *    once its namespace is dropped (publish rejects it
     *    `namespace_changed`), and no state of a receipt ever deletes an
     *    object, so cascading it changes the writer's answer from a
     *    durable `rejected` to a 404 and orphans nothing that was not
     *    already orphaned.
     *  - `hog_commit_receipt`: idempotency for commits that can no longer
     *    be made; a replay gets 404 instead of the receipt.
     *  - `hog_maintenance_run`, `hog_maintenance_summary(_tier)`: ledger and
     *    sampler state about this catalog, meaningless without it.
     *  - settled `hog_file_removal` rows: forensics, purged after 30 days
     *    anyway.
     *
     * EVERY CASCADE IS AN INDEX PROBE, and one of them needed a migration
     * for it. Each child's RI trigger runs `DELETE FROM ONLY <child> WHERE
     * catalog_id = $1`, and every child has a `catalog_id`-leading index
     * for it — `hog_file_removal` only since V28. Its two older indexes
     * are partial on `drained_at IS NULL`, and the SETTLED rows are
     * exactly what the cascade has to find (the drop refuses while any
     * row is undrained), so without V28 every drop sequentially scanned
     * the fleet-wide ledger: ~137M rows at steady state, which does not
     * shrink, so a 60 s `statement_timeout` would have been a permanent
     * refusal on the environment the route exists for. V28 has the
     * measurements and the write price.
     *
     * LOCK ORDER, and the deadlocks it does and does not rule out. The
     * drop takes: the commit lock; the catalog's `hog_maintenance_summary`
     * row `FOR UPDATE`; the catalog row `FOR UPDATE`; then, through the
     * cascade, every child row. A writer that holds a CHILD row and then
     * needs the catalog row (`FOR KEY SHARE`, through a foreign key on an
     * INSERT) is the cycle, and there are two:
     *  - `MaintenanceSummarySampler` claims the summary row `FOR UPDATE
     *    SKIP LOCKED` and then inserts tier rows, and it visits every
     *    catalog every tick, the one being dropped included. Taking the
     *    summary row FIRST puts the drop in the sampler's order: if the
     *    sampler has it, the drop waits for the tick to finish; if the
     *    drop has it, SKIP LOCKED makes the sampler pass the catalog by.
     *    Two smaller interplays, neither a deadlock: the sampler's
     *    discovery INSERT (a summary row for every catalog that lacks one)
     *    takes `FOR KEY SHARE` on each such catalog row, so a drop of a
     *    never-sampled catalog can wait out one tick's discovery; and the
     *    sampler runs REPEATABLE READ, so a tick whose snapshot predates
     *    the drop and then touches the deleted rows takes a serialization
     *    failure — one skipped tick, retried on the next.
     *  - `UploadService.fenceAndQueue` UPDATEs a `hog_upload` row and then
     *    INSERTs its removal row. Not ordered here — that would mean
     *    locking every unregistered claim of the catalog first — so a
     *    fence that runs exactly into a drop is a 40P01 after
     *    `deadlock_timeout` with either side the victim: a 500 to retry,
     *    never a lost row, because the victim's whole transaction rolls
     *    back. Only `schedule-expired`, an explicit operator action, runs
     *    it.
     * Everything else that holds these locks is this catalog's own
     * traffic, which by the preconditions has stopped.
     *
     * THE DATA PATH IS NOT TOUCHED. The response carries it so an
     * operator can list what is left: by the preconditions, nothing under
     * it is an object hoglake still knew about.
     *
     * THE NAME IS FREE AFTERWARDS, and a catalog created under it is a new
     * `catalog_id` whose snapshots restart at 0. Every table in it has a
     * new `table_uuid`, which is what consumers key on; a client that
     * cached a snapshot id of the old catalog is reading a different
     * clock, and nothing can tell it so. The overlap check in
     * [createCatalog] only compares live catalogs, so the new one may also
     * reuse the prefix — table-creation write paths carry a server UUID so
     * a reused prefix cannot collide with old objects.
     *
     * LOSERS OF THE RACE get 404, not 500: a DDL tail or commit that
     * resolved the catalog and queued on the lock behind this finds no
     * row at its first post-lock statement ([CatalogRepo.allocateSnapshot],
     * `CommitTail.read`), and a second concurrent drop finds none at
     * [CatalogRepo.lockForDrop]. The lock-free writers a client calls
     * directly — upload claim/renew/abandon and schedule-expired
     * (`UploadService`), an offset commit, a table-creation prepare
     * (`TableCreationService`) — resolve the catalog, then block on the
     * drop's row lock at their INSERT and fail its foreign key; each maps
     * that 23503 (`Pg.isCatalogForeignKeyViolation`, which matches only a
     * violation against `hog_catalog`) to the same 404.
     *
     * THE BACKGROUND LOOPS ARE NOT MAPPED, deliberately. A compaction
     * sweep's claim or staging-ticket INSERT, a hydrator settle, a
     * sampler tier write or a maintenance-ledger row that runs into a drop
     * fails its foreign key, finds its rows gone, or — past the commit
     * lock — finds no catalog row (`droppedWhileQueued`), and the loop's per-catalog isolation
     * turns that into ONE failed run for a catalog that no longer exists —
     * logged, and gone from the next sweep's catalog list. The same is
     * true of a manual `POST .../maintenance/<task>` trigger racing the drop, which
     * answers with that run's failure. Mapping each of them would be code
     * on every hot loop for an event that happens once per catalog's
     * life.
     *
     * Metrics: none of its own, like the other DDL. The commit-lock wait
     * histogram records it through [Locks.acquireCatalogCommitLock], and
     * every per-catalog gauge prunes a catalog that stops being listed.
     */
    fun dropCatalog(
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
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DROP)
                // Summary row before catalog row: the sampler's order (see
                // LOCK ORDER above). MUTATION: removing this deadlocks the
                // drop against a sampler tick on the same catalog.
                CatalogRepo.lockSummaryForDrop(h, cat.catalogId)
                val dataPath =
                    CatalogRepo.lockForDrop(h, cat.catalogId)
                        ?: throw HoglakeException.NotFound("catalog '$catalog'")
                val failing = CatalogRepo.dropBlockers(h, cat.catalogId).failing()
                if (failing.isNotEmpty()) {
                    throw HoglakeException.CatalogNotEmpty(
                        "catalog '$catalog' is not empty: " + failing.joinToString("; ") { it.second },
                        failing.first().first,
                    )
                }
                CatalogRepo.delete(h, cat.catalogId)
                DroppedCatalog(cat.name, dataPath)
            }
        }

    /** Missing catalog/database failures are errors, never an empty footprint. */
    fun storageUsage(name: String): StorageUsage =
        jdbi.withHandleUnchecked { h ->
            val catalog = requireCatalog(h, name)
            StorageUsageRepo.read(h, catalog.catalogId)
        }

    // ---- namespaces ------------------------------------------------------

    /**
     * What the locked marking pass re-reads from: the catalog's next file id
     * and the removal queue's highest id, both read before the unlocked scan.
     * Ids are allocated in order, so anything allocated after the read is
     * above them. Anything below them is either in the scan or belongs to a
     * transaction still open at the scan, whose file rows the scan saw.
     */
    private data class ScanWatermark(
        val fileId: Long,
        val removalId: Long,
    )

    /**
     * Mark [namespace] contained for `field = value` (V33), or clear it
     * with a null [containment]. Operator-only (the route says so).
     *
     * Marking requires:
     * - the namespace never to have held a table or a view, so every file
     *   any of its tables registers from now on is checked;
     * - no other table's file, DV, live upload claim or undrained removal
     *   to sit under `<data_path>/data/<namespace>/` (or a percent-escaped
     *   spelling of it), so the prefix is the namespace's alone;
     * - no other live namespace to hold the same `field = value`.
     *
     * Marking the same containment again is a no-op; changing it means
     * clearing first. Clearing requires no live table or view. An org mark
     * is permanent: it is neither changed nor cleared (`commit_conflict`),
     * and the namespace is dropped instead.
     *
     * SCALE. The prefix check reads the catalog's file rows, so it runs
     * BEFORE the commit lock, bounded by [CONTAINMENT_SCAN_TIMEOUT_MS]; a
     * timeout refuses the mark (503 `containment_unverified`) rather than
     * marking unverified. It is an index-only walk of
     * `hog_data_file_path`/`hog_delete_file_path` over the catalog's
     * entries (`starts_with` cannot range-scan a non-C collation), so it
     * is O(files of the catalog), meant for the org catalogs team
     * namespaces live in. Under the lock it re-reads only rows allocated
     * since the scan began: a `data_file_id`/`delete_file_id` range from
     * the `next_file_id` read before it, by primary key.
     */
    fun setNamespaceContainment(
        catalog: String,
        namespace: String,
        containment: NamespaceContainment?,
        author: String? = null,
    ): NamespaceInfo =
        Audit.audited(
            if (containment == null) "namespace_containment_clear" else "namespace_containment_set",
            catalog,
            namespace,
            detail = { "containment=${containment?.let(::auditDetail)}" },
            actor = { author },
        ) {
            containment?.let(::requireValidContainment)
            val (cat, scannedFrom, scannedPrefix) =
                jdbi.inTransactionUnchecked { h ->
                    val cat = requireCatalog(h, catalog)
                    // Every name below is the STORED one: the prefix this
                    // checks is spelled with it (`data/<namespace>/`), and S3
                    // keys are case-sensitive, so a check built from another
                    // spelling would scan a prefix nothing is under.
                    val ns = requireNamespace(h, cat, namespace)
                    val from = scanWatermark(h, cat.catalogId)
                    // The cheap refusals first, so a namespace that holds
                    // tables is told so rather than that its own files sit
                    // under its prefix. Repeated under the lock below.
                    var scanned: String? = null
                    val current = ns.containment
                    if (current?.org != null && current != containment) {
                        requireOrgMarkReplaceable(h, cat, ns.name, ns, current, null)
                    }
                    if (containment != null && current != containment && (current == null || current.org != null)) {
                        requireNeverHeld(h, cat.catalogId, ns)
                        foreignFileUnderPrefix(h, cat.catalogId, cat.dataPath, ns.name, containment, null)?.let {
                            throw prefixTaken(ns.name, it)
                        }
                        scanned = Containment.namespaceRoot(cat.dataPath, ns.name, containment)
                    }
                    Triple(cat, from, scanned)
                }
            jdbi.inTransactionUnchecked { h ->
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                val ns = requireNamespace(h, cat, namespace)
                if (ns.containment == containment) return@inTransactionUnchecked ns
                // An org mark outlives every file registered under its prefix
                // and every reader token minted against it, so it is replaced
                // or cleared only while nothing can depend on it.
                val current = ns.containment
                if (current?.org != null) {
                    requireOrgMarkReplaceable(h, cat, ns.name, ns, current, scannedFrom)
                }
                if (containment != null) {
                    if (current != null && current.org == null) {
                        throw HoglakeException.CommitConflict(
                            "namespace '${ns.name}' is already contained for " +
                                "${ns.containment.field} = ${ns.containment.value}; clear it first",
                        )
                    }
                    // The locked pass reads only what was allocated since the
                    // watermark, so it stands in for the full scan of THIS prefix
                    // alone. A namespace that was marked, or marked for another
                    // prefix, when the scan was decided has had no such scan.
                    if (scannedPrefix != Containment.namespaceRoot(cat.dataPath, ns.name, containment)) {
                        throw HoglakeException.CommitConflict(
                            "namespace '${ns.name}' containment changed concurrently; retry",
                        )
                    }
                    requireNeverHeld(h, cat.catalogId, ns)
                    foreignFileUnderPrefix(h, cat.catalogId, cat.dataPath, ns.name, containment, scannedFrom)?.let {
                        throw prefixTaken(ns.name, it)
                    }
                } else {
                    if (TableRepo.listLive(h, cat.catalogId, ns.namespaceId).isNotEmpty() ||
                        ViewRepo.listLive(h, cat.catalogId, ns.namespaceId, ns.name).isNotEmpty()
                    ) {
                        throw HoglakeException.NamespaceNotEmpty(
                            "namespace '${ns.name}' still holds tables or views; containment can only be " +
                                "cleared from an empty namespace",
                        )
                    }
                }
                NamespaceRepo.setContainment(h, cat.catalogId, ns.namespaceId, containment)
                ns.copy(containment = containment)
            }
        }

    private fun requireValidContainment(containment: NamespaceContainment) {
        if (!CONTAINMENT_FIELD.matches(containment.field)) {
            throw HoglakeException.Validation("containment field must match ${CONTAINMENT_FIELD.pattern}")
        }
        if (containment.value <= 0) throw HoglakeException.Validation("containment value must be a positive id")
        if (containment.org != null && !CONTAINMENT_ORG.matches(containment.org)) {
            throw HoglakeException.Validation("containment org must match ${CONTAINMENT_ORG.pattern}")
        }
    }

    /** Read BEFORE the unlocked scan, so everything allocated after it sits above it; see [ScanWatermark]. */
    private fun scanWatermark(
        h: org.jdbi.v3.core.Handle,
        catalogId: Long,
    ) = ScanWatermark(
        fileId =
            h.createQuery("SELECT next_file_id FROM hog_catalog WHERE catalog_id = :c")
                .bind("c", catalogId).mapTo(Long::class.java).one(),
        removalId =
            h.createQuery("SELECT coalesce(max(removal_id), 0) FROM hog_file_removal")
                .mapTo(Long::class.java).one(),
    )

    private fun auditDetail(containment: NamespaceContainment): String =
        "${containment.field}=${containment.value}" + (containment.org?.let { " org=$it" } ?: "")

    /**
     * Another table's file, DV, live upload claim or undrained removal
     * under [namespace]'s prefix ([Containment.namespaceRoot] of
     * [containment]), in any spelling a percent-decoding reader
     * resolves to it (what [com.posthog.hoglake.model.Containment.segments]
     * compares at commit), or null.
     *
     * [from] null is the unlocked pass: every row of the catalog, under
     * [CONTAINMENT_SCAN_TIMEOUT_MS]. Otherwise it is the pass under the
     * commit lock, and reads only what was allocated since the watermark:
     * file and DV ids by primary key, and undrained removals by the drain
     * index (expiry and retirement move a file row into the queue in one
     * transaction, so a file registered after the scan and gone before the
     * lock is still found). Claims take no commit lock, so re-reading them
     * there would cost lock time and close no race; a claim can't register
     * a file into the prefix (the commit check refuses it).
     */
    private fun foreignFileUnderPrefix(
        h: org.jdbi.v3.core.Handle,
        catalogId: Long,
        dataPath: String,
        namespace: String,
        containment: NamespaceContainment,
        from: ScanWatermark?,
    ): String? {
        val fromFileId = from?.fileId
        val root = dataPath.trimEnd('/') + "/"
        val prefix = Containment.namespaceRoot(dataPath, namespace, containment)
        val spelled =
            if (containment.org == null) {
                "^" + spelledAs("data") + "/" + spelledAs(namespace) + "/"
            } else {
                "^" + spelledAs("org_id=${containment.org}") + "/" +
                    spelledAs("${containment.field}=${containment.value}") + "/"
            }
        val ids = if (fromFileId == null) "" else "AND %s >= :from"
        // The literal prefix, or a path with a `%` whose `<dir>/<segment>/`
        // spells `data/<namespace>/`. Nothing broader: an unrelated escaped
        // segment elsewhere in the catalog does not block the mark.
        val match =
            "(starts_with(path, :prefix) OR (starts_with(path, :root) AND " +
                "position('%' IN path) > 0 AND substr(path, length(:root) + 1) ~ :spelled))"
        val unlockedOnly =
            """
                    UNION ALL
                    (SELECT path FROM hog_upload WHERE catalog_id = :c AND state = 'active' AND $match LIMIT 1)
                    UNION ALL
                    -- Queued for removal but not yet gone from the store:
                    -- still readable under the prefix until cleanup drains it.
                    (SELECT path FROM hog_file_removal
                      WHERE catalog_id = :c AND drained_at IS NULL AND $match LIMIT 1)
            """
        // Under the lock: a file row registered after the scan can leave
        // hog_data_file before the lock only through expiry or retirement,
        // which queue its path in the same transaction, so an undrained
        // removal above the watermark is re-read too (the drain index's
        // `(catalog_id, removal_id)` range).
        val lockedRemovals =
            """
                    UNION ALL
                    (SELECT path FROM hog_file_removal
                      WHERE catalog_id = :c AND drained_at IS NULL AND removal_id > :fromRemoval AND $match LIMIT 1)
            """
        h.execute("SET LOCAL statement_timeout = '${if (fromFileId == null) CONTAINMENT_SCAN_TIMEOUT_MS else 1_000}ms'")
        return try {
            h.createQuery(
                """
                SELECT path FROM (
                    (SELECT path FROM hog_data_file WHERE catalog_id = :c ${ids.format("data_file_id")}
                       AND $match LIMIT 1)
                    UNION ALL
                    (SELECT path FROM hog_delete_file WHERE catalog_id = :c ${ids.format("delete_file_id")}
                       AND $match LIMIT 1)
                    ${if (fromFileId == null) unlockedOnly else lockedRemovals}
                ) hit LIMIT 1
                """,
            ).bind("c", catalogId).bind("prefix", prefix).bind("root", root)
                .bind("spelled", spelled)
                .also { q -> from?.let { q.bind("from", it.fileId).bind("fromRemoval", it.removalId) } }
                .mapTo(String::class.java).findOne().orElse(null)
        } catch (e: org.jdbi.v3.core.statement.UnableToExecuteStatementException) {
            if (Pg.isQueryCanceled(e)) {
                throw HoglakeException.ContainmentUnverified(
                    "could not check $prefix for other tables' files within its time bound; " +
                        "the namespace was not marked",
                )
            }
            throw e
        }
    }

    /**
     * A Postgres regex fragment matching every spelling of [word] that a
     * percent-decoder resolves to it: each character literal or `%XX` in
     * either hex case. Used for namespace names (`Identifiers.PATTERN`)
     * and `data`: ASCII with no regex metacharacter, each character one
     * byte.
     */
    internal fun spelledAs(word: String): String =
        word.toList().joinToString("") { c ->
            val hex = "%02X".format(c.code)
            val low = hex[1].lowercaseChar()
            val second = if (low == hex[1]) "${hex[1]}" else "[${hex[1]}$low]"
            "(?:$c|%${hex[0]}$second)"
        }

    /** Has [ns] ever held a table or view, at any snapshot, dropped ones included? */
    private fun everHeld(
        h: org.jdbi.v3.core.Handle,
        catalogId: Long,
        ns: NamespaceInfo,
    ): Boolean =
        h.createQuery(
            """
            SELECT EXISTS (SELECT 1 FROM hog_table_version WHERE catalog_id = :c AND namespace_id = :n)
                OR EXISTS (SELECT 1 FROM hog_view WHERE catalog_id = :c AND namespace_id = :n)
            """,
        ).bind("c", catalogId).bind("n", ns.namespaceId).mapTo(Boolean::class.java).one()

    /**
     * An org mark may be replaced or cleared only while nothing depends on it:
     * the namespace has never held a table or view and no file, upload claim
     * or undrained removal sits under its prefix. [from] is the watermark of
     * the pass under the commit lock, null for the unlocked full scan.
     */
    private fun requireOrgMarkReplaceable(
        h: org.jdbi.v3.core.Handle,
        cat: CatalogInfo,
        namespace: String,
        ns: NamespaceInfo,
        current: NamespaceContainment,
        from: ScanWatermark?,
    ) {
        if (everHeld(h, cat.catalogId, ns)) {
            throw HoglakeException.CommitConflict(
                "namespace '$namespace' carries an org mark and has held a table or view; " +
                    "the mark is permanent once anything can depend on it",
            )
        }
        foreignFileUnderPrefix(h, cat.catalogId, cat.dataPath, namespace, current, from)?.let {
            throw HoglakeException.CommitConflict(
                "namespace '$namespace' carries an org mark and '$it' is registered or claimed under its " +
                    "prefix; the mark is permanent once anything can depend on it",
            )
        }
    }

    /** Refuse a namespace that has ever held a table or view, or whose name another namespace has had. */
    private fun requireNeverHeld(
        h: org.jdbi.v3.core.Handle,
        catalogId: Long,
        ns: NamespaceInfo,
    ) {
        val held = everHeld(h, catalogId, ns)
        if (held) {
            throw HoglakeException.NamespaceNotEmpty(
                "namespace '${ns.name}' has held a table or view; only a namespace that never has can be " +
                    "marked contained",
            )
        }
        // And no other namespace may ever have had its name, IN ANY CASE.
        // Reads at a past snapshot resolve a namespace BY NAME after folding
        // ASCII case (NamespaceRepo.findAt), so a dropped `Team_5` is what a
        // pinned read of `team_5` may resolve to; the comparison is the
        // lookup's own folded predicate. A dropped namespace that once had
        // this name would be served to whoever may read this one. With the name only ever this
        // namespace's, every resolution of it at any snapshot is this
        // namespace or nothing, and authorizing the live one authorizes them
        // all. A later namespace reusing the name (after this one is dropped)
        // is refused here in turn. A dropped namespace of that name that never
        // held a table or view serves nothing at any snapshot, so it does not
        // count.
        val reused =
            h.createQuery(
                """
                SELECT EXISTS (
                    SELECT 1 FROM hog_namespace o
                     WHERE o.catalog_id = :c AND ${NamespaceRepo.folded("o.name")} AND o.namespace_id <> :n
                       AND (EXISTS (SELECT 1 FROM hog_table_version t
                                     WHERE t.catalog_id = :c AND t.namespace_id = o.namespace_id)
                            OR EXISTS (SELECT 1 FROM hog_view v
                                        WHERE v.catalog_id = :c AND v.namespace_id = o.namespace_id)))
                """,
            ).bind("c", catalogId).bind("name", ns.name).bind("n", ns.namespaceId)
                .mapTo(Boolean::class.java).one()
        if (reused) {
            throw HoglakeException.CommitConflict(
                "namespace name '${ns.name}' is held by another live namespace or has belonged to another, " +
                    "dropped namespace in this catalog; only a name no other namespace has had can be marked contained",
            )
        }
    }

    private fun prefixTaken(
        namespace: String,
        path: String,
    ) = HoglakeException.CommitConflict(
        "cannot mark namespace '$namespace' contained: '$path' is already registered or claimed under its prefix",
    )

    /**
     * Create [name], and with a [containment] mark it in the same transaction,
     * under the commit lock and with the checks [setNamespaceContainment]
     * makes: it is never visible unmarked, and a refused mark leaves no
     * namespace, snapshot or change row. The namespace is new, so it has held
     * nothing; the prefix scan, the reused-name rule and the one-namespace-
     * per-value index are what can refuse.
     */
    fun createNamespace(
        catalog: String,
        name: String,
        author: String? = null,
        message: String? = null,
        containment: NamespaceContainment? = null,
        maxLiveForContainment: Int? = null,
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
            // The scan runs before the lock, as the mark's does; under the lock
            // only what was allocated since is re-read.
            val scanned =
                containment?.let {
                    jdbi.inTransactionUnchecked { h ->
                        val cat = requireCatalog(h, catalog)
                        // Before the scan: an existing namespace's own files sit
                        // under its prefix. Exact only: a fold-equal one is staged
                        // under the lock below, and counted once there.
                        NamespaceRepo.liveFoldEqual(h, cat.catalogId, name).firstOrNull { it.name == name }?.let {
                            throw CollidingNames.namespaceExists(it.name)
                        }
                        val from = scanWatermark(h, cat.catalogId)
                        foreignFileUnderPrefix(h, cat.catalogId, cat.dataPath, name, it, null)?.let { path ->
                            throw prefixTaken(name, path)
                        }
                        cat.catalogId to from
                    }
                }
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                if (scanned != null && scanned.first != cat.catalogId) {
                    throw HoglakeException.CommitConflict("catalog '$catalog' changed concurrently; retry")
                }
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                requireNamespaceNameFree(h, cat, name)
                if (containment != null && maxLiveForContainment != null) {
                    val count =
                        h.createQuery(
                            """
                            SELECT COUNT(*) FROM hog_namespace
                            WHERE catalog_id = :catalogId AND NOT dropped
                              AND contained_field = :field AND contained_value = :value
                            """,
                        )
                            .bind("catalogId", cat.catalogId)
                            .bind("field", containment.field)
                            .bind("value", containment.value)
                            .mapTo(Long::class.java)
                            .one()
                    if (count >= maxLiveForContainment) {
                        throw HoglakeException.Forbidden("live namespace limit reached")
                    }
                }
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                val namespaceId = CatalogRepo.allocateNamespaceId(h, cat.catalogId)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.NAMESPACE_CREATED,
                    namespaceId,
                )
                val created = NamespaceRepo.insert(h, cat.catalogId, namespaceId, name)
                if (containment == null) return@inTransactionUnchecked created
                requireNeverHeld(h, cat.catalogId, created)
                foreignFileUnderPrefix(h, cat.catalogId, cat.dataPath, name, containment, scanned?.second)?.let {
                    throw prefixTaken(name, it)
                }
                NamespaceRepo.setContainment(h, cat.catalogId, namespaceId, containment)
                created.copy(containment = containment)
            }
        }

    fun listNamespaces(
        catalog: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
    ): List<NamespaceInfo> =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            if (snapshot == null && atTimestamp == null) {
                NamespaceRepo.listLive(h, cat.catalogId)
            } else {
                NamespaceRepo.listAt(h, cat.catalogId, resolveReadSnapshot(h, cat, snapshot, atTimestamp))
            }
        }

    /**
     * [namespace]'s containment, or null when the catalog or namespace is
     * missing, the namespace is dropped, or it is not contained. The namespace
     * gate's read (auth/NamespaceGate.kt): one probe of each name's index.
     */
    fun liveContainment(
        catalog: String,
        namespace: String,
    ): NamespaceContainment? = liveContainedNamespace(catalog, namespace)?.containment

    /** [liveContainment] with the stored name [namespace] resolved to by fold: a scoped upload claim's read. */
    fun liveContainedNamespace(
        catalog: String,
        namespace: String,
    ): NamespaceInfo? =
        jdbi.withHandleUnchecked { h ->
            val cat = CatalogRepo.findByName(h, catalog) ?: return@withHandleUnchecked null
            NamespaceRepo.findLiveByName(h, cat.catalogId, namespace)?.takeIf { it.containment != null }
        }

    /** The namespace id a read pinned at [snapshot] or [atTimestamp] resolves [namespace] to (CatalogStore.namespaceIdAt). */
    fun namespaceIdAt(
        catalog: String,
        namespace: String,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Long? =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            val at = resolveReadSnapshot(h, cat, snapshot, atTimestamp)
            NamespaceRepo.findAt(h, cat.catalogId, namespace, at)?.namespaceId
        }

    /** The live namespace contained for `field = value`, by `hog_namespace_live_containment`; null when none. */
    fun liveContainedFor(
        catalog: String,
        field: String,
        value: Long,
    ): Pair<String, NamespaceContainment>? =
        jdbi.withHandleUnchecked { h ->
            val cat = CatalogRepo.findByName(h, catalog) ?: return@withHandleUnchecked null
            NamespaceRepo.findLiveContained(h, cat.catalogId, field, value)?.let {
                    ns ->
                ns.containment?.let { ns.name to it }
            }
        }

    fun getNamespace(
        catalog: String,
        namespace: String,
        namespaceFence: NamespaceFence? = null,
    ): NamespaceInfo =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            val ns = requireNamespace(h, cat, namespace)
            namespaceFence?.checkRead(ns) { HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'") }
            ns
        }

    /**
     * Drop a namespace. Emptiness precondition, no CASCADE — matching
     * dropTable's no-CASCADE position: a namespace with live tables or
     * views is a 409, never a recursive delete. One transaction taking the
     * per-catalog commit lock, allocating a snapshot, recording the
     * namespace_dropped change, and setting the liveness flag; the row
     * stays (its id is not reused), so a same-named namespace created
     * later is a new id, not a resurrection.
     */
    fun listNamespacesPage(
        catalog: String,
        after: String? = null,
        limit: Int = 100,
        containmentFilter: com.posthog.hoglake.store.NamespaceContainmentFilter? = null,
    ): Pair<List<NamespaceInfo>, Boolean> =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            if (containmentFilter != null && containmentFilter.isEmpty()) {
                return@withHandleUnchecked emptyList<NamespaceInfo>() to false
            }
            val bounded = limit.coerceIn(1, 1000)
            val filterClause = StringBuilder()
            val filterBinds = mutableListOf<Pair<String, Any>>()
            if (containmentFilter != null) {
                val disjuncts = mutableListOf<String>()
                if (containmentFilter.includeUncontained) {
                    disjuncts += "contained_field IS NULL"
                }
                val totalValueBinds = containmentFilter.allowedFieldValues.values.sumOf { it.size }
                val allFields =
                    if (totalValueBinds > 500) {
                        (containmentFilter.allowedAllValueFields + containmentFilter.allowedFieldValues.keys).sorted()
                    } else {
                        containmentFilter.allowedAllValueFields.sorted()
                    }
                allFields.forEachIndexed { idx, field ->
                    val name = "cf_all_$idx"
                    disjuncts += "(contained_org IS NULL AND contained_field = :$name AND contained_value > 0)"
                    filterBinds += name to field
                }
                if (totalValueBinds <= 500) {
                    containmentFilter.allowedFieldValues.entries
                        .filter { it.key !in containmentFilter.allowedAllValueFields && it.value.isNotEmpty() }
                        .sortedBy { it.key }
                        .forEachIndexed { fIdx, (field, values) ->
                            val fName = "cf_val_$fIdx"
                            filterBinds += fName to field
                            val placeholders =
                                values.sorted().mapIndexed { vIdx, v ->
                                    val vName = "cv_${fIdx}_$vIdx"
                                    filterBinds += vName to v
                                    ":$vName"
                                }.joinToString(", ")
                            disjuncts +=
                                "(contained_org IS NULL AND contained_field = :$fName " +
                                "AND contained_value IN ($placeholders))"
                        }
                }
                if (disjuncts.isNotEmpty()) {
                    filterClause.append(" AND (").append(disjuncts.joinToString(" OR ")).append(")")
                }
            }
            val rows =
                h.createQuery(
                    """
                    SELECT namespace_id, name, contained_field, contained_value, contained_org
                    FROM hog_namespace
                    WHERE catalog_id = :catalogId AND NOT dropped
                      ${if (after != null) "AND name > :after" else ""}
                      $filterClause
                    ORDER BY name ASC
                    LIMIT :limit
                    """,
                )
                    .bind("catalogId", cat.catalogId)
                    .also { q ->
                        if (after != null) q.bind("after", after)
                        filterBinds.forEach { (k, v) -> q.bind(k, v) }
                    }
                    .bind("limit", bounded + 1)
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
                    .list()
            rows.take(bounded) to (rows.size > bounded)
        }

    fun dropNamespace(
        catalog: String,
        namespace: String,
        expectedNamespaceId: Long? = null,
        author: String? = null,
        message: String? = null,
        /** False for a non-operator caller: a contained namespace is then refused (V33). */
        mayDropContained: Boolean = true,
        namespaceFence: NamespaceFence? = null,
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
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DROP)
                val ns = requireNamespace(h, cat, namespace)
                if (expectedNamespaceId != null && ns.namespaceId != expectedNamespaceId) {
                    throw HoglakeException.CommitConflict("namespace '${ns.name}' no longer has the expected identity")
                }
                namespaceFence?.check(ns)
                // Under the lock marking takes, so a namespace marked while
                // this drop queued is refused rather than dropped.
                if (ns.containment != null && !mayDropContained) {
                    throw HoglakeException.Forbidden(
                        "namespace '${ns.name}' is contained; only an operator may drop it",
                    )
                }
                // Emptiness under the commit lock: a concurrent createTable
                // or createView into this namespace serializes behind the
                // same lock, so the live sets read here are the live sets
                // the flag commits against.
                val liveTables = TableRepo.listLive(h, cat.catalogId, ns.namespaceId)
                val liveViews = ViewRepo.listLive(h, cat.catalogId, ns.namespaceId, ns.name)
                if (liveTables.isNotEmpty() || liveViews.isNotEmpty()) {
                    val what =
                        buildList {
                            if (liveTables.isNotEmpty()) add("${liveTables.size} table(s)")
                            if (liveViews.isNotEmpty()) add("${liveViews.size} view(s)")
                        }.joinToString(" and ")
                    throw HoglakeException.NamespaceNotEmpty(
                        "namespace '${ns.name}' in catalog '$catalog' is not empty: $what remain",
                    )
                }
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.NAMESPACE_DROPPED,
                    ns.namespaceId,
                )
                NamespaceRepo.markDropped(h, cat.catalogId, ns.namespaceId)
                CommitResult(snapshotId = alloc.snapshotId, schemaVersion = alloc.schemaVersion)
            }
        }

    // ---- tables ----------------------------------------------------------

    fun createTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): TableInfo =
        Audit.audited(
            "table_create",
            catalog,
            "$namespace.$name",
            detail = { "columns=${columns.size}" },
            actor = { author },
            message = { message },
        ) {
            jdbi.inTransactionUnchecked { h ->
                createTable(
                    h,
                    catalog,
                    namespace,
                    name,
                    columns,
                    author = author,
                    message = message,
                    namespaceFence = namespaceFence,
                )
            }
        }

    fun createOrReplaceTable(
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        comment: String? = null,
        replace: Boolean = false,
        expectedTableUuid: UUID? = null,
        initialFiles: List<FileRegistration> = emptyList(),
        commits: com.posthog.hoglake.commit.CommitService,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): TableInfo =
        Audit.audited(
            if (replace) "table_replace" else "table_create",
            catalog,
            "$namespace.$name",
            detail = { "columns=${columns.size}" },
            actor = { author },
            message = { message },
        ) {
            if (expectedTableUuid != null && !replace) {
                throw HoglakeException.Validation("expected_table_uuid requires replace=true")
            }
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                val ns = requireNamespace(h, cat, namespace)
                namespaceFence?.check(ns)
                val existing = if (replace) TableRepo.findLive(h, cat.catalogId, ns.namespaceId, name) else null
                if (expectedTableUuid != null && existing?.tableUuid != expectedTableUuid) {
                    throw HoglakeException.CommitConflict("expected_table_uuid mismatch")
                }
                val created =
                    createTable(
                        h,
                        catalog,
                        ns.name,
                        name,
                        columns,
                        replacementTableId = existing?.tableId,
                        comment = comment,
                        author = author,
                        message = message,
                        namespaceFence = namespaceFence,
                    )
                if (initialFiles.isEmpty()) {
                    created
                } else {
                    val snap = checkNotNull(created.snapshotId)
                    commits.registerInitialFiles(
                        h,
                        cat.catalogId,
                        cat.dataPath,
                        created.namespace,
                        created.name,
                        created.tableId,
                        snap,
                        initialFiles,
                        uploadOwner = null,
                    )
                    created.copy(
                        recordCount = initialFiles.sumOf { it.recordCount },
                        fileCount = initialFiles.size.toLong(),
                        fileSizeBytes = initialFiles.sumOf { it.fileSizeBytes },
                    )
                }
            }
        }

    /** Caller may compose creation with file registration in the same transaction. */
    internal fun createTable(
        h: Handle,
        catalog: String,
        namespace: String,
        name: String,
        columns: List<ColumnDef>,
        tableUuid: UUID = UUID.randomUUID(),
        replacementTableId: Long? = null,
        partitionFields: List<PartitionFieldDef> = emptyList(),
        sortFields: List<SortFieldDef> = emptyList(),
        comment: String? = null,
        properties: Map<String, String> = emptyMap(),
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
    ): TableInfo {
        if (replacementTableId != null) requireOperationMetadata(author, message)
        TableMetadata.validateComment(comment)
        TableMetadata.validateProperties(properties)
        validateTableDefinition(name, columns)
        val cols = initialColumns(columns)
        // Publication catches definition validation and records a rejected receipt.
        // All such refusals must precede snapshot allocation or table mutation.
        AlterService(jdbi, collidingNames).validatePartitionFields(cols, partitionFields)
        AlterService(jdbi, collidingNames).validateSortFields(cols, sortFields)
        val cat = requireCatalog(h, catalog)
        Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
        val ns = requireNamespace(h, cat, namespace)
        namespaceFence?.check(ns)
        // A replacement retires the table [name] resolves to, so that table
        // has to be the one the request read. By fold, as every lookup is.
        if (replacementTableId != null) {
            val live = TableRepo.findLive(h, cat.catalogId, ns.namespaceId, name)
            // The stored spelling of what holds the name; the request's only
            // when nothing does, the target having gone.
            if (live?.tableId != replacementTableId) throw CollidingNames.tableExists(live?.name ?: name, ns.name)
        }
        RelationNames.requireFree(
            h,
            cat.catalogId,
            cat.name,
            ns,
            name,
            CollidingNames.Kind.TABLE,
            collidingNames,
            selfTableId = replacementTableId,
        )
        // The definition's fold collisions (sibling columns that differ only
        // by case, the `_hog` prefix in another case), staged now that the
        // site can name its parent. validateTableDefinition above checked
        // everything else, before the lock.
        ColumnTrees.validate(columns, colliding = collidingNames.at(cat.name, ns.namespaceId))
        // An atomic replacement of a table with the object-prefix layout
        // would mint an incarnation WITHOUT it under the same name, i.e. the
        // same path scope, and its writers could put unchecked files under
        // the old incarnation's prefixes. Refused while the option cannot be
        // unset. This is the BACKSTOP: TableCreationService.prepare refuses
        // it before a receipt exists, and an option set after a receipt's
        // read_snapshot is already `target_changed` at publish. What reaches
        // here was prepared without that check (an older replica); a
        // Validation, so publish records the receipt `rejected` rather than
        // leaving it prepared forever.
        if (replacementTableId != null && LayoutRepo.live(h, cat.catalogId, listOf(replacementTableId)).isNotEmpty()) {
            throw HoglakeException.Validation(
                "cannot replace table '$namespace.$name': it has the object-prefix layout, which a replacement " +
                    "would not carry over",
            )
        }
        val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
        SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
        if (replacementTableId != null) {
            SnapshotRepo.insertChange(h, cat.catalogId, alloc.snapshotId, ChangeKind.TABLE_DROPPED, replacementTableId)
            // The retired incarnation is dropped the same way DROP TABLE
            // drops: three O(columns) UPDATEs and NOT a pass over its
            // file rows. A replacement of a large table used to pay the
            // whole end-snapshot cost inside this DDL transaction, under
            // the commit lock, for a table the publish is about to
            // replace anyway. Its rows retire through the retirement
            // sweep, on the same gate as any other drop.
            TableRepo.markDropped(h, cat.catalogId, replacementTableId, alloc.snapshotId)
        }
        val tableId = CatalogRepo.allocateTableId(h, cat.catalogId)
        SnapshotRepo.insertChange(
            h,
            cat.catalogId,
            alloc.snapshotId,
            ChangeKind.TABLE_CREATED,
            tableId,
        )
        if (replacementTableId != null) {
            // The new incarnation's feed must also fence consumers whose window starts
            // before publication, even after expiry removes the old name's version row.
            SnapshotRepo.insertChange(h, cat.catalogId, alloc.snapshotId, ChangeKind.TABLE_ALTERED, tableId)
            SnapshotRepo.insertChange(h, cat.catalogId, alloc.snapshotId, ChangeKind.TABLE_DELETED_FROM, tableId)
        }
        // Record the replacement edge with the row itself: the lineage a
        // consumer's offset release depends on must be a fact, not a
        // convention re-derived later (OffsetRepo.releaseSupersededOffsets).
        val createdUuid =
            TableRepo.insertTable(h, cat.catalogId, tableId, alloc.snapshotId, tableUuid, replacementTableId)
        // nodeCount, not columns.size: a nested column needs one id per
        // NODE, not one per top-level column. Allocating by size would
        // hand back a range too short and every subtree after the first
        // container would collide with the next table's ids.
        val firstFieldId =
            TableRepo.allocateFieldIds(h, cat.catalogId, tableId, nodeCount(columns))
        check(firstFieldId == cols.first().fieldId) { "new table field allocation must start at one" }
        TableRepo.insertVersion(h, cat.catalogId, tableId, alloc.snapshotId, ns.namespaceId, name, comment, properties)
        TableRepo.insertColumns(h, cat.catalogId, tableId, alloc.snapshotId, cols)
        TableRepo.insertStatsRow(h, cat.catalogId, tableId)
        val partitionSpec =
            AlterService(
                jdbi,
                collidingNames,
            ).installPartitionSpec(h, cat.catalogId, tableId, alloc.snapshotId, cols, partitionFields)
        return TableInfo(
            tableId = tableId,
            tableUuid = createdUuid,
            comment = comment,
            properties = properties,
            namespace = ns.name,
            name = name,
            columns = cols,
            // The create's own snapshot: what this TableInfo is resolved
            // at and what snapshotId names too, which is only a
            // coincidence of the DDL paths (see TableInfo.readSnapshotId).
            readSnapshotId = alloc.snapshotId,
            partitionSpec = partitionSpec,
            sortSpec =
                AlterService(
                    jdbi,
                    collidingNames,
                ).installSortSpec(h, cat.catalogId, tableId, alloc.snapshotId, cols, sortFields),
            // EXACT, not sampled, and not null: a table created in this
            // transaction has no files, so zero is a fact rather than a
            // default. The freshness fields therefore stay null — the
            // receipt's numbers have no age because they cannot be
            // stale (#232).
            recordCount = 0,
            fileCount = 0,
            fileSizeBytes = 0,
            snapshotId = alloc.snapshotId,
        )
    }

    internal fun validateTableDefinition(
        name: String,
        columns: List<ColumnDef>,
    ) {
        Identifiers.validate("table", name)
        if (columns.isEmpty()) {
            throw HoglakeException.Validation("table '$name' must have at least one column")
        }
        // Column NAMES are validated by ColumnTrees too, at every
        // nesting level rather than only this top one.
        // Nesting shape, node cap, depth cap, synthetic child names, map-key
        // requiredness, per-parent duplicate names — all of it BEFORE a
        // field id is allocated for any part of the request, and here
        // rather than in createTable so the PREPARE side of an atomic
        // creation refuses a malformed nested definition at prepare
        // time instead of at publish, when the receipt already exists.
        // (ColumnTrees subsumes the flat duplicate-name check: it
        // applies the same rule per sibling group.)
        ColumnTrees.validate(columns)
    }

    fun dropTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID? = null,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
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
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DROP)
                val ns = requireNamespace(h, cat, namespace)
                namespaceFence?.check(ns)
                val t =
                    TableRepo.findLive(h, cat.catalogId, ns.namespaceId, table)
                        ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                if (expectedTableUuid != null && t.tableUuid != expectedTableUuid) {
                    throw HoglakeException.TableRecreated(
                        "table '${ns.name}.${t.name}' no longer has the expected UUID: it was " +
                            "recreated; re-read it before retrying",
                        table = "${ns.name}.${t.name}",
                        expectedTableUuid = expectedTableUuid,
                        currentTableUuid = t.tableUuid,
                    )
                }
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                SnapshotRepo.insertChange(
                    h,
                    cat.catalogId,
                    alloc.snapshotId,
                    ChangeKind.TABLE_DROPPED,
                    t.tableId,
                )
                // THE WHOLE DROP, and it is O(columns): TableRepo.markDropped
                // and nothing else. The file rows stay exactly as they
                // are — live, on a table that is now dropped — and
                // RetirementService deletes them in paced batches once
                // `dropped_snapshot` sinks under the catalog's expiry
                // floor, queueing every data and puffin path (DVs first)
                // with reason `table_drop_gc`.
                //
                // Ending them here was the outage: 3,008,849 rows =
                // 44.6 s and 3.9 GB of WAL under the commit lock, past
                // every admission bound, rolled back by the statement
                // timeout, table left undroppable (#193). Bug hunt #16's
                // rule — a live DV must never outlive its data file
                // un-queued — is not weakened, it MOVED: the retirement
                // batch deletes `hog_delete_file` rows for its victims
                // BEFORE the `hog_data_file` rows, with no `end_snapshot`
                // clause, so a superseded DV cannot be taken away by the
                // data-file cascade without being queued
                // (DropDvLifecycleIntegrationTest).
                TableRepo.markDropped(h, cat.catalogId, t.tableId, alloc.snapshotId)
                CommitResult(snapshotId = alloc.snapshotId, schemaVersion = alloc.schemaVersion)
                    .withDroppedObjectUuid(t.tableUuid)
            }
        }

    /** A DDL barrier: stale snapshot-based writers conflict; blind appends follow lock order. */
    fun truncateTable(
        catalog: String,
        namespace: String,
        table: String,
        expectedTableUuid: UUID,
        author: String? = null,
        message: String? = null,
        namespaceFence: NamespaceFence? = null,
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
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                Locks.acquireCatalogCommitLock(h, cat.catalogId, cat.name, CommitLockPath.DDL)
                val ns = requireNamespace(h, cat, namespace)
                namespaceFence?.check(ns)
                val t =
                    TableRepo.findLive(h, cat.catalogId, ns.namespaceId, table)
                        ?: throw HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog'")
                if (t.tableUuid != expectedTableUuid) {
                    throw HoglakeException.TableRecreated(
                        "table '${ns.name}.${t.name}' no longer has the expected UUID: it was " +
                            "recreated; re-read it before retrying",
                        table = "${ns.name}.${t.name}",
                        expectedTableUuid = expectedTableUuid,
                        currentTableUuid = t.tableUuid,
                    )
                }
                val alloc = CatalogRepo.allocateSnapshot(h, cat.catalogId)
                SnapshotRepo.insert(h, cat.catalogId, alloc.snapshotId, alloc.schemaVersion, author, message)
                // Reuse the DDL conflict barrier, without changing the table's versioned metadata.
                SnapshotRepo.insertChange(h, cat.catalogId, alloc.snapshotId, ChangeKind.TABLE_ALTERED, t.tableId)
                SnapshotRepo.insertChange(h, cat.catalogId, alloc.snapshotId, ChangeKind.TABLE_DELETED_FROM, t.tableId)
                FileRepo.endLiveDeleteFiles(h, cat.catalogId, t.tableId, alloc.snapshotId)
                FileRepo.endLiveFiles(h, cat.catalogId, t.tableId, alloc.snapshotId)
                // Keep the row-id allocator: truncation must never reuse historical row IDs.
                CommitResult(snapshotId = alloc.snapshotId, schemaVersion = alloc.schemaVersion)
            }
        }

    /**
     * One table's identity, schema, specs and — depending on [totals]
     * and on whether a snapshot was asked for — its file totals.
     *
     * THREE TOTALS PATHS, and the choice between them is the whole of
     * #232. This endpoint used to run `FileRepo.aggregateAt` on every
     * call: `count(*)`, `sum(record_count)`, `sum(file_size_bytes)` over
     * every live `hog_data_file` row of the table. On gigahog-prod-us's
     * `ingest.events_raw` that is ~10M rows, 0.7 s quiet and 9 s under
     * load, charged against the 10-thread request pool — and the main
     * caller is the WRITER fleet, three calls per flush, which reads the
     * UUID and the schema and none of the numbers.
     *
     *  - [totals] false: no totals at all, and NO FILE ROW READ of any
     *    kind — not the manifest and not the sampler's summary of it.
     *    The identity read: name, UUID, columns, partition and sort
     *    specs. It is what a writer fetching a table's UUID and schema
     *    per flush should send; pyhoglake sends it from its next
     *    release, and nothing in this tree sends it yet.
     *  - [snapshot] or [atTimestamp] given: the exact aggregate at that
     *    snapshot, with no freshness fields. A time-travel read has no
     *    sampled answer available — the sampler measures the files LIVE
     *    at its own snapshot, and a scan is the only correct answer for
     *    a past one — and this path is a console/debugging one rather
     *    than a writer's, so it pays for correctness.
     *  - neither: the MAINTENANCE SAMPLER's published generation
     *    (`TierTotalsRepo`), with that generation's snapshot and start
     *    instant as `totalsSnapshotId` / `totalsAsOf`. Null totals when
     *    the generation does not cover the table, which is "not yet
     *    sampled" and never 0.
     *
     * WHY THE SAMPLER AND NOT A SOURCE OF ITS OWN: AGENTS.md's rule for
     * this path, in the maintenance section — "Dashboard and
     * partition-debt requests read persisted asynchronous summaries,
     * NEVER the manifest", which `MaintenanceStatusService`'s KDoc
     * spells out as "NEVER scan the manifest on this path". The sampler
     * already walks every live file once per generation and stores these
     * three measures per bucket, so a per-table sum over the published
     * generation is the answer already computed. See `TierTotalsRepo`'s
     * KDoc.
     *
     * THREE WAYS THE SAMPLE CAN FAIL TO BE AN ANSWER, all reported the
     * same way (totals absent) because a caller can do nothing different
     * about them:
     *
     *  1. no published sample — the sampler has never finished a scan
     *     of this catalog (warm-up, or a catalog created since), or the
     *     one it published is in a shape this build cannot parse;
     *  2. the table was created ABOVE the published generation's
     *     snapshot, so that scan never saw it. This is the check that
     *     needs `created_snapshot`: the sampler writes a tier row only
     *     for a bucket that HAS files, so "no tier rows" is otherwise
     *     indistinguishable from "covered and empty" — and a covered
     *     empty table must read 0, not "unknown";
     *  3. the published generation is not `measured` (V22's
     *     `measures_generation`), so its `record_count` may be
     *     undercounted. All three totals are withheld rather than two of
     *     three, because they travel as one fact on the wire and
     *     `record_count` is the one a reader looks at first; a response
     *     carrying files and bytes with rows silently missing is worse
     *     than one that says nothing. Reachable only on a deploy that
     *     crosses V22, and then for one generation.
     *
     * The table's own metadata is resolved at the requested snapshot on
     * every path. On the head path the totals therefore answer for the
     * SAMPLER's snapshot while the columns and specs answer for head —
     * which is why `totalsSnapshotId` is on the wire: the response says
     * which snapshot its numbers are exact at rather than implying they
     * are current.
     */
    fun getTable(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        totals: Boolean = true,
        namespaceFence: NamespaceFence? = null,
        @Suppress("UNUSED_PARAMETER") maxMetadataBytes: Int? = null,
    ): TableInfo =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            val at = resolveReadSnapshot(h, cat, snapshot, atTimestamp)
            // Asked for by the CALLER, not derived from `at`:
            // resolveReadSnapshot returns head when neither parameter is
            // given, so `at` alone cannot tell a head read from a
            // time-travel read that happens to name head — and the two
            // must answer differently, one from the sample and one from
            // the manifest.
            val timeTravel = snapshot != null || atTimestamp != null
            retainedPinnedRead(h, cat, at, timeTravel) {
                val ns = NamespaceRepo.requireForRead(h, cat, namespace, at, pinned = timeTravel)
                if (namespaceFence != null &&
                    (
                        ns.namespaceId != namespaceFence.expectedNamespaceId ||
                            ns.containment != namespaceFence.expectedContainment
                    )
                ) {
                    throw HoglakeException.NotFound(
                        "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                    )
                }
                val t =
                    TableRepo.findAt(h, cat.catalogId, ns.namespaceId, table, at)
                        ?: throw HoglakeException.NotFound(
                            "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                        )
                val sampled =
                    if (totals && !timeTravel) {
                        sampledTotals(h, cat.catalogId, t.tableId)
                    } else {
                        null
                    }
                val exact =
                    if (totals && timeTravel) {
                        FileRepo.aggregateAt(h, cat.catalogId, t.tableId, at)
                    } else {
                        null
                    }
                val columns = TableRepo.columnsAt(h, cat.catalogId, t.tableId, at)
                TableInfo(
                    tableId = t.tableId,
                    tableUuid = t.tableUuid,
                    comment = t.comment,
                    properties = t.properties,
                    namespace = ns.name,
                    name = t.name,
                    columns = columns,
                    // The snapshot every field above was resolved at, which
                    // a writer sends back as a commit's read_snapshot.
                    readSnapshotId = at,
                    recordCount = exact?.recordCount ?: sampled?.recordCount,
                    fileCount = exact?.fileCount ?: sampled?.fileCount,
                    fileSizeBytes = exact?.fileSizeBytes ?: sampled?.fileSizeBytes,
                    // Only a SAMPLE is dated. An exact aggregate carries no
                    // freshness, and stamping it would tell a client the
                    // number might be stale when it cannot be.
                    totalsSnapshotId = sampled?.snapshotId,
                    totalsAsOf = sampled?.asOf,
                    // The specs visible at the requested snapshot (null =
                    // unpartitioned/unsorted there); listTables skips both.
                    partitionSpec = SpecRepo.specAt(h, cat.catalogId, t.tableId, at),
                    sortSpec = SortRepo.sortSpecAt(h, cat.catalogId, t.tableId, at),
                    // The option as it was at `at`, named by the column at `at`:
                    // the field is top-level, and while the option is on it can
                    // be neither dropped nor renamed, so the lookup cannot miss.
                    objectPrefixField =
                        LayoutRepo.layoutAt(h, cat.catalogId, t.tableId, at)?.let { id ->
                            columns.single { it.fieldId == id }.def.name
                        },
                )
            }
        }

    /**
     * Live tables at head, each with its comment, its file rollup and
     * its retained-history counts.
     *
     * HEAD-ONLY, deliberately and completely: there are no snapshot /
     * at-timestamp parameters on this endpoint (a known gap — see
     * duckdb-client/DESIGN.md's head-only-listings finding), so every
     * field of every row answers for the SAME snapshot, the catalog
     * head. That is the property worth keeping if time travel is ever
     * added here: a listing whose comment came from head and whose
     * aggregates came from somewhere else would be a lie no caller
     * could detect.
     *
     * ONE query for the whole listing — the per-table
     * `FileRepo.aggregateAt` this used to run was an N+1 that grew with
     * the namespace. Columns and specs are not loaded at all: the row
     * type no longer has them (see [TableSummaryInfo]).
     */
    fun listTables(
        catalog: String,
        namespace: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): List<TableSummaryInfo> {
        fun run(h: Handle): List<TableSummaryInfo> {
            val cat = requireCatalog(h, catalog)
            return if (snapshot == null && atTimestamp == null) {
                val ns = requireNamespace(h, cat, namespace)
                namespaceFence?.checkRead(ns) {
                    HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                }
                // No head argument: the statement reads the catalog's head and
                // expiry floor itself, so every number in every row comes off
                // ONE MVCC snapshot without a transaction, an isolation level,
                // or any assumption about what the caller is already inside.
                TableRepo.listLiveSummaries(h, cat.catalogId, ns.namespaceId)
            } else {
                val at = resolveReadSnapshot(h, cat, snapshot, atTimestamp)
                retainedPinnedRead(h, cat, at, pinned = true) {
                    val ns = NamespaceRepo.requireForRead(h, cat, namespace, at, pinned = true)
                    namespaceFence?.checkRead(ns) {
                        HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
                    }
                    TableRepo.listLiveSummaries(h, cat.catalogId, ns.namespaceId, at)
                }
            }
        }
        return if (namespaceFence != null) {
            jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ, ::run)
        } else {
            jdbi.withHandleUnchecked(::run)
        }
    }

    fun listTablesPage(
        catalog: String,
        namespace: String,
        after: String? = null,
        limit: Int = 100,
        namespaceFence: NamespaceFence? = null,
    ): Pair<List<TableSummaryInfo>, Boolean> =
        jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ) { h ->
            val cat = requireCatalog(h, catalog)
            val ns = requireNamespace(h, cat, namespace)
            if (namespaceFence != null &&
                (
                    ns.namespaceId != namespaceFence.expectedNamespaceId ||
                        ns.containment != namespaceFence.expectedContainment
                )
            ) {
                throw HoglakeException.NotFound("namespace '$namespace' in catalog '$catalog'")
            }
            val bounded = limit.coerceIn(1, 1000)
            val rows =
                h.createQuery(
                    """
                    SELECT t.table_id, t.table_uuid, tv.name, tv.comment
                    FROM hog_table_version tv
                    JOIN hog_table t
                      ON t.catalog_id = tv.catalog_id AND t.table_id = tv.table_id
                    WHERE tv.catalog_id = :catalogId
                      AND tv.namespace_id = :namespaceId
                      AND tv.end_snapshot IS NULL
                      AND t.dropped_snapshot IS NULL
                      ${if (after != null) "AND tv.name > :after" else ""}
                    ORDER BY tv.name ASC
                    LIMIT :limit
                    """,
                )
                    .bind("catalogId", cat.catalogId)
                    .bind("namespaceId", ns.namespaceId)
                    .also { if (after != null) it.bind("after", after) }
                    .bind("limit", bounded + 1)
                    .map { rs, _ ->
                        TableSummaryInfo(
                            tableId = rs.getLong("table_id"),
                            tableUuid = rs.getObject("table_uuid", UUID::class.java),
                            name = rs.getString("name"),
                            comment = rs.getString("comment"),
                            recordCount = 0,
                            fileCount = 0,
                            fileSizeBytes = 0,
                            snapshotCount = 0,
                            earliestSnapshotId = null,
                        )
                    }
                    .list()
            rows.take(bounded) to (rows.size > bounded)
        }

    // ---- files + changefeed ----------------------------------------------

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
    ): List<DataFile> {
        fun run(h: Handle): List<DataFile> {
            val cat = requireCatalog(h, catalog)
            val at = resolveReadSnapshot(h, cat, snapshot, atTimestamp)
            val pinned = snapshot != null || atTimestamp != null
            val ns = NamespaceRepo.requireForRead(h, cat, namespace, at, pinned)
            namespaceFence?.checkRead(ns) {
                HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog' at snapshot $at")
            }
            val t =
                TableRepo.findAt(h, cat.catalogId, ns.namespaceId, table, at)
                    ?: throw HoglakeException.NotFound(
                        "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                    )
            // A filter on a key the table does not partition by at [at] can
            // only be a client bug (or a stale spec), so refuse it rather
            // than return an empty page the caller reads as "no such files".
            if (partitionFilter.isNotEmpty()) {
                val arity =
                    SpecRepo.specAt(h, cat.catalogId, t.tableId, at)?.fields?.size ?: 0
                val bad = partitionFilter.keys.firstOrNull { it < 0 || it >= arity }
                if (bad != null) {
                    throw HoglakeException.Validation(
                        "partition key_index $bad is out of range for table " +
                            "'${ns.name}.${t.name}' ($arity partition keys)",
                    )
                }
            }
            // Ordering bounds are attached to the RETURNED page only, so a
            // paged request pays the bound decode for its page, not the
            // whole manifest.
            return withOrderingBounds(
                h,
                cat.catalogId,
                t.tableId,
                at,
                FileRepo.listAt(h, cat.catalogId, t.tableId, at, sort, desc, limit, offset, partitionFilter),
            )
        }
        return if (namespaceFence != null) {
            jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ, ::run)
        } else {
            jdbi.withHandleUnchecked(::run)
        }
    }

    /**
     * The partition fields of the table at the read snapshot, each with
     * the distinct stored values it takes across the live files — what a
     * "filter by partition" UI offers. The server returns the stored
     * strings verbatim and never decodes them; decoding (a day ordinal to
     * a date, an identity value to itself) is the caller's job, matching
     * the files table's partition column.
     */
    fun partitionValues(
        catalog: String,
        namespace: String,
        table: String,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): PartitionValues {
        val exec: (Handle) -> PartitionValues = { h ->
            val cat = requireCatalog(h, catalog)
            val at = resolveReadSnapshot(h, cat, snapshot, atTimestamp)
            val pinned = snapshot != null || atTimestamp != null
            val ns = NamespaceRepo.requireForRead(h, cat, namespace, at, pinned)
            namespaceFence?.checkRead(ns) {
                HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog' at snapshot $at")
            }
            val t =
                TableRepo.findAt(h, cat.catalogId, ns.namespaceId, table, at)
                    ?: throw HoglakeException.NotFound(
                        "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                    )
            val spec = SpecRepo.specAt(h, cat.catalogId, t.tableId, at)
            if (spec == null) {
                PartitionValues(-1, emptyList())
            } else {
                val fields =
                    spec.fields.mapIndexed { keyIndex, field ->
                        val cap = PartitionValues.PARTITION_VALUES_CAP
                        val values =
                            FileRepo.distinctPartitionValues(
                                h,
                                cat.catalogId,
                                t.tableId,
                                at,
                                keyIndex,
                                // One past the cap, so "there are more" is
                                // distinguishable from "exactly cap values".
                                cap + 1,
                            )
                        PartitionFieldValues(
                            sourceFieldId = field.sourceFieldId,
                            transform = field.transform,
                            transformParam = field.transformParam,
                            values = values.take(cap),
                            truncated = values.size > cap,
                        )
                    }
                PartitionValues(spec.specId, fields)
            }
        }
        return if (namespaceFence != null) {
            jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ, exec)
        } else {
            jdbi.withHandleUnchecked(exec)
        }
    }

    /**
     * Attach each file's ordering-key range — the bounds of the column
     * the table's rows are ORDERED by, which is what tells a reader
     * which files a predicate can skip and which files overlap.
     *
     * The key is the TABLE's, resolved once for the whole listing:
     *
     *  - a sort spec at [at] means the rows are ordered by its LEADING
     *    field, so that field's stored bounds are the answer. The
     *    leading field alone: it is the only one whose range is a
     *    contiguous interval per file (the second key only orders rows
     *    that TIE on the first, so its per-file min/max spans the whole
     *    column and prunes nothing), and it is the field a reader's
     *    predicate has to hit before any other key matters.
     *  - no sort spec means the only ordering is the append order,
     *    which is the row id.
     *
     * Bounds come from ONE query for the whole page, not one per file.
     * A file with no stats row for the key gets no bounds rather than
     * an invented range: pending/failed files have no rows at all, and
     * a key column added after a file landed has none on that file.
     * The row-id range needs no stats and is always given — row_id_start
     * is assigned at commit for every file, deferred stats included.
     */
    private fun withOrderingBounds(
        h: Handle,
        catalogId: Long,
        tableId: Long,
        at: Long,
        files: List<DataFile>,
    ): List<DataFile> {
        val leading =
            SortRepo.sortSpecAt(h, catalogId, tableId, at)?.fields?.firstOrNull()
                ?: return files.map { it.copy(orderingBounds = rowIdBounds(it)) }
        // A sort spec can outlive the column it names only through a
        // drop, which AlterService refuses while the column is a sort
        // source — but a read at an older snapshot can still land on a
        // spec whose source is not visible there, and a field id with no
        // column has no type to decode its bounds under.
        val (path, column) =
            columnsByFieldId(TableRepo.columnsAt(h, catalogId, tableId, at))[leading.sourceFieldId]
                ?: return files
        val statsByFile =
            FileRepo.columnStatsFor(h, catalogId, files.map { it.dataFileId }, leading.sourceFieldId)
        return files.map { file ->
            val stats = statsByFile[file.dataFileId] ?: return@map file
            file.copy(
                orderingBounds =
                    FileOrderingBounds.SortKey(
                        FileColumnStats(
                            fieldId = leading.sourceFieldId,
                            name = column.def.name,
                            path = path,
                            type = column.def.type,
                            typeParams = column.def.typeParams,
                            stats = stats,
                        ),
                    ),
            )
        }
    }

    /**
     * The row-id range of one file, or null when there is no range to
     * state: an EMPTY file spans nothing, and `row_id_start - 1` as its
     * maximum would read as a range running backwards.
     *
     * The maximum is positional arithmetic, which is only sound while
     * the ids ARE positions. A compaction output's are not (see
     * [FileOrderingBounds.RowIds]), so it reports its minimum and
     * leaves the maximum unknown.
     */
    private fun rowIdBounds(file: DataFile): FileOrderingBounds? {
        if (file.recordCount <= 0L) return null
        return FileOrderingBounds.RowIds(
            lower = file.rowIdStart,
            upper = if (file.explicitRowIds) null else file.rowIdStart + file.recordCount - 1,
        )
    }

    /**
     * Per-column statistics for ONE data file (GET
     * .../files/{fileId}/stats), with each stats row joined to its
     * column identity — name, dotted path, type — as visible at the
     * resolved snapshot. The file must belong to the named table and be
     * visible at that snapshot (404 otherwise, like every read here).
     *
     * The join is deliberately REFLECTIVE, never generative: one entry
     * per stored stats row whose field id resolves to a visible column.
     * Variant columns and containers never have rows (the commit door
     * refuses them; the hydrator never emits them), so they never
     * appear; a row whose field id is not visible at the snapshot (a
     * dropped column) is omitted, because without a column there is no
     * type to decode its bounds under.
     *
     * Decoding of the bound BYTES is the wire layer's job
     * (api/FileStatsDto, over stats/BoundWire) — this returns the
     * stored rows and the type context, nothing pre-rendered.
     */
    fun fileStats(
        catalog: String,
        namespace: String,
        table: String,
        fileId: Long,
        snapshot: Long? = null,
        atTimestamp: Instant? = null,
        namespaceFence: NamespaceFence? = null,
    ): FileStats {
        fun run(h: Handle): FileStats {
            val cat = requireCatalog(h, catalog)
            val at = resolveReadSnapshot(h, cat, snapshot, atTimestamp)
            val pinned = snapshot != null || atTimestamp != null
            val ns = NamespaceRepo.requireForRead(h, cat, namespace, at, pinned)
            namespaceFence?.checkRead(ns) {
                HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog' at snapshot $at")
            }
            val t =
                TableRepo.findAt(h, cat.catalogId, ns.namespaceId, table, at)
                    ?: throw HoglakeException.NotFound(
                        "table '$namespace.$table' in catalog '$catalog' at snapshot $at",
                    )
            val file =
                FileRepo.findAt(h, cat.catalogId, t.tableId, fileId, at)
                    ?: throw HoglakeException.NotFound(
                        "data file $fileId of table '${ns.name}.${t.name}' in catalog " +
                            "'$catalog' at snapshot $at",
                    )
            // pending/failed files have no stats rows by construction —
            // answer the explicit empty shape without querying for rows
            // that cannot exist.
            if (file.statsState != StatsState.PROVIDED) {
                return FileStats(fileId, file.statsState, emptyList())
            }
            val byFieldId = columnsByFieldId(TableRepo.columnsAt(h, cat.catalogId, t.tableId, at))
            return FileStats(
                fileId,
                file.statsState,
                resolveColumnStats(FileRepo.columnStats(h, cat.catalogId, fileId), byFieldId),
            )
        }
        return if (namespaceFence != null) {
            jdbi.inTransactionUnchecked(TransactionIsolationLevel.REPEATABLE_READ, ::run)
        } else {
            jdbi.withHandleUnchecked(::run)
        }
    }

    /**
     * Changefeed plan for (fromSnapshot, toSnapshot]: the table's
     * identity (uuid — incarnation changes are visible, not deduced),
     * the resolved range, the files whose begin_snapshot falls in the
     * half-open range (append order), and the deletion vectors
     * registered in the same range (begin_snapshot, delete_file_id
     * order) — the deletions feed.
     *
     * Expiry guard: fromSnapshot is EXCLUSIVE, so the lowest snapshot
     * the plan draws from is fromSnapshot + 1. That must be retained:
     * fromSnapshot < earliest_snapshot_id - 1 means part of the range
     * has been expired -> [HoglakeException.Expired] (HTTP 410); the
     * consumer must reconcile from a full scan, never silently skip.
     */
    fun changes(
        catalog: String,
        namespace: String,
        table: String,
        fromSnapshot: Long,
        toSnapshot: Long? = null,
        namespaceFence: NamespaceFence? = null,
    ): ChangesPlan =
        jdbi.inTransactionUnchecked { h ->
            // Keep the retention floor, truncate barriers and file plan on one MVCC snapshot.
            h.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            val cat = requireCatalog(h, catalog)
            val to = resolveSnapshot(cat, toSnapshot)
            if (fromSnapshot < 0) {
                throw HoglakeException.Validation("from_snapshot must be >= 0, got $fromSnapshot")
            }
            if (fromSnapshot > to) {
                throw HoglakeException.Validation(
                    "from_snapshot $fromSnapshot is beyond to_snapshot $to",
                )
            }
            val floor = TimeTravelRepo.expiryFloor(h, cat.catalogId)
            if (fromSnapshot < floor.earliestSnapshotId - 1) {
                throw HoglakeException.Expired(
                    "from_snapshot $fromSnapshot reaches below the expiry floor " +
                        "(earliest retained snapshot is ${floor.earliestSnapshotId}" +
                        "${floor.reachedAtSuffix()}): part of the range is " +
                        "gone; reconcile by re-reading from a full scan at a retained " +
                        "snapshot instead of consuming this feed",
                )
            }
            // An explicit to_snapshot pins the feed: its table and namespace
            // are the ones alive at `to`, as for every other pinned read.
            val ns = NamespaceRepo.requireForRead(h, cat, namespace, to, pinned = toSnapshot != null)
            namespaceFence?.checkRead(ns) {
                HoglakeException.NotFound("table '$namespace.$table' in catalog '$catalog' at snapshot $to")
            }
            val t =
                TableRepo.findAt(h, cat.catalogId, ns.namespaceId, table, to)
                    ?: throw HoglakeException.NotFound(
                        "table '$namespace.$table' in catalog '$catalog' at snapshot $to",
                    )
            // TRUNCATE and replacement end files and register no deletion vector for
            // this append-oriented feed to carry the deletion. Truncate is the
            // 'table_altered' + 'table_deleted_from' pair of one snapshot; a
            // replacement that ended files of the table is its 'table_replaced'
            // row. Both are change rows, which retention keeps for exactly the
            // snapshots it keeps, so the barrier holds at the floor too.
            val truncated =
                h.createQuery(
                    """
                    SELECT c.snapshot_id FROM hog_snapshot_change c
                    WHERE c.catalog_id = :catalogId AND c.object_id = :tableId
                      AND c.snapshot_id > :fromSnapshot AND c.snapshot_id <= :toSnapshot
                      AND (
                        c.kind = 'table_replaced'
                        OR (c.kind = 'table_deleted_from' AND EXISTS (
                          SELECT 1 FROM hog_snapshot_change ddl
                          WHERE ddl.catalog_id = c.catalog_id AND ddl.object_id = c.object_id
                            AND ddl.snapshot_id = c.snapshot_id AND ddl.kind = 'table_altered')))
                    ORDER BY c.snapshot_id LIMIT 1
                    """,
                ).bind("catalogId", cat.catalogId)
                    .bind("tableId", t.tableId)
                    .bind("fromSnapshot", fromSnapshot)
                    .bind("toSnapshot", to)
                    .mapTo(Long::class.java)
                    .findOne()
            if (truncated.isPresent) {
                throw HoglakeException.ReconciliationRequired(
                    "table '${ns.name}.${t.name}' was truncated or replaced at snapshot ${truncated.get()}; " +
                        "changefeed window ($fromSnapshot, $to] cannot represent this deletion. " +
                        "Reconcile the destination from a full snapshot before advancing its checkpoint.",
                )
            }
            ChangesPlan(
                tableUuid = t.tableUuid,
                fromSnapshot = fromSnapshot,
                toSnapshot = to,
                files = FileRepo.changedIn(h, cat.catalogId, t.tableId, fromSnapshot, to),
                deleteFiles =
                    DeleteFileReadRepo.changedIn(
                        h,
                        cat.catalogId,
                        t.tableId,
                        fromSnapshot,
                        to,
                    ),
            )
        }

    // ---- snapshots -------------------------------------------------------

    /**
     * One page of snapshots (changes populated), plus whether more pages
     * exist. Two mutually exclusive cursors:
     *
     *  - [after] (default): ids > after, ascending — the original feed.
     *  - [before] non-null: ids < before, DESCENDING — a UI walks
     *    newest-first starting at head + 1 and pages down with the last
     *    id of each page. Supplying [before] alongside a non-zero
     *    [after] is a Validation (422).
     */
    fun listSnapshots(
        catalog: String,
        after: Long,
        limit: Int,
        before: Long? = null,
    ): Pair<List<Snapshot>, Boolean> {
        if (limit < 1) throw HoglakeException.Validation("limit must be >= 1, got $limit")
        if (before != null && after != 0L) {
            throw HoglakeException.Validation(
                "'before' and a non-zero 'after' are mutually exclusive; supply at most one cursor",
            )
        }
        return jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            val raw =
                if (before != null) {
                    SnapshotRepo.pageBefore(h, cat.catalogId, before, limit + 1)
                } else {
                    SnapshotRepo.page(h, cat.catalogId, after, limit + 1)
                }
            val hasMore = raw.size > limit
            val page = raw.take(limit)
            if (page.isEmpty()) return@withHandleUnchecked Pair(emptyList(), false)
            // The page is contiguous in either direction; changesFor takes
            // the range low-to-high.
            val changes =
                SnapshotRepo.changesFor(
                    h,
                    cat.catalogId,
                    minOf(page.first().snapshotId, page.last().snapshotId),
                    maxOf(page.first().snapshotId, page.last().snapshotId),
                )
            Pair(
                page.map { it.copy(changes = changes[it.snapshotId] ?: emptyList()) },
                hasMore,
            )
        }
    }

    // ---- consumer offsets ------------------------------------------------

    fun commitOffset(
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
            jdbi.inTransactionUnchecked { h ->
                val cat = requireCatalog(h, catalog)
                if (snapshotId < 0 || snapshotId > cat.headSnapshotId) {
                    throw HoglakeException.Validation(
                        "snapshot $snapshotId out of range [0, ${cat.headSnapshotId}]",
                    )
                }
                // The floor guard (mirrors every read path's 410 contract):
                // a committed offset below earliest_snapshot_id is a
                // position in expired history the consumer can never read
                // from — and on consumer_floor catalogs it would pin every
                // future expiry sweep to a zero-work return FOREVER (the
                // sweep's min-offset bound could never rise above the
                // floor, and no offset-delete API exists to unwedge it).
                if (snapshotId < cat.earliestSnapshotId) {
                    val floor = TimeTravelRepo.expiryFloor(h, cat.catalogId)
                    throw HoglakeException.Expired(
                        "cannot commit offset at snapshot $snapshotId: it is below the " +
                            "expiry floor (earliest retained snapshot is " +
                            "${floor.earliestSnapshotId}${floor.reachedAtSuffix()}); " +
                            "reconcile from a full scan at a retained snapshot",
                    )
                }
                // The uuid must name a table this catalog has EVER had — any
                // incarnation, dropped included (offsets deliberately survive
                // drops so consumers SEE incarnation changes). A garbage uuid
                // would otherwise pin the consumer_floor retention floor
                // forever.
                val known =
                    h.createQuery(
                        "SELECT 1 FROM hog_table WHERE catalog_id = :catalogId AND table_uuid = :tableUuid",
                    )
                        .bind("catalogId", cat.catalogId)
                        .bind("tableUuid", tableUuid)
                        .mapTo(Int::class.javaObjectType)
                        .findOne()
                        .isPresent
                if (!known) {
                    throw HoglakeException.Validation(
                        "unknown table_uuid $tableUuid in catalog '$catalog'",
                    )
                }
                val committed =
                    try {
                        OffsetRepo.upsert(h, cat.catalogId, consumerId, tableUuid, snapshotId)
                    } catch (e: UnableToExecuteStatementException) {
                        // No commit lock here, so an offset commit that
                        // resolved the catalog and then queued on a catalog
                        // drop's row lock fails its foreign key once the drop
                        // commits: the drop won, and the answer is a 404.
                        if (Pg.isCatalogForeignKeyViolation(e)) {
                            throw HoglakeException.NotFound("catalog '$catalog'")
                        }
                        throw e
                    }
                        ?: throw HoglakeException.OffsetRegression(
                            "consumer '$consumerId' already committed past snapshot $snapshotId " +
                                "for table $tableUuid",
                        )
                // Reaching an incarnation at or past the snapshot that
                // created it is the consumer's own statement that it has
                // reconciled across an atomic replacement. Its rows on the
                // incarnations that one replaced would otherwise pin the
                // consumer_floor expiry forever — nothing else will ever
                // advance them. Same transaction as the upsert, so a
                // consumer never observes both rows as durable.
                //
                // The BACKWARD walk, from the row just committed: a
                // primary-key hop per replacement and, on the overwhelming
                // majority of commits, zero hops. The forward all-consumer
                // form is the expiry sweep's, and would cost O(this
                // consumer's offset count) here on every single commit.
                OffsetRepo.releaseAncestorsOf(h, cat.catalogId, consumerId, tableUuid, snapshotId)
                committed
            }
        }

    /** Every consumer's offsets, enriched with table names for listing. */
    fun listConsumers(catalog: String): List<com.posthog.hoglake.model.ConsumerTableOffset> =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            OffsetRepo.listAll(h, cat.catalogId)
        }

    fun listOffsets(
        catalog: String,
        consumerId: String,
    ): List<ConsumerOffset> =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            OffsetRepo.list(h, cat.catalogId, consumerId)
        }

    /** One (consumer, table_uuid) offset; no stored row -> NotFound (404). */
    fun getOffset(
        catalog: String,
        consumerId: String,
        tableUuid: UUID,
    ): ConsumerOffset =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            OffsetRepo.find(h, cat.catalogId, consumerId, tableUuid)
                ?: throw HoglakeException.NotFound(
                    "no offset for consumer '$consumerId' on table $tableUuid " +
                        "in catalog '$catalog'",
                )
        }

    // ---- time travel -----------------------------------------------------

    /**
     * Resolve an ISO timestamp to a snapshot id: the largest retained
     * snapshot with snapshot_time <= [atTimestamp] (between two
     * snapshots -> the lower; after head's time -> head). A timestamp
     * before the earliest RETAINED snapshot's time ->
     * [HoglakeException.Expired].
     */
    fun resolveTimestamp(
        catalog: String,
        atTimestamp: Instant,
    ): Long = resolveSnapshot(catalog, atTimestamp).snapshotId

    fun resolveSnapshot(
        catalog: String,
        atTimestamp: Instant,
    ): SnapshotResolution =
        jdbi.withHandleUnchecked { h ->
            val cat = requireCatalog(h, catalog)
            TimeTravelRepo.resolveSnapshot(
                h,
                cat.catalogId,
                TimeTravelRepo.earliestSnapshotId(h, cat.catalogId),
                atTimestamp,
            )
        }

    // ---- helpers ---------------------------------------------------------

    private fun requireCatalog(
        h: Handle,
        name: String,
    ): CatalogInfo =
        CatalogRepo.findByName(h, name)
            ?: throw HoglakeException.NotFound("catalog '$name'")

    private fun requireNamespace(
        h: Handle,
        cat: CatalogInfo,
        name: String,
    ): NamespaceInfo =
        NamespaceRepo.findLiveByName(h, cat.catalogId, name)
            ?: throw HoglakeException.NotFound("namespace '$name' in catalog '${cat.name}'")

    /**
     * Uniqueness of a new namespace's name (docs/identifier-case.md,
     * "Uniqueness"), under the commit lock: a live namespace spelled
     * exactly as [name] is refused as it always was; one fold-equal to it
     * is staged through [collidingNames].
     */
    private fun requireNamespaceNameFree(
        h: Handle,
        cat: CatalogInfo,
        name: String,
    ) {
        val live = NamespaceRepo.liveFoldEqual(h, cat.catalogId, name)
        live.firstOrNull { it.name == name }?.let { throw CollidingNames.namespaceExists(it.name) }
        live.firstOrNull()?.let { other ->
            collidingNames.at(cat.name, null).found(CollidingNames.Kind.NAMESPACE) {
                CollidingNames.namespaceExists(other.name)
            }
        }
    }

    /** Time-travel target: default head; reject out-of-range ids. */
    private fun resolveSnapshot(
        cat: CatalogInfo,
        snapshot: Long?,
    ): Long {
        val s = snapshot ?: return cat.headSnapshotId
        if (s < 0 || s > cat.headSnapshotId) {
            throw HoglakeException.Validation(
                "snapshot $s out of range [0, ${cat.headSnapshotId}] for catalog '${cat.name}'",
            )
        }
        return s
    }

    /** Only pinned reads need a final floor check after their dependent metadata statements. */
    private inline fun <T> retainedPinnedRead(
        h: Handle,
        cat: CatalogInfo,
        at: Long,
        pinned: Boolean,
        body: () -> T,
    ): T =
        try {
            body()
        } finally {
            if (pinned) resolveReadSnapshot(h, cat, at, null)
        }

    /**
     * Point-in-time read target for getTable/listFiles: at most one of
     * [snapshot] / [atTimestamp] (both -> Validation); a timestamp
     * resolves via [TimeTravelRepo.resolveTimestamp]; an explicit
     * snapshot id below the expiry floor -> [HoglakeException.Expired].
     * Head reads (neither given) never hit the floor.
     */
    private fun resolveReadSnapshot(
        h: Handle,
        cat: CatalogInfo,
        snapshot: Long?,
        atTimestamp: Instant?,
    ): Long {
        if (snapshot != null && atTimestamp != null) {
            throw HoglakeException.Validation(
                "snapshot and at_timestamp are mutually exclusive; supply at most one",
            )
        }
        if (atTimestamp != null) {
            return TimeTravelRepo.resolveTimestamp(
                h,
                cat.catalogId,
                TimeTravelRepo.earliestSnapshotId(h, cat.catalogId),
                atTimestamp,
            )
        }
        val at = resolveSnapshot(cat, snapshot)
        if (snapshot != null) {
            val floor = TimeTravelRepo.expiryFloor(h, cat.catalogId)
            if (at < floor.earliestSnapshotId) {
                throw HoglakeException.Expired(
                    "snapshot $at is below the expiry floor (earliest retained snapshot " +
                        "is ${floor.earliestSnapshotId}${floor.reachedAtSuffix()}) " +
                        "for catalog '${cat.name}'",
                )
            }
        }
        return at
    }
}

/** A usable per-table sample: the three totals plus what dates them. */
internal data class SampledTotals(
    val recordCount: Long,
    val fileCount: Long,
    val fileSizeBytes: Long,
    val snapshotId: Long,
    val asOf: Instant,
)

/**
 * The published generation's totals for one table, or null when that
 * generation is not an answer for it — the three cases enumerated in
 * [CatalogService.getTable]'s KDoc, in the order they are checked here.
 * One indexed row read, never a file scan: what a head GET answers with,
 * and what an alter that changed nothing answers with (AlterService),
 * since neither has a snapshot of its own to be exact for.
 *
 * NO COMPACTION-POLICY CHECK, unlike `PartitionListingService` and
 * `PartitionStatsService`, which both discard a sample computed
 * under a different `targetBytes` / min / max. Those read
 * `small_count`, `small_bytes` and `selected`, which ARE the policy's
 * output. `file_count`, `record_count` and `total_bytes` are counts
 * of files, rows and bytes: the policy cannot change them, so
 * discarding a sample over it would throw away a correct answer.
 * That is also why CatalogService needs no policy knobs in its
 * constructor.
 */
internal fun sampledTotals(
    h: Handle,
    catalogId: Long,
    tableId: Long,
): SampledTotals? {
    // 1. the sampler has no row for the catalog at all (warm-up),
    //    or it has one with no published sample, or with a sample
    //    this build cannot parse — the sampler's own lenient read,
    //    because a newer replica's shape must degrade the numbers
    //    rather than 500 a request path.
    val tier = TierTotalsRepo.totalsFor(h, catalogId, tableId) ?: return null
    val sample = tier.sample ?: return null
    // 2. the scan never saw this table.
    if (tier.createdSnapshot > sample.snapshotId) return null
    // 3. rows may be undercounted for the whole generation.
    if (!tier.measured) return null
    return SampledTotals(
        recordCount = tier.recordCount,
        fileCount = tier.fileCount,
        fileSizeBytes = tier.fileSizeBytes,
        snapshotId = sample.snapshotId,
        // startedAt, NOT the summary row's sampled_at: a generation
        // runs for tens of minutes, so the publish instant is up to
        // that far after the numbers were true. `startedAt` is when
        // `snapshotId` was captured, so the pair makes ONE claim —
        // the distinction PartitionListing's own comment records.
        asOf = sample.startedAt,
    )
}
