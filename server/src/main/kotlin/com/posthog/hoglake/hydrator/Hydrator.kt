package com.posthog.hoglake.hydrator

import com.fasterxml.jackson.databind.ObjectMapper
import com.posthog.hoglake.model.BOUND_WIDENING_TYPES
import com.posthog.hoglake.model.BoundReencode
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.HydratorSweepResult
import com.posthog.hoglake.model.MaintenanceTask
import com.posthog.hoglake.model.MaintenanceTrigger
import com.posthog.hoglake.model.ObjectPrefix
import com.posthog.hoglake.model.ObjectPrefixLayout
import com.posthog.hoglake.model.RehydrateResult
import com.posthog.hoglake.model.SplitOffsets
import com.posthog.hoglake.model.boundReencodeFor
import com.posthog.hoglake.observability.Audit
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.LayoutRepo
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.MaintenanceRunStore
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.persistence.SpecRepo
import com.posthog.hoglake.persistence.TableRepo
import com.posthog.hoglake.persistence.bindBigintArrayOrNull
import com.posthog.hoglake.service.HydratorMaintenanceBackend
import com.posthog.hoglake.stats.IcebergSingleValue
import com.posthog.hoglake.storage.StorageAccess
import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.kotlin.inTransactionUnchecked
import org.jdbi.v3.core.statement.Update
import java.sql.Types
import java.time.Instant

/**
 * Async stats hydration for deferred-stats registrations (the
 * footer-shipping decision in ../README.md): files committed with
 * `stats_state = 'pending'` get their parquet footers read from the object
 * store (parquet-java — the project's one parquet library), per-column
 * statistics aggregated across row groups, bounds encoded in Iceberg
 * single-value form, and the row flipped to `'provided'` — or `'failed'`
 * when the object is missing/unparseable or the registered record_count
 * does not match the footer.
 *
 * The footer read doubles as the field-id AUDIT: any primitive leaf
 * without a `PARQUET:field_id` flags the row
 * (`hog_data_file.missing_field_ids`) — such files bind columns by name,
 * so AlterService refuses `add_column`/`rename_column` while a FLAGGED
 * file is live, and CatalogMetrics gauges the flagged population
 * (`hoglake_missing_field_id_files`). After the fact, not before: a
 * file is trusted until this sweep reaches it, and the sweep is a
 * queue — [CLAIM_PENDING_SQL] walks each catalog's pending files in
 * `data_file_id` order from the lowest pending id each sweep,
 * [DEFAULT_SWEEP_LIMIT] per replica per HOGLAKE_HYDRATOR_INTERVAL_MS
 * split across the catalogs with work, SKIP LOCKED across replicas —
 * so a new file waits behind the whole backlog: backlog / (limit ×
 * replicas) intervals at best, unbounded on a catalog whose backlog
 * grows. A file registered with client-shipped
 * stats is never claimed and never checked at all (#445).
 *
 * The same footer also yields the file's row-group start offsets
 * (`hog_data_file.split_offsets`, [FooterSplitOffsets]), written in the
 * statement that flips the file to `provided` — or NULL past
 * [SplitOffsets.MAX_ROW_GROUPS] row groups or when the footer gives no
 * list honouring the contract. Readers cut such a file evenly.
 *
 * Footer-only: nothing here decodes data pages. When the registration
 * carried `footer_size`, only the object's tail is fetched (ranged GET);
 * otherwise (or if the tail turns out not to contain everything the footer
 * parse needs) the whole object is fetched — capped at
 * [maxWholeObjectBytes] (HOGLAKE_HYDRATOR_MAX_WHOLE_OBJECT_BYTES): a
 * larger file without a usable footer_size fails structurally instead of
 * buffering unbounded bytes on the heap.
 *
 * Failure taxonomy: TRANSIENT object-store failures (throttle/5xx,
 * connection, timeout — anything but a definitive 404/NoSuchKey) leave
 * the file 'pending' for the next sweep. The log line and
 * `hoglake_hydrator_transient_errors_total` are emitted immediately: they
 * record an object-store event that happened whether or not the sweep
 * commits, so a rolled-back sweep still shows the throttle storm (#488).
 * A file with narrow bounds left pending by the promote stats fence or
 * the staged-entry budget ([MAX_STAGED_NARROW_ENTRIES]) counts there too,
 * as `promote_fence` or `staged_budget`, deferred to the COMMIT: that is
 * the sweep's own outcome.
 * STRUCTURAL failures (object missing, unparseable footer,
 * registration mismatch, over-cap) mark it 'failed'. 'failed' is
 * terminal to the sweep but operator-recoverable: [rehydrateFailed]
 * (POST /maintenance/rehydrate) flips failed rows back to pending.
 *
 * Work-claiming: one sweep is ONE transaction whose claim query uses
 * FOR UPDATE SKIP LOCKED, so concurrent replicas hydrate DISJOINT sets
 * instead of racing the same pending head through S3 (the guarded flip
 * kept that correct but paid N× the GETs). The row locks are held across
 * the footer fetches — acceptable for a background sweep bounded by
 * [runOnce]'s limit; foreground paths never lock pending rows. The claim
 * is PER CATALOG, each under its own savepoint and timeout
 * ([claimPending], #269): catalogs share the sweep's limit evenly, and
 * a catalog whose claim is slow loses its share, not the sweep.
 *
 * THE SIZE FLOOR (#432, [minFileBytes]) gates the STATS ROWS, not the
 * footer read. Every pending file is claimed, its footer read and
 * field-id checked, and its stats aggregated, exactly as before; a file
 * under the floor then flips to `provided` with `missing_field_ids` and
 * `split_offsets` set but NO `hog_file_column_stats` rows (the "provided,
 * no stats" state a reader already treats as no bounds), counted in the
 * ledger as `stats_skipped_below_floor`. Its stats would never prune
 * anything, and its rows would be inserted only for the expiry purge to
 * cascade-delete them once compaction ends the file. What the
 * under-floor footer read still buys is the field-id audit flag and
 * `split_offsets` (and, on an object-prefix table, the prefix proof: see
 * below); it no longer unblocks anything, since the DDL guard stopped
 * refusing over `pending` files (#445). Whether that read is worth its
 * GET at millrace's file rate on tables WITHOUT the option is the
 * floor's own question, not this guard's.
 *
 * THE OBJECT-PREFIX CHECK (PR 2.1c). On a table with the object-prefix
 * layout ([ObjectPrefix], `hog_table_layout`) the commit checks a
 * deferred-stats file's path and canonical value but cannot check its
 * stats, which it does not have; the footer is where the proof is made.
 * After the aggregate and BEFORE the floor (so a file under it is
 * checked too), the prefix field's footer aggregate must prove that every
 * row holds the value the file was registered with
 * ([ObjectPrefix.checkFieldStats], the commit's rule for inline stats).
 * A file it cannot prove still flips to `provided` with its truthful
 * stats, and the flip sets `prefix_quarantined` ([prefixMismatch] lists
 * what counts as unproven). The cost on a table without the option is
 * one `LayoutRepo.live` query per claimed catalog per sweep and one more
 * projected column; with it, one key_index read per (table, spec) per
 * sweep and one primary-key probe of `hog_file_partition_value` per file.
 */
class Hydrator(
    private val jdbi: Jdbi,
    private val store: ObjectStore,
    /** Whole-object fallback cap; see class KDoc. */
    private val maxWholeObjectBytes: Long = DEFAULT_MAX_WHOLE_OBJECT_BYTES,
    /**
     * statement_timeout for ONE catalog's claim inside the sweep
     * ([claimPending]); a catalog whose claim exceeds it is skipped
     * for the sweep. A claim is `limit` rows off one index range, so
     * the default is generous for any catalog that is not wedged.
     * `HOGLAKE_HYDRATOR_CLAIM_TIMEOUT_MS` (Config.hydratorClaimTimeoutMs).
     */
    private val claimTimeoutMs: Long = DEFAULT_CLAIM_TIMEOUT_MS,
    /**
     * Most row groups whose offsets a hydrated file stores
     * ([SplitOffsets.MAX_ROW_GROUPS]); past it the file hydrates with no
     * split_offsets. A parameter only so a test can reach the over-cap
     * path without writing a 100,001-row-group parquet file.
     */
    private val maxSplitOffsetRowGroups: Int = SplitOffsets.MAX_ROW_GROUPS,
    /**
     * Files under this many bytes hydrate with no stats rows (class
     * KDoc). `HOGLAKE_HYDRATOR_MIN_FILE_BYTES` (Config.hydratorMinFileBytes,
     * default [DEFAULT_MIN_FILE_BYTES]); 0 writes rows for every file.
     * The constructor's default is 0 so the suite's kilobyte-sized
     * fixtures keep their rows; `App` passes the configured floor.
     */
    private val minFileBytes: Long = 0,
    /**
     * Most stats entries a sweep holds for [writeNarrow] at once
     * ([MAX_STAGED_NARROW_ENTRIES]). A parameter only so a test can
     * reach the budget without a footer of a quarter million columns.
     */
    private val maxStagedNarrowEntries: Int = MAX_STAGED_NARROW_ENTRIES,
) : HydratorMaintenanceBackend {
    init {
        require(minFileBytes >= 0) { "minFileBytes=$minFileBytes must not be negative" }
        require(maxStagedNarrowEntries > 0) { "maxStagedNarrowEntries=$maxStagedNarrowEntries must be positive" }
    }

    private val log = KotlinLogging.logger {}
    private val json = ObjectMapper()

    /** The run ledger; sweep rows are recorded after the sweep commits, per claimed catalog. */
    private val runStore = MaintenanceRunStore(jdbi)

    internal data class PendingFile(
        val catalogId: Long,
        val dataFileId: Long,
        val tableId: Long,
        val path: String,
        val recordCount: Long,
        val fileSizeBytes: Long,
        val footerSize: Long?,
        val beginSnapshot: Long,
        /** The spec its partition values were computed under; null when unpartitioned. */
        val specId: Long?,
    )

    /**
     * What the object-prefix check needs of one file of a table with the
     * layout: the prefix field and the raw value the file was registered
     * with at its spec's identity key_index, null when none resolves.
     */
    private data class PrefixClaim(val fieldId: Long, val rawValue: String?)

    /**
     * One claimed file's footer, read and resolved by [prepare] and not
     * yet written; [write] upserts its stats rows and flips it to
     * `provided`. [narrow] is field id -> the type a 4-byte bound of
     * [aggs] was encoded in, for each a promote could still widen
     * ([BOUND_WIDENING_TYPES]); a file with any is written last, by
     * [writeNarrow].
     */
    private data class Prepared(
        val file: PendingFile,
        val missingFieldIds: Boolean,
        val aggs: List<FooterStats.ColumnAgg>,
        val splitOffsets: List<Long>?,
        val mismatch: String?,
        val belowFloor: Boolean,
        val narrow: Map<Long, ColType>,
    )

    /**
     * The sweep's claim, PER CATALOG with a fair share of [limit] (#269).
     *
     * One instance-wide claim ordered by `(catalog_id, data_file_id)`
     * served the lowest catalog id first: a catalog with a backlog sat
     * at the head of the queue and every catalog behind it waited until
     * that backlog drained, however small their own. Now each catalog
     * is claimed on its own, with an even share of the limit; a second
     * pass hands what the first left unused to the catalogs that filled
     * their share, evenly again, continuing past the rows they already
     * hold (`data_file_id > :after`, since the claim orders by it —
     * SKIP LOCKED skips OTHER transactions' locks, not our own, so a
     * re-run of the same claim would return the same rows).
     *
     * ROTATION, BY CATALOGS SERVED. When there are more catalogs than
     * the limit, each sweep can serve only `limit` of them (one row
     * each), so the start of the order advances by the number served:
     * every catalog's turn comes once per `ceil(catalogs / limit)`
     * sweeps. Advancing by ONE would serve a window of catalogs for
     * `limit` consecutive sweeps and starve the rest for the remainder
     * — at 5,000 catalogs and a limit of 1,000 that is ten days on,
     * forty off. The counter is seeded at random per replica so
     * replicas booted together do not walk the same window in step
     * (SKIP LOCKED keeps their rows disjoint; it does not spread them).
     *
     * EACH CATALOG'S CLAIM IS ITS OWN UNIT OF WORK, under a savepoint
     * and [claimTimeoutMs]: a claim that times out — a dropped table's
     * 10^7 still-pending rows, which the index holds and the hog_table
     * join discards, walked every sweep until retirement deletes them
     * — costs that catalog its share, is counted
     * (`hoglake_hydrator_claim_timeouts_total{catalog}`) and logged, and
     * the sweep goes on to the next catalog. Without the savepoint the
     * timeout aborted the ONE sweep transaction, and with it every
     * other catalog's hydration, which is the instance-wide blocking
     * this change exists to end. A claim that fails for any other
     * reason still fails the sweep: that is a database that is not
     * answering, not a catalog that is slow.
     *
     * Cost per sweep is O(catalogs) statements, one per catalog with
     * work plus one empty descent of `hog_data_file_pending` per
     * catalog without (a fraction of a millisecond each; thousands of
     * catalogs are seconds inside a fifteen-minute sweep). The pending
     * index is never walked across catalogs. Must run inside the sweep
     * transaction (the locks ARE the claim).
     */
    internal fun claimPending(
        h: Handle,
        limit: Int,
    ): List<PendingFile> {
        if (limit <= 0) return emptyList()
        val names =
            h.createQuery("SELECT catalog_id, name FROM hog_catalog ORDER BY catalog_id")
                .map { rs, _ -> rs.getLong("catalog_id") to rs.getString("name") }
                .list().toMap(java.util.LinkedHashMap())
        val catalogs = names.keys.toList()
        if (catalogs.isEmpty()) return emptyList()
        val start = Math.floorMod(rotation.get(), catalogs.size)
        val order = catalogs.drop(start) + catalogs.take(start)
        val share = maxOf(1, limit / order.size)
        val claimed = mutableListOf<PendingFile>()
        val filled = mutableListOf<Pair<Long, Long>>() // catalog -> last id claimed, when its share filled
        var served = 0
        // The claim's statement_timeout for the length of the loop,
        // restored after it (set_config's `is_local` is SET LOCAL, and a
        // SET LOCAL survives RELEASE SAVEPOINT — hence outside the
        // savepoints, once, and put back by hand).
        val sessionTimeout =
            h.createQuery("SELECT current_setting('statement_timeout')").mapTo(String::class.java).one()
        setStatementTimeout(h, "${claimTimeoutMs}ms")
        try {
            for (catalogId in order) {
                val room = minOf(share, limit - claimed.size)
                if (room <= 0) break
                served++
                val rows =
                    claimBounded(h, catalogId, names.getValue(catalogId), after = Long.MIN_VALUE, limit = room)
                        ?: continue
                claimed += rows
                if (rows.size == room) filled += catalogId to rows.last().dataFileId
            }
            // The leftover, shared evenly among the catalogs that filled
            // their share, in the same order; what one cannot use passes
            // to the next.
            var left = filled.size
            for ((catalogId, after) in filled) {
                val remaining = limit - claimed.size
                val room = minOf(maxOf(1, remaining / left), remaining)
                left--
                if (room <= 0) break
                claimed +=
                    claimBounded(h, catalogId, names.getValue(catalogId), after = after, limit = room) ?: continue
            }
        } finally {
            setStatementTimeout(h, sessionTimeout)
        }
        // Advance past the catalogs this sweep served; by one when it
        // served them all, so the leftover's first taker rotates too.
        rotation.addAndGet(if (served >= catalogs.size) 1 else served)
        return claimed
    }

    /** Where the next sweep's catalog order starts; seeded at random so replicas differ. */
    private val rotation =
        java.util.concurrent.atomic.AtomicInteger(java.util.concurrent.ThreadLocalRandom.current().nextInt())

    private fun setStatementTimeout(
        h: Handle,
        value: String,
    ) {
        h.createQuery("SELECT set_config('statement_timeout', :t, true)").bind("t", value)
            .mapTo(String::class.java).one()
    }

    /**
     * [claimCatalog] under a savepoint: null when the claim timed out
     * (SQLSTATE 57014, `query_canceled`), which rolls back to the
     * savepoint and leaves the sweep transaction usable; any other
     * failure propagates.
     */
    private fun claimBounded(
        h: Handle,
        catalogId: Long,
        catalog: String,
        after: Long,
        limit: Int,
    ): List<PendingFile>? {
        h.savepoint(CLAIM_SAVEPOINT)
        return try {
            claimCatalog(h, catalogId, after, limit).also { h.release(CLAIM_SAVEPOINT) }
        } catch (e: Exception) {
            if (!isQueryCanceled(e)) throw e
            h.rollbackToSavepoint(CLAIM_SAVEPOINT)
            Metrics.hydratorClaimTimeout(catalog)
            log.warn {
                "hydrator claim for catalog '$catalog' exceeded ${claimTimeoutMs}ms and was skipped this " +
                    "sweep (a backlog of pending rows the claim walks and discards — a dropped table's, " +
                    "until retirement deletes them); other catalogs are unaffected"
            }
            null
        }
    }

    private fun isQueryCanceled(e: Throwable): Boolean =
        generateSequence(e) { it.cause.takeIf { c -> c !== it } }
            .any { it is java.sql.SQLException && it.sqlState == "57014" }

    /** One catalog's claim: its pending, live, undropped files after [after], locked. */
    internal fun claimCatalog(
        h: Handle,
        catalogId: Long,
        after: Long,
        limit: Int,
    ): List<PendingFile> =
        h.createQuery(CLAIM_PENDING_SQL)
            .bind("catalogId", catalogId)
            .bind("after", after)
            .bind("limit", limit)
            .map { rs, _ ->
                PendingFile(
                    catalogId = rs.getLong("catalog_id"),
                    dataFileId = rs.getLong("data_file_id"),
                    tableId = rs.getLong("table_id"),
                    path = rs.getString("path"),
                    recordCount = rs.getLong("record_count"),
                    fileSizeBytes = rs.getLong("file_size_bytes"),
                    footerSize = rs.getObject("footer_size", java.lang.Long::class.java)?.toLong(),
                    beginSnapshot = rs.getLong("begin_snapshot"),
                    specId = rs.getObject("spec_id", java.lang.Long::class.java)?.toLong(),
                )
            }
            .list()

    /**
     * One sweep: hydrate up to [limit] pending files. Returns files
     * processed (transient failures included — they were claimed and
     * attempted). Each file's writes ride a savepoint so one file's DB
     * failure never poisons the sweep transaction for the rest.
     * Per-file counters and log lines are collected during that
     * transaction and emitted only after it commits ([CommittedSignals]):
     * a commit that rolls back leaves the claimed files pending, and
     * counting them would count the retry as well (#488).
     *
     * The sweep spans every catalog, so its ledger rows fan out per catalog:
     * one hog_maintenance_run row per catalog the sweep claimed files for,
     * recorded AFTER the sweep transaction commits (a no-claim sweep
     * records nothing — a catalog's waiting work is the stats_state
     * backlog, not a run).
     *
     * [limit] defaults to [DEFAULT_SWEEP_LIMIT] — see that constant for
     * why it is not 100.
     */
    fun runOnce(limit: Int = DEFAULT_SWEEP_LIMIT): Int {
        val startedAt = Instant.now()
        // Per-catalog outcome tallies and per-file signals, accumulated
        // inside the sweep transaction and recorded only after it commits.
        // A rollback discards [signals]: those files stayed pending (#488).
        val tallies = mutableMapOf<Long, MutableList<Long>>()
        val signals = CommittedSignals(startedAt)
        val processed =
            try {
                jdbi.inTransaction<Int, Exception> { h ->
                    val pending = claimPending(h, limit)
                    for ((catalogId, files) in pending.groupBy { it.catalogId }) {
                        tallies[catalogId] = mutableListOf(files.size.toLong(), 0, 0, 0, 0, 0)
                    }
                    // One store view per catalog the sweep touches, built
                    // on first use: under `broker` that is one READ
                    // session per catalog, held for this sweep's reads of
                    // its files; under the unscoped providers it is the
                    // shared store and the map stays empty.
                    val stores = HashMap<Long, ObjectStore>()
                    val prefixFields = prefixFields(h, pending)
                    val keyIndexes = HashMap<Triple<Long, Long, Long>, Int?>()
                    // Files with bounds a promote could still widen: read,
                    // resolved, and written last, by [writeNarrow]. Held
                    // up to [maxStagedNarrowEntries] entries; past that a
                    // narrow file is left pending ([MAX_STAGED_NARROW_ENTRIES]),
                    // and so, unread, is every later file of its table
                    // over the floor ([deferred]).
                    val narrow = ArrayList<Prepared>()
                    var staged = 0L
                    val overBudget = HashMap<Long, Int>()
                    val deferred = HashSet<Pair<Long, Long>>()
                    for (file in pending) {
                        attempt(h, file, tallies.getValue(file.catalogId), signals) {
                            if ((file.catalogId to file.tableId) in deferred && file.fileSizeBytes >= minFileBytes) {
                                tallies.getValue(file.catalogId)[3]++
                                overBudget.merge(file.catalogId, 1, Int::plus)
                                return@attempt null
                            }
                            val prefix =
                                prefixFields[file.catalogId to file.tableId]?.let { fieldId ->
                                    PrefixClaim(fieldId, prefixValue(h, file, fieldId, keyIndexes))
                                }
                            val prepared =
                                prepare(h, file, prefix, storeFor(h, file.catalogId, stores), signals)
                                    ?: return@attempt Outcome.FAILED
                            val entries = prepared.aggs.size + (prepared.splitOffsets?.size ?: 0)
                            if (prepared.narrow.isEmpty()) {
                                write(h, prepared, signals)
                            } else if (staged > 0 && staged + entries > maxStagedNarrowEntries) {
                                tallies.getValue(file.catalogId)[3]++
                                overBudget.merge(file.catalogId, 1, Int::plus)
                                deferred += file.catalogId to file.tableId
                                null
                            } else {
                                staged += entries
                                narrow += prepared
                                null
                            }
                        }
                    }
                    for ((catalogId, count) in overBudget) {
                        signals.afterCommit {
                            Metrics.hydratorTransientError("staged_budget", count.toLong())
                            log.info {
                                "$count file(s) in catalog $catalogId left pending for the next sweep: " +
                                    "the sweep's staged narrow bounds reached $maxStagedNarrowEntries stats entries"
                            }
                        }
                    }
                    writeNarrow(h, narrow, tallies, signals)
                    pending.size
                }
            } catch (e: Throwable) {
                // The transaction rolled back. Record the sweep failure
                // for ALL claimed catalogs, never partial success tallies.
                // [signals] is discarded with it: the files stayed pending.
                for (catalogId in tallies.keys) {
                    runStore.recordSweepById(catalogId, MaintenanceTask.HYDRATOR, startedAt, Instant.now(), null, e)
                }
                throw e
            }
        val finishedAt = Instant.now()
        for ((catalogId, tally) in tallies) {
            runStore.recordSweepById(
                catalogId,
                MaintenanceTask.HYDRATOR,
                startedAt,
                finishedAt,
                HydratorSweepResult(
                    claimed = tally[0],
                    hydrated = tally[1],
                    failed = tally[2],
                    transient = tally[3],
                    statsSkippedBelowFloor = tally[4],
                    quarantined = tally[5],
                ),
            )
        }
        // After the ledger: the rows for work that DID commit are never
        // skipped because a deferred signal threw.
        signals.emit()
        return processed
    }

    /**
     * [step] for [file] under its own savepoint, its [Outcome] counted in
     * [tally] ([claimed, hydrated, failed, transient, stats skipped below
     * floor, quarantined]); a null outcome counts nothing here (the file
     * is [writeNarrow]'s, or [step] left it pending and counted it). A
     * transient object-store failure leaves the file pending; any other
     * failure rolls back its writes and marks it failed, so one bad file
     * never wedges the sweep.
     */
    private fun attempt(
        h: Handle,
        file: PendingFile,
        tally: MutableList<Long>,
        signals: CommittedSignals,
        step: () -> Outcome?,
    ) {
        h.savepoint(FILE_SAVEPOINT)
        try {
            val outcome = step() ?: return
            if (outcome == Outcome.FAILED) {
                tally[2]++
            } else {
                tally[1]++
                if (outcome.withoutStats) tally[4]++
                if (outcome.quarantined) tally[5]++
            }
        } catch (e: TransientFetchException) {
            h.rollbackToSavepoint(FILE_SAVEPOINT)
            // Transient: the file STAYS pending; the next sweep
            // retries it. The counter and the warning describe an
            // object-store event (a throttle or 5xx), not database
            // state: the attempt really happened, so they are
            // immediate and a rolled-back sweep still shows the
            // throttle storm (#488).
            Metrics.hydratorTransientError("object_store")
            log.warn(e) {
                "transient object-store failure hydrating file ${file.dataFileId} " +
                    "(${file.path}); leaving pending for the next sweep"
            }
            tally[3]++
        } catch (e: Exception) {
            h.rollbackToSavepoint(FILE_SAVEPOINT)
            signals.afterCommit {
                log.error(e) {
                    "hydration failed for file ${file.dataFileId} (${file.path}); marking failed " +
                        "(sweep started ${signals.sweepStartedAt})"
                }
            }
            markFailed(h, file, signals = signals)
            tally[2]++
        }
    }

    /**
     * (catalog, table) -> object-prefix field id, for the tables [pending]
     * belongs to: one [LayoutRepo.live] query per catalog, field ids only.
     * The column behind a field is resolved per file, against the columns
     * its stats bind to ([prefixMismatch]), and NOT here: this read runs
     * outside every file's savepoint, so a layout it could not vouch for
     * would fail the whole sweep. A table dropped after the claim keeps its
     * live layout row (`TableRepo.markDropped` does not end it) but not its
     * columns, and that can only quarantine that table's own file.
     */
    private fun prefixFields(
        h: Handle,
        pending: List<PendingFile>,
    ): Map<Pair<Long, Long>, Long> =
        pending.groupBy { it.catalogId }.flatMap { (catalogId, files) ->
            LayoutRepo.live(h, catalogId, files.map { it.tableId }).map { (tableId, fieldId) ->
                (catalogId to tableId) to fieldId
            }
        }.toMap()

    /**
     * The raw value [file] was registered with for the prefix field
     * [fieldId]: its own spec's identity key_index ([ObjectPrefix.keyIndex],
     * cached per sweep by (catalog, table, spec) in [keyIndexes]), then one
     * primary-key probe of `hog_file_partition_value`. Null when the file
     * has no spec, its spec has no single identity field on [fieldId], or
     * the value is absent or NULL — states the commit refuses, which the
     * check quarantines rather than throws on.
     */
    private fun prefixValue(
        h: Handle,
        file: PendingFile,
        fieldId: Long,
        keyIndexes: MutableMap<Triple<Long, Long, Long>, Int?>,
    ): String? {
        val specId = file.specId ?: return null
        val key = Triple(file.catalogId, file.tableId, specId)
        val keyIndex =
            if (key in keyIndexes) {
                keyIndexes[key]
            } else {
                ObjectPrefix.keyIndex(SpecRepo.fields(h, file.catalogId, file.tableId, specId), fieldId)
                    .also { keyIndexes[key] = it }
            } ?: return null
        return h.createQuery(
            """
            SELECT value FROM hog_file_partition_value
            WHERE catalog_id = :catalogId AND data_file_id = :dataFileId AND key_index = :keyIndex
            """,
        )
            .bind("catalogId", file.catalogId)
            .bind("dataFileId", file.dataFileId)
            .bind("keyIndex", keyIndex)
            .mapTo(String::class.java)
            .findOne()
            .orElse(null)
    }

    /**
     * Operator requeue (POST /v1/catalogs/{c}/maintenance/rehydrate):
     * flip the catalog's 'failed' files back to 'pending' — optionally
     * scoped to one table — so the sweep retries them. The recovery path
     * for structural failures whose cause was fixed (object re-uploaded,
     * registration corrected, cap raised). Recorded in the run ledger as
     * a manual hydrator run.
     */
    override fun rehydrateFailed(
        catalog: String,
        namespace: String?,
        table: String?,
    ): RehydrateResult =
        runStore.recorded(catalog, MaintenanceTask.HYDRATOR, MaintenanceTrigger.MANUAL) {
            rehydrateFailedAudited(catalog, namespace, table)
        }

    private fun rehydrateFailedAudited(
        catalog: String,
        namespace: String? = null,
        table: String? = null,
    ): RehydrateResult =
        Audit.audited(
            "rehydrate",
            catalog,
            table?.let { "$namespace.$it" },
            detail = { "requeued=${it.requeued}" },
        ) {
            if ((namespace == null) != (table == null)) {
                throw HoglakeException.Validation(
                    "namespace and table must be supplied together (or neither, for the whole catalog)",
                )
            }
            jdbi.inTransactionUnchecked { h ->
                val cat = CatalogRepo.require(h, catalog)
                val tableId =
                    if (namespace != null && table != null) {
                        val ns =
                            NamespaceRepo.findLiveByName(h, cat.catalogId, namespace)
                                ?: throw HoglakeException.NotFound(
                                    "namespace '$namespace' in catalog '$catalog'",
                                )
                        val t =
                            TableRepo.findLive(h, cat.catalogId, ns.namespaceId, table)
                                ?: throw HoglakeException.NotFound(
                                    "table '$namespace.$table' in catalog '$catalog'",
                                )
                        t.tableId
                    } else {
                        null
                    }
                val requeued =
                    h.createUpdate(
                        // The named-table form is already refused by
                        // `TableRepo.findLive` above, which excludes a
                        // dropped table and 404s. This clause is the
                        // WHOLE-CATALOG form's half of the same rule:
                        // requeueing a dropped table's failed rows to
                        // 'pending' would hand the sweep work it now
                        // declines to claim, so the rows would sit
                        // 'pending' forever and the hydrator backlog
                        // gauge would report a queue nothing is draining.
                        """
                        UPDATE hog_data_file f
                           SET stats_state = 'pending'
                        WHERE f.catalog_id = :catalogId AND f.stats_state = 'failed'
                          AND f.end_snapshot IS NULL
                          AND (:tableId::bigint IS NULL OR f.table_id = :tableId)
                          AND EXISTS (
                              SELECT 1 FROM hog_table t
                              WHERE t.catalog_id = f.catalog_id
                                AND t.table_id = f.table_id
                                AND t.dropped_snapshot IS NULL)
                        """,
                    )
                        .bind("catalogId", cat.catalogId)
                        .apply {
                            if (tableId == null) bindNull("tableId", Types.BIGINT) else bind("tableId", tableId)
                        }
                        .execute()
                RehydrateResult(requeued.toLong())
            }
        }

    /** How one claimed file resolved; see [prepare] and [write]. Every outcome but [FAILED] is `provided`. */
    private enum class Outcome(val withoutStats: Boolean = false, val quarantined: Boolean = false) {
        HYDRATED,
        HYDRATED_WITHOUT_STATS(withoutStats = true),
        QUARANTINED(quarantined = true),
        QUARANTINED_WITHOUT_STATS(withoutStats = true, quarantined = true),
        FAILED,
    }

    /**
     * Read [file]'s footer and resolve it, writing nothing but a `failed`
     * flip: null when it failed, else what [write] makes `provided` with
     * its stats rows, or with none when it is under [minFileBytes] (class
     * KDoc). Everything but the row inserts is the same for both
     * `provided` outcomes — the field-id verdict, the split offsets, and
     * the aggregate itself, whose structural refusals still fail a file
     * of any size. [prefix] is non-null on a table with the object-prefix
     * layout, and a file its footer does not prove is quarantined.
     */
    private fun prepare(
        h: Handle,
        file: PendingFile,
        prefix: PrefixClaim?,
        objects: ObjectStore,
        signals: CommittedSignals,
    ): Prepared? {
        val footer = readFooter(file, objects)
        // The field-id contract check rides the footer we already hold.
        val missingFieldIds = FooterStats.missingFieldIds(footer.fileMetaData.schema)
        val footerRows = footer.blocks.sumOf { it.rowCount }
        if (footerRows != file.recordCount) {
            signals.afterCommit {
                log.error {
                    "REGISTRATION MISMATCH for file ${file.dataFileId} (${file.path}): " +
                        "parquet footer has $footerRows rows but hog_data_file.record_count " +
                        "is ${file.recordCount}; marking failed, writing no stats " +
                        "(sweep started ${signals.sweepStartedAt})"
                }
            }
            markFailed(h, file, missingFieldIds, signals)
            return null
        }
        // Column binding: id-bearing files map by field id, a stable
        // identity — the LIVE column set is correct at any time. Id-less
        // files bind by NAME, so the names must resolve against the schema
        // the file was committed under (visible at its begin_snapshot),
        // never live-at-hydration: a drop+add-same-name between commit and
        // this sweep would otherwise land the old incarnation's stats
        // under the NEW field id, poisoning pruning on the new column.
        // Their TYPES are each field id's latest ([catalogColumns] joins
        // them by field id): a promote after the commit must not leave this
        // file's bounds in the old width. A promote after THIS read is
        // [writeNarrow]'s.
        val columns =
            if (FooterStats.usesFieldIds(footer.fileMetaData.schema)) {
                catalogColumns(h, file, at = null)
            } else {
                catalogColumns(h, file, at = file.beginSnapshot)
            }
        // FooterStats.aggregate applies StatsSanity before it returns,
        // so these are already checked: a bound the catalog type cannot
        // decode, or one that sorts above its partner, never reaches
        // here (same rule the commit path runs on client-supplied
        // column_stats).
        val aggs = FooterStats.aggregate(footer, columns, file.path)
        // THE OBJECT-PREFIX PROOF, ahead of the floor: a file under it
        // skips its stats rows, never the check of its tenant boundary.
        val mismatch = prefix?.let { prefixMismatch(it.fieldId, it.rawValue, columns, aggs) }
        // THE SIZE FLOOR (#432): below it the aggregate is computed and
        // discarded. Strictly below: a file of exactly [minFileBytes]
        // gets its rows.
        val belowFloor = file.fileSizeBytes < minFileBytes
        // Row-group start offsets ride the same footer and the same flip,
        // so a file is never `provided` in one statement and offset-less
        // in the next. The FOOTER is authoritative: it overwrites any
        // list the registration shipped, and null (no usable list) clears
        // one, because a list the footer contradicts is worse than none.
        val splitOffsets = FooterSplitOffsets.of(footer, file.fileSizeBytes, maxSplitOffsetRowGroups)
        if (splitOffsets == null) {
            val rowGroups = footer.blocks.size
            log.debug {
                if (rowGroups > maxSplitOffsetRowGroups) {
                    "file ${file.dataFileId} (${file.path}) has $rowGroups row groups, over the " +
                        "$maxSplitOffsetRowGroups cap; storing no split_offsets (readers cut it evenly)"
                } else {
                    "file ${file.dataFileId} (${file.path}): footer gives no usable row-group " +
                        "offsets ($rowGroups row groups); storing no split_offsets"
                }
            }
        }
        // Bounds a promote could still widen before the sweep commits:
        // this file is then [writeNarrow]'s.
        val narrow =
            if (belowFloor) {
                emptyMap()
            } else {
                val widenable = widenableTypes(columns)
                aggs.filter { it.lowerBound?.size == 4 || it.upperBound?.size == 4 }
                    .mapNotNull { agg -> widenable[agg.fieldId]?.let { agg.fieldId to it } }
                    .toMap()
            }
        return Prepared(file, missingFieldIds, aggs, splitOffsets, mismatch, belowFloor, narrow)
    }

    /**
     * [prepared]'s writes: its stats rows (none under the floor) and the
     * flip to `provided`, with its split offsets, field-id verdict and
     * quarantine flag.
     */
    private fun write(
        h: Handle,
        prepared: Prepared,
        signals: CommittedSignals,
    ): Outcome {
        val file = prepared.file
        val aggs = prepared.aggs
        val belowFloor = prepared.belowFloor
        val mismatch = prepared.mismatch
        val quarantined = mismatch != null
        val missingFieldIds = prepared.missingFieldIds
        if (!belowFloor) for (agg in aggs) upsertStats(h, file, agg)
        val flipped =
            h.createUpdate(
                """
                UPDATE hog_data_file
                   SET stats_state = 'provided', missing_field_ids = :missingFieldIds,
                       split_offsets = :splitOffsets, prefix_quarantined = :quarantined
                WHERE catalog_id = :catalogId AND data_file_id = :dataFileId
                  AND stats_state = 'pending'
                """,
            )
                .bind("missingFieldIds", missingFieldIds)
                .bindBigintArrayOrNull("splitOffsets", prepared.splitOffsets)
                .bind("quarantined", quarantined)
                .bind("catalogId", file.catalogId)
                .bind("dataFileId", file.dataFileId)
                .execute()
        if (flipped == 0) {
            signals.afterCommit {
                log.warn {
                    "file ${file.dataFileId} left 'pending' concurrently; stats upserted anyway"
                }
            }
        }
        val hydratedResult = if (quarantined) "quarantined" else "provided"
        signals.afterCommit { Metrics.statsHydrated(hydratedResult) }
        if (mismatch != null) {
            signals.afterCommit {
                log.warn {
                    "file ${file.dataFileId} (${file.path}) quarantined: its footer does not prove every row " +
                        "holds its object-prefix value ($mismatch)"
                }
            }
        }
        if (missingFieldIds) {
            signals.afterCommit {
                log.warn {
                    "file ${file.dataFileId} (${file.path}) has leaves without parquet field ids; " +
                        "flagged missing_field_ids (add_column/rename_column on its table are refused while it is live)"
                }
            }
        }
        signals.afterCommit {
            log.debug {
                if (belowFloor) {
                    "hydrated file ${file.dataFileId} (${file.path}) without stats rows: " +
                        "${file.fileSizeBytes} bytes is under the $minFileBytes-byte floor"
                } else {
                    "hydrated file ${file.dataFileId} (${file.path}): ${aggs.size} column stats"
                }
            }
        }
        return when {
            quarantined && belowFloor -> Outcome.QUARANTINED_WITHOUT_STATS
            quarantined -> Outcome.QUARANTINED
            belowFloor -> Outcome.HYDRATED_WITHOUT_STATS
            else -> Outcome.HYDRATED
        }
    }

    private fun upsertStats(
        h: Handle,
        file: PendingFile,
        agg: FooterStats.ColumnAgg,
    ) {
        h.createUpdate(
            """
            INSERT INTO hog_file_column_stats
                (catalog_id, data_file_id, field_id, value_count, null_count,
                 nan_count, size_bytes, lower_bound, upper_bound)
            VALUES (:catalogId, :dataFileId, :fieldId, :valueCount, :nullCount,
                    :nanCount, :sizeBytes, :lowerBound, :upperBound)
            ON CONFLICT (catalog_id, data_file_id, field_id) DO UPDATE SET
                value_count = EXCLUDED.value_count,
                null_count  = EXCLUDED.null_count,
                nan_count   = EXCLUDED.nan_count,
                size_bytes  = EXCLUDED.size_bytes,
                lower_bound = EXCLUDED.lower_bound,
                upper_bound = EXCLUDED.upper_bound
            """,
        )
            .bind("catalogId", file.catalogId)
            .bind("dataFileId", file.dataFileId)
            .bind("fieldId", agg.fieldId)
            .bind("valueCount", agg.valueCount)
            .bind("nullCount", agg.nullCount)
            .bindNullableLong("nanCount", agg.nanCount)
            .bindNullableLong("sizeBytes", agg.sizeBytes)
            .bindNullableBytes("lowerBound", agg.lowerBound)
            .bindNullableBytes("upperBound", agg.upperBound)
            .execute()
    }

    /**
     * Field id -> type for [columns]' leaves (at any depth) whose 4-byte
     * bounds a promote can widen ([BOUND_WIDENING_TYPES]).
     */
    private fun widenableTypes(columns: List<CatalogColumn>): Map<Long, ColType> {
        val out = HashMap<Long, ColType>()

        fun walk(cols: List<CatalogColumn>) {
            for (c in cols) {
                if (c.type in BOUND_WIDENING_TYPES) out[c.fieldId] = c.type
                walk(c.children)
            }
        }
        walk(columns)
        return out
    }

    /**
     * THE PROMOTE RACE (#729). A file's bounds are encoded in the type
     * [prepare] read, and a width-changing promote re-encodes only the
     * stats rows its own scan can see. One that commits after that read
     * and before this sweep does sees none of this sweep's rows, so
     * without this they would commit 4-byte bounds under a live 8-byte
     * type, the file `provided` and never revisited.
     *
     * So the files with such bounds ([narrow]) are written last, per
     * catalog, under the promote stats fence taken SHARED
     * ([Locks.tryAcquirePromoteStatsFenceShared]): read each narrow
     * field's latest type, widen each bound whose type has since been
     * promoted ([IcebergSingleValue.widen], the promote's own rule), then
     * [write] the file. The fence is held to the COMMIT, so a promote
     * either committed before the read here (which sees its type) or
     * waits for this sweep's COMMIT (and its scan sees these rows). The
     * sweep takes it only for these statements, never across a footer
     * read, so that wait is short.
     *
     * TRIED, NOT AWAITED. A promote holds the fence to its own COMMIT,
     * under its catalog's commit lock; a sweep waiting there would hold
     * every other catalog's claimed files and fences behind that one
     * catalog's DDL, and a promote in a catalog whose fence the sweep
     * already held would queue behind it in turn. A catalog whose fence
     * is taken leaves its narrow files pending for the next sweep instead
     * (counted `transient`); its other files, and every other catalog's,
     * are written as usual.
     *
     * The LATEST type, not the live one: a promote then a drop leaves no
     * live row, but a snapshot pinned between them still reads the field
     * as the promoted type, and the file is in that snapshot.
     *
     * Cost when nothing was promoted: per catalog with narrow bounds, one
     * try-lock and one read of `hog_column` for those fields' latest
     * rows, then the writes [write] would have made anyway.
     */
    private fun writeNarrow(
        h: Handle,
        narrow: List<Prepared>,
        tallies: Map<Long, MutableList<Long>>,
        signals: CommittedSignals,
    ) {
        for ((catalogId, files) in narrow.groupBy { it.file.catalogId }) {
            val tally = tallies.getValue(catalogId)
            if (!Locks.tryAcquirePromoteStatsFenceShared(h, catalogId)) {
                tally[3] += files.size.toLong()
                signals.afterCommit {
                    Metrics.hydratorTransientError("promote_fence", files.size.toLong())
                    log.info {
                        "${files.size} file(s) in catalog $catalogId left pending for the next sweep: " +
                            "a promote holds the catalog's promote stats fence"
                    }
                }
                continue
            }
            val latest = latestTypes(h, catalogId, files)
            var widened = 0
            for (prepared in files) {
                var widenedHere = 0
                val aggs =
                    prepared.aggs.map { agg ->
                        val from = prepared.narrow[agg.fieldId] ?: return@map agg
                        val now = latest[prepared.file.tableId to agg.fieldId] ?: return@map agg
                        val reencode = boundReencodeFor(from, now)
                        if (reencode == BoundReencode.NONE) return@map agg
                        widenedHere++
                        agg.copy(
                            lowerBound = agg.lowerBound?.let { IcebergSingleValue.widen(reencode, it) },
                            upperBound = agg.upperBound?.let { IcebergSingleValue.widen(reencode, it) },
                        )
                    }
                attempt(h, prepared.file, tally, signals) {
                    write(h, prepared.copy(aggs = aggs), signals).also { widened += widenedHere }
                }
            }
            if (widened > 0) {
                signals.afterCommit {
                    log.info { "widened $widened bound row(s) in catalog $catalogId after a concurrent promote" }
                }
            }
        }
    }

    /**
     * (table, field id) -> the type of that field's LATEST `hog_column`
     * row, live or dropped, for the narrow fields of [files]: the
     * primary key's last row per field id.
     */
    private fun latestTypes(
        h: Handle,
        catalogId: Long,
        files: List<Prepared>,
    ): Map<Pair<Long, Long>, ColType> {
        val wanted = files.flatMap { p -> p.narrow.keys.map { p.file.tableId to it } }.distinct()
        // The exact pairs, each probing its own newest row: separate table
        // and field lists would match every combination of the two, and
        // read each match's history, while the fence is held.
        return h.createQuery(
            """
            SELECT w.table_id, w.field_id, l.col_type
            FROM unnest(:tableIds::bigint[], :fieldIds::bigint[]) AS w(table_id, field_id)
            CROSS JOIN LATERAL (
                SELECT col_type FROM hog_column
                WHERE catalog_id = :catalogId AND table_id = w.table_id AND field_id = w.field_id
                ORDER BY begin_snapshot DESC
                LIMIT 1
            ) l
            """,
        )
            .bind("catalogId", catalogId)
            .bindArray("tableIds", Long::class.javaObjectType, wanted.map { it.first })
            .bindArray("fieldIds", Long::class.javaObjectType, wanted.map { it.second })
            .map { rs, _ ->
                (rs.getLong("table_id") to rs.getLong("field_id")) to ColType.fromWire(rs.getString("col_type"))
            }
            .list()
            .toMap()
    }

    /**
     * Flip to 'failed'; when the footer WAS parsed (record-count
     * mismatch), [missingFieldIds] still records the contract check.
     * Rides the sweep transaction's handle (after a rollback to the
     * per-file savepoint the transaction is healthy again). The
     * `failed` counter waits for the sweep to commit ([signals]); the
     * "could not mark failed" error does not (see the catch below).
     */
    private fun markFailed(
        h: Handle,
        file: PendingFile,
        missingFieldIds: Boolean? = null,
        signals: CommittedSignals,
    ) {
        signals.afterCommit { Metrics.statsHydrated("failed") }
        try {
            h.createUpdate(
                """
                UPDATE hog_data_file
                   SET stats_state = 'failed',
                       missing_field_ids = COALESCE(:missingFieldIds, missing_field_ids)
                WHERE catalog_id = :catalogId AND data_file_id = :dataFileId
                  AND stats_state = 'pending'
                """,
            )
                .apply {
                    if (missingFieldIds == null) {
                        bindNull("missingFieldIds", Types.BOOLEAN)
                    } else {
                        bind("missingFieldIds", missingFieldIds)
                    }
                }
                .bind("catalogId", file.catalogId)
                .bind("dataFileId", file.dataFileId)
                .execute()
        } catch (e: Exception) {
            // Immediate, not deferred: this UPDATE fails inside a transaction
            // Postgres has already aborted, so the sweep's COMMIT becomes a
            // ROLLBACK and a deferred line would be discarded with it, leaving
            // the operator the sweep-level failure without its cause (#488).
            log.error(e) { "could not mark file ${file.dataFileId} failed" }
        }
    }

    /**
     * Per-file metrics and log lines a sweep has earned. [emit] runs only
     * after the sweep transaction commits. Discarding the list is how a
     * rolled-back sweep stays silent: the files are still pending, and
     * the retry is the attempt that should count and log them (#488).
     *
     * Lambdas, not a typed event list: each call site keeps the log line
     * it already had, and nothing here interprets the text. One sweep
     * holds at most a handful of lines per claimed file, and a sweep
     * claims at most [runOnce]'s limit.
     *
     * Only signals that describe COMMITTED state belong here: the
     * `provided`/`quarantined`/`failed` outcomes and the per-file outcome
     * lines. Object-store events (the transient-error counter and warning)
     * and the "could not mark failed" error are emitted immediately, since
     * they happened whether or not the sweep commits.
     *
     * Trade-offs: a structural `hydration failed` stack trace is lost when
     * its sweep rolls back; that is acceptable because a deterministic
     * failure is logged again on the retry. Deferred lines appear at the end
     * of the sweep, up to a sweep-limit of files later, so their timestamps
     * do not say when a file was processed; the structural-failure and
     * registration-mismatch lines therefore carry [sweepStartedAt].
     * [emit] isolates each action, so one that throws cannot skip the rest.
     */
    private inner class CommittedSignals(val sweepStartedAt: Instant) {
        private val actions = ArrayList<() -> Unit>()

        fun afterCommit(action: () -> Unit) {
            actions.add(action)
        }

        fun emit() {
            for (action in actions) {
                try {
                    action()
                } catch (e: Exception) {
                    log.warn(e) { "a post-commit hydrator signal failed" }
                }
            }
        }
    }

    /**
     * The table's catalog columns for stats binding: [at] null = the LIVE
     * set (end_snapshot IS NULL — field-id binding); [at] non-null = the
     * set visible at that snapshot (the versioned-row rule — name-fallback
     * binding at the file's begin_snapshot), each with the type and scale
     * of its field id's LATEST row (a promote is the only change that
     * keeps a field id and changes its type). Latest, not live: a field
     * promoted and then dropped has no live row, but a snapshot between
     * the two reads it as the promoted type, and this file is in that
     * snapshot. One query either way: the latest row is a lateral probe
     * of the primary key per field id. The Hoglite hydrator binds the
     * same types through
     * [com.posthog.hoglake.hoglite.HogliteCatalogStore.columnsAt].
     */
    private fun catalogColumns(
        h: Handle,
        file: PendingFile,
        at: Long?,
    ): List<CatalogColumn> {
        data class Row(val parentFieldId: Long?, val ordinal: Int, val col: CatalogColumn)

        val rows =
            h.createQuery(
                if (at == null) {
                    """
                    SELECT field_id, parent_field_id, ordinal, name, col_type,
                           type_params::text AS type_params
                    FROM hog_column
                    WHERE catalog_id = :catalogId AND table_id = :tableId
                      AND end_snapshot IS NULL
                    """
                } else {
                    """
                    SELECT c.field_id, c.parent_field_id, c.ordinal, c.name,
                           l.col_type, l.type_params::text AS type_params
                    FROM hog_column c
                    CROSS JOIN LATERAL (
                        SELECT col_type, type_params FROM hog_column
                        WHERE catalog_id = c.catalog_id AND table_id = c.table_id
                          AND field_id = c.field_id
                        ORDER BY begin_snapshot DESC
                        LIMIT 1
                    ) l
                    WHERE c.catalog_id = :catalogId AND c.table_id = :tableId
                      AND c.begin_snapshot <= :at
                      AND (c.end_snapshot IS NULL OR :at < c.end_snapshot)
                    """
                },
            )
                .bind("catalogId", file.catalogId)
                .bind("tableId", file.tableId)
                .apply { if (at != null) bind("at", at) }
                .map { rs, _ ->
                    Row(
                        parentFieldId = rs.getObject("parent_field_id", java.lang.Long::class.java)?.toLong(),
                        ordinal = rs.getInt("ordinal"),
                        col =
                            CatalogColumn(
                                fieldId = rs.getLong("field_id"),
                                name = rs.getString("name"),
                                type = ColType.fromWire(rs.getString("col_type")),
                                decimalScale =
                                    rs.getString("type_params")?.let { params ->
                                        json.readTree(params).get("scale")?.takeIf { it.isInt }?.asInt()
                                    },
                            ),
                    )
                }
                .list()

        // Assemble the tree: ordinals order SIBLINGS, so the sort has to
        // happen per parent group, not over the whole result set.
        val byParent = rows.groupBy { it.parentFieldId }

        fun build(parent: Long?): List<CatalogColumn> =
            (byParent[parent] ?: emptyList())
                .sortedBy { it.ordinal }
                .map { row ->
                    if (row.col.type.isNested) {
                        row.col.copy(children = build(row.col.fieldId))
                    } else {
                        row.col
                    }
                }
        return build(null)
    }

    // ---- footer fetch ------------------------------------------------------

    /**
     * The store to read [catalogId]'s files with: a view bounded to the
     * catalog's `data_path` (and, under `broker`, on its own read grant),
     * resolved once per catalog per sweep. Every provider goes through
     * the view: a file row whose path lies outside the prefix is refused
     * before the fetch, and marked `failed` ([FooterFetch]'s classification).
     * The lookup runs inside the sweep transaction, under the file's
     * savepoint, so the one way it can fail — a row that vanished after
     * the claim, which the claim's locks rule out — marks that file and
     * nothing else.
     */
    private fun storeFor(
        h: Handle,
        catalogId: Long,
        stores: MutableMap<Long, ObjectStore>,
    ): ObjectStore {
        return stores.getOrPut(catalogId) {
            val cat =
                h.createQuery("SELECT name, data_path FROM hog_catalog WHERE catalog_id = :id")
                    .bind("id", catalogId)
                    .map { rs, _ -> rs.getString("name") to rs.getString("data_path") }
                    .one()
            store.forCatalog(cat.first, cat.second, StorageAccess.READ)
        }
    }

    private val footers = FooterFetch(maxWholeObjectBytes)

    private fun readFooter(
        file: PendingFile,
        objects: ObjectStore,
    ): ParquetMetadata = footers.read(FooterFetch.Target(file.path, file.fileSizeBytes, file.footerSize), objects)

    companion object {
        /**
         * Why [aggs], a file's footer aggregates, do not prove that every row
         * holds the raw value [rawValue] registered for the prefix field
         * [fieldId] names, or null when they do: the commit's
         * rule for inline stats ([ObjectPrefix.checkFieldStats]: both bounds
         * present and equal to the value's encoding, null_count 0), applied to
         * the footer. FAIL-CLOSED — everything it cannot establish is a
         * mismatch, never an error that fails the file or the sweep:
         *
         *  - no value (no spec, no single identity key, a missing or NULL
         *    row), or one not canonical for the column's type;
         *  - the field not among [columns]: a table dropped after the claim
         *    has no live columns, though its layout row is still live;
         *  - no aggregate for the field: the file lacks the column, a chunk
         *    omitted a nullable column's null_count, or [FooterStats] refused
         *    the whole file over a duplicate field id or sibling name;
         *  - bounds the aggregate could not state (one chunk with unusable
         *    statistics makes the file's unknown), nulls present (an all-null
         *    chunk adds to null_count), or lower != upper: one row group of
         *    another value's rows is enough.
         */
        internal fun prefixMismatch(
            fieldId: Long,
            rawValue: String?,
            columns: List<CatalogColumn>,
            aggs: List<FooterStats.ColumnAgg>,
        ): String? {
            val column =
                columns.firstOrNull { it.fieldId == fieldId }
                    ?: return "field $fieldId is not a live column of the table"
            val value =
                ObjectPrefix.parseValue(rawValue, column.type)
                    ?: return "registered value ${rawValue?.let { "'${it.take(64)}'" } ?: "none"} " +
                        "is not a canonical ${column.type.wire}"
            val stats =
                aggs.firstOrNull { it.fieldId == fieldId }?.let {
                    ColumnStats(
                        it.fieldId,
                        it.valueCount,
                        it.nullCount,
                        it.nanCount,
                        it.sizeBytes,
                        it.lowerBound,
                        it.upperBound,
                    )
                }
            val verdict =
                ObjectPrefix.checkFieldStats(
                    ObjectPrefixLayout(column.fieldId, column.name, column.type),
                    value,
                    stats,
                )
            return if (verdict == ObjectPrefix.Verdict.OK) null else "$verdict for '${column.name}' = $value"
        }

        /**
         * The sweep's claim, `internal` so the plan test EXPLAINs the
         * SQL PRODUCTION runs rather than a lookalike (AGENTS.md: V14's
         * first index was proven against a predicate no code path
         * issues).
         *
         * A DROPPED TABLE'S PENDING FILES ARE NOT WORK. Since #193 a
         * drop touches no file row, so a dropped table's `pending` rows
         * stay pending and this sweep would otherwise keep claiming
         * them — fetching footers from S3 to write stats onto rows the
         * retirement loop is about to delete, and holding row locks on
         * a dropped table while it does. The claim is ordered by
         * data_file_id within the catalog, so a big dropped table's
         * pending backlog would sit at the HEAD of the catalog's queue
         * and starve every live table behind it, forever, on a catalog
         * whose floor has not reached the drop yet. The join discards
         * them, but the index range still WALKS them — index-only
         * since V26 put `table_id` in the index's payload, one memoized
         * hog_table probe per table, and still O(backlog) per sweep
         * until retirement deletes the rows. [claimPending]'s
         * per-catalog timeout is what bounds that walk's cost to the
         * one catalog.
         *
         * It is also what lets the retirement batch's victim select
         * drop its `FOR UPDATE`: the hydrator was the only row-level
         * writer that could otherwise touch a dropped table's file
         * rows.
         *
         * `FOR UPDATE OF f`, not a bare `FOR UPDATE`: the join must not
         * take row locks on `hog_table`, which every DDL path writes.
         * The scan stays driven by `hog_data_file_pending` (the partial
         * index on `stats_state = 'pending' AND end_snapshot IS NULL`,
         * `(catalog_id, data_file_id)`), probed by `catalog_id` and
         * continued past `:after`, with a primary-key probe into
         * `hog_table` per claimed row — asserted in
         * `HydratorClaimPlanIntegrationTest`, because a join added to a
         * hot loop with no plan test is how an index stops being used
         * without anything saying so.
         *
         * `f.end_snapshot IS NULL` (#269): an ENDED pending row — the
         * file was compacted away, or its snapshot expired, before the
         * hydrator reached it — is not work either. Its stats would be
         * written onto a row no scan can return, after a footer read
         * from the object store for nothing. The term is IN THE INDEX'S
         * PREDICATE (V26), not merely in this WHERE: a row the claim
         * skips must not stay in the index the claim walks, or every
         * sweep would walk the catalog's whole ended-pending residue —
         * unbounded on a retention-NULL catalog, where nothing deletes
         * ended rows — before reaching its first live row. With it in
         * the predicate, the UPDATE that ends a row drops it from the
         * index at that moment. The same rule keeps `rehydrateFailed`
         * from requeueing an ended failed row: the sweep would never
         * take it, and the backlog gauge would count it forever.
         *
         * `f.spec_id` is projected for the object-prefix check and joins
         * nothing: the row is heap-fetched for the lock and the path
         * anyway, so the plan above is unchanged.
         */
        internal const val CLAIM_PENDING_SQL: String =
            """
            SELECT f.catalog_id, f.data_file_id, f.table_id, f.path, f.record_count,
                   f.file_size_bytes, f.footer_size, f.begin_snapshot, f.spec_id
            FROM hog_data_file f
            JOIN hog_table t
              ON t.catalog_id = f.catalog_id AND t.table_id = f.table_id
            WHERE f.catalog_id = :catalogId
              AND f.stats_state = 'pending'
              AND f.data_file_id > :after
              AND f.end_snapshot IS NULL
              AND t.dropped_snapshot IS NULL
            ORDER BY f.data_file_id
            LIMIT :limit
            FOR UPDATE OF f SKIP LOCKED
            """

        /**
         * Files claimed per sweep.
         *
         * 100 was a placeholder that outlived its assumption. Hydration
         * is a backfill for files registered WITHOUT stats, and the
         * steady-state queue is empty because every writer in the fleet
         * ships its own footer — so the batch size never mattered and a
         * small one looked prudent.
         *
         * A writer that defers stats breaks that assumption, and then
         * the arithmetic is unforgiving: the loop takes its batch and
         * sleeps the whole interval whether one file waited or ten
         * thousand did. At 100 per sweep on a 15-minute loop that is
         * ~400 files/hour per deployment, against a deferred-stats
         * writer producing them far faster. Measured on gigahog-dev: a
         * 13,224-file backlog draining at ~800/hour while still growing.
         *
         * A pending file is unprunable on EVERY column until it is
         * hydrated, so the backlog is not just a queue — it is files no
         * reader can skip.
         *
         * 10,000 was sized off the per-file cost rather than a guess:
         * ~150ms each (a ranged footer read plus a catalog write, from
         * the same dev measurement), so a full batch is minutes of work
         * and only ever runs when that much has genuinely accumulated.
         * In practice that sized the wrong thing. The sweep is ONE
         * transaction, claimed FOR UPDATE SKIP LOCKED, so 10,000 files
         * is minutes of row locks and one commit's worth of WAL held
         * open on the catalog database — and any failure rolls the
         * whole sweep back, not one file.
         *
         * 1,000 keeps the drain rate that matters: at ~150ms each a
         * full batch is ~2.5 minutes against a 15-minute interval, so
         * a backlog still drains at ~4,000/hour — five times the rate
         * that let the 13,224-file backlog grow under 100 — while the
         * worst-case transaction is a tenth the length and a failure
         * loses a tenth the work.
         */
        const val DEFAULT_SWEEP_LIMIT = 1_000

        /**
         * [Hydrator.maxStagedNarrowEntries]'s default: the most entries
         * of narrow files a sweep holds until [writeNarrow], each stats
         * entry ([FooterStats.ColumnAgg]) and each split offset counting
         * one. A file without narrow bounds is written and dropped at
         * once, but a narrow file's whole aggregate and offset list wait
         * for the last footer read, and [DEFAULT_SWEEP_LIMIT] files of up
         * to 10,000 leaves each is ten million entries (#729 review P2).
         * An offset is far smaller than a stats entry; counting it as one
         * overstates the held bytes, never understates them.
         *
         * At a few hundred bytes an entry, 250,000 is tens of MiB, and a
         * full sweep of tables 250 columns wide never reaches it. Past it
         * a narrow file is left pending (counted `transient`) for the next
         * sweep, its footer read wasted, rather than its bounds written
         * early: [writeNarrow]'s fence is held to the COMMIT, so writing
         * one mid-sweep would hold a promote behind every footer read
         * after it. The later files of that file's table over the floor
         * are left pending UNREAD: they bind against the same columns, so
         * they would be narrow too, and reading them only to discard them
         * would cost a footer per file the backlog drains (a file of that
         * table that would not have been narrow waits a sweep). The first
         * narrow file is always staged, however wide, so every sweep makes
         * progress; a catalog's claim starts at its lowest pending id, so
         * the next sweep claims the files it left first.
         */
        const val MAX_STAGED_NARROW_ENTRIES = 250_000

        /**
         * Config's default size floor, 1 MiB (#432): files under it hydrate
         * without stats rows. The production files it covers are
         * millrace-prod-us's ~13 KB files and millpond's ~0.1 MB stray-day
         * files; the floor is about the rows, so see Config's KDoc for the
         * arithmetic.
         */
        const val DEFAULT_MIN_FILE_BYTES: Long = 1L shl 20

        /** Default whole-object fallback cap: 256 MiB. */
        const val DEFAULT_MAX_WHOLE_OBJECT_BYTES: Long = 256L * 1024 * 1024

        /** Per-file savepoint name inside the sweep transaction. */
        private const val FILE_SAVEPOINT = "hoglake_hydrate_file"

        private const val CLAIM_SAVEPOINT = "hoglake_hydrate_claim"

        /**
         * [Hydrator.claimTimeoutMs]'s default. A claim is one range of
         * `hog_data_file_pending` bounded by its LIMIT; ten seconds is
         * four orders of magnitude over a healthy one and well under the
         * session's 60 s, so the sweep spends at most this per wedged
         * catalog and never its whole statement budget on one.
         */
        const val DEFAULT_CLAIM_TIMEOUT_MS: Long = 10_000
    }
}

private fun Update.bindNullableLong(
    name: String,
    value: Long?,
): Update = if (value == null) bindNull(name, Types.BIGINT) else bind(name, value)

private fun Update.bindNullableBytes(
    name: String,
    value: ByteArray?,
): Update = if (value == null) bindNull(name, Types.BINARY) else bind(name, value)
