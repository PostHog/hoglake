package com.posthog.hoglake.observability

import com.posthog.hoglake.api.RequestDispatcher
import com.posthog.hoglake.compaction.MemoryRefusalMemory
import com.posthog.hoglake.model.HoglakeException
import com.zaxxer.hikari.HikariDataSource
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Source-incremented counters (README.md §8): counted where the event
 * happens (commit tail, expiry sweep, cleanup drain, hydrator), never
 * sampled. The facade is a process-global hook so services need no
 * registry plumbing; with no registry bound every call is a no-op, so
 * tests that never touch observability keep running unchanged.
 */
object Metrics {
    @Volatile
    private var registry: MeterRegistry? = null

    /**
     * The meters on per-request / per-commit paths — the two histograms
     * and the commit-lock families — resolved ONCE per bound registry
     * (once per label set for the labelled ones).
     *
     * `Timer.builder(...).register(r)` is idempotent but not free: it
     * allocates a builder and walks the registry's meter map on every
     * call, and these are hit on every request and every commit.
     * Held beside the registry rather than in a lazy of their own so
     * that [bind] and [clear] cannot leave a timer pointing at a
     * registry nobody scrapes — which is the shape a test that rebinds
     * would produce.
     */
    private class BoundTimers(private val registry: MeterRegistry) {
        // LAZY, not eager. Registering at bind() would mint both series
        // on a registry nothing has recorded into yet, and this facade's
        // contract is that a metric appears when its event happens —
        // `MetricsFacadeTest.zero-count expiry and removal increments
        // create no series` pins exactly that for the counters, and a
        // timer family materializing out of `bind` alone would be the
        // same lie with more buckets.
        val commitLockWait: Timer by lazy {
            Timer.builder("hoglake_commit_lock_wait")
                .description("Advisory catalog-commit-lock acquisition wait")
                .publishPercentileHistogram()
                .register(registry)
        }
        val requestQueueWait: Timer by lazy {
            Timer.builder("hoglake_request_queue_wait")
                .description("Wait for a blocking-dispatcher thread, before the handler started")
                .publishPercentileHistogram()
                .register(registry)
        }

        val compactionMemoryRefusalCacheHits by lazy {
            registry.counter("hoglake_compaction_memory_refusal_cache_hits_total")
        }

        // The commit-lock families are per catalog (and the hold per path),
        // so they are cached by label rather than lazy: the same
        // register-once argument, keyed. Each is minted on its first event,
        // so a catalog nobody commits to has no series.
        private val lockHold = ConcurrentHashMap<Pair<String, String>, Timer>()
        private val lockWaiting = ConcurrentHashMap<String, AtomicInteger>()
        private val lockHeld = ConcurrentHashMap<String, AtomicInteger>()
        private val mountScan = ConcurrentHashMap<String, Timer>()
        private val mountScanInFlight = ConcurrentHashMap<String, AtomicInteger>()

        fun mountScan(catalog: String): Timer =
            mountScan.computeIfAbsent(catalog) { name ->
                Timer.builder("hoglake_mount_scans")
                    .description("Scoped scan latency, grant of the shared cap to the served plan")
                    .tag("catalog", name)
                    .publishPercentileHistogram()
                    // A whale org's cold scan is minutes, which the default 30 s ceiling would fold into +Inf.
                    .maximumExpectedValue(Duration.ofMinutes(10))
                    .register(registry)
            }

        private val mountProxy = ConcurrentHashMap<String, Timer>()

        fun mountProxy(catalog: String): Timer =
            mountProxy.computeIfAbsent(catalog) { name ->
                Timer.builder("hoglake_mount_proxy_requests")
                    .description("Proxied request latency on a mount Client, send to the Host's last byte")
                    .tag("catalog", name)
                    .publishPercentileHistogram()
                    // The Host's scan deadline is a minute; the default 30 s ceiling would fold it into +Inf.
                    .maximumExpectedValue(Duration.ofMinutes(10))
                    .register(registry)
            }

        fun mountScanInFlight(catalog: String): AtomicInteger =
            mountScanInFlight.computeIfAbsent(catalog) { name ->
                AtomicInteger().also { n ->
                    Gauge.builder("hoglake_mount_scans_in_flight", n) { it.get().toDouble() }
                        .description("Scoped scans in flight on this process right now")
                        .tag("catalog", name)
                        .strongReference(true)
                        .register(registry)
                }
            }

        fun commitLockHold(
            catalog: String,
            path: String,
        ): Timer =
            lockHold.computeIfAbsent(catalog to path) {
                Timer.builder("hoglake_commit_lock_hold")
                    .description(
                        "Per-catalog commit lock hold, from grant to the end of the transaction that took it",
                    )
                    .tags("catalog", catalog, "path", path)
                    .publishPercentileHistogram()
                    // Holds of tens of seconds are the incident this family
                    // exists for (millpond, 8-29 s), and the default timer
                    // ceiling of 30 s would fold them into +Inf.
                    .maximumExpectedValue(Duration.ofMinutes(5))
                    .register(registry)
            }

        fun commitLockWaiting(catalog: String): AtomicInteger =
            lockWaiting.computeIfAbsent(catalog) { name ->
                AtomicInteger().also { n ->
                    Gauge.builder("hoglake_commit_lock_waiting", n) { it.get().toDouble() }
                        .description("Sessions of this process waiting for the catalog's commit lock")
                        .tag("catalog", name)
                        .strongReference(true)
                        .register(registry)
                }
            }

        fun commitLockHeld(catalog: String): AtomicInteger =
            lockHeld.computeIfAbsent(catalog) { name ->
                AtomicInteger().also { n ->
                    // 0/1, not the count: the lock is exclusive, so a count
                    // above 1 is only the re-entrant case, which the
                    // observer already folds into one hold.
                    Gauge.builder("hoglake_commit_lock_held", n) { if (it.get() > 0) 1.0 else 0.0 }
                        .description("1 while a transaction of this process holds the catalog's commit lock")
                        .tag("catalog", name)
                        .strongReference(true)
                        .register(registry)
                }
            }
    }

    @Volatile
    private var timers: BoundTimers? = null

    // The gauge retains this singleton, never the weakly tracked cache owners.
    private object RefusalCacheEntriesSampler {
        fun sample(): Double = MemoryRefusalMemory.liveEntryCount().toDouble()
    }

    /**
     * The bound registry, for the observability surfaces in this
     * package that are GAUGES rather than counters and are therefore
     * not served by [increment] ([CatalogMetrics]'s MultiGauges).
     * Internal — nothing outside observability/ reaches the registry
     * directly.
     */
    internal val boundRegistry: MeterRegistry?
        get() = registry

    /** Bind the process registry (App.build). Last bind wins. */
    fun bind(r: MeterRegistry) {
        registry = r
        timers = BoundTimers(r)
        Gauge.builder("hoglake_compaction_memory_refusal_cache_entries", RefusalCacheEntriesSampler) { it.sample() }
            .description("Entries in live process-local compaction memory refusal caches")
            .strongReference(true)
            .register(r)
    }

    /** Unbind (tests). */
    fun clear() {
        registry = null
        timers = null
    }

    /** hoglake_commits_total{catalog, result=committed|conflict|validation|error} */
    fun tableCreationRecorded(
        catalog: String,
        action: String,
        outcome: String,
    ) {
        increment("hoglake_table_creation_total", 1.0, "catalog", catalog, "action", action, "outcome", outcome)
    }

    fun commitRecorded(
        catalog: String,
        result: String,
    ) = increment("hoglake_commits_total", 1.0, "catalog", catalog, "result", result)

    /** hoglake_snapshots_expired_total{catalog} */
    fun snapshotsExpired(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_snapshots_expired_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_expiry_purge_rows_total{catalog} — file rows expiry's
     * phase-B purge DELETED (data files plus delete vectors).
     *
     * The rate to compare against the arrival rate: ended rows appear at
     * compaction's retirement rate (12,288 per sweep on prod-us at
     * 1.3.7's six groups of 2,048), and a purge whose rate is below that
     * is a purge falling behind however healthy each sweep looks. The
     * same number is the cleanup queue's inflow, so it also prices the
     * drain.
     */
    fun expiryPurgeRows(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_expiry_purge_rows_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_expiry_purge_failures_total{catalog} — pages of that
     * purge which threw.
     *
     * The purge is fenced so it can never fail the floor advance it
     * follows, so without this a page that hits its statement bound is
     * indistinguishable on every surface from "nothing was eligible":
     * `data_files_purged` reads 0 either way, and the floor keeps
     * advancing, so every other signal says the sweep is working. A
     * standing nonzero means the page is too big for the rows it is
     * meeting — a wide table's stats cascade — and the remedy is
     * HOGLAKE_EXPIRY_PURGE_PAGE. Nothing is corrupt: the next sweep
     * retries from the oldest eligible row.
     */
    fun expiryPurgeFailures(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_expiry_purge_failures_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_expiry_purge_truncated_total{catalog} — sweeps whose file
     * purge stopped with work left: the run budget expired, a page
     * failed its way down to one row, or the floor could not be read.
     *
     * THE SERIES TO ALERT ON, and the reason it exists at all. A purge
     * that is chronically budget-starved never FAILS — every page
     * succeeds, `hoglake_expiry_purge_rows_total` keeps a healthy-looking
     * rate forever, and `hoglake_expiry_purge_failures_total` stays at
     * zero — while the rows below the floor accumulate without bound.
     * Before this counter the only trace was the ledger row and the
     * console badge, neither of which Prometheus can see. A sustained
     * rate near one per sweep per catalog means the budget is too small
     * for the arrival rate (HOGLAKE_EXPIRY_PURGE_BUDGET_MS, or fewer
     * catalogs per maintenance pod); a rate that rises and falls is a
     * catalog catching up after a backlog, which is the design working.
     *
     * It used to be what made `/verify`'s `expiry_floor` gating safe —
     * that check skipped its file-row arm while a purge was behind, so
     * "behind" had to be loud somewhere else. #261 removed the check, so
     * this counter is no longer the quiet half of a pair: it and
     * `hoglake_expiry_purge_remaining` are now the ONLY things that say
     * a catalog is falling behind, and nothing at all says a drained
     * purge left rows below the floor.
     */
    fun expiryPurgeTruncated(catalog: String) {
        increment("hoglake_expiry_purge_truncated_total", 1.0, "catalog", catalog)
    }

    /**
     * hoglake_expiry_advance_failures_total{catalog} — sweeps whose
     * phase A (the floor advance, under the commit lock) threw after
     * exhausting its batch halvings.
     *
     * ZERO IS THE EXPECTED VALUE, and a nonzero one is actionable in a
     * way nothing else in the repo was: there is no maintenance-run
     * failure series anywhere, so before this a floor that stopped
     * advancing showed up only as a `failed` ledger row nobody scrapes.
     * The floor not advancing means retention is not being enforced —
     * snapshots, their change rows and their file rows all stop being
     * reclaimable — so this is the one expiry series that means "the
     * feature is off" rather than "the feature is behind".
     *
     * The purge still runs on that path, so a nonzero rate here with a
     * healthy `hoglake_expiry_purge_rows_total` means exactly that: the
     * backlog below the floor is draining, the floor itself is stuck.
     */
    fun expiryAdvanceFailures(catalog: String) {
        increment("hoglake_expiry_advance_failures_total", 1.0, "catalog", catalog)
    }

    /**
     * hoglake_expiry_halvings_total{catalog, phase} — batch or page
     * halvings, the adaptive bound discovering a cost the configuration
     * guessed wrong.
     *
     * `phase="advance"` is HOGLAKE_EXPIRY_BATCH too large for the
     * snapshot delete's `hog_snapshot_change` cascade on that catalog;
     * `phase="purge"` is HOGLAKE_EXPIRY_PURGE_PAGE too large for a
     * table's per-row cascade. Both are knobs, not bugs, and both are
     * invisible without a counter: the halved value is remembered only
     * for the rest of the run, so a standing rate means new work keeps
     * arriving that the configured size cannot absorb — which is the
     * same reading `hoglake_retirement_timeouts_total` carries for the
     * same mechanism.
     */
    fun expiryHalvings(
        catalog: String,
        phase: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_expiry_halvings_total", count.toDouble(), "catalog", catalog, "phase", phase)
        }
    }

    /**
     * hoglake_files_removed_total{catalog} — physical S3 deletes only.
     *
     * Fed from `CleanupResult.objectsRemoved`, which is DISTINCT paths,
     * NOT `removed`, which is queue rows. The two differ: two undrained
     * `hog_file_removal` rows over one path are legitimate state
     * (nothing makes a file path unique — see V16's non-unique
     * argument), and one batched delete settles both while removing one
     * object. Counting rows here would make a duplicate look like extra
     * storage reclaimed.
     */
    fun filesRemoved(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_files_removed_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_commit_receipt_unknown_digest_version_total{catalog} — a
     * replay whose stored receipt digest carries a version byte this
     * build does not know (#240, V24).
     *
     * ZERO FOREVER IS THE EXPECTED VALUE. It can only become nonzero
     * after [com.posthog.hoglake.commit.COMMIT_FINGERPRINT_VERSION] is
     * bumped — which is required whenever the canonical fingerprint
     * string changes shape — and then only for replays of receipts
     * written before that deploy, i.e. for at most one
     * HOGLAKE_RECEIPT_RETENTION_SECONDS window. Each one was answered
     * with the stored snapshot rather than a refusal, which is the right
     * answer and an invisible one: this counter is the only way an
     * operator learns that the bump is in force and how many replays it
     * is covering.
     *
     * A nonzero rate with no recent deploy means something is writing
     * receipts this build cannot read — a rolled-back binary, or two
     * versions of the format live at once.
     */
    fun commitReceiptUnknownDigestVersion(catalog: String) {
        increment("hoglake_commit_receipt_unknown_digest_version_total", 1.0, "catalog", catalog)
    }

    /**
     * hoglake_hoglite_data_path_mismatch_total{catalog} — a Hoglite
     * catalog whose `meta.data_path` row differs from the data_path its
     * tenant manifest holds (the operator-set copy hoglite serves in
     * `X-Hoglite-Data-Path`, #668). The row is writable by any tenant
     * writer and the manifest is not, so a nonzero rate is a tenant
     * steering hoglake at another prefix, or a bug in a create path.
     * hoglake acts on the manifest's value and answers with it; the row
     * is ignored. Counted once per read of the row, so the rate is the
     * catalog's read rate for as long as the row stays wrong.
     */
    fun hogliteDataPathMismatch(catalog: String) {
        increment("hoglake_hoglite_data_path_mismatch_total", 1.0, "catalog", catalog)
    }

    /**
     * hoglake_hoglite_data_path_placement_mismatch_total{catalog,surface}
     * — a Hoglite catalog whose TRUSTED data_path (the tenant manifest's)
     * is not its placement under HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE, by
     * the storage-acting path that refused it (`cleanup`, `compaction`,
     * `hydrator`). Both must agree before hoglake touches the prefix; a
     * nonzero count is a catalog created before the template (or under
     * another one), which needs an operator.
     */
    fun hogliteDataPathPlacementMismatch(
        catalog: String,
        surface: String,
    ) {
        increment("hoglake_hoglite_data_path_placement_mismatch_total", 1.0, "catalog", catalog, "surface", surface)
    }

    /**
     * hoglake_path_outside_data_path_total{catalog,surface} — an object
     * path of [catalog] that does not lie under its data_path, by where
     * it was caught: `object_store` and `removal_store` (a catalog storage
     * view refused the IO before any S3 call), `scan`, `files` and
     * `changes` (a Hoglite read dropped the row from its answer) and
     * `compaction` (Hoglite's planning skipped the file as an input). On
     * PostgreSQL the commit's containment check keeps such rows out, so
     * every count is either a Hoglite tenant row written around hoglake
     * (#668) or a bug; both deserve a look.
     */
    fun pathOutsideDataPath(
        catalog: String,
        surface: String,
    ) {
        increment("hoglake_path_outside_data_path_total", 1.0, "catalog", catalog, "surface", surface)
    }

    /**
     * hoglake_commit_receipt_purge_failures_total{catalog} — pages of
     * the commit-receipt retention purge that threw (#240, V24).
     *
     * The purge is fenced so it can never fail the drain it rides, so
     * without this a page that times out is indistinguishable on every
     * surface from "nothing was eligible": `receipts_purged` reads 0
     * either way. That matters most for the one-time legacy backlog,
     * where the rows carry ~82 TOAST chunks each and a page is the only
     * statement in this change whose cost is not bounded by its row
     * count. A standing nonzero rate means the backlog is NOT draining
     * and the page size or the statement bound needs looking at.
     */
    fun commitReceiptPurgeFailures(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_commit_receipt_purge_failures_total", count.toDouble(), "catalog", catalog)
        }
    }

    /**
     * hoglake_stats_repaired_total{source=commit|hydrator} — stats rows
     * stored only after StatsSanity had to repair them (an undecodable
     * or inverted bound dropped, an impossible count clamped).
     *
     * `commit` is a client's shipped `column_stats`; `hydrator` is a
     * footer, including a COMPACTION OUTPUT's — compaction derives its
     * output's stats with FooterStats.aggregate, whose own
     * `FooterStats.sane` is the door, so a repair on a compacted file
     * reports as `hydrator`. There is no longer a `compaction` source at
     * all: nothing re-reads and re-merges the inputs' stored rows, so
     * the one surface that could repair HISTORY is gone (a backfill of
     * historical malformed rows remains a separate operation).
     *
     * Nonzero means a WRITER is producing metadata its own data
     * contradicts. Silence here is the normal state; a rising line is a
     * bug report against whoever is writing those files, and without the
     * counter the repair would be invisible — the commit still succeeds.
     */
    fun statsRepaired(source: String) = increment("hoglake_stats_repaired_total", 1.0, "source", source)

    /**
     * hoglake_colliding_names_total{catalog,kind} — requests that would
     * create a name colliding with a live sibling after ASCII case
     * folding, counted per occurrence whether the request was then
     * accepted or refused (docs/identifier-case.md, "Rollout").
     *
     * What says whether anyone still sends such names, refused by
     * default and accepted only where HOGLAKE_REFUSE_COLLIDING_NAMES is
     * set false, and a counter for the reason the blind-append one below
     * is: the WARN beside it fires once per parent per pod (and only
     * where the request is accepted), so only a rate can say that the
     * fleet has stopped. `kind` is `CollidingNames.Kind.wire`: what
     * collided, which is also who has to act (`namespace`, `table`,
     * `view`, `table_view` for a table and a view sharing a name,
     * `column`, `reserved_column` for the `_hog` prefix in another case).
     * No name is a label: a name is caller-supplied, and one series per
     * spelling a client cares to send is unbounded.
     */
    fun collidingName(
        catalog: String,
        kind: String,
    ) = increment("hoglake_colliding_names_total", 1.0, "catalog", catalog, "kind", kind)

    /**
     * hoglake_blind_partitioned_appends_total{catalog,namespace,table} —
     * prepared appends that carried partition values with NO
     * read_snapshot, counted per occurrence.
     *
     * The flip signal for HOGLAKE_REFUSE_BLIND_PARTITIONED_APPENDS, and
     * the reason it is a counter and not only the WARN beside it: that
     * line fires once per (catalog, table) per pod and then goes quiet
     * forever, so a pod that logged it at startup and a pod whose client
     * was fixed an hour later read identically, and a second offending
     * client on an already-warned table is never named at all. "Has the
     * fleet stopped doing this?" is answerable from a rate, not from a
     * once-per-lifetime log line — so the flag flips on this going to
     * zero and staying there, not on someone grepping logs.
     *
     * Per (namespace, table) because the remediation is per writer and
     * the writers are per table; the series only exists for tables doing
     * it, which is a set the rollout is driving to empty.
     */
    fun blindPartitionedAppend(
        catalog: String,
        namespace: String,
        table: String,
    ) = increment(
        "hoglake_blind_partitioned_appends_total",
        1.0,
        "catalog",
        catalog,
        "namespace",
        namespace,
        "table",
        table,
    )

    /**
     * hoglake_stats_hydrated_total{result=provided|quarantined|failed}:
     * `quarantined` is a flip to provided whose footer failed the
     * object-prefix check (Hydrator class KDoc).
     */
    fun statsHydrated(result: String) = increment("hoglake_stats_hydrated_total", 1.0, "result", result)

    /**
     * hoglake_hydrator_transient_errors_total{reason} — files the
     * hydrator left 'pending' for the next sweep to retry, the ledger's
     * `transient`, so this is the only trace a throttle storm leaves.
     * `object_store`: a footer fetch failed transiently (S3
     * throttle/5xx, connection/timeout). `backend_result_too_large`: a
     * Hoglite catalog read the engine's result cap refused, which recurs
     * every sweep until the catalog changes, so a steady rate is a file
     * that never hydrates. `promote_fence`: a PostgreSQL sweep's files
     * with bounds a promote could widen, while a promote held the
     * catalog's promote stats fence. `staged_budget`: such files past
     * the sweep's budget of their stats entries, footer read and
     * discarded. The last two count only when the sweep commits.
     */
    fun hydratorTransientError(
        reason: String,
        files: Long = 1,
    ) = increment("hoglake_hydrator_transient_errors_total", files.toDouble(), "reason", reason)

    /**
     * hoglake_mount_integrity_errors_total — mount reads refused because
     * the mount's table cannot be scoped reliably (`ReadScope`: the
     * table's object-prefix field at the read snapshot is not the mount's,
     * a spec row has no readable fields (none, or key indexes other than
     * 0..n-1), no spec has the identity field, or a mount value is not a
     * canonical decimal). Each is a misbound mount or corruption, never
     * load.
     */
    fun mountIntegrityError() = increment("hoglake_mount_integrity_errors_total", 1.0)

    /**
     * hoglake_served_stream_unscopable_tables_total{family} — published
     * stream tables left out of a served `team_<id>`'s table listing
     * (docs/auth-tenancy.md §6.5d) because their layout and specs disagree,
     * one count per table per listing. Each is also on [mountIntegrityError].
     * `family` is the served family's label (`team_*`): never a team id, an
     * org or a table name.
     */
    fun servedStreamUnscopable(family: String) =
        increment("hoglake_served_stream_unscopable_tables_total", 1.0, "family", family)

    /**
     * hoglake_hydrator_claim_timeouts_total{catalog} — sweeps in which
     * this catalog's claim exceeded the hydrator's claim timeout and
     * was skipped (#269: the catalog lost its share of that sweep; no
     * other catalog was affected). A catalog that counts here every
     * sweep has a pending backlog the claim walks and discards — a
     * dropped table's rows, until retirement deletes them.
     */
    fun hydratorClaimTimeout(catalog: String) =
        increment("hoglake_hydrator_claim_timeouts_total", 1.0, "catalog", catalog)

    /**
     * hoglake_rows_retired_total{catalog} — file METADATA rows a
     * retirement run deleted off dropped tables (data files + deletion
     * vectors), each of which queued one path for the cleanup drain.
     *
     * Deliberately not the same thing as `hoglake_files_removed_total`,
     * which counts OBJECTS cleanup physically deleted. The gap between
     * the two is the queue depth, and watching it is how an operator
     * sees retirement outrunning the drain.
     */
    fun rowsRetired(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_rows_retired_total", count.toDouble(), "catalog", catalog)
    }

    /** hoglake_retirement_batches_total{catalog} — batch transactions that committed. */
    fun retirementBatches(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_retirement_batches_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_retirement_timeouts_total{catalog} — batches rolled back
     * by their OWN transaction-local statement bound.
     *
     * AN OCCASIONAL TICK HERE IS NOT A PROBLEM, and that is the whole
     * reading of this series since #263. The per-row cost is flat in
     * the batch size, so a cancelled batch was COLD, not big; the
     * statement warmed the pages it touched, the table is left for the
     * next run at the SAME size, and the retry is the cheap case. The
     * loop no longer resizes anything in response — the batch is always
     * HOGLAKE_RETIREMENT_BATCH.
     *
     * WHAT MATTERS IS WHETHER IT IS THE SAME TABLE EVERY RUN, which
     * this counter cannot say and
     * `hoglake_retirement_consecutive_timeouts{catalog,table}`
     * ([com.posthog.hoglake.observability.RetirementGauges]) exists to:
     * alert on that gauge, not on this rate. A standing streak there is
     * a table whose per-row cascade does not fit the bound at the
     * configured batch, and the remedy — a smaller
     * HOGLAKE_RETIREMENT_BATCH on the instance that retires that
     * catalog, the knob being process-wide — is an operator's call.
     *
     * Convoys are NOT counted here (see [retirementConvoyed]): they ask
     * for a different remedy, and summing the two hides both.
     */
    fun retirementTimeouts(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_retirement_timeouts_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_retirement_convoyed_total{catalog} — runs that gave up
     * because the per-catalog COMMIT LOCK was not available inside
     * HOGLAKE_COMMIT_LOCK_TIMEOUT_MS.
     *
     * Not a retirement problem and not fixed by a smaller batch: it
     * says the catalog's commit lock is held by something else long
     * enough to exhaust the admission window — a long expiry sweep, a
     * cleanup drain, a truncate. Retirement stepping aside is the
     * correct response; a rising line is a pointer at whatever is
     * holding the lock.
     */
    fun retirementConvoyed(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_retirement_convoyed_total", count.toDouble(), "catalog", catalog)
    }

    /** hoglake_compaction_groups_total{catalog} — groups successfully rewritten + committed. */
    fun compactionGroups(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_compaction_groups_total", count.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_compaction_groups_retired_total{catalog} — groups whose every
     * input was fully deleted, retired with NO output: the rewrite read
     * them and wrote zero rows, the inputs and their DVs were
     * end-snapshotted, and the empty object went to the cleanup drain.
     * Not in `hoglake_compaction_groups_total`, which counts groups that
     * registered a file.
     */
    fun compactionGroupsRetired(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) increment("hoglake_compaction_groups_retired_total", count.toDouble(), "catalog", catalog)
    }

    /** hoglake_compaction_files_rewritten_total{catalog} — input files merged away. */
    fun compactionFilesRewritten(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_compaction_files_rewritten_total", count.toDouble(), "catalog", catalog)
        }
    }

    /**
     * hoglake_compaction_skipped_total{catalog, reason} — groups the
     * sweep declined to compact, by reason.
     *
     * `unconvertible_schema` and `invalid_data` had a DTO field, a log
     * line and a ledger row each, and no counter — so the only way to
     * see either was to read a run's payload or grep the logs. They are
     * the two an operator most needs a LINE for: unconvertible_schema
     * rising means a table has stopped compacting, invalid_data rising
     * means a writer is emitting values its own schema forbids. Neither
     * is visible as a failure, which is exactly why neither gets
     * noticed.
     *
     * `spill_budget` and `merge_budget` are the same kind: a sorted
     * group the external merge sort's spill-disk or heap budget refuses
     * (hoglake#134), in metadata at planning or as the rewrite's own
     * hard stop. Configuration rather than fault, and the same groups
     * re-refuse every sweep until a knob moves, so they need a line.
     * `heap_budget` is HISTORICAL: the pre-#134 sorted row ceiling's
     * refusal, which nothing produces any more. An existing series stays
     * scrapeable until the process restarts and is never incremented.
     *
     * `failed` joins them, for the opposite reason: it IS the red-flag
     * outcome and it had no series either. (An earlier version of this
     * comment claimed every other compaction outcome was already a
     * series. It was not — `skipped_conflicts`, `dv_superseded`,
     * `bytes_in`/`bytes_out` and `failed_groups` all had none. Only
     * groups and files-rewritten did.)
     *
     * The self-healing skips — commit conflicts, DV supersession — stay
     * uncounted: they re-plan on the next run, so a line for them is
     * noise rather than signal.
     *
     * `object_prefix_unresolvable` counts groups of a table with the
     * object-prefix layout refused in metadata because their prefix
     * cannot be named (CompactionResult.objectPrefixUnresolvable): a
     * broken invariant that re-refuses every sweep, so it needs a line.
     *
     * `layout_probe_only` counts variant-table groups whose layout probe
     * read every footer and found nothing worth a rewrite
     * (CompactionResult.layoutProbeOnly): charged IO with no output, and
     * self-healing (the compactor remembers the layouts), so a steady
     * rate means the memory is being lost — restarts, or its capacity.
     */
    fun compactionSkipped(
        catalog: String,
        reason: String,
        count: Long,
    ) {
        if (count > 0) {
            increment(
                "hoglake_compaction_skipped_total",
                count.toDouble(),
                "catalog",
                catalog,
                "reason",
                reason,
            )
        }
    }

    /** Successful lookups, including speculative planning lookups; never a new refusal. */
    internal fun compactionMemoryRefusalCacheHit() {
        timers?.compactionMemoryRefusalCacheHits?.increment()
    }

    /**
     * hoglake_compaction_variant_layout_mismatch_total{catalog, reason} —
     * what the variant-layout probe of a planned group found that the
     * planner's metadata could not show (`compaction/VariantLayoutGroups.kt`):
     *
     *  - `split`: one per group whose inputs held MORE THAN ONE variant
     *    layout, so it was rewritten per layout rather than as planned.
     *    Expected for a while after `set_variant_shredding`; a steady rate
     *    long after means a writer not honouring the declaration.
     *  - `duckdb`: one per DuckDB-written input excluded from its group's
     *    rewrites (Trino reads its top-level Variant nulls as SQL NULL by
     *    `created_by`, which an output does not keep). The rest of the
     *    group compacts; the file itself never does while the flag is on.
     *  - `layout`: one per group REFUSED (`unconvertible_schema`) because
     *    a variant column's input field is no VARIANT group at all — a
     *    leaf, a REPEATED group, a group without the annotation — or, as
     *    a backstop, because a rewrite met an input in another layout
     *    after all (VariantLayoutMismatchException). The warning logged
     *    with it names the table, column and input file.
     *
     * Its own series rather than a reason of
     * `hoglake_compaction_skipped_total`, because a `layout` group is
     * already in that one's `unconvertible_schema`, and `split` and
     * `duckdb` refuse no group. The outputs each split produced are
     * [compactionVariantLayoutOutputs]; the files it left behind,
     * [compactionVariantLayoutFilesLeft].
     */
    fun compactionVariantLayoutMismatch(
        catalog: String,
        reason: String,
        count: Long = 1,
    ) {
        if (count > 0) {
            increment(
                "hoglake_compaction_variant_layout_mismatch_total",
                count.toDouble(),
                "catalog",
                catalog,
                "reason",
                reason,
            )
        }
    }

    /**
     * hoglake_compaction_variant_layout_outputs_total{catalog, layout} —
     * compaction outputs of a VARIANT table (retirements included), by
     * whether they were written in the DECLARED layout of every variant
     * column (`layout="declared"`) or in a layout the inputs shared that
     * the declaration does not name (`layout="other"`). The convergence
     * signal after `set_variant_shredding`: `other` is the old layout's
     * files being consolidated among themselves, and it falls to zero as
     * they age out; `declared` is the steady state.
     */
    fun compactionVariantLayoutOutputs(
        catalog: String,
        layout: String,
    ) {
        increment("hoglake_compaction_variant_layout_outputs_total", 1.0, "catalog", catalog, "layout", layout)
    }

    /**
     * hoglake_compaction_variant_layout_files_left_total{catalog} — inputs
     * of a probed group left uncompacted because too few of its files
     * shared their variant layout to be worth a rewrite
     * (CompactionGrouping's minimum). Each file counts once per time the
     * compactor LEARNS it is set aside (VariantLayoutMemory.Known.setAside):
     * it remembers the file's layout and does not plan it again until
     * enough files of that layout are known, and a file probed again — a
     * remainder as the company of a loan (VariantLayoutGroups.borrow) that
     * proved to be another layout, a declared file beside arrivals that
     * did — and left again is not counted again. So this is files set
     * aside, not sweeps spent and not loans missed — but not distinct files
     * either: one probed again after a restart or an eviction is learned,
     * and counted, anew. They are debt the maintenance summary still
     * reports.
     */
    fun compactionVariantLayoutFilesLeft(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_compaction_variant_layout_files_left_total", count.toDouble(), "catalog", catalog)
        }
    }

    /**
     * hoglake_compaction_buckets_skipped_claimed_total{catalog} — buckets
     * a planner skipped WITHOUT probing because another run holds a live
     * bucket claim on them (`CompactionClaimRepo.bucketKey`). Its rate
     * against `hoglake_compaction_skipped_total{reason="claimed_elsewhere"}`
     * says how the maintenance pods divide a catalog: claims found before
     * the probe here, after it (the candidate rows read and discarded)
     * there. Buckets, not groups, so its own series rather than a reason
     * on the groups counter.
     */
    fun compactionBucketsSkippedClaimed(
        catalog: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_compaction_buckets_skipped_claimed_total", count.toDouble(), "catalog", catalog)
        }
    }

    /**
     * hoglake_compaction_spill_bytes_total{catalog} — local bytes sorted
     * rewrites spilled (hoglake#134). Its rate against
     * `hoglake_compaction_groups_total` is the spill a sorted group costs;
     * the per-group bound is HOGLAKE_COMPACTION_SPILL_BYTES.
     */
    fun compactionSpillBytes(
        catalog: String,
        bytes: Long,
    ) {
        if (bytes > 0) increment("hoglake_compaction_spill_bytes_total", bytes.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_compaction_merge_runs_total{catalog, kind} — the runs sorted
     * rewrites merged: `trusted` (inputs read in place: compaction outputs
     * of the live sort spec, and files the sortedness pre-pass verified),
     * `spilled` (chunk files written and read back) and
     * `demoted` (trusted inputs the heap budget sent down the spill path
     * instead). `trusted` against `spilled` is how much sort work the
     * trust predicate saves; `demoted` rising says the sorted heap budget
     * is small for the group size.
     */
    fun compactionMergeRuns(
        catalog: String,
        kind: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_compaction_merge_runs_total", count.toDouble(), "catalog", catalog, "kind", kind)
        }
    }

    /**
     * hoglake_compaction_sort_check_total{catalog, outcome} — inputs the
     * sorted rewrite's pre-pass checked: `sorted` (already in merge-key
     * order, read in place as a run and never spilled) or `unsorted`
     * (spilled). `sorted` against the whole is how much of a table's
     * intake arrives pre-sorted — millpond's flushes do, a Trino INSERT's
     * files do not — and so how much spill the pre-pass saves.
     */
    fun compactionSortCheck(
        catalog: String,
        outcome: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_compaction_sort_check_total", count.toDouble(), "catalog", catalog, "outcome", outcome)
        }
    }

    /**
     * hoglake_compaction_sort_check_bytes_total{catalog} — bytes the
     * pre-pass read: the sort-key column chunks of the files it checked
     * (the row-id carrier's too for an explicit-row-id file), up to each
     * file's first out-of-order row. Its rate against the files' sizes is
     * what verification costs in object-store reads.
     */
    fun compactionSortCheckBytes(
        catalog: String,
        bytes: Long,
    ) {
        if (bytes > 0) increment("hoglake_compaction_sort_check_bytes_total", bytes.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_compaction_appended_bytes_total{catalog} — compressed input
     * bytes compaction copied into its outputs byte for byte instead of
     * decoding and re-encoding them (hoglake#134 package D1): row groups
     * of prior outputs of the live schema, DV-free, at least 32 MiB each.
     * Its rate against the input bytes is how much of the rewrite's work
     * the append saves (measured 8-9x cheaper per byte).
     */
    fun compactionAppendedBytes(
        catalog: String,
        bytes: Long,
    ) {
        if (bytes > 0) increment("hoglake_compaction_appended_bytes_total", bytes.toDouble(), "catalog", catalog)
    }

    /**
     * hoglake_compaction_append_skipped_total{catalog, reason} — sorted
     * rewrite runs that stopped a byte-for-byte append, by reason. The one
     * reason today is `unknown_range`: a run whose first sort key's range
     * the footer cannot give (no statistics, a float/double key, a key
     * leaf of another type), counted only where it cost an append: some
     * run passed every other append condition with a range disjoint from
     * every KNOWN range (other runs, spill chunks), and merged because
     * nothing is known to be disjoint from the unranged one. A standing rate on a table whose sort key is a
     * double is that table never appending; the ledger's `files_unranged`
     * is the same count.
     */
    fun compactionAppendSkipped(
        catalog: String,
        reason: String,
        count: Long,
    ) {
        if (count > 0) {
            increment("hoglake_compaction_append_skipped_total", count.toDouble(), "catalog", catalog, "reason", reason)
        }
    }

    /**
     * hoglake_compaction_spill_cleanup_failures_total — spill directories
     * that could not be removed: after a rewrite, or by the startup sweep
     * of a previous process's leftovers. Any nonzero value is disk the
     * spill volume (an emptyDir whose overrun evicts the pod) keeps
     * counting until the process restarts; the WARN names the path.
     */
    fun compactionSpillCleanupFailed(count: Long = 1) {
        if (count > 0) increment("hoglake_compaction_spill_cleanup_failures_total", count.toDouble())
    }

    /**
     * `hoglake_compaction_spill_dir_bytes` — bytes currently held by
     * sorted-rewrite spill directories under HOGLAKE_COMPACTION_SPILL_DIR,
     * MEASURED by walking them at scrape time.
     *
     * Not the filesystem's free space, deliberately: on the chart's
     * emptyDir `FileStore.usableSpace` reports the node's disk, while
     * what evicts the pod is the volume's `sizeLimit` against what is
     * written to it — this. Alert on it against `tmpSizeLimit`.
     *
     * COST: a `Files.walk` per SCRAPE, on every pod, O(spill files) —
     * one directory listing plus one `size` per spill file of every group
     * in flight. Today that is a few dozen files per group, because a
     * spill file holds a whole chunk in 16 MiB row groups
     * (`SortSpill.SPILL_BLOCK_BYTES` sizes the reads, the chunk sizes the
     * file count). Anything that multiplies the spill FILE count — smaller
     * chunks, a file per row group — multiplies this scrape's work with
     * it; re-check it then. It touches only `hoglake-compaction-spill-*`
     * directories and never throws.
     */
    fun registerSpillDirGauge(
        registry: MeterRegistry,
        bytes: () -> Long,
    ) {
        gauge(
            registry,
            "hoglake_compaction_spill_dir_bytes",
            "Bytes held by compaction spill directories under HOGLAKE_COMPACTION_SPILL_DIR (measured)",
        ) { bytes() }
    }

    /**
     * hoglake_multipart_abort_failures_total — aborts of a compaction
     * output's multipart upload that themselves failed.
     *
     * Worth a series of its own because nothing else can see the
     * consequence: unfinished parts are not objects, so the removal
     * ledger and the cleanup drain cannot reach them, and they are
     * billed until a bucket lifecycle rule reaps them. Any sustained
     * nonzero value here is storage growing silently.
     */
    fun multipartAbortFailed() = increment("hoglake_multipart_abort_failures_total", 1.0)

    /**
     * hoglake_auth_requests_total{mode,listener,outcome,client} — every request the auth
     * plugin looked at.
     *
     * The `warn` mode's whole purpose is this series: an operator flip to
     * `enforce` is gated on `outcome="missing"` reaching zero, per client,
     * so the burn-in period answers "who is still anonymous" from one
     * scrape instead of from a log search. `mode` is a tag rather than
     * being implied by the deployment name because a rolling upgrade runs
     * both for a while, and a dashboards that could not separate them would
     * show a healthy fleet mid-flip.
     *
     * Outcomes: `ok` (authorized), `missing` (no token presented),
     * `invalid` (a token that did not verify), `forbidden` (verified, but
     * short of a scope; answered 403), `not_entitled` (answered 404),
     * `unmapped` (no rule for the path), `other` (any other refusal, such
     * as a mount placed on hoglite).
     *
     * `client` is a closed class read from `User-Agent` (see
     * `auth.clientClass`): the enforce flip is gated on zero refusals per
     * class, and an unauthenticated request has no other identity to count by.
     */
    fun authRequest(
        mode: String,
        listener: String,
        outcome: String,
        client: String,
    ) = increment(
        "hoglake_auth_requests_total",
        1.0,
        "mode",
        mode,
        "listener",
        listener,
        "outcome",
        outcome,
        "client",
        client,
    )

    /**
     * hoglake_auth_denials_total{catalog,scope,reason} — refusals that
     * reached a decision, tagged so "the client is misconfigured" can be
     * told from "someone is probing": a burst of `forbidden` on one
     * catalog for one scope is a broken client; the same shape spread over
     * many catalogs a client does not own is the other thing.
     */
    fun authDenial(
        catalog: String,
        scope: String,
        reason: String,
    ) = increment("hoglake_auth_denials_total", 1.0, "catalog", catalog, "scope", scope, "reason", reason)

    /**
     * hoglake_auth_session_profile_total{outcome}: tokens carrying the session
     * profile (auth/SessionProfile.kt), by what became of them — `accepted`,
     * `refused_disabled` (the profile is off here: a rollout gap, not a bad
     * issuer) or `refused_invalid`. A closed set; nothing from the token is a
     * label.
     */
    fun authSessionProfile(outcome: String) = increment("hoglake_auth_session_profile_total", 1.0, "outcome", outcome)

    /**
     * hoglake_mount_refusals_total{catalog,reason}: requests refused on a
     * mount (store/Mounts.kt), by the error code they were answered with.
     * `catalog` is only a name the registry holds (`<orgID>-events`) or, on a
     * mount Client, one a verified token's `cat` names, so a client cannot
     * add series. A mount's team ids are its read scope and are never labels.
     * For a remote schema `catalog` holds the schema's configured name, or
     * the family's label (`team_*`) for a family entry, never the catalog,
     * org or team id of the request.
     */
    fun mountRefused(
        catalog: String,
        reason: String,
    ) = increment("hoglake_mount_refusals_total", 1.0, "catalog", catalog, "reason", reason)

    /**
     * hoglake_mount_scans_total{catalog} and the hoglake_mount_scans_seconds
     * histogram (plan row 1.3h): one count and one timing per scoped scan
     * the mount SERVED, recorded after the plan is in hand (a refused scan
     * is on [mountRefused] instead). [nanos] is measured from the grant of
     * the shared concurrency cap, so it includes the SQL but not the wait
     * for the cap. `catalog` is the mount name, an opaque id.
     */
    fun mountScanServed(
        catalog: String,
        nanos: Long,
    ) {
        increment("hoglake_mount_scans_total", 1.0, "catalog", catalog)
        timers?.mountScan(catalog)?.record(nanos, TimeUnit.NANOSECONDS)
    }

    /**
     * `hoglake_mount_scans_in_flight{catalog}` gauge (plan row 1.3h): the
     * counter behind it, or null with no registry bound. The CALLER
     * increments on grant and decrements in a `finally`, holding the one
     * instance across both so a registry rebound between them cannot
     * decrement a fresh counter below zero (as [commitLockWaiting] does).
     */
    fun mountScanInFlight(catalog: String): AtomicInteger? = timers?.mountScanInFlight(catalog)

    /**
     * hoglake_mount_proxy_requests_total{catalog} and the
     * hoglake_mount_proxy_requests_seconds histogram (plan row 1.3c): one
     * count and one timing per request a mount Client sent to a host,
     * whatever came back. A listing is one request to the host and is
     * counted against each mount name it asked about. [nanos] runs from
     * the send to the last byte of the answer (or the failure). `catalog`
     * is written only for a request
     * that passed the Client's own reader check, so it is a name from a
     * verified token's `cat`, never raw request input. For a remote schema
     * it is the schema's configured name, one series per schema whatever
     * the number of catalogs that read it.
     */
    fun mountProxied(
        catalog: String,
        nanos: Long,
    ) {
        increment("hoglake_mount_proxy_requests_total", 1.0, "catalog", catalog)
        timers?.mountProxy(catalog)?.record(nanos, TimeUnit.NANOSECONDS)
    }

    /**
     * hoglake_mount_proxy_upstream_errors_total{catalog,reason}: proxied
     * requests the Host did not serve. `reason` is closed: `unavailable`
     * (no connection, or it broke), `timeout`, `invalid_response`,
     * `response_too_large`, or `http_<status>` for a typed refusal the
     * Client relayed (statuses from a fixed list). `http_401` on a token the
     * Client had just verified is the Host failing to verify it.
     */
    fun mountProxyUpstreamError(
        catalog: String,
        reason: String,
    ) = increment("hoglake_mount_proxy_upstream_errors_total", 1.0, "catalog", catalog, "reason", reason)

    /**
     * hoglake_auth_signing_keys — keys the token verifier holds right now.
     * Boot refuses an empty source, so this is for what boot cannot see: a
     * rotation that never lands. Zero under `warn`/`enforce` means every token
     * is refused; alert on it.
     */
    fun authSigningKeys(count: () -> Int) {
        val r = registry ?: return
        Gauge.builder("hoglake_auth_signing_keys") { count().toDouble() }.register(r)
    }

    /**
     * hoglake_reindex_gauge_refresh_failures_total — metrics ticks whose
     * `hoglake_index_bloat_bytes` refresh threw. Its own counter, not the
     * metrics loop's: the refresh rides that loop's tick on the reindex pod
     * but must neither fail it nor be skipped by its failure.
     */
    fun reindexGaugeRefreshFailure() = increment("hoglake_reindex_gauge_refresh_failures_total", 1.0)

    /**
     * hoglake_scan_requests_total{mode} and the hoglake_scan_files summary
     * {mode}: one count per scan plan or page served, and the files it
     * returned. `mode` is `unpaged` (GET .../scan), `first` or
     * `continuation` (GET .../scan/pages), or `read_session` (a read
     * session's served plan on GET .../scan, a caller that cannot page).
     * The unpaged and read-session series show how close the fleet is to
     * HOGLAKE_SCAN_UNPAGED_MAX_FILES before it is turned on.
     * No catalog or table label.
     */
    fun scanServed(
        mode: String,
        files: Int,
    ) {
        val r = registry ?: return
        r.counter("hoglake_scan_requests_total", "mode", mode).increment()
        r.summary("hoglake_scan_files", "mode", mode).record(files.toDouble())
    }

    /**
     * hoglake_scan_page_token_refusals_total{reason}: paged scan pages
     * refused for their token, `malformed`, `mismatch` (another request's
     * token) or `expired` (the pinned snapshot expired since the first page).
     */
    fun scanPageTokenRefused(reason: String) =
        increment("hoglake_scan_page_token_refusals_total", 1.0, "reason", reason)

    /** hoglake_background_loop_failures_total{loop} — iterations that threw (loop continued). */
    fun backgroundLoopFailure(loop: String) = increment("hoglake_background_loop_failures_total", 1.0, "loop", loop)

    /**
     * hoglake_commit_lock_wait_seconds histogram (B2): time spent
     * waiting on the per-catalog advisory commit lock — recorded by
     * Locks.acquireCatalogCommitLock, so the commit path AND every DDL /
     * maintenance tail contribute. A forming convoy is visible here
     * before it is an incident.
     */
    fun commitLockWait(nanos: Long) {
        timers?.commitLockWait?.record(nanos, TimeUnit.NANOSECONDS)
    }

    /**
     * `hoglake_commit_lock_hold_seconds{catalog,path}` histogram (#439):
     * grant to the end (commit or rollback) of the transaction that took
     * the per-catalog commit lock, by the kind of work holding it —
     * `commit`, `compaction`, `expiry`, `retirement`, `ddl` or `drop`
     * (`persistence.CommitLockPath`). Recorded by
     * `persistence.CommitLockObserver`, never by a caller.
     *
     * The wait histogram above says how long writers queued; this says
     * WHO made them queue. With FIFO admission a waiter's expected wait is
     * the holders ahead of it times their hold, so a hold p99 that rises
     * on one path is the cause and the wait p99 is its symptom.
     */
    fun commitLockHold(
        catalog: String,
        path: String,
        nanos: Long,
    ) {
        timers?.commitLockHold(catalog, path)?.record(nanos, TimeUnit.NANOSECONDS)
    }

    /**
     * `hoglake_commit_lock_waiting{catalog}` gauge (#439): the counter
     * behind it, or null with no registry bound. The CALLER increments and
     * decrements the instance returned here, rather than calling an inc
     * and a dec that each resolve their own: a registry rebound between
     * the two would otherwise decrement a fresh counter to -1.
     *
     * Sessions of THIS process inside `Locks.acquireCatalogCommitLock`
     * right now. Summed over pods it is the fleet's queue depth; it sees
     * no other pod's sessions and no psql session, which is what
     * `hoglake_commit_lock_db_waiters` (sampled from `pg_locks`) is for.
     */
    fun commitLockWaiting(catalog: String): AtomicInteger? = timers?.commitLockWaiting(catalog)

    /**
     * `hoglake_commit_lock_held{catalog}` gauge (#439), 0/1: whether a
     * transaction of THIS process holds the catalog's commit lock. The
     * same instance-returning contract as [commitLockWaiting]. A holder
     * that never ends is a flat line at 1 here and a rising
     * `hoglake_commit_lock_db_held_seconds`.
     */
    fun commitLockHeld(catalog: String): AtomicInteger? = timers?.commitLockHeld(catalog)

    /**
     * `hoglake_request_queue_wait_seconds` histogram (#218): how long a
     * request waited for a thread of the blocking dispatcher before its
     * handler started.
     *
     * Recorded at handler entry, once per request, so it measures FIRST
     * dispatch and not the resumptions that follow. It is the latency
     * the dispatch seam introduced and the only place saturation shows
     * up as a number a caller would recognise: `hoglake_request_pool_*`
     * says how full the pool is, this says what that cost.
     *
     * Its p99 against `HOGLAKE_COMMIT_LOCK_TIMEOUT_MS` is the reading
     * that matters — a request whose wait reaches the bound is shed
     * with a typed 503 before it borrows a connection, so a rising tail
     * here is the warning that precedes visible refusals.
     */
    fun requestQueueWait(millis: Long) {
        timers?.requestQueueWait?.record(millis, TimeUnit.MILLISECONDS)
    }

    /**
     * `hoglake_request_queue_abandoned_total` — calls that left the
     * dispatcher queue without ever reaching a thread (the client
     * disconnected, the call was cancelled).
     *
     * The companion to [requestQueueWait], and the reason that
     * histogram cannot be read alone: the histogram is CONDITIONED ON
     * SURVIVAL. It records at handler entry, so a wait that ended in
     * the caller giving up contributes nothing — under a convoy bad
     * enough that most callers time out first, the surviving waits are
     * the SHORT ones and the p99 can fall while the instance gets
     * worse. This counter is what says that happened.
     */
    fun requestQueueAbandoned() = increment("hoglake_request_queue_abandoned_total", 1.0)

    /**
     * `hoglake_requests_shed_total` — requests refused at handler entry
     * because their queue wait had already exhausted the admission
     * bound (`api/BlockingDispatch.kt`).
     *
     * NOT counted in `hoglake_commits_total{result="timeout"}`, and the
     * asymmetry is deliberate rather than an oversight: a shed request
     * is refused BEFORE Routing has run, so its catalog path parameter
     * has not been parsed and there is no catalog to tag. Tagging them
     * `unknown` would put a meaningless series inside the per-catalog
     * counter that commit alerts key on, and dropping the shed on the
     * floor would leave the refusals invisible. So they live here, and
     * the two are read TOGETHER during saturation: a gap between the
     * 503s a client sees and `hoglake_commits_total{result="timeout"}`
     * is this counter.
     *
     * For the same reason a shed request carries no `route` tag on
     * `ktor.http.server.requests` — Routing never resolved one.
     */
    fun requestShed() = increment("hoglake_requests_shed_total", 1.0)

    /**
     * `hoglake_hoglite_bulkhead_refusals_total` — hoglite calls refused
     * because the backend already held its `max_concurrent_calls`
     * request threads (#679): the 503 `backend_unavailable` a caller
     * saw instead of a wait. Rising while `hoglake_request_pool_active`
     * is below `_max` is the bulkhead working — PostgreSQL is still
     * being served — and the sign to look at the hoglite side (tenant
     * stalls, owner churn) rather than at the dispatcher.
     */
    fun hogliteBulkheadRefused() = increment("hoglake_hoglite_bulkhead_refusals_total", 1.0)

    /** The commit counter's result tag for a failed commit. */
    fun commitFailureResult(e: HoglakeException): String? =
        when (e) {
            is HoglakeException.CommitOutcomeUnknown -> "commit_outcome_unknown"
            // A caller's clock or hoglake's skew, not the database failing to
            // answer: its own outcome, though the wire code is backend_unavailable.
            // Before BackendUnavailable: it is one. Only Hoglite raises it, and
            // Hoglite commits do not reach this counter yet (#677): the arm
            // keeps the outcome apart for then.
            is HoglakeException.BackendTokenNotYetValid -> "backend_token_not_yet_valid"
            is HoglakeException.BackendUnavailable -> "backend_unavailable"
            is HoglakeException.BackendResultTooLarge -> "backend_result_too_large"
            is HoglakeException.BackendQueryTimeout -> "backend_query_timeout"
            is HoglakeException.NotSupported -> "not_supported_on_backend"
            // Counted, and counted as a conflict: it is a 409, and
            // before it was typed it was counted as "validation".
            // Left in the `else` it would stop being counted at all.
            is HoglakeException.TableDropped -> "conflict"
            // Same argument as TableDropped above: a 409 that used to be
            // counted as a conflict (it WAS a CommitConflict) and would
            // silently stop being counted at all if left to the `else`.
            // The two RE-PREPARE refusals, before CommitConflict because
            // DdlSinceReadSnapshot is a subclass of it and a `when` would
            // otherwise answer the base arm.
            //
            // Their values are DISTINCT, and that is the point: these are
            // the refusals a writer cannot retry its way out of, so "how
            // often is the fleet re-preparing" has to be a series an
            // operator can graph rather than a slice of `conflict` only
            // the logs can separate. An arm that answered "conflict" here
            // would be indistinguishable from having no arm at all.
            is HoglakeException.DdlSinceReadSnapshot -> "ddl_since_read_snapshot"
            is HoglakeException.TableRecreated -> "table_recreated"
            is HoglakeException.PartitionSpecMismatch -> "partition_spec_mismatch"
            is HoglakeException.CommitConflict -> "conflict"
            is HoglakeException.Validation -> "validation"
            // A 422 the caller fixes by spelling a name exactly, as it
            // fixes "unknown table" (a Validation). Not a Validation
            // subclass, so without this arm it fell to the `else` and the
            // refused commit was not counted at all.
            is HoglakeException.AmbiguousName -> "validation"
            // Distinct, so "which writers still miss the object-prefix
            // layout" is a series rather than a slice of `validation`.
            is HoglakeException.ObjectPrefixViolation -> "object_prefix_violation"
            is HoglakeException.CommitQueueTimeout -> "timeout"
            else -> null
        }

    /**
     * `hoglake_db_pool_active` / `_idle` / `_pending` / `_max` — the
     * Hikari request pool, sampled off its own `HikariPoolMXBean`
     * (#218).
     *
     * The pool filling is the state every commit convoy passes through
     * on its way to an incident, and until #218 it had NO series at
     * all: the only evidence was the 5 s `connectionTimeout` 500s that
     * arrive after it is already too late, and — before the probe got a
     * connection of its own — a liveness kill. `active` is connections
     * in use, `idle` connections free, `pending` THREADS WAITING for
     * one, and `max` the configured ceiling, which is here so that
     * saturation is expressible as `active / max` without an alert
     * hard-coding `HOGLAKE_DB_POOL_SIZE`.
     *
     * `pending` is the one to alert on. `active == max` is the normal
     * state of a busy instance; `pending > 0` means a caller is queued
     * inside `getConnection` and has at most 5 s before it gets a 500.
     *
     * Gauges, not counters, and sampled by the scrape: Hikari's MXBean
     * is O(1) over the pool's own bookkeeping, so there is no sampler
     * loop and nothing to fall behind.
     */
    fun registerDbPoolGauges(
        registry: MeterRegistry,
        pool: HikariDataSource,
    ) {
        // hikariPoolMXBean is resolved INSIDE each lambda, never once at
        // registration, and every read tolerates its absence.
        // HikariDataSource builds its pool LAZILY — on the first
        // getConnection, or on construction only when
        // initializationFailTimeout says so — so at registration time
        // the bean may not exist yet, and after `close()` it is gone
        // again. A captured reference would be null or stale; an
        // unguarded read would THROW, and a gauge supplier that throws
        // fails the whole `/metrics` scrape, taking every other series
        // with it precisely when somebody is looking.
        gauge(registry, "hoglake_db_pool_active", "Pooled catalog connections in use") {
            pool.hikariPoolMXBean?.activeConnections ?: 0
        }
        gauge(registry, "hoglake_db_pool_idle", "Pooled catalog connections free") {
            pool.hikariPoolMXBean?.idleConnections ?: 0
        }
        gauge(
            registry,
            "hoglake_db_pool_pending",
            "Threads waiting inside HikariPool.getConnection for a catalog connection",
        ) { pool.hikariPoolMXBean?.threadsAwaitingConnection ?: 0 }
        gauge(registry, "hoglake_db_pool_max", "Configured maximum size of the catalog connection pool") {
            pool.maximumPoolSize
        }
    }

    /**
     * `hoglake_request_pool_active` / `_queued` / `_max` — the blocking
     * request dispatcher (#218), the pool route handlers run on now
     * that they are off the Netty event loop.
     *
     * `active` is THREADS inside a handler's blocking call — an
     * approximation (`ThreadPoolExecutor.getActiveCount` walks the
     * worker set) that undercounts requests, because a handler
     * suspended parsing its body runs on `Dispatchers.IO` and holds no
     * thread here. `queued` is requests waiting for their FIRST thread,
     * counted by the interceptor rather than read off
     * `executor.queue.size`: the executor's queue also holds the
     * re-dispatch of every already-admitted coroutine that resumed
     * after a suspension, so its depth counts admitted work as if it
     * were waiting. `max` is the width (`HOGLAKE_REQUEST_THREADS`,
     * defaulting to the database pool size).
     *
     * `queued` is the saturation signal and
     * `hoglake_request_queue_wait_seconds` is what it costs; the
     * dispatcher is bounded by the AGE of a wait rather than by its
     * depth (see `api/BlockingDispatch.kt`), so the histogram is the
     * one to alert on and this is the one that explains it.
     *
     * Read the two TOGETHER with `hoglake_db_pool_pending`. Handlers
     * queued here are NOT holding catalog connections; handlers pending
     * there are. `active == max` with `queued` climbing and
     * `db_pool_pending` at zero is the dispatcher doing its job —
     * requests waiting instead of timing out on Hikari.
     */
    fun registerRequestPoolGauges(
        registry: MeterRegistry,
        requests: RequestDispatcher,
    ) {
        gauge(registry, "hoglake_request_pool_active", "Request threads inside a blocking handler call") {
            requests.active
        }
        gauge(registry, "hoglake_request_pool_queued", "Requests dispatched and waiting for a request thread") {
            requests.queued
        }
        gauge(registry, "hoglake_request_pool_max", "Width of the blocking request dispatcher") {
            requests.threads
        }
    }

    /**
     * `hoglake_health_probe_attempts_hung` — probe attempts started and
     * not finished (`HealthProbe`'s own cap is 2).
     *
     * THE CAP IS AN ABSORBING STATE, which is why it needs a series of
     * its own. Two attempts hung at any point in a pod's life park both
     * threads forever — the connection attempts have no way to be
     * interrupted — and from then on `/healthz` answers 503 without
     * launching anything, which is indistinguishable from a dead
     * database. `hoglake_health_probe_attempts_hung == 2` against a
     * Postgres that is demonstrably answering means the pod is stuck
     * and needs restarting; that is the only reading of this gauge and
     * it is in the README.
     */
    fun registerHealthProbeGauge(
        registry: MeterRegistry,
        outstandingAttempts: () -> Int,
    ) {
        gauge(
            registry,
            "hoglake_health_probe_attempts_hung",
            "Health-probe attempts started and not finished (2 = the cap; the pod is stuck)",
        ) { outstandingAttempts() }
    }

    /**
     * `hoglake_hoglite_backend_reachable{backend}` — one series per
     * configured hoglite backend: 1 when its standard pool answered the
     * last probe of the `hoglite_health` loop
     * (`HOGLAKE_HOGLITE_HEALTH_INTERVAL_MS`), 0 when it did not, answered
     * past its deadline, or is still in flight past it, NaN before the
     * first answer landed
     * (`HogliteBackendHealth`).
     *
     * This is where hoglite health is READ, because it is no longer in
     * `/healthz`'s status (#678): a backend every pod shares cannot be a
     * per-pod readiness condition without making the whole fleet
     * unready at once. Alert on the series, not on pod readiness.
     *
     * `hoglake_hoglite_health_probe_attempts_hung{backend}` is the
     * sampler's `hoglake_health_probe_attempts_hung`, per backend:
     * attempts started and not finished. 1 is an ordinary in-flight
     * probe; 2 (the cap) is both of the backend's probe threads parked
     * on calls nothing can interrupt, the series above reading 0 until
     * one returns. Alert on `== 2` held, not on `> 0`.
     */
    fun registerHogliteBackendHealthGauges(
        registry: MeterRegistry,
        backends: Set<UUID>,
        reachable: (UUID) -> Double,
        outstandingAttempts: (UUID) -> Int,
    ) {
        for (id in backends) {
            Gauge.builder("hoglake_hoglite_backend_reachable") { reachable(id) }
                .description(
                    "1 when the hoglite backend answered its last health probe, 0 when not, NaN before the first",
                )
                .tag("backend", id.toString())
                .strongReference(true)
                .register(registry)
            Gauge.builder("hoglake_hoglite_health_probe_attempts_hung") { outstandingAttempts(id).toDouble() }
                .description(
                    "Hoglite health-probe attempts of the backend started and not finished " +
                        "(2 = the cap; the pod is stuck)",
                )
                .tag("backend", id.toString())
                .strongReference(true)
                .register(registry)
        }
    }

    private fun gauge(
        registry: MeterRegistry,
        name: String,
        description: String,
        value: () -> Number,
    ) {
        Gauge.builder(name) { value().toDouble() }
            .description(description)
            .strongReference(true)
            .register(registry)
    }

    private fun increment(
        name: String,
        amount: Double,
        vararg tags: String,
    ) {
        val r = registry ?: return
        r.counter(name, *tags).increment(amount)
    }
}
