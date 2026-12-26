// Lossless int64 handling.
//
// The spec types snapshot ids, row counts, file sizes, row-id starts (and
// friends) as `integer, format: int64`, and the server emits them as bare
// JSON numbers — including values above Number.MAX_SAFE_INTEGER (2^53-1),
// which JSON.parse silently rounds to the nearest double. Every int64 wire
// field is therefore carried as a decimal STRING end-to-end: parsed straight
// from the raw response text (never through a double), displayed verbatim,
// and echoed verbatim into subsequent request URLs. Arithmetic and ordering
// go through BigInt.

/**
 * Wire field names declared `integer, format: int64` in
 * server/src/main/resources/openapi/hoglake.yaml. Keyed by property name:
 * the OpenAPI schemas never reuse one of these names with a non-int64 type.
 */
const INT64_FIELDS = new Set([
  "snapshot_id",
  "head_snapshot_id",
  "earliest_snapshot_id",
  "new_earliest_snapshot_id",
  // Catalog retention options (GET /catalogs/{c}/options): the window can
  // exceed 2^53 seconds at fleet-retention scale.
  "snapshot_retention_seconds",
  "committed_snapshot",
  "begin_snapshot",
  "end_snapshot",
  "schema_version",
  "object_id",
  "record_count",
  "file_count",
  "file_size_bytes",
  // Namespace table listing: retained snapshots naming the table. Not
  // here because 2^53 snapshots is reachable — it is not — but because
  // the spec types it `integer, format: int64` and this set is the
  // client's statement of which wire fields that is true of. A field
  // left out is parsed by JSON.parse as a double, silently, and the
  // reviver keys on the NAME, so the omission is invisible until a
  // value is big enough to round.
  "snapshot_count",
  // Catalog listing totals: live_rows can exceed 2^53 at fleet scale, so
  // it must arrive as its exact decimal string like every other count.
  "live_rows",
  "live_size_bytes",
  "table_count",
  "namespace_count",
  "footer_size",
  "row_id_start",
  "delete_count",
  "data_file_id",
  "delete_file_id",
  "field_id",
  "source_field_id",
  "spec_id",
  "sort_id",
  "value_count",
  "null_count",
  "nan_count",
  "size_bytes",
  // partition compaction-debt stats (GET /v1/catalogs/{c}/stats/partitions)
  "small_file_count",
  "total_bytes",
  "small_file_bytes",
  "avg_file_bytes",
  "dv_count",
  "debt_score",
  // per-table partitions listing (GET .../tables/{t}/partitions). The
  // rest of its int64 fields reuse names already above (file_count,
  // record_count, total_bytes, ...); this one is its own.
  "last_written_snapshot",
  "physical_rows",
  "last_file_write_snapshot",
  "provided",
  "pending",
  // table GET (#232): the snapshot a head read's sampled totals are
  // exact at, and the snapshot the whole response was resolved at. Both
  // are snapshot ids under their own names, so neither is covered by
  // "snapshot_id" above — and the reviver keys on the NAME, so an
  // omission here is a silent double.
  "totals_snapshot_id",
  "read_snapshot_id",
  // maintenance status + run ledger (GET /maintenance/status, /runs). The
  // result payloads inherit the POST result schemas' int64 fields.
  "run_id",
  "sampled_snapshot_id",
  "loop_interval_ms",
  "observed_interval_ms",
  "pending_files",
  "failed_files",
  "queued_removals",
  "small_files",
  "target_bytes",
  "snapshot_retention_seconds",
  "claimed",
  "hydrated",
  "failed",
  "transient",
  "stats_skipped_below_floor",
  // Object-prefix files the hydrator quarantined (HydratorSweepResult).
  "quarantined",
  "requeued",
  "snapshots_expired",
  "data_files_queued",
  "delete_files_queued",
  "data_files_purged",
  "purge_pages",
  "purge_failures",
  // purge_truncated is a BOOLEAN and deliberately absent: the reviver
  // only rewrites `number` values, so listing it would be inert, and
  // listing it would suggest the flag is a count.
  "purge_remaining",
  "advance_halvings",
  "purge_halvings",
  "removed",
  "missing",
  "still_referenced",
  "objects_removed",
  "settled_elsewhere",
  "deadline_skipped",
  "receipts_purged",
  "receipts_purge_failures",
  // The database-health tables list: every int64 column it SORTS on has
  // to be here or `int64Column` marks every row absent and the header
  // sorts nothing while showing an arrow. `total_bytes` was already
  // present (partition stats use the name); these six were not, so six
  // of the list's seven numeric columns were inert — found in review of
  // #240, which added the `toast` column and inherited the bug.
  "toast_bytes",
  "table_bytes",
  "index_bytes",
  "live_tuples",
  "dead_tuples",
  "seq_scans",
  "index_scans",
  "groups_compacted",
  "files_in",
  "files_out",
  "bytes_in",
  "bytes_out",
  "skipped_conflicts",
  "dv_superseded",
  "unconvertible_schema",
  "invalid_data",
  "heap_budget_exceeded",
  // Retirement results (RetirementResult): the spec types them int64 and
  // the console compares skipped_queue_full to decide the cell's tone, so
  // they must arrive as strings like every other int64 or "0" !== 0 paints
  // a healthy idle loop red.
  "tables",
  "batches",
  "timeouts",
  "skipped_tables",
  "skipped_queue_full",
  "skipped_locked",
  "convoyed",
  "dvs_retired",
  "paths_queued",
  "rows_retired",
  "tables_remaining",
  "failed_groups",
  // Reindex results (ReindexResult) and the health page's per-index
  // estimate. `checked` and `over_threshold` are names no other schema
  // uses; the byte counts are compared as BigInt in the console.
  "checked",
  "over_threshold",
  "before_bytes",
  "expected_bytes",
  "excluded",
  "after_bytes",
  "duration_ms",
  "invalid_dropped",
  "estimated_bloat_bytes",
  "claimed_elsewhere",
  "candidates_fetched",
  "buckets_considered",
  "buckets_available",
  "candidates_truncated",
  "plan_ms",
  // The external merge sort's counters (CompactionResult, hoglake#134).
  // int64 on the wire like every counter, and compared with `positive()`
  // in the console, so they must arrive as strings.
  "runs_trusted",
  "runs_spilled",
  "runs_demoted",
  "spill_bytes",
  "spill_budget_exceeded",
  "merge_budget_exceeded",
  "oversized_row_groups",
  "spill_cleanup_failures",
  // The sortedness pre-pass's verdicts (CompactionResult, hoglake#134).
  "files_verified",
  "files_unsorted",
  "files_unchecked",
  // Row groups appended byte for byte (CompactionResult, hoglake#134).
  "row_groups_appended",
  "bytes_appended",
  // Retirements and append blockers (CompactionResult).
  "groups_retired",
  "files_unranged",
  // Pre-probe bucket-claim skips (CompactionResult).
  "buckets_skipped_claimed",
  // Object-prefix groups with no nameable prefix (CompactionResult).
  "object_prefix_unresolvable",
  "violations",
]);

const DECIMAL_INT_RE = /^-?\d+$/;

/**
 * Wire fields whose NUMBER values are carried as their exact raw token —
 * whatever numeric shape they are, not just int64s. The decoded bounds
 * of GET .../files/{fileId}/stats are polymorphic (long, uint64 and
 * decimal exceed 2^53; decimal carries a scale the double would erase;
 * -0.0 has a sign), so the token IS the value for display. Booleans and
 * strings under these names pass through untouched. Distinct from
 * INT64_FIELDS: these are not int64-typed in the spec, and the commit
 * REQUEST reuses the names for base64 strings (never parsed here — this
 * reviver only ever sees responses).
 */
const RAW_NUMBER_FIELDS = new Set(["lower_bound", "upper_bound"]);

type ReviverContext = { source?: string };

/**
 * Whether JSON.parse exposes the raw source text to the reviver
 * (https://github.com/tc39/proposal-json-parse-with-source; Node >= 21 and
 * evergreen browsers). Without it we fall back to String(value), which is
 * exact up to 2^53 — i.e. no worse than plain JSON.parse ever was.
 */
const HAS_RAW_SOURCE: boolean = (() => {
  let source: unknown;
  JSON.parse("7", (_key: string, value: unknown, ctx?: ReviverContext) => {
    source = ctx?.source;
    return value;
  });
  return source === "7";
})();

/**
 * JSON.parse that returns every int64-typed field as its exact decimal
 * string. Non-int64 fields (int32 ordinals, booleans, strings, …) come back
 * unchanged; an int64 field already delivered as a string passes through.
 */
export function parseInt64Json(text: string): unknown {
  return JSON.parse(
    text,
    (key: string, value: unknown, ctx?: ReviverContext) => {
      if (typeof value === "number" && INT64_FIELDS.has(key)) {
        const source = ctx?.source;
        if (source !== undefined && DECIMAL_INT_RE.test(source)) return source;
        return String(value);
      }
      if (typeof value === "number" && RAW_NUMBER_FIELDS.has(key)) {
        // Any numeric token, verbatim (decimals and exponents included);
        // String(value) is the sub-2^53 fallback where the raw source
        // API is unavailable.
        return ctx?.source ?? String(value);
      }
      return value;
    },
  );
}

export { HAS_RAW_SOURCE };

/** True iff s is a plain non-negative decimal integer (a valid id/count). */
export function isInt64String(s: string): boolean {
  return /^\d+$/.test(s);
}

/** Numeric ordering for int64 decimal strings. */
export function compareInt64(a: string, b: string): number {
  const av = BigInt(a);
  const bv = BigInt(b);
  return av < bv ? -1 : av > bv ? 1 : 0;
}

/** Exact int64 addition on decimal strings. */
export function addInt64(a: string, n: number | bigint): string {
  return (BigInt(a) + BigInt(n)).toString();
}
