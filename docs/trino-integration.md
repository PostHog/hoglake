# Trino integration — reads now, writes without a redesign later

Compute is moving out to Trino, so Trino is the facade's first and most
important consumer — and eventually a producer. This doc covers what
the v1 design does to make reads excellent and to keep the write door
open without reversing the read-only-facade decision.

Companions: [README.md](../README.md) (decisions),
[iceberg-federation.md](iceberg-federation.md) (the facade's design
obligations — all of which are prerequisites here).

## 0. Native connector read contract (interim, until the facade lands)

The native connector lives in `PostHog/trino` (`plugin/trino-hoglake`);
`server/trino/` retains the server integration tests. Its read contract is:

- **One query, one snapshot.** `getTableHandle` resolves the catalog
  head once and pins snapshot id, `table_uuid`, and the column list
  into the handle; later metadata calls serve from the handle and
  split planning scans at the pinned snapshot. Concurrent commits —
  including DROP+CREATE incarnation changes — can never rebind an
  in-flight query: it reads the analyzed incarnation's consistent data
  or fails typed.
- **Typed failures.** Control-plane unreachability/5xx are EXTERNAL
  (`HOGLAKE_CATALOG_UNAVAILABLE`); a 410 below the expiry floor is
  `HOGLAKE_SNAPSHOT_EXPIRED` ("snapshot expired during query" — the
  expiry invariant's engine-side face: reconcile by re-running, never
  silently skip); vanished tables/schemas are the SPI's typed
  not-founds; a missing configured catalog is a USER_ERROR; malformed
  responses are coded, never bare exceptions.
- **DVs are applied, not refused.** A scan pairing a data file with a
  live deletion vector produces a split carrying that vector's path;
  the page source reads the puffin `deletion-vector-v1` object and
  drops the positions it marks, so deleted rows reach no result,
  aggregate, filter, or join. Unfiltered `count(*)` answers from
  catalog metadata (`record_count` minus `delete_count`) but still
  reads and validates the vector first. Planning checks only that the
  scan's data-file/DV pairing is internally consistent. A vector that
  is missing, corrupt, in another format, inconsistent with the
  catalog's `delete_count`, or naming a different data file fails the
  query — never "no deleted rows". Of those, `server/trino/` asserts
  the last two, the ones that depend on hoglake's own wire fields; the
  rest are the connector's suite to cover.
- **Config fails at load.** `hoglake.uri` validated and
  slash-normalized, empty `hoglake.catalog` rejected, request timeout
  configurable (`hoglake.client.request-timeout`, default 2m).
- **Id-authoritative column binding stays.** The connector binds by
  `PARQUET:field_id`, falling back to name only for files that carry no
  ids; catalog columns absent from the file read as nulls. (The
  fallback is "exact, then case-insensitive" per the class javadoc on
  `HoglakePageSourceProvider` in PostHog/trino — read there, not
  verified here; this harness only exercises the exact-name path.) The
  rename-vs-id-less-files
  hazard that binding creates is closed catalog-side: field ids are a
  registration contract and the server refuses renames while id-less
  files are live.
- **That guard's blind spot is the open work**, not the guard itself.
  `missing_field_ids` is written only by the hydrator's footer read,
  and files registered with inline stats never reach the hydrator, so
  a rename over them is allowed and the renamed column then reads
  NULL. `renameColumnEvadesTheFieldIdGuardViaInlineStats` in the Trino
  harness is that blind spot end to end.

### Verified record counts

**Status: PROPOSED, not implemented.** Nothing below exists on the wire
or in either catalog store yet.

**Problem.** A reader that answers an aggregate from metadata trusts
each scan file's `record_count`, and for `MIN`/`MAX` its column
bounds. The scan response does not say whether the server ever checked
that count against the object, and today it often has not:

- A commit registers a file `provided` when the writer ships column
  stats and `pending` when it does not (`CommitService`). The hydrator
  compares the footer's row count with `record_count` only for
  `pending` files and marks a mismatch `failed` (`FooterHydration`).
- A file registered with client-shipped stats is never claimed and
  never checked (#445). Its `record_count` is the writer's claim.
- Scans return live files in every `stats_state`, `pending` and
  `failed` included.

So `provided` means "footer-checked" for one file and "never read" for
another, and a reader cannot tell which. A metadata answer over such a
file can be wrong, and it is given without opening the object, so a
reader that checks storage access per object would skip that check
too. The connector's unfiltered `count(*)` above has this gap today.

**Proposal.**

- `DataFile` in every scan response (`.../scan`, `.../scan/pages`, the
  served read-session scan, and the scans a mount relays) gains
  `record_count_verified: boolean`. It is true only when the server
  itself established that the object holds `record_count` rows: it read
  the Parquet footer and the counts matched, or it wrote the object.
  Absent means false, so a reader that sees an older server falls back
  to reading the files.
- A footer read verifies only under two conditions that today's
  hydration does not check. The row-group counts are each non-negative
  and summed with overflow detection; `FooterHydration` sums them with
  an unchecked `sumOf`, so huge row groups can wrap to a small total
  that matches `record_count`. And the object's actual length, taken
  from the same read's response, equals the registered
  `file_size_bytes`; `FooterFetch` hands the parser the registered
  length on the ranged path, so an understated registration can land on
  a parseable earlier footer inside a longer object. Either check
  failing leaves the flag false even when the hydration itself
  succeeds: the `provided` flip writes the flag as the result of these
  checks, so a file can be `provided` with `record_count_verified:
  false`.
- A footer read proves that the registration agrees with the object's
  Parquet metadata, not that its data pages decode. The writer supplies
  both, so a matching footer over unreadable pages still verifies. The
  reader rule therefore assumes trustworthy Parquet metadata: a
  metadata answer can report rows that a full read would fail on.
  Compaction outputs carry the same caveat: `ParquetRewriter` and
  `ExternalMergeSort` can append an input's row groups byte for byte
  without decoding them, counting those rows from the input footers. So
  the flag certifies the count, never readable rows; a reader that needs
  readable rows must validate the pages itself.
- The server sets it in statements that already record those facts.
  The hydrator's flip to `provided`, on PostgreSQL and on Hoglite,
  writes it true only when the footer checks above pass, and false
  otherwise. A compaction output also gets true, because
  `CompactionExecutor` refuses to commit unless the rows it wrote equal
  the survivor count it registers, and both backends use that executor.
  That count must itself be overflow-checked: the unsorted
  `ParquetRewriter` path adds appended row groups' counts with an
  unchecked `sumOf`, so a wrapped sum could equal the survivor count.
  An output gets true only when every count that `rowsWritten` adds is
  non-negative and summed with overflow detection.
  The compaction insert sets it true only when the output registers
  `provided`. An output that registers `pending` (the writer returned
  no footer) starts false, and only a hydration that passes the footer
  checks sets it true, in the same update that flips the row to
  `provided`. `markFailed` writes it false.
  So the stored flag is true only on `provided` rows. Those rows never
  go back to `pending` or `failed` (only `/maintenance/rehydrate`
  moves a row back, and only from `failed` to `pending`), and older
  hosts never set the flag. So no rollout order, older
  hydrator, or requeue can expose a stale `true`. Scans still report
  the field as the stored flag and `stats_state = 'provided'`, so a
  row in any other state never scans `true`. The field is false on a writer's registration,
  with or without stats, after any `failed` outcome, and on every row
  that exists before the column does.
- Storage is one `NOT NULL DEFAULT false` column on `hog_data_file`,
  added by a migration with no backfill, so every existing file starts
  unverified until something reads its footer (see the open questions).
- Hoglite has no tenant migrations (`HogliteSchema`: the first schema
  change after release must upgrade existing tenants first). Hoglite
  therefore omits the field, which readers treat as false, until that
  upgrade path exists; then its `files` table gains the same column
  through it.
- Neither the commit routes nor any request body changes. A writer
  cannot set the field; only the server's own footer read or its own
  compaction write sets it.

**Reader rule** (for a connector that adopts it): answer an unfiltered
`count(*)` from metadata only when every file in the pinned scan has
`record_count_verified: true`, and keep the refusals it already has
(any deletion vector it has not validated, any predicate, staged files
or deletes). Otherwise read the files. Validating a deletion vector
includes checking that every position it marks lies in
`[0, record_count)`: the catalog checks only the declared
`delete_count`, never the bitmap, so subtracting the cardinality of a
vector with an out-of-range position would count a row that does not
exist. That bound uses the verified `record_count` and applies to the
metadata shortcut only. On the file-read fallback the reader bounds
positions by the file's physical row count, not the catalog value: an
unverified file with 10 rows registered as 8 can carry a valid
one-entry vector deleting position 8, and the catalog bound would
reject it.
The fallback is the existing file-read path, and this proposal does
not change it. That path has known gaps of its own, which exist
whether or not the flag ships and need separate work: a reader that
uses the registered `file_size_bytes` to locate the footer can reach a
parseable earlier footer when the length is understated; split
planning that ends the last range at the registered length can miss a
row group past it; and on replaceable, unversioned paths a reader that
skips cache validation (the DuckDB client sets
`validate_external_file_cache = false` for these paths) can reuse a
stale footer after a same-length replacement.

- The flag covers the row count only. It says nothing about column
  bounds: a hydrated file under the size floor is `provided` with no
  stats rows, and a deletion vector can remove the row that supplied an
  extremum. `MIN` and `MAX` stay on the file read until a separate
  proof of exact bounds for the surviving rows exists.
- The flag describes the object the server read or wrote. Scans name
  objects by path, without a version, so a reader may use the flag only
  where storage guarantees that the path keeps resolving to the
  verified object for the life of the snapshot (no writer can put a new
  version or a delete marker at that key), or where the scan pins the
  exact object version the server verified and storage retains that
  version for the life of the snapshot (no lifecycle rule can expire
  it while a snapshot references it). Locking the verified
  version alone is not enough: on a versioned bucket a new version or a
  delete marker can still become current at the same key. Where neither
  holds, such as writers that hold their own storage credentials and
  can replace a key, the reader keeps reading the files.
- The same storage guarantee must also cover direct retrieval: for the
  life of the snapshot, a plain read of each object must succeed without
  a restore step. A lifecycle rule can move a retained object to an
  archive class such as S3 Glacier Flexible Retrieval without changing
  its bytes or version, and a normal `GetObject` then fails with
  `InvalidObjectState` until someone restores it. A count answered from
  metadata would succeed where the file read fails. Where storage allows
  such transitions for objects a snapshot references, the reader keeps
  reading the files.
- The server establishes the count with its own storage access, not
  the caller's. A reader that relies on opening each object to enforce
  the caller's storage permissions must apply an equivalent check to
  every file and deletion vector in the scan before it answers from
  metadata; otherwise skipping the read would answer for objects the
  caller may not open. The served read-session scan already checks
  each returned path against the caller's verified grants.

**Hoglite.** No field until the tenant upgrade path exists (above).
After that, the same column and rule apply. Hoglite has no background
hydrator loop, so its files are verified only by the bounded sweep that
`/maintenance/rehydrate` runs and by compaction outputs; most Hoglite
files stay unverified and readers keep reading them.

**Scale.** The field is written inside statements that already update
the file row: no extra statement, lock, or object read on the commit
path. Scans read one more column from rows they already fetch.
On the reader, nothing gets faster at first. With no backfill, every
existing file is unverified, and the rule needs every file in a scan
to be verified, so one fresh client-stats registration sends an
otherwise verified scan back to opening every file. Before the
connector gate is turned on, measure object opens for a representative
mixed scan.

**Checklist.**

- [ ] Migration on PostgreSQL, with `server/schema.sql` and the
  `hog_data_file` entry in `HogSchemaColumns` updated to match (CI
  compares the live schema with both); the column in its scan queries,
  including the served stream scan (`MountReadService.scopedScan`),
  which has its own projection and mapper. The
  mount relay needs no change: `MountHostClient` streams scan responses
  and rewrites no field of them, so the new field passes through (the
  wire test below checks it).
- [ ] Hoglite: a tenant upgrade path first, then the column through it.
- [ ] Footer verification: overflow-checked, non-negative row-group sum;
  that sum equals the footer's file-level `FileMetaData.num_rows`; the
  object's actual length from the read response equals
  `file_size_bytes`.
- [ ] Set it in the hydrator's `provided` flip from the footer checks'
  result and in the compaction output's insert; clear it in
  `markFailed`.
- [ ] `DataFile.record_count_verified` in `openapi/hoglake.yaml`, the
  pyhoglake model, and the DuckDB client's wire struct. Only scan
  responses carry it. Other responses that reuse the `DataFile` schema
  (change plans, manifest exports, partition file lookups) omit it, so
  no mapper that skips the column can report a default `false` for a
  verified file.
- [ ] The Trino connector: decode the field from scan responses and
  gate its metadata count path on the reader rule. Until a connector
  image carries both, the server field alone leaves the connector's
  current catalog-count path in place. Run the reader tests against a
  connector image that includes the change.
- [ ] Stored-value tests: a client-stats registration scans `false`;
  a hydrated `pending` file scans `true`; a footer-count mismatch scans
  `false` (`failed`); a compaction output that registers `provided` scans `true`;
  one that registers `pending` scans `false` until a hydration that
  passes the footer checks flips it, then `true`; a requeued `failed`
  row scans `false` while `pending` and until such a hydration; an older row
  scans `false`; a pending compaction output whose hydration fails
  scans `false`; an understated `file_size_bytes` that lands on a
  parseable earlier footer scans `false`;
  a footer whose row-group sum matches `record_count` but whose
  `FileMetaData.num_rows` differs scans `false`; row groups whose counts
  overflow to `record_count` scan `false`; a negative row-group count
  that cancels part of a positive one, so the sum matches
  `record_count` without overflowing, scans `false`; for both the
  overflow and the negative row-group count, a hydration that otherwise
  succeeds scans `provided` with the flag `false`; a row whose stored flag is `true` scans `false` in any state but `provided`; a compaction whose appended row-group counts overflow to the
  survivor count does not mark its output `true`.
- [ ] Reader tests: a scan with one `true` file and one explicit
  `false` file whose registered count differs from its Parquet row
  count reads the files, and `count(*)` returns the physical total;
  the same check where the `true` and `false` files are two live
  registrations of one Parquet object, with a wrong registered count on
  the `false` copy, reads the files and counts the physical rows once
  per registration; an
  all-`true` scan over a file whose physical row count equals its
  verified `record_count`, with an otherwise valid deletion vector
  whose largest position equals `record_count`, reads the files and
  `count(*)` fails with an invalid deletion-vector error; an unverified file
  with 10 Parquet rows registered as 8, with a one-entry deletion vector
  at position 8, reads the file and `count(*)` returns 9; an all-`true`
  scan answers from
  metadata; an all-`true` scan with a valid, nonempty deletion vector
  returns the survivor count, reads the vector, and opens no Parquet
  file; an all-`true` scan with an in-range deletion vector whose
  cardinality differs from its declared `delete_count` makes `count(*)`
  fail with a cardinality mismatch; an all-`true` scan over replaceable, unversioned paths
  reads the files; an all-`true` scan where storage may move referenced
  objects to an archive class that needs a restore reads the files; an
  all-`true` scan with one object the caller cannot open fails with an
  access error.
- [ ] Wire tests: the field on `.../scan`, `.../scan/pages` and the
  served read-session scan, for both an imported table and a published
  stream table (a verified stream file scans `true`); a mount relaying to a new host passes it
  through, and a relay to an old host omits it. A reader given the
  omitted field reads the files. A verified file scans `true`, and the
  same file omits the field in a partition file lookup, since both
  responses go through the shared `DataFile` mapper.

**Open questions.**

- How do files registered with client-shipped stats become verified:
  never, the hydrator also claims them (a footer read per file on a
  path that today reads none), or a footer read on commit? The first
  keeps today's cost and leaves those files on the scan path.
- What proves exact bounds for `MIN`/`MAX`? Footer-derived stats are
  per-file and ignore deletion vectors, so a bounds flag alone is not
  enough; a reader would also need survivor-exact bounds or no live
  deletion vector on the files that supply the extremum.
- Should a `failed` file that `/maintenance/rehydrate` requeues keep
  `false` until its next successful read? This proposal says yes.
- Should the server record the object version ID it verified and
  return it with the flag, so a reader on versioned storage can pin the
  read to the verified object instead of falling back? A version ID
  selects that object even after the key is replaced. An ETag cannot:
  it only lets a conditional request detect that the key's current
  object differs, so a reader that answers from metadata without any
  storage request cannot use a returned ETag to meet the object
  identity rule.

## 1. Reads: everything rides the Iceberg connector

Today the native connector (§0) is the read path. Once the facade
exists, no custom Trino plugin: Trino's stock Iceberg connector pointed at the
hoglake REST facade gets: snapshot isolation, time travel
(`FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` map to our snapshots),
partition + min/max pruning (as good as our manifests — hence the
typed-bounds obligation), and credential vending (the REST spec's
vended-credentials flow, which the AuthN/Z section already plans for —
Trino workers get scoped, short-lived object-store credentials per
table instead of bucket-wide keys).

Read-quality obligations beyond the federation doc:

- **Manifest quality is query performance.** Trino's planning cost and
  split pruning depend directly on manifest granularity and bound
  tightness. Deferred-stats (`pending`) files appear with null bounds
  and are never pruned — fine for correctness, but a table that lives
  mostly-pending will plan poorly in Trino; the hydrator's SLO is
  effectively a Trino-performance SLO.
- **Predictable snapshot pointers.** Trino caches table metadata;
  the facade must serve stable `metadata.json` locations per snapshot
  and a cheap current-pointer lookup, or planning latency eats the
  gains.
- **Type semantics parity.** TIMESTAMPTZ vs TIMESTAMP behavior,
  decimal scale/precision, and UTF-8 collation expectations should be
  validated against Trino's Iceberg type mapping in the phase-4
  milestone ("Trino reads a hoglake table") with a conformance test
  table containing every supported type.

## 2. Writes: design the commit endpoint so the adapter is a translation

The decision stands: v1 facade is read-only, all writes through
hoglake's API. But "Trino as a read/write source" stays reachable
because of two v1 choices:

**2a. The commit shapes are deliberately isomorphic.** An Iceberg REST
commit is *requirements + updates*: assert the snapshot state the
writer built against, append a new snapshot registering new files. The
hoglake commit is: declare the read snapshot, register files with
stats, server runs OCC. Same shape. Keep it that way — specifically:

- The registration API's stats payload is **Iceberg-`Metrics`-shaped**
  (value/null/nan counts, typed bounds, split offsets). Then a
  manifest entry from a Trino write *is* a valid hoglake registration
  with zero transformation.
- Map hoglake OCC conflicts to the Iceberg REST error contract
  (409/`CommitFailedException`) — Trino already retries those
  correctly. Our typed conflicts (README, commit-serialization
  refinements) make this mapping honest rather than string-matched.

**2b. The universal-producer invariant.** Adopt as a design rule:

> Any Iceberg-conformant parquet file is a valid hoglake data file.

Trino's Iceberg writer already embeds field IDs and produces
footer stats. If hoglake requires nothing beyond conformance — no
bespoke footer fields, encryption optional, no writer-side catalog
calls during the write — then Trino, Spark, and anything else that
writes correct Iceberg parquet is a valid *producer*, and enabling
writes is flipping on an adapter, not teaching engines about hoglake.

**2c. Scope external writes to append-only.** Server-side row-id range
assignment works identically for Trino-written files (they register
like any others and get ranges at commit). What does NOT translate:
Trino's delete/update strategies — copy-on-write rewrites and its own
position-delete emission — collide with the row-lineage guarantee
(rewritten files would need server-side rowid remapping Trino knows
nothing about). So the reachable end-state is:

| Operation from Trino | Status |
|---|---|
| SELECT (incl. time travel) | v1, via facade |
| INSERT / CTAS | reachable via REST adapter — append commit, no lineage hazard |
| DELETE / UPDATE / MERGE | not planned — hoglake-native only, lineage-preserving |

Append-only is also the actual requirement for moved-out compute:
transformation jobs write new tables/partitions; row-level mutation
stays with the CDC machinery that understands lineage.

## 3. Operational seams

- **Admission applies to adapter writes too.** A Trino CTAS
  registering 10K files is a maintenance-sized commit; it goes through
  the same commit-admission and fair-queuing as everything else, and
  gets the same explicit backpressure (which Trino surfaces as
  retryable commit failure).
- **Audit**: adapter commits carry the Trino principal through
  credential vending, so the audit log attributes engine writes to a
  real actor, not "the trino service account did something."
- **Conformance testing**: phase 4 grows a two-way suite — hoglake
  writes / Trino reads (v1 gate), and Trino writes-via-adapter /
  hoglake + Trino read-back (gate for enabling 2b in anger).

### Guarded table lifecycle

The `guarded-table-lifecycle-v1` catalog capability advertises an
`expected_table_uuid` query parameter on table DELETE and POST `/alter`, and
POST `/truncate` (where the UUID is required). The guard is checked after name
resolution under the catalog commit lock; a mismatch returns 409. Existing
clients that omit the optional guard on DELETE/alter retain their old behavior.
DuckDB and the console need no lifecycle-request changes; they do not
acquire the guarded guarantee until they send the UUID. Truncate is available
through REST and the paired Trino connector change.

Same-namespace rename preserves identity, files, schema and retained history.
Truncate ends live data-file and deletion-vector visibility in one snapshot,
without recreating the table or changing its UUID, schema, partition/sort specs,
properties or row-id allocator. DROP and TRUNCATE perform no object-storage
removal; normal retention/expiry/cleanup policy still applies later.

Truncate records `table_altered` as the existing DDL conflict barrier and
`table_deleted_from` for change tracking. An INSERT committed before truncate
is cleared. A snapshot-based INSERT planned before truncate but committed after
it conflicts; a fresh INSERT can commit normally. Legacy blind appends follow
catalog commit order. A committed append's durable receipt can still be replayed
after rename, truncate or drop without appending again or resurrecting a table.

Lifecycle requests have no durable operation receipt. A lost response, malformed
success response or server failure can leave the outcome unknown. Do not retry
these operations automatically or infer their outcome from a reused name.
In particular, replaying TRUNCATE could erase intervening INSERTs. Inspect table
identity and snapshot history before deciding on a new SQL operation. Append
receipt recovery does not confer lifecycle idempotency.

Deploy the server capability before enabling the paired Trino connector, which
refuses lifecycle SQL on servers without it. Cross-schema rename remains unsupported.


Changefeed windows `(from_snapshot, to_snapshot]` crossing TRUNCATE return
HTTP 409 `reconciliation_required`: ending old files creates no new deletion
vector, so returning an empty append plan would silently lose the deletion.
The guard uses the paired `table_altered`/`table_deleted_from` snapshot records
for the resolved table identity. Historical windows ending before truncate and
windows starting at or after it remain available. A consumer must reconcile its
destination from a full snapshot before explicitly advancing to that snapshot;
this is not an instruction to skip the rejected window. Pyhoglake exposes a
non-retryable `ReconciliationRequiredError`; both Hedgerow modes halt without
checkpointing the rejected window. Older clients receive an HTTP error rather
than an apparently successful empty plan. DuckDB and the console do not gain
new changefeed behavior; any caller of `/changes` must honor this refusal.
Ship the updated pyhoglake package with the updated Hedgerow package; the server
refusal also protects older consumers, which receive a permanent HTTP error.

### Atomic table replacement

`atomic-table-replacement-v1` extends prepared table creation with an optional
`replacement` guard: `expected_table_uuid` (null for an absent target) and
`read_snapshot`. Normal prepared creation remains unchanged. Deploy the server
capability before enabling connector replacement; finish the server rollout
before using it, since replacement receipts use durable definition version 3
and older servers refuse that version.

The connector supports empty `CREATE OR REPLACE TABLE` and replacement CTAS
for its supported definitions, including CTAS reading the old target. It captures
the target identity and snapshot during planning. Preparation and upload leave
the original visible; publication checks the guard under the catalog lock and
retires the old incarnation while publishing the new definition, UUID, and files
at one snapshot. Retained snapshots can still read the old incarnation.

Any recorded target change after the guarded snapshot (including INSERT, rename,
drop, truncate, and replacement) rejects publication. Compaction is the one
exception: it rewrites which files back a table and never which rows are visible
in it, so it cannot invalidate anything a replacement read, and the incarnation
being retired has all its files end-snapshotted anyway. Counting it made a
CREATE OR REPLACE of a continuously compacted table impossible to land, because
the rejection is durable. Unrelated table changes do not conflict. An absent target uses normal creation semantics and must
still be absent at publication. A guard overtaken by retention rejects publication.
Stale identified writers cannot append into the replacement. Replaying a committed
old INSERT or creation operation returns its original receipt without republishing.

Abort or a failed publication transaction leaves the old table intact. Lost
publication responses use the existing durable creation receipt; uncertain outcomes
never authorize upload deletion. Objects from retired incarnations remain subject
to normal retention and cleanup, with no immediate storage deletion.

Changefeed windows crossing replacement return `reconciliation_required`, including
at the retention boundary. Consumers must reconcile against a full snapshot and
start from the new UUID/snapshot; the transition is not an append-only change set.
The REST addition is opt-in: Python and DuckDB clients keep their existing creation
behavior, while Hedgerow must reconcile identity changes. The console's existing
history and dropped-incarnation views remain applicable.

## Guarded SQL schema evolution

The Trino connector's schema-evolution slice requires `guarded-schema-evolution-v1`;
roll out the server to every replica first. Namespace responses now include the
stable `namespace_id`. Optional `expected_namespace_id` on namespace deletion
rejects name reuse under the catalog lock. Optional `read_snapshot` on `/alter`,
paired with `expected_table_uuid`, rejects intervening table DDL and expired
conflict history. Ordinary appends and changes to other tables do not conflict.
Prepared replacement already checks target changes and namespace identity: an
alteration committed first rejects replacement, and replacement committed first
rejects an alteration using the old UUID.

ADD COLUMN now shares RENAME COLUMN's refusal of live id-less files: those the
hydrator's footer read has flagged `missing_field_ids`. A file with pending or
failed hydration is trusted (#445) and does not block either.
Without IDs, an old file can contain a name being added (including DROP + ADD),
and name-based readers could expose those old values under the new field ID.
Rewrite (compact) or retire blocking files first. All clients using `/alter`
(including Python, DuckDB and the console) receive `idless_files_present` for
this unsafe case. Existing requests otherwise retain their semantics; the new
guards are optional for legacy callers. Namespace identity is additive response
metadata, which existing consumers may ignore. No mutation replay is introduced.

Trino exposes nullable top-level ADD COLUMN, RENAME COLUMN, DROP COLUMN, CREATE
SCHEMA and empty DROP SCHEMA. SQL type changes expose the existing signed integer
widening and float-to-double promotion policy, preserving field IDs. No cascade or
SQL nested evolution is added by those operations.

### Recursive Trino writes

`recursive-write-schema-v1` advertises the existing recursive column-definition,
materialized child-ID, and native scalar contracts to the Trino writer. Deploy
this capability to every server replica before the new connector. Older clients
may ignore the additive capability; no existing request or durable receipt changes.
Python remains the reference for these types and uses the same file encodings.
Hedgerow and the console retain their existing type support. DuckDB clients keep
their existing named refusals for scalar/variant types they do not recognize;
this change does not make those clients capable of reading them.

Trino writes ARRAY/MAP/named ROW with IDs on every catalog node, required map keys,
and preserved nested nullability. It writes signed narrow integers, nanosecond
timestamps within int64 range, and native VARIANT, shredded as a column's
`type_params.shredding` declares (below). Existing unsigned
columns use wider signed SQL types or DECIMAL(20,0) for uint64, while preserving
native physical encodings. uint64 retains the documented Iceberg-facade file
limitation; Trino's native connector converts the unsigned bits explicitly.
Existing JSON columns are exposed as validated, unchanged VARCHAR text, and
second/millisecond timestamp columns reject finer values. New SQL declarations
use canonical signed/string types. TIME and zoned timestamp precision above six,
CHAR, and SQL nested type evolution remain refused. Field-ID-keyed statistics are
populated by the existing hydrator, with no new metadata-store representation.

### Partitioned Trino creation and writes

`atomic-partitioned-table-creation-v1` adds the guarded preparation endpoint
`PUT /table-creations/{operation}/partitioned` with nonempty `partition_fields`.
Sources use the deterministic depth-first initial field IDs. The definition,
partition spec and initial files publish in one snapshot; mismatched values
roll back publication. Status/commit/abort keep their ordinary paths. The
ordinary preparation endpoint refuses nonempty partition fields. Deploy all
server replicas before the connector: older replicas return 404 for preparation
or refuse version-4 durable receipts, never silently create an unpartitioned table.
Unpartitioned receipts retain their existing lowest-capable format.

Existing Python, DuckDB, webui and hedgerow requests are unchanged. Other writers
continue using the same partition-value strings and transform allowlists. The
Trino connector supports scalar and struct-leaf partition sources, emits null
partition values as JSON null, and refuses unsupported transforms (including
truncate and legacy hour(date)). No background production job is activated.

### Sorted Trino creation and writes

`atomic-sorted-table-creation-v1` adds `PUT /table-creations/{operation}/sorted`.
It requires nonempty `sort_fields` and also accepts initial `partition_fields`.
Both specs use the initial depth-first field IDs and publish with initial files
in one snapshot. Ordinary and partition-only preparation refuse sort fields;
old replicas return 404 for the sorted endpoint. Durable sorted definitions use
version 5; other definitions retain their prior lowest-capable format.
All definition validation precedes publication mutations, including replacement.

The connector uses Trino's PageSorter on logical values before unsigned physical
conversion. Each bounded sorted run closes its files. Sorting is per file and
composes with partition routing and row-changing SQL. This adds writer CPU and
bounded buffering; it does not promise global table ordering or sorting of
historical files. Existing consumers' wire fields and requests are unchanged.

### Comments and custom properties

`COMMENT ON TABLE`, `COMMENT ON COLUMN`, CREATE column/table comments, and
`extra_properties = MAP(ARRAY['owner.team'], ARRAY['analytics'])` persist in the
catalog. `ALTER TABLE ... SET PROPERTIES extra_properties = ...` replaces the
whole custom map; `DEFAULT` clears it. These are inert annotations, not storage
configuration. Other table properties cannot be altered through this SQL surface.

Metadata edits use the existing guarded DDL transaction and mint a new snapshot;
concurrent stale schema-based writers conflict even when only an annotation changed.
No Parquet rewrite is needed. Comments and properties follow snapshot visibility. Rename and type promotion
preserve comments and stable field IDs; replacement receives only its new
metadata. SQL metadata and SHOW CREATE return the persisted values. Comment NULL
removes the value; an empty string is a distinct comment. Comments allow at most
16,384 UTF-16 code units. Custom maps allow 100 string pairs, keys matching
`[a-z][a-z0-9_.-]{0,127}`, and values of at most 4,096 UTF-16 code units. NUL is
refused. `hoglake.`/`trino.` prefixes and `partitioning`, `sorted_by`, `location`,
`format`, `comment` keys are reserved to avoid implied configuration behavior.

The additive V11 migration landed in 1.x and is applied in every environment;
a mixed-version fleet below it, or a downgrade after metadata use, is not
supported — old server DDL can rewrite a version without preserving new metadata
fields. The connector
requires `versioned-table-metadata-v1`; atomic creation uses `/metadata` and
receipt version 6 only when metadata is present. Old replicas reject that endpoint
or receipt. Metadata ALTER operation names (including `add_column_with_metadata`)
are distinct so old replicas cannot acknowledge and silently drop annotations.
Existing no-metadata receipts retain their earlier encodings. Python, DuckDB,
hedgerow and console consumers can ignore the additive response fields; this change
does not add metadata editing to their UIs or synthesize Iceberg properties.


### Shredded VARIANT declarations

A top-level `variant` column may declare in `type_params.shredding` the shredded
layout the connector gives it in the files it writes: which object fields and
array elements get Parquet columns of their own, and the Variant type of each
(`ColumnDef.type_params` in the spec has the grammar). Reads use each file's own
layout, so a declaration changes no read and no file already written.

The server checks a declaration wherever a column is defined: table creation,
`add_column`, and two-phase creation, whose receipt is checked again when it is
published (one stored by an older replica becomes `rejected` with
`definition_invalid`). The rules are the connector's own
(`HoglakeVariantShredding`), which it still checks on every write, so a
declaration it cannot write is a 422 when it is declared instead of a failure of
every later INSERT. A declaration on a variant nested in a struct, list or map is
refused, since the connector shreds only top-level columns, and so is a
`shredding` key on a column of another type or any other key on a variant.
A field name has no NUL character, which JSONB cannot hold, and no unpaired
surrogate, which UTF-8 cannot encode, so the catalog stores it as declared. Two
limits keep the footer of every data file within the 15 MB the connector reads:
a declaration has at most 1000 fields and arrays, counted together, since each
gives every data file columns of its own, and the names on the way to a field
are at most 1024 bytes of UTF-8, since the footer repeats them once for each
column below them.

Trino SQL declares a layout with the connector's `shredding` column property, in
`CREATE TABLE` and `ALTER TABLE ... ADD COLUMN`; other clients declare one through
the REST API. After the column exists, the alter op `set_variant_shredding`
(`name`, `shredding`; capability `mutable-variant-shredding-v1`) replaces the
declaration, or clears it with `shredding: null`, under the same rules; the
connector has no SQL for it yet, so it is issued through the REST API or
pyhoglake's `ops.set_variant_shredding`. The declaration is a writer's and
compaction's target, not a rule the catalog holds files to: existing files keep
the layout their footers record and keep reading, the connector (which reads the
column's declaration on each write) lays out files it writes after the change in
the new layout, and compaction copies each file's leaves in that file's own
layout, grouping inputs by layout with the declared one preferred, so files in an
older layout compact among themselves. A changed declaration is a DDL snapshot,
so a writer whose `read_snapshot` predates it is refused
`ddl_since_read_snapshot` and re-reads the column; re-applying the declaration
the column already has (compared as JSON values) is a no-op that mints no
snapshot and refuses nobody.

pyhoglake declares a layout too, with `variant.variant_field` in a `create_table`
schema or `ops.add_column(..., "variant", shredding=...)`, and checks it locally
against the same rules (a shared vector file keeps its copy of them in step with
the server's), leaving to the server the few case collisions it cannot decide as
the JDK does (around `Σ`, or past its Unicode data). It writes VARIANT values
from Arrow (`Table.append`, `Table.prepare_append_tables`) and honours the
declaration, writing the connector's layout for it: JSON text encoded with exact
numbers and the connector's same-class shredding rule, the group annotated
VARIANT(1) and each file's layout checked against the declaration before upload.
A read-back of those files through the connector is not yet in the harness. It
reads a stored declaration as an ordinary `type_params` map; the console does not
show `type_params`. DuckDB clients refuse VARIANT at bind (#87) and read only
decimal parameters. Hedgerow compares `type_params` exactly, so it refuses a
destination variant that has a declaration as a schema mismatch; it writes
through DuckDB, which honours no declaration. Compaction skips every table with a
VARIANT column (#70) unless the server sets `HOGLAKE_COMPACTION_VARIANT`. With it,
compaction copies each VARIANT's storage as it is, rewriting a group's files per
layout: files in the declared layout (the connector's, and pyhoglake's) together,
files sharing any other layout together, each output in its inputs' layout. A file
DuckDB wrote is left uncompacted on its own: the connector reads a DuckDB file's
top-level Variant null as SQL NULL by its `created_by`, which a compacted file does
not keep.
A read-back of compacted variant files (parquet-mr's `created_by`, `TIME_MICROS`
beside time leaves) through the connector is not yet in the harness either.

### Reclaiming abandoned Trino uploads

With `claimed-uploads-v1`, Trino claims each Parquet or deletion-vector path before
PUT. The server creates unique paths, records the statement owner, and leases them
for 24 hours. Writers renew the owner's active leases while writing (at five-minute
intervals) and before handing off/publishing. Active claims, committed files, and
all retained historical data/DV references protect objects. Publication settles
claims in the same catalog transaction as files and the permanent commit receipt.
A lost response therefore cannot authorize deletion of a successful publication.
Existing immutable objects with retained references can still be referenced by
another commit; registered paths without retained references cannot be revived.

An explicit `POST /v1/catalogs/{catalog}/uploads/schedule-expired?limit=1000` fences
expired leases and queues abandoned paths, and returns how many it fenced. It does
not run in a new background job and does not enable production cleanup. The
existing cleanup drain still checks retained references off any catalog lock, as
a claimed work queue (V21), before physical deletion.

Claim transitions do NOT take that lock. A writer claims one upload per output
file, so taking the catalog's write-throughput bottleneck once per file bought
nothing: paths are server-generated random UUIDs and the claim insert is
idempotent. Renewal, abort and the expiry sweep serialize on the claim ROW
instead — each re-checks the claim's state in its own `WHERE`, which Postgres
re-evaluates after any row-lock wait, and publication takes the claim rows
`FOR UPDATE` inside the commit transaction. The ordering guarantees are
unchanged: a renewal that commits first beats the sweep, a publication that
commits first cannot be fenced afterwards, and once expiry wins a late commit
fails even after removal-ledger pruning. Each fence is its own short transaction,
so a publication never waits on a whole sweep while holding the commit lock.

Abandoned tombstones are retained permanently, and later explicit sweeps revisit
them because an in-flight PUT may finish after an earlier DELETE — but a
tombstone rests for the drained-ledger retention between offers rather than being
re-offered on every call, so sweep cost does not grow with the catalog's whole
upload history. A path that any data or deletion-vector file row still references
is never queued at all. Selection rotates through bounded batches. Unclaimed
historical or foreign objects are never inferred to be garbage from their age or
a bucket listing.

This adds one durable row and claim request per output file, occasional owner-wide
renewals, and permanent fencing metadata. A paused writer exceeding its lease may
fail if an operator reclaims it; it must retry with fresh paths. Unfinished worker
aborts fence only their own paths; workers never directly delete claimed files.
Uploads handed to the coordinator remain protected until publication or lease
expiry. Claim support landed with V12 in 1.x and is applied in every
environment; mixed-version fleets below it are unsupported.
Claimed publication uses dedicated endpoints so old replicas refuse it. Older
servers retain legacy writes without this reclamation guarantee. Python, DuckDB,
hedgerow and the console can continue their existing paths; they do not claim or
schedule uploads in this feature. No object-store listing permissions are added.
