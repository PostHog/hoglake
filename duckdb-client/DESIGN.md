# hoglake DuckDB client extension — design

Target: feature parity with the DuckLake DuckDB extension, speaking
hoglake's REST wire contract (`server/src/main/resources/openapi/
hoglake.yaml`) instead of DuckLake's SQL-catalog protocol. Long-term:
submission as an official DuckDB community extension.

This design began as a read-only sketch and grew to cover writes; the
DuckLake SQL-surface survey it was originally checked against has since
been retired (see the doc index in [AGENTS.md](../AGENTS.md)).

## Architecture

The DuckLake extension's shape with the metadata layer swapped: its
`storage/` (catalog, table entries, transaction, scan, insert, delete)
maps over conceptually; its `metadata_manager/` (SQL against a metadata
database) is replaced by one typed REST client. Everything downstream
of the file list is stock DuckDB machinery — parquet reader/writer,
httpfs S3 filesystem, filter pushdown.

```
duckdb-client/
├── Makefile                    # extension-ci-tools duckdb_extension.Makefile
├── CMakeLists.txt
├── extension_config.cmake      # loads hoglake + parquet/httpfs/json for tests
├── vcpkg.json                  # roaring (deletion vectors) — same dep set as ducklake
├── scripts/fetch-deps.sh       # pins duckdb + extension-ci-tools (see "Deps")
├── src/
│   ├── hoglake_extension.cpp   # entry: storage extension + functions + settings
│   ├── include/…               # headers mirror src/ layout; common/hoglake_wire.hpp = wire DTOs
│   ├── common/
│   │   ├── hoglake_types.cpp   # hoglake column types <-> LogicalType
│   │   └── hoglake_parquet_footer.cpp  # a file's top-level field names, from its footer
│   ├── rest/
│   │   └── hoglake_api_client.cpp  # HTTP transport + error taxonomy
│   └── storage/
│       ├── hoglake_storage.cpp       # StorageExtension: ATTACH parsing/options
│       ├── hoglake_catalog.cpp       # duckdb::Catalog impl
│       ├── hoglake_schema_entry.cpp  # namespace -> SchemaCatalogEntry
│       ├── hoglake_table_entry.cpp   # table at pinned snapshot; ALTER dispatch
│       ├── hoglake_transaction.cpp   # snapshot pinning; buffered writes; commit
│       ├── hoglake_transaction_manager.cpp
│       ├── hoglake_scan.cpp          # parquet_scan clone + hoglake MultiFileList
│       ├── hoglake_multi_file_list.cpp
│       ├── hoglake_insert.cpp        # parquet write w/ field ids + footer stats
│       ├── hoglake_delete.cpp        # M4: DV build + registration
│       └── hoglake_puffin.cpp        # puffin deletion-vector-v1 read/write (roaring)
│   └── functions/
│       └── hoglake_metadata_functions.cpp  # snapshots/table_info/current_snapshot + compact/expire/cleanup passthroughs
└── test/sql/…                  # sqllogictests (live dev server + MinIO)
```

## Wire client

**Decision: DuckDB's vendored cpp-httplib (`duckdb/third_party/httplib`)
+ DuckDB's vendored yyjson (`duckdb_yyjson`).** Zero new dependencies;
both already ship in every DuckDB build and are what other in-tree
consumers use. Rejected alternatives:

- *Reuse httpfs's HTTP stack*: not a public cross-extension API;
  couples us to httpfs internals and load order.
- *vcpkg curl/cpr*: real dependency weight and TLS bootstrapping pain
  in the community-extension build matrix, for what is a handful of
  small JSON calls.

TLS: cpp-httplib supports `https://` when compiled with
`CPPHTTPLIB_OPENSSL_SUPPORT`; v1 targets the plaintext dev/in-cluster
endpoint, and the OpenSSL vcpkg feature is a flip documented as a
follow-up (community CI builds openssl for httpfs already). Auth is
ATTACH options (#472): a static `TOKEN`, or `TOKEN_URL` + `CLIENT_ID` +
`CLIENT_SECRET` (+ `AUDIENCE`) for RFC 6749 client credentials (a
plaintext-HTTP `TOKEN_URL` only, for the same TLS reason).

Error taxonomy (mirrors pyhoglake `errors.py`): 404 not-found, 409
conflict (commit conflicts retryable; `"the table was recreated"` in
the ApiError text marks the incarnation-guard refusal — never retried;
the server now sends the typed code `table_recreated`, so the text grep
is a fallback for an older server and switching to the code is client
work),
410 expired (below the expiry floor; surfaced with the floor detail),
422 validation (never retried), 503 `commit_queue_timeout` /
`backend_unavailable` / `commit_outcome_unknown` (retryable; honors
`Retry-After`). When the catalog advertises `idempotent-append-v1`
every commit carries an `idempotency_key` minted once and fixed across
its retries, so a retry of a commit the server did publish —
`commit_outcome_unknown` is Hoglite's lost acknowledgement — replays
the receipt instead of registering the files a second time. A commit
whose acknowledgement is lost in transport (connection reset, the
commit read timeout, a proxy's 502/504) is the same case and retries
under the same key; the other requests still surface those as
`IOException`. So is a 500 on `/commit`: the server's commit is one
PostgreSQL transaction (`CommitService.commit`, `jdbi.inTransaction`),
and a COMMIT whose acknowledgement the database connection lost is
durable yet raises a driver exception that no arm of `ErrorMapping`
names, so the Throwable catch-all answers 500 `internal_error`; only
Hoglite raises `commit_outcome_unknown`. A 500 is therefore treated as
an unknown outcome, not a definite failure. Without the capability the
server ignores the key, so none is sent and these unknown outcomes are
not retried at all (the definite 503s still are): a blind retry could
register the files twice. "Unknown" is sticky across a commit's
attempts: once any attempt got no definite answer, the terminal error
— whatever the last attempt said — states the commit MAY be durable,
names the key and `GET /commit/receipts/{key}`, and says what that
route guarantees: 200 with the snapshot once the commit published; a
404 is not proof either way (an attempt may still be in flight, and the
server guarantees no time after which one has stopped; receipts are
purged after `HOGLAKE_RECEIPT_RETENTION_SECONDS`), so on a 404 the
table's contents or `hoglake_snapshots` decide before the statement is
re-run. That advice replaces the definite-outcome suffix (a 409's
"start a new transaction and re-run the statement", "retries
exhausted"), so the error gives one instruction: the 409's reason
leads, the advice follows and says the re-run needs a new transaction.
The safe recovery, a retry under the SAME key, is one the extension
cannot run (keys are never caller-chosen), which the error says. A
commit attempt waits `hoglake_commit_timeout_ms` (default 120 s) for
its answer, deliberately above the server's 30 s commit-lock wait so a
queued commit's clean 503 `commit_queue_timeout` is heard rather than
timed out into an unknown outcome; every other request keeps the 30 s
read timeout. The whole loop — attempts and backoff — is bounded by
`hoglake_commit_deadline_ms` (default 300 s, capped at 30 min: half the
server's one-hour floor on `HOGLAKE_RECEIPT_RETENTION_SECONDS`, so a
retry under the key never outlives its receipt and publishes the files
again): without it retried read
timeouts could hold COMMIT for max retries × 120 s (~22 min) against a
hung server. No attempt waits past the deadline (its connect, write, read and
token-mint timeouts are clamped to the time left) and no attempt starts
with less than the server's commit-lock wait plus a margin (35 s, or the
whole `hoglake_commit_timeout_ms` if shorter) left before it; the commit then stops, with the unknown-outcome advice when
an attempt timed out. Only `commit_queue_timeout` and
`backend_unavailable` are definite 503s; any other 503 (a proxy's
untyped one included) is an unknown outcome, retried only under a key.
An attempt that throws before the server answers (a failed token
re-mint) after an earlier unknown outcome still ends with the advice. Retries: commit-loop only, default
max 10 / 100 ms / backoff 1.5, no jitter (DuckLake's numbers), settings
`hoglake_max_retry_count` / `hoglake_retry_wait_ms` /
`hoglake_retry_backoff`.

## ATTACH

```sql
ATTACH 'hoglake:analytics' AS lake (ENDPOINT 'http://localhost:8080');
-- or, with a session default:
SET hoglake_default_endpoint = 'http://localhost:8080';
ATTACH 'hoglake:analytics' AS lake;
```

The attach payload is the **catalog name, never a URI** (an early
design call, confirmed the hard way: a URI
payload trips DuckDB's remote-file detection in
`DatabaseManager::AttachDatabase`, which demands httpfs and bumps the
attach to READ_ONLY before the storage extension ever sees it). The
endpoint comes from the `ENDPOINT` option or the
`hoglake_default_endpoint` setting (`/v1` appended by the client, as in
pyhoglake). Options:

| Option | Meaning |
|---|---|
| `ENDPOINT` | server base URL (alternative to embedding it in the path) |
| `SNAPSHOT_VERSION` / `SNAPSHOT_TIME` | pin the whole attach; forces READ_ONLY; mutually exclusive (DuckLake semantics) |
| `CREATE_IF_NOT_EXISTS` + `DATA_PATH` | create the catalog on attach (maps to POST /catalogs; DATA_PATH must be s3://) |
| `TOKEN` | static bearer token; exclusive with the client-credentials set |
| `TOKEN_URL` + `CLIENT_ID` + `CLIENT_SECRET` (+ `AUDIENCE`) | RFC 6749 client-credentials grant against `TOKEN_URL` |

A `SECRET` of `TYPE hoglake` (endpoint, token) is a TODO: no secret
type is registered; credentials are ATTACH options only. Object-store credentials are DuckDB's ordinary S3 secrets
(httpfs); two credential domains by design.

## Transactions and snapshot pinning

DuckLake's model, reproduced: a `HoglakeTransaction` pins one snapshot
id at first catalog touch (GET `/catalogs/{c}` head; explicit
`snapshot=`/`at_timestamp=` pins override). Every metadata read in the
transaction carries `?snapshot=<pinned>`, giving multi-table-consistent
reads — the property DuckLake got from being inside one Postgres
transaction. Catalog entries (schemas/tables) are cached per
transaction; the caches are guarded by recursive mutexes (parallel
pipeline inits hit them concurrently — DuckDB does not serialize
catalog scans for extensions), entries are retired rather than
destroyed while the transaction lives, and the lock order is
schema-entry lock before transaction lock (ScanSchemas snapshots its
entry list and runs callbacks unlocked to keep the order acyclic).

Writes buffer in the transaction: INSERTs write parquet immediately
(data plane), and file registrations accumulate. On DuckDB COMMIT, one
`POST /catalogs/{c}/commit` ships every buffered `TableAppend` +
`TableDeletes` — multi-statement, multi-table atomicity comes from the
wire contract itself (one CommitRequest = one snapshot). Every append
retains the snapshot of the table entry used to encode its files.
The commit sends the earliest preparation snapshot as `read_snapshot`;
when deletes are present, it also includes the transaction pin in that
minimum. It never refreshes head at commit or advances the snapshot
during a retry. This guards schema and partition-spec changes even when
the server refuses blind partitioned appends.

`409 ddl_since_read_snapshot` and `409 table_recreated` require a new
transaction and a fresh INSERT; replaying prepared files cannot resolve
them. Other 409s also stop unless the server names `commit_conflict`
on an append-only request. That conflict, any 503 and a lost answer
(no response, 500, 502, 504) retry with backoff, using the same request
under the same `idempotency_key`, within `hoglake_commit_deadline_ms`;
a retry of a commit that did land (`commit_outcome_unknown`, a 500 for
a lost database acknowledgement, or an answer lost in transport) is
answered from its receipt. A 409 with deletes never retries: the
deletion vectors must be rebuilt. Long transactions can also fail with
410 when the preparation snapshot expires. ROLLBACK drops the
registrations; uploaded parquet/puffin is
orphaned (cleanup's problem, never the catalog's — the pyhoglake
position).

**One deletion vector per data file per commit.** Deletes buffer
per-(table, data_file_id): each DELETE/UPDATE statement merges the
server-live DV, the positions already buffered by earlier statements
of the same transaction, and its own new positions into one superseding
puffin file, and the registration REPLACES the earlier buffered one.
The server's one-live-DV-per-data-file invariant therefore holds for
any multi-statement DML transaction (`hoglake_txn.test`).

**Read-your-own-DELETES; refuse-after-own-INSERTS.** Every
same-transaction scan merges the transaction's buffered delete
positions into its delete mask (AT-clause reads stay historical), so
a later statement never re-reads a row this transaction already
deleted — without this, DELETE-then-UPDATE resurrected the deleted
row and UPDATE-then-UPDATE doubled the table, silently, at commit.
Uncommitted INSERTS (from INSERT or an earlier UPDATE's rewrites)
remain invisible — and because a later predicate could then silently
miss rewritten rows while reporting a plausible nonzero count
(partial predicate overlap commits sequentially-wrong data), any
DELETE/UPDATE on a table this transaction already inserted or updated
rows into is REFUSED with a clear error. DELETE-then-DELETE and
DELETE-then-UPDATE stay legal (deletes are masked); everything after
an append-producing statement on the same table requires COMMIT
first. Tested in `hoglake_txn.test` (both corruption shapes refused,
the legal orders verified).

**Remote schemas.** A schema is remote exactly when the server says
`"remote": true` for it: in the `GET /namespaces/{ns}` answer the
extension asks once per transaction (for every name on a server that
resolves case; otherwise for a name the listing does not hold, as a `*`
token lists no team schemas), or in its listing entry.
The name's shape never decides. This catalog's snapshot id means nothing
on the remote side, so a remote table never uses the transaction pin. Its
first get-table goes at head, or at the timestamp of an
`AT (TIMESTAMP => ...)` clause or a `SNAPSHOT_TIME` attach, and the
answer's `read_snapshot_id` becomes the entry's travel: every scan of the
table in the transaction sends `snapshot=<that pin>`. A table read twice
uses one pin, two remote tables may be pinned at different moments, and a
new transaction takes new pins. `AT (VERSION => n)` and a
`SNAPSHOT_VERSION` attach name this catalog's history, so a read under
them is refused before any request, and under such an attach the
listings show no tables of a remote schema. A remote answer without
`read_snapshot_id` fails the read, and a table answered `"remote": true`
in a schema classed local fails the query (that read carried this
catalog's snapshot). Remote
schemas are read-only: INSERT, DELETE, UPDATE, ALTER, CREATE TABLE/VIEW and
DROP are refused before any request or upload, so a remote pin never
reaches a commit. `SHOW SCHEMAS` still lists only the listing.

## Transactions and eager DDL

Every hoglake DDL endpoint (create/drop/alter table, create namespace)
is its own server-side commit producing its own snapshot. The extension
executes DDL eagerly at statement time; a subsequent ROLLBACK does not
undo it (DuckLake could hold DDL inside the metadata transaction;
hoglake's service contract cannot, short of a wire change — server
finding 3). Two rules keep this honest instead of quietly broken:

1. **DDL on a table with buffered writes is refused** with a clear
   TransactionException ("COMMIT or ROLLBACK first"). Without the
   refusal, INSERT t; DROP t; COMMIT would abort at commit (append for
   a nonexistent table) with the drop already persisted, and
   DELETE t; ALTER t; COMMIT would always 409 against the
   transaction's own alter. DDL on OTHER tables stays allowed — the
   server's conflict check is table-scoped.
1b. **The mirror order is refused too.** The server's conflict check
   runs whenever the commit carries `read_snapshot` and scans
   `table_dropped`/`table_altered` changes after `read_snapshot` over
   every touched table (appends and deletes alike). So after an eager
   ALTER on table x in this transaction: DELETE/UPDATE on x is
   refused; DELETE/UPDATE anywhere is refused while buffered appends
   target x; INSERT into x is refused while buffered deletes exist.
   ALTER x; INSERT x; COMMIT stays legal when all append targets were
   prepared after that ALTER: x uses its post-DDL entry snapshot. Mixing
   that append with an older preparation on another table can fail
   conservatively against the eager ALTER. A single request has one
   conflict window, so moving it forward would hide DDL on the older
   target. Start a new transaction and rerun the inserts in that case.
   `table_created` is NOT conflict-scanned, so tables created
   in the transaction are freely writable.
2. **Tables created or altered inside the transaction read at the
   post-DDL snapshot**, not the (older) transaction pin: their entry
   carries a fixed `read_travel` of the snapshot the DDL response
   returned. Without this, SELECT after CREATE in the same transaction
   404s (the pin predates the table). The rest of the transaction
   keeps the original pin. Because the create/alter responses carry
   `snapshot_id` (hoglake#35 — drop always did), the pin is the DDL
   commit's own snapshot: deterministic, not a separate GET
   /catalogs/{c} head read that a foreign commit could land inside.
   (Fallback for a pre-#35 server with no `snapshot_id`: the old head
   read, accepting that race.) The entry's travel already includes
   every foreign commit between the pin and the DDL by design. One
   behavior the head read did not have: a pinned DDL snapshot can fall
   BELOW the expiry floor if the retention sweep advances it between
   the DDL commit and this transaction's first read, and then the read
   410s (Expired). The old head read was always >= the floor by
   construction. That is the intended trade for determinism — a table
   whose creating snapshot has already expired is not meaningfully
   readable — but it is a change worth naming here, not just in code.

CREATE TABLE AS works: eager create, then buffered insert committing
on COMMIT (the CTAS child plan is cast to the wire types first —
TINYINT/SMALLINT widen to the wire "int"; feeding narrower vectors
into the copy corrupts data silently).

Uncommitted INSERTS are invisible to the transaction's own scans (a
created-in-txn table reads as empty until COMMIT); buffered DELETES
ARE masked (see "Read-your-own-DELETES" above), and DML that would
trip over the insert invisibility is refused rather than allowed to
commit wrong data.

## Identifier case

DuckDB identifiers are case-insensitive and case-preserving, and so are
hoglake's ([identifier-case.md](../docs/identifier-case.md)): a server
that advertises `case-insensitive-names-v1` compares names after folding
ASCII `A`-`Z` and answers the STORED spelling; an older server matches
names exactly. Object paths are bytes either way
(`data/<namespace>/<table>/`), so every EXISTING object the extension
names, writes into or builds a path from is named as the server
returned it; a create sends the typed spelling.

- **One rule for a name, the server's**: the name spelled exactly as
  typed, else the one name equal to it after folding ASCII case; two or
  more such names and none spelled as typed is an error, never the
  first. A legacy case-only pair (`events` and `Events`, from before the
  server refused them, or where it runs with
  `HOGLAKE_REFUSE_COLLIDING_NAMES=false`) is therefore addressable by
  each exact spelling, and both halves list.
- **With the capability, the server resolves each typed name, one
  request per name, never a listing.** A namespace is
  `GET .../namespaces/{typed}` at head, once per transaction and
  spelling; a table is `GET .../tables/{typed}?snapshot=<pin>`, which
  resolves the name and fetches the table at the transaction's pin in
  one request. The schema and table entries take the ANSWER's `name`,
  so scan, commit and DDL URLs, commit names and write paths all use the
  stored spelling; an answer whose name is not the typed name after
  folding ASCII case is refused (`answered namespace "..."`,
  `answered table "..."`). The server's 422 `ambiguous_name` is a
  `CatalogException` naming the server's detail, also on a request that
  carried a snapshot (it is not a refusal of the snapshot). Before this,
  every transaction listed the namespace's tables to resolve one name,
  and the listing grows with the namespace: at 8,000 tables its query
  alone took 26 ms of a 66 ms commit (p50).
- **Without the capability**, and in a remote schema (its host may run
  a build that matches exactly), the listings resolve names by the same
  rule (`HoglakeNames::Resolve`) and every wire call sends the listed
  name. A namespace the listing does not show (a `*` caller lists no
  team schemas) is asked of the server by the typed name, as above.
  With the capability, a namespace the server does not find by the
  typed name is resolved against the listing before it counts as
  absent: a remote schema's route still matches its name exactly, so
  `TEAM_42` misses `team_42` there.
- **Listings stay** for what needs every table or namespace: `SHOW
  TABLES`, `duckdb_tables()`, `information_schema`, DuckDB's "did you
  mean" suggestions and `hoglake_table_info`.
- **This transaction's own DDL resolves past its pin.** The pin
  predates an eager CREATE, RENAME or DROP, so a table this transaction
  created or renamed to resolves from the transaction first, and one it
  dropped or renamed away is never read back from the pin
  (`verify_append_guards.py`'s `test_own_ddl_resolves_past_the_pin*`,
  with and without the capability). When the pin answers with such a
  table, or finds the name ambiguous where this transaction dropped one
  of the fold-equal tables, the head listing (where that DDL already
  is) decides by the same rule, so the survivor of a pair resolves
  (`verify_remote_pin.py` `test_16`).
- **A table is its stored name, compared exactly**, everywhere the
  transaction keys by table: buffered appends and deletes, and the
  guards over them and over its own DDL. Two halves of a pair written in
  one transaction are two commit entries, each with its own table uuid
  (`test_twins_buffer_their_writes_apart`). A DROP or ALTER sends the
  bound entry's `expected_table_uuid`: the server resolves the name
  again at head, where it may name another table by then, and refuses
  that with 409 `table_recreated` (`test_drop_names_the_incarnation_it_bound`,
  `test_alter_names_the_incarnation_it_bound`).
- **Columns** resolve case-insensitively against the wire columns;
  table entries, write column names and partition directories come from
  the table response.
- **Creates send the typed case**, and the extension still checks DDL
  targets for a fold-equal name before the eager server commit: CREATE
  TABLE and RENAME TABLE against the name at head (`GET
  .../tables/{typed}` with the capability, the listing without; a
  rename to a case change of the table itself stays legal), and ADD and
  RENAME COLUMN against the table's columns. The server refuses such a
  name too, unless it runs with `HOGLAKE_REFUSE_COLLIDING_NAMES=false`
  or is an older build, and a committed case-only column pair is
  unrepresentable in DuckDB's ColumnList. `CREATE SCHEMA IF NOT EXISTS`
  asks the server for the typed name and, when it answers one, uses it
  instead of creating `TEAM_5` beside `team_5`. A plain `CREATE SCHEMA`
  asks the server too where it resolves case, and refuses a fold-equal
  namespace before posting (the server's own refusal can be off); against
  an older server it checks the listing only and keeps its request lines
  (`verify_remote_pin.py` `test_10`).
- **A table whose columns differ only by case** cannot be represented:
  a targeted per-table error on lookup, skipped in listings.

`hoglake_case.test` covers cold-cache lookups, DDL, DML, the conflict
checks, and the legacy pairs: each half by its exact spelling, a third
spelling refused as ambiguous, and both halves listed. The fixture
creates only `ambig_t` and `ambigns`; the sqllogictests proxy
(`verify_append_guards.py`) lists the twins `Ambig_T` and `AmbigNs`
beside them, serves each twin from its real half, and answers a third
spelling with the server's 422 `ambiguous_name`, so the suite needs no
fold-equal pair on the server and runs with
`HOGLAKE_REFUSE_COLLIDING_NAMES` on or off. `verify_remote_pin.py`'s
`FoldingServer` pins the request lines against a server that resolves
case (no table listing for a lookup, the stored spelling after it, a
remote schema still listed), and `verify_append_guards.py` checks both
paths against the live server.

## Read path

1. **Bind**: table entry from GET `…/tables/{t}?snapshot=` — columns
   (name, hoglake type, field_id, ordinal, nullable), partition spec,
   sort spec, table_uuid.
2. **Plan**: GET `…/tables/{t}/scan?snapshot=` → `ScanFile[]`
   (data_file + optional live delete_file). A `HoglakeMultiFileList`
   feeds a clone of `parquet_scan` through a `HoglakeMultiFileReader`
   (DuckLake's exact pattern), with field-id-based column mapping so
   renames/adds/drops bind correctly against old files.
   **Fields without field ids** (an external writer's file, which the
   hydrator marks `missing_field_ids`) bind by the rule of
   [identifier-case.md](../docs/identifier-case.md) "Ingestion and file
   registration", per field, so a file may mix the two:
   - a field with an id binds by id, and a column some field carries by
     id takes no id-less field;
   - an id-less field binds to the column spelled exactly like it, else
     to the column it equals after folding ASCII `A`-`Z`;
   - two id-less fields that both match one column, both exactly or both
     only after folding, refuse the file, naming the file, the column and
     the fields. They are never read as NULL and never as the first
     match;
   - an id-less field binds only when the type DuckDB reads it as is the
     column's, or a conversion that keeps every value
     (`IdlessFieldFits`): a parquet int32, including the int8, int16,
     uint8 and uint16 it carries, under `int` or `long`; an unsigned
     int32 under `long`; `float` under `double`; a decimal of the same
     scale and no more precision; a JSON-annotated field under `string`
     (DuckDB's JSON is VARCHAR under an alias); an unannotated
     FIXED_LEN_BYTE_ARRAY(16) under `uuid` (pyarrow before 20 writes a
     uuid that way). Any other type refuses the file, naming the file,
     the field, the column and both types: the mapper would otherwise
     cast, and a `double` 1.5 under a `long` would read as 2. Every
     column type in the form pyhoglake writes it reads
     (`idless_alltypes`). The rule compares DuckDB types where the
     server's compaction (`ParquetRewriter.copyMode`) compares parquet
     ones, and they differ:
     - refused here, accepted by the server, because DuckDB's cast
       changes the value: an unannotated BYTE_ARRAY under `string`
       (BLOB::VARCHAR escapes non-ASCII bytes, `é` reads as
       `\xC3\xA9`); a STRING-annotated field under `binary`
       (VARCHAR::BLOB parses escapes, `a\x41` reads as `aA`); a timestamp
       adjusted to UTC under `timestamp`, and one not adjusted under
       `timestamptz` (the cast depends on the session time zone when ICU
       is loaded);
     - accepted here, refused by the server, without changing a value:
       MILLIS timestamps under `timestamp` or `timestamptz`, which DuckDB
       reads as microseconds;
     - refused by both: NANOS under `timestamp` (the cast rounds);
       a variable-length BYTE_ARRAY under `uuid`.
     Not tested: a `time` adjusted to UTC (pyarrow writes it not
     adjusted). A field bound BY ID is still cast without this check (a
     float64 2.5 under a `long` by id reads as 2): PostHog/hoglake#770
     applies the same rule to fields with ids, and would meet the same
     pairings on every file;
   - a column no field matches reads NULL, like a column added after the
     file was written.

   `HoglakeMultiFileReader::CreateMapping` gives each such field its
   column's id, or an id no column has, and then maps by id as for every
   other file. The names it compares are the FOOTER's: DuckDB's parquet
   reader renames a field that equals an earlier sibling ignoring case
   (`USERID` beside `UserId` reads as `USERID_1`), so they are read from
   the file's footer. The extension decodes the footer itself
   (`HoglakeParquetFooter`, a minimal Thrift compact-protocol reader
   over the bytes the parquet reader usually left in DuckDB's external
   file cache): on DuckDB 2.0 the reader a scan hands over wraps the
   parquet scan and keeps its parsed footer private, and no
   parquet-extension symbol links into a loadable extension. The
   extension's types are flat, so there
   are no struct children to bind. Before #761 the extension mapped such
   files with DuckDB's by-name mapper, which looked each column up by its
   field id rendered as a string, matched nothing and read every value
   as NULL. `hoglake_idless.test` covers the cases, in its own catalog
   (`duckext-idless`) because the suite compacts `duckext-sqltest`.
3. **Prune**: partition pruning client-side from `spec_id` +
   `partition_values` on each file — identity transforms only;
   `bucket/year/month/day/hour` fields do not prune. Files whose
   `spec_id` is not the live spec are never pruned (correctness by
   construction).
   **Gap (client side; server finding 1 addressed)**: the extension
   plans without per-file column bounds, so DuckLake-style zone-map file
   skipping on arbitrary predicates is not implemented; parquet
   row-group pruning still applies after open. The server now serves
   them on request — `/scan?include=column_stats&stats_fields=<ids>`
   attaches `data_file.column_stats` (decoded bounds, the
   `ScanColumnStats` schema) to every `provided` file — so this is a
   client TODO: request the predicate's field ids and skip files whose
   bounds exclude it.
4. **Deletes**: a `delete_file` (puffin `deletion-vector-v1`, exactly
   the encoding in `PuffinDeletionVector.kt`) is fetched, decoded
   (roaring via vcpkg — DuckLake's dependency), and applied as a
   positional delete filter on the scan (DuckLake's
   `DuckLakeDeleteFilter` machinery).
5. **Virtual columns**: `rowid` = `row_id_start + ordinal` for
   positional files; for `explicit_row_ids` files (compaction outputs)
   it reads the physical `_hog_row_id` column (reserved parquet field
   id 2147483646). The CATALOG's flag decides which source is used —
   never the file's own field ids — and the client then checks that
   the file AGREES with its registration, because the server cannot
   (registration never opens the parquet, and the removed /verify
   excluded the field-id contract anyway). Both disagreements are refused with a typed
   error naming the file, each by its own explicit check (never a
   fall-through): flag false + reserved field id present violates the
   reserved-id invariant (AGENTS.md invariant 2) and its row ids cannot
   be trusted; flag true + reserved column absent cannot produce row
   ids at all. Both directions are covered by tests
   (`hoglake_wire_hardening.test`). `filename` and `snapshot_id`
   (file's `begin_snapshot`) as in DuckLake. `_hog_row_id` is
   projected out of ordinary `SELECT *`.

## Write path

INSERT plans a `HoglakeInsert` physical operator (DuckLake's insert
shape): rows are partitioned under the table's live spec (fanout, one
file per distinct transformed tuple — null groups per Iceberg), sorted
by the live sort spec when `sort_on_insert`-equivalent applies, and
written with DuckDB's parquet writer with **field ids stamped** and
target file size rotation. Per file the operator collects footer stats
into `FileRegistration`: `record_count`, `file_size_bytes`,
`footer_size` (**exactly the 4-byte LE thrift length, excluding the
8-byte trailer**), and `partition_values` (wire strings by
key_index). No `column_stats`: registrations ship deferred
(`stats_mode=deferred`; the server hydrator reads footers). Paths: `<data_path>data/<namespace>/<table>/<uuid>.parquet`
(pyhoglake's layout); the server enforces the data_path prefix and
segment hygiene. `expected_table_uuid` rides every append (the
incarnation guard) with the uuid the table entry was bound at.

DELETE (M4): scan produces (file, position) sets, attributed to the
exact LOGICAL registration via the rowid base (rowid −
file_row_number == the registration's row_id_start): the catalog
legally holds several live registrations of one physical path (writer
retries), and a rowid/snapshot-scoped predicate must grow only the
matching copy's DV. Ambiguous shapes (explicit-row-id duplicates,
shared row_id_start) refuse typed. Out-of-range positions — an
under-declared duplicate registration or another client's committed
DV holding positions ≥ record_count (the server validates neither) —
are the OTHER party's corruption: the statement refuses with a typed
error naming file, position, and registration; never an
instance-invalidating InternalException, never a silent clamp.
Otherwise: scan produces (file, position) sets; per touched data file
the transaction merges positions into that file's existing DV (vectors
only grow — superseding DV must contain the old one), writes a new
puffin file, buffers a `DeleteFileRegistration`
(`delete_count = total`, bounded by `record_count`), and commits with
mandatory `read_snapshot`. UPDATE = DELETE of old positions + INSERT of
new rows in the same commit (DuckLake's rewrite semantics). MERGE
lowers to the same two primitives.

Column types: the client maps a flat subset of the wire's 27 types
(`boolean,int,long,float,
double,decimal,date,time,timestamp,timestamptz,string,uuid,binary`);
mapping identical to pyhoglake `types.py` (`uuid` <-> DuckDB UUID via
16-byte big-endian; `timestamp[tz]` micros). Nested/other DuckDB types
are rejected at CREATE/ALTER with a clear error. Column names beginning
`_hog` are rejected client-side (fast fail before upload).

## DDL mapping

| SQL | Wire |
|---|---|
| `CREATE SCHEMA` | POST `/namespaces` |
| `DROP SCHEMA` | DELETE `/namespaces/{ns}` (emptiness precondition, no CASCADE; optional `expected_namespace_id` guard) — client work not done |
| `CREATE TABLE` | POST `/tables` |
| `CREATE TABLE ... PARTITIONED BY / SORTED BY` | create + one `/alter` (`set_partition_spec` / `set_sort_order`) |
| `DROP TABLE` | DELETE `/tables/{t}` (no CASCADE, as DuckLake) |
| `ALTER TABLE ADD/DROP/RENAME COLUMN` | `/alter` ops `add_column`/`drop_column`/`rename_column` (409 `idless_files_present` surfaced verbatim) |
| `ALTER TABLE ALTER COLUMN TYPE` | `promote_column` (server's promotion lattice: int→long, float→double; others 422) |
| `ALTER TABLE RENAME TO` | `rename_table` |
| `SET PARTITIONED BY / SORTED BY` | `set_partition_spec` / `set_sort_order` |
| `CREATE/DROP VIEW` | planned: POST/DELETE `/views` with `dialect: duckdb`; `CREATE VIEW` currently throws NotImplemented |
| `COMMENT ON` | `/alter` ops `set_table_comment` / `set_column_comment` / `set_properties` (`versioned-table-metadata-v1`) — client work not done |
| `SET/DROP NOT NULL`, `SET DEFAULT` | **gap**: not in `AlterOp` (no defaults on the wire) |
| nested-field ops | client work not done: the wire has nested types and `add_column` with `parent`; the client's type set is flat |

Multiple ALTER clauses batch into one `/alter` call (atomic, ordered —
better than DuckLake's per-statement alters).

## Metadata / maintenance functions (parity table)

DuckLake function → hoglake equivalent. Registered today: `hoglake_snapshots`,
`hoglake_table_info`, `hoglake_current_snapshot`, `hoglake_compact`,
`hoglake_expire`, `hoglake_cleanup`; rows marked (planned) are not.

| DuckLake | hoglake extension | Notes |
|---|---|---|
| `ducklake_snapshots` | `hoglake_snapshots(cat)` | GET `/snapshots`, **paginated** (fixes the 15.3M-snapshot OOM); typed change rows surfaced as MAP |
| `ducklake_table_info` | `hoglake_table_info(cat)` | per-table GET; delete-file counts derived from `/scan` |
| `ducklake_table_insertions` | `hoglake_table_changes(cat, ns, t, from, to)` (planned) | GET `/changes`; append-only v1 — insertions + DV diffs; no update pre/post images (**wire gap**) |
| `ducklake_table_deletions` | `delete_files` half of `/changes` | positions only; row materialization = read data file + DV diff |
| `ducklake_merge_adjacent_files` | `hoglake_compact(cat)` | POST `/maintenance/compact` (server-side — the whole point) |
| `ducklake_rewrite_data_files` | server compaction policy | no client knob; N/A |
| `ducklake_expire_snapshots` | `hoglake_expire(cat)` | POST `/maintenance/expire`; all mutating maintenance functions refuse read-only attaches (incl. pin-forced read-only) |
| `ducklake_cleanup_old_files` | `hoglake_cleanup(cat)` | POST `/maintenance/cleanup` (liveness-checked server-side) |
| `ducklake_delete_orphaned_files` | — | server concern; not exposed |
| `ducklake_flush_inlined_data` | — | N/A (no inlining in hoglake, by design) |
| `ducklake_set_option` / `options` | `hoglake_options(cat)` / `hoglake_set_retention(...)` (planned) | GET/PATCH `/options` (retention + consumer_floor only — hoglake options are server config) |
| `ducklake_settings` | `hoglake_settings(cat)` (planned) | endpoint, extension version, data_path |
| `ducklake_set_commit_message` | `hoglake_set_commit_message(cat, author, msg)` (planned) | rides CommitRequest `author`/`message` |
| `ducklake_current_snapshot` | `hoglake_current_snapshot(cat)` | the pinned snapshot |
| `ducklake_last_committed_snapshot` | `hoglake_last_committed_snapshot(cat)` (planned) | in-process cache, as DuckLake |
| `ducklake_list_files` | `hoglake_list_files(cat, t)` (planned) | GET `/files` (+ snapshot/time params); no encryption keys (N/A) |
| `ducklake_add_data_files` | deferred | wire supports it in principle (client parses footers, commits); DuckLake's NULL `row_id_start` defect does not apply — hoglake assigns row ids at commit |
| `ducklake_commit` | — | N/A: every hoglake commit is server-side by construction |
| `CHECKPOINT` composite | maybe `expire→compact→cleanup` passthrough | low value; server loops exist |
| `murmur3_32` | planned | needed for bucket-transform pruning anyway |
| time travel `AT (VERSION/TIMESTAMP =>)` | ✔ | `?snapshot=` / `?at_timestamp=` (410 below floor → clear error) |
| consumer offsets | `hoglake_offsets(...)`, `hoglake_commit_offset(...)` (planned) | new surface (no DuckLake analogue); monotonic 409 surfaced |

Not carried over (fleet-liability list, deliberate): data inlining,
encryption, `metadata_*` options, multi-backend managers,
`automatic_migration`, per-catalog maintenance with client-side commit
loops.

## Deps & build

- **duckdb** pinned to release v2.0.1
  (`8d78114e90a53823803660bf821f6073ac87da8c`); **extension-ci-tools**
  pinned to `43dae9ec2b843bf9c6200ea4bbe5ad703cd01f77` (branch
  `v2.0-cyanoptera`). Same makefile pattern as ducklake
  (`EXT_NAME=hoglake`, include
  `extension-ci-tools/makefiles/duckdb_extension.Makefile`). The
  Makefile passes `OVERRIDE_GIT_DESCRIBE` from `DUCKDB_TAG` in
  `fetch-deps.sh`: DuckDB's build otherwise stamps the extension with
  the commit hash as a dev version, and a released DuckDB refuses to
  load it.
- Because `duckdb-client/` lives inside the hoglake monorepo and this
  branch may not touch the repo root, the two trees are **fetched by
  `scripts/fetch-deps.sh`** (clones from the local ducklake-fork
  checkouts when present, else from GitHub; checks out the pinned
  SHAs) and are gitignored. On extraction to a standalone
  community-extension repo they become ordinary submodules —
  documented, mechanical.
- `vcpkg.json`: `roaring` only (deletion vectors) — identical to
  ducklake. Local toolchain: `~/.vcpkg/scripts/buildsystems/vcpkg.cmake`.
- Test extension deps: `parquet` is in-tree; `httpfs` needed for s3
  reads in integration tests (`FULL_TEST_EXTENSION_DEPS` pattern).

## Test strategy

1. **sqllogictests** (`test/sql/`): the primary suite, run via
   `make test` — or `test/run-live-tests.sh`, which chains fixtures,
   the suite (with the fixture-exported time-travel snapshot ids in
   the environment), and the cross-client wire check. `require-env` is
   a WHOLE-FILE skip disposition wherever it appears, and the runner
   exits 0 on a skip, so: every conditional fixture gate owns its own
   file, and `run-live-tests.sh` fails when a gate is unexported, when
   any file was skipped, when fewer files ran than exist, or below an
   assertion floor — a green run states what it ran. Integration tests `require-env HOGLAKE_URL` (+ MinIO
   creds env) and run against the live dev stack
   (`http://localhost:8080` + MinIO `http://localhost:19000`,
   creds hoglake/hoglake123 — pyhoglake's conventions); they
   create disposable `duckext-<runid>` catalogs in a
   `duckext-itest` bucket. Skip cleanly when no server is up — a green
   run without the env is NOT a full verification (repo rule; report
   which ran).
2. **Cross-client wire vectors**: `test/run-live-tests.sh` runs
   `test/fixtures/verify_partition_wire.py` after the suite — it
   asserts extension-written and pyhoglake-written files with the same
   logical partition value land in byte-identical partition string
   groups (int/date/timestamp-with-fractional-seconds/boolean). The
   bounds codec (`pyhoglake/tests/vectors/bounds_vectors.json`) has NO C++
   counterpart yet: stats ship deferred, so no bounds are encoded
   client-side; the vector harness lands with the bounds codec.
3. **Semantics cross-check**: pyhoglake's integration tests are the
   executable spec; each milestone ports the relevant behaviors
   (append/commit shapes, alter flows, expiry 410s, incarnation guard).
4. CI (later, when adopted): compose-up server + MinIO, then
   `make test` — path-scoped workflow like the other components.

## Milestone status

M0–M5 all landed; the milestone log itself is a local-only working
document (repo convention for in-flight worklists), as are the
review-round findings files. [README.md](README.md) is the component's
front door (what it is, how to build it, how to run the live suite).

## Parity status

See [PARITY.md](PARITY.md) for the per-capability checklist
(implemented / partial / wire gap / not-carried-over / todo).

## Findings for the server

1. ~~`/scan` (`ScanFile`) carries no per-file column bounds → no
   file-level zone-map pruning for external engines.~~ **Addressed**
   server-side: opt-in `include=column_stats` (narrowed by
   `stats_fields`) adds per-file bounds to the scan plan. The extension
   does not request them yet (see step 3 above).
2. ~~No `DELETE /namespaces/{ns}` → `DROP SCHEMA` unimplementable.~~
   **CLOSED.** `DELETE /catalogs/{c}/namespaces/{ns}` (`dropNamespace`) is
   a DDL commit that produces a snapshot, with an emptiness precondition
   (409 for a namespace holding live tables or views, matching
   `dropTable`'s no-CASCADE position) and an optional
   `expected_namespace_id` identity guard checked under the commit lock.
   Binding it to `DROP SCHEMA` is client work.
3. No staged/transactional DDL commit → DuckDB DDL cannot participate
   in transaction rollback (documented divergence).
4. `/changes` has no update pre/post-image semantics (append-only v1)
   → `ducklake_table_changes` parity is partial by wire design.
5. ~~No comment/tag storage for tables/columns → `COMMENT ON` gap.~~
   **CLOSED** by the `versioned-table-metadata-v1` capability:
   `set_table_comment`, `set_column_comment`, `set_properties` and
   `add_column_with_metadata` are AlterOps, and `Column` and `TableInfo`
   carry versioned `comment` fields. Binding `COMMENT ON` to them is
   client work.
6. ~~`/namespaces` and `.../tables` listings are head-only.~~ The
   server now takes `snapshot`/`at_timestamp` on both; the client still
   lists at head, so catalog listings inside a pinned transaction can
   drift from the pinned snapshot (per-table fetches are pinned).
7. `FileRegistration` has no `explicit_row_ids` → clients cannot
   register explicit-row-id files, so client-side UPDATE cannot
   preserve row identity (ducklake preserves; hoglake UPDATE assigns
   new row ids). If preserved-rowid updates matter, the commit needs
   the flag (plus the row-id-tiling exemption compaction outputs get).
8. ~~`POST .../tables/{t}` (create) and `.../alter` responses carry no
   snapshot_id (drop's CommitResult does): the client cannot learn its
   own DDL commit's snapshot and papers over it with a racy
   GET /catalogs — return CommitResult-style snapshot info on
   create/alter for a deterministic post-DDL read pin.~~
   **CLOSED** (hoglake#35). Both responses now carry `snapshot_id` —
   the snapshot the DDL commit just allocated — so the client pins
   post-DDL reads to it directly instead of racing a GET /catalogs
   head read. `PostDDLTravel` uses the returned snapshot and keeps the
   head read only as a fallback for a server old enough not to send it.
9. ~~The server does NOT enforce the `_hog` reserved column prefix~~
   **CLOSED.** `Identifiers.validateColumn` reserves the prefix at
   every nesting level, on create, add_column and rename_column, and
   `ParquetRewriter.outputSchema` refuses a live column of that name
   for tables that predate the reservation. Compaction also enforces
   both directions of the reserved-FIELD-ID contract that the carrier
   depends on (§ "Virtual columns"): it is the one server surface that
   opens a registered parquet, so it can check what registration
   cannot. What remains outside the server's reach is a file whose
   SCHEMA carries the reserved id without the catalog saying so —
   caught at compaction, and by this client at read time, but never at
   registration.
10. ~~No timestamp→snapshot resolution on the wire: a SNAPSHOT_TIME
   attach can never produce a client-side snapshot id.~~ **CLOSED** by
   `GET /catalogs/{c}/snapshots/resolve?at_timestamp=...`, which returns
   the resolved snapshot ID and recorded time independently of a table.
   A SNAPSHOT_TIME attach resolves once per transaction and sends that
   ID on its reads; `hoglake_current_snapshot` returns the same ID.
11. Environment note (historical): earlier rounds found the dev
   stack's hydrator hydrating nothing (files stuck `pending`,
   compaction starved). As of 2026-09-12 the stack hydrates and
   compacts again; the fixture force-compacts `points` and the
   suite reads real compaction output (explicit `_hog_row_id`).
12. Resolved (hoglake#236): INSERT carries the table preparation snapshot,
   including partitioned INSERT under
   `HOGLAKE_REFUSE_BLIND_PARTITIONED_APPENDS`. DDL and recreation
   conflicts require fresh preparation rather than retries of stale files.
