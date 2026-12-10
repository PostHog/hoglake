# Hoglake — a lakehouse catalog as a service

![Hoglake logo](./images/hoglake.png)

[![Server](https://img.shields.io/github/actions/workflow/status/PostHog/hoglake/server.yml?branch=main&label=server)](https://github.com/PostHog/hoglake/actions/workflows/server.yml)
[![Webui](https://img.shields.io/github/actions/workflow/status/PostHog/hoglake/webui.yml?branch=main&label=webui)](https://github.com/PostHog/hoglake/actions/workflows/webui.yml)
[![CI python](https://img.shields.io/github/actions/workflow/status/PostHog/hoglake/ci-python.yml?branch=main&label=python)](https://github.com/PostHog/hoglake/actions/workflows/ci-python.yml)
[![Fuzz nightly](https://img.shields.io/github/actions/workflow/status/PostHog/hoglake/fuzz.yml?branch=main&label=fuzz)](https://github.com/PostHog/hoglake/actions/workflows/fuzz.yml)
[![Semgrep](https://img.shields.io/github/actions/workflow/status/PostHog/hoglake/semgrep.yml?branch=main&label=semgrep)](https://github.com/PostHog/hoglake/actions/workflows/semgrep.yml)
[![PyPI](https://img.shields.io/pypi/v/pyhoglake?label=pyhoglake)](https://pypi.org/project/pyhoglake/)
[![Python](https://img.shields.io/pypi/pyversions/pyhoglake)](https://pypi.org/project/pyhoglake/)
[![Downloads](https://static.pepy.tech/badge/pyhoglake)](https://pepy.tech/project/pyhoglake)
[![Kotlin](https://img.shields.io/badge/kotlin-2.4-7F52FF?logo=kotlin&logoColor=white)](server/build.gradle.kts)
[![JDK](https://img.shields.io/badge/JDK-25-orange?logo=openjdk&logoColor=white)](server/build.gradle.kts)
[![Postgres](https://img.shields.io/badge/Postgres-18-4169E1?logo=postgresql&logoColor=white)](server/schema.sql)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![PRs welcome](https://img.shields.io/badge/PRs-welcome-brightgreen)](https://github.com/PostHog/hoglake/pulls)
[![Last commit](https://img.shields.io/github/last-commit/PostHog/hoglake)](https://github.com/PostHog/hoglake/commits/main)

Petabyte-scale open table format. Snapshots, schema evolution, data files and
statistics live as rows in Postgres; data lives as parquet in object storage.
The catalog is a **service** — clients speak a REST contract and never see the
metadata database.

**Contents:**
[What](#what) | [Quick start](#quick-start) | [Components](#components) | [Backends: PostgreSQL and Hoglite](#backends-postgresql-and-hoglite) | [How a commit works](#how-a-commit-works) | [Compared to DuckLake and Iceberg](#compared-to-ducklake-and-iceberg) | [Performance](#performance) | [Status](#status) | [Development](#development) | [Docs](#docs)

## What

- **Catalog as a service.** All catalog SQL lives server-side behind a REST API. One implementation, one version, one deployment — not a library that every client embeds.
- **Postgres for big catalogs, Hoglite for many small ones.** On PostgreSQL, foreign keys with `ON DELETE CASCADE`, advisory locks, partial indexes and range deletes are load-bearing design material, not portability casualties. [Hoglite](#backends-postgresql-and-hoglite) is a second backend that holds each catalog in its own small database, for fleets of hundreds of thousands of low-volume catalogs.
- **Commits scoped to the write set.** One commit is one snapshot, and its cost does not grow with the size of the catalog.
- **Footer-shipping registration.** Writers upload parquet and send the footer statistics; the server never opens a data file on the commit path. A deferred-stats mode hydrates them asynchronously instead.
- **Server-assigned row lineage.** Contiguous row-id ranges, never reused, under a `table_uuid` incarnation contract. Compaction preserves row ids across a sorted rewrite.
- **Row-level deletes as deletion vectors.** One live vector per data file, growth-monotonic; a stale write is refused with a typed 409 rather than a generic conflict.
- **Maintenance owned by the server.** Compaction, snapshot expiry, physical cleanup and an on-demand invariant scan run as background jobs under advisory locks — not as client procedures racing each other.
- **A changefeed with consumer offsets.** Range-scoped plans of files and deletion vectors. Offsets are catalog state, and expiry respects them instead of stranding readers.
- **Time travel** by snapshot id or timestamp, answering `410` below the retention floor rather than something quietly wrong.
- **Observability built in.** Prometheus `/metrics`, a structured audit log, `GET /v1/info` for instance identity and build, and a web console.
- **Several ways in.** A native Trino connector, a Python client, a DuckDB extension, and an Iceberg REST facade on the design board.

## Quick start

The whole stack in containers — Postgres, MinIO, the server and the console:

```bash
just up
```

The console comes up on <http://localhost:5173> and the API on
<http://localhost:8080>. `just down` stops it; `just down-volumes` also
discards the data.

Then write some rows through the Python client:

```bash
pip install pyhoglake        # or: uv add pyhoglake
```

```python
import pyarrow as pa
from pyhoglake import HoglakeClient, S3Config

client = HoglakeClient(
    "http://localhost:8080",
    s3=S3Config(
        access_key="hoglake",
        secret_key="hoglake123",
        endpoint_override="http://localhost:9000",  # MinIO; omit for AWS
        region="us-east-1",
    ),
)

catalog = client.create_catalog("demo", "s3://my-bucket/demo/")
ns = catalog.create_namespace("analytics")
table = ns.create_table(
    "events",
    pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string())]),
)

result = table.append(pa.table({"id": [1, 2], "name": ["a", None]}))
print(result.snapshot_id)

# Read the append back at the snapshot it returned.
for f in table.files(snapshot=result.snapshot_id):
    print(f.path, f.record_count)
```

The client writes the parquet itself — field ids embedded in the parquet
schema — extracts the footer statistics, and registers the file in one commit.
Reads are metadata-only planning: `table.files()` returns paths and statistics
and you fetch the data yourself. A handle that created or altered a table keeps
reading that DDL snapshot, so after an append pass the returned `snapshot_id`,
as above; a new handle from `ns.table(name)` reads the current head. See
[pyhoglake/](pyhoglake/README.md) for schema evolution, time travel, the
changefeed and maintenance calls.

## Components

| Path | What it is |
|---|---|
| [server/](server/README.md) | The control plane: Kotlin, Ktor, JDBI, Flyway |
| [server/trino/](server/trino/README.md) | Integration harness for the native Trino connector kept in [PostHog/trino](https://github.com/PostHog/trino/tree/master/plugin/trino-hoglake) |
| [pyhoglake/](pyhoglake/README.md) | Python client; owns the parquet writer path |
| [webui/](webui/README.md) | Management console: React, Vite, TypeScript. The table page's `partitions` tab reads the maintenance sampler's last published generation, so its numbers are a sample at the snapshot it names, never a live read |
| [hedgerow/](hedgerow/README.md) | Replication daemon; append-only, single destination |
| [millrace/](millrace/README.md) | Kafka → hoglake ingestion with durable SlateDB staging; at-least-once |
| [duckdb-client/](duckdb-client/README.md) | DuckDB extension — reads, writes, DML, DDL and time travel over the REST contract |
| [bench/](bench/README.md) | Benchmark harness behind the numbers below |

## Backends: PostgreSQL and Hoglite

One server, one REST contract, two catalog stores behind it. A request's catalog decides which one serves it; clients never see the difference, except for Hoglite's limits in the table below.

| | PostgreSQL | Hoglite |
|---|---|---|
| Built for | A few catalogs that are large and busy: petabytes, high commit rates, many concurrent writers | A very large number of individual catalogs that are each small and quiet: one lakehouse per tenant |
| Storage | One shared Postgres database for every catalog | One [hoglite](https://github.com/PostHog/hoglite) tenant (a SQLite database, durable in S3) per catalog |
| Scale | Grows with the catalog's size and commit rate | Grows with the number of catalogs: hoglite's sizing guide puts about 5,000 open tenants on a replica, so 100 replicas give about 500,000 open slots, and more tenants can sit in S3 without staying open |
| Concurrency | Per-catalog advisory lock; many writers across catalogs | One writer per tenant, serialized by hoglite; no joins across tenants |
| Integrity | Foreign keys with `ON DELETE CASCADE`, deferred namespace edges, CHECK-constrained vocabularies (`server/schema.sql`) | The same constraints, declared per tenant (`hoglite/HogliteSchema.kt`, whose KDoc has the mapping) and enforced by hoglite's `PRAGMA foreign_keys`, which the catalog bootstrap checks |
| Maintenance | Background loops: compaction, expiry, cleanup, hydration, retirement | No background loops yet. Expiry, cleanup, compaction and the rehydrate requeue run on demand through `POST /v1/catalogs/{catalog}/maintenance/*`; retirement runs after each successful manual expiry |
| Transaction size | No cap | Any hoglite transaction (a commit, creation publish or alter, or a read transaction) over 64 MiB (hoglited's `/tx` body cap) is refused with 422 `validation` before anything is sent, never split. A width-changing promote sends about 75–85 bytes per widened stats entry (one file × one promoted column, both bounds; more with long file ids), so the body cap tops out one alter around 800,000–850,000 entries; hoglited's write timeout may stop it sooner |
| Scan limits | One cap: at most 1M column-statistics entries per scan (files x requested columns), and the file list is never refused unless the operator sets `HOGLAKE_SCAN_UNPAGED_MAX_FILES` | The same entry cap, plus caps that keep each scan inside hoglited's per-query limits (#686): a scan is refused with 422 past 1M files, 512 MiB of response or 64 MiB of requested statistics and split offsets, where PostgreSQL serves it (#685); such a table is planned with `GET .../scan/pages`, whose pages carry none of these caps. A single file's payload over 64 KiB is read outside its page, in batches, not refused, unless that one payload, escaped as a JSON string, exceeds hoglited's 64 MiB response cap: 422 `backend_result_too_large` |
| Placement | The default backend (`HOGLAKE_DEFAULT_BACKEND=postgres`) | Named in `HOGLAKE_BACKENDS_FILE`. Never the default: a request reaches it only through the verified `rtg` claim in its token (backend and tenant) |
| Token | Checked once, when the request starts | Forwarded and verified again by hoglite on every call. A maintenance run, catalog drop or upload sweep refuses up front (401 `token_expired`) a token with less than `HOGLAKE_HOGLITE_MIN_TOKEN_LIFETIME_SECONDS` (default 300) left; one that lapses midway anyway answers 503 `commit_outcome_unknown` ([docs/auth.md](docs/auth.md#backends-that-verify-the-token-themselves)) |

**Where a Hoglite catalog's prefix is trusted from.** A Hoglite tenant's rows are writable by any holder of a write-scoped token for it, so hoglake never takes the tenant's `meta.data_path` row as the authority for what it may delete or write in S3. The catalog create hands the `data_path` to hoglite (`PUT /v1/tenants/{tid}`, operator authority), which stores it in the tenant manifest — written only by hoglite, immutable after creation — and repeats it in the `X-Hoglite-Data-Path` header of every tenant answer. Cleanup, compaction and upload claims (the paths that delete or write in S3) act on that value; a `meta.data_path` row that differs is audited (`data_path_mismatch`) and counted (`hoglake_hoglite_data_path_mismatch_total`), never obeyed, and a scan or file listing drops a file whose path lies outside it (a listing's `offset` and `limit` count only the files it serves, and a scan page charges such rows to its skip allowance), a changefeed window holding one is refused 409 `reconciliation_required` rather than served as complete, and compaction's planning skips it as an input (`hoglake_path_outside_data_path_total`). An upload claim whose stored path was rewritten outside the prefix or the claim's own prefix is refused (409), not handed out. On both backends every object-store view a job takes is bounded to the catalog's prefix: a path outside it fails before any S3 call, so a removal row naming another catalog's object stays queued and deletes nothing. A tenant created before hoglite held the field (no header) is readable and writable, but cleanup, compaction and upload claims answer 409 `data_path_unverified` until the catalog is dropped and created again; expiry, retirement and the expired-upload sweep only queue removal rows and still run, so such a catalog can be emptied, but its queued removals are never drained: once any is queued, the drop refuses it (`removals_pending`) for good, and an operator deletes its objects and its hoglite tenant (`DELETE /v1/tenants/{tid}`) by hand and creates the catalog again (server/README.md). Reads and commits on a legacy tenant are bounded by the writable row alone: its commits check paths against `meta.data_path`, and its scans, listings and changefeed withhold nothing, so a tenant writer who rewrites the row can register another catalog's objects as this catalog's live files, and a scan or listing then serves those paths. Nothing deletes or rewrites them (cleanup and compaction refuse the catalog), so the exposure is reads and statistics, not destruction. Legacy catalogs exist in dev only. That legacy reading is per tenant, not per answer: once the engine has served a tenant's data_path to a hoglake process, an answer for that tenant without the header is refused as an engine or proxy defect (503 `backend_unavailable` on a read, `commit_outcome_unknown` on a write that answered 200), never read as "no data_path". A Hoglite `data_path` is printable ASCII, because the header cannot carry anything else; hoglite's own check (any UTF-8) is looser, so hoglake's is the one that holds. A PostgreSQL `data_path` never travels in a header and keeps the rule it had. A create that fails after the tenant PUT (an engine without the header, a failed bootstrap) never deletes the tenant: hoglite's answer cannot prove the call made it. A retry with the same `data_path` completes the create when the tenant's manifest holds that prefix (a tenant an older engine made holds none and can never gain one: an operator removes it); "already exists" is decided from the tenant's own schema, never from the shape of hoglite's create answer. The API drop never deletes a tenant whose catalog never bootstrapped (no `meta` table): it answers 404, because that is also what a create bootstrapping on another replica looks like, and nothing fences it; an operator removes such a tenant (server/README.md). A `meta` table without its row is damage and is refused. A `data_path` that overlaps another tenant's on the backend (hoglite's own check, over every tenant it holds) is the same 422 the PostgreSQL overlap check answers, in its redacted form: hoglite names the other tenant and its prefix, and only the server log keeps them. With `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE` set, the manifest's `data_path` must also be the catalog's placement under the template before cleanup, compaction or the hydrator act on it: both must agree, and a catalog whose manifest holds another prefix is refused by each, audited (`data_path_placement_mismatch`) and counted (`hoglake_hoglite_data_path_placement_mismatch_total`). A legacy tenant stays 409 `data_path_unverified` with or without the template.

**What Hoglite is for.** PostgreSQL's design pays off when one catalog is big. It does not shrink to many tiny ones: a catalog per customer on a shared Postgres turns the metadata database into the multi-tenant bottleneck. Hoglite gives each low-volume catalog its own small database that opens on demand, recovers on another replica after a failure, and holds no open slot while idle (its state stays in S3). The REST contract, the commit protocol, row lineage, deletion vectors and time travel are the same on both; `HogliteCatalogStore` re-expresses the PostgreSQL store's statements against hoglite's one-round-trip transactions, and the hoglite conformance classes run the shared suite against a real `hoglited`.

**Where a caller sees a difference.** A PostgreSQL writer waits on the catalog lock; a Hoglite writer plans outside hoglite's transaction and fences on what it read, so under continuous same-table traffic it can be refused. A width-changing promote (`int` to `long`, `float` to `double`) replans up to 3 times when appends change the table's files, and a blind append replans up to 3 times when DDL changes the table's schema; the 4th fence trip answers 409 `commit_conflict`, where PostgreSQL would block until the lock frees. An ALTER replans only once when another ALTER changes the same table's schema, so its 2nd trip answers that 409. Each promote replan re-reads every column-statistics row of the table. Catalog `data_path`s must be disjoint on both backends. A Hoglite create that overlaps one of this server's PostgreSQL catalogs is refused; overlap between Hoglite catalogs is refused by `HOGLAKE_HOGLITE_DATA_PATH_TEMPLATE`, which places each at its name, and on one backend by hoglite's own check on the `data_path` the tenant create carries (#668); a PostgreSQL create over a Hoglite catalog's prefix is unchecked (#741).

## How a commit works

```
writer                          hoglake                    Postgres
  │                                │                          │
  ├─ write parquet ──▶ object store│                          │
  │                                │                          │
  ├─ POST /commit ────────────────▶│                          │
  │   paths, row counts,           ├─ validate ──────────────▶│
  │   footer stats, DVs            ├─ take per-catalog lock ─▶│
  │                                ├─ conflict scan ─────────▶│
  │                                ├─ allocate snapshot ─────▶│
  │◀─ 200 {snapshot_id} ───────────┤   write rows             │
  │   or a typed 409               │                          │
```

Appends never conflict with appends. A commit carrying deletes declares the
snapshot it read, and the server refuses it if a conflicting change landed in
between — a typed refusal naming the reason, not a message to pattern-match.
The serialization point is a per-catalog advisory lock held for milliseconds.

Three refusals share one recovery: 409 `ddl_since_read_snapshot` (DDL landed on
a touched table after the request's `read_snapshot`), 409 `table_recreated` (the
incarnation named by `expected_table_uuid` is no longer the live one) and a 410
for a `read_snapshot` below the catalog's expiry floor. None is retryable —
re-read the table and prepare a new request, which is what the 409 bodies say as
`retry: re-prepare`.

## Types

The column vocabulary is closed: 27 wire names, enforced identically by the `ColType` enum, the `hog_column.col_type` CHECK and the OpenAPI `ColumnDef.type` enum, which `ScalarTypeParityTest` asserts against each other from their actual files. Bounds are stored in the Iceberg single-value serialization of the **mapped** Iceberg type, never of the hoglake type — that is what keeps manifest generation a mechanical copy. Depth in [docs/iceberg-federation.md](docs/iceberg-federation.md) §2; this is the card, in `ColType` order, with adjacent names sharing a row when they share a mapping.

| `col_type` | Iceberg | bounds |
|---|---|---|
| `boolean` | boolean | 1 byte |
| `int8` `int16` `int` | int | 4-byte LE int |
| `long` | long | 8-byte LE long |
| `uint8` `uint16` | int | 4-byte LE int |
| `uint32` | long | 8-byte LE long |
| `uint64` | decimal(20,0) | minimal two's-complement BE unscaled |
| `float` | float | 4-byte LE IEEE-754 |
| `double` | double | 8-byte LE IEEE-754 |
| `decimal` | decimal(p,s) | minimal two's-complement BE unscaled |
| `date` | date | 4-byte LE epoch days |
| `time` | time | 8-byte LE micros since midnight |
| `timestamp_s` `timestamp_ms` `timestamp` | timestamp | 8-byte LE micros |
| `timestamp_ns` | timestamp_ns (V3) | 8-byte LE nanos |
| `timestamptz` | timestamptz | 8-byte LE micros |
| `string` `json` | string | UTF-8 bytes |
| `uuid` | uuid | 16 bytes BE |
| `binary` | binary | the bytes |
| `variant` | variant (V3) | none |
| `list` `struct` `map` | list / struct / map | none — per leaf |

- **`uint64` maps to decimal(20,0)**, the narrowest Iceberg type holding [0, 2^64). Its bounds are facade-shaped already; its *files* are the one kind a facade cannot serve, because parquet cannot express an INT64 column as an Iceberg decimal(20,0).
- **`timestamp_s` and `timestamp_ms` are declarations, not file units.** Parquet has no seconds unit, so those files hold millis; the parquet annotation is authoritative for what a file's int64s mean, and bounds are micros for all three precisions.
- **`json` is string bytes** — same encoding, same comparison — and takes identity partitioning only.
- **Signed zeros are canonical.** A `float`/`double` lower bound stores `-0.0` and an upper bound `+0.0`. The two are IEEE-equal, but Iceberg's evaluators compare in natural order, where `-0.0 < 0.0`, so the pair (lower `+0.0`, upper `-0.0`) would read as an empty range and prune away a file that holds `0.0`. Every door that stores a bound canonicalizes; the cases are pinned cross-language in `pyhoglake/tests/vectors/bounds_vectors.json`.

The `variant`, container, permanent-refusal, promotion and transform rules are stated once, in [docs/iceberg-federation.md](docs/iceberg-federation.md) §2.5-§2.8 and its "Native VARIANT publication" subsection.

## Compared to DuckLake and Iceberg

All three share a shape — immutable data files plus versioned metadata — and
differ in where the metadata lives and who is allowed to change it.

| | Hoglake | DuckLake | Iceberg |
|---|---|---|---|
| **Metadata lives in** | Postgres, behind a service | An RDBMS, read directly by clients | Files in object storage, plus a catalog pointer |
| **Who commits** | The server | Every client, through an embedded extension | Every client, through a catalog pointer swap |
| **Metadata read cost** | Indexed SQL, scoped to the write set | SQL, but the commit path loads catalog-wide statistics | Fetch `metadata.json`, the manifest list, then manifests |
| **Engine support** | Trino connector, DuckDB extension, Python; Iceberg facade designed | DuckDB | Nearly universal — the reason to choose it |
| **Extra infrastructure** | A service and a Postgres | An RDBMS | None beyond the object store |
| **Row-level deletes** | Deletion vectors, one live per file | Positional delete files | Positional and equality deletes; vectors in v3 |
| **Row lineage** | Server-assigned, never reused, preserved by compaction | Row ids reused on recreate; sorted compaction remaps them | `_row_id` in v3 |
| **Maintenance** | Server background jobs under advisory locks | Client-invoked procedures, unlocked | Engine-specific actions you schedule |
| **Consumer offsets** | Catalog state; expiry respects them | Not a concept | Not a concept |
| **Integrity** | Foreign keys, CASCADE, CHECK vocabularies, partial unique indexes | Five primary keys; no foreign keys or indexes | Whatever the catalog implementation enforces |

The trade is plain. Iceberg buys ubiquity: every engine already reads it and
there is no service to operate. Hoglake buys metadata operations that are
indexed SQL rather than object-store round trips, and one place where commit,
compaction and expiry are implemented. DuckLake shares hoglake's
RDBMS-metadata idea but keeps the catalog inside a client library, which is
the part hoglake changes.

Hoglake is not DuckLake-compatible on the wire, in SQL, or in metadata, and
does not aim to be. For the empirical record behind these choices see
[docs/ducklake-defect-ledger.md](docs/ducklake-defect-ledger.md); for what the
Iceberg facade requires, [docs/iceberg-federation.md](docs/iceberg-federation.md).

## Performance

Benchmarked rather than asserted — `bench/` runs these as regression guards
(`just bench quick`, results journalled to JSONL). Figures come from
`all --quick` on a development laptop against the local compose stack, so read
them as shape rather than capacity planning.

| Guard | Measured |
|---|---|
| Commit latency vs catalog size | Flat — p50 ratio ~1.0 with 10K preseeded snapshots, and with 150–500 live tables |
| Snapshot expiry | 14,462 snapshots/s; 14,885 files queued/s |
| Concurrent appends | 0 conflicts at 1–8 writers; aggregate plateau ~380 commits/s at the serialized tail |
| Delete races | 0 lost updates under deliberate hot-file contention; retry to success p50 5.6 ms |
| Changefeed reads | Latency tracks rows returned (r=0.998), not catalog size |
| DDL churn | Post-churn commit p50 ratio 0.64 — no residual tax |
| Writer path, real parquet | 202K rows/s through `table.append` |
| Physical cleanup | Fully liveness-checked, ~900 paths/s drained |

Every scenario asserts catalog invariants after load — dense snapshot ids, row
range tiling, deletion-vector accounting, `still_referenced == 0` — and fails
loudly rather than reporting numbers it cannot stand behind.

## Status

A feature-complete control plane, with a Python client, a replication daemon, a
management console, a native Trino connector, a DuckDB extension and a
benchmark harness. Everything is tested, and it is deployed as Gigahog in three
environments — dev, prod-us and prod-eu. Authentication is opt-in: the server
verifies bearer JWTs against a configured issuer's JWKS and authorizes per
catalog when `HOGLAKE_AUTH_MODE` is `warn` or `enforce`, is its own issuer at
`local` (one key, `hoglake token mint` for each client), and is unauthenticated
at `off`, which is the default. hoglake is a resource server: it issues nothing
on the request path and calls nothing to decide a request. The issuer is a
deployment choice — any identity provider that emits hoglake's token contract;
in PostHog's managed warehouse it is hogtower, PostHog's control plane. See
[docs/auth.md](docs/auth.md).

Known gaps are tracked as [issues](https://github.com/PostHog/hoglake/issues).
The larger ones: [#235](https://github.com/PostHog/hoglake/issues/235) (the
namespace listing still aggregates the manifest per table) and
[#233](https://github.com/PostHog/hoglake/issues/233) (blind partitioned
appends, unguarded until the server flag flips).

## Development

```bash
just test-all      # the server suite, then the pyhoglake suite
just lint-all      # ktlint, ruff check and format, mypy
just dev           # the dev stack plus the server in the foreground
just --list        # everything, including the per-component recipes
```

Requires JDK 25, Docker (the server suite runs Postgres and MinIO through
Testcontainers), [uv](https://docs.astral.sh/uv/) for the Python trees, Node
for the console, and [just](https://github.com/casey/just). Each component
carries its own recipes — `just server test`, `just pyhoglake unit`,
`just webui test`.

The Python trees (`pyhoglake/`, `hedgerow/`, `bench/`, `millrace/`) are the
members of one uv workspace: the root `pyproject.toml` names them, and one
`uv.lock` beside it pins every member's dependencies. `uv sync` and `uv run`
inside a member directory select that member against the root lock; after a
dependency change, `uv lock` (from any member, or `just pyhoglake lock`)
rewrites the one lock. All of them need Python 3.12 or newer.

[AGENTS.md](AGENTS.md) holds the pre-push checklist, the repository invariants
and the working conventions. `main` accepts only signed commits; see
[CONTRIBUTING.md](CONTRIBUTING.md#signed-commits) for the setup.

The wire contract is
[`openapi/hoglake.yaml`](server/src/main/resources/openapi/hoglake.yaml), and
it is the single source of truth: server routes, the Python client, the console
fixtures and hedgerow all conform to it. Change the specification and the
implementations together.

## Docs

| Doc | What |
|---|---|
| [docs/iceberg-federation.md](docs/iceberg-federation.md) | What the Iceberg REST facade requires of v1: field ids, type mapping, transforms, delete encoding, bounds |
| [docs/auth.md](docs/auth.md) | Authentication and authorization: the resource-server model, the modes, the token contract hoglake owns, storage credentials, and what every client supports |
| [docs/auth-roadmap.md](docs/auth-roadmap.md) | The cross-repository checklist of what is left to do on auth, ticked as it lands |
| [docs/auth-tenancy.md](docs/auth-tenancy.md) | Design history behind docs/auth.md: the threat model, per-catalog scopes, and why issuance and S3 vending live outside hoglake |
| [docs/trino-integration.md](docs/trino-integration.md) | The native connector, and the commit shapes that keep Trino writes a translation away |
| [docs/identifier-case.md](docs/identifier-case.md) | Case-preserving, case-insensitive namespace, table, view and column names, resolved by the server: the rule, its rollout and the audit queries (operators: server/README.md §Identifier case) |
| [docs/operational-notes.md](docs/operational-notes.md) | What hoglake changes operationally and what it does not; sizing, and the ceilings to watch |
| [docs/kafka-ingestion.md](docs/kafka-ingestion.md) | Kafka ingestion via staged keying: the design obligations millrace implements |
| [docs/kafka-ingestion-plan.md](docs/kafka-ingestion-plan.md) | The test-led build sequence for the Kafka ingestion design |
| [docs/fuzzing.md](docs/fuzzing.md) | Property testing and fuzzing: hypothesis, kotest-property, cross-language codec vectors |
| [docs/ducklake-defect-ledger.md](docs/ducklake-defect-ledger.md) | The predecessor's production defects, and where hoglake answers each |
| [duckdb-client/DESIGN.md](duckdb-client/DESIGN.md) | The DuckDB extension as built, including its findings against the wire contract |

## License

[MIT](LICENSE)
