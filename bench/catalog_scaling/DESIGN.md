# Catalog Scaling Benchmark: design and specification

| | |
| --- | --- |
| Specification | v2, implemented by [`protocol.json`](protocol.json) (`catalog-scaling-v2` plus the 2026-12-03 amendment) |
| Status | Local phase complete (local-01 superseded, local-02 current). AWS phase not started. |
| Owner | Bill Guowei Yang |
| Last updated | 2026-12-03 |
| Driver | [`ladder.py`](ladder.py), [`experiments.py`](experiments.py), [`probes.py`](probes.py), [`report.py`](report.py), [`docker-compose.yml`](docker-compose.yml) |
| Results | `benchmark-artifacts/catalog-scaling-20261203/` (local-02), `benchmark-artifacts/catalog-scaling-20261124/` (local-01) |

`protocol.json` is the frozen, machine-readable form of this document. If
the two disagree, `protocol.json` governs the run it was frozen for, and
this document is corrected.

## 0. Summary

The Catalog Scaling Benchmark measures what a growing catalog costs a
user. It runs one query engine, DuckDB v2.0.1, against different
lakehouse catalogs and varies one thing: the number of tables in the
catalog. Everything else is held equal: engine, extension loading,
Parquet writer, object store, Postgres version and settings, table
shape, and workload.

It answers five questions, each as a pass/fail hypothesis (§1.2):
whether commit latency, model publishing under concurrent writes,
dropped-table history, maintenance and writer memory stay flat as a
catalog grows from 1K to production size (59,004 tables, 4.55M
columns).

The design borrows its vocabulary from public benchmarks. The system
under test, driver and full-disclosure terms come from TPC-DS. The
task, session, phase and workload hierarchy, the workload patterns and
the stability metric come from LST-Bench. The scaling-tier idea comes
from YCSB, the metadata-scaling micro-benchmark from LHBench, and the
reproducibility and caveat conventions from ClickBench. The fairness
checklist of Raasveldt et al. is applied in Appendix B. §2 maps each
term.

## 1. Purpose and scope

### 1.1 Question

> What is the user-facing cost of catalog size: the same DuckDB engine
> against a DuckLake catalog or a Hoglake catalog, with nothing else
> varied?

"User-facing" means what a DuckDB user sees: commit latency, whether a
scheduled model rebuild publishes, how long a new session takes to
attach and answer, writer memory, and whether maintenance completes.

### 1.2 Hypotheses

Each hypothesis comes from an observation on PostHog's production
DuckLake catalog (59,004 tables, 4.55M columns), recorded in
[`docs/ducklake-defect-ledger.md`](../../docs/ducklake-defect-ledger.md).

| ID | Hypothesis | Production observation | Workload |
| --- | --- | --- | --- |
| H1 | DuckLake commit latency grows with total tables; Hoglake's does not. | Ledger #2: the commit path loads catalog-wide statistics; 190–264 s commits under concurrent load at 59K tables. | W1 |
| H2 | DuckLake model rebuilds stop publishing under a steady writer once the catalog is large; Hoglake's continue. | Ledger #2: each conflict retry re-pays the statistics load. | W3 |
| H3 | DuckLake commit latency grows with dropped-table history until expiry; Hoglake's does not. | Ledger #4: 99.4% of statistics rows belonged to dropped tables. | W4 |
| H4 | A long-lived DuckLake writer's memory grows with schema churn; Hoglake's settles. | Ledger #3: about 12.6 GiB/h RSS growth, OOM loop on a 48 GiB container. | W6 |
| H5 | Attach and first query grow with catalog size on DuckLake; on Hoglake they stay near constant. | Session start reads catalog-wide metadata. | W2 |

Writes during maintenance (W5) is a guard. Hoglake runs maintenance as a
server-side service, and W5 checks that this does not slow writers.

### 1.3 Non-goals

- **Query engine performance.** This is not TPC-DS or ClickBench. Every
  line uses the same DuckDB build, and queries are trivial.
- **Data-plane throughput and cost.** The realtime benchmark
  (`benchmark-artifacts/realtime-20261109/`) covers ingestion, modeling
  and serving cost.
- **Scaling compute.** YCSB's Tier 2 adds machines. Here the machines
  are fixed and the catalog grows.
- **Price/performance.** Cost is recorded for the AWS phase (§8.2) as
  accounting, not as a metric.

## 2. Relationship to public benchmarks

| Benchmark | What we borrow | What differs here |
| --- | --- | --- |
| **TPC-DS** v4.0.0 [1] | System Under Test (SUT, Clause 8.2), driver as "a logical entity" outside the SUT (Clause 7.2.1), Data Maintenance, Full Disclosure Report (FDR, Clause 10), execution rules that fail a run when a test fails (Clause 7.4) | The scale factor is the number of tables in the catalog, not rows of data. There is no priced configuration. |
| **LST-Bench** [2] | Hierarchy: a *task* is a sequence of SQL statements, a *session* is a sequence of tasks on one connection, a *phase* is a group of concurrent sessions, a *workload* is a sequence of phases. Workload patterns: longevity, resilience, read/write concurrency. Stability metric S_DR (Eq. 1). | LST-Bench grows *data* inside tables; this benchmark grows the *number of tables*. Its iterations are repeated phases over time; ours are rungs of catalog size (§7.2). |
| **LHBench** [3] | The *Large File Count* test, which "exercises differences in metadata handling" by growing file count from 1,000 to 200,000 | We grow tables and catalog history, and measure commits and session start, not scan planning. |
| **YCSB** [4] | Separate *load* and *transaction* phases; Tier 2 "Scaling" asks whether performance "should remain constant" as the system grows | YCSB scales servers with data; we scale catalog size with fixed hardware and a fixed offered load. |
| **ClickBench** [5] | Reproducibility as a goal; default settings for the headline, tuned results reported separately; partial results recorded rather than dropped; a plain list of limitations | ClickBench measures query latency over one fixed table. |
| **Fair Benchmarking Considered Difficult** [6] | The 9-group fairness checklist, applied in Appendix B | — |
| **DuckLake manifesto** [7] | The claims under test: metadata in a SQL *catalog database*, a commit as "a single SQL transaction in the catalog database" | The manifesto contains no benchmark numbers. |

### 2.1 Terms used in this document

| Term | Meaning here | Source |
| --- | --- | --- |
| Line | One catalog configuration under test: DuckLake release, DuckLake main, Hoglake | ClickBench "system" |
| SUT | DuckDB process + catalog extension + catalog service (Hoglake only) + catalog database + object store (§3.1) | TPC-DS 8.2 |
| Driver | The Python programs that create load and record results; not part of the SUT | TPC-DS 7.2.1 |
| Scale factor (SF) | Total tables in the catalog, live plus dropped | TPC-DS 3.1 |
| Rung | One scale factor at which probes run: 1K, 2K, 4K, 8K, 16K, 32K (local); up to 59K (AWS) | — |
| Ladder | Growing one catalog rung by rung and probing at each | — |
| Population | Creating, filling and dropping tables to reach a rung (the load phase) | YCSB load phase |
| Probe | A measured workload run at a rung (the transaction phase) | YCSB transaction phase |
| Task, session, phase, workload | As in LST-Bench (§2, row 2) | LST-Bench §3.1 |
| Data maintenance | Compaction, snapshot expiry and file cleanup | TPC-DS Clause 5; LST-Bench §2.2.3 |
| Stop rule | A pre-registered condition that ends a line's ladder | — |
| Run | One execution of the protocol on a fresh stack and bucket (local-01, local-02) | — |
| Pass | One run of every line in the AWS phase; three passes are planned | — |
| Full disclosure | The archived run: protocol, driver, binaries, raw results, catalog dumps, write-up, checksums (§9) | TPC-DS Clause 10 |

## 3. System under test

### 3.1 SUT definition

```
          driver (Python, outside the SUT)
              │  SQL over one DuckDB connection per session
┌─────────────▼──────────────────────────────────────────────────┐
│ DuckDB v2.0.1 process: threads=4, memory_limit=4GB, httpfs      │
│   └─ catalog extension (ducklake or hoglake)                    │
│         │                                │                       │
│   DuckLake: postgres_scanner ──► catalog database (Postgres)     │
│   Hoglake:  REST ──► Hoglake server ──► catalog database (Postgres)
│         │                                                        │
│         └──────────── Parquet data files ──► object store        │
└──────────────────────────────────────────────────────────────────┘
```

Each line has its own catalog database (Postgres 18.1, identical flags,
one container or host per line). All lines share one object store, with a
separate bucket per run and a separate prefix per line and catalog.

### 3.2 Lines

| Line | Extension | Catalog | Role |
| --- | --- | --- | --- |
| DuckLake release | `ducklake` 08089b16dc, the build DuckDB v2.0.1 installs | format 1.1 | Full ladder |
| DuckLake main | `ducklake` c4c50e75 (upstream main, 2026-11-27), built for DuckDB v2.0.1 | format 2.0-dev1 | 4K/8K spot check (amendment of 2026-12-03) |
| Hoglake | `duckdb-client` at PostHog/hoglake main f04f85c6, built for DuckDB v2.0.1 | Hoglake server f04f85c6, PostgreSQL backend | Full ladder |

Binaries are pinned by SHA-256 in `protocol.json` and archived with each
run. Every DuckLake line runs with data inlining at its default (on,
10-row limit [8]). The headline uses the default retry settings
(`ducklake_max_retry_count` 10, `ducklake_retry_wait_ms` 100,
`ducklake_retry_backoff` 1.5 [8]). A tuned setting (100 retries, 20 ms,
1.05) is reported separately, as ClickBench lists tuned entries
separately.

### 3.3 Held equal

| Setting | Value |
| --- | --- |
| Query engine | DuckDB v2.0.1 (8d78114e90), Python package `duckdb==2.0.1` |
| Session settings | `threads=4`, `memory_limit='4GB'`, UTC |
| Catalog database | Postgres 18.1: `shared_buffers=1GB`, `work_mem=64MB`, `effective_cache_size=3GB`, `pg_stat_statements` on, autovacuum at defaults |
| Planner statistics | `ANALYZE` of the whole catalog database after each population step (§6.3) |
| Object store | One MinIO (local) or S3 (AWS); one bucket per run |
| Table shape and workload | §4 and §5, identical for every line |

### 3.4 Driver

The driver is not part of the SUT. It opens one DuckDB connection per
session, times each statement with a monotonic clock, and reads
Postgres's `pg_stat_statements` and `pg_stat_database` only between
probes. Sessions that model a new user (W2, W6's writer) run in separate
OS processes, so no client cache is shared.

## 4. Scaling model and population

### 4.1 Scale factor

SF is the total number of tables in the catalog, live plus dropped.
Rungs double: 1K, 2K, 4K, 8K, 16K, 32K in the local phase. The AWS
phase adds production size, 59K.

### 4.2 Table shape

Every table has 77 columns (production: 4.55M columns over 59,004
tables): 26 `BIGINT`, 26 `DOUBLE` and 25 `VARCHAR` columns, and 100
rows. Each catalog also has one `hot` table with 1,000 rows. All probes
write to `hot`.

### 4.3 Population (load phase)

Population reproduces the production report-table pattern
(create/drop replace). In transactions of 64 tables, the driver creates
and fills each table, drops every other one, and appends once more to
each survivor. The ratio of live to dropped tables is 1:1. All population
goes through the line's own DuckDB extension, never directly to the
catalog database.

### 4.4 Catalog snapshot

After each rung's probes, the driver saves a `pg_dump` of the catalog
database. Data files stay in the run's bucket. A restored dump must only
be served against a fresh bucket or prefix holding a copy of the
objects. §6.6 explains why.

## 5. Workloads

Workloads use LST-Bench's hierarchy. Times are per rung unless stated.

| ID | Name | Pattern | Phase structure | Measured |
| --- | --- | --- | --- | --- |
| W1 | Commit latency | — (YCSB-style single-operation probe) | 1 session; 1 task of 40 warm-up and 60 measured appends of 1,000 rows to `hot`, sequential | Commit p50, p95, errors; Postgres activity |
| W2 | Attach and first query | Cold session start | 10 sessions, each in a new process: `ATTACH`, then `SELECT count(*)` on `hot` | Attach p50, first-query p50, total p50 |
| W3 | Model publish under writes | Read/write concurrency (LST-Bench WP3) | 1 phase, 2 concurrent sessions, 3 minutes: a writer appends 1,000 rows once a second; a modeler starts a `CREATE TABLE AS` model (a 97-group aggregate over `hot`) every 15 s (60 s timeout) | Models published of scheduled; writer errors; build time; default and tuned retries |
| W4 | Dropped-table growth and expiry | Longevity (LST-Bench WP1) | 1K live tables; dropped tables added in steps 0, 2K, 4K, 8K, 16K; W1 after each step; then expire snapshots and clean up; W1 again | Commit p50 per step; expiry wall time and outcome |
| W5 | Writes during maintenance | Resilience, maintenance concurrent with writes (LST-Bench WP2, Optimize task) | At the last common rung (8K): writer once a second for 3 minutes idle, then 3 minutes while a maintainer runs compaction, expiry and cleanup every 10 s | Writer p50/p99 idle and during; maintenance operations and errors |
| W6 | Writer memory under schema churn | Longevity, resource | 30 minutes: a long-lived writer process appends once a second; another session creates, alters and drops a table about once a second | Writer RSS every 5 s; writes and errors |

W1–W3 run at every rung of the ladder. W4 uses its own catalog. W5 runs
on an 8K catalog per line. W6 uses its own small catalog.

The protocol also specifies a W3 write-rate sweep (0.25, 1 and 4
commits/s at 1K, the last DuckLake rung and the rung between). It has
not been run in either local run (§11).

## 6. Execution rules

### 6.1 Run setup

A run starts from a fresh stack (`docker compose down -v`, then `up`)
and a fresh bucket made with `ladder.py new-bucket`. That command fails
if the bucket exists. Every binary is built from a recorded commit and
smoke-tested before any measurement: the Hoglake extension's live
suite, and a driver smoke run on every line. The protocol is frozen and
committed before the first measurement. Any later change is a dated
amendment, committed before the measurement it governs.

### 6.2 Order and concurrency

| Phase | Order |
| --- | --- |
| Local | The ladders run concurrently. W4 runs concurrently for all lines. W5 and W6 run one line at a time. The DuckLake main spot check runs paired with a fresh DuckLake release catalog. |
| AWS | Each line has its own DuckDB host and catalog database host. Three passes in randomized line order. |

### 6.3 Statistics rule

The driver runs `ANALYZE` on each line's whole catalog database after
every population step and before the probes that follow: each rung,
each W4 step and its expiry phase, and the setup of W5 and W6. Its
duration is recorded as `analyze_s`. Without this rule, local-01
measured one Postgres plan chosen from stale statistics rather than the
catalog design: Hoglake's table listing took 1.9 s at 4K before
`ANALYZE` and 15 ms after.

### 6.4 Stop rules (pre-registered)

The driver evaluates the rules after every rung, per line, before
building the next rung. It writes each decision and its inputs to
`decisions.jsonl`.

| Rule | Condition | Effect |
| --- | --- | --- |
| Failed | Two consecutive rungs where W3 publishes fewer than half its scheduled models, or default-retry writes return errors | Stop that DuckLake line |
| Settled | Commit p50 rose across at least 3 rungs, the newest rung is within 25% of a log-log fit of the earlier ones, and Hoglake's commit p50 is within 1.5x of its 1K value | Stop that DuckLake line |
| Budget | The projected next build exceeds 2 hours, or the run exceeds 8 hours | Stop the line |
| Hoglake | Hoglake continues to the largest rung any DuckLake line reached, and at least 16K, within budget | — |

A stop is a result. The missing rungs are reported as "stopped", as
ClickBench reports missing values as null, never extrapolated in tables.

### 6.5 Failures are results

The driver never retries a failed statement on its own. Commit errors,
model failures and maintenance errors are counted and their first error
lines are kept. Retries happen only inside an extension, under the
settings in §3.2.

### 6.6 Bucket safety

Never start a catalog service on a restored catalog database whose data
paths point at a bucket in use. The service's expiry and cleanup will
delete files there. Each run has its own bucket for this reason.

## 7. Metrics

### 7.1 Primary metrics

| Metric | Definition | Workload |
| --- | --- | --- |
| Commit latency | p50 and p95 of wall time for one 1,000-row append, over the 60 measured appends | W1 |
| Models published | Models published ÷ models scheduled, default retries; tuned reported separately | W3 |
| Attach + first query | p50 over 10 new sessions of `ATTACH` plus the first query | W2 |
| Dropped-history cost | Commit p50 at each W4 step, and after expiry and cleanup | W4 |
| Expiry | Wall time and outcome of each line's documented expiry and cleanup | W4 |
| Writer under maintenance | Writer p50/p99 idle and during maintenance; maintenance operations and errors | W5 |
| Writer memory | RSS at start, 15 and 30 minutes; slope over the last 25 minutes (MB/min) | W6 |

Latency is wall time measured in the driver, so it includes the
extension, the network, the catalog service and the catalog database.

### 7.2 Stability metric

The degradation rate is adapted from LST-Bench [2, Eq. 1]:

```
S_DR = (1/n) · Σ_{i=1..n} (M_i − M_{i−1}) / M_{i−1}
```

LST-Bench's iterations are repeated phases over time. Here iteration
*i* is the *i*-th rung, and each rung doubles the catalog. So S_DR is the
mean relative growth of metric *M* per doubling. For W4, *i* is the
dropped-table step. A stable line has S_DR near 0. A metric that doubles
with every doubling of the catalog has S_DR of 1.

### 7.3 Explanatory metrics (not headline)

These come from `pg_stat_statements` over a W1 probe. They explain the
primary metrics and are never compared on their own.

- **Postgres statements and execution time per commit.**
- **Catalog rows read.** Up to v2, `report.py` divides all rows Postgres
  returned during the W1 session by its 100 commits. That number mixes
  two different costs. One is a once-per-session load: on DuckLake at
  8K, the Postgres extension's schema scan and DuckLake's column
  definitions, 3.2M rows. The other is the warm per-commit work: about
  320 rows on DuckLake, 95 on Hoglake. Specification v3 reports the two
  separately as *session-load rows* and *warm-commit rows*. The archived
  "rows per commit" charts for local-01 and local-02 use the mixed
  definition.

### 7.4 Samples and repetitions

The local phase is one run per point. Each probe takes many samples (60
commits, 10 sessions, 180–320 writer commits per 3-minute phase). The AWS phase is three passes. Its
reports give the median of the three per-pass values and their range.

## 8. Phases

### 8.1 Local phase (done)

| | |
| --- | --- |
| Host | Apple M-series laptop, 12 cores, 48 GiB; Docker Desktop VM capped at 5 CPUs and 8 GiB |
| SUT placement | Postgres ×3, MinIO and the Hoglake server in Docker; DuckDB processes on the host |
| Runs | local-01 (2026-11-24, protocol v1, superseded), local-02 (2026-12-03, protocol v2) |
| What it can show | Shape: what grows with catalog size, and what fails |
| What it cannot show | Capacity at production size; behavior with separate hosts and network latency |

### 8.2 AWS phase (planned, not started)

| Item | Plan | Status |
| --- | --- | --- |
| Region | us-east-1 | — |
| Topology | Per line: one DuckDB host and one catalog database host; Hoglake's server on its catalog host or its own host (to decide); one S3 bucket per run | Instance types to decide |
| Catalog database | Matched to production DuckLake's Postgres (RDS or self-managed, size) | **Input needed** |
| Rungs | 1K to 32K, plus 59K (production) | — |
| Repetitions | Three passes, randomized line order | — |
| Budget | $300 cap, with cost evidence and a teardown record as in the realtime archive | **Approval needed** |
| Access | `aws sso login --profile mw-dev-write` | **Credentials needed** |

Before provisioning, the AWS specification will be frozen as protocol
v3. It will include the explanatory-metric change in §7.3.

## 9. Reporting and full disclosure

Each run is archived under `benchmark-artifacts/catalog-scaling-<date>/`,
following the intent of TPC's Full Disclosure Report:

| Path | Contents |
| --- | --- |
| `local-NN/README.md` | Write-up: lines, results tables, charts, comparison with earlier runs, limits, how to reproduce |
| `local-NN/*.jsonl` | Raw results per line and workload; `decisions.jsonl`; `notes.jsonl` for anything recorded during the run |
| `local-NN/snapshots/` | `pg_dump` of every line's catalog at every rung |
| `local-NN/charts/`, `summary.json` | Output of `report.py` |
| `driver/` | The exact driver files, plus `git format-patch` from the base commit |
| `extensions/` | Every extension binary measured |
| `provenance.json` | Versions, commits, SHA-256 of binaries, image digests, host, dates |
| `SHA256SUMS` | Checksums of every file; verify with `shasum -a 256 -c SHA256SUMS` |

Corrections never rewrite a measurement. A corrected or superseded
write-up gets a dated note at the top and a "Corrections" section that
cites its evidence.

## 10. Results to date (local-02)

| SF | Commit p50, DuckLake release / Hoglake | Attach + first query | Models published (of 12) |
| ---: | ---: | ---: | ---: |
| 1K | 26 / 29 ms | 0.68 / 0.30 s | 12 / 12 |
| 2K | 29 / 25 ms | 1.16 / 0.34 s | 12 / 12 |
| 4K | 41 / 34 ms | 2.38 / 0.38 s | 0 / 12 |
| 8K | 55 / 24 ms | 4.73 / 0.41 s | 0 / 12 |
| 16K | stopped / 23 ms | — / 0.45 s | — / 12 |
| 32K | stopped / 26 ms | — / 0.49 s | — / 12 |

| Stability (S_DR, §7.2) | DuckLake release | Hoglake |
| --- | ---: | ---: |
| Commit p50 per doubling (W1) | 0.29 (1K–8K) | 0.01 (1K–32K) |
| Attach + first query per doubling (W2) | 0.91 | 0.10 |
| Commit p50 per dropped step (W4) | 0.34 | 0.03 |

| Other workloads | DuckLake release | Hoglake |
| --- | --- | --- |
| W4: commit p50 at 0 / 16K dropped / after expiry | 25 / 79 / 34 ms | 21 / 23 / 22 ms |
| W4: expiry | single call failed (`out of shared memory`); 64-version slices took 199 s | 33,771 snapshots in 3.2 s |
| W5: writer p99 idle / during maintenance | 105 / 465 ms; compaction ran out of memory after 677 s | 74 / 83 ms; 55 of 55 operations succeeded |
| W6: RSS start / 30 min; slope | 78 / 549 MB; about 14 MB/min | 82 / 98 MB; under 0.1 MB/min |

Against H1–H5 (§1.2), all five hold in the local phase for DuckLake
release. In the DuckLake main spot check (4K, 8K), main's commit p50 was
within 20% of release's, and its W3 models failed the same way. Its first
query was about half release's: 1.28 s against 2.59 s at 8K. Details are in `catalog-scaling-20261203/local-02/README.md`.

## 11. Limitations and threats to validity

- **One run per point**, on one laptop, with every container on one
  Docker VM. The DuckLake and Hoglake ladders shared it up to 8K.
- **The author builds one of the systems.** Hoglake is developed by the
  team running this benchmark. As ClickBench says of itself, "it is easy
  to accidentally misrepresent some systems." Mitigations: the same
  engine for every line, DuckLake at its released defaults, tuned
  DuckLake retries reported, pinned binaries, and published raw results.
- **DuckLake data inlining stays on**, as a user gets it. Inlining
  creates one Postgres table per DuckLake table and schema version [8],
  and that drives DuckLake's session-load cost (§7.3). An
  inlining-off variant would separate this effect; it is not specified.
- **W3 depends on cadence.** DuckLake retries an insert-only conflict in
  the catalog without rewriting files [9]. Whether a model publishes
  depends on its commit time against the writer's one-second interval.
  The write-rate sweep that would show this has not run.
- **One table shape** (77 columns, 100 rows). Wider or narrower tables
  change per-table catalog cost.
- **The archived "rows per commit"** mixes session load with commit work
  (§7.3).
- **W5 catalogs differ.** DuckLake's 8K catalog had been through the
  ladder probes; Hoglake's was freshly built to 8K.

## 12. Open decisions

1. AWS phase inputs: production catalog database setup, credentials,
   budget approval (§8.2).
2. Relabel "rows per commit" in the archived write-ups and charts, or
   leave them with this document's note (§7.3).
3. Run the W3 write-rate sweep, locally or only on AWS.
4. Add a DuckLake data-point at 16K as an amendment, beyond the stop
   rule.
5. Add an inlining-off DuckLake line.

## Appendix A. Hypotheses and production evidence

| Ledger entry | Hypothesis | Local-02 result |
| --- | --- | --- |
| #2 Commit path loads catalog-wide statistics | H1, H2 | Commit p50 26 → 55 ms (1K → 8K). The per-commit statistics read sequentially scans `ducklake_table_column_stats` (616K rows at 8K), which has no index. W3 published 0 of 12 at 4K and 8K. |
| #3 Schema cache never evicts | H4 | RSS 78 → 549 MB in 30 minutes |
| #4 Statistics for dropped tables kept until expiry | H3 | Commit p50 25 → 79 ms with 16K dropped tables; 34 ms after expiry |
| #1 Inlined-table GC unreachable | (context for §11) | 8,051 inlined-data tables in the 8K catalog's schema |

## Appendix B. Fairness checklist (Raasveldt et al. [6], Appendix A)

| Group | Item | Status here |
| --- | --- | --- |
| Choosing your benchmarks | Benchmark covers whole evaluation space | Partial: six workloads over catalog size; one table shape |
| | Justify picking benchmark subset | §1.2: each workload maps to a production observation |
| | Benchmark stresses functionality in the evaluation space | Yes: every workload grows or churns catalog metadata |
| Reproducible | Hardware configuration | §8; `provenance.json` |
| | DBMS parameters and version | §3.2, §3.3; `docker-compose.yml` |
| | Source code or binary files | Driver patches and extension binaries archived (§9) |
| | Data, schema & queries | Generated by the driver (§4, §5); catalog dumps archived |
| Optimization | Compilation flags | Release builds; DuckDB v2.0.1 stamp via `OVERRIDE_GIT_DESCRIBE` |
| | System parameters | Identical Postgres flags; DuckLake defaults, tuned retries reported separately |
| Apples vs apples | Similar functionality | Same engine, same SQL, same transactional semantics |
| | Equivalent workload | Same driver code for every line |
| Comparable tuning | Different data | One table shape only (§11) |
| | Various workloads | Six workloads |
| Cold/warm/hot runs | Differentiate between cold, warm and hot runs | W1 is warm (40 warm-up appends discarded). W2 is cold for the client process; the catalog database's cache stays warm. |
| | Cold runs: flush OS and CPU caches | Not done for the catalog database; noted here |
| | Warm runs: describe what is measured, and how | §5, §7.1 |
| | Hot runs: ignore initial runs | W1 discards 40 warm-up appends |
| Preprocessing | Ensure preprocessing is the same between systems | Population through each line's own extension, same pattern |
| | Be aware of automatic index creation | DuckLake statistics tables have no index; noted in Appendix A |
| Ensure correctness | Verify results | Row counts checked in smoke runs; the Hoglake extension's live suite passes |
| | Test different data sets | No (§11) |
| | Corner cases work | Covered by the extension suites, not by this benchmark |
| Collecting results | Do several runs to reduce interference | Not yet: one run locally; three passes planned on AWS |
| | Check standard deviation for multiple runs | Planned for the AWS phase (§7.4) |

## References

1. Transaction Processing Performance Council. *TPC Benchmark DS
   Standard Specification*, v4.0.0, November 2024.
   https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf
2. J. Camacho-Rodríguez, A. Agrawal, A. Gruenheid, A. Gosalia,
   C. Petculescu, J. Aguilar-Saborit, A. Floratou, C. Curino,
   R. Ramakrishnan. *LST-Bench: Benchmarking Log-Structured Tables in the
   Cloud*. Proc. ACM Manag. Data 2(1), 2024 (SIGMOD 2024).
   https://arxiv.org/abs/2305.01120 · https://github.com/microsoft/lst-bench
3. P. Jain, P. Kraft, C. Power, T. Das, I. Stoica, M. Zaharia. *Analyzing
   and Comparing Lakehouse Storage Systems*. CIDR 2023.
   https://vldb.org/cidrdb/papers/2023/p92-jain.pdf ·
   https://lhbench.cs.berkeley.edu/
4. B. F. Cooper, A. Silberstein, E. Tam, R. Ramakrishnan, R. Sears.
   *Benchmarking Cloud Serving Systems with YCSB*. SoCC 2010.
   https://doi.org/10.1145/1807128.1807152 ·
   https://github.com/brianfrankcooper/YCSB/wiki/Core-Workloads
5. ClickHouse. *ClickBench: a Benchmark for Analytical Databases*.
   https://github.com/ClickHouse/ClickBench
6. M. Raasveldt, P. Holanda, T. Gubner, H. Mühleisen. *Fair Benchmarking
   Considered Difficult: Common Pitfalls in Database Performance
   Testing*. DBTest 2018. https://doi.org/10.1145/3209950.3209955
7. M. Raasveldt, H. Mühleisen. *The DuckLake Manifesto*.
   https://ducklake.select/manifesto
8. DuckLake documentation: configuration and data inlining.
   https://ducklake.select/docs/stable/duckdb/usage/configuration ·
   https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining
9. DuckLake documentation: conflict resolution.
   https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution
