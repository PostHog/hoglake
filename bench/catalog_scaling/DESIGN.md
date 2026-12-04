# Catalog Scaling Benchmark

| | |
| --- | --- |
| Specification | v3 draft. v2 (frozen `protocol.json`, archived with local-02) governs local-02. |
| Status | Local phase done (local-02). v3 smoke run done (§7.2). AWS phase not started. |
| Owner | Bill Guowei Yang · last updated 2026-12-04 |
| Driver | [`ladder.py`](ladder.py), [`experiments.py`](experiments.py), [`probes.py`](probes.py), [`report.py`](report.py), [`docker-compose.yml`](docker-compose.yml) |

## 1. Question

> What does a growing catalog cost a user, when the same DuckDB engine
> runs against a DuckLake catalog or a Hoglake catalog?

The benchmark varies one thing, the number of tables in the catalog, and
holds the rest equal: DuckDB v2.0.1, Parquet writer, object store,
Postgres 18.1 and its settings, table shape and workload. It measures
what a user sees: commit latency, whether a scheduled model publishes
while writes continue, how long a new session takes to answer, whether
maintenance completes, and writer memory.

It tests the catalog claims of the Hoglake post. Claims 3
(observability) and 4 (tenant isolation) are out of scope.

| Claim | Hypothesis | Workload |
| --- | --- | --- |
| 1. A service that owns its database can index and look up what it needs | H1: DuckLake commit latency grows with tables; Hoglake's does not. H5: so does a new session's attach + first query. | W1, W2 |
| 1, and the retry-convoy problem the post attributes to file-based logs | H2: under a steady writer, DuckLake model rebuilds stop publishing as the catalog grows; Hoglake's do not. | W3 |
| 2. Server-side maintenance avoids client races | H3: DuckLake commits slow with dropped-table history until expiry, and its expiry and compaction fail at scale. W5: Hoglake's maintenance does not slow writers. | W4, W5 |
| (production defect) | H4: a long-lived DuckLake writer's memory grows with schema churn. | W6 |

Each hypothesis comes from PostHog's production DuckLake catalog (59,004
tables, 4.55M columns), recorded in
[`docs/ducklake-defect-ledger.md`](../../docs/ducklake-defect-ledger.md).
This is not a query-engine benchmark (every line runs the same DuckDB)
and not an ingestion-throughput benchmark.

## 2. Terms

Borrowed from public benchmarks so results read the same way.

| Term | Meaning | From |
| --- | --- | --- |
| SUT | DuckDB + catalog extension + catalog service (Hoglake) + catalog database + object store | TPC-DS [1] |
| Driver | The Python programs that make load and record results; outside the SUT | TPC-DS [1] |
| Line | One catalog configuration under test | ClickBench [5] "system" |
| Scale factor, rung | Total tables in the catalog, live plus dropped; probed at doubling rungs 1K … 32K (59K on AWS) | TPC-DS [1] |
| Population, probe | Building the catalog to a rung (load phase), then measuring at it (transaction phase) | YCSB [4] |
| Task, session, phase | SQL statements; tasks on one connection; concurrent sessions | LST-Bench [2] |
| Longevity, resilience, read/write concurrency | Workload patterns (W4/W6, W5, W3) | LST-Bench [2] |
| Degradation rate S_DR | Mean relative growth of a metric per step (§6) | LST-Bench [2] |
| Full disclosure | Archived protocol, driver, binaries, raw results, catalog dumps, checksums | TPC-DS [1] |

LHBench's *Large File Count* test [3] is the closest public metadata
benchmark; it grows files in one table, this grows tables.

## 3. Lines and setup

| Line | Extension | Catalog |
| --- | --- | --- |
| DuckLake release | `ducklake` 08089b16dc, what DuckDB v2.0.1 installs | Postgres, format 1.1, defaults |
| DuckLake, inlining off (v3) | same, `DATA_INLINING_ROW_LIMIT 0` | Postgres, format 1.1 |
| Hoglake | `duckdb-client` at main f04f85c6 | Hoglake server f04f85c6 on Postgres |
| DuckLake main (spot check only) | `ducklake` c4c50e75, upstream main | Postgres, format 2.0-dev1 |

- **Held equal:** DuckDB `threads=4`, `memory_limit='4GB'`; Postgres
  18.1 with identical flags, one per line; one object store.
- **DuckLake defaults are the headline.** Tuned retries (100 retries,
  20 ms, backoff 1.05) are reported separately, as ClickBench lists
  tuned entries.
- **Why the inlining-off line:** with inlining on, DuckLake creates a
  Postgres table per DuckLake table and schema version even for
  1,000-row inserts (8,051 at 8K). The line separates that cost from
  the rest of DuckLake's design.
- **Table shape:** 77 columns (26 `BIGINT`, 26 `DOUBLE`, 25 `VARCHAR`),
  100 rows; one 1,000-row `hot` table takes all probe writes.
- **Population:** through each line's own extension, in transactions of
  64 tables: create and fill, drop every other one, append once more to
  each survivor (the production create/drop replace pattern, 1:1 live
  to dropped).
- **Not yet covered:** an Iceberg REST catalog line, which the post's
  file-based-log comparison would need.

## 4. Workloads

| ID | Workload | Run | Measured |
| --- | --- | --- | --- |
| W1 | Commit latency | 40 warm-up, then 60 measured 1,000-row appends to `hot` | Commit p50, p95; errors |
| W2 | Attach + first query | 10 new processes: `ATTACH`, `SELECT count(*)` on `static`, a 1,000-row table nothing writes to (v3; v2 read `hot`) | p50 attach, first query, total |
| W3 | Models published under writes | 3 min: writer appends every 1 s; a `CREATE TABLE AS` model starts every 15 s, 60 s timeout | Models published of 12; writer errors |
| W3s | Write-rate sweep (v3) | W3 with the writer every 4 s and every 0.25 s | Same |
| W4 | Dropped history and expiry | 1K live tables; add 0, 2K, 4K, 8K, 16K dropped; W1 after each; expire and clean up; W1 again | Commit p50 per step; expiry time and outcome |
| W5 | Writes during maintenance | 8K catalog: writer every 1 s, 3 min idle then 3 min with compaction, expiry and cleanup every 10 s | Writer p50/p99 idle vs during; maintenance errors |
| W6 | Writer memory | 30 min: writer every 1 s; another session creates, alters, drops tables | Writer RSS |

W1–W3 run at every rung; W4–W6 on their own catalogs.

## 5. Execution rules

1. **Fresh state per run:** a new bucket (`ladder.py new-bucket`, fails
   if it exists) and, in v3, a new database per line
   (`SCALING_PG_DB`), with `pg_stat_statements` read for that database
   only. Never start a catalog service on a restored dump
   whose data paths point at a bucket in use; its cleanup deletes files
   there.
2. **`ANALYZE` after every population step**, before probes, for every
   line. Without it local-01 measured a stale Postgres plan (1.9 s
   before, 15 ms after).
3. **Pre-registered stop rules,** evaluated per line after each rung
   and logged with their inputs: *failed* (W3 under half published, or
   writer errors, at two consecutive rungs), *settled* (commit p50 rising
   over 3 rungs and on its log-log fit while Hoglake is flat), *budget*
   (next build > 2 h or run > 8 h). Hoglake runs to the largest rung any
   DuckLake line reached, at least 16K. Stopped rungs are reported as
   stopped, never extrapolated.
4. **Failures are results.** The driver never retries; only the
   extension does, under the settings in §3.
5. **Freeze before measuring.** Changes after the first measurement are
   dated amendments.

## 6. Metrics

- **Primary:** the measured columns of §4. Latency is driver wall time,
  so it includes extension, network, catalog service and database.
- **Degradation rate** (LST-Bench Eq. 1 [2]), with each step one
  doubling of the catalog: `S_DR = mean((M_i − M_{i−1}) / M_{i−1})`.
  0 is flat; 1 means the metric doubles with the catalog.
- **Explanatory, from `pg_stat_statements`, scoped to the run's
  database (v3):** *session-load rows* (attach plus one query) and
  *warm-commit rows, statements and time* (per measured W1 commit). v2
  divided both together by 100 commits and called it "rows per commit";
  the archived local-01/02 charts use that mixed number.

## 7. Results

### 7.1 local-02 (protocol v2, 2026-12-03)

| Tables | Commit p50, DuckLake / Hoglake | Attach + first query | Models published of 12 |
| ---: | ---: | ---: | ---: |
| 1K | 26 / 29 ms | 0.68 / 0.30 s | 12 / 12 |
| 2K | 29 / 25 ms | 1.16 / 0.34 s | 12 / 12 |
| 4K | 41 / 34 ms | 2.38 / 0.38 s | **0** / 12 |
| 8K | 55 / 24 ms | 4.73 / 0.41 s | **0** / 12 |
| 16K | stopped / 23 ms | stopped / 0.45 s | stopped / 12 |
| 32K | stopped / 26 ms | stopped / 0.49 s | stopped / 12 |

- **S_DR,** DuckLake / Hoglake: commit 0.29 / 0.01; attach + first query
  0.91 / 0.10.
- **W3:** every failed DuckLake attempt hit `ducklake_snapshot_pkey`
  conflicts. 100 retries did not help.
- **W4:** with 16K dropped tables, DuckLake's commit p50 was 79 ms, and
  34 ms after expiry. Its single expiry call failed (`out of shared
  memory`); expiry in slices took 199 s. Hoglake stayed at 23 ms and
  expired 33,771 snapshots in 3.2 s.
- **W5:** DuckLake's compaction ran out of memory after 677 s, and
  writer p99 went from 105 to 465 ms. Hoglake ran 55 of 55 operations,
  writer p99 74 to 83 ms.
- **W6:** writer RSS over 30 minutes, DuckLake 78 → 549 MB, Hoglake
  82 → 98 MB.
- **DuckLake main** (4K/8K spot check): within 20% of release on commit
  latency, same W3 failures, about half release's first-query time.

Full write-up: `benchmark-artifacts/catalog-scaling-20261203/local-02/README.md`.

### 7.2 v3 smoke run (2026-12-04)

Driver v3 at 1K, 2K and 4K. Three lines ran concurrently, each on a
fresh database, with one new bucket. One run per point. Raw results and
charts are in `catalog-scaling-deps/results/smoke-v3/`.

| Tables | Commit p50: release / inlining off / Hoglake | Warm commit, Postgres ms | Session-load rows |
| ---: | ---: | ---: | ---: |
| 1K | 28 / 29 / 23 ms | 8.4 / 8.4 / 0.6 | 555K / 233K / 100 |
| 2K | 27 / 29 / 22 ms | 14.0 / 13.0 / 0.8 | 1.1M / 466K / 1.1K |
| 4K | 34 / 36 / 23 ms | 24.9 / 22.5 / 1.2 | 2.2M / 931K / 2.0K |

| Writer every | Models published of 12 at 1K / 2K / 4K: release | inlining off | Hoglake |
| ---: | ---: | ---: | ---: |
| 4 s | 12 / 12 / 12 | 12 / 12 / 12 | 12 / 12 / 12 |
| 1 s | 12 / 12 / **0** | 12 / 12 / 12 | 12 / 12 / 12 |
| 0.25 s | **0** / **0** / **0** | 12 / 12 / **0** | 12 / 12 / 12 |

Attach plus first query at 4K, re-measured on a static table with one
line running at a time: release 2.52 s, inlining off 0.69 s, Hoglake
0.10 s.

- **Model publishing depends on writer rate, and inlining moves the
  edge.** DuckLake release fails at 1K when the writer commits every
  0.25 s, and at 4K when it commits every second. With inlining off,
  DuckLake publishes up to 4K at 1 s, and fails at 4K at 0.25 s. Every
  failure logged `ducklake_snapshot_pkey` conflicts: 731 in release's
  Postgres, 301 with inlining off. Tuned retries did not change any
  result. Hoglake published every model.
- **Inlining explains most of DuckLake's session start, but not its
  commit.** With inlining off there is one inlined-data table, against
  4,086. Session-load rows fall by 58%, and attach + first query falls
  by 3.7x at 4K. Session-load rows still double with each doubling of
  tables. Warm-commit Postgres time is the same with and without
  inlining, and grows 3x from 1K to 4K, while rows returned per commit
  stay at 318. That fits a scan whose cost grows with the catalog but
  whose result size does not. Hoglake's warm commit is 95 rows in
  0.6–1.2 ms.
- **The v2 W2 probe was confounded.** It read `hot`, and on Hoglake the
  first query lists that table's files. Those files grow with every
  probe write: 1,939 at 4K in this run. Read on `hot`, Hoglake's attach
  + first query was 0.59 s at 4K; on `static` it was 0.10 s. local-02's
  Hoglake W2 growth (0.30 → 0.49 s) is mostly this effect. DuckLake's
  W2 cost is catalog-wide and did not change with the table read.

## 8. Before publishing

- **Run the AWS phase:** us-east-1, one DuckDB host and one catalog
  database host per line, S3, rungs to 59K, three passes in randomized
  order, median and range reported. Inputs needed: production DuckLake
  Postgres setup, credentials (`aws sso login --profile mw-dev-write`),
  approval of the $300 cap.
- **Freeze v3** (this document's v3 items) before the AWS phase.
- **Disclose configuration** next to every chart: DuckLake defaults,
  inlining on and off, the retry settings, one table shape.
- **Ask the DuckLake maintainers to review the setup** before
  publishing, as Raasveldt et al. [6] recommend for comparisons run by
  one system's authors.
- **Charts for the post:** commit p50 against tables (W1), and models
  published under writes (W3). This document is the linked
  full-disclosure appendix.

## 9. Limitations

- **Local results are shape, not capacity.** One run per point on one
  laptop (Docker capped at 5 CPUs, 8 GiB), with ladders sharing it.
- **The authors build Hoglake.** Mitigations: same engine, DuckLake at
  released defaults plus tuned and inlining-off variants, pinned
  binaries, published raw results.
- **One table shape.**
- **W3 depends on writer cadence**, which is why the sweep exists.
- **local-02's W2 read `hot`** (§7.2); its Hoglake growth reflects
  `hot`'s file count, not catalog size.
- **W2 is cold only on the client.** The catalog database's cache stays
  warm.

## References

1. TPC. *TPC Benchmark DS Standard Specification* v4.0.0, 2024. https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf
2. J. Camacho-Rodríguez et al. *LST-Bench: Benchmarking Log-Structured Tables in the Cloud*. SIGMOD 2024. https://arxiv.org/abs/2305.01120
3. P. Jain et al. *Analyzing and Comparing Lakehouse Storage Systems*. CIDR 2023. https://vldb.org/cidrdb/papers/2023/p92-jain.pdf
4. B. F. Cooper et al. *Benchmarking Cloud Serving Systems with YCSB*. SoCC 2010. https://github.com/brianfrankcooper/YCSB/wiki/Core-Workloads
5. ClickHouse. *ClickBench*. https://github.com/ClickHouse/ClickBench
6. M. Raasveldt et al. *Fair Benchmarking Considered Difficult*. DBTest 2018. https://pdet.github.io/assets/papers/benchmarking.pdf
7. DuckLake: [manifesto](https://ducklake.select/manifesto), [configuration](https://www.ducklake.select/docs/stable/duckdb/usage/configuration), [data inlining](https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining), [conflict resolution](https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution)
