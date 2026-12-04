# Mixed Workload Benchmark v2

| | |
| --- | --- |
| Status | Design draft. Not frozen, not run. Replaces mixed v1's Hoglake/DuckLake pairing. |
| Owner | Bill Guowei Yang · 2026-12-04 |
| Supporting benchmark | [Catalog scaling](DESIGN.md): the mechanism behind this benchmark's results |
| Predecessor | mixed v1, `benchmark-artifacts/realtime-20261109/mixed-v1-*` |

## 1. Question and story

> On PostHog's workload (continuous event ingestion, scheduled models and
> dashboard queries at once), how much load does each lakehouse catalog
> sustain on the same hardware and engine, at today's catalog size and
> at production size?

The Hoglake post is about the metadata layer. So every line uses the
same query engine (DuckDB v2.0.1) and the same hardware. Only the
catalog and its native ingestion path differ. The intended headline:

> At 59K tables, a DuckLake stack stops keeping modeled data fresh at
> M× PostHog's commit load; Hoglake sustains N× on the same engine and
> hardware.

The catalog's load is commits, not rows: how often writers commit, how
many commit at once, how large the catalog is, and model commits landing
between ingestion commits. So the benchmark keeps those at production
level and scales down row volume and engine hardware (§4.2).

Catalog scaling explains *why* (per-commit catalog cost, session load,
snapshot conflicts). This benchmark shows *what it costs a user*.

### What changed from mixed v1

| | Mixed v1 | Mixed v2 |
| --- | --- | --- |
| Engine | Hoglake on Trino, DuckLake on DuckDB 1.5.6 | DuckDB v2.0.1 on every line |
| Ingestion | Benchmark writer | Millpond's production sink code, driven by the replay |
| Lines | Hoglake, DuckLake | Hoglake, DuckLake, Iceberg |
| Load | 1× only, 10K rows/s | Production commit load at 1/10 row volume; steps 1×, 2×, 4×, 8×, bisect; plus single-load sweeps |
| Catalog database | Postgres in the pod | RDS matched to production |

Mixed v1's query and S3-request gaps came from Trino vs DuckDB, not the
catalog. Its modeling gap (74 against 7 of 76 models at 10K tables) is
the catalog effect v2 sets out to measure cleanly.

## 2. Lines

| Line | Ingestion | Models and queries | Catalog | Maintenance |
| --- | --- | --- | --- | --- |
| DuckLake | Millpond DuckLake sink (DuckDB) | DuckDB + `ducklake` 08089b16dc | Postgres | DuckLake's calls, as production schedules them |
| Hoglake | Millpond Hoglake sink (pyhoglake, no engine) | DuckDB + Hoglake extension | Hoglake server on Postgres | Server-side loops |
| Iceberg | Millpond at tag `final-iceberg` with icebox: writers upload Parquet and register files in Postgres; one icebox daemon per table commits them every 60 s | DuckDB `iceberg` extension | Lakekeeper REST on Postgres | PyIceberg snapshot expiry (DuckDB cannot compact Iceberg; disclosed) |

- **DuckLake** runs the latest release (DuckDB v2.0.1), not the older
  version production runs, so the result reflects DuckLake today.
- **Iceberg** uses the ingestion PostHog actually built for it and ran
  until June 2026: Millpond writers plus the icebox single-committer
  daemon. icebox exists because Millpond's direct PyIceberg sink did not
  survive production concurrency: PostHog's Lakekeeper stress test
  projected about 33% of flushes exhausting retries at 32 writers per
  table (`millpond` `tests/stress/FINDINGS.md`). The post can cite that
  finding for the "retry convoy" claim; this benchmark does not rerun it.
- **Engine:** production Hoglake queries run on Truffle (PostHog's
  Trino). The post is about the metadata layer, so no line varies the
  engine.

## 3. System under test

| Component | Per line |
| --- | --- |
| Engine and Millpond host | 1× `r7gd.8xlarge` (32 vCPUs, 256 GiB), sized for 1/10 row volume |
| Catalog database | RDS `db.m8gd.2xlarge`, Postgres 16, multi-AZ, 500 GB: production megaduck's configuration |
| Object store | S3, one bucket prefix per run |
| Region | us-east-1, one availability zone for compute |

The catalog database stays at production size: it is the system under
test. Multi-AZ adds synchronous replication to every catalog commit, as
in production. All lines get it.

## 4. Workload

- **Seed:** 100M event rows from the ClickBench corpus (mixed v1's seed).
- **Catalog fixture:** 1,000 live tables plus retired tables to 10K or
  59K total, 100 rows and 64 columns each (mixed v1's fixture).
- **Ingestion:** no Kafka. A harness runs Millpond's sink code (`make_sink`
  and `write()`, icebox's writer client for Iceberg) behind a copy of its
  accumulate-and-flush loop, fed by the replay. Kafka consumption costs
  the same on every line and is not the catalog. Acknowledgement is the
  sink's successful write (for Iceberg, icebox's commit); offsets are
  not modeled. Each sink keeps its production flush policy (DuckLake
  256 MB or 60 s; Hoglake 2 GiB or 120 s), with size thresholds divided
  by the row-scale factor so flushes fire at production cadence. Hoglake
  commits less often than DuckLake, as in production; the write-up
  states it.
- **Writers:** production replica counts at 1× (DuckLake 32, Hoglake 16
  on `events`), multiplied by the load step, so each writer keeps its
  production cadence.
- **Models:** mixed v1's M1 (every minute), M2 (5 min), M3 (15 min) per
  cohort.
- **Queries:** 55% dashboard, 30% drilldown, 15% broad (mixed v1's set).

### 4.1 Load

1× is PostHog's production `events` commit load: production writer
counts and flush cadence, measured at **41,800 rows/s** on 2026-09-23,
replayed at 1/10 row volume (4,180 rows/s). Models and queries keep
mixed v1's ratio to production-equivalent ingestion (per 10K rows/s:
1 query/s, 76 models/h, so about 4 queries/s and 318 models/h at 1×)
until production model counts and query rates replace it.

| Run set | What varies | What stays at 1× | Answers |
| --- | --- | --- | --- |
| Combined ladder (headline) | All three loads: 1×, 2×, 4×, 8×, then bisect | — | Capacity on PostHog's mix |
| Ingestion sweep | Ingestion | Models, queries | Max ingest rate; whether models survive it |
| Modeling sweep | Models | Ingestion, queries | Models per hour published on time |

Query-only scaling is left out: with one engine on every line it tests
DuckDB, not the catalog.

### 4.2 What is scaled down, and why it is safe

| Kept at production level | Scaled down |
| --- | --- |
| Catalog size (10K, 59K tables) | Rows per flush, by 10× |
| Writers per table and their commit cadence | Engine host: one `r7gd.8xlarge` instead of two `r7gd.12xlarge` |
| Model schedule, and the 100M-row seed models scan, so model build times and their conflict windows stay realistic | Measured hold: 30 minutes instead of an hour |
| Catalog database (RDS class, multi-AZ) | |

Two guards:

1. **Host saturation voids a step.** If the engine host's CPU, memory or
   network exceeds 70% for more than 5 minutes, the step is not counted
   as a catalog result.
2. **Production anchor.** Each line runs one step (1× at 59K tables) at
   full row volume on mixed v1's hardware. The scaled result stands only
   if the anchor agrees with it on pass or fail and on freshness within
   2×.

## 5. Sustainable criteria (pre-registered)

A step passes only if all hold over the 30-minute measured hold:

1. Ingestion backlog (released but not yet acknowledged rows) is not
   growing (slope over the last 20 minutes ≤ 0 within noise).
2. p95 release-to-visible ≤ 30 s. For Iceberg the bound is its commit
   interval plus 30 s, and its freshness is reported beside the others.
3. ≥ 95% of scheduled models publish on time.
4. No acknowledged row is lost: exact coverage audit after drain.

Query p95 per class is recorded, not gated. The highest passing step is
the line's capacity. A line stops at its first failing step after
bisection.

## 6. Metrics

- **Headline:** capacity (highest passing step) per line and catalog
  size.
- **Per step:** p95 release-to-visible, ingestion backlog, models published on
  time, p95 data age of served models, query p95 by class.
- **Cost:** EC2, RDS and S3 requests per run. Cost per unit of work is
  not a headline: row volume is scaled, so it would not reflect
  production.
- **Explanatory:** catalog database CPU and `pg_stat_statements` (split
  as in catalog scaling), commit conflicts and retries, writer memory.

## 7. Execution rules

1. **Local qualification first.** Each line runs a reduced smoke (10
   minutes, small seed) with an exact audit before any AWS run. Iceberg
   also needs DuckDB v2.0.1's `CREATE TABLE AS` through a REST catalog
   confirmed.
2. **Build each fixture once** per line and catalog size, then restore it
   for each run: an RDS snapshot plus an S3 copy to a fresh prefix. Never
   serve a restored catalog against a prefix in use.
3. **`ANALYZE`** the catalog database after each restore.
4. **Freeze** this document as a protocol before the first AWS run;
   later changes are dated amendments.
5. **Order:** lines in randomized order per step. Three runs at each
   line's highest passing step and first failing step; one run
   elsewhere.
6. **Failures are results.** Nothing is retried outside the systems' own
   retry settings.

## 8. Phases and cost

Estimates use on-demand rates: `r7gd.8xlarge` about $2.2/h and RDS
`db.m8gd.2xlarge` multi-AZ about $1.6/h (to verify), so about **$3.8 per
line-hour**. A run is about 1 h (restore, warmup, 30-minute hold, drain,
audit). The anchor uses mixed v1's hardware ($8.1 per line-hour, about
1.75 h). Updated after each phase with billed numbers.

| Phase | Runs | Estimate | Actual |
| --- | ---: | ---: | ---: |
| P0 local qualification, 3 lines | — | $0 | |
| P1 fixtures: 3 lines × 10K and 59K, built once | 6 builds, ~4 h each line | ~$45 | |
| P2 combined ladder: 3 lines × 2 sizes × ~5 steps | ~30 | ~$115 | |
| P2a production anchor: 3 lines, 1× at 59K, full volume | 3 | ~$45 | |
| P3 repeats at capacity and first failure | ~24 | ~$90 | |
| P4 ingestion and modeling sweeps, 59K only | ~24 | ~$90 | |
| Contingency (25%) | | ~$95 | |
| **Total** | | **~$480** | |

P1, P2 and P2a give the headline (~$205). P3 and P4 make it robust
and explain it; each can be decided after P2's results.

## 9. Fairness and disclosure

- Same engine, hardware, catalog database class and workload on every
  line; each catalog uses its own native ingestion path.
- Row volume is 1/10 of production; commit load, catalog size and the
  catalog database are production level (§4.2). Stated with every
  chart.
- Configuration listed next to every chart: versions, flush policies,
  retry settings, data inlining (DuckLake default, on), Iceberg's commit
  interval.
- DuckLake and Iceberg are measured as shipped and as typically
  deployed, not tuned to fail.
- Raw results, journals, driver and binaries archived with checksums,
  as for catalog scaling.

## 10. Open items

1. Production model counts and query rates, to replace mixed v1's ratio
   (§4.1).
2. DuckDB v2.0.1 Iceberg writes through Lakekeeper (P0); Millpond
   `final-iceberg` and icebox running against current Lakekeeper.
3. RDS hourly price for `db.m8gd.2xlarge` multi-AZ (§8).
4. Hoglake's production catalog database size; it is assumed to match
   megaduck's.
5. AWS credentials (`aws sso login --profile mw-dev-write`) before P1.
