"""Grow one catalog per engine rung by rung, probe at each rung, and stop by rule.

    python ladder.py new-bucket catalog-scaling-local-02
    SCALING_S3_BUCKET=catalog-scaling-local-02 python ladder.py run --engine ducklake-release --out results/local-02
    SCALING_S3_BUCKET=catalog-scaling-local-02 python ladder.py run --engine hoglake --out results/local-02

The stop rules are in protocol.json and implemented in `decide()`. Every
decision is appended to decisions.jsonl with the numbers it used, before the
next rung is built.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import probes
from engines import PG_CONTAINERS, PG_DB, PG_PORTS, S3, Lake

RUNGS = [1000, 2000, 4000, 8000, 16000, 32000]
BATCH_TABLES = 64
HERE = Path(__file__).resolve().parent
PROTOCOL = json.loads((HERE / "protocol.json").read_text())


def now() -> str:
    return datetime.now(UTC).isoformat()


def append_jsonl(path: Path, row: dict) -> None:
    with path.open("a") as f:
        f.write(json.dumps(row, default=str) + "\n")


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


# --- catalog growth -----------------------------------------------------------------


def grow(lake: Lake, start: int, target: int, log: Path) -> dict:
    """Bring the catalog from `start` to `target` total tables (live + dropped, 1:1).

    Tables are created and filled in transactions of BATCH_TABLES, then every
    other one is dropped (the create/drop replace pattern), and each surviving
    table gets one more append. Every operation goes through the engine's own
    DuckDB extension.
    """
    ddl, sel = probes.column_ddl(), probes.row_select()
    t0 = time.perf_counter()
    created = start
    while created < target:
        end = min(target, created + BATCH_TABLES)
        tb = time.perf_counter()
        lake.execute("BEGIN")
        for idx in range(created, end):
            lake.execute(f"CREATE TABLE {lake.rel(f'f{idx}')} ({ddl})")
            lake.execute(f"INSERT INTO {lake.rel(f'f{idx}')} SELECT {sel} FROM range(100) r(i)")
        lake.execute("COMMIT")
        lake.execute("BEGIN")
        for idx in range(created, end):
            if idx % 2 == 1:
                lake.execute(f"DROP TABLE {lake.rel(f'f{idx}')}")
        lake.execute("COMMIT")
        for idx in range(created, end):
            if idx % 2 == 0:
                lake.execute(f"INSERT INTO {lake.rel(f'f{idx}')} SELECT {sel} FROM range(100) r(i)")
        append_jsonl(
            log,
            {"utc": now(), "kind": "grow_batch", "from": created, "to": end, "batch_s": round(time.perf_counter() - tb, 3)},
        )
        created = end
    return {"from": start, "to": target, "build_s": round(time.perf_counter() - t0, 1)}


# --- catalog telemetry --------------------------------------------------------------


def pg(engine: str, sql: str) -> list[tuple]:
    import psycopg

    with psycopg.connect(
        host="127.0.0.1", port=PG_PORTS[engine], dbname=PG_DB[engine], user="bench", password="bench", autocommit=True
    ) as conn:
        cur = conn.execute(sql)
        return cur.fetchall() if cur.description else []


def catalog_rows(engine: str, catalog: str) -> dict:
    if engine.startswith("ducklake"):
        names = ["ducklake_table", "ducklake_column", "ducklake_table_stats", "ducklake_table_column_stats",
                 "ducklake_data_file", "ducklake_file_column_stats", "ducklake_snapshot"]
        out = {}
        for name in names:
            exists = pg(engine, f"SELECT to_regclass('\"{catalog}\".{name}') IS NOT NULL")[0][0]
            out[name] = pg(engine, f'SELECT count(*) FROM "{catalog}".{name}')[0][0] if exists else None
        return out
    names = ["hog_table", "hog_column", "hog_table_stats", "hog_data_file", "hog_file_column_stats", "hog_snapshot"]
    cid = pg(engine, f"SELECT catalog_id FROM hog_catalog WHERE name = '{catalog}'")
    if not cid:
        return {name: None for name in names}
    return {name: pg(engine, f"SELECT count(*) FROM {name} WHERE catalog_id = {cid[0][0]}")[0][0] for name in names}


def analyze(engine: str) -> dict:
    """ANALYZE the engine's whole catalog database so no probe plans on stale statistics (protocol v2)."""
    t = time.perf_counter()
    pg(engine, "ANALYZE")
    return {"analyze_s": round(time.perf_counter() - t, 1)}


def new_bucket(name: str) -> None:
    """Create this run's bucket. `mc mb` fails if it exists, so a run never reuses one."""
    subprocess.run(
        ["docker", "exec", "-e", f"MC_HOST_bench=http://{S3['key']}:{S3['secret']}@127.0.0.1:9000",
         "catalog-scaling-minio-1", "mc", "mb", f"bench/{name}"],
        check=True,
    )


def pg_activity_reset(engine: str) -> None:
    # shared_preload_libraries loads the module; each database still needs the extension
    pg(engine, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    pg(engine, "SELECT pg_stat_statements_reset()")
    pg(engine, "SELECT pg_stat_reset()")


# v3: count only this run's database; another database on the same Postgres (an earlier run's) is not this probe's work
THIS_DB = "dbid = (SELECT oid FROM pg_database WHERE datname = current_database())"


def pg_activity(engine: str) -> dict:
    db = PG_DB[engine]
    stat = pg(
        engine,
        f"SELECT xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched, "
        f"active_time FROM pg_stat_database WHERE datname = '{db}'",
    )[0]
    top = pg(
        engine,
        "SELECT calls, rows, round(total_exec_time::numeric, 1), left(regexp_replace(query, '\\s+', ' ', 'g'), 160) "
        f"FROM pg_stat_statements WHERE {THIS_DB} ORDER BY total_exec_time DESC LIMIT 5",
    )
    totals = pg(engine, "SELECT coalesce(sum(calls),0), coalesce(sum(rows),0), coalesce(sum(total_exec_time),0) "
                f"FROM pg_stat_statements WHERE {THIS_DB}")[0]
    return {
        "xact_commit": stat[0], "xact_rollback": stat[1], "blks_read": stat[2], "blks_hit": stat[3],
        "tup_returned": stat[4], "tup_fetched": stat[5], "active_ms": float(stat[6] or 0),
        "statements": {"calls": int(totals[0]), "rows": int(totals[1]), "exec_ms": round(float(totals[2]), 1)},
        "top_statements": [{"calls": r[0], "rows": r[1], "exec_ms": float(r[2]), "query": r[3]} for r in top],
    }


def pg_snapshot(engine: str, catalog: str, out: Path, rung: int) -> dict:
    """Save the catalog database so this rung can be restored without rebuilding."""
    dest = out / "snapshots" / engine / f"rung-{rung}.dump"
    dest.parent.mkdir(parents=True, exist_ok=True)
    container = PG_CONTAINERS[engine]
    t = time.perf_counter()
    with dest.open("wb") as f:
        proc = subprocess.run(
            ["docker", "exec", f"catalog-scaling-{container}-1", "pg_dump", "-U", "bench", "-Fc", "-d", PG_DB[engine]],
            stdout=f,
            stderr=subprocess.PIPE,
            timeout=3600,
        )
    if proc.returncode != 0:
        raise RuntimeError(f"pg_dump failed: {proc.stderr.decode()[:300]}")
    return {"path": str(dest.relative_to(out)), "bytes": dest.stat().st_size, "dump_s": round(time.perf_counter() - t, 1)}


# --- stop rules ----------------------------------------------------------------------


def loglog_prediction(points: list[tuple[int, float]], x: int) -> float | None:
    """Least-squares fit of log(p50) on log(tables) through the earlier rungs."""
    if len(points) < 2:
        return None
    xs = [math.log(p[0]) for p in points]
    ys = [math.log(p[1]) for p in points]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    sxx = sum((a - mx) ** 2 for a in xs)
    if sxx == 0:
        return None
    slope = sum((a - mx) * (b - my) for a, b in zip(xs, ys)) / sxx
    return math.exp(my + slope * (math.log(x) - mx))


def decide(engine: str, rungs: list[dict], hoglake_rungs: list[dict], elapsed_s: float, next_rung: int | None) -> dict:
    """Return {'continue': bool, 'rule': ..., 'inputs': ...} for this engine."""
    rules = PROTOCOL["stop_rules"]
    inputs: dict = {"rungs": [r["rung"] for r in rungs], "elapsed_s": round(elapsed_s)}
    if next_rung is None:
        return {"continue": False, "rule": "ladder_exhausted", "inputs": inputs}

    # budget: projected next build time and cumulative machine time
    builds = [r for r in rungs if r.get("grow", {}).get("build_s")]
    if len(builds) >= 2:
        a, b = builds[-2], builds[-1]
        per_table_now = b["grow"]["build_s"] / (b["grow"]["to"] - b["grow"]["from"])
        per_table_before = a["grow"]["build_s"] / (a["grow"]["to"] - a["grow"]["from"])
        growth_per_table = (per_table_now - per_table_before) / max(1, b["rung"] - a["rung"])
        new_tables = next_rung - rungs[-1]["rung"]
        # linear growth of per-table cost across the next span
        projected = new_tables * (per_table_now + growth_per_table * new_tables / 2)
    elif builds:
        b = builds[-1]
        projected = (next_rung - b["rung"]) * b["grow"]["build_s"] / max(1, b["grow"]["to"] - b["grow"]["from"])
    else:
        projected = None
    inputs["projected_next_build_s"] = round(projected) if projected is not None else None
    if projected is not None and projected > 2 * 3600:
        return {"continue": False, "rule": "budget_next_build_over_2h", "inputs": inputs}
    if elapsed_s > 8 * 3600:
        return {"continue": False, "rule": "budget_total_over_8h", "inputs": inputs}

    if engine.startswith("hoglake"):
        return {"continue": True, "rule": "hoglake_continues", "inputs": inputs}

    # failed: two consecutive rungs failing a success/fail check
    def failed(r: dict) -> bool:
        m = r.get("model_publish_under_writes", {})
        return (
            (m.get("models_scheduled") and m["models_published"] < m["models_scheduled"] / 2)
            or m.get("writes", {}).get("errors", 0) > 0
            or r.get("commit_latency", {}).get("errors", 0) > 0
        )

    inputs["failed_flags"] = [bool(failed(r)) for r in rungs]
    if len(rungs) >= 2 and failed(rungs[-1]) and failed(rungs[-2]):
        return {"continue": False, "rule": "failed_two_consecutive_rungs", "inputs": inputs}

    # settled: rising p50 over >= 3 rungs, newest within 25% of the fit, Hoglake flat
    p50s = [(r["rung"], r["commit_latency"]["p50_ms"]) for r in rungs if r.get("commit_latency", {}).get("p50_ms")]
    inputs["commit_p50_ms"] = p50s
    hog = [(r["rung"], r["commit_latency"]["p50_ms"]) for r in hoglake_rungs if r.get("commit_latency", {}).get("p50_ms")]
    hog_flat = None
    if hog:
        base = hog[0][1]
        hog_flat = all(v <= 1.5 * base for _, v in hog)
        inputs["hoglake_commit_p50_ms"] = hog
    inputs["hoglake_flat"] = hog_flat
    if len(p50s) >= 3 and hog_flat:
        rising = all(b[1] > a[1] for a, b in zip(p50s, p50s[1:]))
        predicted = loglog_prediction(p50s[:-1], p50s[-1][0])
        inputs["rising"] = rising
        inputs["predicted_newest_ms"] = round(predicted, 2) if predicted else None
        if rising and predicted and abs(p50s[-1][1] - predicted) <= 0.25 * predicted:
            return {"continue": False, "rule": "settled", "inputs": inputs}
    return {"continue": True, "rule": "continue", "inputs": inputs}


# --- the ladder ----------------------------------------------------------------------


def run(engine: str, out: Path, max_rung: int, retry_check: bool, rungs: list[int] = RUNGS,
        write_intervals: tuple[float, ...] = (1.0,)) -> None:
    out.mkdir(parents=True, exist_ok=True)
    state_path = out / f"{engine}.state.json"
    log = out / f"{engine}.events.jsonl"
    results = out / f"{engine}.rungs.jsonl"
    decisions = out / "decisions.jsonl"
    if state_path.exists():
        state = json.loads(state_path.read_text())
    else:
        state = {"engine": engine, "catalog": f"scaling_{uuid.uuid4().hex[:8]}", "built": 0, "started": time.time()}
        state_path.write_text(json.dumps(state))
    catalog = state["catalog"]

    lake = Lake(engine, catalog).connect(create=state["built"] == 0)
    if state["built"] == 0:
        lake.execute(f"CREATE TABLE {lake.rel('hot')} ({probes.column_ddl()})")
        lake.execute(f"INSERT INTO {lake.rel('hot')} SELECT {probes.row_select()} FROM range(1000) r(i)")
        # v3: W2 reads a table nothing writes to, so its first query does not grow with hot's file count
        lake.execute(f"CREATE TABLE {lake.rel('static')} AS SELECT {probes.row_select()} FROM range(1000) r(i)")
        append_jsonl(log, {"utc": now(), "kind": "start", "catalog": catalog, "versions": lake.versions()})

    done = {r["rung"] for r in read_jsonl(results)}
    for rung in rungs:
        if rung > max_rung:
            break
        if rung in done:
            continue
        grow_info = grow(lake, state["built"], rung, log)
        state["built"] = rung
        state_path.write_text(json.dumps(state))
        lake.close()

        stats = analyze(engine)
        rows = catalog_rows(engine, catalog)
        record = {"utc": now(), "engine": engine, "catalog": catalog, "rung": rung, "grow": grow_info, **stats,
                  "data_path": Lake(engine, catalog).data_path(), "catalog_rows": rows}

        # commit latency. Catalog work is read in two parts (v3): the session
        # load (attach and one query) and the warm commits (the 60 measured
        # appends after 40 warm-up ones). v2's single "pg" mixed the two.
        pg_activity_reset(engine)
        lake = Lake(engine, catalog).connect()
        lake.execute(f"SELECT count(*) FROM {lake.rel('static')}").fetchone()
        session_load = pg_activity(engine)
        record["commit_latency"] = probes.commit_latency(lake, "hot", on_warm=lambda: pg_activity_reset(engine))
        warm = pg_activity(engine)
        n = record["commit_latency"]["n"] + record["commit_latency"]["errors"]
        record["commit_latency"]["pg_session_load"] = session_load
        record["commit_latency"]["pg_warm"] = warm
        record["commit_latency"]["warm_per_commit"] = {
            "statements": round(warm["statements"]["calls"] / n, 1),
            "rows": round(warm["statements"]["rows"] / n, 1),
            "exec_ms": round(warm["statements"]["exec_ms"] / n, 2),
        }
        lake.close()

        record["connect_first_query"] = probes.connect_first_query(engine, catalog, "static")

        pg_activity_reset(engine)
        record["model_publish_under_writes"] = probes.model_publish_under_writes(engine, catalog, "hot", tag=f"m{rung}")
        record["model_publish_under_writes"]["pg"] = pg_activity(engine)
        # W3 write-rate sweep (v3): the same probe at other writer cadences.
        # The headline stays the 1 s cadence above; the stop rules read only it.
        sweep = []
        for interval in write_intervals:
            if interval == 1.0:
                continue
            m = probes.model_publish_under_writes(engine, catalog, "hot", write_interval_s=interval,
                                                  tag=f"w{rung}_{str(interval).replace('.', '_')}")
            m.pop("builds", None)
            sweep.append(m)
        if sweep:
            record["model_publish_sweep"] = sweep
        if retry_check and engine.startswith("ducklake"):
            record["model_publish_under_writes_tuned"] = probes.model_publish_under_writes(
                engine, catalog, "hot", retry="tuned", tag=f"t{rung}"
            )
        record["snapshot"] = pg_snapshot(engine, catalog, out, rung)
        append_jsonl(results, record)
        print(
            f"{engine} rung {rung}: build {grow_info['build_s']}s, commit p50 {record['commit_latency']['p50_ms']}ms, "
            f"first query p50 {record['connect_first_query']['total']['p50_ms']}ms, models "
            f"{record['model_publish_under_writes']['models_published']}/{record['model_publish_under_writes']['models_scheduled']}",
            flush=True,
        )

        hog_rungs = read_jsonl(out / "hoglake.rungs.jsonl")
        later = [r for r in rungs if r > rung and r <= max_rung]
        decision = decide(engine, read_jsonl(results), hog_rungs, time.time() - state["started"], later[0] if later else None)
        append_jsonl(decisions, {"utc": now(), "engine": engine, "after_rung": rung, **decision})
        print(f"  decision: {decision['rule']} (continue={decision['continue']})", flush=True)
        if not decision["continue"]:
            break
        lake = Lake(engine, catalog).connect()
    lake.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--engine", required=True, choices=["ducklake-release", "ducklake-main", "ducklake-noinline", "hoglake"])
    r.add_argument("--out", required=True, type=Path)
    r.add_argument("--max-rung", type=int, default=RUNGS[-1])
    r.add_argument("--retry-check", action="store_true", help="also run the model probe with tuned DuckLake retries")
    r.add_argument("--rungs", default=",".join(map(str, RUNGS)),
                   help="probe only at these rungs (a spot check); the catalog still grows through the same pattern")
    r.add_argument("--write-intervals", default="1",
                   help="W3 writer intervals in seconds; values other than 1 form the write-rate sweep (v3: 4,1,0.25)")
    b = sub.add_parser("new-bucket", help="create a fresh MinIO bucket for one run")
    b.add_argument("name")
    args = parser.parse_args()
    if args.cmd == "new-bucket":
        new_bucket(args.name)
        return
    os.chdir(HERE)
    run(args.engine, args.out.resolve(), args.max_rung, args.retry_check, [int(x) for x in args.rungs.split(",")],
        tuple(float(x) for x in args.write_intervals.split(",")))


if __name__ == "__main__":
    main()
