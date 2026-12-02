"""Experiments 3, 5 and 6: dropped-table growth, writes during maintenance, writer memory.

    python experiments.py dropped --engine E --out DIR [--steps 0,4000,8000,16000,32000]
    python experiments.py maintenance --engine E --out DIR --tables N
    python experiments.py memory --engine E --out DIR [--minutes 30]

Each writes one JSONL file per engine beside the ladder results.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import httpx
import psutil

import probes
from engines import HOGLAKE_API, Lake
from ladder import analyze, append_jsonl, catalog_rows, now, pg_activity, pg_activity_reset

HERE = Path(__file__).resolve().parent
LIVE_TABLES = 1000


def build_live(lake: Lake, count: int) -> None:
    ddl, sel = probes.column_ddl(), probes.row_select()
    for start in range(0, count, 64):
        lake.execute("BEGIN")
        for idx in range(start, min(count, start + 64)):
            lake.execute(f"CREATE TABLE {lake.rel(f'live{idx}')} ({ddl})")
            lake.execute(f"INSERT INTO {lake.rel(f'live{idx}')} SELECT {sel} FROM range(100) r(i)")
        lake.execute("COMMIT")


def add_dropped(lake: Lake, start: int, count: int) -> float:
    """Create, fill and drop `count` tables: the report-table replace pattern."""
    ddl, sel = probes.column_ddl(), probes.row_select()
    t = time.perf_counter()
    for base in range(start, start + count, 64):
        names = [f"gone{idx}" for idx in range(base, min(start + count, base + 64))]
        lake.execute("BEGIN")
        for name in names:
            lake.execute(f"CREATE TABLE {lake.rel(name)} ({ddl})")
            lake.execute(f"INSERT INTO {lake.rel(name)} SELECT {sel} FROM range(100) r(i)")
        lake.execute("COMMIT")
        lake.execute("BEGIN")
        for name in names:
            lake.execute(f"DROP TABLE {lake.rel(name)}")
        lake.execute("COMMIT")
    return time.perf_counter() - t


def expire_and_clean(lake: Lake) -> dict:
    """Each engine's documented way to retire dropped history right now."""
    t = time.perf_counter()
    if lake.is_ducklake:
        # One call over all history drops every superseded inlined-data
        # table in a single Postgres transaction and runs out of lock slots
        # (max_locks_per_transaction) past a few thousand dropped tables.
        # Expire in slices of 64 snapshot versions instead; the error from
        # the single call is recorded by the caller.
        versions = [r[0] for r in lake.execute(
            "SELECT snapshot_id FROM ducklake_snapshots('lake') ORDER BY 1").fetchall()][:-1]
        for i in range(0, len(versions), 64):
            ids = ", ".join(str(v) for v in versions[i:i + 64])
            lake.execute(f"CALL ducklake_expire_snapshots('lake', versions => [{ids}])")
        lake.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
    else:
        r = httpx.patch(
            f"{HOGLAKE_API}/v1/catalogs/{lake.catalog}/options",
            json={"snapshot_retention_seconds": 1, "author": "catalog-scaling", "message": "expire for benchmark"},
            timeout=60,
        )
        r.raise_for_status()
        time.sleep(2)
        # expire in batches until a sweep expires nothing, then drain the
        # removal queue until a drain settles nothing (CleanupResult.removed)
        expired = 0
        for _ in range(10_000):
            res = httpx.post(f"{HOGLAKE_API}/v1/catalogs/{lake.catalog}/maintenance/expire", timeout=600)
            res.raise_for_status()
            n = res.json()["snapshots_expired"]
            expired += n
            if n == 0:
                break
        removed = 0
        for _ in range(10_000):
            res = httpx.post(f"{HOGLAKE_API}/v1/catalogs/{lake.catalog}/maintenance/cleanup", timeout=600)
            res.raise_for_status()
            n = res.json()["removed"]
            removed += n
            if n == 0:
                break
        return {"expire_cleanup_s": round(time.perf_counter() - t, 1), "snapshots_expired": expired, "queue_rows_removed": removed}
    return {"expire_cleanup_s": round(time.perf_counter() - t, 1)}


def dropped(engine: str, out: Path, steps: list[int], resume_catalog: str | None = None) -> None:
    path = out / f"{engine}.dropped.jsonl"
    if resume_catalog:
        # the accumulate phase already ran for this catalog: only expire
        lake = Lake(engine, resume_catalog).connect()
        catalog, made = resume_catalog, steps[-1]
        return _expire_phase(engine, path, lake, catalog, made)
    catalog = f"dropped_{uuid.uuid4().hex[:8]}"
    lake = Lake(engine, catalog).connect(create=True)
    lake.execute(f"CREATE TABLE {lake.rel('hot')} ({probes.column_ddl()})")
    lake.execute(f"INSERT INTO {lake.rel('hot')} SELECT {probes.row_select()} FROM range(1000) r(i)")
    build_live(lake, LIVE_TABLES)
    made = 0
    for step in steps:
        build_s = add_dropped(lake, made, step - made) if step > made else 0.0
        made = step
        stats = analyze(engine)
        pg_activity_reset(engine)
        c = probes.commit_latency(lake, "hot")
        c["pg"] = pg_activity(engine)
        append_jsonl(path, {"utc": now(), "engine": engine, "catalog": catalog, "phase": "accumulate",
                            "dropped_tables": step, "build_s": round(build_s, 1), **stats,
                            "catalog_rows": catalog_rows(engine, catalog), "commit_latency": c})
        print(f"{engine} dropped={step}: commit p50 {c['p50_ms']}ms", flush=True)
    return _expire_phase(engine, path, lake, catalog, made)


def _expire_phase(engine: str, path: Path, lake: Lake, catalog: str, made: int) -> None:
    try:
        lake.execute("CALL ducklake_expire_snapshots('lake', older_than => now())") if lake.is_ducklake else None
        single_call_error = None
    except Exception as exc:  # noqa: BLE001 -- the failure is the measurement
        single_call_error = str(exc).splitlines()[0][:300]
        lake.close()
        lake = Lake(engine, catalog).connect()
    info = expire_and_clean(lake)
    info["single_call_expire_error"] = single_call_error
    lake.close()
    info.update(analyze(engine))
    lake = Lake(engine, catalog).connect()
    pg_activity_reset(engine)
    c = probes.commit_latency(lake, "hot")
    c["pg"] = pg_activity(engine)
    append_jsonl(path, {"utc": now(), "engine": engine, "catalog": catalog, "phase": "after_expiry",
                        "dropped_tables": made, **info, "catalog_rows": catalog_rows(engine, catalog), "commit_latency": c})
    print(f"{engine} after expiry: commit p50 {c['p50_ms']}ms ({info})", flush=True)
    lake.close()


def maintenance(engine: str, out: Path, catalog: str, *, minutes: float = 3.0, small_files: int = 400) -> None:
    """Writer p50/p99 idle, then while the engine compacts, expires and cleans."""
    path = out / f"{engine}.maintenance.jsonl"
    lake = Lake(engine, catalog).connect()
    # small files to compact: many single-batch appends to one table
    lake.execute(f"CREATE TABLE IF NOT EXISTS {lake.rel('frag')} ({probes.column_ddl()})")
    for n in range(small_files):
        lake.execute(f"INSERT INTO {lake.rel('frag')} SELECT {probes.row_select(str(n * 50))} FROM range(50) r(i)")
    lake.close()
    setup_stats = analyze(engine)

    def writer_run(seconds: float, stop: threading.Event) -> list:
        w = Lake(engine, catalog).connect()
        insert = f"INSERT INTO {w.rel('hot')} SELECT {probes.row_select('{n}')} FROM range({probes.BATCH_ROWS}) r(i)"
        samples, start, n = [], time.monotonic(), 0
        while time.monotonic() - start < seconds and not stop.is_set():
            due = start + n
            if due > time.monotonic():
                time.sleep(due - time.monotonic())
            elapsed, err = w.timed(insert.format(n=50_000_000 + n * probes.BATCH_ROWS))
            samples.append((time.monotonic() - start, elapsed, err))
            n += 1
        w.close()
        return samples

    idle = writer_run(minutes * 60, threading.Event())

    stop = threading.Event()
    maint_log = []

    def maintain():
        # One compact+expire+cleanup cycle every 10 s on both engines (same
        # cadence; a cycle that runs long starts the next one immediately).
        m = Lake(engine, catalog).connect()
        t0 = time.monotonic()
        cycle = 0
        while not stop.is_set():
            due = t0 + cycle * 10.0
            if due > time.monotonic():
                stop.wait(due - time.monotonic())
                if stop.is_set():
                    break
            cycle += 1
            for name, sql in (
                [("compact", "CALL ducklake_merge_adjacent_files('lake')"),
                 ("expire", "CALL ducklake_expire_snapshots('lake', older_than => now() - INTERVAL 1 MINUTE)"),
                 ("cleanup", "CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")]
                if m.is_ducklake else
                [("compact", "SELECT * FROM hoglake_compact('lake', batch => 64)"),
                 ("expire", "SELECT * FROM hoglake_expire('lake')"),
                 ("cleanup", "SELECT * FROM hoglake_cleanup('lake')")]
            ):
                if stop.is_set():
                    break
                elapsed, err = m.timed(sql)
                maint_log.append({"t": round(time.monotonic() - t0, 2), "op": name, "s": round(elapsed, 3), "error": err})
        m.close()

    if not engine.startswith("ducklake"):
        httpx.patch(
            f"{HOGLAKE_API}/v1/catalogs/{catalog}/options",
            json={"snapshot_retention_seconds": 60, "author": "catalog-scaling", "message": "maintenance experiment"},
            timeout=60,
        ).raise_for_status()
    mt = threading.Thread(target=maintain, daemon=True)
    mt.start()
    busy = writer_run(minutes * 60, stop)
    stop.set()
    mt.join(timeout=1800)

    def stats(samples):
        ok = [s[1] for s in samples if not s[2]]
        return {**probes.summarize(ok), "p99_ms": round(probes.pct(ok, 0.99) * 1000, 2) if ok else None,
                "errors": sum(1 for s in samples if s[2]), "error_samples": [s[2] for s in samples if s[2]][:3]}

    row = {"utc": now(), "engine": engine, "catalog": catalog, "minutes": minutes, "small_files": small_files,
           **setup_stats, "idle": stats(idle), "during_maintenance": stats(busy), "maintenance_ops": maint_log,
           "writer_series": [{"t": round(s[0], 2), "s": round(s[1], 3), "error": s[2]} for s in busy]}
    append_jsonl(path, row)
    print(f"{engine} maintenance: idle p50/p99 {row['idle']['p50_ms']}/{row['idle']['p99_ms']}ms, "
          f"during {row['during_maintenance']['p50_ms']}/{row['during_maintenance']['p99_ms']}ms, "
          f"errors {row['during_maintenance']['errors']}, ops {len(maint_log)}", flush=True)


_WRITER = r"""
import sys, time, json, os
sys.path.insert(0, {here!r})
from engines import Lake
import probes
lake = Lake({engine!r}, {catalog!r}).connect()
insert = "INSERT INTO " + lake.rel("hot") + " SELECT " + probes.row_select("{{n}}") + " FROM range(1000) r(i)"
n = 0
end = time.monotonic() + {seconds}
while time.monotonic() < end:
    t = time.perf_counter()
    try:
        lake.execute(insert.format(n=90_000_000 + n * 1000)); err = None
    except Exception as e:
        err = str(e).splitlines()[0][:200]
    print(json.dumps({{"n": n, "s": time.perf_counter() - t, "error": err}}), flush=True)
    n += 1
    time.sleep(max(0, 1 - (time.perf_counter() - t)))
"""


def memory(engine: str, out: Path, *, minutes: float = 30.0, ddl_per_min: int = 60) -> None:
    """A long-lived writer appends once a second while another session churns schemas."""
    path = out / f"{engine}.memory.jsonl"
    catalog = f"memory_{uuid.uuid4().hex[:8]}"
    setup = Lake(engine, catalog).connect(create=True)
    setup.execute(f"CREATE TABLE {setup.rel('hot')} ({probes.column_ddl()})")
    setup.execute(f"INSERT INTO {setup.rel('hot')} SELECT {probes.row_select()} FROM range(1000) r(i)")
    setup.close()
    setup_stats = analyze(engine)
    code = _WRITER.format(here=str(HERE), engine=engine, catalog=catalog, seconds=minutes * 60)
    proc = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    writer_lines: list[str] = []
    reader = threading.Thread(target=lambda: writer_lines.extend(proc.stdout), daemon=True)
    reader.start()
    churn = Lake(engine, catalog).connect()
    ps = psutil.Process(proc.pid)
    samples, start, k = [], time.monotonic(), 0
    next_sample = start
    while proc.poll() is None:
        name = f"ddl{k}"
        churn.timed(f"CREATE TABLE {churn.rel(name)} ({probes.column_ddl()})")
        churn.timed(f"ALTER TABLE {churn.rel(name)} ADD COLUMN extra{k} BIGINT")
        churn.timed(f"DROP TABLE {churn.rel(name)}")
        k += 1
        if time.monotonic() >= next_sample:
            try:
                samples.append({"t": round(time.monotonic() - start, 1), "rss_mb": round(ps.memory_info().rss / 2**20, 1),
                                "ddl_cycles": k})
            except psutil.NoSuchProcess:
                break
            next_sample += 5
        time.sleep(max(0.0, 60 / ddl_per_min - 0.05))
    proc.wait()
    reader.join(timeout=10)
    churn.close()
    writes = [json.loads(line) for line in writer_lines if line.strip().startswith("{")]
    ok = [w["s"] for w in writes if not w["error"]]
    row = {"utc": now(), "engine": engine, "catalog": catalog, "minutes": minutes, "ddl_cycles": k, **setup_stats,
           "rss_start_mb": samples[0]["rss_mb"] if samples else None,
           "rss_end_mb": samples[-1]["rss_mb"] if samples else None,
           "rss_max_mb": max(s["rss_mb"] for s in samples) if samples else None,
           "writes": {**probes.summarize(ok), "errors": sum(1 for w in writes if w["error"]),
                      "error_samples": [w["error"] for w in writes if w["error"]][:3]},
           "writer_exit": proc.returncode, "writer_stderr_tail": proc.stderr.read()[-500:] if proc.stderr else "",
           "rss_series": samples}
    append_jsonl(path, row)
    print(f"{engine} memory: rss {row['rss_start_mb']} -> {row['rss_end_mb']} MB (max {row['rss_max_mb']}), "
          f"{k} ddl cycles, writes ok {len(ok)} err {row['writes']['errors']}, exit {proc.returncode}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("dropped")
    d.add_argument("--engine", required=True)
    d.add_argument("--out", required=True, type=Path)
    d.add_argument("--steps", default="0,4000,8000,16000,32000")
    d.add_argument("--resume-catalog", default=None)
    m = sub.add_parser("maintenance")
    m.add_argument("--engine", required=True)
    m.add_argument("--out", required=True, type=Path)
    m.add_argument("--catalog", required=True)
    m.add_argument("--minutes", type=float, default=3.0)
    w = sub.add_parser("memory")
    w.add_argument("--engine", required=True)
    w.add_argument("--out", required=True, type=Path)
    w.add_argument("--minutes", type=float, default=30.0)
    args = parser.parse_args()
    os.chdir(HERE)
    args.out.mkdir(parents=True, exist_ok=True)
    if args.cmd == "dropped":
        dropped(args.engine, args.out.resolve(), [int(s) for s in args.steps.split(",")], args.resume_catalog)
    elif args.cmd == "maintenance":
        maintenance(args.engine, args.out.resolve(), args.catalog, minutes=args.minutes)
    else:
        memory(args.engine, args.out.resolve(), minutes=args.minutes)


if __name__ == "__main__":
    main()
