"""The user-facing measurements, identical for every engine.

Each probe returns plain dicts so results serialize straight to JSONL.
"""

from __future__ import annotations

import os
import statistics
import subprocess
import sys
import threading
import time

from engines import Lake

COLUMNS = 77
BATCH_ROWS = 1000  # above DuckLake's 10-row inline limit: one Parquet file per commit on every engine


def column_ddl() -> str:
    parts = []
    for i in range(COLUMNS):
        kind = ("BIGINT", "DOUBLE", "VARCHAR")[i % 3]
        parts.append(f"c{i} {kind}")
    return ", ".join(parts)


def row_select(offset_sql: str = "0") -> str:
    parts = []
    for i in range(COLUMNS):
        if i % 3 == 0:
            parts.append(f"(i + {offset_sql})::BIGINT AS c{i}")
        elif i % 3 == 1:
            parts.append(f"(i + {offset_sql})::DOUBLE AS c{i}")
        else:
            parts.append(f"'v' || (i + {offset_sql}) AS c{i}")
    return ", ".join(parts)


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * q
    lo, hi = int(pos), min(int(pos) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def summarize(values: list[float]) -> dict:
    return {
        "n": len(values),
        "p50_ms": round(pct(values, 0.5) * 1000, 2) if values else None,
        "p95_ms": round(pct(values, 0.95) * 1000, 2) if values else None,
        "max_ms": round(max(values) * 1000, 2) if values else None,
        "mean_ms": round(statistics.fmean(values) * 1000, 2) if values else None,
    }


# --- experiment 1: commit latency -------------------------------------------------


def commit_latency(lake: Lake, table: str, *, warmup: int = 40, measured: int = 60, on_warm=None) -> dict:
    """Sequential appends of one 1,000-row batch to a fixed live table.

    `on_warm` is called once after the warm-up appends, before the first
    measured one (v3: the driver resets pg_stat_statements there, so the
    catalog work it reads afterwards is warm commits only).
    """
    insert = f"INSERT INTO {lake.rel(table)} SELECT {row_select('{n}')} FROM range({BATCH_ROWS}) r(i)"
    times, errors = [], []
    for n in range(warmup + measured):
        if n == warmup and on_warm is not None:
            on_warm()
        elapsed, err = lake.timed(insert.format(n=n * BATCH_ROWS))
        if n < warmup:
            continue
        if err:
            errors.append(err)
        else:
            times.append(elapsed)
    return {"probe": "commit_latency", **summarize(times), "errors": len(errors), "error_samples": errors[:3]}


# --- connect and first query ------------------------------------------------------

_FIRST_QUERY = r"""
import json, sys, time
sys.path.insert(0, {here!r})
t0 = time.perf_counter()
from engines import Lake
lake = Lake({engine!r}, {catalog!r}).connect()
t1 = time.perf_counter()
lake.execute("SELECT count(*) FROM " + lake.rel({table!r})).fetchone()
t2 = time.perf_counter()
print(json.dumps({{"attach_s": t1 - t0, "first_query_s": t2 - t1, "total_s": t2 - t0}}))
"""


def connect_first_query(engine: str, catalog: str, table: str, *, runs: int = 10) -> dict:
    """Fresh process each run: a user opening a new session and asking one question."""
    here = os.path.dirname(os.path.abspath(__file__))
    attach, first, total, errors = [], [], [], []
    for _ in range(runs):
        code = _FIRST_QUERY.format(here=here, engine=engine, catalog=catalog, table=table)
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=900)
        if proc.returncode != 0:
            errors.append(proc.stderr.strip().splitlines()[-1][:300] if proc.stderr.strip() else f"exit {proc.returncode}")
            continue
        import json

        # the result is the last line that parses as a JSON object; any
        # other output (a stray progress or warning line) is recorded
        row = None
        for line in reversed(proc.stdout.strip().splitlines()):
            try:
                candidate = json.loads(line)
            except ValueError:
                continue
            if isinstance(candidate, dict) and "total_s" in candidate:
                row = candidate
                break
        if row is None:
            errors.append(f"unparsed output: {proc.stdout[-200:]!r} stderr: {proc.stderr[-200:]!r}")
            continue
        attach.append(row["attach_s"])
        first.append(row["first_query_s"])
        total.append(row["total_s"])
    return {
        "probe": "connect_first_query",
        "attach": summarize(attach),
        "first_query": summarize(first),
        "total": summarize(total),
        "errors": len(errors),
        "error_samples": errors[:3],
    }


# --- experiment 2: model publishing while writes continue ------------------------


def model_publish_under_writes(
    engine: str,
    catalog: str,
    source: str,
    *,
    duration_s: float = 180,
    write_interval_s: float = 1.0,
    model_interval_s: float = 15.0,
    model_timeout_s: float = 60.0,
    retry: str = "default",
    tag: str = "m",
) -> dict:
    """A writer commits on a fixed clock while a modeler rebuilds a CTAS model.

    Two separate DuckDB connections (as two separate processes would be): the
    writer and the modeler each hold their own catalog attachment. A model
    build that has not published within `model_timeout_s` of its scheduled
    time counts as not published, and the modeler starts the next scheduled
    build on time rather than queueing behind it.
    """
    writer = Lake(engine, catalog, retry=retry).connect()
    modeler = Lake(engine, catalog, retry=retry).connect()
    stop = threading.Event()
    write_times, write_errors = [], []
    insert = f"INSERT INTO {writer.rel(source)} SELECT {row_select('{n}')} FROM range({BATCH_ROWS}) r(i)"

    def write_loop():
        start = time.monotonic()
        n = 0
        while not stop.is_set():
            due = start + n * write_interval_s
            delay = due - time.monotonic()
            if delay > 0:
                stop.wait(delay)
                if stop.is_set():
                    break
            elapsed, err = writer.timed(insert.format(n=10_000_000 + n * BATCH_ROWS))
            (write_errors if err else write_times).append(err or elapsed)
            n += 1

    thread = threading.Thread(target=write_loop, daemon=True)
    thread.start()
    builds = []
    start = time.monotonic()
    k = 0
    while True:
        due = start + k * model_interval_s
        if due - start >= duration_s:
            break
        now = time.monotonic()
        if due > now:
            time.sleep(due - now)
        lateness = time.monotonic() - due
        table = f"{tag}_{k}"
        sql = (
            f"CREATE TABLE {modeler.rel(table)} AS "
            f"SELECT c0 % 97 AS k, count(*) AS n, sum(c1) AS s FROM {modeler.rel(source)} GROUP BY 1"
        )
        timer = threading.Timer(model_timeout_s, modeler.con.interrupt)
        timer.start()
        elapsed, err = modeler.timed(sql)
        timer.cancel()
        published = err is None and lateness + elapsed <= model_timeout_s
        builds.append(
            {
                "k": k,
                "start_lateness_s": round(lateness, 3),
                "build_s": round(elapsed, 3),
                "published": published,
                "error": err,
            }
        )
        # Never queue: a build that overran its slot skips the slots it
        # covered. Skipped slots count as scheduled-but-not-published.
        k = max(k + 1, int((time.monotonic() - start) // model_interval_s))
    stop.set()
    thread.join(timeout=120)
    writer.close()
    modeler.close()
    scheduled = int(duration_s // model_interval_s)
    published = sum(1 for b in builds if b["published"])
    return {
        "probe": "model_publish_under_writes",
        "retry": retry,
        "duration_s": duration_s,
        "write_interval_s": write_interval_s,
        "model_interval_s": model_interval_s,
        "model_timeout_s": model_timeout_s,
        "models_scheduled": scheduled,
        "models_started": len(builds),
        "models_published": published,
        "model_errors": sum(1 for b in builds if b["error"]),
        "model_error_samples": sorted({b["error"] for b in builds if b["error"]})[:3],
        "build_s": summarize([b["build_s"] for b in builds if b["published"]]),
        "writes": {**summarize(write_times), "errors": len(write_errors), "error_samples": write_errors[:3]},
        "builds": builds,
    }
