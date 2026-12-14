#!/usr/bin/env python3
"""Select a deterministic, balanced shard of millrace live pytest files.

Used by ci/live-millrace.sh when MILLRACE_LIVE_SHARD=<k>/<n> is set so the
reusable python-live.yml workflow can run the live Kafka/SlateDB/hoglake
scenarios in parallel without dropping or duplicating any test file.

Discovery walks tests_dir recursively matching pytest's default python_files
(`test_*.py`, `*_test.py`), skipping hidden directories and `__pycache__`.
Partitioning uses Longest Processing Time first (LPT) keyed on git-tracked
source line count, tie-broken by relative POSIX path, so every runner on the
same commit computes the exact same disjoint partition.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

#: Must match millrace/tests/live/conftest.py SOAK_ENV.
SOAK_ENV = "MILLRACE_SOAK_S"
SOAK_FILE = "test_live_soak.py"
SHARD_SPEC_RE = re.compile(r"^([1-9][0-9]*)/([1-9][0-9]*)$")


def parse_shard_spec(raw: str) -> tuple[int, int]:
    match = SHARD_SPEC_RE.match(raw)
    if not match:
        raise ValueError(
            f"invalid shard spec {raw!r}: expected '<index>/<total>' with 1 <= index <= total"
        )
    index = int(match.group(1))
    total = int(match.group(2))
    if index > total:
        raise ValueError(
            f"invalid shard spec {raw!r}: shard index {index} exceeds total shards {total}"
        )
    return index, total


def _is_pytest_test_file(rel: Path) -> bool:
    for part in rel.parts[:-1]:
        if part == "__pycache__" or part.startswith("."):
            return False
    name = rel.name
    return (name.startswith("test_") or name.endswith("_test.py")) and name.endswith(
        ".py"
    )


def discover_live_test_files(
    tests_dir: Path, *, include_soak: bool = False
) -> list[tuple[Path, int]]:
    if not tests_dir.is_dir():
        raise ValueError(f"live tests directory does not exist: {tests_dir}")
    entries: list[tuple[Path, int]] = []
    for path in sorted(
        tests_dir.rglob("*.py"),
        key=lambda p: p.relative_to(tests_dir).as_posix(),
    ):
        if not path.is_file():
            continue
        rel = path.relative_to(tests_dir)
        if not _is_pytest_test_file(rel):
            continue
        if path.name == SOAK_FILE and not include_soak:
            continue
        line_count = len(path.read_text(encoding="utf-8").splitlines())
        entries.append((path, max(1, line_count)))
    return entries


def partition_lpt(
    items: list[tuple[Path, int]],
    shard_index: int,
    shard_total: int,
    *,
    base_dir: Path | None = None,
) -> list[Path]:
    # Reject impossible shard totals before allocating shard arrays/buckets
    # (a typo like `1/1000000000` must fail fast, not exhaust memory).
    if not items or shard_total > len(items):
        raise ValueError(
            f"shard {shard_index}/{shard_total} cannot partition {len(items)} test files "
            f"(total shards {shard_total} exceeds candidate count {len(items)})"
        )

    def sort_key(path: Path) -> str:
        if base_dir is not None:
            return path.relative_to(base_dir).as_posix()
        return path.as_posix()

    ordered = sorted(items, key=lambda pair: (-pair[1], sort_key(pair[0])))
    weights = [0] * shard_total
    counts = [0] * shard_total
    buckets: list[list[Path]] = [[] for _ in range(shard_total)]
    for path, weight in ordered:
        target = min(range(shard_total), key=lambda i: (weights[i], counts[i], i))
        buckets[target].append(path)
        weights[target] += weight
        counts[target] += 1
    selected = sorted(buckets[shard_index - 1], key=sort_key)
    if not selected:
        raise ValueError(
            f"shard {shard_index}/{shard_total} resolved to 0 test files "
            f"(candidates={len(items)})"
        )
    return selected


def select_shard(
    tests_dir: Path,
    shard_spec: str,
    *,
    include_soak: bool = False,
) -> list[Path]:
    shard_index, shard_total = parse_shard_spec(shard_spec)
    items = discover_live_test_files(tests_dir, include_soak=include_soak)
    return partition_lpt(items, shard_index, shard_total, base_dir=tests_dir)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--shard", required=True, help="Shard spec '<index>/<total>' (e.g. 1/2)"
    )
    parser.add_argument(
        "--tests-dir",
        type=Path,
        default=Path("tests/live"),
        help="Directory containing live pytest files",
    )
    parser.add_argument(
        "--relative-to",
        type=Path,
        default=None,
        help="Emit paths relative to this directory",
    )
    args = parser.parse_args(argv)
    include_soak = bool(os.environ.get(SOAK_ENV, "").strip())
    try:
        selected = select_shard(args.tests_dir, args.shard, include_soak=include_soak)
    except ValueError as error:
        print(f"select_live_millrace_shard: {error}", file=sys.stderr)
        return 1
    for path in selected:
        out = (
            path.relative_to(args.relative_to) if args.relative_to is not None else path
        )
        print(out.as_posix())
    return 0


if __name__ == "__main__":
    sys.exit(main())
