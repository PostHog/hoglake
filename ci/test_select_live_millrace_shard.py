"""Tests for deterministic sharding of the millrace live pytest suite."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import select_live_millrace_shard as sharder

ROOT = Path(__file__).resolve().parent.parent
LIVE_TESTS_DIR = ROOT / "millrace" / "tests" / "live"
PYTHON_LIVE_WORKFLOW = ROOT / ".github" / "workflows" / "python-live.yml"


class SelectLiveMillraceShardTest(unittest.TestCase):
    def test_valid_specs_parse(self) -> None:
        self.assertEqual(sharder.parse_shard_spec("1/1"), (1, 1))
        self.assertEqual(sharder.parse_shard_spec("1/2"), (1, 2))
        self.assertEqual(sharder.parse_shard_spec("2/2"), (2, 2))
        self.assertEqual(sharder.parse_shard_spec("3/4"), (3, 4))

    def test_invalid_specs_are_rejected(self) -> None:
        for bad in ("", "0/2", "3/2", "1/0", "-1/2", "1/2/3", "abc", "1 / 2", "01/2"):
            with self.subTest(spec=bad), self.assertRaises(ValueError):
                sharder.parse_shard_spec(bad)

    def test_lpt_partition_is_complete_disjoint_and_order_independent(self) -> None:
        items = [
            (Path("test_a.py"), 380),
            (Path("test_b.py"), 308),
            (Path("test_c.py"), 264),
            (Path("test_d.py"), 197),
            (Path("test_e.py"), 190),
            (Path("test_f.py"), 114),
            (Path("test_g.py"), 77),
        ]
        for total in (1, 2, 3, 4):
            with self.subTest(total=total):
                buckets = [
                    sharder.partition_lpt(items, idx, total)
                    for idx in range(1, total + 1)
                ]
                self.assertTrue(all(buckets))
                union = [p for b in buckets for p in b]
                self.assertEqual(len(union), len(set(union)))
                self.assertEqual(set(union), {p for p, _ in items})
                # Reversing the input order must yield identical shards.
                rev_buckets = [
                    sharder.partition_lpt(list(reversed(items)), idx, total)
                    for idx in range(1, total + 1)
                ]
                self.assertEqual(buckets, rev_buckets)

    def test_empty_shard_is_rejected(self) -> None:
        items = [(Path("test_only.py"), 100)]
        with self.assertRaises(ValueError):
            sharder.partition_lpt(items, 2, 2)

    def test_real_live_suite_shards_cover_every_non_soak_file(self) -> None:
        expected = {
            p for p in LIVE_TESTS_DIR.glob("test_*.py") if p.name != sharder.SOAK_FILE
        }
        self.assertGreaterEqual(len(expected), 10)
        shard1 = set(sharder.select_shard(LIVE_TESTS_DIR, "1/2", include_soak=False))
        shard2 = set(sharder.select_shard(LIVE_TESTS_DIR, "2/2", include_soak=False))
        self.assertTrue(shard1)
        self.assertTrue(shard2)
        self.assertEqual(shard1 & shard2, set())
        self.assertEqual(shard1 | shard2, expected)

    def test_soak_file_is_included_only_when_enabled(self) -> None:
        without_soak = {
            p.name
            for p, _ in sharder.discover_live_test_files(
                LIVE_TESTS_DIR, include_soak=False
            )
        }
        with_soak = {
            p.name
            for p, _ in sharder.discover_live_test_files(
                LIVE_TESTS_DIR, include_soak=True
            )
        }
        self.assertNotIn(sharder.SOAK_FILE, without_soak)
        self.assertIn(sharder.SOAK_FILE, with_soak)

    def test_cli_outputs_relative_paths_and_fails_on_invalid_shard(self) -> None:
        env = {k: v for k, v in os.environ.items() if k != sharder.SOAK_ENV}
        ok = subprocess.run(
            [
                sys.executable,
                str(Path(sharder.__file__)),
                "--shard",
                "1/2",
                "--tests-dir",
                str(LIVE_TESTS_DIR),
                "--relative-to",
                str(ROOT / "millrace"),
            ],
            check=False,
            capture_output=True,
            text=True,
            env=env,
        )
        self.assertEqual(ok.returncode, 0, ok.stderr)
        lines = [ln for ln in ok.stdout.splitlines() if ln.strip()]
        self.assertTrue(lines)
        self.assertTrue(all(ln.startswith("tests/live/test_") for ln in lines))

        with tempfile.TemporaryDirectory() as tmp:
            bad = subprocess.run(
                [
                    sys.executable,
                    str(Path(sharder.__file__)),
                    "--shard",
                    "1/2",
                    "--tests-dir",
                    tmp,
                ],
                check=False,
                capture_output=True,
                text=True,
                env=env,
            )
            self.assertNotEqual(bad.returncode, 0)

    def test_python_live_workflow_matrix_matches_shard_total(self) -> None:
        text = PYTHON_LIVE_WORKFLOW.read_text(encoding="utf-8")
        matrix_match = re.search(
            r"live-millrace:.*?matrix:\s*\n\s*shard:\s*\[([^\]]+)\]",
            text,
            flags=re.DOTALL,
        )
        self.assertIsNotNone(matrix_match, "live-millrace matrix.shard not found")
        shards = [int(x.strip()) for x in matrix_match.group(1).split(",")]
        self.assertEqual(shards, list(range(1, len(shards) + 1)))
        env_match = re.search(
            r"MILLRACE_LIVE_SHARD:\s*\$\{\{\s*matrix\.shard\s*\}\}/([0-9]+)",
            text,
        )
        self.assertIsNotNone(env_match, "MILLRACE_LIVE_SHARD not wired in workflow")
        self.assertEqual(int(env_match.group(1)), len(shards))


if __name__ == "__main__":
    unittest.main()
