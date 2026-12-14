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
MILLRACE_DIR = ROOT / "millrace"
LIVE_TESTS_DIR = MILLRACE_DIR / "tests" / "live"
PYTHON_LIVE_WORKFLOW = ROOT / ".github" / "workflows" / "python-live.yml"


def _collect_pytest_live_nodeids(*targets: str) -> set[str]:
    env = {k: v for k, v in os.environ.items() if k != sharder.SOAK_ENV}
    cmd = [
        "uv",
        "run",
        "--locked",
        "pytest",
        "--collect-only",
        "-q",
        "-m",
        "live",
        *targets,
    ]
    result = subprocess.run(
        cmd,
        cwd=MILLRACE_DIR,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"pytest --collect-only failed ({result.returncode}):\n"
            f"{result.stdout}\n{result.stderr}"
        )
    return {
        line.strip()
        for line in result.stdout.splitlines()
        if "::" in line and line.strip().startswith("tests/")
    }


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

    def test_impossible_shard_total_is_rejected_before_allocation(self) -> None:
        items = [(Path("test_only.py"), 100)]
        for total in (2, 1_000_000_000):
            with (
                self.subTest(total=total),
                self.assertRaisesRegex(ValueError, "exceeds candidate count"),
            ):
                sharder.partition_lpt(items, 1, total)

        with self.assertRaisesRegex(ValueError, "exceeds candidate count"):
            sharder.select_shard(LIVE_TESTS_DIR, "1/1000000000", include_soak=False)

    def test_recursive_discovery_includes_nested_live_test_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "test_top.py").write_text(
                "def test_a(): pass\n" * 40, encoding="utf-8"
            )
            (root / "conftest.py").write_text("# helper\n", encoding="utf-8")
            (root / "livekit.py").write_text("# helper\n", encoding="utf-8")
            (root / "kafka").mkdir()
            (root / "kafka" / "test_recovery.py").write_text(
                "def test_b(): pass\n" * 30, encoding="utf-8"
            )
            (root / "nested" / "deep").mkdir(parents=True)
            (root / "nested" / "deep" / "replay_test.py").write_text(
                "def test_c(): pass\n" * 20, encoding="utf-8"
            )
            # Duplicate basename in another subdirectory must stay distinct and deterministic.
            (root / "other").mkdir()
            (root / "other" / "test_recovery.py").write_text(
                "def test_d(): pass\n" * 10, encoding="utf-8"
            )
            # Hidden directories and __pycache__ must be ignored like pytest does.
            (root / "__pycache__").mkdir()
            (root / "__pycache__" / "test_cached.py").write_text(
                "x = 1\n", encoding="utf-8"
            )
            (root / ".hidden").mkdir()
            (root / ".hidden" / "test_secret.py").write_text(
                "x = 1\n", encoding="utf-8"
            )

            discovered = {
                p.relative_to(root).as_posix()
                for p, _ in sharder.discover_live_test_files(root)
            }
            expected = {
                "test_top.py",
                "kafka/test_recovery.py",
                "nested/deep/replay_test.py",
                "other/test_recovery.py",
            }
            self.assertEqual(discovered, expected)

            s1 = {
                p.relative_to(root).as_posix()
                for p in sharder.select_shard(root, "1/2")
            }
            s2 = {
                p.relative_to(root).as_posix()
                for p in sharder.select_shard(root, "2/2")
            }
            self.assertTrue(s1)
            self.assertTrue(s2)
            self.assertEqual(s1 & s2, set())
            self.assertEqual(s1 | s2, expected)

    def test_real_live_suite_shards_match_pytest_recursive_collection(self) -> None:
        unsharded_nodeids = _collect_pytest_live_nodeids()
        self.assertGreaterEqual(len(unsharded_nodeids), 10)

        shard1_files = [
            p.relative_to(MILLRACE_DIR).as_posix()
            for p in sharder.select_shard(LIVE_TESTS_DIR, "1/2", include_soak=False)
        ]
        shard2_files = [
            p.relative_to(MILLRACE_DIR).as_posix()
            for p in sharder.select_shard(LIVE_TESTS_DIR, "2/2", include_soak=False)
        ]
        self.assertTrue(shard1_files)
        self.assertTrue(shard2_files)
        self.assertEqual(set(shard1_files) & set(shard2_files), set())

        shard1_nodeids = _collect_pytest_live_nodeids(*shard1_files)
        shard2_nodeids = _collect_pytest_live_nodeids(*shard2_files)
        self.assertTrue(shard1_nodeids)
        self.assertTrue(shard2_nodeids)
        self.assertEqual(shard1_nodeids & shard2_nodeids, set())
        self.assertEqual(shard1_nodeids | shard2_nodeids, unsharded_nodeids)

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
                str(MILLRACE_DIR),
            ],
            check=False,
            capture_output=True,
            text=True,
            env=env,
        )
        self.assertEqual(ok.returncode, 0, ok.stderr)
        lines = [ln for ln in ok.stdout.splitlines() if ln.strip()]
        self.assertTrue(lines)
        self.assertTrue(all(ln.startswith("tests/live/") for ln in lines))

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
