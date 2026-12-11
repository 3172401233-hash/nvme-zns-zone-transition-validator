"""Example scenarios and the command-line interface."""

import json
import subprocess
import sys
import unittest
from pathlib import Path

from tests.factories import EXAMPLE_BUG_SCENARIO, EXAMPLE_GC_SCENARIO, ROOT
from zns_validator import run_scenario_file


class TestExampleScenarios(unittest.TestCase):
    def test_bug_sequence_example_passes_all_expectations(self):
        report = run_scenario_file(str(EXAMPLE_BUG_SCENARIO))
        self.assertTrue(report["passed"], msg=report["summary"])
        self.assertEqual(report["summary"]["expectation_failures"], 0)
        self.assertEqual(report["summary"]["unexpected_errors"], 0)
        self.assertTrue(report["invariants"]["ok"])
        codes = [
            event["error"]["code"]
            for event in report["events"]
            if not event["ok"]
        ]
        for expected in (
            "RESET_IO_IN_FLIGHT",
            "STALE_GENERATION",
            "OWNER_MISMATCH",
            "ZONE_READ_ONLY",
            "ZONE_FULL",
        ):
            self.assertIn(expected, codes)
        self.assertIsNotNone(report["recovery"])
        self.assertEqual(report["recovery"]["verdict"], "RECONCILED")

    def test_gc_watermark_example_passes(self):
        report = run_scenario_file(str(EXAMPLE_GC_SCENARIO))
        self.assertTrue(report["passed"], msg=report["summary"])
        gc_event = next(e for e in report["events"] if e["op"] == "gc_run")
        self.assertTrue(gc_event["result"]["watermark_ok"])
        self.assertEqual(gc_event["result"]["zones_reclaimed"], 2)


class TestCli(unittest.TestCase):
    def _run_cli(self, *args):
        return subprocess.run(
            [sys.executable, "-m", "zns_validator", *args],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=60,
        )

    def test_run_example_json_exit_zero_and_report(self):
        completed = self._run_cli("run", str(EXAMPLE_BUG_SCENARIO))
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        report = json.loads(completed.stdout)
        self.assertEqual(report["verdict"], "PASS")

    def test_demo_builtin_exit_zero(self):
        completed = self._run_cli("demo", "--builtin", "--quiet")
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        report = json.loads(completed.stdout)
        self.assertTrue(report["passed"])

    def test_benchmark_text_exit_zero(self):
        completed = self._run_cli("benchmark", "--text")
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        self.assertIn("PASS", completed.stdout)
        self.assertIn("0.75", completed.stdout)

    def test_benchmark_quick_json_exit_zero(self):
        completed = self._run_cli("benchmark", "--quick")
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        report = json.loads(completed.stdout)
        self.assertTrue(report["passed"])

    def test_version(self):
        completed = self._run_cli("--version")
        self.assertEqual(completed.returncode, 0)
        self.assertIn("1.0.0", completed.stdout)

    def test_missing_scenario_returns_2(self):
        completed = self._run_cli("run", str(ROOT / "nope.json"))
        self.assertEqual(completed.returncode, 2)


if __name__ == "__main__":
    unittest.main()
