"""GC watermark and the 75% baseline-throughput SLO."""

import unittest

from zns_validator import BenchmarkConfig, run_benchmark


class TestThroughputSLO(unittest.TestCase):
    def test_full_benchmark_passes_75_percent_and_watermark(self):
        report = run_benchmark(BenchmarkConfig())
        self.assertTrue(report["passed"], msg=report)
        gc = report["gc_run"]
        self.assertGreaterEqual(gc["ratio_vs_baseline"], 0.75 - 1e-9)
        self.assertGreaterEqual(gc["min_available_zones"], report["config"]["watermark"])
        self.assertTrue(gc["watermark_ok"])
        self.assertTrue(gc["unaffected_namespaces_ok"])
        self.assertTrue(gc["data_verified"])
        self.assertTrue(gc["invariants_ok"])
        self.assertEqual(set(gc["gc"]["reclaimed_zones"]),
                         {"z-00", "z-01", "z-02", "z-03", "z-04", "z-05"})
        # The troubled namespace and every steady namespace verified all live data.
        for stat in gc["namespaces"]:
            self.assertTrue(stat["all_data_verified"], stat)
            if stat["unaffected"]:
                self.assertEqual(stat["gc_victim_zones"], [])
                self.assertGreater(stat["writes"], 0)

    def test_benchmark_is_deterministic(self):
        config = BenchmarkConfig(rounds=8, setup_ops=24)
        first = run_benchmark(config)
        second = run_benchmark(config)
        self.assertEqual(
            first["gc_run"]["ratio_vs_baseline"],
            second["gc_run"]["ratio_vs_baseline"],
        )
        self.assertEqual(first["gc_run"]["gc"]["blocks_moved"],
                         second["gc_run"]["gc"]["blocks_moved"])

    def test_quick_profile_still_meets_slo(self):
        config = BenchmarkConfig(rounds=12, setup_ops=24)
        report = run_benchmark(config)
        self.assertTrue(report["passed"], msg=report["gc_run"])
        self.assertGreaterEqual(report["gc_run"]["ratio_vs_baseline"], 0.75)


if __name__ == "__main__":
    unittest.main()
