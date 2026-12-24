import importlib.util
from pathlib import Path
import subprocess
import sys
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "bench" / "latency_profile.py"
SPEC = importlib.util.spec_from_file_location("latency_profile", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class LatencyProfileTests(unittest.TestCase):
    def test_published_percentiles_use_nearest_rank(self):
        profiler = MODULE.LatencyProfiler(sample_size=100)
        profiler.latencies_ns = [i * 1000 for i in range(1, 101)]
        for percentile, expected in ((0, 1), (50, 50), (95, 95), (99, 99), (99.9, 100), (100, 100)):
            with self.subTest(percentile=percentile):
                self.assertEqual(profiler.get_percentile(percentile), expected)

    def test_empty_sample_requests_are_cli_usage_errors(self):
        for limit in ("0", "-1"):
            with self.subTest(limit=limit):
                result = subprocess.run([sys.executable, str(SCRIPT), "--samples", limit],
                                        capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("--samples must be positive", result.stderr)
                self.assertNotIn("Traceback", result.stderr)

    def test_cli_distinguishes_simulated_stage_times_from_runtime_latency(self):
        result = subprocess.run([sys.executable, str(SCRIPT), "--samples", "3"],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("SIMULATED (no MoonBit runtime)", result.stdout)
        self.assertIn("Python stage time per synthetic event", result.stdout)
        self.assertNotIn("END-TO-END PIPELINE LATENCY", result.stdout)

    def test_one_sample_emits_a_report(self):
        result = subprocess.run([sys.executable, str(SCRIPT), "--samples", "1"],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Sample Events:     1", result.stdout)
        self.assertIn("p99.9", result.stdout)

    def test_completed_only_latency_can_hide_slow_tail(self):
        fast = [[0,5]] * 80
        baseline = MODULE.observed_window(fast + [[0,70]]*20,100)
        delayed = MODULE.observed_window(fast + [[0,None]]*20,100)
        self.assertEqual(baseline["completed_p95"],70)
        self.assertEqual(delayed["completed_p95"],5)
        self.assertEqual(delayed["completion_fraction"],.8)
        self.assertEqual(delayed["observed_mean_lower_bound"],24.)
        self.assertEqual(delayed["pending_oldest_age"],100)
        self.assertEqual(MODULE.observed_window([[100,None]],100)["observed_mean_lower_bound"],0)
        self.assertIsNone(MODULE.observed_window([[100,None]],100)["completed_p95"])

    def test_window_rejects_invalid_time_and_reports_area(self):
        # independent integer occupancy sum over time
        rows=[[0,3],[1,None],[2,5],[5,5]]
        out=MODULE.observed_window(rows,5)
        expected=sum(sum(a <= t < (5 if b is None else b) for a,b in rows) for t in range(5))
        self.assertEqual(out["observed_total_duration"],expected)
        for rows in ([[0,-1]],[[3,2]],[[0,6]],[[6,None]],[[True,1]],[]):
            with self.assertRaises(ValueError):
                MODULE.observed_window(rows,5)
