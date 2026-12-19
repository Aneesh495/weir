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
