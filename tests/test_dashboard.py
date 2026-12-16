"""Exercise the public dashboard command without a real terminal."""

import subprocess
import sys
import unittest
from pathlib import Path

DASHBOARD = Path(__file__).resolve().parents[1] / "tools" / "dashboard.py"


def run_dashboard(*args):
    return subprocess.run(
        [sys.executable, str(DASHBOARD), *args], capture_output=True,
        text=True, timeout=5,
    )


class DashboardTests(unittest.TestCase):
    def test_static_always_prints_exactly_one_snapshot(self):
        for ticks in ("0", "-1", "3"):
            with self.subTest(ticks=ticks):
                result = run_dashboard("--static", "--ticks", ticks)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.count("DISTRIBUTED STATEFUL RUNTIME TELEMETRY MONITOR"), 1)
                self.assertEqual(result.stderr, "")

    def test_static_snapshot_is_plain_text(self):
        result = run_dashboard("--static")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Total Ingested Events:", result.stdout)
        self.assertNotIn("\x1b", result.stdout)

    def test_snapshot_exposes_simulated_source_without_claiming_health(self):
        result = run_dashboard("--static")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Source: SIMULATED (no runtime connection)", result.stdout)
        self.assertNotIn("HEALTHY (ACTIVE)", result.stdout)

    def test_live_mode_rejects_nonpositive_refresh_count(self):
        result = run_dashboard("--ticks", "0")
        self.assertEqual(result.returncode, 2)
        self.assertIn("--ticks must be at least 1", result.stderr)
        self.assertEqual(result.stdout, "")
