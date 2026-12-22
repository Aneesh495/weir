"""Exercise the public dashboard command without a real terminal."""

import subprocess
import sys
import unittest
from unittest.mock import patch
from pathlib import Path

from tools.dashboard import StreamingDashboard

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

    def test_wall_clock_adjustments_do_not_change_elapsed_time_or_checkpoint_cadence(self):
        with patch("tools.dashboard.time.time", return_value=10_000) as wall, \
             patch("tools.dashboard.time.monotonic", return_value=100) as elapsed:
            dashboard = StreamingDashboard(mode="static")
            wall.return_value = 20_000
            elapsed.return_value = 102
            dashboard.update_metrics()
            self.assertEqual(dashboard.last_checkpoint_id, 18)
            self.assertIn("Uptime: 2.0s", dashboard.render())

            wall.return_value = 8_000
            elapsed.return_value = 107
            dashboard.update_metrics()
            self.assertEqual(dashboard.last_checkpoint_id, 19)
            snapshot = dashboard.render()
            self.assertIn("Uptime: 7.0s", snapshot)
            self.assertIn("Watermark = 7999.988s", snapshot)

    def test_live_output_redirected_to_a_file_is_plain_and_keeps_requested_ticks(self):
        result = run_dashboard("--ticks", "2")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            result.stdout.count("DISTRIBUTED STATEFUL RUNTIME TELEMETRY MONITOR"), 2
        )
        self.assertNotIn("\x1b", result.stdout)
        self.assertEqual(result.stderr, "")

    def test_bloom_probe_share_reflects_current_counts(self):
        dashboard = StreamingDashboard(mode="static")
        for hits, misses, expected in ((3, 1, "75.0% hit share"),
                                       (0, 5, "0.0% hit share"),
                                       (5, 0, "100.0% hit share"),
                                       (0, 0, "no probes")):
            with self.subTest(hits=hits, misses=misses):
                dashboard.bloom_filter_hits = hits
                dashboard.bloom_filter_misses = misses
                line = next(line for line in dashboard.render().splitlines()
                            if "Bloom Filter Probes" in line)
                self.assertIn(expected, line)
                self.assertNotIn("prune rate", line)

    def test_live_mode_rejects_nonpositive_refresh_count(self):
        result = run_dashboard("--ticks", "0")
        self.assertEqual(result.returncode, 2)
        self.assertIn("--ticks must be at least 1", result.stderr)
        self.assertEqual(result.stdout, "")
