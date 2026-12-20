"""Regression tests for the verifier's aggregate parity gate."""
import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from tools.verifier import StreamRuntimeSimulator, compare_windows, run_verification


class CompareWindowsTest(unittest.TestCase):
    def setUp(self):
        self.key = ("fixture", 0, 1000)
        self.batch = {self.key: {"count": 2.0, "sum": 6.0, "min": 2.0, "max": 4.0}}

    def test_same_stats_pass(self):
        self.assertEqual(compare_windows(self.batch, self.batch), [])

    def test_extra_window_fails(self):
        stream = {**self.batch, ("unexpected", 0, 1000): self.batch[self.key]}
        self.assertRegex(" ".join(compare_windows(self.batch, stream)), "Unexpected window")

    def test_missing_window_fails(self):
        self.assertRegex(" ".join(compare_windows(self.batch, {})), "Missing window")

    def test_matching_count_and_sum_do_not_hide_wrong_extrema(self):
        stream = {self.key: {"count": 2.0, "sum": 6.0, "min": 3.0, "max": 3.0}}
        messages = compare_windows(self.batch, stream)
        self.assertEqual(len(messages), 2)
        self.assertRegex(" ".join(messages), "min mismatch")
        self.assertRegex(" ".join(messages), "max mismatch")

    def test_non_finite_stream_sum_cannot_pass(self):
        stream = {self.key: {**self.batch[self.key], "sum": float("nan")}}
        self.assertRegex(" ".join(compare_windows(self.batch, stream)), "sum mismatch")

    def test_verification_fails_with_corrupted_stream_output(self):
        advance = StreamRuntimeSimulator.advance_watermark

        def corrupt(simulator, ts):
            advance(simulator, ts)
            next(iter(simulator.emitted.values()))["min"] = -99.0
            simulator.emitted[("spurious", 0, 1000)] = {
                "count": 1.0, "sum": 1.0, "min": 1.0, "max": 1.0
            }

        with patch.object(StreamRuntimeSimulator, "advance_watermark", corrupt):
            with redirect_stdout(io.StringIO()) as output:
                self.assertFalse(run_verification(num_events=20, max_delay_ms=0))
        self.assertIn("min mismatch", output.getvalue())
        self.assertIn("Unexpected window", output.getvalue())


class ReproductionTest(unittest.TestCase):
    def test_explicit_seed_reproduces_the_same_event_stream(self):
        from tools.verifier import BatchGoldenReference

        original_compute = BatchGoldenReference.compute
        captures = []

        def record(reference, events):
            captures.append(events)
            return original_compute(reference, events)

        with patch.object(BatchGoldenReference, "compute", record):
            with redirect_stdout(io.StringIO()) as output:
                for seed in (0, 1234, 0):
                    self.assertTrue(run_verification(num_events=30, max_delay_ms=20, seed=seed))

        self.assertEqual(captures[0], captures[2])
        self.assertNotEqual(captures[0], captures[1])
        self.assertIn("seed=1234", output.getvalue())
