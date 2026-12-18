"""Exercise timestamp validation through the generator CLI."""
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


CLI = Path(__file__).resolve().parents[1] / "tools" / "generator.py"


class GeneratorCliTest(unittest.TestCase):
    def test_out_of_range_jitter_does_not_truncate_output(self):
        with TemporaryDirectory() as work:
            target = Path(work) / "events.jsonl"
            target.write_text("previous export\n", encoding="utf-8")
            for jitter in ("1e308", "1e16"):
                with self.subTest(jitter=jitter):
                    result = subprocess.run(
                        [sys.executable, str(CLI), "--count", "1", "--jitter", jitter,
                         "--output", str(target)], text=True, capture_output=True, timeout=10
                    )
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn("--jitter is too large", result.stderr)
                    self.assertNotIn("Traceback", result.stderr)
                    self.assertEqual(target.read_text(encoding="utf-8"), "previous export\n")

    def test_small_jitter_still_generates_integer_millisecond_timestamps(self):
        result = subprocess.run(
            [sys.executable, str(CLI), "--count", "3", "--jitter", "0"],
            text=True, capture_output=True, timeout=10, check=True,
        )
        records = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(len(records), 3)
        self.assertTrue(all(isinstance(record["ts"], int) for record in records))
        self.assertEqual(records[-1]["ts"] - records[0]["ts"], 1000)
