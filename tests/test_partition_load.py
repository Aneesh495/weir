import io
import json
import subprocess
import sys
import unittest
from collections import Counter
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "tools/partition_load.py"

def fixture(weights):
    return [json.dumps({"key": str(k), "payload": "x"*size}, separators=(",", ":")).encode()+b"\n"
            for k, lengths in enumerate(weights) for size in lengths]

def invoke(lines, partitions=8):
    return subprocess.run([sys.executable, str(CLI), "--partitions", str(partitions)],
                          input=b"".join(lines), capture_output=True, timeout=10)

class PartitionLoadTests(unittest.TestCase):
    def test_skewed_byte_load_preserves_key_and_count_oracle(self):
        lines = fixture([[2048] * 8] + [[1] * 8] * 31)
        result = invoke(lines)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        counts, sizes, keys = Counter(), Counter(), Counter()
        seen = set()
        for line in lines:
            key = json.loads(line)["key"]
            part = int.from_bytes(sha256(key.encode()).digest()[:8], "big") % 8
            counts[part] += 1
            sizes[part] += len(line)
            if key not in seen:
                keys[part] += 1
                seen.add(key)
        self.assertEqual(report["hash"]["partitions"], [
            {"partition": i, "keys": keys[i], "events": counts[i], "bytes": sizes[i]} for i in range(8)])
        self.assertGreater(report["hash"]["max_to_mean"]["bytes"], report["hash"]["max_to_mean"]["events"])
        self.assertEqual(report["totals"]["events"], len(lines))
        self.assertEqual(report["totals"]["bytes"], sum(map(len, lines)))
        self.assertLessEqual(report["greedy_bytes"]["max_to_mean"]["bytes"],
                             report["hash"]["max_to_mean"]["bytes"])
        self.assertGreaterEqual(report["greedy_bytes"]["max_to_mean"]["bytes"], report["indivisible_key_lower_bound_bytes"])
        reversed_result = invoke(list(reversed(lines)))
        self.assertEqual(json.loads(reversed_result.stdout), report)
    def test_empty_and_one_partition(self):
        empty = json.loads(invoke([], 3).stdout)
        self.assertEqual(empty["totals"]["bytes"], 0)
        self.assertIsNone(empty["hash"]["max_to_mean"]["bytes"])
        one = json.loads(invoke(fixture([[1], [9]]), 1).stdout)
        self.assertEqual(one["hash"]["max_to_mean"], {"keys":1.0,"events":1.0,"bytes":1.0})
    def test_bad_records_and_partition_bounds(self):
        for lines, parts in (([b'{"key":4}\n'], 2), ([b'{"key":"a","key":"b"}\n'], 2),
                             ([b'{"key":"x","payload":NaN}\n'], 2), ([b'no json\n'], 2), ([], 0)):
            with self.subTest(lines=lines, parts=parts):
                result = invoke(lines, parts)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, b"")
                self.assertNotIn(b"Traceback", result.stderr)

if __name__ == "__main__":
    unittest.main()
