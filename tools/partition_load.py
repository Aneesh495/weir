#!/usr/bin/env python3
"""Offline load forecast for saved Weir JSONL; not live MoonBit placement."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
import sys

MAX_LINE = 1024 * 1024
MAX_KEYS = 100_000


def unique(pairs):
    data = {}
    for key, value in pairs:
        if key in data:
            raise ValueError(f"duplicate JSON field: {key}")
        data[key] = value
    return data


def no_constant(value):
    raise ValueError(f"invalid JSON constant: {value}")


def read_costs(stream):
    costs = defaultdict(lambda: [0, 0])
    while True:
        raw = stream.readline(MAX_LINE + 1)
        if not raw:
            break
        if len(raw) > MAX_LINE:
            raise ValueError("JSONL row exceeds 1 MiB")
        record = json.loads(raw, object_pairs_hook=unique, parse_constant=no_constant)
        if not isinstance(record, dict) or not isinstance(record.get("key"), str):
            raise ValueError("each JSONL row needs a string key")
        # Reject finite-looking exponent overflows as well as named constants.
        json.dumps(record, allow_nan=False)
        key = record["key"]
        if key not in costs and len(costs) >= MAX_KEYS:
            raise ValueError("distinct key limit exceeded")
        costs[key][0] += 1
        costs[key][1] += len(raw)
    return costs


def profile(costs, partitions):
    hashed = [[0, 0, 0] for _ in range(partitions)]
    greedy = [[0, 0, 0] for _ in range(partitions)]
    for key, (events, size) in costs.items():
        index = int.from_bytes(sha256(key.encode()).digest()[:8], "big") % partitions
        for i, value in enumerate((1, events, size)):
            hashed[index][i] += value
    # Keep keys indivisible; this is an offline heuristic upper bound, not an
    # online assignment change or claim of optimality.
    for key, (events, size) in sorted(costs.items(), key=lambda pair: (-pair[1][1], pair[0])):
        index = min(range(partitions), key=lambda x: (greedy[x][2], x))
        for i, value in enumerate((1, events, size)):
            greedy[index][i] += value
    labels = ("keys", "events", "bytes")
    totals = dict(zip(labels, map(sum, zip(*hashed))))
    def summarize(loads):
        return {
            "partitions": [{"partition": i, **dict(zip(labels, row))} for i, row in enumerate(loads)],
            "max_to_mean": {label: max(row[index] for row in loads) * partitions / totals[label]
                            if totals[label] else None for index, label in enumerate(labels)},
        }
    lower = (max(1.0, partitions * max(size for _, size in costs.values()) / totals["bytes"])
             if costs else None)
    return {"scope": "offline-jsonl-byte-load-estimate", "hash_algorithm": "sha256-prefix64-mod",
            "totals": totals, "hash": summarize(hashed), "greedy_bytes": summarize(greedy),
            "indivisible_key_lower_bound_bytes": lower}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partitions", type=int, default=8)
    args = parser.parse_args()
    if not 1 <= args.partitions <= 256:
        parser.error("--partitions must be between 1 and 256")
    try:
        result = profile(read_costs(sys.stdin.buffer), args.partitions)
    except (ValueError, UnicodeError, RecursionError) as error:
        print(f"partition-load: {error}", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
