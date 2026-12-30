"""Independent literal interval oracle for real MoonBit fixed-window replay."""
from collections import Counter
from decimal import Decimal
from itertools import product
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
DATA = (("a", -3, 1), ("b", -1, 3), ("a", 0, 5), ("a", 2, 7), ("b", 5, 9))
MARKS = (-1, 2, 4, 10)


def expected(mode, codes):
    # Enumerate interval membership by a literal bounded integer domain,
    # not the production quotient/remainder assigner or its insertion order.
    active = {}
    frontier = None
    width = 4
    slide = 4 if mode == "t" else 2
    for code in (*codes, 8):
        summaries = Counter()
        marks = []
        if code < len(DATA):
            key, t, value = DATA[code]
            if frontier is None or t > frontier:
                for start in range(-8, 9, slide):
                    if start <= t < start + width:
                        active.setdefault((key, start), []).append(value)
        else:
            t = MARKS[code - len(DATA)]
            if frontier is None or t > frontier:
                frontier = t
                for (key, start), values in list(active.items()):
                    if start + width <= t:
                        summaries[("S", key, start * 1000, (start + width) * 1000,
                                   len(values), Decimal(sum(values)))] += 1
                        del active[key, start]
                marks.append(("W", t * 1000))
        yield summaries, marks, ("A", len(active))


def verify(raw):
    actual = {}
    for line in raw.splitlines():
        fields = line.split("|")
        if len(fields) < 6 or fields[0] != "FIXED" or fields[1] not in ("t", "s"):
            raise ValueError(f"unexpected native row: {line}")
        _, mode, case, step, *payload = fields
        if payload[0] == "S" and len(payload) == 6:
            row = ("S", payload[1], *map(int, payload[2:5]), Decimal(payload[5]))
        elif payload[0] in ("W", "A") and len(payload) == 2:
            row = (payload[0], int(payload[1]))
        else:
            raise ValueError(f"invalid native receipt: {line}")
        actual.setdefault((mode, case, int(step)), []).append(row)
    cases = steps = summaries = 0
    for mode in ("t", "s"):
        for depth in range(5):
            for codes in product(range(8), repeat=depth):
                case = "p" + "".join(map(str, codes))
                cases += 1
                for step, (s, w, a) in enumerate(expected(mode, codes)):
                    rows = actual.pop((mode, case, step), [])
                    n = sum(s.values())
                    if len(rows) != n + len(w) + 1 or Counter(rows[:n]) != s or rows[n:-1] != w or rows[-1] != a:
                        raise ValueError(f"mismatch {mode}/{case}/{step}: {rows!r}, expected {s!r}, {w!r}, {a!r}")
                    steps += 1
                    summaries += n
    if actual:
        raise ValueError(f"unexpected native case/step: {next(iter(actual))}")
    assert (cases, steps) == (9362, 45474)
    return cases, steps, summaries


def checked_replay(raw):
    results = verify(raw)
    lines = raw.splitlines()
    first = next(i for i, line in enumerate(lines) if "|S|" in line)
    mark = next(i for i, line in enumerate(lines) if "|W|" in line)
    for bad in (lines[:first] + lines[first+1:],
                lines[:first] + [lines[first], lines[first]] + lines[first+1:],
                lines[:first] + [lines[first].rsplit("|", 1)[0] + "|9999"] + lines[first+1:],
                lines[:mark] + [lines[mark].rsplit("|", 1)[0] + "|9999"] + lines[mark+1:]):
        try:
            verify("\n".join(bad))
        except ValueError:
            pass
        else:
            raise RuntimeError("altered transcript accepted")
    return results


def main():
    raw = subprocess.check_output(["moon", "run", "cmd/fixed-replay"], cwd=ROOT, text=True, timeout=120)
    cases, steps, summaries = checked_replay(raw)
    print(f"Native fixed-window replay: {cases} histories, {steps} ordered steps, {summaries} summaries; 4 altered receipts rejected")


if __name__ == "__main__":
    main()
