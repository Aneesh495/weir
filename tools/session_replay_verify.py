"""Verify actual MoonBit replay output with a literal independent tick oracle.

The detached package contains only the local session subsystem and its tests.
No network, external inputs, production event data or provider is used.
"""
import argparse
import hashlib
import io
import itertools
import pathlib
import shutil
import subprocess
import tempfile
import zipfile
from collections import Counter
from decimal import Decimal

ROOT = pathlib.Path(__file__).resolve().parents[1]
MOON = shutil.which("moon") or str(pathlib.Path.home() / ".moon/bin/moon")
DATA = (("a", 0, 1), ("a", 2, 3), ("a", 4, 5), ("b", 1, 7))
MARKS = (2, 4, 6)


def tick_groups(events):
    for key in ("a", "b"):
        group = []
        last = None
        for tick in range(7):
            here = [(k, t, v) for k, t, v in events if k == key and t == tick]
            if not here:
                continue
            if last is not None and tick > last + 2:
                yield group
                group = []
            group.extend(here)
            last = tick
        if group:
            yield group


def expected(codes):
    events = []
    mark = None
    for code in (*codes, 7):
        summaries = []
        wm = []
        if code < 4:
            event = DATA[code]
            if mark is None or event[1] > mark:
                events.append(event)
        else:
            current = MARKS[code - 4] if code < 7 else 9
            if mark is None or current > mark:
                mark = current
                keep = []
                for group in tick_groups(events):
                    start, end = group[0][1], group[-1][1] + 2
                    if end <= mark:
                        summaries.append(("S", group[0][0], start * 1000, end * 1000,
                                          len(group), Decimal(sum(v for _, _, v in group))))
                    else:
                        keep.extend(group)
                events = keep
                wm.append(("W", current * 1000))
        yield Counter(summaries), wm, ("A", len(list(tick_groups(events))))


def verify(raw):
    actual = {}
    for line in raw.splitlines():
        if not line.startswith("SESSION|"):
            raise ValueError(f"Unexpected native line: {line}")
        _, case, step, *fields = line.split("|")
        tag = fields[0]
        if tag == "S" and len(fields) == 6:
            row = ("S", fields[1], *map(int, fields[2:5]), Decimal(fields[5]))
        elif tag in ("W", "A") and len(fields) == 2:
            row = (tag, int(fields[1]))
        else:
            raise ValueError(f"Malformed native row: {line}")
        actual.setdefault((case, int(step)), []).append(row)
    cases = steps = summaries = 0
    for depth in range(5):
        for codes in itertools.product(range(7), repeat=depth):
            case = "p" + "".join(map(str, codes))
            cases += 1
            for step, (s, w, active) in enumerate(expected(codes)):
                rows = actual.pop((case, step), [])
                count = sum(s.values())
                if (len(rows) != count + len(w) + 1
                        or Counter(rows[:count]) != s
                        or rows[count:-1] != w or rows[-1] != active):
                    raise ValueError(f"Mismatch {case}/{step}: {rows!r} expected {s!r}, {w!r}, {active!r}")
                steps += 1
                summaries += count
    if actual:
        raise ValueError(f"Unexpected case/steps: {list(actual)[:3]}")
    return cases, steps, summaries


def package():
    paths = [ROOT / "moon.mod", ROOT / "moon.pkg", ROOT / "weir.mbt",
             ROOT / "README.md", ROOT / "LICENSE", ROOT / "docs/watermarking.md"]
    for name in ("types", "window", "operator", "cmd/session-replay"):
        paths.extend(p for p in (ROOT / name).iterdir()
                     if p.is_file() and (p.suffix == ".mbt" or p.name == "moon.pkg"))
    paths.append(pathlib.Path(__file__).resolve())
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as archive:
        for p in sorted(paths):
            info = zipfile.ZipInfo(p.relative_to(ROOT).as_posix(), date_time=(1980, 1, 1, 0, 0, 0))
            info.external_attr = 0o100644 << 16
            archive.writestr(info, p.read_bytes())
    return buf.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=pathlib.Path, help="Write verified source ZIP to a new file")
    args = parser.parse_args()
    payload = package()
    if payload != package():
        raise RuntimeError("Source archive is not deterministic")
    with tempfile.TemporaryDirectory(prefix="weir-session-") as temp:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            archive.extractall(temp)
        subprocess.run([MOON, "test"], cwd=temp, check=True, timeout=120)
        raw = subprocess.check_output([MOON, "run", "cmd/session-replay"],
                                      cwd=temp, text=True, timeout=120)
        cases, steps, summaries = verify(raw)
        lines = raw.splitlines()
        first = next(i for i, line in enumerate(lines) if "|S|" in line)
        for bad in (lines[:first] + lines[first+1:],
                    lines[:first] + [lines[first], lines[first]] + lines[first+1:],
                    lines[:first] + [lines[first].rsplit("|", 1)[0] + "|9999"] + lines[first+1:]):
            try:
                verify("\n".join(bad))
            except ValueError:
                pass
            else:
                raise RuntimeError("Malformed replay was accepted")
    if args.archive is not None:
        with args.archive.open("xb") as out:
            out.write(payload)
    print(f"Detached native session replay: {cases} histories, {steps} ordered steps, "
          f"{summaries} summaries; 3 corrupt transcripts rejected; source SHA256 "
          f"{hashlib.sha256(payload).hexdigest()}")


if __name__ == "__main__":
    main()
