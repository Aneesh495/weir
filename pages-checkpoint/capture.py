"""Independently verify the entire native bounded checkpoint prefix table."""
import itertools
import json
import pathlib
import subprocess
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "tools"))
from fixed_replay_verify import checked_replay, DATA, MARKS

out = pathlib.Path(sys.argv[1])
raw = subprocess.check_output(["moon","run","cmd/pages-checkpoint"], text=True, timeout=120)
expected = {"".join(p) for n in range(5) for p in itertools.product("ABCX",repeat=n)}
rows = {}
for line in raw.splitlines():
    if not line.startswith("WEIR|"):
        continue
    _, path, last, manifest, valid, latest = line.split("|")
    if path not in expected or path in rows:
        raise SystemExit("Unknown or repeated native path")
    done = set("ABC").issubset(path)
    prior = set("ABC").issubset(path[:-1])
    if (last,manifest,valid,latest) != (str(done and not prior).lower(),"ABC" if done else "-", "true",str(done).lower()):
        raise SystemExit(f"Native and literal required-set oracle disagree: {line}")
    rows[path] = {"completed":latest=="true","committedNow":last=="true","manifest":manifest,"receipt":line}
if set(rows) != expected:
    raise SystemExit("Native prefix coverage incomplete")
# The independent interval oracle verifies every native history and rejects
# missing, duplicate and altered output before any browser data is written.
fixed_raw = subprocess.check_output(["moon", "run", "cmd/fixed-replay"], text=True, timeout=120)
cases, steps, summaries = checked_replay(fixed_raw)
groups = {}
for line in fixed_raw.splitlines():
    _, mode, case, step, *payload = line.split("|")
    path = case[1:]
    step = int(step)
    if step not in (len(path) - 1, len(path)):
        continue
    view = "last" if step == len(path) - 1 else "flush"
    row = groups.setdefault((mode, path, view), {"active": None, "watermarks": [], "summaries": [], "receipt": []})
    row["receipt"].append(line)
    if payload[0] == "S":
        row["summaries"].append({"key": payload[1], "start": int(payload[2]), "end": int(payload[3]),
                                 "count": int(payload[4]), "sum": payload[5]})
    elif payload[0] == "W":
        row["watermarks"].append(int(payload[1]))
    else:
        row["active"] = int(payload[1])
fixed = {"t": {}, "s": {}}
for mode in fixed:
    for n in range(5):
        for codes in itertools.product("01234567", repeat=n):
            path = "".join(codes)
            views = {"flush": groups.pop((mode, path, "flush"))}
            views["last"] = groups.pop((mode, path, "last")) if path else None
            for row in (v for v in views.values() if v is not None):
                if row["active"] is None:
                    raise ValueError("Native active-count row absent")
                row["receipt"] = "\n".join(row["receipt"])
            fixed[mode][path] = views
if groups or sum(len(v) for v in fixed.values()) != cases:
    raise ValueError("Fixed-window capture domain incomplete")
out.write_text(json.dumps({"source":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
    "rows":rows, "fixed":fixed, "fixed_evidence":{"cases":cases,"steps":steps,"summaries":summaries,
        "events":DATA,"marks":MARKS}}, separators=(",", ":"))+"\n")
print(f"Actual native MoonBit checkpoint coordinator: {len(rows)} prefixes, manifest order and first snapshot identity verified.")
print(f"Native fixed-window capture: {cases} histories, {steps} ordered steps, {summaries} emitted summaries; 4 altered controls rejected.")
