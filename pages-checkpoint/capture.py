"""Independently verify the entire native bounded checkpoint prefix table."""
import itertools
import json
import pathlib
import subprocess
import sys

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
out.write_text(json.dumps({"source":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
  "rows":rows},indent=2)+"\n")
print(f"Actual native MoonBit checkpoint coordinator: {len(rows)} prefixes, manifest order and first snapshot identity verified.")
