"""Materialize exact tracked source for the native fixed-window subsystem."""
from pathlib import Path
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = [
    "LICENSE",
    "README.md",
    "cmd/fixed-replay/main.mbt",
    "cmd/fixed-replay/moon.pkg",
    "docs/watermarking.md",
    "moon.mod",
    "moon.pkg",
    "operator/join.mbt",
    "operator/keyed_window.mbt",
    "operator/moon.pkg",
    "operator/operator_wbtest.mbt",
    "operator/sink.mbt",
    "operator/transforms.mbt",
    "operator/types.mbt",
    "operator/window_operator.mbt",
    "tools/fixed_replay_verify.py",
    "tools/fixed_source_kit.py",
    "types/control.mbt",
    "types/moon.pkg",
    "types/payload.mbt",
    "types/record.mbt",
    "types/timestamp.mbt",
    "types/timestamp_wbtest.mbt",
    "types/types_wbtest.mbt",
    "weir.mbt",
    "window/accumulator.mbt",
    "window/assigner.mbt",
    "window/merger.mbt",
    "window/model.mbt",
    "window/moon.pkg",
    "window/trigger.mbt",
    "window/window_wbtest.mbt"
]
ROOT_FILES = {"moon.mod", "moon.pkg", "weir.mbt", "README.md", "LICENSE", "docs/watermarking.md",
              "tools/fixed_replay_verify.py", "tools/fixed_source_kit.py"}
PACKAGES = ("types/", "operator/", "window/", "cmd/fixed-replay/")


def selected(path):
    return path in ROOT_FILES or any(path.startswith(p) and "/" not in path[len(p):]
                                    and (path.endswith(".mbt") or path.endswith("/moon.pkg")) for p in PACKAGES)


def source():
    records = {}
    listing = subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=ROOT)
    for entry in listing.split(b"\0"):
        if not entry:
            continue
        metadata, name = entry.decode().split("\t", 1)
        if not selected(name):
            continue
        mode, sha, stage = metadata.split()
        if mode != "100644" or stage != "0" or name in records:
            raise RuntimeError(f"unexpected source index entry {name}")
        data = subprocess.check_output(["git", "cat-file", "blob", sha], cwd=ROOT)
        if (ROOT / name).read_bytes() != data:
            raise RuntimeError(f"dirty source {name}")
        records[name] = (data, sha)
    if sorted(records) != EXPECTED:
        raise RuntimeError(f"source manifest differs: {sorted(set(EXPECTED)^set(records))}")
    return records


def kit(records):
    manifest = {name: {"git_blob": sha, "sha256": hashlib.sha256(data).hexdigest()}
                for name, (data, sha) in sorted(records.items())}
    payloads = {name: data for name, (data, _) in records.items()}
    payloads["SOURCE-MANIFEST.json"] = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as out:
        for name, data in sorted(payloads.items()):
            info = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            out.writestr(info, data)
    return buf.getvalue(), manifest


def main():
    destination = Path(sys.argv[1])
    payload, manifest = kit(source())
    if payload != kit(source())[0]:
        raise RuntimeError("source archive is not byte reproducible")
    with tempfile.TemporaryDirectory(prefix="weir-fixed-") as td:
        dest = Path(td)
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            if sorted(archive.namelist()) != sorted([*EXPECTED, "SOURCE-MANIFEST.json"]):
                raise RuntimeError("wrong source archive members")
            archive.extractall(dest)
        for name, record in manifest.items():
            data = (dest / name).read_bytes()
            if hashlib.sha256(data).hexdigest() != record["sha256"]:
                raise RuntimeError(f"detached content mismatch {name}")
        subprocess.run(["moon", "check"], cwd=dest, check=True, timeout=120)
        subprocess.run(["moon", "test"], cwd=dest, check=True, timeout=120)
        subprocess.run([sys.executable, "tools/fixed_replay_verify.py"], cwd=dest, check=True, timeout=180)
    with destination.open("xb") as output:
        output.write(payload)
    print(f"Exact detached fixed-window source: {len(manifest)} Git blobs, {len(payload)} bytes; SHA256 {hashlib.sha256(payload).hexdigest()}")


if __name__ == "__main__":
    main()
