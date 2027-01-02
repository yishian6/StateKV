"""Bind completed rounds to the executable set and experiment settings."""
import csv
import hashlib
import json
import os
import subprocess
from collections import defaultdict, deque
from pathlib import Path


BUILD_FILES = ("statekv-server", "statekv-cli", "tests/bench/kv_bench",
               "tests/bench/statekv_bench_progress", "tests/cluster/statekv-compare-replicas",
               "CMakeCache.txt")


def write_source_diff(target):
    """Keep repository and portable runs tied to the same build inputs."""
    roots = ["CMakeLists.txt", "CMakePresets.json", "apps", "include", "src", "patches", "proto", "tests"]
    files = subprocess.check_output(["git", "ls-files", "-z", "--others", "--exclude-standard", "--", *roots])
    with target.open("wb") as patch:
        subprocess.run(["git", "diff", "--binary", "HEAD", "--", *roots], stdout=patch, check=True)
        for raw in files.split(b"\0"):
            if not raw:
                continue
            path = Path(os.fsdecode(raw))
            if path.name != "CMakeLists.txt" and path.suffix not in (
                    ".cpp", ".c", ".h", ".hxx", ".cmake", ".patch", ".proto", ".sh", ".py"):
                continue
            diff = subprocess.run(["git", "diff", "--no-index", "--binary", "--", "/dev/null", path],
                                  stdout=patch)
            if diff.returncode != 1:
                diff.check_returncode()


def round_plan(smoke=False, put32=False):
    """The runner and report must agree on every expected round, including its ordinal."""
    if smoke and put32:
        raise ValueError("incompatible benchmark modes")
    if smoke:
        return [("mixed-8-1", "mixed", 8), ("fault-1-1", "fault", 1)]
    if put32:
        return [(f"put-32-{r}", "put", 32) for r in (1, 2)]
    loads = [(op, n) for n in (1, 8, 32) for op in ("put", "get")] + [("mixed", 32)]
    return ([(f"{op}-{n}-{r}", op, n) for r in range(1, 4) for op, n in loads] +
            [(f"fault-1-{r}", "fault", 1) for r in range(1, 6)])


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def fingerprint(build):
    hashes = {name: digest(build/name) for name in BUILD_FILES}
    for script in ("run.py", "provenance.py"):
        hashes[script] = digest(Path(__file__).with_name(script))
    return hashes


def check_build(build, expected):
    if not expected or fingerprint(build) != expected:
        raise RuntimeError("missing or mismatched benchmark build, use a new output directory")


def complete(out, hashes):
    # Publish only after shutdown, replica comparison and summary checks succeed.
    temp = out/"complete.tmp"
    temp.write_text(json.dumps(hashes))
    temp.replace(out/"complete.json")


def stable_rounds(root):
    # Keep only the last two samples per round, even for long catch-up logs.
    recent = defaultdict(lambda: deque(maxlen=2))
    counts = defaultdict(int)
    with (root/"progress.csv").open() as f:
        for name, _, first, second, third in csv.reader(f):
            counts[name] += 1
            recent[name].append((int(first), int(second), int(third)))
    return {name for name, samples in recent.items()
            if counts[name] >= 4 and samples[0] == samples[1] and len(set(samples[1])) == 1}


def check_round(out, expected, stable, *, require_replicas=True):
    marker = out/"complete.json"
    if not expected or not marker.is_file() or json.loads(marker.read_text()) != expected:
        raise RuntimeError(f"incomplete round or build mismatch: {out}")
    workload, clients, _ = out.name.split("-")
    if out.name not in stable or not (out/"summary.json").is_file():
        raise RuntimeError(f"incomplete round: {out}")
    config = json.loads((out/"config.json").read_text())
    if config["workload"] != workload or int(config["clients"]) != int(clients):
        raise RuntimeError(f"workload mismatch: {out}")
    # Historical steady-state archives only collected progress samples.
    if not require_replicas and workload != "fault":
        return None
    replicas = out/"replicas.txt"
    if not replicas.is_file():
        raise RuntimeError(f"incomplete round: {out}")
    values = [line.partition("applied=")[2] for line in replicas.read_text().splitlines()]
    if len(values) != 3 or len(set(values)) != 1 or not values[0].isdigit():
        raise RuntimeError(f"replica mismatch: {out}")
    return int(values[0])
