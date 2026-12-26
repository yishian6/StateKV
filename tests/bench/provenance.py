"""Bind completed rounds to the executable set and experiment settings."""
import csv
import hashlib
import json
from collections import defaultdict, deque
from pathlib import Path


BUILD_FILES = ("statekv-server", "statekv-cli", "tests/bench/kv_bench",
               "tests/bench/statekv_bench_progress", "tests/cluster/statekv-compare-replicas",
               "CMakeCache.txt")


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def fingerprint(build):
    hashes = {name: digest(build/name) for name in BUILD_FILES}
    hashes["run.py"] = digest(Path(__file__).with_name("run.py"))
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


def check_round(out, expected, stable):
    marker = out/"complete.json"
    if not expected or not marker.is_file() or json.loads(marker.read_text()) != expected:
        raise RuntimeError(f"incomplete round or build mismatch: {out}")
    workload, clients, _ = out.name.split("-")
    if (out.name not in stable or not (out/"summary.json").is_file() or
            (workload == "fault" and not (out/"replicas.txt").is_file())):
        raise RuntimeError(f"incomplete round: {out}")
    config = json.loads((out/"config.json").read_text())
    if config["workload"] != workload or int(config["clients"]) != int(clients):
        raise RuntimeError(f"workload mismatch: {out}")
