"""Short local regression from the repository root. Keep raw data for every run."""
import argparse
import os
import platform
import statistics
import subprocess
import tempfile
from pathlib import Path

from provenance import check_round, digest, fingerprint, stable_rounds, write_source_diff
from report import audit, rows
from run import Cluster, info, read_json, save

BUILD = Path("build/release").resolve()
BENCH = BUILD / "tests/bench"


class LocalCluster(Cluster):
    def command(self, out, workload, clients, primary, warm, duration):
        if workload != "prefill":
            warm, duration = 2, 6
        return super().command(out, workload, clients, primary, warm, duration)


def measure(root, hashes):
    metrics = {}
    with tempfile.TemporaryDirectory(dir=root) as temp:
        for name, arg in (("apply", "--quick"), ("wal", "1024")):
            with (root/f"{name}.csv").open("w") as output:
                subprocess.run([BENCH/f"{name}_bench", Path(temp)/name, arg],
                               stdout=output, check=True)
    samples = rows(root/"apply.csv")
    for width in ("1", "4", "8", "16"):
        group = [r for r in samples if r["width"] == width]
        if len(group) != 3:
            raise ValueError("incomplete apply samples")
        metrics[f"apply-{width}"] = {
            k: statistics.median(float(r[k]) for r in group)
            for k in ("qps", "batch_p99_us", "sync_us_per_op", "fdatasync_count")}
    wal = rows(root/"wal.csv")
    if [r["limit"] for r in wal] != ["1", "8", "32"]:
        raise ValueError("incomplete WAL samples")
    for r in wal:
        metrics["wal-"+r["limit"]] = {k: float(r[k]) for k in
            ("entries_sec", "observed_p99_us", "sync_p99_us", "entries_sync")}

    cluster = LocalCluster(BUILD, root, smoke=True)
    try:
        cluster.prepare(None)
        for op in ("put", "get", "mixed"):
            name = f"{op}-8-1"
            cluster.run(name, op, 8)
            check_round(root/name, hashes, stable_rounds(root))
            s = audit(root/name)
            if s["failed"] or s["unknown"] or s["timeouts"]:
                raise ValueError(f"failed requests in {name}")
            metrics[name] = {"qps": s["qps"], **{
                f"{kind}_p99_us": s[kind+"_ok"]["p99"]
                for kind in ("put", "get") if s[kind+"_ok"]["count"]}}
    finally:
        cluster.stop()
    return metrics


def compare(current, previous):
    if previous is not None and current.keys() != previous.keys():
        raise ValueError("different workload sets")
    lines = ["|负载|指标|基线|本轮|变化|", "|---|---|---:|---:|---:|"]
    for name, values in current.items():
        for key, value in values.items():
            old = previous[name][key] if previous is not None else None
            delta = f"{value / old - 1:+.2%}" if old else "—"
            lines.append(f"|{name}|{key}|{old if old is not None else '—'}|{value:.2f}|{delta}|")
    return "\n".join(lines) + "\n"


def profile(root):
    # Sampling includes setup and recovery. Never mix these timings with Release.
    build = Path("build/local-gprof").resolve()
    subprocess.run(["cmake", "--preset", "release", "-B", build,
                    "-DSTATEKV_BUILD_BENCH=ON", "-DCMAKE_CXX_FLAGS=-O2 -g -pg -fno-omit-frame-pointer",
                    "-DCMAKE_EXE_LINKER_FLAGS=-pg"], check=True)
    subprocess.run(["cmake", "--build", build, "-j2", "--target", "apply_bench"], check=True)
    exe = build/"tests/bench/apply_bench"
    with tempfile.TemporaryDirectory(dir=root) as temp:
        with (root/"apply.csv").open("w") as out:
            subprocess.run([exe, "db"], cwd=temp, stdout=out, check=True)
        with (root/"hotspots.txt").open("w") as out:
            subprocess.run(["gprof", "-p", exe, "gmon.out"], cwd=temp, stdout=out, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--profile", action="store_true", help="sample Apply with gprof")
    mode.add_argument("--against", type=Path, help="completed local run")
    args = parser.parse_args()
    cpus = sorted(os.sched_getaffinity(0))[:2]
    os.sched_setaffinity(0, cpus)
    root = args.output.resolve()
    if args.profile:
        root.mkdir(parents=True)
        return profile(root)
    subprocess.run(["cmake", "--build", BUILD, "-j2"], check=True)
    cache = (BUILD/"CMakeCache.txt").read_text()
    release = any(f"CMAKE_BUILD_TYPE:STRING={kind}\n" in cache for kind in ("Release", "RelWithDebInfo"))
    if not release or "STATEKV_WRITE_TRACE:BOOL=OFF" not in cache or "-pg" in cache:
        raise ValueError("use a non-instrumented release build")
    hashes = fingerprint(BUILD)
    micro = {name: digest(BENCH/name) for name in ("apply_bench", "wal_bench")}
    root.parent.mkdir(parents=True, exist_ok=True)
    settings = dict(host=platform.node(), cpus=cpus, nice=os.nice(0),
                    device=root.parent.stat().st_dev, runner=digest(Path(__file__)),
                    client=hashes["tests/bench/kv_bench"], cache=hashes["CMakeCache.txt"],
                    scripts=[hashes["run.py"], hashes["provenance.py"]])
    previous = None
    if args.against:
        if read_json(args.against/"environment.json")["settings"] != settings:
            raise ValueError("baseline environment or runner changed")
        previous = read_json(args.against/"metrics.json")
    root.mkdir()
    save(root/"environment.json", dict(settings=settings, sha256=hashes,
         binaries=micro, against=str(args.against.resolve()) if args.against else None,
         commit=info(["git", "rev-parse", "HEAD"]).strip()))
    write_source_diff(root/"working.diff")
    subprocess.run(["ctest", "--test-dir", BUILD, "-j2", "--no-tests=error",
                    "--output-on-failure", "-R", "^statekv_(unit_tests|wal_tests|raft_tests|bench_metrics)$"],
                   check=True)
    current = measure(root, hashes)
    if any(digest(BENCH/name) != expected for name, expected in micro.items()):
        raise ValueError("microbenchmark changed during run")
    report = compare(current, previous)
    (root/"report.md").write_text(report)
    save(root/"metrics.json", current)
    print(report)


if __name__ == "__main__":
    main()
