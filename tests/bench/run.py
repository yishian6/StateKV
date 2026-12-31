"""Local three-process B2 experiments. Run from the repository root."""
import argparse
import csv
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

from provenance import check_build, check_round, complete, fingerprint, round_plan, stable_rounds, write_source_diff

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'cluster'))
from cluster_test import free_ports, wait_tcp, write_config


def us():
    return time.monotonic_ns() // 1000


def info(cmd):
    return subprocess.check_output(cmd, text=True)


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2) + '\n')


def read_json(path):
    return json.loads(path.read_text())


def host_wait_counters(proc=Path("/proc")):
    # CPU ticks follow the driver's affinity. PSI covers the whole host.
    allowed = {f"cpu{i}" for i in os.sched_getaffinity(0)}
    ticks = {}
    try:
        for row in (proc/"stat").read_text().splitlines():
            name, *values = row.split()
            if name in allowed:
                ticks[name] = list(map(int, values[:8]))
    except OSError:
        pass
    pressure = {}
    for kind in ("cpu", "io", "memory"):
        try:
            lines = (proc/"pressure"/kind).read_text().splitlines()
        except OSError:
            continue  # PSI is optional on older kernels.
        for row in lines:
            match = re.search(r"^(some|full) .*total=(\d+)", row)
            if match:
                pressure[f"{kind}_{match[1]}"] = int(match[2])
    return dict(cpu_ticks=ticks, pressure_us=pressure)


class Cluster:
    def __init__(self, build, root, smoke, resume=False):
        self.build, self.root, self.smoke = build, root, smoke
        self.keys = 1500 if smoke else 100000
        self.hashes = read_json(root/"environment.json").get("sha256")
        check_build(build, self.hashes)
        self.stable = stable_rounds(root) if resume else set()
        self.live = root / "live"
        self.base = root / "baseline"
        if resume:
            self.config = self.live/"cluster.textproto"
            raw = (self.base/"cluster.textproto").read_text()
            self.ports = [int(n) for key in ("client_port","raft_port")
                          for n in re.findall(key+r": (\d+)", raw)]
            if self.live.exists() or len(self.ports) != 6:
                raise RuntimeError("archive interrupted live directory first")
        else:
            self.ports = free_ports()
            self.live.mkdir()
            self.config = write_config(self.live, self.ports)
        self.nodes = {}
        self.device = Path(info(["findmnt","-no","SOURCE","-T",root]).strip()).name
        self.log = root / "prefill.log"

    def start(self, i, initialize=False):
        with self.log.open("ab") as log:
            self.nodes[i] = subprocess.Popen([self.build / "statekv-server", "--config",
                self.config, "--node", str(i)] + (["--init"] if initialize else []),
                stdout=log, stderr=log)

    def probe(self, i):
        r = subprocess.run([self.build / "statekv-cli", "--config", self.config,
            "--node", str(i), "--direct", "--timeout-ms", "400", "get", "0000000000000000"],
            text=True, capture_output=True, timeout=5)
        return r.stdout

    def leader(self, fresh=False):
        until = us() + 30000000
        while us() < until:
            for i in self.nodes:
                reply = self.probe(i)
                if reply.startswith("KV_STATUS_OK") or (fresh and reply.startswith("KV_STATUS_NOT_FOUND")):
                    return i
            time.sleep(.1)
        raise RuntimeError("no healthy leader")

    def launch(self, fresh=False, initialize=False):
        if not fresh:
            shutil.copytree(self.base, self.live)
        for i in (2, 3, 1):
            self.start(i, initialize)
        for i in self.nodes:
            wait_tcp(self.ports[i-1], self.nodes, 40)
        primary = self.leader(fresh)
        if not fresh:
            time.sleep(1 if self.smoke else 5)
            if self.leader() != primary:
                raise RuntimeError("leader changed during startup")
            self.catch_up()
        return primary

    def catch_up(self):
        probe = self.build/"tests/bench/statekv_bench_progress"
        until = us()+300000000
        last = None
        while us() < until:
            progress = []
            for i in (1, 2, 3):
                logs = self.root/f"probe-{i}"
                logs.mkdir(exist_ok=True)
                progress.append(int(info([probe, self.live/f"n{i}", logs])))
            with (self.root/"progress.csv").open("a") as log:
                csv.writer(log).writerow([self.log.stem, us(), *progress])
            if len(set(progress)) == 1 and progress == last:
                return
            last = progress
            time.sleep(1 if len(set(progress)) == 1 else 4)
        raise RuntimeError(f"replica catch-up failed {last}")

    def stop(self):
        for p in self.nodes.values():
            if p.poll() is None:
                p.terminate()
        codes = []
        for p in self.nodes.values():
            try:
                codes.append(p.wait(timeout=30))
            except subprocess.TimeoutExpired:
                p.kill()
                codes.append(p.wait())
        self.nodes.clear()
        if any(codes):
            raise RuntimeError(f"shutdown {codes}, see {self.log}")

    def command(self, out, workload, clients, primary, warm, duration):
        addresses = ",".join(f"127.0.0.1:{port}" for port in self.ports[:3])
        return [self.build / "tests/bench/kv_bench", f"--nodes={addresses}", f"--leader={primary}",
                f"--workload={workload}", f"--clients={clients}", f"--keys={self.keys}",
                f"--warmup-sec={warm}", f"--duration-sec={duration}", f"--output={out}"]

    def prepare(self, previous):
        offsets = [0]*16
        if previous:
            # Only resume a stopped, failed prefill whose every client left a
            # known first unresolved ID. Never infer progress from WAL length.
            check_build(self.build, read_json(previous/"environment.json").get("sha256"))
            cfg = read_json(previous/"prefill/config.json")
            prior = read_json(previous/"prefill/summary.json")
            if self.smoke or int(cfg["clients"]) != 16 or int(cfg["keys"]) != self.keys:
                raise RuntimeError("incompatible prefill")
            pending = {}
            for line in (previous/"prefill/errors.jsonl").read_text().splitlines():
                e = json.loads(line)
                idx = int(re.fullmatch(r"prefill-(\d+)-0", e["client"])[1])
                if e["key"] != (e["request"]-1)*16 + idx:
                    raise RuntimeError("inconsistent request")
                pending[idx] = max(e["request"], pending.get(idx,0))
            offsets = [pending[i]-1 for i in range(16)]
            if sum(offsets) != prior["completed_ok"] or prior["failed"] != 16:
                raise RuntimeError("ambiguous prefill")
            shutil.copytree(previous/"live", self.live, dirs_exist_ok=True)
            raw = self.config.read_text()
            self.ports = [int(n) for key in ("client_port","raft_port")
                          for n in re.findall(key+r": (\d+)", raw)]
            save(self.root/"resume.json", dict(source=str(previous), confirmed=sum(offsets)))
        primary = self.launch(fresh=True, initialize=previous is None)
        if previous:
            self.catch_up()
            primary = self.leader()
        cmd = self.command(self.root/"prefill", "prefill", 16, primary, 0, 1800)
        cmd += ["--resume="+" ".join(map(str,offsets)), "--deadline-ms=15000", "--max-retries=30"]
        subprocess.run(cmd, check=True, timeout=1800)
        summary = read_json(self.root/"prefill/summary.json")
        if summary["completed_ok"] + sum(offsets) != self.keys:
            raise RuntimeError(summary)
        self.catch_up()
        self.stop()
        subprocess.run([self.build/"tests/cluster/statekv-compare-replicas",
                        *(self.live/f"n{i}" for i in (1,2,3))], check=True)
        check_build(self.build, self.hashes)
        shutil.copy(self.config, self.root/"cluster.textproto")
        self.live.rename(self.base)
        print("prefill complete", self.keys, flush=True)

    def sample(self, writer, stamp, proc):
        with (self.root / "host.jsonl").open("a") as host:
            disk = Path("/sys/class/block") / self.device / "stat"
            print(json.dumps(dict(us=stamp, run=self.log.stem, **host_wait_counters(),
                disk=disk.read_text().split() if disk.exists() else [],
                loopback=next(x.split(":")[1].split() for x in Path("/proc/net/dev").read_text().splitlines()
                              if x.strip().startswith("lo:")))), file=host)
        for i, p in [(0, proc), *self.nodes.items()]:
            try:
                path = Path(f"/proc/{p.pid}")
                stat = (path/"stat").read_text().split()
                io = dict(line.split(": ") for line in (path/"io").read_text().splitlines())
                wal = self.live / f"n{i}/raft_wal"
                size = sum(f.stat().st_size for f in wal.glob("*.seg")) if i else 0
                writer.writerow([stamp, i, p.pid, int(stat[13])+int(stat[14]),
                                 int(stat[23])*os.sysconf("SC_PAGE_SIZE"), int(io["write_bytes"]), size])
            except PermissionError:
                # Linux may revoke /proc/PID/io while the final process exits.
                # Only tolerate this for a driver that has actually terminated.
                if i != 0:
                    raise
                proc.wait(timeout=1)
            except (FileNotFoundError, ProcessLookupError):
                continue

    def kill_primary(self, primary):
        if not self.probe(primary).startswith("KV_STATUS_OK"):
            raise RuntimeError("original leader no longer confirmed, discard fault round")
        victim = self.nodes[primary]
        killed = us()
        victim.kill()
        if victim.wait(timeout=5) != -9:
            raise RuntimeError("failed to kill leader")
        del self.nodes[primary]
        return killed

    def monitor(self, proc, out, primary, fault):
        until = us() + 10000000
        while not (out/"clock").exists() or not (out/"clock").stat().st_size:
            if proc.poll() is not None or us() >= until:
                raise RuntimeError("benchmark did not start")
            time.sleep(.01)
        start = int((out/"clock").read_text())
        next_sample = us()
        killed = elected = None
        with (out/"resources.csv").open("w") as f:
            writer = csv.writer(f)
            writer.writerow(["us","node","pid","cpu_ticks","rss","write_bytes","wal_bytes"])
            while proc.poll() is None:
                stamp = us()
                if stamp >= next_sample:
                    self.sample(writer, stamp, proc)
                    next_sample += 1000000
                if fault and not killed and stamp >= start + (2 if self.smoke else 60)*1000000:
                    killed = self.kill_primary(primary)
                    elected = self.leader()
                    observed = us()
                if stamp > start + 300000000:
                    raise RuntimeError("benchmark did not drain")
                time.sleep(.01)
        if proc.wait() != 0:
            raise RuntimeError(f"benchmark failed: {out}")
        if fault:
            if not elected:
                raise RuntimeError("missing election")
            self.start(primary)
            wait_tcp(self.ports[primary-1], self.nodes, 40)
            subprocess.run(self.command(out/"verification", "verify", 8, elected, 0, 600)
                           + [f"--verify={out/'confirmed.csv'}"], check=True, timeout=600)
            with (out/"confirmed.csv").open() as f:
                acks = [list(map(int, row.split())) for row in f]
            first = min(row[2] for row in acks if row[2] >= killed and row[3] != primary)
            with (out/"timeline.csv").open() as f:
                rows = list(csv.DictReader(f))
            k = (killed-start)//1000000
            baseline = statistics.median(int(r["completed_ok"]) for r in rows[max(0,k-30):k])
            if baseline <= 0:
                raise RuntimeError("empty fault baseline")
            good = 0
            stable = None
            for j in range(k+1,len(rows)):
                r = rows[j]
                good = good+1 if (int(r["completed_ok"]) >= baseline*.9 and
                                 int(r["timeout"])*100 < int(r["started"])) else 0
                if good == 5:
                    stable = start + (j-4)*1000000
                    break
            with (out/"events.csv").open("w") as f:
                w = csv.writer(f)
                w.writerow(["kill_us","observed_us","write_us","stable_us","baseline","confirmed","lost","victim"])
                w.writerow([killed,observed,first,stable,baseline,len(acks),0,primary])

    def run(self, name, workload, clients):
        out = self.root/name
        if out.exists():
            check_round(out, self.hashes, self.stable)
            return
        print(time.strftime("%T"), name, flush=True)
        check_build(self.build, self.hashes)
        self.log = self.root/(name+".log")
        primary = self.launch()
        fault = workload == "fault"
        warm, duration = (0, 8 if self.smoke else 181) if fault else ((1,2) if self.smoke else (30,120))
        cmd = self.command(out, workload, clients, primary, warm, duration)
        if fault:
            cmd += ["--pause-us=20000"]
        with subprocess.Popen(cmd) as proc:
            try:
                self.monitor(proc, out, primary, fault)
            finally:
                if proc.poll() is None:
                    proc.kill()
        self.catch_up()
        self.stop()
        with (out/"replicas.txt").open("w") as log:
            subprocess.run([self.build/"tests/cluster/statekv-compare-replicas",
                *(self.live/f"n{i}" for i in (1,2,3))], check=True, stdout=log)
        summary = read_json(out/"summary.json")
        if not summary["completed_ok"]:
            raise RuntimeError("empty run")
        check_build(self.build, self.hashes)
        complete(out, self.hashes)
        print("QPS", summary["qps"], "failed", summary["failed"], flush=True)
        shutil.rmtree(self.live)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--build", type=Path, default=Path("build/release"))
    p.add_argument("--resume-prefill", type=Path)
    p.add_argument("--continue-matrix", action="store_true")
    modes = p.add_mutually_exclusive_group()
    modes.add_argument("--smoke", action="store_true")
    modes.add_argument("--put-32", action="store_true", help="two steady Put-32 rounds only")
    opts = p.parse_args()
    root = opts.output.resolve()
    if not opts.continue_matrix:
        root.mkdir(parents=True)
    else:
        previous = read_json(root/"environment.json")
        if opts.resume_prefill or opts.smoke or previous["smoke"]:
            raise RuntimeError("requires existing formal baseline")
        if previous.get("put32", False) != opts.put_32:
            p.error("resume with the original benchmark mode")
    build = opts.build.resolve()
    if not opts.continue_matrix:
        packaged = Path("REVISION").is_file() and Path("SHA256SUMS").is_file()
        commit = Path("REVISION").read_text().splitlines()[0] if packaged else info(["git","rev-parse","HEAD"]).strip()
        save(root/"environment.json", dict(sha256=fingerprint(build), commit=commit, put32=opts.put_32, verify_replicas=True,
            affinity=sorted(os.sched_getaffinity(0)), nice=os.nice(0),
            kernel=platform.release(), cpu=info(["lscpu"]), memory=Path("/proc/meminfo").read_text(),
            device=info(["lsblk","-do","NAME,ROTA,MODEL"]), fs=info(["findmnt","-no","SOURCE,FSTYPE","-T",root]),
            ticks=os.sysconf("SC_CLK_TCK"), topology="loopback shared disk", smoke=opts.smoke))
        shutil.copy(build/"CMakeCache.txt",root)
        if packaged:
            shutil.copy("SHA256SUMS", root)
            if Path("working-tree.patch").exists():
                shutil.copy("working-tree.patch", root/"working.diff")
        else:
            write_source_diff(root/"working.diff")
    cluster = Cluster(build, root, opts.smoke, opts.continue_matrix)
    try:
        if not opts.continue_matrix:
            cluster.prepare(opts.resume_prefill)
        else:
            shutil.copy(__file__, root/"resumed-run.py")
            subprocess.run([build/"tests/cluster/statekv-compare-replicas",
                            *(cluster.base/f"n{i}" for i in (1,2,3))], check=True)
        for name, workload, clients in round_plan(opts.smoke, opts.put_32):
            cluster.run(name, workload, clients)
    finally:
        cluster.stop()


if __name__ == "__main__":
    main()
