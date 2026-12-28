"""Portable three-way Put diagnostic. Run via the packaged run.sh."""
import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path

from provenance import digest, fingerprint
from report import resources
from run import Cluster, info, read_json, save, us


class Compare(Cluster):
    mode = "m4"

    def start(self, i, initialize=False):
        server = self.build / ("statekv-server-m4" if self.mode == "m4" else "statekv-server")
        args = [server, "--config", self.config, "--node", str(i)]
        if initialize:
            args.append("--init")
        if self.mode == "group":
            args.append("--group-commit")
        count = self.root / f"{self.log.stem}-{i}.count"
        count.write_bytes(bytes(8))
        env = dict(os.environ, LD_PRELOAD=str(Path("lib/count.so").resolve()),
                   SKV_SYNC_COUNT=str(count))
        with self.log.open("ab") as log:
            self.nodes[i] = subprocess.Popen(args, stdout=log, stderr=log, env=env)

    def command(self, out, workload, clients, primary, warm, duration):
        self.primary = primary
        self.samples = []
        if workload == "put":
            warm, duration = (1, 3) if self.smoke else (10, 80)
        return super().command(out, workload, clients, primary, warm, duration)

    def sample(self, writer, stamp, proc):
        super().sample(writer, stamp, proc)
        path = self.root / f"{self.log.stem}-{self.primary}.count"
        self.samples.append([us(), int.from_bytes(path.read_bytes(), "little")])

    def summarize(self, name):
        out = self.root / name
        s = read_json(out / "summary.json")
        start = s["start_us"]
        end = start + (3 if self.smoke else 80) * 1000000
        log = self.log.read_text()
        elections = sum(start <= int(t) < end for t in
                        re.findall(r"raft_role us=(\d+) node=\d+ role=leader ", log))
        points = [(t, n) for t, n in self.samples if start <= t < end]
        save(out / "sync.json", dict(initial_leader=self.primary, samples=self.samples))
        if len(points) < 2 or points[-1][1] <= points[0][1]:
            raise RuntimeError(f"{name}: missing WAL sync samples")
        rate = (points[-1][1] - points[0][1]) * 1e6 / (points[-1][0] - points[0][0])
        cpu = resources(out, s, os.sysconf("SC_CLK_TCK"))[0]
        latency = s["put_ok"]
        if latency["count"] + s["failed"] != s["started"]:
            raise RuntimeError(f"{name}: request counts disagree")
        grouped = "wal_group_commit first_batch_records=" in log
        with (self.root / "report.md").open("a") as f:
            print(f'|{name}|{s["qps"]:.1f}|{latency["p99"]/1000:.3f}|'
                  f'{latency["p999"]/1000:.3f}|{s["failed"]}/{s["started"]}|'
                  f'{s["unknown"]}|{cpu:.1f}|{rate:.1f}|{elections}|{"是" if grouped else "否"}|', file=f)


def main():
    root = Path(sys.argv[1]).resolve()
    root.mkdir(parents=True)
    smoke = sys.argv[2] == "smoke"
    build = Path("build/release").resolve()
    save(root / "environment.json", dict(sha256=fingerprint(build),
         m4=digest(build / "statekv-server-m4"), versions=Path("REVISION").read_text(),
         cpus=sorted(os.sched_getaffinity(0)), nice=os.nice(0), smoke=smoke,
         kernel=platform.release(), cpu=info(["lscpu"]), memory=Path("/proc/meminfo").read_text(),
         disk=info(["lsblk", "-do", "NAME,ROTA,MODEL"]), fs=info(["findmnt", "-T", root])))
    shutil.copy("SHA256SUMS", root)
    header = "链路检查" if smoke else "单轮快速对照"
    (root / "report.md").write_text(f"""# StateKV {header}

{Path("REVISION").read_text().strip()}

单机三进程，共盘回环。m4 为修复版，m5 为默认模式，group 开启组提交。轮次后缀是 Put 并发数。
CPU 为三节点合计，单核 100%。同步速率取采样窗内首末采样点，统计初始主节点 WAL 段成功 fdatasync。
换主列为采样期间成为主节点的日志数。发生换主时同步速率不可用于比较。组批列含预热。诊断插桩有开销。

|轮次|成功 QPS|P99 ms|P99.9 ms|失败/发起|未知|CPU %|同步/秒|换主|观察到组批|
|---|---|---|---|---|---|---|---|---|---|
""")
    cluster = Compare(build, root, smoke)
    modes = ["m4", "m5", "group"]
    try:
        cluster.prepare(None)
        for offset, clients in enumerate([3] if smoke else [1, 8, 32]):
            for mode in modes[offset:] + modes[:offset]:
                cluster.mode = mode
                name = f"{mode}-{clients}"
                cluster.run(name, "put", clients)
                cluster.summarize(name)
    finally:
        cluster.stop()
    print((root / "report.md").read_text())


if __name__ == "__main__":
    main()
