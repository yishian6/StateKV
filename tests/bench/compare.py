"""Portable four-way Put diagnostic. Run via the packaged run.sh."""
import mmap
import os
import struct
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path

from provenance import digest, fingerprint
from report import resources
from run import Cluster, info, read_json, save, us


COUNTERS = struct.Struct("=36Q")


class Compare(Cluster):
    mode = "m4"

    def start(self, i, initialize=False):
        server = self.build / ("statekv-server-m4" if self.mode == "m4" else "statekv-server")
        args = [server, "--config", self.config, "--node", str(i)]
        if initialize:
            args.append("--init")
        if self.mode == "group":
            args.append("--group-commit")
        if self.mode == "single":
            args.append("--single-mutex")
        count = self.root / f"{self.log.stem}-{i}.count"
        count.write_bytes(bytes(COUNTERS.size))
        env = dict(os.environ, LD_PRELOAD=str(Path("lib/count.so").resolve()),
                   SKV_SYNC_COUNT=str(count))
        with self.log.open("ab") as log:
            self.nodes[i] = subprocess.Popen(args, stdout=log, stderr=log, env=env)

    def command(self, out, workload, clients, primary, warm, duration):
        self.primary = primary
        self.samples = []
        if workload == "put":
            warm, duration = (1, 3) if self.smoke else (10, 80)
        self.duration = duration
        self.clock = out / "clock"
        return super().command(out, workload, clients, primary, warm, duration)

    def sample(self, writer, stamp, proc):
        path = self.root / f"{self.log.stem}-{self.primary}.count"
        if not self.samples:
            start = int(self.clock.read_text())
            with path.open("r+b") as f, mmap.mmap(f.fileno(), COUNTERS.size) as data:
                # 预热期间先写结束时间，再发布起点。服务端按单调时钟过滤每个事件。
                struct.pack_into("=Q", data, 16, start + self.duration * 1000000)
                struct.pack_into("=Q", data, 8, start)
            if us() >= start:
                raise RuntimeError("missed measurement start")
        self.samples.append([us(), COUNTERS.unpack(path.read_bytes())[0]])
        super().sample(writer, stamp, proc)

    def summarize(self, name):
        out = self.root / name
        s = read_json(out / "summary.json")
        start = s["start_us"]
        end = start + (3 if self.smoke else 80) * 1000000
        log = self.log.read_text()
        elections = sum(start <= int(t) < end for t in
                        re.findall(r"raft_role us=(\d+) node=\d+ role=leader ", log))
        path = self.root / f"{name}-{self.primary}.count"
        _, begin, stop, syncs, *batches = COUNTERS.unpack(path.read_bytes())
        if (begin, stop) != (start, end) or not syncs:
            raise RuntimeError(f"{name}: invalid WAL sync window")
        rate = syncs / self.duration
        requests = sum(size * count for size, count in enumerate(batches, 1))
        if self.mode != "m4" and not requests and not elections:
            raise RuntimeError(f"{name}: missing proposal instrumentation")
        histogram = {size: count for size, count in enumerate(batches, 1) if count}
        save(out / "sync.json", dict(initial_leader=self.primary, samples=self.samples,
             start_us=start, end_us=end, syncs=syncs, batches=histogram, accepted=requests))
        grouped = mean = "—"
        if requests and not elections:
            grouped = f"{1 - batches[0] / requests:.2%}"
            mean = f"{requests / sum(batches):.3f}"
        cpu = resources(out, s, os.sysconf("SC_CLK_TCK"))[0]
        latency = s["put_ok"]
        if latency["count"] + s["failed"] != s["started"]:
            raise RuntimeError(f"{name}: request counts disagree")
        with (self.root / "report.md").open("a") as f:
            print(f'|{name}|{s["qps"]:.1f}|{latency["p99"]/1000:.3f}|'
                  f'{latency["p999"]/1000:.3f}|{s["failed"]}/{s["started"]}|'
                  f'{s["unknown"]}|{cpu:.1f}|{rate:.1f}|{elections}|{grouped}|{mean}|', file=f)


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

单机三进程，共盘回环。m4 为修复版，m5 为默认模式，single 为单锁逐条追加，group 开启组提交。轮次后缀是 Put 并发数。
CPU 为三节点合计，单核 100%。同步速率按完整采样窗计算，统计初始主节点 WAL 段成功 fdatasync。
换主列为采样期间成为主节点的日志数。发生换主时同步速率不可用于比较。合批占比按采样窗内初始主节点受理的请求数计算，均批大小含单条。M4 无批次插桩。诊断插桩有开销。

|轮次|成功 QPS|P99 ms|P99.9 ms|失败/发起|未知|CPU %|同步/秒|换主|合批占比|均批大小|
|---|---|---|---|---|---|---|---|---|---|---|
""")
    cluster = Compare(build, root, smoke)
    modes = ["m4", "m5", "single", "group"]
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
