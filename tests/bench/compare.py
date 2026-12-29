"""Portable three-node diagnostics. Run via the packaged run.sh."""
import csv
import mmap
import os
import platform
import re
import shutil
import statistics
import struct
import subprocess
import sys
from pathlib import Path

from provenance import digest, fingerprint
from report import resources
from run import Cluster, info, read_json, save, us


COUNTERS = struct.Struct("=52Q")


class Compare(Cluster):
    mode = "m4"

    def start(self, i, initialize=False):
        server = self.build / {"m4": "statekv-server-m4", "m5c": "statekv-server-m5c"}.get(
            self.mode, "statekv-server")
        args = [server, "--config", self.config, "--node", str(i)]
        if initialize:
            args.append("--init")
        if self.mode == "group":
            args.append("--group-commit")
        if self.mode.startswith("apply"):
            args.extend(["--apply-batch", self.mode[5:]])
        if self.mode == "single":
            args.append("--single-mutex")
        count = self.root / f"{self.log.stem}-{i}.count"
        count.write_bytes(bytes(COUNTERS.size))
        env = dict(os.environ, LD_PRELOAD=str(Path("lib/count.so").resolve()),
                   SKV_SYNC_COUNT=str(count))
        if self.mode == "trace":
            env["SKV_WRITE_TRACE"] = str(count.with_suffix(".events"))
        with self.log.open("ab") as log:
            self.nodes[i] = subprocess.Popen(args, stdout=log, stderr=log, env=env)

    def command(self, out, workload, clients, primary, warm, duration):
        self.primary = primary
        self.samples = []
        if workload in ("put", "mixed"):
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
        _, begin, stop, syncs, *counts = COUNTERS.unpack(path.read_bytes())
        batches, applied = counts[:32], counts[32:]
        apply_hist = {size: n for size, n in enumerate(applied, 1) if n}
        if self.mode.startswith("apply"):
            if not apply_hist or max(apply_hist) > int(self.mode[5:]):
                raise RuntimeError(f"{name}: invalid application batch histogram")
            print(name, "application batches", apply_hist, flush=True)
        if (begin, stop) != (start, end) or not syncs:
            raise RuntimeError(f"{name}: invalid WAL sync window")
        rate = syncs / self.duration
        requests = sum(size * count for size, count in enumerate(batches, 1))
        if self.mode != "m4" and not requests and not elections:
            raise RuntimeError(f"{name}: missing proposal instrumentation")
        histogram = {size: count for size, count in enumerate(batches, 1) if count}
        save(out / "sync.json", dict(initial_leader=self.primary, samples=self.samples,
             start_us=start, end_us=end, syncs=syncs, applied=apply_hist, batches=histogram, accepted=requests))
        grouped = mean = "—"
        display = apply_hist if self.mode.startswith("apply") else histogram
        if display and not elections:
            entries = sum(size * count for size, count in display.items())
            grouped = f"{1 - display.get(1, 0) / entries:.2%}"
            mean = f"{entries / sum(display.values()):.3f}"
        if self.mode.startswith("apply") or self.mode in ("m5c", "m5d", "trace", "control"):
            snapshot_report(out, log, self.primary, start, end, elections)
        cpu = resources(out, s, os.sysconf("SC_CLK_TCK"))[0]
        latency = s["put_ok"]
        if latency["count"] + s["get_ok"]["count"] + s["failed"] != s["started"]:
            raise RuntimeError(f"{name}: request counts disagree")
        with (self.root / "report.md").open("a") as f:
            print(f'|{name}|{s["qps"]:.1f}|{latency["p99"]/1000:.3f}|'
                  f'{latency["p999"]/1000:.3f}|{s["failed"]}/{s["started"]}|'
                  f'{s["unknown"]}|{cpu:.1f}|{rate:.1f}|{elections}|{grouped}|{mean}|', file=f)


def snapshot_report(out, log, leader, start, end, elections):
    rows = []
    windows = []
    for line in log.splitlines():
        if "raft_snapshot us=" not in line:
            continue
        fields = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
        if fields.get("node") != leader or fields.get("ok") != 1:
            continue
        finish = fields["us"] + fields["publish_us"] + fields["callback_us"]
        if fields["us"] < end and finish > start:
            windows.append((fields["us"], finish))
        if start <= fields["us"] < end:
            rows.append(fields)
    with (out / "timeline.csv").open() as f:
        seconds = {int(row["second"]): int(row["completed_ok"]) for row in csv.DictReader(f)
                   if int(row["second"]) < (end - start) // 1000000}
    threshold = statistics.median(seconds.values()) * 0.7
    low = [sec for sec, count in seconds.items() if count < threshold]
    overlap = []
    for sec in low:
        begin = start + sec * 1000000
        if any(left < begin + 1000000 and right > begin for left, right in windows):
            overlap.append(sec)
    phases = {}
    if rows:
        for key in rows[0]:
            if key.endswith("_us") and all(key in row for row in rows):
                phases[key] = statistics.median(row[key] for row in rows)
    save(out / "snapshot.json", dict(initial_leader=leader, elections=elections,
         low_seconds=low, low_during_snapshot=overlap, median_us=phases, snapshots=rows))
    print(out.name, "snapshots", len(rows), "low seconds", len(low), phases, flush=True)


def main():
    root = Path(sys.argv[1]).resolve()
    root.mkdir(parents=True)
    smoke = sys.argv[2] == "smoke"
    snapshot = sys.argv[2] == "snapshot"
    profile = sys.argv[2] in ("profile", "profile-smoke")
    apply = sys.argv[2] in ("apply", "apply-smoke")
    smoke = smoke or sys.argv[2] in ("profile-smoke", "apply-smoke")
    build = Path("build/release").resolve()
    if snapshot and not (build / "statekv-server-m5c").is_file():
        raise RuntimeError("snapshot comparison requires the M5-C baseline binary")
    save(root / "environment.json", dict(sha256=fingerprint(build),
         m4=digest(build / "statekv-server-m4"), versions=Path("REVISION").read_text(),
         cpus=sorted(os.sched_getaffinity(0)), nice=os.nice(0), smoke=smoke,
         kernel=platform.release(), cpu=info(["lscpu"]), memory=Path("/proc/meminfo").read_text(),
         disk=info(["lsblk", "-do", "NAME,ROTA,MODEL"]), fs=info(["findmnt", "-T", root])))
    shutil.copy("SHA256SUMS", root)
    header = "链路检查" if smoke else "单轮快速对照"
    modes = ["m4", "m5", "single", "group"]
    clients_list = [3] if smoke else [1, 8, 32]
    description = "m4 为修复版，m5 为默认模式，single 为单锁逐条追加，group 开启组提交。"
    if snapshot:
        modes = ["m5c", "m5d"]
        clients_list = [32] * 3
        header = "快照 Put-32 对照"
        description = "m5c 和 m5d 均使用默认逐条同步。每轮 snapshot.json 含快照阶段中位数和低吞吐秒。"
    if profile or apply:
        modes = ["control", "trace"]
        clients_list = [8, 32, 32]
        header = "单条提案分段计时"
        description = "control 关闭采集，trace 开启采集。混合流量约 80% Get，表中延迟仅统计 Put。"
    if apply:
        modes = ["apply1", "apply4", "apply8"]
        header = "状态机批量应用对照"
        description = "仅改变应用批上限。应用批次分布见 sync.json 的 applied。混合负载延迟仅统计 Put。"
    (root / "report.md").write_text(f"""# StateKV {header}

{Path("REVISION").read_text().strip()}

单机三进程，共盘回环。{description}
CPU 为三节点合计，单核 100%。同步速率按完整采样窗计算，统计初始主节点 WAL 段成功 fdatasync。
换主列为采样期间成为主节点的日志数。发生换主时同步速率不可用于比较。合批占比按采样窗内初始主节点{"应用的业务日志数" if apply else "受理的请求数"}计算，均批大小含单条。M4 无批次插桩。诊断插桩有开销。

|轮次|成功 QPS|P99 ms|P99.9 ms|失败/发起|未知|CPU %|同步/秒|换主|{"应用" if apply else "提案"}合批占比|均批大小|
|---|---|---|---|---|---|---|---|---|---|---|
""")
    cluster = Compare(build, root, smoke)
    try:
        if snapshot:
            cluster.mode = "m5c"
        if profile or apply:
            cluster.mode = "apply1" if apply else "control"
        cluster.prepare(None)
        for index, clients in enumerate(clients_list):
            offset = index % len(modes)
            for mode in modes[offset:] + modes[:offset]:
                cluster.mode = mode
                name = f"{mode}-{clients}"
                if snapshot:
                    name += f"-{index + 1}"
                workload = "mixed" if (profile or apply) and index == 2 else "put"
                if profile or apply:
                    name = f"{mode}-{workload}-{clients}"
                cluster.run(name, workload, clients)
                cluster.summarize(name)
    finally:
        cluster.stop()
    if snapshot:
        with (root / "report.md").open("a") as report:
            print("\n按各轮每秒成功数中位数的 70% 筛选低吞吐秒。耗时为主节点中位数。", file=report)
            print("\n|轮次|快照数|低吞吐秒|与快照重叠秒|发布 ms|回调 ms|", file=report)
            print("|---|---|---|---|---|---|", file=report)
            for path in sorted(root.glob("m5*-32-*/snapshot.json")):
                data = read_json(path)
                phases = data["median_us"]
                values = [f"{phases[key] / 1000:.2f}" if key in phases else "—"
                          for key in ("publish_us", "callback_us")]
                print(f'|{path.parent.name}|{len(data["snapshots"])}|{len(data["low_seconds"])}|'
                      f'{len(data["low_during_snapshot"])}|{values[0]}|{values[1]}|', file=report)
    print((root / "report.md").read_text())


if __name__ == "__main__":
    main()
