"""Validate independent counters and build a Markdown report from B2 output."""
import argparse
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

from provenance import check_round, stable_rounds


def load(path):
    return json.loads(path.read_text())


def rows(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def resources(run, summary, hz):
    # CPU is the sum over the three server processes, 100% per logical core.
    samples = defaultdict(list)
    for r in rows(run/"resources.csv"):
        if int(r["us"]) >= summary["start_us"]:
            samples[int(r["node"])].append({k:int(v) for k,v in r.items()})
    cpu = rss = written = 0
    for node in (1,2,3):
        seq = samples[node]
        if len(seq) < 2:
            return ("—",)*3
        elapsed = (seq[-1]["us"]-seq[0]["us"])/1000000
        cpu += (seq[-1]["cpu_ticks"]-seq[0]["cpu_ticks"])/hz/elapsed*100
        rss += statistics.mean(s["rss"] for s in seq)/2**20
        written += (seq[-1]["write_bytes"]-seq[0]["write_bytes"])/elapsed/2**20
    return cpu, rss, written


def audit(run):
    s, cfg = load(run/"summary.json"), load(run/"config.json")
    timeline = rows(run/"timeline.csv")
    require(len(timeline) == int(cfg["duration-sec"]), run)
    for column, field in (("started","started"),("failed","failed"),("timeout","timeouts"),
                          ("completed_ok","completed_ok"),("unknown","unknown")):
        require(sum(int(r[column]) for r in timeline) == s[field], (run,field))
    require(s["get_all"]["count"]+s["put_all"]["count"] == s["started"], run)
    require(s["get_ok"]["count"]+s["put_ok"]["count"]+s["failed"] == s["started"], run)
    require(len((run/"latency.hdr").read_text().splitlines()) == 4, run)
    for column in ("retries","busy","redirects","rpc_timeouts"):
        s[column] = sum(int(r[column]) for r in timeline)
    return s


def span(values):
    return f"{statistics.median(values):.2f} [{min(values):.2f}, {max(values):.2f}]"


def report(root):
    env = load(root/"environment.json")
    smoke = env["smoke"]
    groups = defaultdict(list)
    faults = []
    table = []
    details = []
    prior = load(root/"resume.json")["confirmed"] if (root/"resume.json").exists() else 0
    require(prior + load(root/"prefill/summary.json")["completed_ok"] == (1500 if smoke else 100000), "prefill")
    stable = stable_rounds(root)
    for run in sorted(root.iterdir()):
        if not run.is_dir() or run.name.count("-") != 2:
            continue
        check_round(run, env.get("sha256"), stable)
        s = audit(run)
        key, _ = run.name.rsplit("-",1)
        if key == "fault-1":
            ev, = rows(run/"events.csv")
            def delta(name):
                return f'{(int(ev[name])-int(ev["kill_us"]))/1000:.1f}' if ev[name] else '超出观测期'
            verified = load(run/"verification/summary.json")
            require(verified["completed_ok"] == int(ev["confirmed"]) == s["put_ok"]["count"], run)
            applied = [r.split("applied=")[1] for r in (run/"replicas.txt").read_text().splitlines()]
            require(len(applied)==3 and len(set(applied))==1, run)
            faults.append(f'|{run.name}|{ev["victim"]}|{ev["baseline"]}|{delta("observed_us")}|{delta("write_us")}|'
                          f'{delta("stable_us")}|{s["failed"]}|{s["unknown"]}|{ev["confirmed"]}|{ev["lost"]}|{applied[0]}|')
        else:
            s["cpu"],s["rss"],s["written"] = resources(run,s,env["ticks"])
            groups[key].append(s)
        details.append(f'|{run.name}|{s["started"]}|{s["completed_ok"]}|{s["qps"]:.2f}|{s["failed"]}|'
                       f'{s["timeouts"]}|{s["unknown"]}|{s["retries"]}|{s["redirects"]}|{s["busy"]}|{s["rpc_timeouts"]}|')
        for tag in ("get_ok","get_all","put_ok","put_all"):
            z = s[tag]
            if z["count"]:
                table.append(f'|{run.name}|{tag}|{z["count"]}|' +
                             '|'.join(f'{z[k]/1000:.3f}' for k in ("p50","p95","p99","p999"))+'|')
    expected = {"mixed-8"} if smoke else {f"{op}-{n}" for op in ("get","put") for n in (1,8,32)} | {"mixed-32"}
    require(set(groups) == expected and all(len(g) == (1 if smoke else 3) for g in groups.values()),
            "missing throughput rounds")
    require(len(faults) == (1 if smoke else 5), "missing fault rounds")
    lines = ["# StateKV 三节点短跑检查" if smoke else "# StateKV M4.6 同步三节点基线", "",
             f'基于 `{env["commit"][:10]}` 和随附工作区差异。Linux {env["kernel"]}，'
             f'{env["fs"].strip()}，三进程共用设备，回环网络。仅代表本机环境。', "",
             "短跑只检查链路，不用于容量结论。" if smoke else
             "Release -O2。每轮从同一份 10 万键停机副本启动。键 16 B，值 256 B，种子 42。预热 30 秒，采样 120 秒。"
             "混合负载约 80% 日志读。闭环发压，单次逻辑请求预算 2 秒，最多重试两次。", "",
             "## 稳态吞吐与尾延迟", "",
             "各项为轮次中位数及范围。P99 单位为毫秒，按成功操作计算。CPU 为三台服务进程合计，单核为 100%。"
             "RSS 为三进程均值之和。写出量来自进程 IO 计数。", "",
             "|负载与并发|成功 QPS|Get P99|Put P99|失败率 %|CPU %|RSS MiB|写出 MiB/s|",
             "|---|---|---|---|---|---|---|---|"]
    for key, group in sorted(groups.items(),key=lambda item:(item[0].split('-')[0], int(item[0].split('-')[1]))):
        cells = [span([s["qps"] for s in group])]
        for op in ("get_ok","put_ok"):
            cells.append(span([s[op]["p99"]/1000 for s in group]) if all(s[op]["count"] for s in group) else "—")
        cells.append(span([100*s["failed"]/s["started"] for s in group]))
        for k in ("cpu","rss","written"):
            cells.append(span([s[k] for s in group]) if all(s[k] != "—" for s in group) else "—")
        lines.append("|"+key+"|"+"|".join(cells)+"|")
    lines += ["", "## 杀主恢复", "",
              "时间单位为毫秒，起点为控制进程发出 SIGKILL。观察到新主包含探测间隔，可能晚于首次写成功。"
              "稳定恢复取连续 5 秒每秒成功数达到故障前基准的 90% 且超时率低于 1% 的首个完整窗口起点。"
              "结果未知的写不计作已确认丢失。重启后对已确认写逐键读回值及版本，并离线比对三副本。", "",
              "|轮次|被杀节点|故障前 QPS|观察新主|首次写成功|稳定恢复|失败|未知|核对数|丢失|最终索引|",
              "|---|---|---|---|---|---|---|---|---|---|---|", *faults,
              "", "## 每轮计数", "",
              "成功 QPS 按窗口内完成计。终态按窗口内发起计，含排空。因此两种口径的成功数可能不同。", "",
              "|轮次|发起|窗口成功|QPS|失败|终态超时|未知|重试|重定向|BUSY|RPC 超时|",
              "|---|---|---|---|---|---|---|---|---|---|---|", *details,
              "", "## 每轮逻辑耗时（毫秒）", "",
              "每客户端记录微秒级 HDR 直方图，三位有效数字。合并后求分位数。ok 仅统计成功，all 含失败。"
              "样本少时 P99.9 仅供参考。", "",
              "|轮次|类别|样本|P50|P95|P99|P99.9|","|---|---|---|---|---|---|---|", *table]
    return "\n".join(lines)+"\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    root = parser.parse_args().root
    (root/"report.md").write_text(report(root))
