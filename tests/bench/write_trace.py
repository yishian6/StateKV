"""Join default-path Leader events offline, after all three nodes have stopped."""
import bisect
import collections
import json
import math
import mmap
import statistics
import struct
import sys
from pathlib import Path

EVENT = struct.Struct("=QQQcB6x")
# After W: durable append, batch flush begin/end, apply begin, DB begin/end, apply end.
LOG_ORDER = (b"D", b"B", b"L", b"I", b"K", b"V", b"E")
STAGES = ("queue", "dispatch", "append", "precommit", "flush", "first_ack",
          "ack_to_apply", "prepare", "db_write", "apply_tail", "finish")


def distribution(samples):
    if not samples:
        return {}
    samples.sort()
    result = {"count": len(samples), "mean": round(statistics.mean(samples), 3)}
    for q in (50, 95, 99, 99.9):
        result[f"p{q}"] = samples[math.ceil(len(samples) * q / 100) - 1]
    return result


def analyze(out):
    sync = json.loads((out / "sync.json").read_text())
    snap = json.loads((out / "snapshot.json").read_text())
    summary = json.loads((out / "summary.json").read_text())
    if snap["elections"] or summary["failed"] or summary["unknown"]:
        raise ValueError(f"{out}: failed requests or election invalidate index correlation")
    start, end = sync["start_us"] * 1000, sync["end_us"] * 1000
    windows = [(s["us"] * 1000, (s["us"] + s["publish_us"] + s["callback_us"]) * 1000)
               for s in snap["snapshots"]]
    path = out.parent / f'{out.name}-{sync["initial_leader"]}.events'
    attempts = {}
    logs = {}
    acks = []
    completed = {}
    callbacks = {}
    reads = {}
    read_lengths = collections.Counter()
    read_times = []
    read_start = None
    with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
        for ns, key, value, kind, ready in EVENT.iter_unpack(data):
            if not ready:
                raise ValueError("partial event")
            if kind == b"C":
                callbacks[key] = ns
                continue
            if kind in (b"X", b"Y", b"Z"):
                if key in logs:
                    fields = reads.setdefault(key, [])
                    if len(fields) >= 3 or kind != (b"X", b"Y", b"Z")[len(fields)]:
                        raise ValueError(f"unexpected read event at {key}")
                    fields.append(value)
                continue
            if kind == b"E":
                if key in completed:
                    raise ValueError(f"duplicate apply at {key}")
                completed[key] = ns
            if kind == b"Q":
                if start <= ns < end:
                    attempts[key] = [ns, value, None, None]
            elif kind in (b"T", b"F"):
                if key in attempts:
                    attempts[key][2 if kind == b"T" else 3] = ns
            elif kind == b"W":
                if value in attempts:
                    if key in logs:
                        raise ValueError("reused index")
                    logs[key] = [value, ns]
            elif kind == b"A":
                acks.append((ns, key))
            elif kind == b"R":
                read_start = ns
            elif kind == b"S":
                if read_start is not None and start <= read_start < end:
                    read_lengths[value] += 1
                    read_times.append((ns - read_start) / 1000)
                read_start = None
            elif key in logs:
                events = logs[key]
                position = len(events) - 2
                if position >= len(LOG_ORDER) or kind != LOG_ORDER[position]:
                    raise ValueError(f"unexpected event {kind} at {key}")
                events.append(ns)
    # A matched index covers the entire preceding prefix. This signal occurs
    # before NuRaft decides commit and is used only for timing.
    high_water = []
    ack_times = []
    for ns, index in sorted(acks):
        if not high_water or index > high_water[-1]:
            high_water.append(index)
            ack_times.append(ns)
    if not attempts or len(logs) != len(attempts):
        raise ValueError(f"incomplete correlation: {len(logs)} logs / {len(attempts)} attempts")
    groups = collections.defaultdict(lambda: collections.defaultdict(list))
    if (callbacks or reads) and len(reads) != len(logs):
        raise ValueError("missing apply reads")
    indices = sorted(completed)
    ends = [completed[i] for i in indices]
    if any(a > b for a, b in zip(ends, ends[1:])):
        raise ValueError("out-of-order apply")
    for index, events in logs.items():
        attempt, wal, durable, batch, flushed, apply, db, saved, applied = events
        queued, depth, taken, finished = attempts.pop(attempt)
        match = bisect.bisect_left(high_water, index)
        if match == len(high_water) or taken is None or finished is None:
            raise ValueError(f"incomplete trace at {index}")
        ack = ack_times[match]
        times = (queued, taken, wal, durable, batch, flushed, ack, apply, db, saved, applied, finished)
        if any(left > right for left, right in zip(times, times[1:])):
            raise ValueError(f"non-monotonic trace at {index}")
        overlaps = any(left < finished and right > queued for left, right in windows)
        group = groups["snapshot" if overlaps else "steady"]
        for name, left, right in zip(STAGES, times, times[1:]):
            group[name].append((right - left) / 1000)
        # Only count observed consecutive entries. Missing warmup history is
        # unknown, not evidence of an idle application thread.
        if index - 1 in completed:
            previous = completed[index - 1]
            if previous > apply:
                raise ValueError(f"overlapping apply at {index}")
            boundary = max(previous, ack)
            group["prior_apply_wait"].append((boundary - ack) / 1000)
            group["after_prior_apply"].append((apply - boundary) / 1000)
            group["apply_gap"].append((apply - previous) / 1000)
            group["apply_cycle"].append((applied - previous) / 1000)
            pos = bisect.bisect_left(indices, index)
            first = bisect.bisect_right(ends, ack, 0, pos)
            group["observed_pending_before"].append(pos - first)
        if reads:
            requested, locked, loaded = reads[index]
            if not ack <= requested <= locked <= loaded <= apply:
                raise ValueError(f"invalid apply read at {index}")
            group["entry_lock"].append((locked - requested) / 1000)
            group["entry_read"].append((loaded - locked) / 1000)
            group["decode_dispatch"].append((apply - loaded) / 1000)
            if index - 1 in completed:
                callback = callbacks.get(index - 1)
                if callback is None or not previous <= callback <= requested:
                    raise ValueError(f"invalid previous callback at {index}")
                group["previous_tail"].append((callback - previous) / 1000)
                group["next_fetch"].append((requested - callback) / 1000)
        group["server"].append((finished - queued) / 1000)
        group["queue_depth"].append(depth)
    stats = {label: {name: distribution(v) for name, v in group.items()}
             for label, group in groups.items()}
    stats["replication"] = dict(batch_sizes=read_lengths, read_us=distribution(read_times))
    (out / "stages.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(out.name, "steady mean us", {k: v["mean"] for k, v in stats["steady"].items()})


if __name__ == "__main__":
    root = Path(sys.argv[1])
    workloads = ("put-3",) if (root / "trace-put-3").is_dir() else ("put-8", "put-32", "mixed-32")
    for workload in workloads:
        analyze(root / f"trace-{workload}")
