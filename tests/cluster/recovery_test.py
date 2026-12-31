"""Exercise real three-process recovery. Keep failed runs for inspection."""
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from cluster_test import drop_reply, free_ports, wait_tcp, write_config

server, cli, scenario = sys.argv[1:4]
async_snapshot = "--async-snapshot" in sys.argv or scenario in ("snapshot_worker", "snapshot_async_install")
apply_batch = sys.argv[-1] if sys.argv[-2] == "--apply-batch" else None
root = Path(tempfile.mkdtemp(prefix="skv-" + scenario + "-"))
ports = free_ports()
config = write_config(root, ports)
nodes = {}


def start(i, wait=True, init=False):
    batch_fault_mode = scenario.startswith(("batch_", "group_"))
    with (root / f"{i}.log").open("ab") as log:
        nodes[i] = subprocess.Popen(
            [server, "--baseline", "--config", config, "--node", str(i)] + (["--init"] if init else [])
            + (["--async-snapshot"] if async_snapshot else [])
            + (["--apply-batch", apply_batch] if apply_batch else [])
            + (["--follower-batch"] if scenario.startswith("group_follower") or scenario == "follower_catchup" else [])
            + (["--read-index"] if scenario == "read_index_rpc" else []),
            stdout=log, stderr=log,
            env=dict(os.environ, SKV_FAULT="batch" if batch_fault_mode else scenario,
                     SKV_BATCH_FAULT=scenario if batch_fault_mode or scenario == "single_slow" else "",
                     SKV_TRIGGER=str(root / str(i))))
    if wait:
        wait_tcp(ports[i + 2], nodes, 20)


def kill(i):
    child = nodes.pop(i)
    child.kill()
    assert child.wait(timeout=5) == -9


def call(i, *args):
    return subprocess.run([cli, "--config", config, "--node", str(i), "--direct", *args],
                          capture_output=True, text=True, timeout=10)


def leader():
    for i in nodes:
        wait_tcp(ports[i - 1], nodes, 30)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        for i in nodes:
            output = call(i, "get", "probe").stdout
            if output.startswith(("KV_STATUS_NOT_FOUND", "KV_STATUS_OK")):
                return i
        time.sleep(0.05)
    raise RuntimeError("no leader")


def ok(i, *args):
    result = call(i, *args)
    assert result.returncode == 0 and result.stdout.startswith("KV_STATUS_OK"), result
    return result.stdout


def put(key):
    if key.startswith("probe-") and scenario in ("group_small", "group_error", "group_crash", "group_follower_quorum"):
        return ["--client-id", key, "--request-id", "1", "put", key, key + "-payload"]
    return ["--client-id", key, "--request-id", "1", "put", key, key + "x" * 1100]


def revision(output):
    return int(re.search(r"revision=(\d+)", output).group(1))


def verify(i, key, expected):
    read = ok(i, "get", key)
    assert f'value="{put(key)[-1]}"' in read and revision(read) == expected, read
    assert revision(ok(i, *put(key))) == expected


def segments(i):
    # WAL v2: resolve files through the authoritative manifest, ignoring orphans.
    directory = root / f"n{i}" / "raft_wal"
    data = (directory / "MANIFEST").read_bytes()
    pos = 20 + struct.unpack_from("<I", data, 16)[0] + 40
    count = struct.unpack_from("<I", data, pos)[0]
    assert len(data) == pos + 8 + count * 24
    return [directory / f"wal-{file_id}.seg" for file_id, _, _ in
            struct.iter_unpack("<QQQ", data[pos + 4:-4])]


def contains(i, key):
    return any(put(key)[-1].encode() in path.read_bytes() for path in segments(i))


def await_record(i, key):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            if contains(i, key):
                return
        except FileNotFoundError:
            pass  # old generation retired between manifest and segment reads
        time.sleep(0.03)
    raise RuntimeError(f"node {i} missing {key}")


def followers(primary):
    assert primary == 1
    writes = {}
    for i in (2, 3):
        await_record(i, "base")
        kill(i)
        active = segments(i)[-1]
        boundary = active.stat().st_size
        with active.open("ab") as f:
            f.write(b"REC")
            f.flush()
            os.fsync(f.fileno())
        for j in range(3):
            key = f"offline-{i}-{j}"
            writes[key] = revision(ok(primary, *put(key)))
        start(i)
        wait_tcp(ports[i - 1], nodes, 30)
        await_record(i, key)
        assert active.stat().st_size == boundary
        assert len(segments(i)) >= 4
    kill(primary)
    elected = leader()
    for key, rev in writes.items():
        verify(elected, key, rev)


def follower_catchup(primary):
    # Force more than one full replication batch without crossing the snapshot boundary.
    peer = next(i for i in nodes if i != primary)
    kill(peer)
    for n in range(70):
        key = f"catchup-{n}"
        last = revision(ok(primary, *put(key)))
    start(peer)
    await_record(peer, key)
    child = nodes.pop(peer)
    child.terminate()
    assert child.wait(timeout=10) == 0
    log = (root / f"{peer}.log").read_text()
    stats = re.findall(r"raft_follower node=\d+ batches=(\d+) records=(\d+) max_entries=(\d+) over_count=(\d+)", log)
    assert stats, log[-1500:]
    batches, records, largest, over = map(int, stats[-1])
    assert batches >= 3 and records >= 70 and largest == 32 and over == 0, stats
    assert "raft_install " not in log
    kill(primary)
    start(peer)
    verify(leader(), key, last)


def conflict(primary):
    peers = [i for i in nodes if i != primary]
    for i in peers:
        await_record(i, "base")
        kill(i)
    for key in ("orphan-a", "orphan-b"):
        result = call(primary, "--timeout-ms", "150", *put(key))
        assert result.returncode in (1, 3), result
        await_record(primary, key)
    kill(primary)
    old = segments(primary)
    for i in peers:
        start(i)
    elected = leader()
    rev = revision(ok(elected, *put("winner")))
    start(primary)
    wait_tcp(ports[primary - 1], nodes, 30)
    await_record(primary, "winner")
    kill(primary)
    assert not set(old).intersection(segments(primary))
    for key in ("orphan-a", "orphan-b"):
        assert not contains(primary, key)
    start(primary)
    wait_tcp(ports[primary - 1], nodes, 30)
    kill(elected)
    elected = leader()
    verify(elected, "winner", rev)
    for key in ("orphan-a", "orphan-b"):
        assert call(elected, "get", key).stdout.startswith("KV_STATUS_NOT_FOUND")


def fault(primary, base):
    victim = primary
    if scenario == "meta":
        victim = next(i for i in nodes if i != primary)
    trigger = root / str(victim)
    trigger.touch()
    if scenario == "meta":
        kill(primary)  # trigger term/vote persistence
    else:
        result = call(primary, *put("pending"))
        assert result.returncode in (1, 3) and "KV_STATUS_OK" not in result.stdout, result
    child = nodes[victim]
    assert child.wait(timeout=10) == (86 if scenario == "crash" else 1)
    nodes.pop(victim)
    assert trigger.with_suffix(".hit").exists()
    if scenario == "meta":
        start(primary)
    elected = leader()
    verify(elected, "base", base)
    if scenario in ("state", "crash"):
        assert contains(victim, "pending")
    # Apply failure happens after majority commit. Check before retry can hide loss.
    if scenario == "state":
        committed = revision(ok(elected, "get", "pending"))
    rev = revision(ok(elected, *put("pending")))
    if scenario == "state":
        assert committed == rev
    start(victim)
    wait_tcp(ports[victim - 1], nodes, 30)
    await_record(victim, "pending")
    kill(elected)
    elected = leader()
    verify(elected, "base", base)
    verify(elected, "pending", rev)


def wal_base(i):
    data = (root / f"n{i}/raft_wal/MANIFEST").read_bytes()
    return struct.unpack_from("<Q", data, 28 + struct.unpack_from("<I", data, 16)[0])[0]


def await_compaction(i, boundary, *, minimum=False):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        assert nodes[i].poll() is None, f"node {i} exited during compaction"
        base = wal_base(i)
        if base == boundary or (minimum and base > boundary):
            directory = root / f"n{i}/snapshots"
            if (directory / "MANIFEST").is_file() and len(list(directory.glob("gen-*"))) == 1:
                return
        time.sleep(0.03)
    raise RuntimeError(f"node {i} at WAL base {wal_base(i)}, expected {boundary}")


def recovery_put(primary, key):
    # A restarted peer can trigger an election. Retry the identical logical
    # request once on the elected leader, never a new ID for an uncertain write.
    args = put(key)
    result = call(primary, *args)
    if result.stdout.startswith(("KV_STATUS_NOT_LEADER ", "KV_STATUS_UNAVAILABLE ")):
        primary = leader()
        result = call(primary, *args)
    assert result.returncode == 0 and result.stdout.startswith("KV_STATUS_OK "), result
    return primary, revision(result.stdout)


def advance(primary, target, *, after_restart=False):
    while True:
        key = f"batch-{target}-{time.monotonic_ns()}"
        if after_restart:
            primary, index = recovery_put(primary, key)
        else:
            index = revision(ok(primary, *put(key)))
        if index >= target:
            return index


def snapshot_worker(primary, base):
    gate = root / f"{primary}.snapshot-block"
    log = root / f"{primary}.log"

    def wait_frozen(index):
        deadline = time.monotonic() + 5
        while f"snapshot_frozen index={index}\n" not in log.read_text():
            assert nodes[primary].poll() is None and time.monotonic() < deadline, log.read_text()[-1000:]
            time.sleep(0.01)

    gate.touch()
    try:
        advance(primary, 12)
        wait_frozen(12)
        later = revision(ok(primary, *put("while-frozen")))
        assert later == 13 and wal_base(primary) == 0
        assert not (root / f"n{primary}/snapshots/MANIFEST").exists()
        verify(primary, "while-frozen", later)
    finally:
        gate.unlink()
    await_compaction(primary, 8)
    gate.touch()
    try:
        advance(primary, 24)
        wait_frozen(24)
        assert wal_base(primary) == 8
        child = nodes[primary]
        child.terminate()
        time.sleep(0.15)
        assert child.poll() is None
    finally:
        gate.unlink()
    assert child.wait(timeout=10) == 0
    nodes.pop(primary)
    assert wal_base(primary) == 20
    for i in list(nodes):
        if i != primary:
            kill(i)
    for i in (2, 3, 1):
        start(i)
    elected = leader()
    verify(elected, "base", base)
    verify(elected, "while-frozen", later)


def snapshot_boundary(primary):
    victim = next(i for i in nodes if i != primary)
    advance(primary, 14)
    for i in nodes:
        await_compaction(i, 8)
    trigger = root / str(victim)
    if scenario == "snapshot_short":
        advance(primary, 22)
        kill(victim)
    else:
        trigger.touch()
    advance(primary, 25)
    await_compaction(primary, 20)
    if scenario != "snapshot_short":
        code = {"snapshot_before": 87, "snapshot_after": 88, "snapshot_error": 1}[scenario]
        assert nodes[victim].wait(timeout=15) == code
        nodes.pop(victim)
        assert wal_base(victim) == (20 if scenario == "snapshot_after" else 8)
        if trigger.exists():
            trigger.unlink()
    start(victim)
    wait_tcp(ports[victim - 1], nodes, 30)
    primary, _ = recovery_put(primary, "resumed")
    await_record(victim, "resumed")
    assert not list((root / f"n{victim}").glob("snapshots/gen-*/work"))
    # Log replication can finish before the commit thread completes automatic cleanup.
    # After a crash before WAL rename, the new snapshot covers the old WAL boundary.
    if scenario == "snapshot_short":
        await_compaction(victim, 20)
    elif scenario == "snapshot_error":
        await_compaction(victim, 20, minimum=True)
    else:
        await_compaction(victim, 8 if scenario == "snapshot_before" else 20)
    # Compact and reopen again, including recovery from the previous WAL boundary.
    advance(primary, 40, after_restart=True)
    await_compaction(victim, 32, minimum=True)
    kill(victim)
    start(victim)
    wait_tcp(ports[victim - 1], nodes, 30)


def snapshot_recovery(primary):
    lagging = next(i for i in nodes if i != primary)
    kill(lagging)
    pair = list(nodes)
    expected = revision(ok(primary, *put("snapshot-key")))
    # The test binary snapshots every 12 entries and retains four. Observe two real
    # WAL generations and the retirement of the first snapshot before restarting.
    old = {i: segments(i)[0] for i in pair}
    index = expected
    while index < 25:
        index = revision(ok(primary, *put(f"progress-{index}")))
        if index == 13:
            for i in pair:
                await_compaction(i, 8)
    for i in pair:
        await_compaction(i, 20)
        assert not old[i].exists()
        assert not contains(i, "snapshot-key")
    for i in pair:
        kill(i)
    for i in pair:
        start(i)
    elected = leader()
    suffix = revision(ok(elected, *put("suffix")))
    if scenario == "snapshot_crash":
        trigger = root / str(lagging)
        trigger.touch()
        start(lagging, wait=False)
        assert nodes[lagging].wait(timeout=20) == 86
        nodes.pop(lagging)
        assert trigger.with_suffix(".hit").exists()
        assert not (root / f"n{lagging}/snapshots/MANIFEST").exists()
    start(lagging)
    await_record(lagging, "suffix")
    directory = root / f"n{lagging}"
    assert (directory / "snapshots/MANIFEST").is_file()
    assert list(directory.glob("snapshots/gen-*/work/CURRENT"))
    assert not contains(lagging, "snapshot-key")
    kill(lagging)
    if scenario == "snapshot_async_install":
        # Force a second remote installation. Only the new working database may survive.
        old_work, = directory.glob("snapshots/gen-*/work")
        advance(elected, 50)
        await_compaction(elected, 44, minimum=True)
        ok(elected, *put("second-suffix"))
        start(lagging)
        await_record(lagging, "second-suffix")
        assert not old_work.exists(), old_work
        active, = directory.glob("snapshots/gen-*/work/CURRENT")
        assert active.is_file()
        kill(lagging)
    start(lagging)
    wait_tcp(ports[lagging - 1], nodes, 30)
    # Leave only the recovered follower up-to-date after the next leader fails.
    other = next(i for i in pair if i != elected)
    kill(other)
    ok(elected, *put("after-restart"))
    await_record(lagging, "after-restart")
    kill(elected)
    start(other)
    elected = leader()
    assert elected == lagging
    verify(elected, "snapshot-key", expected)
    verify(elected, "suffix", suffix)
    # The installed working DB must survive the next ordinary snapshot and restart.
    target = 60 if scenario == "snapshot_async_install" else 36
    advance(elected, target + 3)
    deadline = time.monotonic() + 15
    while wal_base(elected) < target - 4 and time.monotonic() < deadline:
        time.sleep(0.03)
    assert wal_base(elected) >= target - 4
    assert list(directory.glob("snapshots/gen-*/work/CURRENT"))
    kill(elected)
    start(elected)
    verify(leader(), "snapshot-key", expected)


def restart_history(primary):
    import json
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import asdict, replace

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "history"))
    from model import Attempt, check

    history = []

    def attempt(op, client="", request=0, value="", expected=0, drop=False):
        args = ["--client-id", client, "--request-id", str(request)] if client else []
        args.extend([op, "history"])
        if op == "cas":
            args.append(str(expected))
        if op in ("put", "cas"):
            args.append(value)
        begin = time.monotonic_ns()
        if drop:
            drop_reply(cli, config, ports, primary, args)
        else:
            response = call(primary, *args)
        event = Attempt(begin, time.monotonic_ns(), op, "history", client, request, value, expected)
        if drop:
            return event
        match = re.fullmatch(r'KV_STATUS_(\w+)(?: value="(\w*)")? revision=(\d+)(?: leader_hint=\d+)?',
                             response.stdout.strip())
        assert match, response
        return replace(event, status=match[1], result=match[2] or "", revision=int(match[3]))

    def record(event):
        history.append(event)
        with (root / "history.jsonl").open("a") as log:
            print(json.dumps(asdict(event)), file=log)
        return event

    def stop_all(crash):
        for child in nodes.values():
            if crash:
                child.kill()
            else:
                child.terminate()
        for node, child in nodes.items():
            code = child.wait(timeout=15)
            assert code == (-9 if crash else 0), (node, code, root / f"{node}.log")
        nodes.clear()

    def restart(order):
        for i in order:
            start(i, wait=False)
        return leader()

    lagging = next(i for i in nodes if i != primary)
    kill(lagging)
    first = record(attempt("put", "writer", 1, "A"))
    advance(primary, 25)
    for i in nodes:
        await_compaction(i, 20)
    start(lagging)
    wait_tcp(ports[lagging - 1], nodes, 30)
    primary, _ = recovery_put(primary, "barrier")
    await_record(lagging, "barrier")
    assert list((root / f"n{lagging}").glob("snapshots/gen-*/work/CURRENT"))
    stop_all(False)
    primary = restart((3, 1, 2))
    record(attempt("get"))
    record(attempt("put", "writer", 1, "A"))
    assert check(history), history

    # All contenders use the same version. Only the controller writes history.
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(attempt, "cas", f"race{i}", 1, f"B{i}", first.revision)
                   for i in range(6)]
        race = [record(f.result()) for f in futures]
    winners = [e for e in race if e.status == "OK"]
    assert len(winners) == 1 and check(history), race
    change = ("cas", "writer", 2, "C", winners[0].revision)
    record(attempt(*change, drop=True))
    stop_all(True)
    primary = restart((2, 1, 3))
    record(attempt("get"))
    record(attempt(*change))
    record(attempt(*change))
    loser = next(e for e in race if e.status == "CONFLICT")
    record(attempt("cas", loser.client, 1, loser.value, loser.expected))
    record(attempt("get"))
    record(attempt("delete", "writer", 3))
    record(attempt("get"))
    record(attempt("cas", "writer", 4, "D", 0))
    record(attempt("delete", "writer", 3))
    record(attempt("put", "writer", 4, "E"))
    record(attempt("get"))
    assert check(history), history
    # Let heartbeats propagate the final commit. The offline check below
    # requires exact progress equality even if shutdown was slow.
    time.sleep(1)
    stop_all(False)
    subprocess.run([sys.argv[4], *(root / f"n{i}" for i in (1, 2, 3))],
                   check=True, timeout=15)


def slow_sync(primary, base):
    from concurrent.futures import ThreadPoolExecutor

    def log(i):
        return (root / f"{i}.log").read_text()

    def wait_until(predicate, seconds, reason):
        deadline = time.monotonic() + seconds
        while not predicate():
            assert time.monotonic() < deadline, reason
            time.sleep(0.005)

    peers = [i for i in nodes if i != primary]
    beats = log(primary).count("probe_heartbeat")
    wait_until(lambda: log(primary).count("probe_heartbeat") > beats, 2, "no heartbeat before stall")
    offsets = {i: len(log(i)) for i in peers}
    # 单条基线不启用批量适配器，阻塞首次同步。两种三条提案均阻塞第二段。
    single = scenario == "single_slow"
    keys = ["probe-alpha"] if single else ["probe-alpha", "probe-beta", "probe-gamma"]
    (root / f"{primary}.arm").touch()
    if not single:
        (root / str(primary)).touch()
    with ThreadPoolExecutor(max_workers=len(keys)) as pool:
        writes = [pool.submit(call, primary, *put(key)) for key in keys]
        try:
            wait_until((root / f"{primary}.arm.hit").exists, 3, "missed sync gate")
            start = time.monotonic()
            beats = log(primary).count("probe_heartbeat")
            assert sum(contains(primary, key) for key in keys) == (1 if single else 2)
            assert not any(w.done() and "KV_STATUS_OK" in w.result().stdout for w in writes)
            # 不探测旧主，避免客户端超时掩盖另一侧已完成的选举。
            # 角色回调后可能立即进入更高任期。首次观察与可写时间分开计。
            def newest_leader():
                events = [(int(term), i) for i in peers
                          for term in re.findall(r"role=leader term=(\d+)", log(i)[offsets[i]:])]
                return max(events)[1] if events else None

            if scenario != "group_slow":
                # 超过默认最大选举超时，双锁路径应能继续向已追平的副本发送心跳。
                time.sleep(0.8)
                assert log(primary).count("probe_heartbeat") > beats, "heartbeat blocked"
                assert not newest_leader(), "leader changed while syncing"
                assert not any(w.done() for w in writes)
                assert not any(contains(i, key) for i in peers for key in keys)
                (root / f"{primary}.release").touch()
                versions = []
                for key, write in zip(keys, writes):
                    reply = write.result()
                    assert reply.returncode == 0 and reply.stdout.startswith("KV_STATUS_OK"), reply
                    versions.append(revision(reply.stdout))
                    verify(primary, key, versions[-1])
                kill(primary)
                current = leader()
                verify(current, "base", base)
                for key, version in zip(keys, versions):
                    verify(current, key, version)
                return
            wait_until(newest_leader, 4, "no replacement during stalled sync")
            elapsed = (time.monotonic() - start) * 1000
            while True:
                replacement = newest_leader()
                reply = call(replacement, *put("during-stall"))
                if reply.stdout.startswith("KV_STATUS_NOT_LEADER"):
                    assert time.monotonic() - start < 4, reply
                    time.sleep(0.02)
                    continue
                assert reply.returncode == 0 and reply.stdout.startswith("KV_STATUS_OK"), reply
                marker = revision(reply.stdout)
                writable = (time.monotonic() - start) * 1000
                break
            assert log(primary).count("probe_heartbeat") == beats
            assert nodes[primary].poll() is None
            assert not any(contains(i, key) for i in peers for key in keys)
            print(f"{scenario} stalled leader={primary} replacement={replacement} "
                  f"observed_ms={elapsed:.1f} writable_ms={writable:.1f}")
        finally:
            (root / f"{primary}.release").touch()
        replies = [w.result() for w in writes]
        assert all(r.returncode in (1, 3) and "KV_STATUS_OK" not in r.stdout for r in replies), replies
    await_record(primary, "during-stall")
    verify(replacement, "base", base)
    verify(replacement, "during-stall", marker)
    revisions = {}
    for key in keys:
        assert call(replacement, "get", key).stdout.startswith("KV_STATUS_NOT_FOUND")
        revisions[key] = revision(ok(replacement, *put(key)))
    assert len(set(revisions.values())) == len(keys)
    # 旧主的未提交后缀也含相同载荷，必须用重试后的新记录证明已追平。
    fence = revision(ok(replacement, *put("after-stall")))
    await_record(primary, "after-stall")
    kill(replacement)
    current = leader()
    verify(current, "base", base)
    verify(current, "during-stall", marker)
    verify(current, "after-stall", fence)
    for key, rev in revisions.items():
        verify(current, key, rev)


def batch_fault(primary, base):
    from concurrent.futures import ThreadPoolExecutor
    followers = [i for i in nodes if i != primary]
    quorum = scenario in ("batch_quorum", "group_follower_quorum")
    shared = scenario in ("group_small", "group_cross")
    success = quorum or shared
    victims = followers if quorum else [primary]
    keys = ["probe-alpha", "probe-beta", "probe-gamma"]
    for i in victims:
        (root / f"{i}.arm").touch()
    (root / str(primary)).touch()
    with ThreadPoolExecutor(max_workers=3) as pool:
        writes = [pool.submit(call, primary, *put(key)) for key in keys]
        if success:
            # 多数派测试阻塞两个跟随者，组提交测试阻塞 Leader。

            try:
                deadline = time.monotonic() + 3
                while not all((root / f"{i}.arm.hit").exists() for i in victims):
                    assert time.monotonic() < deadline, "missed sync gate"
                    time.sleep(0.002)
                for i in victims:
                    count = 3 if scenario in ("group_small", "group_follower_quorum") else 2
                    assert sum(contains(i, key) for key in keys) == count, "wrong sync boundary"
                time.sleep(0.04)
                assert not any(w.done() for w in writes), "premature reply"
                if shared:
                    for i in followers:
                        assert not any(contains(i, key) for key in keys), "premature replication"
                (root / f"{victims[0]}.release").touch()
                replies = [w.result(timeout=2) for w in writes]
                assert all(r.returncode == 0 and r.stdout.startswith("KV_STATUS_OK")
                           for r in replies), replies
            finally:
                for i in victims:
                    (root / f"{i}.release").touch()
        else:
            replies = [w.result() for w in writes]
            assert all(r.returncode in (1, 3) and "KV_STATUS_OK" not in r.stdout
                       for r in replies), replies
    assert (root / f"{primary}.hit").exists()
    if success:
        log = (root / f"{primary}.log").read_text()
        assert "batch_probe bound=3 valid=1" in log
        if shared:
            expected = 1 if scenario == "group_small" else 3
            assert f"group_probe records=3 syncs={expected}\n" in log, log[-1000:]
        for i in nodes:
            for key in keys:
                await_record(i, key)
        kill(primary)
    else:
        expected = 86 if scenario in ("batch_crash", "group_crash") else 1
        assert nodes[primary].wait(timeout=10) == expected
        nodes.pop(primary)
        assert (root / f"{primary}.arm.hit").exists()
        # 进程退出不模拟掉电。页缓存中的可见记录只用于核对注入位置。
        count = 3 if scenario in ("batch_tail", "group_error", "group_crash") else 2
        assert sum(contains(primary, key) for key in keys) == count
        for i in followers:
            assert not any(contains(i, key) for key in keys)
    elected = leader()
    verify(elected, "base", base)
    revisions = []
    for key, reply in zip(keys, replies):
        if success:
            rev = revision(reply.stdout)
        else:
            assert call(elected, "get", key).stdout.startswith("KV_STATUS_NOT_FOUND")
            rev = revision(ok(elected, *put(key)))
        verify(elected, key, rev)
        revisions.append(rev)
    assert len(set(revisions)) == 3
    start(primary)
    wait_tcp(ports[primary - 1], nodes, 30)
    # 在原主回归后写新标记，避免旧的未提交后缀被当作追平证据。
    marker = revision(ok(elected, *put("after-batch")))
    await_record(primary, "after-batch")
    kill(elected)
    elected = leader()
    verify(elected, "after-batch", marker)
    for key, rev in zip(keys, revisions):
        verify(elected, key, rev)


def batch_probe(primary, base):
    from concurrent.futures import ThreadPoolExecutor
    # 三个操作互不依赖，任何排队顺序都应得到不同的结果。
    log_path = root / f"{primary}.log"
    before = log_path.read_text()
    if scenario == "batch_apply_snapshot":
        # 11–13 同批，触发点 12 只能在完整批次持久化后的 13 发布。
        assert advance(primary, 10) == 10
    if scenario == "group_drain":
        assert "group_probe" not in before  # 单独提交的 base 走原路径。
    (root / str(primary)).touch()
    args = [put("new-key"),
            ["--client-id", "conflict", "--request-id", "1", "cas", "base", "0", "wrong"],
            ["get", "base"]]
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(call, primary, *a) for a in args]
        if scenario == "group_drain":
            deadline = time.monotonic() + 3
            try:
                while log_path.read_text().count("probe_enqueued") < before.count("probe_enqueued") + 3:
                    assert time.monotonic() < deadline, "missing queued requests"
                    time.sleep(0.002)
            finally:
                (root / f"{primary}.release").touch()
        created, conflict, read = [f.result() for f in futures]
    log = (root / f"{primary}.log").read_text()
    if scenario in ("batch_apply_crash", "batch_apply_error"):
        assert all(not r.stdout.startswith(("KV_STATUS_OK", "KV_STATUS_CONFLICT"))
                   for r in (created, conflict, read)), (created, conflict, read)
        code = nodes.pop(primary).wait(timeout=5)
        if scenario == "batch_apply_crash":
            assert code == 87 and (root / f"{primary}.crashed").exists()
            assert re.search(r"apply_probe first=\d+ count=3", log), log
        else:
            assert code != 0 and (root / f"{primary}.eio").exists(), log
        replacement = leader()
        written = revision(ok(replacement, "get", "new-key"))
        verify(replacement, "new-key", written)
        start(primary)
        kill(replacement)
        verify(leader(), "new-key", written)
        return
    if scenario == "batch_apply_snapshot":
        await_compaction(primary, 9)
        # 压缩先发布 WAL 边界，快照回调返回后才打印最终结果。
        deadline = time.monotonic() + 5
        while True:
            log = log_path.read_text()
            assert nodes[primary].poll() is None and "index=12 ok=" not in log, log
            if "index=13 ok=1" in log:
                break
            assert time.monotonic() < deadline, log
            time.sleep(0.01)
        assert "apply_probe first=11 count=3" in log, log
    if apply_batch:
        assert re.search(r"apply_probe first=\d+ count=3", log), log
    assert "batch_probe bound=3 valid=1" in log
    if scenario in ("group_mixed", "group_drain", "group_config", "group_follower"):
        assert "group_probe records=3 " in log
    if scenario == "group_config":
        assert "config_probe blocked=1 committed_after_batch=1" in log
    assert created.returncode == 0 and created.stdout.startswith("KV_STATUS_OK"), created
    written = revision(created.stdout)
    assert written > base
    assert conflict.stdout.startswith("KV_STATUS_CONFLICT") and revision(conflict.stdout) == base, conflict
    assert read.returncode == 0 and f'value="{put("base")[-1]}"' in read.stdout, read
    assert revision(read.stdout) == base
    for node in nodes:
        await_record(node, "new-key")
    if scenario == "group_follower":
        # WAL 的写入可在同步完成前被读取，等待两个副本各自输出同步成功标记。
        for node in nodes:
            if node == primary:
                continue
            deadline = time.monotonic() + 5
            while True:
                replica = (root / f"{node}.log").read_text()
                if re.search(r"follower_batch first=\d+ count=3", replica):
                    break
                assert nodes[node].poll() is None and time.monotonic() < deadline, replica
                time.sleep(0.01)
    kill(primary)
    replacement = leader()
    verify(replacement, "new-key", written)
    again = call(replacement, *args[1])
    assert again.stdout.startswith("KV_STATUS_CONFLICT") and revision(again.stdout) == base, again
    verify(replacement, "base", base)
    if scenario == "batch_apply_snapshot":
        start(primary)
        await_record(primary, "new-key")
        kill(replacement)
        verify(leader(), "new-key", written)


def read_index(primary, base):
    from concurrent.futures import ThreadPoolExecutor

    log = root / f"{primary}.log"

    def wait_for(predicate):
        deadline = time.monotonic() + 3
        while not predicate():
            assert time.monotonic() < deadline, log.read_text()
            time.sleep(0.002)

    def flag(node, suffix):
        return root / f"{node}.index-{suffix}"

    def probe(node):
        return call(node, "get", "read-index-test")

    assert revision(ok(primary, "get", "read-index-test")) == base

    # A committed write is held before application. A fresh quorum alone cannot release the read.
    flag(primary, "apply").touch()
    with ThreadPoolExecutor(max_workers=2) as pool:
        writer = pool.submit(ok, primary, *put("before-read-index"))
        try:
            wait_for(lambda: flag(primary, "apply.hit").exists())
            reader = pool.submit(probe, primary)
            wait_for(lambda: "read_index_awaiting_apply" in log.read_text())
            assert not reader.done(), "returned before local application"
        finally:
            flag(primary, "apply.release").touch()
        committed = revision(writer.result())
        result = reader.result()
        assert result.returncode == 0 and revision(result.stdout) == committed, result
        assert committed == base + 1, "ReadIndex appended a log"

    # An accepted heartbeat sent before the read cannot acknowledge the new round.
    voter = next(i for i in nodes if i != primary)
    flag(voter, "response").touch()
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            wait_for(lambda: flag(voter, "response.hit").exists())
            flag(primary, "block").touch()
            before = log.read_text().count("read_index_awaiting_quorum")
            pending = pool.submit(probe, primary)
            wait_for(lambda: log.read_text().count("read_index_awaiting_quorum") > before)
            flag(voter, "response.release").touch()
            wait_for(lambda: f"read_index_previous_reply peer={voter}" in log.read_text())
            old = pending.result()
            assert old.stdout.startswith("KV_STATUS_TIMEOUT"), old
        finally:
            flag(voter, "response.release").touch()
            flag(primary, "block").unlink(missing_ok=True)
    # Suppressing all AppendEntries may have triggered a legitimate election.
    active = leader()
    assert revision(ok(active, "get", "read-index-test")) >= committed
    kill(active)
    replacement = leader()
    assert replacement != active
    current = revision(ok(replacement, *put("new-read-index-term")))
    assert revision(ok(replacement, "get", "read-index-test")) == current
    for i in list(nodes):
        if i != replacement:
            kill(i)
    isolated = probe(replacement)
    assert isolated.stdout.startswith(("KV_STATUS_TIMEOUT", "KV_STATUS_NOT_LEADER",
                                        "KV_STATUS_UNAVAILABLE")), isolated


def read_index_rpc(primary, base):
    from concurrent.futures import ThreadPoolExecutor

    def flag(node, suffix):
        return root / f"{node}.index-{suffix}"

    def wait_until(predicate, seconds=3):
        deadline = time.monotonic() + seconds
        while not predicate():
            assert time.monotonic() < deadline, (primary, "ReadIndex test gate not reached")
            time.sleep(0.005)

    def check(i, key, version):
        reply = ok(i, "get", key)
        assert revision(reply) == version and f'value="{put(key)[-1]}"' in reply, reply

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(call, primary, "get", key)
                   for key in ("base", "missing", "base", "missing") * 5]
        for j, future in enumerate(futures):
            reply = future.result()
            if j % 2:
                assert reply.stdout.startswith("KV_STATUS_NOT_FOUND"), reply
            else:
                assert reply.returncode == 0 and revision(reply.stdout) == base, reply
                assert f'value="{put("base")[-1]}"' in reply.stdout, reply
    marker = revision(ok(primary, *put("after-pure-reads")))
    assert marker == base + 1, "a pure read advanced the Raft log"

    flag(primary, "apply").touch()
    log = root / f"{primary}.log"
    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(ok, primary, *put("read-index-applied"))
        try:
            wait_until(lambda: flag(primary, "apply.hit").exists())
            count = log.read_text().count("read_index_rpc count=")
            reading = pool.submit(call, primary, "get", "read-index-applied")
            wait_until(lambda: log.read_text().count("read_index_rpc count=") > count)
            second = pool.submit(ok, primary, *put("write-during-read"))
            await_record(primary, "write-during-read")
            assert not reading.done(), "Get returned while its required apply was blocked"
        finally:
            flag(primary, "apply.release").touch()
        version = revision(first.result())
        result = reading.result()
        assert result.returncode == 0 and revision(result.stdout) == version, result
        assert f'value="{put("read-index-applied")[-1]}"' in result.stdout, result
        assert revision(second.result()) == version + 1

    # A returning voter must install a newer snapshot before it can restore quorum.
    victim = next(i for i in nodes if i != primary)
    kill(victim)
    advance(primary, 30)
    await_compaction(primary, 20, minimum=True)
    snap_key = "after-read-index-snapshot"
    saved = revision(ok(primary, *put(snap_key)))
    start(victim)
    await_compaction(victim, 20, minimum=True)
    await_record(victim, snap_key)
    primary = leader()
    check(primary, snap_key, saved)

    # Keep the former leader's brpc port alive while isolating its Raft channel.
    flag(primary, "isolate").touch()
    others = [i for i in nodes if i != primary]
    replacement = None
    election_deadline = time.monotonic() + 15
    while replacement is None and time.monotonic() < election_deadline:
        for candidate in others:
            result = call(candidate, "get", snap_key)
            if result.returncode == 0 and result.stdout.startswith("KV_STATUS_OK"):
                replacement = candidate
                break
        if replacement is None:
            time.sleep(0.05)
    assert replacement is not None
    newer = revision(ok(replacement, *put("new-term-read")))
    check(replacement, "new-term-read", newer)
    stale = call(primary, "get", "new-term-read")
    assert stale.stdout.startswith(("KV_STATUS_TIMEOUT", "KV_STATUS_NOT_LEADER",
                                    "KV_STATUS_UNAVAILABLE")), stale
    assert nodes[primary].poll() is None
    flag(replacement, "block").touch()
    replacement_log = root / f"{replacement}.log"
    started = replacement_log.read_text().count("read_index_rpc count=")
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(call, replacement, "get", "base")
        wait_until(lambda: replacement_log.read_text().count("read_index_rpc count=") > started)
        assert not waiting.done()
        child = nodes.pop(replacement)
        child.terminate()
        assert child.wait(timeout=8) == 0
        response = waiting.result()
        assert not response.stdout.startswith(("KV_STATUS_OK", "KV_STATUS_NOT_FOUND")), response


def run():
    for i in (2, 3, 1):
        start(i, init=True)
    primary = leader()
    base = revision(ok(primary, *put("base")))
    for i in nodes:
        await_record(i, "base")
    if scenario == "follower_catchup":
        return follower_catchup(primary)
    if scenario == "read_index":
        return read_index(primary, base)
    if scenario == "read_index_rpc":
        return read_index_rpc(primary, base)
    if scenario in ("batch", "batch_apply_crash", "batch_apply_error", "batch_apply_snapshot",
                    "group_mixed", "group_drain", "group_config", "group_follower"):
        return batch_probe(primary, base)
    if scenario in ("single_slow", "batch_slow", "group_slow"):
        return slow_sync(primary, base)
    if scenario.startswith(("batch_", "group_")):
        return batch_fault(primary, base)
    if scenario == "snapshot_restart_history":
        return restart_history(primary)
    if scenario == "snapshot_worker":
        return snapshot_worker(primary, base)
    if scenario in ("snapshot", "snapshot_crash", "snapshot_async_install"):
        snapshot_recovery(primary)
    elif scenario.startswith("snapshot_"):
        snapshot_boundary(primary)
    elif scenario == "followers":
        followers(primary)
    elif scenario == "conflict":
        conflict(primary)
    else:
        fault(primary, base)
    verify(leader(), "base", base)


try:
    run()
except BaseException:
    print("Retained failed cluster", root, flush=True)
    raise
finally:
    for child in nodes.values():
        if child.poll() is None:
            child.kill()
        child.wait()
shutil.rmtree(root)
