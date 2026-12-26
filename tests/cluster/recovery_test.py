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
root = Path(tempfile.mkdtemp(prefix="skv-" + scenario + "-"))
ports = free_ports()
config = write_config(root, ports)
nodes = {}


def start(i, wait=True, init=False):
    with (root / f"{i}.log").open("ab") as log:
        nodes[i] = subprocess.Popen(
            [server, "--config", config, "--node", str(i)] + (["--init"] if init else []), stdout=log, stderr=log,
            env=dict(os.environ, SKV_FAULT=scenario, SKV_TRIGGER=str(root / str(i))))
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
    advance(elected, 39)
    deadline = time.monotonic() + 15
    while wal_base(elected) < 32 and time.monotonic() < deadline:
        time.sleep(0.03)
    assert wal_base(elected) >= 32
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


def run():
    for i in (2, 3, 1):
        start(i, init=True)
    primary = leader()
    base = revision(ok(primary, *put("base")))
    for i in nodes:
        await_record(i, "base")
    if scenario == "snapshot_restart_history":
        return restart_history(primary)
    if scenario in ("snapshot", "snapshot_crash"):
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
