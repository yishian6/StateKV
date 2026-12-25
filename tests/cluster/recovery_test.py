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

from cluster_test import free_ports, wait_tcp, write_config

server, cli, scenario = sys.argv[1:]
root = Path(tempfile.mkdtemp(prefix="skv-" + scenario + "-"))
ports = free_ports()
config = write_config(root, ports)
nodes = {}


def start(i, wait=True):
    with (root / f"{i}.log").open("ab") as log:
        nodes[i] = subprocess.Popen(
            [server, "--config", config, "--node", str(i)], stdout=log, stderr=log,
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


def snapshot_recovery(primary):
    lagging = next(i for i in nodes if i != primary)
    kill(lagging)
    pair = list(nodes)
    expected = revision(ok(primary, *put("snapshot-key")))
    # Advance beyond the checked write on both donors before offline publication.
    ok(primary, *put("barrier"))
    ok(primary, "get", "barrier")
    for i in pair:
        await_record(i, "barrier")
    for i in pair:
        kill(i)
        subprocess.run([server, "--config", config, "--node", str(i), "--checkpoint-only"],
                       check=True, timeout=15)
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


def run():
    for i in (2, 3, 1):
        start(i)
    primary = leader()
    base = revision(ok(primary, *put("base")))
    for i in nodes:
        await_record(i, "base")
    if scenario in ("snapshot", "snapshot_crash"):
        snapshot_recovery(primary)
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
