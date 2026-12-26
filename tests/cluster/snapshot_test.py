"""Exercise offline publication, live startup and rejection of a divergent snapshot."""
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from state_binding_test import prepare
from cluster_test import free_ports, wait_tcp

server, cli = sys.argv[1:]


def command(config, node=1):
    return [server, "--config", config, "--node", str(node)]


def publish(config):
    result = subprocess.run(command(os.path.relpath(config)) + ["--checkpoint-only"], text=True,
                            capture_output=True, timeout=20)
    assert result.returncode == 0 and "published checkpoint" in result.stdout, result


def restart(config, ports, write):
    nodes = {}
    try:
        for i in (2, 3, 1):
            nodes[i] = subprocess.Popen(command(config, i))
        for port in ports[:3]:
            wait_tcp(port, nodes, 30)
        locked = subprocess.run(command(config) + ["--checkpoint-only"],
                                capture_output=True, text=True, timeout=8)
        assert locked.returncode == 1 and "cannot lock" in locked.stderr, locked
        for _ in range(40):
            for i in nodes:
                result = subprocess.run([cli, "--config", config, "--node", str(i),
                                         "--direct", "get", "sample"], capture_output=True,
                                        text=True, timeout=8)
                if result.returncode == 0:
                    expected = "correct" if write else "later"
                    assert f'value="{expected}"' in result.stdout, result
                    if write:
                        subprocess.run([cli, "--config", config, "--node", str(i),
                                        "--client-id", "tester", "--request-id", "2",
                                        "put", "sample", "later"], check=True, timeout=8)
                    return
        raise AssertionError("no readable leader")
    finally:
        for child in nodes.values():
            child.terminate()
        for child in nodes.values():
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


with tempfile.TemporaryDirectory(prefix="skv-snapshot-") as tmp:
    root = Path(tmp)
    ports = free_ports()
    other = prepare(server, cli, root / "other", ports, "local", "divergent")
    publish(other)
    config = prepare(server, cli, root / "local", ports, "local", "correct")
    publish(config)
    restart(config, ports, True)
    restart(config, ports, False)
    publish(config)
    snapshots = config.parent / "n1/snapshots"
    assert len(list(snapshots.glob("gen-*"))) == 2
    snapshots.rename(root / "saved")
    shutil.copytree(other.parent / "n1/snapshots", snapshots)
    rejected = subprocess.run(command(config), timeout=8, capture_output=True, text=True)
    assert rejected.returncode == 1 and "prefix mismatch" in rejected.stderr, rejected
    assert "ready on" not in rejected.stdout
