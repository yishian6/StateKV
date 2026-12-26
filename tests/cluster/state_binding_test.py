"""Verify that a state_db cannot be substituted before restarting a voter."""
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from cluster_test import free_ports, wait_tcp, write_config


def prepare(server, cli, root, ports, cluster, value):
    root.mkdir()
    config = write_config(root, ports)
    config.write_text(config.read_text().replace("statekv-test", cluster))
    nodes = {}
    try:
        for i in (2, 3, 1):
            nodes[i] = subprocess.Popen([server, "--config", config, "--node", str(i), "--init"])
            wait_tcp(ports[i + 2], nodes, 20)
        for i in range(3):
            wait_tcp(ports[i], nodes, 40)
        for args in (["--client-id", "tester", "--request-id", "1", "put", "sample", value],
                     ["get", "sample"]):
            output = subprocess.check_output(
                [cli, "--config", config, "--node", "1", *args], text=True, timeout=12)
            assert "KV_STATUS_OK" in output, output
        assert f'value="{value}"' in output, output
    finally:
        for child in nodes.values():
            if child.poll() is None:
                child.terminate()
        for child in nodes.values():
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
    return config


def reject(config, donor, expected):
    target = config.parent / "n1" / "state_db"
    backup = config.parent / "saved"
    target.rename(backup)
    try:
        shutil.copytree(donor, target)
        child = subprocess.Popen([server, "--config", config, "--node", "1"],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            out, err = child.communicate(timeout=6)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise AssertionError("server accepted substituted state_db")
        assert child.returncode == 1 and expected in err, err
        assert "ready on" not in out, out
        if expected == "prefix mismatch":
            assert "file=" in err and "offset=" in err and "expected_index=" in err, err
    finally:
        if target.exists():
            shutil.rmtree(target)
        backup.rename(target)


if __name__ == "__main__":
    server, cli = sys.argv[1:]
    with tempfile.TemporaryDirectory(prefix="statekv-binding-") as tmp:
        root = Path(tmp)
        ports = free_ports()
        prepare(server, cli, root / "foreign", ports, "other", "foreign")
        prepare(server, cli, root / "diverged", ports, "local", "another")
        config = prepare(server, cli, root / "local", ports, "local", "correct")
        reject(config, root / "foreign/n1/state_db", "failed to open state_db")
        reject(config, root / "local/n2/state_db", "failed to open state_db")
        reject(config, root / "diverged/n1/state_db", "prefix mismatch")

        # Simulate a missing volume and an empty replacement at the same path.
        for node in ("1", "2"):
            cmd = [server, "--config", config, "--node", node]
            path = config.parent / ("n" + node)
            for flags in (["--init"], ["--init", "--checkpoint-only"]):
                result = subprocess.run(cmd + flags, timeout=6, capture_output=True)
                assert result.returncode == (1 if len(flags) == 1 else 2), result
            path.rename(root / ("offline" + node))
            assert subprocess.run(cmd, timeout=6).returncode == 1
            assert not path.exists()
            path.mkdir()
            assert subprocess.run(cmd, timeout=6).returncode == 1
            assert not list(path.iterdir())
