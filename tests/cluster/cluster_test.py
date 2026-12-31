"""Three-process M3 smoke test: configurable nodes, leader routing, CAS and failover."""

import re
import select
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def write_config(directory, ports):
    path = directory / "cluster.textproto"
    lines = [
        'cluster_id: "statekv-test"',
        "bootstrap_node_id: 1",
    ]
    for index in range(3):
        lines.append(
            f'nodes {{ id: {index + 1} host: "127.0.0.1" '
            f"client_port: {ports[index]} raft_port: {ports[index + 3]} "
            f'data_dir: "n{index + 1}" }}'
        )
    path.write_text("\n".join(lines) + "\n")
    return path


def free_ports():
    held = []
    try:
        for _ in range(6):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            held.append(sock)
        return [sock.getsockname()[1] for sock in held]
    finally:
        for sock in held:
            sock.close()


def wait_tcp(port, processes, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for node, process in processes.items():
            if process.poll() is not None:
                raise RuntimeError(f"node {node} exited during startup")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} did not open in {timeout}s")


def drop_reply(cli, config_path, ports, leader, args):
    directory = config_path.parent
    # A direct CLI call cannot reroute. Relay only client -> leader, then
    # close both sockets at the first response byte without forwarding it.
    with socket.socket() as proxy:
        proxy.bind(("127.0.0.1", 0))
        proxy.listen(1)
        proxy.settimeout(5)
        target = ports[leader - 1]
        alternate = directory / "proxy.textproto"
        alternate.write_text(config_path.read_text().replace(
            f"client_port: {target} ", f"client_port: {proxy.getsockname()[1]} "))
        with subprocess.Popen(
            [cli, "--config", str(alternate), "--node", str(leader),
             "--direct", *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True,
        ) as client:
            incoming, _ = proxy.accept()
            with incoming, socket.create_connection(("127.0.0.1", target), 5) as upstream:
                while True:
                    readable, _, _ = select.select([incoming, upstream], [], [], 5)
                    if upstream in readable:
                        assert upstream.recv(1), "leader closed without a response"
                        break
                    if incoming not in readable:
                        raise RuntimeError("no response at proxy")
                    data = incoming.recv(65536)
                    assert data, "client closed before reply"
                    upstream.sendall(data)
            out, err = client.communicate(timeout=5)
            assert client.returncode == 1 and not out and "request failed" in err, (out, err)

def run(server, cli, directory, mode=None):
    ports = free_ports()
    config_path = write_config(directory, ports)
    nodes = {}
    server_flags = {"--group-commit": ["--baseline", "--group-commit"],
                    "--baseline": ["--baseline"]}.get(mode, [])

    def launch(node, init=False):
        log_path = directory / f"node{node}.log"
        with log_path.open("ab") as log:
            return subprocess.Popen(
                [server, *server_flags, "--config", str(config_path), "--node", str(node)]
                + (["--init"] if init else []),
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def invoke(node, *args, direct=False, timeout=12):
        command = [cli, "--config", str(config_path), "--node", str(node)]
        if direct:
            command.append("--direct")
        command.extend(args)
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout
        )
        if result.returncode not in (0, 3):
            raise RuntimeError(
                f"cli node {node} {args} failed ({result.returncode}): {result.stderr.strip()}"
            )
        return result.stdout.strip()

    def status(output):
        return output.split()[0]

    def revision(output):
        match = re.search(r"revision=(\d+)", output)
        if not match:
            raise RuntimeError(f"missing revision: {output}")
        return int(match.group(1))

    def find_leader(alive, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for node in alive:
                process = nodes[node]
                if process.poll() is not None:
                    raise RuntimeError(f"alive node {node} exited")
                output = invoke(node, "get", "probe", direct=True)
                if status(output) in ("KV_STATUS_NOT_FOUND", "KV_STATUS_OK"):
                    return node
            time.sleep(0.05)
        raise RuntimeError("leader election timed out")

    try:
        # Start followers first so the bootstrap node can add them immediately.
        for node in (2, 3):
            nodes[node] = launch(node, init=True)
            wait_tcp(ports[node + 2], {node: nodes[node]}, 20)
        nodes[1] = launch(1, init=True)

        for node in (1, 2, 3):
            wait_tcp(ports[node - 1], nodes, 45)

        leader = find_leader([1, 2, 3])
        follower = next(node for node in (1, 2, 3) if node != leader)
        deadline = time.monotonic() + 10
        while True:
            hint = invoke(follower, "get", "probe", direct=True)
            if status(hint) == "KV_STATUS_NOT_LEADER" and f"leader_hint={leader}" in hint:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"expected leader hint {leader}, got {hint}")
            time.sleep(0.05)
        print(f"leader={leader} follower={follower}", flush=True)

        for flags in ([], ["--client-id", "missing-id"],
                      ["--client-id", "negative", "--request-id", "-1"]):
            invalid = subprocess.run(
                [cli, "--config", str(config_path), "--node", str(leader), *flags,
                 "put", "invalid", "value"], capture_output=True, timeout=5)
            assert invalid.returncode == 2, invalid

        put = invoke(
            follower,
            "--client-id", "writer",
            "--request-id", "1",
            "put", "key", "before",
        )
        assert status(put) == "KV_STATUS_OK", put
        first_revision = revision(put)
        print(put, flush=True)

        # 两次成功写之间只有一次 Get。ReadIndex 不占用日志索引，基线日志读占一条。
        probe = invoke(follower, "get", "key")
        assert status(probe) == "KV_STATUS_OK" and revision(probe) == first_revision, probe
        cas = invoke(
            follower,
            "--client-id", "writer",
            "--request-id", "2",
            "cas", "key", str(first_revision), "confirmed",
        )
        assert status(cas) == "KV_STATUS_OK", cas
        confirmed_revision = revision(cas)
        delta = 1 if mode in (None, "--expect-read-index") else 2
        assert confirmed_revision == first_revision + delta, (put, probe, cas)
        print(cas, flush=True)

        retry = invoke(
            follower,
            "--client-id", "writer",
            "--request-id", "2",
            "cas", "key", str(first_revision), "confirmed",
        )
        assert status(retry) == "KV_STATUS_OK", retry
        assert revision(retry) == confirmed_revision, retry
        print(retry, flush=True)

        get = invoke(follower, "get", "key")
        assert status(get) == "KV_STATUS_OK" and 'value="confirmed"' in get, get
        assert revision(get) == confirmed_revision, get

        # Concurrent CAS from separate clients: exactly one may win.
        race = invoke(
            follower,
            "--client-id", "race-setup",
            "--request-id", "1",
            "put", "race", "base",
        )
        race_revision = revision(race)
        processes = []
        for index in range(5):
            processes.append(
                subprocess.Popen(
                    [
                        cli,
                        "--config", str(config_path),
                        "--node", str((1, 2, 3)[index % 3]),
                        "--client-id", f"racer-{index}",
                        "--request-id", "1",
                        "cas", "race", str(race_revision), f"value-{index}",
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
        race_outputs = []
        for process in processes:
            stdout, stderr = process.communicate(timeout=20)
            if process.returncode not in (0, 3):
                raise RuntimeError(f"racer failed: {stderr}")
            race_outputs.append(stdout.strip())
        winners = [out for out in race_outputs if status(out) == "KV_STATUS_OK"]
        conflicts = [out for out in race_outputs if status(out) == "KV_STATUS_CONFLICT"]
        assert len(winners) == 1 and len(conflicts) == 4, race_outputs
        print("concurrent CAS: one winner", flush=True)

        lost = ["--client-id", "lost", "--request-id", "1",
                "cas", "uncertain", "0", "committed"]
        drop_reply(cli, config_path, ports, leader, lost)

        # Kill the leader and verify the surviving two nodes continue.
        victim = nodes.pop(leader)
        victim.kill()
        if victim.wait(timeout=5) != -9:
            raise RuntimeError("expected SIGKILL for leader")
        # An existing identity must never be adopted by another cluster.
        wrong = directory / "wrong.textproto"
        wrong.write_text(config_path.read_text().replace("statekv-test", "wrong-cluster"))
        invalid = subprocess.run(
            [server, "--config", str(wrong), "--node", str(leader)],
            capture_output=True, text=True, timeout=10)
        # Recovery validates raft_meta identity before selecting the active business DB.
        assert invalid.returncode == 1 and "failed to recover raft_meta" in invalid.stderr, invalid
        assert "ready on" not in invalid.stdout, invalid
        root = directory / f"n{leader}"
        for name in ("raft_meta", "raft_wal", "state_db"):
            missing = root / name
            backup = root / "held"
            missing.rename(backup)
            try:
                rejected = subprocess.run(
                    [server, "--config", str(config_path), "--node", str(leader)],
                    capture_output=True, text=True, timeout=10)
                assert rejected.returncode == 1 and "incomplete node storage" in rejected.stderr
                assert not missing.exists()
            finally:
                backup.rename(missing)
        alive = sorted(nodes)
        new_leader = find_leader(alive)
        print(f"new leader={new_leader}", flush=True)

        # Read before retry so a successful first execution on retry cannot pass.
        before_retry = invoke(new_leader, "get", "uncertain")
        assert status(before_retry) == "KV_STATUS_OK" and 'value="committed"' in before_retry
        recovered = invoke(new_leader, *lost)
        assert status(recovered) == "KV_STATUS_OK", recovered
        assert revision(recovered) == revision(before_retry) > 0, (before_retry, recovered)
        print("lost response recovered:", recovered, flush=True)

        get = invoke(new_leader, "get", "key")
        assert status(get) == "KV_STATUS_OK" and 'value="confirmed"' in get, get
        assert revision(get) == confirmed_revision, get

        retry_after_failover = invoke(
            new_leader,
            "--client-id", "writer",
            "--request-id", "2",
            "cas", "key", str(first_revision), "confirmed",
        )
        assert status(retry_after_failover) == "KV_STATUS_OK", retry_after_failover
        assert revision(retry_after_failover) == confirmed_revision, retry_after_failover
        print(retry_after_failover, flush=True)

        conflict = invoke(
            new_leader,
            "--client-id", "writer",
            "--request-id", "3",
            "cas", "key", str(first_revision), "bad",
        )
        assert status(conflict) == "KV_STATUS_CONFLICT", conflict
        print(conflict, flush=True)

        peer = nodes.pop(next(node for node in alive if node != new_leader))
        peer.kill()
        if peer.wait(timeout=5) != -9:
            raise RuntimeError("expected SIGKILL for second node")
        for args in (["get", "key"], ["--client-id", "minority", "--request-id", "1",
                                      "put", "key", "unconfirmed"]):
            result = invoke(new_leader, "--timeout-ms", "5000", *args, direct=True)
            assert status(result) in {"KV_STATUS_TIMEOUT", "KV_STATUS_NOT_LEADER",
                                      "KV_STATUS_UNAVAILABLE"}, result
            assert nodes[new_leader].poll() is None
            print("minority rejected:", result, flush=True)

        # The original leader must reopen its data and join the remaining voter.
        nodes[leader] = launch(leader)
        wait_tcp(ports[leader - 1], nodes, 30)
        restored = find_leader(sorted(nodes))
        retry = invoke(restored, *lost)
        assert status(retry) == "KV_STATUS_OK" and revision(retry) == revision(recovered), retry
        replay = invoke(restored, "--client-id", "writer", "--request-id", "3",
                        "cas", "key", str(first_revision), "bad")
        assert status(replay) == "KV_STATUS_CONFLICT", replay
        print("restarted voter restored quorum and dedup:", retry, flush=True)
    finally:
        for child in nodes.values():
            if child.poll() is None:
                child.terminate()
        failed = []
        for node, child in nodes.items():
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
            if child.returncode != 0:
                failed.append(f"unexpected node {node} exit: {child.returncode}")
        for path in directory.glob("node*.log"):
            log = path.read_text()
            if failed or "AddressSanitizer" in log or "runtime error:" in log or "LeakSanitizer" in log:
                failed.append(log)
        if failed:
            raise RuntimeError("\n".join(failed))


if __name__ == "__main__":
    if sys.argv[3:] not in ([], ["--group-commit"], ["--baseline"], ["--expect-read-index"], ["--expect-log-read"]) or len(sys.argv) < 3:
        raise SystemExit("usage: cluster_test.py SERVER CLI [--group-commit|--baseline|--expect-read-index|--expect-log-read]")
    with tempfile.TemporaryDirectory(prefix="statekv-cluster-") as temp:
        run(sys.argv[1], sys.argv[2], Path(temp), sys.argv[3] if len(sys.argv) == 4 else None)
