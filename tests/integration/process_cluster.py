"""Exercise actual CLI, snapshots and leader crash using isolated loopback ports."""
import re
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def config(directory):
    held = []
    try:
        for _ in range(6):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            held.append(sock)
        ports = [sock.getsockname()[1] for sock in held]
        path = directory / "cluster.textproto"
        text = 'data_root: "storage"\nsnapshot_entries: 4\n'
        for i in range(3):
            text += (f'members {{ id: {i+1} address: "127.0.0.1" '
                     f'client_port: {ports[i]} raft_port: {ports[i+3]} }}\n')
        path.write_text(text)
        return path
    finally:
        for sock in held:
            sock.close()


def run(root, server, cli):
    path = config(root)
    nodes = {}

    def launch(node):
        with (root / f"{node}.log").open("ab") as log:
            nodes[node] = subprocess.Popen([server, "--config", path, "--node", str(node)],
                                           stdout=log, stderr=subprocess.STDOUT)

    def invoke(node, *args):
        result = subprocess.run([cli, "--config", path, "--node", str(node), *args],
                                capture_output=True, text=True, timeout=7)
        if result.returncode not in (0, 3):
            raise RuntimeError(f"{node} {args}: {result.stderr}")
        return result.stdout.strip()

    def expect(node, status, *args):
        output = invoke(node, *args)
        if not output.startswith("KV_STATUS_" + status + " "):
            raise RuntimeError(f"{node} {args}: {output}")
        print(output, flush=True)
        return output

    def leader():
        end = time.monotonic() + 12
        while time.monotonic() < end:
            for node, process in nodes.items():
                if process.poll() is not None:
                    raise RuntimeError(f"node {node} unexpectedly exited")
                result = invoke(node, "get", "probe")
                if result.startswith("KV_STATUS_NOT_FOUND "):
                    return node
            time.sleep(0.05)
        raise RuntimeError("election timed out")

    try:
        for node in (1, 2, 3):
            launch(node)
        first = leader()
        put = ["--client-id", "writer", "--request-id", "1", "put", "key", "before"]
        written = expect(first, "OK", *put)
        revision = re.search(r"revision=(\d+)", written).group(1)
        expect(first, "CONFLICT", "cas", "key", "0", "bad")
        expect(first, "OK", "cas", "key", revision, "confirmed")
        print(f"SIGKILL leader={first}", flush=True)
        victim = nodes.pop(first)
        victim.kill()
        if victim.wait(timeout=5) != -9:
            raise RuntimeError("expected SIGKILL")
        second = leader()
        if 'value="confirmed"' not in expect(second, "OK", "get", "key"):
            raise RuntimeError("confirmed write lost")
        retry = expect(second, "OK", *put)
        if f"revision={revision}" != retry.split()[-1]:
            raise RuntimeError("retry did not preserve original result")
        after = expect(second, "OK", "put", "key", "after")
        target = int(re.search(r"revision=(\d+)", after).group(1))
        follower_dir = root / "storage" / f"node{first}"

        def snapshot_index():
            # Observe only the published generation. A concurrent publication
            # may unlink the previous generation between these two opens.
            manifest = (follower_dir / "manifest").read_bytes()
            generation = struct.unpack_from("<Q", manifest, 8)[0]
            if not generation:
                return 0
            try:
                with (follower_dir / f"snapshot.{generation}").open("rb") as snapshot:
                    return struct.unpack_from("<Q", snapshot.read(24), 16)[0]
            except FileNotFoundError:
                return 0

        launch(first)
        current = second
        end = time.monotonic() + 12
        while time.monotonic() < end:
            if nodes[first].poll() is not None:
                raise RuntimeError("restarted process exited")
            result = invoke(current, "get", "key")
            if result.startswith(("KV_STATUS_NOT_LEADER ", "KV_STATUS_TIMEOUT ")):
                # Rejoining peers can start a higher term before TCP reconnects.
                current = leader()
                continue
            if not result.startswith("KV_STATUS_OK ") or 'value="after"' not in result:
                raise RuntimeError(f"unexpected read after restart: {result}")
            applied = snapshot_index()
            if applied >= target:
                print(f"recovered node={first} snapshot={applied} target={target}", flush=True)
                break
            time.sleep(0.05)
        else:
            raise RuntimeError("restarted node did not snapshot the confirmed write")
        follower = next(i for i in nodes if i != current)
        if f"leader_hint={current}" not in expect(follower, "NOT_LEADER", "get", "key"):
            raise RuntimeError("incorrect leader hint")
        expect(current, "OK", "delete", "key")
        expect(current, "NOT_FOUND", "get", "key")
    finally:
        for child in nodes.values():
            if child.poll() is None:
                child.terminate()
        failed = []
        for node, child in nodes.items():
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
            log = (root / f"{node}.log").read_text()
            if child.returncode or "runtime error:" in log or "Sanitizer:" in log:
                failed.append(log)
        if failed:
            raise RuntimeError("\n".join(failed))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="statekv-process-") as temp:
        run(Path(temp), *sys.argv[1:])
