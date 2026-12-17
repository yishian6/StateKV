"""Use separate processes so verification cannot read the writer's cache."""
import socket
import subprocess
import sys
import tempfile


def run(*args):
    subprocess.run([sys.argv[1], *args], check=True, timeout=18)


with tempfile.TemporaryDirectory(prefix="statekv-m0-") as directory:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    if len(sys.argv) == 3 and sys.argv[2] == "raft":
        run(str(port))
        sys.exit(0)
    run("write", directory, str(port))
    run("reopen", directory)
