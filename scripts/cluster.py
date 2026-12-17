"""Manage the three local processes. Never remove the WAL directories."""
import argparse
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def identity(pid):
    try:
        proc = Path("/proc") / str(pid)
        # Field 22 is the start time. The executable name can contain spaces.
        fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        if fields[0] == "Z":
            return None
        return fields[19], (proc / "cmdline").read_bytes().split(b"\0")[:-1]
    except (FileNotFoundError, ProcessLookupError):
        return None


def stop(record, command):
    if not record.exists():
        return
    pid, start = record.read_text().split()
    pid = int(pid)
    if pid <= 1:
        raise RuntimeError("invalid PID")
    original = identity(pid)
    if original and original[0] == start:
        if original[1] != [os.fsencode(arg) for arg in command]:
            raise RuntimeError(f"refusing to stop unmatched process {pid}")
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        end = time.monotonic() + 10
        while identity(pid) == original:
            if time.monotonic() >= end:
                raise RuntimeError(f"shutdown timeout: {pid}")
            time.sleep(0.05)
        print(f"stopped pid={pid}")
    record.unlink()


def manage(args):
    run = Path(args.run_dir).resolve()
    run.mkdir(parents=True, exist_ok=True)
    binary = Path(args.bin_dir).resolve() / "statekv-server"
    config = Path(args.config).resolve()
    started = []
    with (run / "cluster.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            for node in (1, 2, 3):
                command = [str(binary), "--config", str(config), "--node", str(node)]
                record = run / f"node{node}.pid"
                if args.action == "stop":
                    stop(record, command)
                    continue
                if record.exists():
                    pid, start = record.read_text().split()
                    current = identity(int(pid))
                    if current and current[0] == start:
                        if current[1] != [os.fsencode(arg) for arg in command]:
                            raise RuntimeError(f"run directory already in use: {run}")
                        print(f"running node={node} pid={pid}")
                        continue
                log = run / f"node{node}.log"
                with log.open("wb") as output:
                    child = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                             stdout=output, stderr=subprocess.STDOUT,
                                             start_new_session=True)
                started.append((child, record))
                end = time.monotonic() + 10
                while child.poll() is None and time.monotonic() < end:
                    if log.read_bytes().startswith(b"ready node="):
                        current = identity(child.pid)
                        if current:
                            record.write_text(f"{child.pid} {current[0]}\n")
                            print(f"started node={node} pid={child.pid} log={log}")
                            break
                    time.sleep(0.05)
                else:
                    raise RuntimeError(f"node {node} failed to start, check {log}")
        except (Exception, KeyboardInterrupt):
            for child, record in started:
                if child.poll() is None:
                    child.terminate()
                child.wait(timeout=10)
                record.unlink(missing_ok=True)
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["start", "stop"])
    parser.add_argument("--config", default="config/cluster.textproto")
    parser.add_argument("--bin-dir", default="build/debug-asan")
    parser.add_argument("--run-dir", default="data/run")
    try:
        manage(parser.parse_args())
    except (ValueError, OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        sys.exit(str(exc))
