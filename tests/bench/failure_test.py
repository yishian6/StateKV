"""Hold three ports without serving requests, then exercise total deadlines."""
import csv
import json
import socket
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

with ExitStack() as resources:
    ports = [resources.enter_context(socket.socket()) for _ in range(3)]
    for s in ports:
        s.bind(("127.0.0.1", 0))
    addresses = ",".join(f"127.0.0.1:{s.getsockname()[1]}" for s in ports)
    root = Path(resources.enter_context(tempfile.TemporaryDirectory()))
    for mode in ("refused", "timeout"):
        if mode == "timeout":
            for s in ports:
                s.listen(64)
        out = root / mode
        subprocess.run([sys.argv[1], f"--nodes={addresses}", "--duration-sec=1", "--warmup-sec=0",
                        "--deadline-ms=80", "--max-retries=2", "--pause-us=10000",
                        f"--output={out}"], timeout=10, check=True)
        summary = json.loads((out/"summary.json").read_text())
        assert summary["started"] > 0 and summary["completed_ok"] == 0, summary
        assert summary["started"] == summary["failed"] == summary["unknown"], summary
        assert summary["put_all"]["count"] == summary["started"], summary
        assert summary["put_ok"]["count"] == 0
        with (out/"timeline.csv").open() as f:
            row = next(csv.DictReader(f))
        if mode == "timeout":
            assert int(row["timeout"]) > 0, row
        else:
            assert int(row["retries"]) > 0, row
        attempts = {}
        for line in (out/"errors.jsonl").read_text().splitlines():
            event = json.loads(line)
            identity = event["client"], event["request"]
            assert event["attempt"] <= 2 and identity[1] == 1
            assert attempts.setdefault(identity, event["key"]) == event["key"]
        assert len(attempts) == summary["started"]
