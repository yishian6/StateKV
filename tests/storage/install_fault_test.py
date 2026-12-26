"""Verify both the first recovery and the next clean restart for each installation cut."""
from pathlib import Path
import subprocess
import sys
import tempfile

with tempfile.TemporaryDirectory(prefix="skv-install-") as tmp:
    for code, mode in enumerate(("staged", "intent", "wal", "manifest", "error", "complete"), 40):
        root = Path(tmp) / mode
        root.mkdir()
        args = [sys.argv[1], root]
        result = subprocess.run(args + [mode], timeout=15)
        if result.returncode != code:
            raise RuntimeError((mode, code, result.returncode))
        for _ in range(2):
            subprocess.run(args + ["old" if mode == "staged" else "new"], check=True, timeout=15)
        print(mode, "OK")
