"""Reopen in a new process at each snapshot publication boundary."""
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def run(root, mode, index, cut=0):
    return subprocess.run([sys.argv[1], root, mode, str(index), str(cut)], timeout=10).returncode


with tempfile.TemporaryDirectory(prefix="skv-publish-") as tmp:
    base = Path(tmp) / "base"
    base.mkdir()
    assert run(base, "init", 1) == 0
    stale = Path(tmp) / "stale"
    shutil.copytree(base, stale)
    shutil.copyfile(stale / "snapshots/MANIFEST", stale / "previous")
    assert run(stale, "stale", 2) == 0
    assert run(stale, "check", 1) == 0
    for old in (0, 1):
        for mode in ("crash", "error"):
            outcomes = set()
            for cut in range(1, 128):
                root = Path(tmp) / f"{old}-{mode}-{cut}"
                if old:
                    shutil.copytree(base, root)
                else:
                    root.mkdir()
                    shutil.copytree(base / "state_db", root / "state_db")
                code = run(root, mode, 2, cut)
                assert code in (0, 40, 41), (old, mode, cut, code)
                expected = old if code == 40 else 2
                assert run(root, "check", expected) == 0, (old, mode, cut, expected)
                if code == 0:
                    break
                outcomes.add(code)
            assert code == 0 and cut >= 9 and outcomes == {40, 41}, (mode, cut, outcomes)
            print(f"previous={old} mode={mode} boundaries={cut - 1}")
