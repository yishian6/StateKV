"""Offline checks for the Leader event join. Run with python3 tests/bench/test_write_trace.py."""
import json
import tempfile
import unittest
from pathlib import Path

from write_trace import EVENT, analyze


class ApplyTimingTest(unittest.TestCase):
    def run_trace(self, ack=9, read=(15, 19, 21), legacy=False):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "trace"
            out.mkdir()
            for name, data in (
                ("sync", dict(start_us=1, end_us=30, initial_leader=1)),
                ("snapshot", dict(elections=0, snapshots=[])),
                ("summary", dict(failed=0, unknown=0)),
            ):
                (out / f"{name}.json").write_text(json.dumps(data))
            rows = [(1, "Q", 7, 1), (2, "T", 7), (3, "W", 5, 7),
                    (4, "D", 5), (5, "B", 5), (6, "L", 5), (ack, "A", 5),
                    (10, "E", 4), (22, "I", 5), (23, "K", 5), (24, "V", 5),
                    (25, "E", 5), (26, "F", 7)]
            if not legacy:
                rows.append((12, "C", 4))
                rows.extend((21, kind, 5, us * 1000) for kind, us in zip("XYZ", read))
            with (root / "trace-1.events").open("wb") as f:
                for us, kind, key, *value in sorted(rows):
                    f.write(EVENT.pack(us * 1000, key, value[0] if value else 0, kind.encode(), 1))
            analyze(out)
            data = json.loads((out / "stages.json").read_text())
            return {key: value["mean"] for key, value in data["steady"].items()}

    def test_backlog_and_lock(self):
        s = self.run_trace()
        self.assertEqual([s[k] for k in ("observed_pending_before", "prior_apply_wait",
                                        "after_prior_apply", "ack_to_apply")], [1, 1, 12, 13])
        self.assertEqual([s[k] for k in ("previous_tail", "next_fetch", "entry_lock",
                                        "entry_read", "decode_dispatch", "apply_gap",
                                        "apply_cycle")], [2, 3, 4, 2, 1, 12, 15])

    def test_idle_legacy(self):
        s = self.run_trace(ack=14, legacy=True)
        self.assertEqual(s["prior_apply_wait"], 0)
        self.assertEqual(s["after_prior_apply"], 8)
        self.assertEqual(s["observed_pending_before"], 0)
        self.assertNotIn("entry_lock", s)

    def test_reject_bad_read(self):
        with self.assertRaisesRegex(ValueError, "invalid apply read"):
            self.run_trace(read=(15, 14, 21))


if __name__ == "__main__":
    unittest.main()
