import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from provenance import BUILD_FILES, check_build, complete, fingerprint, stable_rounds
from report import report
from run import Cluster, save


class BenchGuards(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_comparison_output_without_success(self):
        name = "fault-1-1"
        out = self.root/name
        out.mkdir()
        hashes = {"statekv-server": "test"}
        save(self.root/"environment.json", {"sha256": hashes, "smoke": False})
        (self.root/"prefill").mkdir()
        save(self.root/"prefill/summary.json", {"completed_ok": 100000})
        save(out/"summary.json", {"completed_ok": 1})
        (out/"replicas.txt").write_text("".join(f"n{i} applied=123\n" for i in (1,2,3)))
        (self.root/"progress.csv").write_text((name+",1,123,123,123\n")*4)
        cluster = Cluster.__new__(Cluster)
        save(out/"config.json", {"workload": "fault", "clients": "1"})
        cluster.stable = stable_rounds(self.root)
        cluster.root, cluster.hashes = self.root, hashes
        with self.assertRaisesRegex(RuntimeError, "incomplete round"):
            cluster.run(name, "fault", 1)
        with self.assertRaisesRegex(RuntimeError, "incomplete round"):
            report(self.root)
        complete(out, hashes)
        cluster.run(name, "fault", 1)
        save(out/"config.json", {"workload": "put", "clients": "1"})
        with self.assertRaisesRegex(RuntimeError, "workload mismatch"):
            cluster.run(name, "fault", 1)
        complete(out, {"statekv-server": "different"})
        with self.assertRaisesRegex(RuntimeError, "build mismatch"):
            cluster.run(name, "fault", 1)

    def test_unstable_progress(self):
        log = self.root/"progress.csv"
        log.write_text("put-1-1,1,10,10,10\n"*3 + "put-1-1,2,11,11,11\n")
        self.assertEqual(stable_rounds(self.root), set())
        with log.open("a") as f:
            f.write("put-1-1,3,11,11,11\n")
        self.assertEqual(stable_rounds(self.root), {"put-1-1"})

    def test_changed_build(self):
        for name in BUILD_FILES:
            path = self.root/name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("original")
        hashes = fingerprint(self.root)
        check_build(self.root, hashes)
        with self.assertRaises(RuntimeError):
            check_build(self.root, None)
        (self.root/"statekv-server").write_text("changed")
        with self.assertRaises(RuntimeError):
            check_build(self.root, hashes)

    def test_leader_changed(self):
        cluster = Cluster.__new__(Cluster)
        victim = Mock()
        cluster.nodes = {1: victim}
        cluster.probe = Mock(return_value="KV_STATUS_NOT_LEADER")
        with self.assertRaises(RuntimeError):
            cluster.kill_primary(1)
        victim.kill.assert_not_called()
        cluster.probe.return_value = "KV_STATUS_OK"
        victim.wait.return_value = -9
        cluster.kill_primary(1)
        victim.kill.assert_called_once()
        self.assertFalse(cluster.nodes)


if __name__ == "__main__":
    unittest.main()
