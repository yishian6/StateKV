import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from local import compare
from provenance import BUILD_FILES, check_build, check_round, complete, fingerprint, round_plan, stable_rounds
from report import report
from run import Cluster, host_wait_counters, save


class BenchGuards(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    @patch("run.os.sched_getaffinity", return_value={1})
    def test_host_counters_filter_cpus_and_allow_missing_psi(self, _affinity):
        (self.root/"stat").write_text("cpu0 2 0 1 0 0 0 0 0\ncpu1 1 2 3 4 5 6 7 8 9 0\n")
        self.assertEqual(host_wait_counters(self.root), {
            "cpu_ticks": {"cpu1": list(range(1, 9))}, "pressure_us": {}})
        (self.root/"pressure").mkdir()
        (self.root/"pressure/io").write_text(
            "some avg10=0.01 total=123\nfull avg10=0.00 total=4\n")
        self.assertEqual(host_wait_counters(self.root)["pressure_us"],
                         {"io_some": 123, "io_full": 4})

    def test_local_delta_preserves_direction_and_zero_baseline(self):
        data = {"apply-8": {"qps": 120, "batch_p99_us": 75, "sync_us_per_op": 1}}
        old = {"apply-8": {"qps": 100, "batch_p99_us": 100, "sync_us_per_op": 0}}
        report = compare(data, old)
        self.assertIn("+20.00%", report)
        self.assertIn("-25.00%", report)
        self.assertIn("|sync_us_per_op|0|1.00|—|", report)
        self.assertNotIn("%", compare(data, None))
        with self.assertRaises(ValueError):
            compare(data, {"wal-1": {}})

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

    def test_round_plans(self):
        full = round_plan()
        self.assertEqual(len({name for name, _, _ in full}), 26)
        self.assertEqual(sum(op == "fault" for _, op, _ in full), 5)
        self.assertEqual([name for name, _, _ in round_plan(smoke=True)],
                         ["mixed-8-1", "fault-1-1"])
        self.assertEqual(round_plan(put32=True),
                         [("put-32-1", "put", 32), ("put-32-2", "put", 32)])
        with self.assertRaises(ValueError):
            round_plan(True, True)

    def test_steady_replica_evidence(self):
        out = self.root/"put-32-1"
        out.mkdir()
        hashes = {"statekv-server": "test"}
        complete(out, hashes)
        save(out/"summary.json", {})
        save(out/"config.json", {"workload": "put", "clients": "32"})
        with self.assertRaisesRegex(RuntimeError, "incomplete round"):
            check_round(out, hashes, {out.name})
        self.assertIsNone(check_round(out, hashes, {out.name}, require_replicas=False))
        (out/"replicas.txt").write_text("n1 applied=1\nn2 applied=1\nn3 applied=2\n")
        with self.assertRaisesRegex(RuntimeError, "replica mismatch"):
            check_round(out, hashes, {out.name})
        (out/"replicas.txt").write_text("n1 applied=2\nn2 applied=2\nn3 applied=2\n")
        self.assertEqual(check_round(out, hashes, {out.name}), 2)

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
