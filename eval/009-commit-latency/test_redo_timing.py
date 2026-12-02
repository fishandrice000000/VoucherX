"""不提供 JDBC 慢窗，仅凭目录、双 cookie 和库存，在固定搜索区间内识别数据库事件。"""

from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from redo_timing import compare, measure, NS


class RedoTimingTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.device = os.makedev(8, 16)
        self.window = {"run_id": "r", "round": "half", "steady_start_ns": 0, "lease_steady_start_ns": 0}
        proc = {"host_tid": 8, "container_tid": 1, "distro_tid": 42, "comm": "mysqld", "start_ticks": 3}
        self.meta = {"run": "r", "round": "half", "status": "complete", "steady_start_ns": 0, "process_pid": 42,
                     "boot_id": "b", "device": "8:16", "map_before": [proc], "map_after": [proc],
                     "clock": [{"mono_ns": s * NS, "wall_before_ns": s * NS - 100, "wall_after_ns": s * NS + 100}
                               for s in (115, 145)],
                     "redo_samples": [{"started_mono_ns": s * NS, "finished_mono_ns": s * NS + 10, "files": {}}
                                     for s in (114, 146)]}
        identity = {"pid": 42, "comm": "mysqld", "start_ticks": "3", "boot_id": "b"}
        self.dirs = [{"identity": identity, "started_mono_ns": s * NS, "finished_mono_ns": s * NS + 10,
                      "directories": {"/var/lib/mysql/#innodb_redo": {"ino": 88, "dev": self.device}}} for s in (114, 146)]
        self.watch = [{"type": "setup", "pid": 42, "boot_id": "b", "dev": self.device, "ino": 88, "mono_ns": 114*NS}]
        self.cookie = 0

    def recycle(self, began, number):
        old = f"#ib_redo{number}"
        mid = old + "_tmp"
        new = f"#ib_redo{number + 100}_tmp"
        data = {"ino": number, "dev": self.device, "size": 1}
        self.meta["redo_samples"][0]["files"][old] = data
        self.meta["redo_samples"][1]["files"][new] = dict(data)
        for start, (src, dst) in enumerate(((old, mid), (mid, new))):
            self.cookie += 1
            lo = int(began*NS) + start * 10**7
            for mask, name in ((64, src), (128, dst)):
                self.watch.append({"type": "event", "wd": 1, "mask": mask, "cookie": self.cookie, "name": name,
                                   "prior_poll_mono_ns": lo, "read_mono_ns": lo + 10**6})

    def run_measure(self, from_s=115):
        (self.work / "mysql-chain-os.json").write_text(json.dumps(self.meta))
        renames = [*self.watch, {"type": "complete", "mono_ns": max(146, from_s + 31)*NS}]
        for name, rows in (("directories", self.dirs), ("renames", renames)):
            (self.work / f"mysql-redo-{name}.jsonl").write_text("\n".join(map(json.dumps, rows)) + "\n")
        return measure(self.work, self.window, [n / 5 for n in range(-50, 800)], from_s=from_s)

    def test_first_rename_is_measured_independently_with_error_bounds(self):
        self.recycle(130, 20)
        self.recycle(130.3, 21)
        doc = self.run_measure()
        self.assertEqual((doc["decision"], doc["recovered_inodes"]), ("measured", 2))
        self.assertEqual(doc["first_rename_epoch_ns"], [130*NS - 100, 130*NS + 10**6 + 100])
        self.assertEqual(doc["cumulative_actual_claims"], [700, 701])
        self.assertEqual(doc["batch"][1]["cookies"], [3, 4])
        self.dirs[-1]["directories"]["/var/lib/mysql/#innodb_redo"]["ino"] = 99
        self.assertEqual(self.run_measure()["decision"], "unresolved")

    def test_second_pair_searches_the_same_later_window_for_both_arms(self):
        self.recycle(149, 20)
        self.recycle(149.3, 21)
        self.assertEqual(self.run_measure()["decision"], "unresolved")
        self.assertEqual(self.run_measure(124)["decision"], "unresolved")
        for r in (self.dirs[-1], self.meta["redo_samples"][-1]):
            r.update(started_mono_ns=155*NS, finished_mono_ns=155*NS + 10)
        self.meta["clock"][-1] = {"mono_ns": 154*NS, "wall_before_ns": 154*NS-100, "wall_after_ns": 154*NS+100}
        self.meta.update(scheduled_start_epoch_ns=124*NS, scheduled_duration_s=30)
        doc = self.run_measure(124)
        self.assertEqual((doc["decision"], doc["search_steady_s"]), ("measured", [124, 154]))

    def test_distinct_cohorts_and_partial_or_overwritten_evidence_never_pick_a_peak(self):
        self.recycle(126, 20)
        self.recycle(126.3, 21)
        self.recycle(137, 22)
        self.recycle(137.3, 23)
        self.assertIn("2 批", self.run_measure()["reason"])
        self.watch[-1]["cookie"] += 1
        self.assertIn("未配对", self.run_measure()["reason"])
        self.watch[-1]["mask"] = 0x4000
        self.assertIn("溢出", self.run_measure()["reason"])

    def test_reject_truncation_and_cross_identity_alias(self):
        self.recycle(115.1, 20)
        self.recycle(115.3, 21)
        self.assertIn("截断", self.run_measure()["reason"])
        self.meta["redo_samples"][-1]["files"]["#ib_redo121_tmp"]["ino"] = 99
        self.assertIn("inode", self.run_measure()["reason"])

    def test_decision_requires_entire_uncertainty_band_and_separated_predictions(self):
        a = {"decision": "measured", "first_rename_steady_s": [130, 130.02], "cumulative_actual_claims": [100, 101]}
        b = deepcopy(a)
        sent = [40 + i for i in range(160)]
        for times, conclusion in (([139, 139.1], "supports_cumulative_count"),
                                  ([130, 130.01], "supports_elapsed_time"), ([132, 135], "inconclusive")):
            b["first_rename_steady_s"] = times
            self.assertEqual(compare(a, b, sent, 3)["decision"], conclusion)
        self.assertEqual(compare(a, {"decision": "unresolved"}, sent, 3)["decision"], "inconclusive")


if __name__ == "__main__":
    unittest.main()
