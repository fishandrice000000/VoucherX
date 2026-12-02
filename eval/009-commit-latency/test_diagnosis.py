"""009-1 单轮诊断的窗口、配对来源、共同返回及历史缺口回归。"""

import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
import unittest

HERE = Path(__file__).resolve().parent
review = run_path(str(HERE / "diagnosis.py"))["review_diagnosis"]
fixture = run_path(str(HERE.parents[1] / "scripts/eval/test_commit_review.py"))
event, clock, lease, records = (fixture[key] for key in ("event", "clock", "lease", "records"))
ANCHOR, MS = fixture["OFFSET"], fixture["MS"]


class DiagnosisTest(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.folder = Path(scratch.name) / "attempt-A" / "report" / "diagnosis"
        self.folder.mkdir(parents=True)
        self.window = {
            "run_id": "attempt-A", "round": "diagnosis", "steady_start_ns": ANCHOR,
            "target": {
                "window_start_s": 0, "start_ns": ANCHOR, "end_ns": ANCHOR + 3_000 * MS,
                "cluster_start_ns": ANCHOR + 20 * MS, "cluster_end_ns": ANCHOR + 181 * MS,
                "sessions": 2,
            },
            "controls": {"before": None, "after": {"start_ns": ANCHOR + 300 * MS, "end_ns": ANCHOR + 500 * MS}},
        }
        self.write("steady-summary.json", {"round": "diagnosis", "start_at_epoch": "1800000000"})
        self.write("pool-lease-clock.json", {"steadyStartNs": ANCHOR})
        self.lease = lease((8, 20, 180), (9, 60, 181), (8, 350, 351))
        counts = self.lease["commitDetails"]["seconds"]["0"]
        counts["samples"][2]["slow"] = False
        counts["slow"] -= 1
        counts["slowRetained"] -= 1
        self.events = records(
            event(1, 8, 22, 100), event(1, 9, 62, 170), event(2, 8, 350.2, 350.9),
            event(3, 8, 23, 97, kind="stages", parent=1))
        self.events[0].update(run="attempt-A", round="diagnosis", grant_sql=False, wait_detail_min_ps=10**9)
        self.events[3].update(started_ns=ANCHOR + 500 * MS, finished_ns=ANCHOR + 510 * MS)

    def write(self, name, obj):
        (self.folder / name).write_text(json.dumps(obj))

    def diagnose(self):
        self.write("pool-leases.json", self.lease)
        (self.folder / "mysql-commits.jsonl").write_text("\n".join(map(json.dumps, self.events)))
        return review(self.folder, self.window)

    def test_paired_release_cohort_and_clock_bounds(self):
        result = self.diagnose()
        self.assertTrue(result["evidence_sufficient"])
        self.assertEqual(result["cluster_counts"]["eligible_paired_sessions"], [8, 9])
        self.assertEqual(result["cluster_counts"]["unique_candidates"], 2)
        self.assertEqual(result["cluster_completion_seconds_all_stages"][0]["slow_truncated"], 1)
        cohort = result["end_times"]["densest_jdbc_1ms"]
        self.assertEqual((cohort["sessions"], cohort["jdbc_end_span_ns"]), (2, MS))
        self.assertEqual(cohort["server_end_span_ns"], 70 * MS)
        self.assertEqual(result["end_times"]["densest_server_1ms"]["sessions"], 1)
        sample = result["samples"][0]
        self.assertEqual(sample["server_fraction"], 78 / 160)
        self.assertEqual(sample["before_statement_bounds_ns"], [1.8 * MS, 2.2 * MS])
        self.assertEqual(sample["after_statement_bounds_ns"], [79.8 * MS, 80.2 * MS])
        self.assertEqual(sample["server_end_epoch_bounds_ns"],
                         [ANCHOR + 100 * MS - 200_000, ANCHOR + 100 * MS + 200_000])
        self.assertEqual(sample["nested"][0]["event"], 3)
        self.assertEqual(sample["nested"][0]["duration_ns"], 74 * MS)
        self.assertEqual(result["controls"]["after"]["retained_by_status"], {"paired": 1})
        self.assertEqual(result["collection_intervals"][0]["collection_ns"], 10 * MS)
        self.assertEqual(result["collection_intervals"][0]["interval_ns"], 500 * MS)

    def test_cluster_last_return_and_later_overlapping_completion_have_separate_buckets(self):
        self.window["target"].update(cluster_start_ns=ANCHOR + 900 * MS, cluster_end_ns=ANCHOR + 1000 * MS)
        self.lease = lease((8, 900, 1000), (9, 955, 2001))
        rows = self.lease["commitDetails"]["seconds"]["0"]["samples"]
        self.lease["commitDetails"]["seconds"] = {
            str(index): {"total": 1, "slow": 1, "slowRetained": 1, "errors": 0, "samples": [row]}
            for index, row in enumerate(rows, 1)}
        self.events[2] = clock(2500)
        self.events[3].update(to_ps=2500 * MS * 1000, finished_ns=ANCHOR + 2510 * MS, started_ns=ANCHOR + 2500 * MS)
        self.events[3]["rows"][:4] = [event(1, 8, 902, 999), event(1, 9, 957, 1999)]
        result = self.diagnose()
        self.assertTrue(result["evidence_sufficient"])
        cluster = result["cluster_completion_seconds_all_stages"]
        actual = result["overlapping_samples_completion_seconds_all_stages"]
        self.assertEqual([row["second"] for row in cluster], [0, 1])
        self.assertEqual([row["second"] for row in actual], [1, 2])
        self.assertEqual(result["business_window_completions"]["all_stages_slow_bounds"], [2, 2])

    def test_truncated_edge_second_reports_bounds_for_actual_window(self):
        self.window["target"]["start_ns"] = ANCHOR + MS
        self.window["target"]["end_ns"] = ANCHOR + 181 * MS
        counts = self.diagnose()["business_window_completions"]
        self.assertEqual(counts, {"all_stages_slow_bounds": [1, 2], "all_stages_slow_retained": 1})

    def test_history_gaps_are_reported_at_their_layer(self):
        for row in self.events[3]["rows"]:
            if row["type"] == "coverage" and row["kind"] == "waits":
                row.update(rows=100, oldest_ps=5 * MS * 1000)
        result = self.diagnose()
        self.assertTrue(result["evidence_sufficient"])
        self.assertEqual(len(result["coverage"]["gaps"]["waits"]), 1)
        for row in self.events[3]["rows"]:
            if row["type"] == "coverage" and row["kind"] == "statements":
                row.update(rows=100, oldest_ps=5 * MS * 1000)
        result = self.diagnose()
        self.assertFalse(result["evidence_sufficient"])
        self.assertEqual(result["cluster_counts"]["by_status"], {"history_gap": 2})
        self.assertIn("cluster_statement_or_clock_gap", result["reasons"])

    def test_sequential_sessions_do_not_prove_overlapping_commits(self):
        self.lease["commitDetails"]["seconds"]["0"]["samples"][0]["endNs"] = ANCHOR + 105 * MS
        self.lease["commitDetails"]["seconds"]["0"]["samples"][1].update(
            startNs=ANCHOR + 105 * MS, endNs=ANCHOR + 191 * MS)
        self.events[3]["rows"][1]["start_ps"] = 106 * MS * 1000
        result = self.diagnose()
        self.assertFalse(result["evidence_sufficient"])
        self.assertEqual(result["cluster_counts"]["paired_sessions"], 2)
        self.assertIsNone(result["end_times"])

    def test_timing_contradictions_do_not_supply_a_decomposition(self):
        self.events[3]["rows"][0]["start_ps"] = 19 * MS * 1000
        self.events[3]["rows"][0]["end_ps"] = 181 * MS * 1000
        result = self.diagnose()
        self.assertFalse(result["evidence_sufficient"])
        sample = result["samples"][0]
        self.assertEqual(sample["status"], "timing_insufficient")
        self.assertNotIn("before_statement_bounds_ns", sample)
        self.assertNotIn("outside_statement_ns", sample)

    def test_wrong_run_and_anchor_prevent_cross_round_evidence(self):
        self.events[0]["run"] = "attempt-B"
        with self.assertRaisesRegex(ValueError, "MySQL"):
            self.diagnose()
        self.window["steady_start_ns"] += 1
        with self.assertRaisesRegex(ValueError, "诊断窗口"):
            self.diagnose()

    def test_no_target_does_not_substitute_another_commit(self):
        self.window["target"] = None
        result = self.diagnose()
        self.assertFalse(result["evidence_sufficient"])
        self.assertEqual(result["reasons"], ["target_not_reproduced"])

    def test_missing_target_does_not_hide_incomplete_capture(self):
        self.window["target"] = None
        self.events.pop()
        with self.assertRaisesRegex(ValueError, "采集未完成"):
            self.diagnose()


if __name__ == "__main__":
    unittest.main()
