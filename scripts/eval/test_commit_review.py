"""覆盖 JDBC 与 MySQL 提交配对的计时边界和证据缺失。"""

import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
import unittest


tool = run_path(str(Path(__file__).resolve().parents[2] / "eval/005-grant-latency/commit-review.py"))
review = tool["review"]
OFFSET = 1_800_000_000_000_000_000
MS = 1_000_000


def clock(ms):
    return {"type": "calibration", "start_ps": ms * MS * 1000, "end_ps": ms * MS * 1000,
            "sent_ns": OFFSET + ms * MS - 200_000, "received_ns": OFFSET + ms * MS + 200_000}


def event(event_id, session, start_ms, end_ms, *, kind="statements", parent=None, operation=None):
    return {"type": "event", "kind": kind, "thread": session + 100, "event": event_id,
            "session": session, "thread_name": "thread/sql/one_connection", "name": kind,
            "start_ps": int(start_ms * MS * 1000), "end_ps": int(end_ms * MS * 1000),
            "parent_type": "STATEMENT", "parent_event": parent, "operation": operation}


def records(*events, overwritten=False):
    coverage = [{"type": "coverage", "kind": kind, "rows": 100 if overwritten else 5,
                 "oldest_ps": 5 * MS * 1000} for kind in ("statements", "stages", "waits")]
    return [{"type": "setup", "rows": [dict(statements=100, stages=100, waits=100)]}, clock(0), clock(500),
            {"type": "batch", "from_ps": 0, "to_ps": 500 * MS * 1000, "rows": [*events, *coverage]},
            {"type": "complete"}]


def lease(*samples):
    rows = [{"ordinal": 1, "lease": number, "session": session, "startNs": OFFSET + start * MS,
             "endNs": OFFSET + end * MS, "slow": True, "succeeded": True, "stage": "GRANT_WRITE"}
            for number, (session, start, end) in enumerate(samples, 1)]
    return {"steadyStartNs": OFFSET, "commitDetails": {"slowThresholdNs": 80 * MS, "seconds": {
        "0": {"slow": len(rows) + 1, "slowRetained": len(rows), "total": len(rows) + 1, "errors": 0,
              "samples": rows}}}}


class CommitReviewTest(unittest.TestCase):
    def test_separate_sessions_concurrent_and_sequential(self):
        output = review(lease((8, 20, 150), (9, 21, 151), (8, 160, 260)),
                        records(event(1, 8, 22, 148), event(1, 9, 23, 149), event(3, 8, 162, 178),
                                event(2, 8, 25, 146, kind="stages", parent=1)))
        self.assertEqual(output["pair_counts"]["slow"], {"paired": 3})
        self.assertEqual(output["jdbc_counts"]["slow_truncated"], 1)
        self.assertEqual([row["server_ns"] for row in output["samples"]], [126 * MS, 126 * MS, 16 * MS])
        self.assertEqual(output["samples"][0]["nested"][0]["event"], 2)
        self.assertEqual(output["samples"][2]["outside_statement_ns"], 84 * MS)

    def test_ambiguous_candidate_and_record_reuse(self):
        output = review(lease((8, 20, 150), (9, 20, 150), (9, 20, 151)),
                        records(event(1, 8, 22, 50), event(2, 8, 51, 120), event(1, 9, 21, 149)))
        self.assertEqual(output["pair_counts"]["slow"], {"ambiguous": 3})

    def test_history_overwrite_and_clock_gap(self):
        sample = lease((8, 20, 150))
        event_rows = records(event(1, 8, 22, 148), overwritten=True)
        self.assertEqual(review(sample, event_rows)["samples"][0]["status"], "history_gap")
        event_rows = records(event(1, 8, 22, 148))
        event_rows[2]["sent_ns"] += 10 * MS
        event_rows[2]["received_ns"] += 10 * MS
        self.assertEqual(review(sample, event_rows)["samples"][0]["status"], "clock_gap")
        event_rows = records(event(1, 8, 22, 148))
        for marker in event_rows[1:3]:
            marker["sent_ns"] -= 4 * MS
            marker["received_ns"] += 4 * MS
        self.assertEqual(review(sample, event_rows)["samples"][0]["status"], "clock_gap")

    def test_wait_clock_uses_its_own_origin_for_coverage_and_background_overlap(self):
        lag = 870 * MS * 1000
        sync = event(5, 2, 900, 990, kind="waits", operation="sync")
        sync.update(session=None, thread_name="thread/innodb/log_writer_thread")
        capture = records(event(1, 8, 22, 148), sync)
        legacy = review(lease((8, 20, 150)), capture)
        self.assertEqual(legacy["background_sync_timebase"], "legacy_wait_clock_unavailable")
        self.assertEqual(legacy["samples"][0]["overlapping_background_sync"], [])
        capture[0]["wait_clock"] = "sleep_condition"
        for i, marker in enumerate(capture[1:3], 1):
            end_ps = marker["end_ps"] + lag
            marker.update(thread=70, event=i * 10,
                          wait={"name": "wait/synch/cond/sql/Item_func_sleep::cond", "thread": 70,
                                "event": i * 10 + 1, "start_ps": end_ps - 1000, "end_ps": end_ps,
                                "sent_ns": marker["sent_ns"], "received_ns": marker["received_ns"]})
        capture[3].update(wait_from_ps=lag, wait_to_ps=lag + 500 * MS * 1000)
        waits_coverage = next(r for r in capture[3]["rows"] if r["type"] == "coverage" and r["kind"] == "waits")
        waits_coverage.update(rows=100, oldest_ps=lag - 1)
        fixed = review(lease((8, 20, 150)), capture)
        self.assertEqual(fixed["coverage_gaps"], [])
        self.assertEqual(fixed["background_sync_timebase"], "calibrated_wait")
        overlap, = fixed["samples"][0]["overlapping_background_sync"]
        self.assertEqual(overlap["start_bounds_ns"], [OFFSET + 30 * MS - 200_000, OFFSET + 30 * MS + 200_000])
        waits_coverage["oldest_ps"] = lag + 1
        self.assertEqual(review(lease((8, 20, 150)), capture)["coverage_gaps"][0]["wait_from_ps"], lag)
        capture[3]["wait_from_ps"] = capture[3]["from_ps"]
        with self.assertRaisesRegex(ValueError, "WAIT 批次水位"):
            review(lease((8, 20, 150)), capture)

    def test_incomplete_capture_rejected(self):
        with self.assertRaisesRegex(ValueError, "未完成"):
            review(lease((8, 20, 150)), records(event(1, 8, 22, 148))[:-1])

    def test_unique_candidate_with_inconsistent_timing_keeps_raw_measurements(self):
        for start, end, reason in ((19, 151, "server_longer_than_jdbc"),
                                   (150.5, 151.5, "server_interval_outside_jdbc")):
            with self.subTest(start=start, end=end):
                output = review(lease((8, 20, 150)), records(event(1, 8, start, end)))
                row = output["samples"][0]
                self.assertEqual(row["candidate_status"], "unique")
                self.assertEqual(row["status"], "timing_insufficient")
                self.assertEqual(row["timing_reason"], reason)
                self.assertEqual(row["jdbc_ns"], 130 * MS)
                self.assertEqual(row["server_ns"], (end - start) * MS)
                self.assertNotIn("outside_statement_ns", row)
                self.assertEqual(output["pair_counts"]["slow"], {"timing_insufficient": 1})
                self.assertEqual(output["paired_by_stage"], {})

    def test_same_named_round_requires_run_and_exact_start(self):
        with TemporaryDirectory() as working:
            folder = Path(working) / "run-a" / "report" / "mix-100-r1-c16"
            folder.mkdir(parents=True)
            start = OFFSET + 123_456_789
            (folder / "steady-summary.json").write_text(json.dumps({"start_at_epoch": "1800000000.123456789"}))
            correct = {"round": folder.name, "run_id": "run-a", "steady_start_ns": start}
            select = tool["select_timeline"]
            self.assertIs(select(folder, {"rounds": [correct]}), correct)
            with self.assertRaisesRegex(ValueError, "运行标识不一致"):
                select(folder, {"rounds": [{**correct, "run_id": "run-b"}]})
            with self.assertRaisesRegex(ValueError, "稳态起始时间不一致"):
                select(folder, {"rounds": [{**correct, "steady_start_ns": start + 1}]})
            with self.assertRaisesRegex(ValueError, "请从本轮归档重新生成"):
                select(folder, {"rounds": [{"round": folder.name}]})
