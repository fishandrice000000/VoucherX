"""发券 SQL 与嵌套驱动调用的离线归因边界。"""
import unittest
from pathlib import Path
from runpy import run_path

review = run_path(str(Path(__file__).resolve().parents[2]/"eval/005-grant-latency/sql-review.py"))


def part(op, event, start, end):
    return {"op": op, "status": "paired",
            "server": {"thread": 6, "event": event, "start_ps": start*1000, "end_ps": end*1000},
            "server_ns": end-start, "start_ns": start, "end_ns": end,
            "offset_bounds_ns": [0, 1000], "calibration_end_ps": 10000000}


def observed():
    return {"status": "checked", "jdbc_ns": 1000, "jdbc_runqueue_bounds_ns": [100, 150],
            "parts": [part("insert_coupon", 23, 400, 750), part("read_only", 22, 100, 300)]}


class GrantSqlReviewTest(unittest.TestCase):
    def test_driver_and_server_time_count_once(self):
        row = observed()
        review["finalize"]([row])
        self.assertEqual(row["status"], "paired")
        self.assertEqual((row["business_server_ns"], row["extra_server_ns"], row["outside_matched_sql_ns"]),
                         (350, 200, 450))
        self.assertEqual(row["outside_sql_runqueue_bounds_ns"], [0, 150])

    def test_shared_event_rejected(self):
        rows = [observed(), observed()]
        review["finalize"](rows)
        self.assertTrue(all(s["status"] == "ambiguous" and "outside_matched_sql_ns" not in s for s in rows))

    def test_overlapping_or_reversed_server_events(self):
        for a,b in ((350,410), (780,810)):
            row = observed()
            row["parts"][1] = part("read_only", 22, a, b)
            review["finalize"]([row])
            self.assertEqual(row["status"], "timing_insufficient")

    def test_same_batch_must_admit_a_common_offset(self):
        row = observed()
        row["parts"][1].update(start_ns=200, end_ns=400)
        review["finalize"]([row])
        self.assertEqual(row["status"], "timing_insufficient")

    def test_incomplete_evidence_retained(self):
        row = observed()
        row["parts"][0]["status"] = "history_gap"
        review["finalize"]([row])
        self.assertEqual(row["status"], "history_gap")
        self.assertNotIn("outside_matched_sql_ns", row)

    def test_submillisecond_identity_precision_and_history(self):
        fixture = run_path(str(Path(__file__).with_name("test_commit_review.py")))
        offset, ms = fixture["OFFSET"], fixture["MS"]
        outer = {"span_id": "jdbc", "start_ns": offset+ms*20, "end_ns": offset+ms*22}
        target = {**fixture["event"](7, 9, 20.2, 21.8, kind="grant_sql"), "op": "insert_coupon"}
        base = fixture["event"](3, 9, 10, 12)
        records = fixture["records"](base, target)
        events = review["ServerEvents"](records)
        self.assertEqual(events.match(outer, 9, "insert_coupon")["status"], "paired")
        self.assertEqual(events.match(outer, 10, "insert_coupon")["status"], "server_event_missing")
        self.assertEqual(events.match(outer, 9, "read_claim")["status"], "server_event_missing")
        for clock in records[1:3]:
            clock["received_ns"] += 2*ms
        wide = review["ServerEvents"](records).match(outer, 9, "insert_coupon")
        self.assertEqual(wide["status"], "timing_insufficient")
        self.assertEqual(wide["server"]["event"], 7)
        overwritten = fixture["records"](base, target, overwritten=True)
        self.assertEqual(review["ServerEvents"](overwritten).match(outer, 9, "insert_coupon")["status"], "history_gap")
