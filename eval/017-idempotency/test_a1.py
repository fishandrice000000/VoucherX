"""A1 的计数、反例和可选的单号真实组件联调。"""

import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import experiment_a1 as a1
from a1_review import inspect_target, key, review_arm, target_rows
from workload import Workload

ID = "01234567-89ab-4cde-8fab-0123456789ab"


def ts(second):
    return f"1970-01-01T00:00:{second:02d}Z"


class A1Test(unittest.TestCase):
    def setUp(self):
        self.row = {"kind": "claim", "user": 9, "activity": 11, "request_id": ID}
        self.first = {**self.row, "sent": True, "status": 503, "body": {"code": "OUTCOME_UNKNOWN"},
                      "reply_at": ts(2)}
        pending = {"activityId": 11, "requestId": ID, "status": "PENDING"}
        coupon = {"id": 88, "activityId": 11, "userId": 9, "claimRequestId": ID}
        self.trace = {"first": self.first, "holder": ID, "binding": "11:1:9", "claim_rows": 0,
                      "coupon_rows": 0, "observe_start": ts(3), "observe_end": ts(4), "due_ms": "16000",
                      "lookup": {"status": 404, "body": {"code": "CLAIM_NOT_FOUND"}},
                      "verify": {"sent_at": ts(5), "reply_at": ts(8), "status": 202, "body": pending},
                      "polls": [{"reply_at": ts(10), "status": 200, "body": {**pending, "status": "SUCCEEDED",
                                                                             "coupon": coupon}}]}
        base = {"request": ID, "activity": "11", "version": "1", "user": "9", "dropped": False}
        self.events = [{**base, "op": "reserve", "result": "NEW:1", "at_us": "1000000", "dropped": True},
                       {**base, "op": "find", "result": "HELD:1", "at_us": "6000000"},
                       {**base, "op": "settle", "result": "SETTLED", "at_us": "9000000"}]
        self.confirmed = [{"event": "claim_acceptance_confirmed", "first_acceptance": "true", "confirmed_at": ts(7)},
                          {"event": "claim_terminal_confirmed", "first_completion": "true", "granted": "true",
                           "coupon_id": "88", "confirmed_at": ts(9)}]
        self.db = {"claims": {ID: {"status": "SUCCEEDED", "activity": 11, "user": 9, "coupon": 88,
                                   "coupon_source": ID.replace("-", "").upper(), "coupon_activity": 11,
                                   "coupon_user": 9, "accepted_at": "6.99"}}}
        self.end = {"active": {}, "holders": {}, "due_set": set()}

    def score(self):
        return inspect_target("fault", self.row, self.first, self.trace, self.events, self.confirmed, self.db, self.end)

    def test_complete_fault_has_two_distinct_latencies(self):
        score = self.score()
        self.assertTrue(score["passed"], score)
        self.assertEqual((score["client_ms"], score["service_ms"]), (8000, 4000))

    def test_committed_before_retry_is_not_a_hit(self):
        self.trace["claim_rows"] = 1
        self.assertFalse(self.score()["hit"])

    def test_wrong_reply_does_not_exclude_a_confirmed_hit(self):
        self.first["status"] = 200
        self.assertTrue(self.score()["hit"])
        self.assertFalse(self.score()["passed"])

    def test_second_new_and_wrong_coupon_are_not_recovery(self):
        self.events.append(self.events[0])
        self.assertIn("new_reservation_count_or_owner", self.score()["errors"])
        self.trace["polls"][0]["body"]["coupon"]["id"] = 99
        self.assertFalse(self.score()["recovered"])

    def test_accepted_only_or_wrong_milestone_cannot_pass(self):
        self.trace["polls"] = [self.trace["verify"]]
        self.assertFalse(self.score()["passed"])
        self.assertFalse(self.score()["recovered"])
        self.trace["verify"]["sent_at"] = ts(17)
        self.assertIn("inspection_due_before_verify", self.score()["errors"])

    def test_stale_binding_and_duplicate_commit_are_detected(self):
        self.end["active"][ID] = "11:1:9"
        self.confirmed.append(self.confirmed[-1])
        self.assertIn("hold_not_settled", self.score()["errors"])
        self.assertIn("commit_confirmation_missing_or_duplicated", self.score()["errors"])

    def test_each_second_has_five_distinct_target_users(self):
        rows = [{"kind": "claim", "seq": i + 1, "user": i + 1, "request_id": str(i)}
                for i in range(21000)]
        targets = list(target_rows(rows).values())
        self.assertEqual(len({r["user"] for r in targets}), 600)
        for sec in range(120):
            self.assertEqual(sum((r["seq"] - 1) // 175 == sec for r in targets), 5)

    def test_warmup_keeps_formal_targets_and_uses_disjoint_identities(self):
        formal = ({"kind": "claim", "phase": "steady", "seq": 18, "offset": 0, "user": 1, "request_id": ID},
                  {"kind": "redeem", "phase": "steady", "seq": 1, "offset": 0,
                   "coupon": 1, "request_no": "redeem-1"})
        options = SimpleNamespace(workload=Workload(formal, 1, 1, 100000, ""), redemption_rate=10,
                                  seed=1701, buckets=128, fixtures={"max_users": 8000})
        workload, duration = a1.with_warmup(options)
        self.assertEqual((duration, workload.claim_users, workload.redemption_coupons), (90, 6752, 901))
        self.assertEqual(list(target_rows(workload.rows)), [ID])
        self.assertEqual(workload.rows[-2:], tuple({**r, "offset": 90} for r in formal))
        self.assertEqual(len({key(r) for r in workload.rows}), len(workload.rows))
        self.assertEqual(len({r["coupon"] for r in workload.rows if r["kind"] == "redeem"}), 901)

    def test_missing_arm_and_different_plans_fail_pair_review(self):
        with tempfile.TemporaryDirectory() as scratch:
            out = Path(scratch)
            (out / "environment.json").write_text('{"logical_sha256":"a"}')
            record = {"passed": True, "logical_sha256": "a"}
            self.assertFalse(a1.pair_report(out, {"control": record})["passed"])
            self.assertFalse(a1.pair_report(out, {"control": record, "fault": {**record, "logical_sha256": "b"}})["passed"])


@unittest.skipUnless(os.getenv("VOUCHERX_A1_COMPONENT") == "1", "显式启用隔离中间件的单号联调")
class SingleRequestComponentTest(unittest.TestCase):
    def test_control_and_cut_with_one_target_and_no_background_load(self):
        jar = a1.run.ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar"
        with tempfile.TemporaryDirectory() as scratch:
            work = Path(scratch)
            archive = work
            if result_dir := os.getenv("VOUCHERX_RESULT_DIR"):
                archive = Path(result_dir) / "single-request-check"
                archive.mkdir()
            derived = work / "probe.jar"
            a1.instrument(jar, derived)
            args, trial = a1.prepare(work / "unused", derived, warmup=False)
            # 每臂只串行提交一笔目标申请、一笔普通申请和一笔预发券核销。
            rows = [dict(r) for r in trial.options.workload.rows
                    if r["kind"] == "claim" and r["seq"] in (1, 18) or r["kind"] == "redeem" and r["seq"] == 1]
            for row in rows:
                if row.get("seq") == 18:
                    row["user"] = 2
            logical = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            trial.options.workload = a1.replace(trial.options.workload, rows=tuple(rows), claim_users=3,
                                                redemption_coupons=1, logical_sha256=logical)

            def sequential(pool, options, app, physical, starting, *, worker):
                futures = []
                for row in physical:
                    future = pool.submit(worker, app, row, threading.Semaphore(0), time.monotonic())
                    future.result()
                    futures.append(future)
                return futures, []

            for arm in ("control", "fault"):
                base = archive / arm
                base.mkdir()
                with a1.run.Services(base, args.redis, args.cpu) as db, patch.object(a1.run, "dispatch_rows", sequential):
                    a1.run.run_round(db, trial, measure=lambda *parts: a1.measure(arm, *parts))
                receipt = review_arm(base / "a1", arm, save_details=True)
                a1.write_json(base / "component-review.json", receipt)
                self.assertEqual(receipt["failures"], [], (receipt, a1.read(base / "a1/target-results.json")))
                self.assertEqual(set(receipt["invalid"]), {"target_manifest", "planned_responses", "dispatch"})
                self.assertEqual((receipt["passed_targets"], receipt["recovered_hits"]), (1, int(arm == "fault")))
                self.assertFalse(receipt["passed"])  # 联调原件不能冒充正式回执。


if __name__ == "__main__":
    unittest.main()
