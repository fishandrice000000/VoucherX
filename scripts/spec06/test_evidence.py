"""回执核验和逐笔确认配对的确定性检查。"""

import copy
from decimal import Decimal
from threading import Event
import time
import unittest
from unittest.mock import Mock

from evidence import (accepted_ids, activity_rejections, confirmation_pairs, database_work, epoch_seconds,
                      grant_window, inspect_receipts, stable_recovery)
from run import collect_originals, paired_report


class EvidenceTest(unittest.TestCase):
    def test_preserves_nine_digit_receipt_time(self):
        expected = Decimal("1795807579.292543424")
        self.assertEqual(epoch_seconds("2026-11-27T19:26:19.292543424Z"), expected)
        self.assertEqual(epoch_seconds("2026-11-28T03:26:19.292543424+08:00"), expected)
        fact = {"violations": {}, "redemptions": {"a": {"coupon": 1, "redeemed_at": str(expected)}}}
        receipt = {"kind": "redeem", "status": 200, "request_no": "a", "coupon": 1,
                   "body": {"requestNo": "a", "couponId": 1, "redeemedAt": "2026-11-27T19:26:19.292543424Z"}}
        self.assertEqual(inspect_receipts([receipt], fact), {})
        receipt["body"]["redeemedAt"] = "2026-11-27T19:26:19.292543425Z"
        self.assertIn("a", inspect_receipts([receipt], fact))

    def test_only_pairs_first_confirmations(self):
        def entry(key, t, stage, label, first=True):
            return {"claim_request_id": key, "confirmed_at": f"2026-11-27T19:26:19.{t}Z",
                    "event": stage, label: str(first).lower()}

        def acceptance(key, t, first=True):
            return entry(key, t, "claim_acceptance_confirmed", "first_acceptance", first)

        def terminal(key, t, first=True):
            return entry(key, t, "claim_terminal_confirmed", "first_completion", first)

        data = [acceptance("pair", "01"), terminal("pair", "02"), terminal("pair", "04", False),
                terminal("missing-accept", "03"), acceptance("missing-terminal", "04"),
                acceptance("reversed", "06"), terminal("reversed", "05")]
        report = confirmation_pairs(data, {"pair", "missing-accept", "missing-terminal", "reversed", "both"})
        self.assertEqual(report["paired_ms"], {"pair": 10.0})
        self.assertEqual(report["missing_acceptance"], ["both", "missing-accept"])
        self.assertEqual(report["missing_terminal"], ["both", "missing-terminal"])
        self.assertEqual(report["missing_both"], ["both"])
        self.assertEqual(report["reversed_clocks"], ["reversed"])


    def test_database_cost_and_first_requests_have_explicit_denominators(self):
        point = "SELECT id FROM `claim_request` WHERE `request_id` = ?"
        write = "UPDATE `stock_bucket` SET remaining_quantity = ?"
        scan = "SELECT d.*, COUNT (*) OVER () AS discrepancy_count FROM claim_request d"
        before = {point: [2, 2, 0, 100]}
        after = {point: [5, 5, 0, 200], write: [2, 2, 1, 200], scan: [1, 12, 0, 400]}
        cost = database_work(before, after, 10)
        self.assertEqual(cost["business_point_reads_per_10000"], 3000)
        self.assertEqual(cost["business_writes_per_10000"], 2000)
        self.assertEqual(cost["audit_rows_examined"], 12)

    def test_receipts_verify_http_state_account_and_voucher(self):
        pending = {"kind": "claim", "status": 202, "request_id": "a", "activity": 1, "user": 2,
                   "body": {"requestId": "a", "activityId": 1, "status": "PENDING"}}
        claims = {"a": {"activity": 1, "user": 2, "status": "SUCCEEDED", "coupon": 3, "accepted_at": "10"}}
        facts = {"violations": {}, "claims": claims}
        self.assertEqual(inspect_receipts([pending], facts), {})
        for field, value in (("activityId", 9), ("status", "SUCCEEDED")):
            wrong = copy.deepcopy(pending)
            wrong["body"][field] = value
            self.assertIn("a", inspect_receipts([wrong], facts))

        claims["a"]["status"] = "CLOSED"
        self.assertIn("a", inspect_receipts([pending], facts))
        self.assertEqual(accepted_ids(facts, {"a"}), set())
        claims["a"]["status"] = "SUCCEEDED"
        success = copy.deepcopy(pending)
        success["status"] = 200
        success["body"]["status"] = "SUCCEEDED"
        self.assertIn("a", inspect_receipts([success], facts))
        success["body"]["coupon"] = {"id": 3, "claimRequestId": "a", "activityId": 1, "userId": 2}
        self.assertEqual(inspect_receipts([success], facts), {})
        for field in ("id", "claimRequestId", "activityId", "userId"):
            wrong = copy.deepcopy(success)
            wrong["body"]["coupon"][field] = 99
            self.assertIn("a", inspect_receipts([wrong], facts))

    def test_every_2xx_is_checked_before_inspecting_the_body(self):
        snapshot = {"claims": {}, "redemptions": {}, "violations": {}}
        for kind, method, allowed in (("claim", "POST", {200, 202}), ("claim", "GET", {200}),
                                      ("redeem", "POST", {200}), ("redeem", "GET", {200})):
            for status in range(200, 300):
                with self.subTest(kind=kind, method=method, status=status):
                    reply = {"kind": kind, "method": method, "status": status,
                             "request_id": "a", "request_no": "a", "body": None, "coupon": 3}
                    error = inspect_receipts([reply], snapshot)["a"]
                    self.assertEqual(error.startswith("unexpected HTTP"), status not in allowed)
        reply = {"kind": "claim", "status": 201, "request_id": "a",
                 "body": {"status": "SUCCEEDED", "coupon": None}}
        round_summary = {"label": "trial", "business_violations": inspect_receipts([reply], snapshot),
                         "redemption_success_rate": 1, "redemption_p99_ms": 1, "actual_grants_per_second": 1,
                         "terminal_p99_ms": 1, "java_cpu_percent_single_core": 1, "shed": 0, "drained": True}
        result = paired_report({"audit": [(round_summary, round_summary)]},
                               {"grant_rate_min": 1, "redemption_success_min": 1, "redemption_p99_ms_max": 1})
        self.assertFalse(result["audit"][0]["a_pass"]["business"])

    def test_recovery_polling_keeps_unexpected_success_before_the_terminal_receipt(self):
        app = Mock()
        app.request.side_effect = [(204, None), (200, {"requestId": "a", "activityId": 1,
                                                       "status": "FAILED", "failureReason": "SOLD_OUT"})]
        completed, polls, replies = collect_originals(app, {"a": 2}, 1, time.monotonic() + 3, Event())
        self.assertIn("a", completed)
        self.assertEqual(polls, 2)
        self.assertEqual([reply["status"] for reply in replies], [204, 200])
        snapshot = {"claims": {"a": {"activity": 1, "user": 2, "status": "FAILED", "failure_reason": "SOLD_OUT"}},
                    "violations": {}}
        self.assertEqual(inspect_receipts(replies, snapshot), {"a": "unexpected HTTP 204 for GET claim receipt"})

    def test_grant_window_uses_confirmed_bounds_and_exact_end(self):
        start = epoch_seconds("2026-11-27T19:26:19Z")
        end = start + 3
        sources = {"inside": ("1", 1), "outside": ("3.02", 2), "cross": ("2.95", 3),
                   "missing": ("1", 4), "exact-end": ("3", 5), "exact-start": ("0", 6)}
        snapshot = {"claims": {key: {"status": "SUCCEEDED", "completed_at": str(start + Decimal(low)),
                                    "coupon": coupon} for key, (low, coupon) in sources.items()}}

        def event(key, time, coupon):
            return {"event": "claim_terminal_confirmed", "claim_request_id": key, "first_completion": "true",
                    "granted": "true", "coupon_id": str(coupon), "confirmed_at": f"2026-11-27T19:26:{time}Z"}

        records = [event("inside", "20.2", 1), event("outside", "22.04", 2), event("cross", "22.02", 3),
                   event("exact-start", "19", 6), event("exact-end", "22", 5)]
        report = grant_window(snapshot, {*sources, "unresolved"}, records, start, end, {"unresolved"})
        self.assertEqual(report["confirmed_in_window"], ["exact-start", "inside"])
        self.assertEqual(report["outside_window"], ["exact-end", "outside"])
        self.assertEqual(report["uncertain"], {"cross": "straddles_window_edge",
                                               "missing": "missing_commit_confirmation",
                                               "unresolved": "unresolved_submission"})

    def test_activity_overload_dedupes_first_requests_and_checks_internal_outcomes(self):
        def reply(number, code="BUSY", dispatched=0):
            return {"kind": "claim", "activity": 1, "user": number, "request_id": str(number),
                    "sent": True, "status": 503, "body": {"code": code}, "start_s": dispatched,
                    "sent_at": f"2026-11-27T19:26:{20 + dispatched}Z",
                    "reply_at": f"2026-11-27T19:26:{20 + dispatched}.5Z"}

        def outcome(number, result, dispatched=0):
            return {"event": "claim_entry_outcome", "request_id": str(number), "claim_request_id": str(number),
                    "activity_id": "1", "user_id": str(number), "outcome": result, "verify_only": "false",
                    "arrived_at": f"2026-11-27T19:26:{20 + dispatched}.2Z"}

        first = [reply(1), reply(2), reply(3), reply(4, "NO_QUOTA_AVAILABLE")]
        retry = reply(1, dispatched=1)
        records = [outcome(1, "OVERLOADED"), outcome(2, "BREAKER_OPEN"), outcome(3, "CONNECTION_FAILED"),
                   outcome(4, "NO_QUOTA_AVAILABLE"), outcome(1, "REPLAY", 1)]
        activity = activity_rejections([*first, first[0].copy(), retry], records)["1"]
        self.assertEqual(activity["sent"], 4)
        self.assertEqual(activity["overload_rate"], 0.25)
        self.assertEqual([activity[name] for name in ("overload", "breaker", "connection_failure", "no_quota",
                                                       "replay_attempts", "retry_attempts")], [1] * 6)
        historical = activity_rejections(first, [])["1"]
        self.assertIsNone(historical["overload_rate"])
        self.assertEqual(historical["unknown_busy_reason"], 3)

    def test_overlapping_replays_and_mixed_outcomes_use_full_in_flight_windows(self):
        def stamp(ms):
            return f"2026-11-28T00:00:00.{ms:03}Z"

        def reply(key, begin, end, status):
            return {"kind": "claim", "sent": True, "activity": 1, "user": 1, "request_id": key,
                    "status": status, "body": {"code": "BUSY"} if status == 503 else {},
                    "start_s": begin / 1000, "sent_at": stamp(begin), "reply_at": stamp(end)}

        def event(key, at, outcome):
            return {"event": "claim_entry_outcome", "verify_only": "false", "activity_id": "1", "user_id": "1",
                    "claim_request_id": key, "arrived_at": stamp(at), "outcome": outcome}

        new = reply("new", 100, 300, 503)
        overlapping = [reply("prior", 100, 500, 200), reply("prior", 200, 450, 200)]
        overload = event("new", 150, "OVERLOADED")
        cases = [
            ("all-replays", [event("prior", 225, "REPLAY"), event("prior", 270, "REPLAY")], 1, 2, 100, 0),
            ("mixed-ambiguous", [event("prior", 225, "REPLAY"), event("prior", 270, "OVERLOADED")], 1, 1, None, 1),
            ("mixed-resolved", [event("prior", 150, "NEW_RESERVATION"), event("prior", 270, "REPLAY")], 2, 1, 50, 0),
            ("incomplete", [event("prior", 225, "REPLAY")], 1, 0, None, 1),
        ]
        for name, observed, candidates, replays, percent, unknown in cases:
            with self.subTest(name=name):
                actual = activity_rejections([new, *overlapping, overlapping[0].copy()],
                                             [overload, *observed])["1"]
                self.assertEqual(actual["sent"], 2)
                self.assertEqual(actual["first_new_candidates"], candidates)
                self.assertEqual(actual["overload"], 1)
                self.assertEqual(actual["replay_attempts"], replays)
                self.assertEqual(actual["overload_rate"], None if percent is None else percent / 100)
                self.assertEqual(actual.get("unknown_attribution", 0), unknown)

    def test_stable_recovery_needs_an_observed_rise_and_a_fresh_stable_interval(self):
        def sample(at, pending, paused=0, age=0.2):
            return {"at_s": at, "pending": pending, "paused": paused, "sample.age.seconds": age}

        samples = [sample(0, 12), sample(1, 8), sample(2, 8, paused=1), sample(2.3, 8, age=4),
                   sample(3, 9), sample(3.25, 8), sample(3.5, 8)]
        self.assertEqual(stable_recovery(samples, 10, 1, 0.5, 2), 3.5)
        self.assertIsNone(stable_recovery(samples[1:], 10, 1, 0.5, 2))
