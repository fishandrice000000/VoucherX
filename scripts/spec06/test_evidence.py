"""回执核验和逐笔确认配对的确定性检查。"""

from decimal import Decimal
import unittest

import copy

from evidence import (accepted_ids, activity_rejections, confirmation_pairs, database_work, epoch_seconds,
                      grant_window, inspect_receipts, stable_recovery)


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

    def test_stable_recovery_needs_an_observed_rise_and_a_fresh_stable_interval(self):
        def sample(at, pending, paused=0, age=0.2):
            return {"at_s": at, "pending": pending, "paused": paused, "sample.age.seconds": age}

        samples = [sample(0, 12), sample(1, 8), sample(2, 8, paused=1), sample(2.3, 8, age=4),
                   sample(3, 9), sample(3.25, 8), sample(3.5, 8)]
        self.assertEqual(stable_recovery(samples, 10, 1, 0.5), 3.5)
        self.assertIsNone(stable_recovery(samples[1:], 10, 1, 0.5))
