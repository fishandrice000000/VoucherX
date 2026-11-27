"""回执核验和逐笔确认配对的确定性检查。"""

from decimal import Decimal
import unittest

from evidence import activity_rejections, confirmation_pairs, database_work, epoch_seconds, inspect_receipts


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
        report = confirmation_pairs(data, {"pair", "missing-accept", "missing-terminal", "reversed"})
        self.assertEqual(report["paired_ms"], {"pair": 10.0})
        self.assertEqual(report["missing_acceptance"], ["missing-accept"])
        self.assertEqual(report["missing_terminal"], ["missing-terminal"])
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
        data = [{"kind": "claim", "activity": 1, "sent": True, "status": 503, "body": {"code": "BUSY"}},
                {"kind": "claim", "activity": 1, "sent": False},
                {"kind": "claim", "activity": 1, "sent": True, "status": 409,
                 "body": {"code": "NO_QUOTA_AVAILABLE"}}]
        self.assertEqual(activity_rejections(data)["1"]["busy_rate"], 0.5)
