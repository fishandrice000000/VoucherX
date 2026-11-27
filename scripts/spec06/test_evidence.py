"""回执核验和逐笔确认配对的确定性检查。"""

from decimal import Decimal
import unittest

from evidence import confirmation_pairs, epoch_seconds, inspect_receipts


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
