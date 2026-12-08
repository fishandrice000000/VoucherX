"""验证服务端并发证明与业务结果的复算口径。"""
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from c2 import RETRIES, c1
from c2_review import inspect
from a1_review import read

RID = "00000000-0000-4000-8000-000000000001"
ROW = dict(kind="claim", user=1, activity=1, request_id=RID)
PENDING = dict(requestId=RID, activityId=1, status="PENDING")
COUPON = dict(id=19, claimRequestId=RID, activityId=1, userId=1)
FIRST = dict(sent=True, status=202, body=PENDING, reply_at="1970-01-01T00:00:01Z")
FINAL = dict(status=200, body=dict(PENDING, status="SUCCEEDED", coupon=COUPON))
STORED = dict(status="SUCCEEDED", coupon=19, user=1, activity=1, accepted_at="1", completed_at="3.100")
FOLLOW = dict(before_retry=dict(status="PENDING", coupons=0, user=1, activity=1, accepted_at="1", due_at="6"))


def run_inspection(*, serial=False, bad_receipt=False):
    attempts = [dict(attempt=n, user_id=1, activity_id=1, released="true",
                     entered_ns=n * 10 if serial else n, started_ns=n * 10 if serial else n + 8,
                     finished_ns=n * 10 + 1 if serial else n + 17,
                     arrived_at="1970-01-01T00:00:02Z", finished_at="1970-01-01T00:00:03Z")
                for n in range(1, RETRIES + 1)]
    retries = [dict(attempt=n, sent_at="1970-01-01T00:00:02Z", body=PENDING,
                    status=409 if bad_receipt and n == 1 else 202) for n in range(1, RETRIES + 1)]
    logs = defaultdict(list, c2_retry=attempts, c1_gate_enter=[{}],
                       c1_gate_release=[{"reason":"client", "epoch_ms":"3100"}],
                       c1_debit=[{"coupon":"19", "bucket":"0"}],
                       claim_acceptance_confirmed=[{"first_acceptance":"true"}],
                       claim_message_sent=[{"first":"true", "send_result":"CONFIRMED"}])
    return inspect(ROW, FIRST, dict(FOLLOW, retries=retries), FINAL, STORED, logs, [{"origin":"first"}])


class C2Tests(unittest.TestCase):
    def test_finish_archives_the_target_readback(self):
        with TemporaryDirectory() as tmp:
            app = SimpleNamespace(work=Path(tmp))
            with patch.object(c1.b1, "finish_measurement"), patch.object(c1, "call", return_value=FINAL):
                c1.finish(app, 1, {RID: ROW}, [], [], {}, "topic", "group")
            self.assertEqual(read(app.work / "target-final.json"), [ROW | FINAL])

    def test_all_eight_overlapping_intervals_pass(self):
        result = run_inspection()
        self.assertTrue(result["hit"])
        self.assertTrue(result["delegate_overlap"])
        self.assertTrue(result["passed"])

    def test_eight_serial_arrivals_are_not_a_hit(self):
        self.assertFalse(run_inspection(serial=True)["hit"])

    def test_wrong_reply_does_not_erase_concurrency_evidence(self):
        result = run_inspection(bad_receipt=True)
        self.assertTrue(result["hit"])
        self.assertFalse(result["passed"])
        self.assertIn("pending_receipts", result["errors"])


if __name__ == "__main__":
    unittest.main()
