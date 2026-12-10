"""独立 Mock 的精确金额、原始通知和运行身份评分回归。"""

from copy import deepcopy
from decimal import Decimal
import unittest

import bt_mock


class MockSnapshot(unittest.TestCase):
    def fixture(self):
        identity = dict(format=bt_mock.FORMAT, runId="trial", bootId="boot", startedAt="100.000001")
        clock = dict(lowMs=-1, highMs=1, samples=[dict(runId="trial", bootId="boot")] * 6)
        runtime = dict(project="trial", mockBootId="boot", mockClockStart=clock)
        payment = dict(paymentId="P", orderId=1, amountCents=18000, deadline=Decimal("120.000000001"),
                       status="PAID", transactionId="T", receivedCents=18000, paidAt=Decimal("110.000009"),
                       refundId=None, refundedCents=None, refundedAt=None, attemptId="尝试:/A",
                       attemptResult="PAID")
        delivery = dict(notice=dict(noticeId="N", statement=deepcopy(payment)), sentCount=2,
                        status="ACKNOWLEDGED", nextSendAt=None, acknowledgedAt="111.000009")
        raw = dict(identity, capturedAt="112.000001", payments=[payment],
                   attempts=[dict(result=deepcopy(payment), delivery=delivery)])
        point = dict(identity, payments=1, attempts=1, scheduled=0, sends=2, outstanding=0, callbacks={"ACKNOWLEDGED": 1})
        transport = dict(before=dict(point, now="111.900001"), after=dict(point, now="112.100001"),
                         sentNs=112_000_000_000, returnedNs=112_000_002_000)
        return raw, transport, runtime, clock

    def test_normalizes_fixed_precision_and_acknowledgement(self):
        raw, transport, runtime, clock = self.fixture()
        self.assertEqual([], list(bt_mock.evidence_issues(raw, transport, runtime, clock)))
        ledger = bt_mock.ledger(raw)
        self.assertEqual(Decimal("120.000000001"), ledger["channel"][0]["deadline"])
        self.assertEqual("尝试:/A", ledger["channel_attempts"][0]["attempt_id"])
        self.assertEqual("N", ledger["callbacks"][0]["notice_id"])
        self.assertTrue(ledger["callbacks"][0]["acknowledged"])
        self.assertEqual(18000, ledger["callbacks"][0]["payload"]["statement"]["receivedCents"])

    def test_rejects_restart_and_missing_ledger_rows(self):
        raw, transport, runtime, clock = self.fixture()
        transport["after"]["bootId"] = "new-boot"
        raw["attempts"].clear()
        self.assertEqual(
            {"snapshot-instance", "snapshot-count", "snapshot-callback-count"},
            set(bt_mock.evidence_issues(raw, transport, runtime, clock)),
        )
        raw, transport, runtime, clock = self.fixture()
        clock = dict(lowMs=-1, highMs=1, samples=[dict(runId="trial", bootId="new-boot")] * 6)
        self.assertEqual(["clock-instance"], list(bt_mock.evidence_issues(raw, transport, runtime, clock)))

    def test_requires_exact_callback_state_before_settlement(self):
        raw, transport, runtime, clock = self.fixture()
        raw["attempts"][0]["delivery"].update(status="IN_FLIGHT", acknowledgedAt=None)
        self.assertEqual(["snapshot-callback-count"], list(bt_mock.evidence_issues(raw, transport, runtime, clock)))


if __name__ == "__main__":
    unittest.main()
