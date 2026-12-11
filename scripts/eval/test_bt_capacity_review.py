"""合成逐笔证据检查选场复核，覆盖会阻止降档的真实业务风险。"""

import copy
import json
from pathlib import Path
import tempfile
import unittest

from bt_capacity_review import OUTBOX_GAUGES, REJECTED, payment_overload
from bt_capacity_sequence import next_trial
from bt_plan import capacity_trial


class OverloadProofTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.raw = Path(work.name)
        self.trial = capacity_trial("coarse", 150, 5)
        end = dict(gauges=dict.fromkeys(OUTBOX_GAUGES, 0), pendingEvents=0, pendingIssues=0, pendingNotices=0)
        old = dict(accountId=100, sessionId=4, phase="formal", orderId=2, mqAcceptedNs=6, lockCommitNs=8,
                   seenLockNs=10, firstPaymentSentNs=11, requestStatus="SUCCEEDED", orderStatus="AWAITING_PAYMENT",
                   paidNs=None, paymentId=None, confirmedNs=None, issueCommitNs=None, ticketId=None,
                   returnedNs=None, paidAttemptIds=[])
        self.report = dict(trial=self.trial, measurement={"pass": True, "issues": []},
                           business={"pass": False, "issues": [
                               {"issue": "capacity-accepted-original-unfulfilled", "ids": ["old"]},
                               {"issue": "scheduled-payment-unsuccessful", "ids": ["old"]},
                           ]}, performance={"verdict": "fail", "checks": {
                               "capacity-payment-rejections": {"actual": 1, "maximum": 0, "pass": False}}},
                           originals={"old": old}, metrics={
                               "capacity": dict(snapshotComplete=True, unfulfilledOriginals=["old"],
                                                payment=dict(rejectedOriginals=["old"], unresolvedOriginals=[])),
                               "mqAcceptance": dict(unresolvedUnknownOriginals=[], confirmedUndecidedOriginals=[]),
                               "paymentOutbox": dict(end=end),
                           })
        group = dict(tag="*", threadsMin=18, threadsMax=18,
                     queues=[dict(queue=i, localConsumedOffset=10, cached=0, callbacks=0) for i in range(8)],
                     brokerQueues=[dict(queue=i, maxOffset=10) for i in range(8)])
        self.calls = [dict(requestId="old", action="purchase", path="/api/sessions/4/purchase-requests", status=202,
                           receiptReceived=True, body={"requestId": "old"}, method="POST"),
                      dict(requestId="old", action="pay", path="/api/orders/2/payments", status=503, omitted=False,
                           method="POST", body={"code": "PAYMENT_BUSY"}, sentNs=11, returnedNs=12, phase="formal",
                           serverReceivedAt="timestamp", accountId=100, attemptId="rejected")]
        self.platform = dict(orders=[dict(id=2, status="AWAITING_PAYMENT", purchase_request_id="old", account_id=100,
                                          session_id=4, ticket_id=None, returned_at=None, lock_decided_at=8),
                                     dict(id=3, status="ISSUED")], refunds=[],
                             payments=[dict(order_id=3, payment_id="paid-id", confirmed_at=33)],
                             tickets=[dict(order_id=3)], payment_outbox=[dict(order_id=3, published_at=35,
                                                                            next_publish_at=None)],
                             attempts=[dict(payment_id="paid-id", attempt_id="paid-attempt", status="PAID")])
        self.channel = dict(channel=[dict(order_id=3, status="PAID", refund_id=None)],
                            channel_attempts=[dict(payment_id="paid-id", attempt_id="paid-attempt", result="PAID")],
                            callbacks=[dict(acknowledged=True, payment_id="paid-id")])
        self.samples = [dict(ns=1, meters=[]), dict(ns=30, meters=[
            dict(name=REJECTED, statistic="COUNT", tags={"reason": "queue_timeout"}, value=1.0)
        ])]
        self.write("report.json", self.report)
        self.write("client/run.json", dict(warmupStartNs=2, stopNs=20))
        self.write("client/http.jsonl", self.calls)
        self.write("payment-drain.json", end)
        self.write("final-queues.json", {"groups": {"bethere-lock-consumer": group}})
        self.write("runtime.json", dict(requestedApp={}))
        self.write("snapshot/platform.json", self.platform)
        self.write("snapshot/channel.json", self.channel)
        self.write("app-samples.jsonl", self.samples)

    def write(self, name, data):
        path = self.raw / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(row) + "\n" for row in data) if name.endswith(".jsonl") else json.dumps(data))

    def test_only_pre_execution_rejection_with_closed_ledger_qualifies(self):
        for reason in ("queue_timeout", "full"):
            with self.subTest(reason=reason):
                self.samples[-1]["meters"][0]["tags"]["reason"] = reason
                self.write("app-samples.jsonl", self.samples)
                self.assertEqual({"rejectedOriginals": ["old"], "executorRejections": {reason: 1}, "settledOrders": 1},
                                 payment_overload(self.raw, self.trial))

    def test_false_rejection_retry_or_missing_application_counter_fail_closed(self):
        for alias in ("PAYMENT_RESULT_UNKNOWN", "UNAVAILABLE", "PAYMENT_BUSY"):
            with self.subTest(alias=alias):
                calls = copy.deepcopy(self.calls)
                calls[-1]["body"]["code"] = alias
                if alias == "PAYMENT_BUSY":
                    calls.append(calls[-1])
                self.write("client/http.jsonl", calls)
                self.assertIsNone(payment_overload(self.raw, self.trial))
        self.write("client/http.jsonl", self.calls)
        for reason in ("shutdown", "queue_timeout"):
            with self.subTest(reason=reason):
                samples = copy.deepcopy(self.samples)
                samples[-1]["meters"][0].update(tags={"reason": reason}, value=1 if reason == "shutdown" else 2)
                self.write("app-samples.jsonl", samples)
                self.assertIsNone(payment_overload(self.raw, self.trial))

    def test_other_payment_failures_do_not_qualify_even_with_a_queue_counter(self):
        for status, body in ((503, {"code": "PAYMENT_BUSY", "reason": "PREPARATION_CONNECTION"}),
                             (503, {"code": "PAYMENT_BUSY", "reason": "CHANNEL_CIRCUIT_OPEN"}),
                             (504, {"code": "PAYMENT_RESULT_UNKNOWN"}), (0, {}), (500, {})):
            with self.subTest(status=status):
                calls = copy.deepcopy(self.calls)
                calls[-1].update(status=status, body=body)
                self.write("client/http.jsonl", calls)
                self.assertIsNone(payment_overload(self.raw, self.trial))

    def test_other_business_or_clock_failure_cannot_be_absorbed(self):
        for change in (dict(issue="unrelated", ids=["old"]), dict(issue="scheduled-payment-unsuccessful", ids=["new"])):
            with self.subTest(change=change):
                report = copy.deepcopy(self.report)
                report["business"]["issues"].append(change)
                self.write("report.json", report)
                self.assertIsNone(payment_overload(self.raw, self.trial))
        self.report["measurement"]["pass"] = False
        self.write("report.json", self.report)
        self.assertIsNone(payment_overload(self.raw, self.trial))

    def test_payment_attempt_outbox_or_unacknowledged_callback_fail_closed(self):
        self.platform["attempts"].append(dict(payment_id="paid-id", attempt_id="rejected", status="PAID"))
        self.write("snapshot/platform.json", self.platform)
        self.assertIsNone(payment_overload(self.raw, self.trial))
        self.platform["attempts"].pop()
        self.platform["payment_outbox"][0]["published_at"] = None
        self.write("snapshot/platform.json", self.platform)
        self.assertIsNone(payment_overload(self.raw, self.trial))
        self.platform["payment_outbox"][0]["published_at"] = 35
        self.write("snapshot/platform.json", self.platform)
        self.channel["callbacks"][0]["acknowledged"] = False
        self.write("snapshot/channel.json", self.channel)
        self.assertIsNone(payment_overload(self.raw, self.trial))


class ReviewedSequenceTest(unittest.TestCase):
    def test_review_begins_at_calibration_and_payment_failures_are_not_passes(self):
        history = []

        def advance(stage, rate, verdict):
            t = next_trial(history, 4, reviewed_reference=True)["trial"]
            self.assertEqual((stage, rate), (t["capacity"]["stage"], t["capacity"]["rate"]))
            history.append(dict(trial=t, verdict=verdict))

        advance("calibration", 300, "payment-overload")
        advance("coarse", 150, "payment-overload")
        advance("coarse", 120, "pass")
        advance("fine", 130, "pass")
        advance("fine", 140, "payment-overload")
        advance("boundary", 140, "payment-overload")
        advance("stable", 130, "payment-overload")
        for _ in range(3):
            advance("stable", 120, "pass")
        advance("normal", 95, "payment-overload")
        advance("overload", 180, "payment-overload")
        result = next_trial(history, 4, reviewed_reference=True)
        self.assertEqual(("complete", 120, "payment-overload", "payment-overload"),
                         (result["status"], result["capacity"], result["normal"], result["overload"]))
        with self.assertRaises(ValueError):
            next_trial(history, 4)


class DirectCoarseSequenceTest(unittest.TestCase):
    def test_direct_start_replays_invalid_boundary_and_three_long_passes(self):
        history = []

        def next_result():
            return next_trial(history, 13, start_coarse=True)

        for stage, rate, verdict in (
            ("coarse", 150, "invalid"), ("coarse", 150, "payment-overload"), ("coarse", 120, "pass"),
            ("fine", 130, "pass"), ("fine", 140, "performance-fail"), ("boundary", 140, "pass"),
            ("stable", 130, "payment-overload"), ("stable", 120, "pass"), ("stable", 120, "pass"),
            ("stable", 120, "pass"), ("normal", 95, "pass"), ("overload", 180, "pass"),
        ):
            trial = next_result()["trial"]
            self.assertEqual(capacity_trial(stage, rate, 13 + len(history), 120 if stage in ("normal", "overload")
                                            else None), trial)
            self.assertEqual((5000, 4000), (trial["load"]["paymentHttpTimeoutMs"], trial["load"]["httpTimeoutMs"]))
            history.append(dict(trial=trial, verdict=verdict))
        self.assertEqual(("complete", 120, 130, 140), tuple(next_result()[k] for k in
                         ("status", "capacity", "shortPassRate", "shortFailRate")))

    def test_direct_start_rejects_calibration_history_and_stops_on_safety_failure(self):
        for options in (dict(reviewed_reference=True), dict(async_confirmation=False)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                next_trial([], 13, start_coarse=True, **options)
        wrong = dict(trial=capacity_trial("calibration", 300, 13), verdict="pass")
        with self.assertRaises(ValueError):
            next_trial([wrong], 13, start_coarse=True)
        first = dict(trial=capacity_trial("coarse", 150, 13), verdict="safety-fail")
        self.assertEqual("safety-stop", next_trial([first], 13, start_coarse=True)["status"])


if __name__ == "__main__":
    unittest.main()
