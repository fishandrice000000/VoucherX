"""小样本离线验收，包括原号计划、反向资金核验和两代回收目录。"""
import os
import json
import io
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError
import uuid

from bethere_driver import make_plan, run
from bethere_ledger import capture, last_settings, stages, verify


def fixture():
    platform = {
        "sessions": [{"id": 5, "total_quantity": 1, "bucket_count": 1, "organizer_id": 7, "price_cents": 18000,
                      "admission_start": 10, "admission_end": 20}],
        "buckets": [{"session_id": 5, "bucket_no": 0, "remaining_quantity": 0}],
        "requests": [{"request_id": "R", "account_id": 1, "session_id": 5, "status": "SUCCEEDED", "accepted_at": 1}],
        "orders": [{"id": 13, "purchase_request_id": "R", "account_id": 1, "session_id": 5,
                    "source_bucket_no": 0, "locked_at": 2, "price_cents": 18000, "payment_deadline": 11,
                    "status": "ISSUED", "returned_at": None, "ticket_id": 47}],
        "payments": [{"order_id": 13, "payment_id": "P", "transaction_id": "C", "deadline": 11, "paid_at": 8,
                      "confirmed_at": 9, "amount_cents": 18000, "received_cents": 18000,
                      "confirmation_source": "NOTICE", "confirmation_notice_id": "N"}],
        "attempts": [{"payment_id": "P", "attempt_id": "A", "status": "PAID"}],
        "tickets": [{"id": 47, "order_id": 13, "account_id": 1, "session_id": 5, "issued_at": 10}],
        "refunds": [], "checkins": [], "notices": [{"notice_id": "N", "payment_id": "P", "status": "DONE", "received_at": 8.75}],
    }
    channel = {"channel": [{"order_id": 13, "payment_id": "P", "transaction_id": "C", "deadline": 11,
                            "paid_at": 8, "amount_cents": 18000, "received_cents": 18000, "status": "PAID",
                            "refund_id": None, "refunded_at": None, "refunded_cents": None}],
               "callbacks": [{"notice_id": "N", "payment_id": "P", "attempt_id": "A", "sent_count": 1, "acknowledged": 1}],
               "channel_attempts": [{"payment_id": "P", "attempt_id": "A", "result": "PAID"}]}
    return platform, channel


class TicketEvidenceTest(unittest.TestCase):
    def test_snapshot_respects_compose_environment_unless_explicitly_overridden(self):
        selected = "/tmp/isolated-base.yaml:/tmp/isolated-service.yaml"
        cases = (
            ({}, None, ["-f", "compose.yaml"]),
            ({"COMPOSE_FILE": selected}, None, []),
            ({"COMPOSE_FILE": selected}, Path("explicit.yaml"), ["-f", "explicit.yaml"]),
        )
        for environment, explicit, files in cases:
            with self.subTest(environment=environment, explicit=explicit), tempfile.TemporaryDirectory() as tmp:
                args = SimpleNamespace(output=Path(tmp) / "snapshot", project="isolated",
                                       compose_file=explicit, compose_override=None, compose_env=Path(".env"),
                                       channel_service=None)
                with patch.dict(os.environ, environment, clear=True), patch(
                    "bethere_ledger.sample_db_clock", side_effect=RuntimeError("测试仅读部署命令")
                ) as mysql:
                    with self.assertRaisesRegex(RuntimeError, "测试仅读部署命令"):
                        capture(args)
                self.assertEqual(
                    ["docker", "compose", "-p", "isolated", "--env-file", ".env", *files, "exec"],
                    mysql.call_args.args[0][:7 + len(files)],
                )

    def test_order_outcomes_keep_failed_and_pre_acceptance_closed_rows_out_of_inventory_and_payments(self):
        platform, channel = fixture()
        del platform["requests"]
        platform["orders"][0].update(reservation_version=3, arrived_at=1, lock_decided_at=2,
                                     failure_reason=None, winning_request_id=None)
        platform["orders"].extend([
            dict(id=14, purchase_request_id="FAILED", account_id=1, session_id=5, reservation_version=3,
                 arrived_at=2, lock_decided_at=3, status="LOCK_FAILED", failure_reason="ALREADY_ORDERED", winning_request_id="R"),
            dict(id=15, purchase_request_id="CLOSED", account_id=2, session_id=5, reservation_version=3,
                 lock_decided_at=3, status="REQUEST_CLOSED"),
        ])
        result = verify(platform, channel, order_outcomes=True)
        self.assertEqual([], result["issues"])
        self.assertEqual(1, result["ordersLocked"])
        self.assertEqual({"succeeded": 1, "failed": 1, "requestClosed": 1}, result["lockDecisions"])
        self.assertNotIn("accepted", result)
        platform["orders"][1].update(price_cents=18000, winning_request_id="CLOSED")
        issues = verify(platform, channel, order_outcomes=True)["issues"]
        self.assertEqual({"rejected-lock-outcome-has-order-effects", "incorrect-original-winner"},
                         {issue["issue"] for issue in issues})

    def test_saves_only_channel_faults_in_the_requested_window(self):
        start = datetime.fromisoformat("2026-12-09T00:00:00+00:00")
        first = {"time": "2026-12-08T23:59:59Z", "paymentId": "old", "mode": "UNAVAILABLE"}
        second = {"time": "2026-12-09T00:00:00Z", "paymentId": "new", "mode": "UNAVAILABLE"}
        rows = ["INFO BETHERE_RUNTIME_SETTINGS " + json.dumps({"process": "mock-channel", "settings": {}})]
        rows.extend("INFO BETHERE_FAULT_HIT " + json.dumps(hit) for hit in (first, second))
        output = io.StringIO()
        self.assertEqual(last_settings(rows, output, start)["process"], "mock-channel")
        self.assertEqual([json.loads(line) for line in output.getvalue().splitlines()], [second])

    def test_replay_and_capture_plan(self):
        plan = make_plan(17, 2, 4.5, ["A", "B"], "pay")
        self.assertEqual(plan, make_plan(17, 2, 4.5, ["A", "B"], "pay"))
        self.assertEqual(4, uuid.UUID(plan[0]["requestId"]).version)
        self.assertEqual(4.5, plan[1]["offsetMs"])
        self.assertNotEqual(plan[0]["requestId"], plan[1]["requestId"])

    def test_two_simultaneous_posts_share_one_payment_and_one_poll_loop(self):
        platform, channel = fixture()
        plan = make_plan(17, 1, 0, ["AUDIENCE"], "pay", copies=2)
        for item in plan:
            item["requestId"] = "R"
        gate = threading.Barrier(2)
        sequence = []
        mutex = threading.Lock()
        def reply(req, timeout):
            path = req.full_url
            with mutex:
                sequence.append((req.method, path))
                paid = any(method == "POST" and url.endswith("/payments") for method, url in sequence)
            status = 200
            if path.endswith("/purchase-requests"):
                gate.wait(timeout=3)
                status, body = 202, {"requestId": "R", "status": "PENDING"}
            elif path.endswith("/payments"):
                body = {"attemptId": plan[0]["attemptId"]}
            else:
                body = {"requestId": "R", "progress": "ISSUED" if paid else "AWAITING_PAYMENT",
                        "order": {"id": 13, "priceCents": 18000, "sourceBucketNo": 0, "ticketId": 47 if paid else None}}
            result = io.BytesIO(json.dumps(body).encode())
            result.status = status
            result.headers = {"X-BeThere-Received-At": "2026-12-09T00:00:00Z"}
            return result
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, AUDIENCE="test"), patch(
                "bethere_driver.request.urlopen", side_effect=reply):
            source, out = Path(tmp) / "input.json", Path(tmp) / "client"
            source.write_text(json.dumps(plan))
            run(SimpleNamespace(command="run", base_url="http://local", deadline=5, seed=17, session=5,
                                plan=source, output=out, workers=2))
            summary = stages(platform, channel, out, {}, None)
            self.assertEqual((2, 2, 1, 1), (summary["planned"], summary["sent"], summary["originalRequests"], summary["firstTickets"]))
            row, = summary["requests"]
            self.assertEqual(("issued", 2, 2), (row["outcome"], row["submittedCalls"], row["observedServerReceipts"]))
            self.assertEqual([(1, 202), (2, 202)], [(s["submissionNo"], s["calls"][0]["status"]) for s in row["submissions"]])
            self.assertEqual(1, sum(path.endswith("/payments") for _, path in sequence))
            self.assertEqual(2, sum(method == "GET" for method, _ in sequence))

    def test_all_failed_submissions_keep_distinct_statuses_and_unsent_rows(self):
        platform, channel = fixture()
        plan = make_plan(17, 1, 0, ["TOK1"], "pay", copies=3)
        plan[1]["audienceTokenEnv"] = "TOK2"
        plan[2]["audienceTokenEnv"] = "UNSET_BETHERE_TEST_TOKEN"
        def refuse(req, timeout):
            if req.get_header("Authorization") == "Bearer t1":
                raise HTTPError(req.full_url, 503, "Busy", {}, io.BytesIO(b"{}"))
            raise URLError("No response")
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, TOK1="t1", TOK2="t2"), patch(
                "bethere_driver.request.urlopen", side_effect=refuse):
            source, out = Path(tmp) / "plan.json", Path(tmp) / "results"
            source.write_text(json.dumps(plan))
            with self.assertRaisesRegex(SystemExit, "实际提交与原号结果已归档"):
                run(SimpleNamespace(command="run", base_url="http://local", deadline=1, seed=17, session=5,
                                    plan=source, output=out, workers=3))
            summary = stages(platform, channel, out, {}, None)
            self.assertEqual((3, 2, 1), (summary["planned"], summary["sent"], summary["sentOriginalRequests"]))
            row, = summary["requests"]
            self.assertEqual("no-accepted-post", row["outcome"])
            self.assertEqual(["submit-503", "submit-0", "driver-error"], [s["outcome"] for s in row["submissions"]])
            self.assertEqual([503, 0], [s["calls"][0]["status"] for s in row["submissions"] if s["calls"]])
            self.assertEqual([], row["submissions"][2]["calls"])

    def test_unfunded_and_premature_ticket(self):
        platform, channel = fixture()
        self.assertEqual([], verify(platform, channel)["issues"])
        platform["tickets"][0]["issued_at"] = 7
        self.assertIn({"issue": "ticket-without-confirmed-payment", "ids": [47, 13]}, verify(platform, channel)["issues"])
        channel["channel"].clear()
        self.assertIn({"issue": "ticket-without-confirmed-payment", "ids": [47, 13]}, verify(platform, channel)["issues"])

    def test_admission_window_and_original_issue_time(self):
        platform, channel = fixture()
        platform["orders"][0]["status"] = "CHECKED_IN"
        receipt = {"organizer_id": 7, "ticket_id": 47, "request_no": "C1", "checked_in_at": 10}
        platform["checkins"] = [receipt]
        self.assertEqual([], verify(platform, channel)["issues"])  # 开始时刻且与出票同时
        receipt["checked_in_at"] = Decimal("19.999999999")
        self.assertEqual([], verify(platform, channel)["issues"])
        receipt["checked_in_at"] = 20
        self.assertIn({"issue": "checkin-outside-admission-window", "ids": [47, "C1"]},
                      verify(platform, channel)["issues"])
        receipt["checked_in_at"] = Decimal("9.999999999")
        self.assertIn({"issue": "checkin-outside-admission-window", "ids": [47, "C1"]},
                      verify(platform, channel)["issues"])
        platform["sessions"][0]["admission_start"] = 9
        self.assertEqual([{"issue": "checkin-before-issuance", "ids": [47, "C1"]}],
                         verify(platform, channel)["issues"])

    def test_independent_received_amount_and_confirmation_origin(self):
        platform, channel = fixture()
        channel["channel"][0]["received_cents"] = 17999
        result = verify(platform, channel)
        self.assertEqual(17999, result["channelPaidCents"])
        self.assertEqual(18000, result["platformConfirmedCents"])
        reasons = {r["issue"] for r in result["issues"]}
        self.assertTrue({"channel-charge-mismatch", "ticket-without-confirmed-payment", "payment-facts-mismatch"} <= reasons)
        channel["channel"][0]["received_cents"] = 18000
        platform["notices"][0]["payment_id"] = "OTHER"
        self.assertTrue(verify(platform, channel)["issues"])
        platform["payments"][0].update(confirmation_source="RECONCILE", confirmation_notice_id=None)
        self.assertEqual([], verify(platform, channel)["issues"])

    def test_direct_confirmation_has_no_notice_and_still_checks_the_paid_attempt(self):
        platform, channel = fixture()
        payment = platform["payments"][0]
        payment.update(confirmation_source="DIRECT", confirmation_notice_id=None)
        platform["notices"].clear()
        self.assertEqual([], verify(platform, channel)["issues"])
        payment["confirmation_notice_id"] = "N"
        self.assertEqual("confirmation-source-mismatch", verify(platform, channel)["issues"][0]["issue"])
        payment["confirmation_notice_id"] = None
        platform["attempts"][0]["attempt_id"] = "ANOTHER"
        self.assertTrue(verify(platform, channel)["issues"])

    def test_many_failures_from_mock_side(self):
        platform, channel = fixture()
        channel["channel"].append(dict(channel["channel"][0], order_id=20, payment_id="ORPHAN", transaction_id="CC"))
        channel["channel_attempts"].append(dict(channel["channel_attempts"][0]))
        platform["buckets"][0]["remaining_quantity"] = 1
        reasons = {r["issue"] for r in verify(platform, channel)["issues"]}
        self.assertTrue({"paid-without-exclusive-ticket", "successful-attempt-count", "session-balance"} <= reasons)

    def test_matching_payment_and_amount_do_not_hide_a_wrong_attempt(self):
        platform, channel = fixture()
        platform["attempts"].append({"payment_id": "P", "attempt_id": "OLD", "status": "DECLINED"})
        channel["channel_attempts"].append({"payment_id": "P", "attempt_id": "OLD", "result": "DECLINED"})
        self.assertEqual([], verify(platform, channel)["issues"])
        # P、原交易、实收金额与票都相符，只有平台把成功落到了旧的付款尝试。
        platform["attempts"][0]["status"] = "DECLINED"
        platform["attempts"][1]["status"] = "PAID"
        self.assertEqual([{"issue": "paid-attempt-mismatch", "ids": ["P", "A", 0, 1]},
                          {"issue": "paid-attempt-mismatch", "ids": ["P", "OLD", 1, 0]}],
                         verify(platform, channel)["issues"])
        platform, channel = fixture()
        channel["callbacks"][0]["attempt_id"] = "OLD"
        self.assertEqual([{"issue": "confirmation-notice-mismatch", "ids": [13, "P", "N"]}],
                         verify(platform, channel)["issues"])

    def test_healthy_round_requires_a_ticket_even_after_full_refund(self):
        platform, channel = fixture()
        platform["tickets"].clear()
        platform["buckets"][0]["remaining_quantity"] = 1
        platform["orders"][0].update(status="REFUNDED", returned_at=12, ticket_id=None)
        channel["channel"][0].update(status="REFUNDED", refund_id="F", refunded_at=13, refunded_cents=18000)
        platform["refunds"] = [{"payment_id": "P", "order_id": 13, "transaction_id": "C", "amount_cents": 18000,
                                "refund_id": "F", "refunded_at": 13}]
        self.assertEqual([], verify(platform, channel, [13])["issues"])
        self.assertIn({"issue": "unexpected-refund", "ids": [13, "P"]}, verify(platform, channel)["issues"])
        channel["channel"][0]["refunded_cents"] = 17998
        report = verify(platform, channel, [13])
        self.assertEqual((17998, 18000), (report["channelRefundedCents"], report["platformRefundedCents"]))
        self.assertIn({"issue": "refund-mismatch", "ids": [13, "P"]}, report["issues"])
        channel["channel"][0]["refunded_cents"] = 18000
        platform["refunds"][0]["amount_cents"] -= 1
        self.assertTrue(verify(platform, channel, [13])["issues"])

    def test_exact_stages_and_server_receipt(self):
        platform, channel = fixture()
        plan = [{"requestId": "R", "action": "pay", "attemptId": "A", "offsetMs": 10}]
        platform["requests"][0]["arrived_at"] = 0.9
        with tempfile.TemporaryDirectory() as directory:
            client = Path(directory)
            for name, rows in (("plan", plan), ("run", {"epochNs": 100}), ("outcomes", {"R": "issued"})):
                (client / (name + ".json")).write_text(json.dumps(rows))
            receipt = {"requestId": "R", "path": "/api/sessions/5/purchase-requests", "method": "POST",
                       "status": 202, "body": {"requestId": "R", "status": "PENDING"},
                       "sentNs": 100, "returnedNs": 1000, "serverReceivedAt": "2027-01-01T00:00:00Z"}
            seen = {"requestId": "R", "path": "/api/purchase-requests/R", "method": "GET",
                    "status": 200, "body": {"requestId": "R", "progress": "ISSUED", "order": {"id": 13, "ticketId": 47, "priceCents": 18000,
                                             "sourceBucketNo": 0}}, "sentNs": 9_000_000_000, "returnedNs": 10_500_000_000}
            (client / "http.jsonl").write_text("\n".join(json.dumps(item) for item in (receipt, seen)))
            clocks = {role: {"lowMs": -1, "highMs": 1} for role in ("platform", "channel")}
            result = stages(platform, channel, client, clocks, 2)
            row = result["requests"][0]
            self.assertEqual([], result["issues"])
            self.assertEqual((10_000_100, 100, 1), (row["plannedNs"], row["sentNs"], row["observedServerReceipts"]))
            self.assertEqual((1000, 1000, 2500), (row["acceptToLockMs"], row["confirmToIssueMs"], row["paidToVisibleMs"]))
            self.assertEqual(250, row["noticeToConfirmationMs"])
            self.assertIsNone(row["reconcilePaidToConfirmationMs"])
            self.assertIsNone(row["faultClearedToVisibleMs"])
            platform["payments"][0].update(confirmation_source="RECONCILE", confirmation_notice_id=None)
            reconciled = stages(platform, channel, client, clocks, 2, {"R": 10_000_000_000})["requests"][0]
            self.assertIsNone(reconciled["noticeToConfirmationMs"])
            self.assertEqual((1000, 500), (reconciled["reconcilePaidToConfirmationMs"], reconciled["faultClearedToVisibleMs"]))
            self.assertIsNone(stages(platform, channel, client, clocks, 0.5)["requests"][0]["paidToVisibleMs"])
            platform["requests"].clear()
            self.assertEqual("client-accepted-without-durable-request", stages(platform, channel, client, clocks, 2)["issues"][0]["issue"])

    def test_archive_prefixes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / "scripts/remote-test"
            scripts.mkdir(parents=True)
            collector = scripts / "collect.sh"
            shutil.copy(Path(__file__).resolve().parents[1] / "remote-test/collect.sh", collector)
            rsync = root / "rsync"
            rsync.write_text('#!/usr/bin/env bash\nset -eu\ntouch "${!#}/task.log"\necho 0 > "${!#}/exit.status"\n')
            rsync.chmod(0o755)
            def collect(series, sub):
                return subprocess.run([str(collector), "J", series, sub], capture_output=True,
                                      env=dict(os.environ, PATH=tmp + ":" + os.environ["PATH"])).returncode
            self.assertEqual(0, collect("008-historical", "008-2"))
            self.assertEqual(0, collect("bt-001-check", "bt-001-1"))
            self.assertTrue((root / "eval/bt-001-check/raw/bt-001-1/task.log").exists())
            self.assertNotEqual(0, collect("bt-001-check", "001-2"))
            self.assertNotEqual(0, collect("bt-002-check", "bt-001-2"))


if __name__ == "__main__":
    unittest.main()
