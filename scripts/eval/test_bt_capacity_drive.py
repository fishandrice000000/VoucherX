"""容量驱动的夹具隔离、冻结时钟、HTTP 分路和校准审计回归。"""

import asyncio
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from bt_capacity_drive import Evidence, SLOTS, dispatch, split_rows
from bt_capacity_drive_calibration import audit, load
from bt_drive import Experiment, fixtures
from bt_drive_http import Client, Http, log
from bt_plan import arrivals, capacity_trial, make_row


class CapacityFixtureTests(unittest.IsolatedAsyncioTestCase):
    async def test_inventory_placement_and_revalidation(self):
        for stage in ("reference", "calibration"):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as tmp:
                trial = capacity_trial(stage, 150 if stage == "reference" else 300, 1)
                row = make_row(trial, "gate", 0, 0, "formal")
                d = Mock(out=Path(tmp))
                stores = AsyncMock()
                session_ids = [1, 3] if stage == "reference" else [1, 2, 3]
                stores.sql.return_value = "128 100000 0 1"
                with (
                    patch("bt_drive.publish", AsyncMock(side_effect=session_ids)) as publish,
                    patch("bt_drive.wait_for_admission", AsyncMock()) as ready,
                    patch("bt_drive.prepare_order", AsyncMock(return_value={
                        "id": 10, "paymentDeadline": "2026-01-01T00:00:00Z", "ticketId": 20,
                    })),
                ):
                    hot, version, warm = await fixtures(d, stores, trial, [row])
                self.assertEqual((1, 1, 1 if stage == "reference" else 2), (hot, version, warm))
                self.assertEqual([1] if stage == "reference" else [1, 2],
                                 [call.args[1] for call in ready.await_args_list])
                self.assertEqual(3, row["expectedSessionId"])
                self.assertEqual(["hot", "gate"] if stage == "reference" else ["hot", "warmup", "gate"],
                                 [call.args[2] for call in publish.await_args_list])
                receipt = json.loads((Path(tmp) / "fixtures.json").read_text())
                self.assertEqual(warm, receipt["warmupSessionId"])
                self.assertEqual(100_000, receipt["warmupInventory"]["quantity"])
                self.assertEqual(2 if stage == "reference" else 3, stores.sql.await_count)

    async def test_warmup_inventory_mismatch_stops_before_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            trial = capacity_trial("calibration", 300, 1)
            d = Mock(out=Path(tmp))
            stores = AsyncMock()
            stores.sql.side_effect = ["128 100000 0 1", "128 100000 0 1", "128 99999 0 1"]
            with (
                patch("bt_drive.publish", AsyncMock(side_effect=[1, 2])),
                patch("bt_drive.wait_for_admission", AsyncMock()),
                self.assertRaisesRegex(ValueError, "初始库存不符"),
            ):
                await fixtures(d, stores, trial, [])
            self.assertFalse((Path(tmp) / "fixtures.json").exists())


class CapacityDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_phases_keep_sessions_and_first_payment_keeps_lock_receipt_time(self):
        trial = capacity_trial("calibration", 300, 1)
        with tempfile.TemporaryDirectory() as tmp:
            d = AsyncMock()
            exp = Experiment(d, None, trial, 7, 1, Path(tmp), warm_session=9)
            self.addCleanup(exp.witness.close)
            self.addCleanup(exp.outcomes.close)
            exp.deadline = time.time_ns() + 10**9
            base = time.time_ns()
            for i, (phase, session) in enumerate((("warmup", 9), ("formal", 7), ("valley", 7))):
                row = make_row(trial, "purchase", i, 0, phase)
                rid = row["requestId"]
                d.call.side_effect = [
                    dict(status=202, body=dict(requestId=rid), returnedNs=base),
                    dict(status=200, body=dict(requestId=rid, progress="AWAITING_PAYMENT", order={"id": i}),
                         returnedNs=base + 300_000_000),
                    dict(status=200, body={}, returnedNs=base + 500_000_000, sentNs=base + 301_000_000),
                ]
                await exp.step(row, base - 1, None)
                await exp.close_tasks()
                purchase, poll, payment = d.call.await_args_list[-3:]
                self.assertEqual(f"/api/sessions/{session}/purchase-requests", purchase.args[3])
                self.assertEqual(base + 250_000_000, poll.kwargs["planned"])
                self.assertEqual(base + 300_000_000, payment.kwargs["planned"])
                self.assertEqual(["purchase", "poll-1", "pay"], [x.args[1] for x in [purchase, poll, payment]])

    async def test_overdue_dispatch_preserves_plan_timestamps_and_warmup_boundary(self):
        trial = capacity_trial("calibration", 300, 1)
        rows = [make_row(trial, "purchase", i, offset, phase)
                for i, (offset, phase) in enumerate(((-1000, "warmup"), (0, "formal"), (1000, "valley")))]
        exp = Mock()
        exp.step = AsyncMock()
        pending = []
        exp.spawn.side_effect = pending.append
        epoch = time.time_ns() - 10**9
        stop = epoch + 10_000_000
        await dispatch(exp, rows, epoch, stop)
        await asyncio.gather(*pending)
        self.assertEqual([epoch - 10**6, epoch, epoch + 10**6],
                         [call.args[1] for call in exp.step.await_args_list])
        self.assertEqual([epoch, stop, stop], [call.args[2] for call in exp.step.await_args_list])

    async def test_purchase_goes_out_while_follow_waits_and_wait_is_visible(self):
        trial = capacity_trial("calibration", 300, 1)
        row = make_row(trial, "purchase", 0, 0, "formal")
        rid = row["requestId"]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"BT_AUTH_SECRET": "offline-capacity"}):
            out = Path(tmp)
            evidence = Evidence(out)
            client = Client("http://127.0.0.1", out, capacity_slots=dict(SLOTS, follow=1),
                            source_ip="127.0.0.2", evidence=evidence)

            async def reply(method, path, headers, body, clock, stop):
                clock["socketReadyNs"] = time.time_ns()
                clock["sentNs"] = time.time_ns()
                return 200, {"requestId": rid}, "server"

            client.http.request = AsyncMock(side_effect=reply)
            try:
                await client.slot["follow"].acquire()
                planned = time.time_ns()
                follow = asyncio.create_task(client.call(
                    row, "poll-1", "GET", "/api/purchase-requests/" + rid, lane="follow", planned=planned,
                ))
                await asyncio.sleep(0)
                purchase = await client.call(row, "purchase", "POST", "/api/sessions/1/purchase-requests", primary=True)
                self.assertIsNotNone(purchase["sentNs"])
                self.assertFalse(follow.done())
                client.slot["follow"].release()
                polled = await follow
            finally:
                client.close()
                evidence.close()
            self.assertEqual(planned, polled["plannedNs"])
            self.assertLessEqual(planned, polled["dispatchNs"])
            self.assertGreater(polled["slotAcquiredNs"], polled["slotQueuedNs"])
            self.assertLess(purchase["sentNs"], polled["sentNs"])
            self.assertEqual({"purchase": 1, "follow": 1}, dict(client.peaks))
            self.assertEqual(2, len((out / "http.jsonl").read_text().splitlines()))

    async def test_expired_capacity_slot_has_plan_and_omission_but_no_send(self):
        trial = capacity_trial("calibration", 300, 1)
        row = make_row(trial, "purchase", 0, 0, "formal")
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"BT_AUTH_SECRET": "offline-capacity"}):
            out = Path(tmp)
            evidence = Evidence(out)
            client = Client("http://127.0.0.1", out, capacity_slots=SLOTS,
                            source_ip="127.0.0.2", evidence=evidence)
            client.http.request = AsyncMock()
            try:
                planned = time.time_ns() - 1_000_000
                stop = planned + 1000
                await client.call(row, "purchase", "POST", "/fixture", planned=planned, stop=stop)
                client.http.request.assert_not_awaited()
            finally:
                client.close()
                evidence.close()
            event = json.loads((out / "http.jsonl").read_text())
            self.assertEqual(planned, event["plannedNs"])
            self.assertTrue(event["omitted"])
            self.assertIsNone(event["sentNs"])

    async def test_source_sockets_share_budget_with_reused_connections_and_refill_on_close(self):
        peers = []

        async def reply(reader, writer):
            try:
                peers.append(writer.get_extra_info("peername")[0])
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                await writer.drain()
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
            except asyncio.IncompleteReadError:
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(reply, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = Http(f"http://127.0.0.1:{port}", source_ip="127.0.0.2")
        async with server:
            try:
                await client.prepare_source_sockets(2)
                self.assertFalse(peers)
                for expected_ready in (1, 2, 1):
                    clock = {}
                    status, _, _ = await client.request("GET", "/", {}, None, clock, None)
                    self.assertEqual(200, status)
                    self.assertLessEqual(clock["socketReadyNs"], clock["sentNs"])
                    self.assertEqual(expected_ready, len(client.sources.prepared))
                self.assertEqual(["127.0.0.2"] * 2, peers)
                self.assertEqual(2, client.sources.stats()["acquired"])
                self.assertEqual(1, client.sources.stats()["peakCheckedOut"])
            finally:
                client.close()

    def test_partition_preserves_order_and_each_primary_once(self):
        trial = capacity_trial("calibration", 300, 1)
        rows = [make_row(trial, lane, i, i, "formal") for i in range(7) for lane in ("purchase", "gate")]
        a, b = split_rows(rows, 2)
        self.assertEqual(rows[0:2] + rows[4:6] + rows[8:10] + rows[12:14], a)
        self.assertEqual(rows[2:4] + rows[6:8] + rows[10:12], b)


class CapacityCalibrationTests(unittest.TestCase):
    def test_loopback_identity_is_disjoint_from_business_calibration(self):
        trial = capacity_trial("calibration", 300, 1)
        loopback = list(load(trial))
        business = list(arrivals(trial))
        for key in ("actionId", "accountId", "requestId", "attemptId", "checkInNo"):
            with self.subTest(key=key):
                self.assertFalse({row[key] for row in loopback} & {row[key] for row in business})

    def test_missing_derived_poll_and_server_receive_fail_calibration(self):
        trial = capacity_trial("calibration", 300, 1)
        row = make_row(trial, "purchase", 0, 0, "formal")
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / "actions.jsonl").touch()
            (out / "server.jsonl").touch()
            with (out / "http.jsonl").open("x") as stream:
                log(stream, dict(
                    row, status=202, sentNs=11, returnedNs=12, plannedNs=10, lane="purchase", path="/purchase",
                    body=dict(requestId=row["requestId"]), serverReceivedAt="missing", slotAcquiredNs=10,
                    slotQueuedNs=10,
                ))
            answer = audit(out, [row], [])
        self.assertFalse(answer["passed"])
        for reason in ("derived-plans", "sent-or-missing", "server-receipt-count", "http-receipt", "workers-exit"):
            self.assertIn(reason, answer["failures"])
