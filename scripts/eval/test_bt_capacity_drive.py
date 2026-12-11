"""容量驱动的夹具隔离、冻结时钟、HTTP 分路和校准审计回归。"""

import asyncio
from collections import deque
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from bt_capacity_drive import Evidence, SLOTS, WORKER_CPUS, add_fixture_overlap, dispatch, split_rows, workers
from bt_capacity_drive_calibration import audit, load
from bt_drive import Experiment, fixtures, mark_readiness
from bt_drive_http import Client, Http, log
from bt_plan import FAST_RUN_PROFILE, arrivals, capacity_trial, make_row, trial_config


class CapacityFixtureTests(unittest.IsolatedAsyncioTestCase):
    async def test_fast_gate_reserve_is_independent_of_warmup_and_hot_inventory(self):
        cases = (
            (capacity_trial("calibration", 300, 1, run_profile=FAST_RUN_PROFILE), True, True),
            (trial_config("bt-002", 1, run_profile=FAST_RUN_PROFILE), False, True),
            (trial_config("bt-003", 1, run_profile=FAST_RUN_PROFILE), False, True),
            (trial_config("bt-002", 3, run_profile=FAST_RUN_PROFILE), False, False),
        )
        for trial, separate_warmup, fast_gate in cases:
            with self.subTest(trial=trial["batch"], fast=fast_gate), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp)
                d = Mock(out=out)
                stores = AsyncMock()
                f = trial["fixtures"]
                initial = f"{f['buckets']} {f['quantity']} {int(f['omitBuckets'])} 1"
                reads = [initial]
                if fast_gate:
                    reads.append("128 10000 0 1")
                if separate_warmup:
                    reads.extend((initial, initial))
                stores.sql.side_effect = reads
                gates = [make_row(trial, "gate", i, offset, phase)
                         for i, (offset, phase) in enumerate(((-90_000_000, "warmup"), (0, "formal"), (180_000_000, "valley")))]
                bought = make_row(trial, "purchase", 0, 0, "formal")
                with (
                    patch("bt_drive.publish", AsyncMock(side_effect=[1, 2, 3])) as publish,
                    patch("bt_drive.wait_for_admission", AsyncMock()),
                    patch("bt_drive.prepare_order", AsyncMock(return_value={
                        "id": 10, "paymentDeadline": "2026-01-01T00:00:00Z", "ticketId": 20,
                    })) as prepare,
                ):
                    hot, _, warm = await fixtures(d, stores, trial, [bought, *gates])
                gate_publish, = [call for call in publish.await_args_list if call.args[2] == "gate"]
                self.assertEqual((10_000 if fast_gate else 128, 128), gate_publish.args[3:])
                self.assertNotIn(gates[0]["expectedSessionId"], (hot, warm))
                self.assertEqual(3, prepare.await_count)
                self.assertEqual(fast_gate, all("purchase_pace" in call.kwargs for call in prepare.await_args_list))
                receipt = json.loads((out / "fixtures.json").read_text())
                if fast_gate:
                    self.assertEqual(10_000, receipt["gateInventory"]["quantity"])
                    self.assertEqual(3, receipt["preparedGateTickets"])
                else:
                    self.assertNotIn("gateInventory", receipt)
                self.assertNotIn("expectedTicketId", bought)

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


class CapacityReadinessTests(unittest.IsolatedAsyncioTestCase):
    def test_worker_flushes_raw_files_before_exiting_without_joining_socket_threads(self):
        program = """
import asyncio, collections, sys, threading, time
from pathlib import Path
from unittest.mock import Mock
import bt_capacity_drive as drive
from bt_plan import capacity_trial

def client(*args, evidence, timeouts, **kwargs):
    async def prepare(reserve):
        threading.Thread(target=threading.Event().wait).start()
        evidence.write("actions", {"prepared": reserve})
        if sys.argv[2] == "error":
            raise ValueError("socket preparation failed")

    return Mock(http=Mock(prepare_source_sockets=prepare, sources=None), timeouts=timeouts,
                peaks=collections.Counter(), close=threading.Event().wait)

drive.Client = client
now = time.time_ns()
pipe = Mock()
pipe.recv.return_value = (now, now)
cpu = min(drive.os.sched_getaffinity(0))
drive.worker(pipe, cpu, "127.0.0.2", "http://127.0.0.1", Path(sys.argv[1]),
             capacity_trial("coarse", 150, 1), [], 1, 2, 1, {"purchase": 2})
"""
        for mode, code in (("ok", 0), ("error", 1)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                run = subprocess.run([sys.executable, "-B", "-c", program, tmp, mode],
                                     cwd=Path(__file__).parent, capture_output=True, timeout=8, text=True)
                self.assertEqual(code, run.returncode, run.stderr)
                result = json.loads((Path(tmp) / "result.json").read_text())
                self.assertEqual({"prepared": 2}, json.loads((Path(tmp) / "actions.jsonl").read_text()))
                if code == 0:
                    self.assertLessEqual(result["httpFinishedNs"], result["evidenceFlushedNs"])
                else:
                    self.assertIn("socket preparation failed", run.stderr)
                    self.assertNotIn("httpFinishedNs", result)

    def fake_processes(self, out):
        processes = {}
        pending = deque()
        ctx = Mock()

        def pipe():
            parent, child = Mock(), Mock()
            pending.append(parent)
            return parent, child

        def process(target, args):
            cpu, part, sessions = args[1], args[6], args[7:10]
            self.assertIsNone(part)
            self.assertEqual((None, None, None), sessions)
            parent = pending.popleft()
            proc = Mock(exitcode=None)
            timings, incoming = {}, deque()

            def binding_finished():
                mark_readiness(timings, "bindingFinished")
                incoming.append(("bindingFinished", timings["bindingFinished"]))

            def start():
                mark_readiness(timings, "bindingStarted")
                incoming.append(("bindingStarted", timings["bindingStarted"]))

            def send(message):
                if len(message) == 4:
                    self.assertFalse((out / "run.json").exists())
                    plan, hot, warm, version = message
                    self.assertTrue(plan.is_file())
                    self.assertEqual((11, 12, 1), (hot, warm, version))
                    mark_readiness(timings, "ready")
                    incoming.append(("ready", dict(cpus=[cpu], openFiles=4096, readiness=timings)))
                else:
                    self.assertTrue((out / "run.json").is_file())
                    proc.exitcode = 0

            proc.start.side_effect = start
            proc.is_alive.side_effect = lambda: proc.exitcode is None
            proc.terminate.side_effect = lambda: setattr(proc, "exitcode", -15)
            parent.poll.side_effect = lambda: bool(incoming)
            parent.recv.side_effect = incoming.popleft
            parent.send.side_effect = send
            processes[cpu] = proc, parent, binding_finished
            return proc

        ctx.Pipe.side_effect = pipe
        ctx.Process.side_effect = process
        return ctx, processes

    async def test_socket_preparation_overlaps_fixture_and_clock_waits_for_the_final_acks(self):
        trial = capacity_trial("coarse", 150, 1, run_profile=FAST_RUN_PROFILE)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            ctx, procs = self.fake_processes(out)
            readiness = dict(fixture={}, driver={})

            async def prepare():
                self.assertEqual(set(WORKER_CPUS), set(procs))
                self.assertTrue(all(proc.start.called for proc, _, _ in procs.values()))
                mark_readiness(readiness["fixture"], "started")
                for _, parent, complete in procs.values():
                    parent.send.assert_not_called()
                    complete()
                (out / "plan.jsonl").touch()
                mark_readiness(readiness["fixture"], "finished")
                return 11, 1, 12

            with (
                patch("bt_capacity_drive.os.sched_getaffinity", return_value=set(WORKER_CPUS)),
                patch("bt_capacity_drive.multiprocessing.get_context", return_value=ctx),
                patch("bt_capacity_drive.until", AsyncMock()) as until,
            ):
                receipts = await workers(out, trial, [], "http://127.0.0.1", None, None, None,
                                         SLOTS, {}, prepare_fixtures=prepare, readiness=readiness)
            add_fixture_overlap(readiness)
            run = json.loads((out / "run.json").read_text())
            until.assert_awaited_once_with(run["stopNs"])
            self.assertEqual([0, 0], [receipt["exitCode"] for receipt in receipts])
            self.assertEqual(run["prepStartNs"], readiness["fixture"]["started"]["atNs"])
            timing = readiness["driver"]
            self.assertEqual(run["preparedNs"], timing["joined"]["atNs"])
            self.assertLessEqual(timing["released"]["atNs"], run["warmupStartNs"])
            for cpu, times in timing["workers"].items():
                self.assertGreater(timing["fixtureOverlap"][cpu]["durationNs"], 0)
                self.assertGreaterEqual(times["ready"]["atNs"], timing["planReady"]["atNs"])
                self.assertLessEqual(times["ready"]["atNs"], run["preparedNs"])

    async def test_failed_fixture_reaps_both_unreleased_workers_and_keeps_receipts(self):
        trial = capacity_trial("coarse", 150, 1, run_profile=FAST_RUN_PROFILE)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            ctx, procs = self.fake_processes(out)
            readiness = dict(fixture={}, driver={})

            async def prepare():
                for _, _, complete in procs.values():
                    complete()
                with (out / "http.jsonl").open("w") as stream:
                    stream.write('{"phase":"fixture"}\n')
                raise ValueError("fixture stopped")

            with (
                patch("bt_capacity_drive.os.sched_getaffinity", return_value=set(WORKER_CPUS)),
                patch("bt_capacity_drive.multiprocessing.get_context", return_value=ctx),
                self.assertRaisesRegex(ValueError, "fixture stopped"),
            ):
                await workers(out, trial, [], "http://127.0.0.1", None, None, None,
                              SLOTS, {}, prepare_fixtures=prepare, readiness=readiness)
            self.assertFalse((out / "run.json").exists())
            self.assertEqual('{"phase":"fixture"}\n', (out / "http.jsonl").read_text())
            self.assertEqual([-15, -15], [r["exitCode"]
                                          for r in json.loads((out / "driver-workers.json").read_text())])
            for proc, parent, _ in procs.values():
                parent.send.assert_not_called()
                proc.terminate.assert_called_once()
                proc.join.assert_called_once()

    async def test_bind_timeout_cancels_preparation_without_releasing_either_worker(self):
        trial = capacity_trial("coarse", 150, 1, run_profile=FAST_RUN_PROFILE)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            ctx, procs = self.fake_processes(out)
            readiness = dict(fixture={}, driver={})
            idle = asyncio.Event()
            closed = asyncio.Event()
            clock = Mock(wraps=time)
            clock.monotonic.return_value = 0

            async def prepare():
                try:
                    clock.monotonic.return_value = 241
                    await idle.wait()
                finally:
                    closed.set()

            with (
                patch("bt_capacity_drive.os.sched_getaffinity", return_value=set(WORKER_CPUS)),
                patch("bt_capacity_drive.multiprocessing.get_context", return_value=ctx),
                patch("bt_capacity_drive.time", clock),
                self.assertRaisesRegex(TimeoutError, "预绑回执"),
            ):
                await workers(out, trial, [], "http://127.0.0.1", None, None, None,
                              SLOTS, {}, prepare_fixtures=prepare, readiness=readiness)
            self.assertTrue(closed.is_set())
            self.assertFalse((out / "run.json").exists())
            for proc, parent, _ in procs.values():
                parent.send.assert_not_called()
                proc.join.assert_called_once()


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
