"""使用离线 HTTP 回包夹具验证计划、真实写出时刻、超时和并发控制。"""

import asyncio
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch
from bt_drive_http import Client
from bt_plan import capacity_trial, http_timeouts, make_row, outbox_trial, trial_config, validate_capacity_trial


class FixtureTests(unittest.IsolatedAsyncioTestCase):
    async def test_gate_preparation_refills_a_slot_while_an_initial_order_is_pending(self):
        from bt_fixture import GATE_PREPARE_INFLIGHT, prepare_gate_orders

        limit = GATE_PREPARE_INFLIGHT
        full = asyncio.Event()
        refill = asyncio.Event()
        release_initial = asyncio.Event()
        release_slow = asyncio.Event()
        started = []
        active = set()
        peak = 0

        async def prepare(row, *, purchase_pace):
            nonlocal peak
            self.assertTrue(callable(purchase_pace))
            started.append(row)
            active.add(row)
            peak = max(peak, len(active))
            if len(active) == limit:
                full.set()
            try:
                if row == 0:
                    await release_slow.wait()
                elif row < limit:
                    await release_initial.wait()
                else:
                    self.assertIn(0, active)
                    refill.set()
            finally:
                active.remove(row)

        operation = asyncio.create_task(prepare_gate_orders(list(range(limit + 2)), prepare))
        try:
            await asyncio.wait_for(full.wait(), 2)
            self.assertEqual(limit, len(started))
            release_initial.set()
            await asyncio.wait_for(refill.wait(), 2)
            self.assertFalse(operation.done())
        finally:
            release_slow.set()
            release_initial.set()
            await operation
        self.assertEqual(list(range(limit + 2)), started)
        self.assertEqual(limit, peak)

    async def test_failed_gate_order_cancels_the_entire_outstanding_set(self):
        from bt_fixture import GATE_PREPARE_INFLIGHT, prepare_gate_orders

        full = asyncio.Event()
        blocked = asyncio.Event()
        started, finished = set(), set()

        async def prepare(row, *, purchase_pace):
            started.add(row)
            if len(started) == GATE_PREPARE_INFLIGHT:
                full.set()
            try:
                if row == 0:
                    await full.wait()
                    raise ValueError("fixture failed")
                await blocked.wait()
            finally:
                finished.add(row)

        with self.assertRaisesRegex(ValueError, "fixture failed"):
            await asyncio.wait_for(prepare_gate_orders(list(range(GATE_PREPARE_INFLIGHT + 1)), prepare), 2)
        self.assertEqual(set(range(GATE_PREPARE_INFLIGHT)), started)
        self.assertEqual(started, finished)

    async def test_gate_purchase_pacer_spreads_retries_without_credit_for_idle_time(self):
        from bt_fixture import GATE_PREPARE_PER_SECOND, GatePurchasePacer

        now = 1.0
        sends = []

        async def sleep(delay):
            nonlocal now
            now += delay

        async def send():
            await pacer.before_send()
            sends.append(now)

        pacer = GatePurchasePacer()
        with patch("bt_fixture.monotonic", side_effect=lambda: now), patch("bt_fixture.asyncio.sleep", sleep):
            await asyncio.gather(send(), send())
            now = 10.0
            await asyncio.gather(send(), send())
        interval = 1 / GATE_PREPARE_PER_SECOND
        self.assertEqual([1.0, 1.0 + interval, 10.0, 10.0 + interval], sends)

    async def test_fast_gate_fixture_preserves_original_retry_lookup_and_payment(self):
        from bt_fixture import prepare_order

        trial = trial_config("bt-002", 1)
        row = make_row(trial, "gate", 0, 0, "formal")
        locked = dict(id=1, purchaseRequestId=row["requestId"], status="AWAITING_PAYMENT")
        issued = dict(locked, status="ISSUED", ticketId=7)
        client = AsyncMock()
        client.call.side_effect = [
            dict(status=503, body={}),
            dict(status=202, body={}),
            dict(status=200, body=dict(order=locked)),
            dict(status=200, body={}),
            dict(status=200, body=dict(order=issued)),
        ]
        pace = AsyncMock()
        with patch("bt_fixture.asyncio.sleep") as sleep:
            self.assertEqual(issued, await prepare_order(client, row, 3, True, purchase_pace=pace))
        calls = client.call.await_args_list
        self.assertEqual(["prepare-post-0", "prepare-post-1", "prepare-get-0", "prepare-pay", "prepare-get-1"],
                         [call.args[1] for call in calls])
        self.assertEqual([{"requestId": row["requestId"]}] * 2, [call.args[4] for call in calls[:2]])
        self.assertEqual([pace, pace, None, None, None], [call.kwargs.get("before_send") for call in calls])
        self.assertTrue(all(call.kwargs["record_cancelled"] for call in calls))
        self.assertEqual([0.25] * 3, [call.args[0] for call in sleep.await_args_list])

    async def test_fixture_waits_for_a_late_lock_without_submitting_again(self):
        from bt_fixture import prepare_order

        row = make_row(trial_config("bt-002", 1), "purchase", 0, 0, "formal")
        order = {"purchaseRequestId": row["requestId"], "status": "AWAITING_PAYMENT"}
        now = 0.0

        async def advance(pause):
            nonlocal now
            now += pause

        async def reply(row, action, method, *args):
            if method == "POST":
                return {"status": 202, "body": {"status": "PENDING"}}
            return {"status": 200, "body": {"order": order} if now >= 41.25 else {"status": "PENDING"}}

        client = AsyncMock()
        client.call.side_effect = reply
        with patch("bt_fixture.monotonic", side_effect=lambda: now), patch("bt_fixture.asyncio.sleep", side_effect=advance):
            self.assertEqual(order, await prepare_order(client, row, 1, False))
        methods = [call.args[2] for call in client.call.await_args_list]
        self.assertEqual(1, methods.count("POST"))
        self.assertEqual(165, methods.count("GET"))


class HttpTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_fixture_http_retains_its_actual_send_and_action(self):
        row = make_row(trial_config("bt-002", 1), "gate", 0, 0, "fixture")
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"BT_AUTH_SECRET": "offline"}):
            out = Path(tmp)
            d = Client("http://127.0.0.1", out)
            started = asyncio.Event()
            waiting = asyncio.Event()

            async def reply(method, path, headers, body, clock, stop, *, before_send):
                await before_send()
                clock["sentNs"] = 100
                started.set()
                await waiting.wait()

            d.http.request = reply
            pace = AsyncMock()
            task = asyncio.create_task(d.call(row, "prepare-post-0", "POST", "/fixture",
                                              before_send=pace, record_cancelled=True))
            try:
                await asyncio.wait_for(started.wait(), 2)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                d.close()
            event = json.loads((out / "http.jsonl").read_text())
            action = json.loads((out / "actions.jsonl").read_text())
            self.assertTrue(event["cancelled"])
            self.assertEqual(100, event["sentNs"])
            self.assertEqual(action["actionId"], event["actionId"])
            pace.assert_awaited_once()

    async def test_receipt_round_trip_is_limited_to_the_same_original_and_actor(self):
        from bt_drive_http import PURCHASE_RECEIPT
        from unittest.mock import AsyncMock

        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"BT_AUTH_SECRET": "offline"}):
            first = make_row(trial_config("bt-002", 1), "purchase", 0, 0, "formal")
            rid = first["requestId"]
            out = Path(tmp)
            client = Client("http://127.0.0.1", out)
            self.addCleanup(client.close)

            async def reply(method, path, headers, body, clock, stop):
                clock["sentNs"] = time.time_ns()
                if method == "POST":
                    clock["purchaseReceipt"] = "private-receipt"
                    return 202, {"requestId": rid}, None
                return 200, {"requestId": rid}, None

            client.http.request = AsyncMock(side_effect=reply)
            await client.call(first, "purchase", "POST", "/api/sessions/1/purchase-requests")
            await client.call(first, "poll-1", "GET", f"/api/purchase-requests/{rid}")
            await client.call(dict(first, accountId=first["accountId"] + 1), "poll-2", "GET", f"/api/purchase-requests/{rid}")
            self.assertEqual("private-receipt", client.http.request.await_args_list[1].args[2][PURCHASE_RECEIPT])
            self.assertNotIn(PURCHASE_RECEIPT, client.http.request.await_args_list[2].args[2])
            client.events.flush()
            raw = (out / "http.jsonl").read_text()
            self.assertNotIn("private-receipt", raw)
            sent, follow, other = [json.loads(line) for line in raw.splitlines()]
            self.assertTrue(sent["receiptReceived"])
            self.assertTrue(follow["receiptSent"])
            self.assertNotIn("receiptSent", other)

    async def test_user_payment_timeout_matches_frozen_plan_for_both_clients(self):
        legacy = capacity_trial("coarse", 150, 1, async_confirmation=False)
        current = capacity_trial("coarse", 150, 1)
        validate_capacity_trial(legacy)
        validate_capacity_trial(current)
        self.assertEqual({"default": 4000, "payment": 4000}, http_timeouts(legacy))
        wanted = {"default": 4000, "payment": 5000}
        self.assertEqual(wanted, http_timeouts(current))
        self.assertEqual(wanted, http_timeouts(outbox_trial(trial_config("bt-009", 1))))
        row = make_row(current, "payment", 0, 0, "formal")
        for mode in (None, {"payment": 1, "follow": 1, "control": 1}):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp, patch.dict(
                os.environ, {"BT_AUTH_SECRET": "offline"}
            ):
                d = Client("http://127.0.0.1", Path(tmp), capacity_slots=mode, timeouts=wanted)
                try:
                    async def stub(method, path, headers, body, clock, stop):
                        clock["sentNs"] = time.time_ns()
                        if path.endswith("/payments"):
                            raise TimeoutError("客户端先到期")
                        return 200, {}, None

                    d.http.request = stub
                    timer_name = "timeout" if mode else "wait_for"
                    with patch(f"bt_drive_http.asyncio.{timer_name}", wraps=getattr(asyncio, timer_name)) as timer:
                        expired = await d.call(row, "payment", "POST", "/api/orders/1/payments", lane="payment")
                        self.assertEqual((0, "TimeoutError"), (expired["status"], expired["body"]["error"]))
                        self.assertEqual(5000, expired["clientTimeoutMs"])
                        returned = await d.call(row, "get", "GET", "/api/purchase-requests/x", lane="follow")
                        self.assertEqual(4000, returned["clientTimeoutMs"])
                        self.assertEqual([5, 4], [call.args[-1] for call in timer.call_args_list])
                finally:
                    d.close()

    async def test_follow_budget_is_independent_of_regular_and_payment_slots(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = Client("http://127.0.0.1", Path(tmp), slots=256, follow_slots=2)
            self.addCleanup(client.close)
            for _ in range(2):
                await client.slot["follow"].acquire()
            self.assertTrue(client.slot["follow"].locked())
            for _ in range(128):
                await client.slot["payment"].acquire()
            self.assertTrue(client.slot["payment"].locked())
            for _ in range(256):
                self.assertFalse(client.slot["purchase"].locked())
                await client.slot["purchase"].acquire()
            self.assertTrue(client.slot["purchase"].locked())

    async def test_trial_overrides_only_purchase_and_payment(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = Client("http://127.0.0.1", Path(tmp), slots=256, follow_slots=512,
                            purchase_slots=512, payment_slots=256)
            self.addCleanup(client.close)
            for lane, cap in (("purchase", 512), ("payment", 256), ("follow", 512), ("gate", 256)):
                for _ in range(cap):
                    self.assertFalse(client.slot[lane].locked())
                    await client.slot[lane].acquire()
                self.assertTrue(client.slot[lane].locked())

    async def test_slow_follow_does_not_block_new_post_or_overlap_same_original(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"BT_AUTH_SECRET": "offline"}):
            row = make_row(trial_config("bt-009", 1), "purchase", 0, 0, "formal")
            out = Path(tmp)
            client = Client("http://127.0.0.1", out)
            active = 0
            peak = 0
            entered = asyncio.Event()
            release = asyncio.Event()

            async def stub(method, path, headers, body, clock, stop):
                nonlocal active, peak
                clock["sentNs"] = time.time_ns()
                if method == "GET":
                    active += 1
                    peak = max(peak, active)
                    entered.set()
                    await release.wait()
                    active -= 1
                return 200, {}, None

            client.http.request = stub
            first = asyncio.create_task(client.call(row, "poll-1", "GET", "/api/purchase-requests/x"))
            await entered.wait()
            second = asyncio.create_task(
                client.call(row, "recovery", "GET", "/api/purchase-requests/x", lane="recovery")
            )
            await asyncio.wait_for(
                client.call(row, "purchase", "POST", "/api/sessions/1/purchase-requests"), 0.2
            )
            release.set()
            await asyncio.gather(first, second)
            client.close()
            self.assertEqual(peak, 1)
            events = [json.loads(l) for l in (out / "http.jsonl").read_text().splitlines()]
            self.assertEqual(events[0]["action"], "purchase")
            self.assertTrue(all(e["plannedNs"] <= e["sentNs"] <= e["returnedNs"] for e in events))
            self.assertEqual(
                {e["actionId"] for e in events},
                {json.loads(l)["actionId"] for l in (out / "actions.jsonl").read_text().splitlines()},
            )

    async def test_connection_failure_is_not_real_dispatch(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"BT_AUTH_SECRET": "offline"}):
            row = make_row(trial_config("bt-009", 1), "purchase", 0, 0, "formal")
            client = Client("http://127.0.0.1:1", Path(tmp))

            def failed(*args, **kwargs):
                raise ConnectionRefusedError("fixture")

            with patch("asyncio.open_connection", failed):
                receipt = await client.call(row, "purchase", "POST", "/example")
            client.close()
            self.assertIsNone(receipt["sentNs"])
            self.assertTrue(receipt["omitted"])
            self.assertEqual(receipt["requestId"], row["requestId"])


class TargetSmokeTests(unittest.IsolatedAsyncioTestCase):
    async def test_broker_unknown_continues_with_read_only_observation(self):
        from unittest.mock import AsyncMock, Mock
        from bt_drive import Experiment

        trial = trial_config("bt-002", 1)
        row = make_row(trial, "purchase", 0, 0, "formal")
        with tempfile.TemporaryDirectory() as tmp:
            client = AsyncMock()
            client.call.return_value = {"status": 503, "body": {"code": "OUTCOME_UNKNOWN"}, "returnedNs": 8}
            exp = Experiment(client, AsyncMock(), trial, 1, 1, Path(tmp))
            try:
                exp.follow_once = Mock()
                await exp.step(row, 0, None)
                client.call.assert_awaited_once()
                exp.follow_once.assert_called_once_with(row, True, received=8)
                self.assertFalse(exp.unresolved)
            finally:
                exp.witness.close()
                exp.outcomes.close()

    async def test_only_real_202_and_no_persisted_decision_enable_eight_repeats(self):
        from unittest.mock import AsyncMock
        from bt_drive import Experiment
        from bt_plan import arrivals

        trial = trial_config("bt-001", 1, "smoke")
        (original,) = arrivals(trial)
        with tempfile.TemporaryDirectory() as tmp:
            stores = AsyncMock()
            stores.witness.return_value = {"db": {"outcomes": 0, "status": None, "orders": 0, "tickets": 0}}
            client = AsyncMock()
            client.control.return_value = {"status": 200, "body": {}}
            e = Experiment(client, stores, trial, 1, 1, Path(tmp))
            try:
                await e.observe_target(original, {"status": 503})
                stores.witness.assert_not_awaited()
                await e.observe_target(original, {"status": 202})
                stores.witness.assert_awaited_once()
                self.assertEqual(
                    [args.args[1] for args in client.call.await_args_list],
                    [f"repeat-{n}" for n in range(1, 9)],
                )
                client.control.assert_awaited_once_with(
                    "POST", "/internal/eval/release/" + original["requestId"], None
                )
            finally:
                e.witness.close()
                e.outcomes.close()

    async def test_lost_reservation_has_one_post_and_read_only_recovery(self):
        from unittest.mock import AsyncMock, Mock
        from bt_drive import Experiment
        from bt_plan import arrivals

        trial = trial_config("bt-005", 1, "smoke")
        (original,) = arrivals(trial)
        with tempfile.TemporaryDirectory() as tmp:
            stores = AsyncMock()
            stores.witness.return_value = {"db": {"outcomes": 0}, "redis": {"owner": original["requestId"]}}
            client = AsyncMock()
            client.call.return_value = {"status": 503, "body": {"code": "OUTCOME_UNKNOWN"}}
            e = Experiment(client, stores, trial, 1, 1, Path(tmp))
            try:
                e.follow_once = Mock()
                await e.step(original, 0, None)
                self.assertEqual([x.args[1] for x in client.call.await_args_list], ["purchase", "fault-get"])
                e.follow_once.assert_called_once_with(original, False)
                stores.witness.assert_awaited_once_with(original, 1, 1, redis=True)
            finally:
                e.witness.close()
                e.outcomes.close()


class ParallelDriverTests(unittest.TestCase):
    def test_each_lane_keeps_slots_on_every_worker_and_retains_arrival_order(self):
        from bt_drive_parallel import CPUS, SLOTS, split_streams

        self.assertEqual(64, sum(SLOTS.values()))
        self.assertEqual({8, 12, 14, 16}, set(CPUS))
        rows = [
            {"action": lane, "seq": n} for n in range(32) for lane in SLOTS if n < 20 or lane == "purchase"
        ]
        groups = split_streams(rows)
        for worker, part in enumerate(groups):
            for lane, limit in SLOTS.items():
                self.assertGreater(limit, 0)
                self.assertEqual(
                    [r for r in rows if r["action"] == lane][worker::4],
                    [r for r in part if r["action"] == lane],
                )
            self.assertEqual(sorted(part, key=lambda r: r["seq"]), part)


class PaymentObservationTests(unittest.IsolatedAsyncioTestCase):
    async def test_first_visible_lock_pays_once_and_stops_before_ticket_poll(self):
        from unittest.mock import AsyncMock
        from bt_drive import Experiment

        for batch in ("bt-002", "bt-003"):
            with self.subTest(batch=batch), tempfile.TemporaryDirectory() as tmp:
                t = trial_config(batch, 1)
                r = make_row(t, "purchase", 0, 0, "formal")
                client = AsyncMock()
                now = time.time_ns()
                pending = dict(requestId=r["requestId"], progress="PENDING")
                locked = dict(pending, progress="AWAITING_PAYMENT", order={"id": 13})
                client.call.side_effect = [
                    dict(status=200, body=pending, returnedNs=now + 300_000_000),
                    dict(status=200, body=locked, returnedNs=now + 600_000_000),
                    dict(status=0, body={"error": "TimeoutError"}, sentNs=now + 610_000_000,
                         returnedNs=now + 4_610_000_000),
                ]
                exp = Experiment(client, AsyncMock(), t, 1, 1, Path(tmp))
                self.addCleanup(exp.witness.close)
                self.addCleanup(exp.outcomes.close)
                exp.deadline = now + 10_000_000_000
                await exp.follow(r, True, received=now)
                calls = client.call.await_args_list
                self.assertEqual(["poll-1", "poll-2", "pay"], [call.args[1] for call in calls])
                self.assertEqual([now + 250_000_000, now + 550_000_000], [c.kwargs["planned"] for c in calls[:2]])
                self.assertEqual("/api/orders/13/payments", calls[2].args[3])

    async def test_late_channel_charge_extends_issue_observation_without_http(self):
        from unittest.mock import AsyncMock
        from bt_drive import Experiment, NS

        with tempfile.TemporaryDirectory() as tmp:
            stores = AsyncMock()
            stores.mock_status.side_effect = [{"lastPaidAt": t} for t in ("10", "20", "20")]
            exp = Experiment(AsyncMock(), stores, trial_config("bt-002", 1), 1, 1, Path(tmp))
            self.addCleanup(exp.witness.close)
            self.addCleanup(exp.outcomes.close)
            exp.payments["R"] = {"sentNs": 9 * NS}
            with patch("bt_drive.time.time_ns", side_effect=[12 * NS, 70 * NS, 80 * NS]), patch("bt_drive.until") as wait:
                obs = await exp.wait_for_issue_commits()
            self.assertEqual([70 * NS, 80 * NS], [c.args[0] for c in wait.await_args_list])
            self.assertEqual(80 * NS, obs["deadlineNs"])
            exp.d.call.assert_not_awaited()

    async def test_fast_issue_observation_requires_a_read_started_after_updated_deadline(self):
        from bt_drive import Experiment, NS
        from bt_plan import FAST_RUN_PROFILE

        with tempfile.TemporaryDirectory() as tmp:
            stores = AsyncMock()
            stores.mock_status.side_effect = [{"lastPaidAt": t} for t in ("10", "20", "20")]
            trial = trial_config("bt-002", 1, run_profile=FAST_RUN_PROFILE)
            exp = Experiment(AsyncMock(), stores, trial, 1, 1, Path(tmp))
            self.addCleanup(exp.witness.close)
            self.addCleanup(exp.outcomes.close)
            exp.latest_payment_sent_ns = 12 * NS
            timestamps = [tick * NS for tick in (41, 43, 43, 46, 50, 53)]
            with patch("bt_drive.time.time_ns", side_effect=timestamps), patch("bt_drive.until") as wait:
                observation = await exp.wait_for_issue_commits()
            self.assertEqual([42 * NS, 50 * NS], [c.args[0] for c in wait.await_args_list])
            self.assertEqual(dict(
                lastPaymentSentNs=12 * NS, lastChannelPaidNs=20 * NS, deadlineNs=50 * NS,
                observedNs=53 * NS, channelReadStartedNs=50 * NS, channelReadFinishedNs=53 * NS,
            ), observation)
            self.assertEqual(3, stores.mock_status.await_count)

    async def test_recovery_deadline_uses_actual_matching_proxy_close(self):
        from bt_drive import observed_wire_release

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "proxy.jsonl"
            path.write_text('{"event":"window-close","kind":"mock-pay","ns":7}\n')
            offset = path.stat().st_size
            with path.open("a") as stream:
                stream.write('{"event":"window-close","kind":"mq-lock","ns":9}\n')
                stream.write('{"event":"window-close","kind":"mock-pay","ns":12}\n')
            self.assertEqual(12, await observed_wire_release(path, offset, "mock-pay"))

    async def test_observation_and_later_close_are_independent_and_late_ids_survive(self):
        from unittest.mock import AsyncMock
        from bt_fixture import payment_window, finish_payment_drain

        deadline = 100
        before = [
            dict(requestId=r, orderId=i + 1, status="PAYMENT_VERIFYING", paymentDeadlineNs=deadline)
            for i, r in enumerate(("on-time", "late", "still-unknown", "lost"))
        ]

        def end_state(i, status, returned):
            return dict(before[i], status=status, returnedNs=returned)

        after = [
            end_state(0, "CLOSED", deadline + 1),
            end_state(1, "CLOSED", deadline + 60_000_000_001),
            end_state(2, "CLOSE_VERIFYING", None),
        ]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("bt_fixture.payment_states", new_callable=AsyncMock, side_effect=[before, after]),
        ):
            out = Path(tmp)
            stores = AsyncMock()
            original = await payment_window(stores, out, 1)
            await finish_payment_drain(stores, out, original)
            first = json.loads((out / "payment-recovery-window.json").read_text())
            second = json.loads((out / "payment-final-drain.json").read_text())
            self.assertEqual(before, first["originals"])
            self.assertEqual(after, second["originals"])
            self.assertEqual(["late", "still-unknown", "lost"], second["overdueOriginals"])

    async def test_empty_observation_does_not_wait_for_unrelated_healthy_orders(self):
        from unittest.mock import AsyncMock
        from bt_fixture import finish_payment_drain

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            stores = AsyncMock()
            await finish_payment_drain(stores, out, [])
            stores.sql.assert_not_awaited()
            self.assertEqual(
                [], json.loads((out / "payment-final-drain.json").read_text())["overdueOriginals"]
            )
