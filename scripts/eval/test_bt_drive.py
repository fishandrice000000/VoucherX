"""使用离线 HTTP 回包夹具验证计划、真实写出时刻、超时和并发控制。"""

import asyncio
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
from bt_drive_http import Client
from bt_plan import make_row, trial_config


class HttpTests(unittest.IsolatedAsyncioTestCase):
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
    async def test_only_real_202_and_independent_pending_state_enable_eight_repeats(self):
        from unittest.mock import AsyncMock
        from bt_drive import Experiment
        from bt_plan import arrivals

        trial = trial_config("bt-001", 1, "smoke")
        (original,) = arrivals(trial)
        with tempfile.TemporaryDirectory() as tmp:
            stores = AsyncMock()
            stores.witness.return_value = {"db": {"status": "PENDING", "orders": 0, "tickets": 0}}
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
            stores.witness.return_value = {"db": {"requests": 0}, "redis": {"owner": original["requestId"]}}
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
