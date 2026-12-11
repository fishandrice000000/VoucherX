"""Check retry and resume rules without starting appliances or workloads."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from bt_final_run import MAX_ATTEMPTS, perform


class FinalRetryTest(unittest.TestCase):
    def test_failures_consume_exactly_four_slots_and_other_slots_continue(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            state = {}
            names = []

            def invalid(path):
                names.append(path.name)
                path.mkdir()
                return {"valid": False}

            self.assertFalse(perform(root, 3, "131701-a", invalid, state))
            self.assertFalse(perform(root, 3, "131701-a", invalid, state))
            self.assertEqual(names, [f"131701-a-a{i}" for i in range(1, MAX_ATTEMPTS + 1)])

            def valid_business_failure(path):
                path.mkdir()
                return {"valid": True, "businessPass": False}

            self.assertTrue(perform(root, 3, "131701-b", valid_business_failure, state))
            self.assertTrue(perform(root, 3, "131701-b", invalid, state))
            self.assertEqual(len(state["003/131701-b"]), 1)
            self.assertFalse(state["003/131701-b"][0]["businessPass"])

    def test_interrupted_attempt_not_overwritten(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            first = root / "bt-final-003-aimd/131701-a-a1"
            first.mkdir(parents=True)
            (first / "raw.log").write_text("still here")
            state = {}

            def reattempt(path):
                self.assertEqual(path.name, "131701-a-a2")
                path.mkdir()
                return {"valid": True}

            self.assertTrue(perform(root, 3, "131701-a", reattempt, state))
            self.assertEqual((first / "raw.log").read_text(), "still here")
            self.assertFalse(state["003/131701-a"][0]["valid"])

    def test_frozen_arrivals_match_approved_shape(self):
        from collections import Counter

        from bt_final_plan import arrivals, config

        for group in (3, 4):
            by_stage = Counter()
            for row in arrivals(config(group, 131701, "A")):
                if row["action"] != "purchase":
                    continue
                at = row["offsetUs"] // 1_000_000
                index = next(i for i, edge in enumerate((-45, 0, 60, 180, 300, 360)) if at < edge)
                by_stage[index] += 1
            self.assertEqual([by_stage[i] for i in range(6)], [5400, 7200, 9000, 21600, 25200, 4800])
        for group, action, expected in ((5, "purchase", 32_400), (6, "payment", 1800)):
            rows = list(arrivals(config(group, 131702, "B")))
            self.assertEqual(sum(r["phase"] == "formal" and r["action"] == action for r in rows), expected)
            self.assertEqual(len({r["requestId"] for r in rows}), len(rows))

    def test_an_optional_calibration_recheck_preserves_an_earlier_valid_receipt(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            state = {"005/prerun-a": [{"valid": False}, {"valid": False}, {"valid": True}, {"valid": False}]}
            self.assertTrue(perform(root, 5, "prerun-a", lambda path: self.fail("extra attempt"), state))
            self.assertEqual(len(state["005/prerun-a"]), MAX_ATTEMPTS)

    def test_payment_pair_checks_the_arm_before_removing_it_from_comparison(self):
        from bt_final_plan import config
        from bt_final_run import verify_environment
        from bt_job import REPLAY_SETTINGS

        with TemporaryDirectory() as temp:
            root = Path(temp)
            pair = root / "pair.json"
            key = "bethere.breaker.payment-channel.enabled"
            for arm in "AB":
                t = config(6, 131701, arm, sample=True)
                folder = root / arm
                folder.mkdir()
                runtime = dict.fromkeys(REPLAY_SETTINGS, None)
                runtime.update(requestedApp={key: arm == "B"}, masks={}, artifacts={}, containers={},
                               brokerFlushDiskType="SYNC_FLUSH", mysqlRedoCapacityBytes=256 * 1024**2)
                verify_environment(folder, pair, runtime, t)
                self.assertEqual(runtime["requestedApp"], {key: arm == "B"})
                self.assertTrue((folder / "pair-environment.json").exists())

    def test_bound_stock_socket_gets_its_port_on_connect(self):
        import asyncio
        from bt_drive_http import Http

        async def check():
            peer = asyncio.Event()

            async def received(reader, writer):
                peer.set()
                writer.close()
                await writer.wait_closed()

            server = await asyncio.start_server(received, "127.0.0.1", 0)
            client = Http(f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}",
                          source_ip="127.0.0.2", defer_port=True)
            try:
                await client.prepare_source_sockets(1)
                prepared, _ = client.sources.prepared[0].result()
                self.assertEqual(prepared.getsockname(), ("127.0.0.2", 0))
                _, writer = await client.connect_source_socket()
                await asyncio.wait_for(peer.wait(), timeout=2)
                self.assertEqual(writer.get_extra_info("sockname")[0], "127.0.0.2")
                self.assertGreater(writer.get_extra_info("sockname")[1], 0)
                writer.close()
                await writer.wait_closed()
            finally:
                client.sources.close()
                server.close()
                await server.wait_closed()

        asyncio.run(check())
