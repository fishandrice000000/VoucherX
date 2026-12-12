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

    def test_supplement_freezes_the_seed_order_and_preserves_legacy_inputs(self):
        from bt_final_plan import ORDER, SUPPLEMENT_ORDER, SUPPLEMENT_VERSION, config
        from bt_score_environment import breaker_settings

        self.assertEqual([len(SUPPLEMENT_ORDER[group]) for group in (6, 3, 4)], [6, 6, 2])
        self.assertEqual(SUPPLEMENT_ORDER[3], ((131703, "A"), (131703, "B"), (131704, "B"),
                                               (131704, "A"), (131705, "A"), (131705, "B")))
        self.assertTrue(set(ORDER).isdisjoint(SUPPLEMENT_ORDER[3]))
        with self.assertRaises(ValueError):
            config(4, 131704, "A", version=SUPPLEMENT_VERSION)

        prefix = "bethere.breaker.payment-channel."
        legacy = config(6, 131701, "B")
        self.assertEqual(breaker_settings(legacy, dependency_breakers=True)[prefix + "window"], "PT10S")
        for group in (3, 4, 6):
            for arm in "AB":
                t = config(group, 131703, arm, version=SUPPLEMENT_VERSION)
                readback = breaker_settings(t, dependency_breakers=True)
                actual = tuple(readback[prefix + key] for key in ("window", "cooldown", "half-open-probes"))
                if group == 6:
                    self.assertEqual(actual, ("PT2.5S", "PT1S", 3))
                    self.assertEqual(readback[prefix + "enabled"], arm == "B")
                    self.assertNotIn(prefix + "window", t["app"])
                else:
                    self.assertEqual(actual, ("PT10S", "PT3S", 2))
                    self.assertEqual(tuple(t["app"][prefix + key] for key in ("window", "cooldown", "half-open-probes")),
                                     actual)
                    self.assertTrue(readback[prefix + "enabled"])

    def test_supplement_payment_actual_config_is_checked_before_pair_comparison(self):
        from bt_final_plan import SUPPLEMENT_VERSION, config
        from bt_final_run import verify_environment
        from bt_job import REPLAY_SETTINGS
        from bt_score_environment import breaker_settings

        with TemporaryDirectory() as temp:
            root = Path(temp)
            pair = root / "pair.json"
            arm_key = "bethere.breaker.payment-channel.enabled"
            window_key = "bethere.breaker.payment-channel.window"
            for arm in "AB":
                t = config(6, 131703, arm, sample=True, version=SUPPLEMENT_VERSION)
                folder = root / arm
                folder.mkdir()
                runtime = dict.fromkeys(REPLAY_SETTINGS, None)
                runtime.update(requestedApp=t["app"], masks={}, artifacts={}, containers={},
                               brokerFlushDiskType="SYNC_FLUSH", mysqlRedoCapacityBytes=256 * 1024**2,
                               breakerSettings=breaker_settings(t, dependency_breakers=True))
                verify_environment(folder, pair, runtime, t)
                self.assertEqual(runtime["breakerSettings"][arm_key], arm == "B")
                runtime["breakerSettings"][window_key] = "PT10S"
                with self.assertRaisesRegex(ValueError, "Unexpected breaker readback"):
                    verify_environment(folder, pair, runtime, t)

    def test_replacement_changes_only_the_unusable_seed(self):
        from bt_final_plan import (REPLACEMENT_ORDER, REPLACEMENT_VERSION, SUPPLEMENT_ORDER, SUPPLEMENT_VERSION,
                                   arrivals, config, fingerprint)

        for group in (3, 4):
            old_order = SUPPLEMENT_ORDER[group]
            self.assertEqual(REPLACEMENT_ORDER[group], ((131706, "A"), (131706, "B")) + old_order[2:])
            with self.assertRaises(ValueError):
                config(group, 131703, "A", version=REPLACEMENT_VERSION)
            old = config(group, 131703, "A", version=SUPPLEMENT_VERSION)
            new = config(group, 131706, "A", version=REPLACEMENT_VERSION)
            self.assertEqual(old["app"], new["app"])
            self.assertEqual(old["load"], new["load"])
            formal = [row for row in arrivals(new) if row["phase"] == "formal" and row["action"] == "purchase"]
            self.assertEqual(len(formal), 55_800)
            self.assertEqual(300_000_000 - formal[-1]["offsetUs"], 2296)
        for seed in (131704, 131705):
            current = config(3, seed, "A", version=SUPPLEMENT_VERSION)
            replacement = config(3, seed, "A", version=REPLACEMENT_VERSION)
            self.assertEqual(fingerprint(current), fingerprint(replacement))

    def test_kernel_stock_transport_records_the_wire_timestamp(self):
        import asyncio
        from bt_drive_http import Http

        async def check():
            async def reply(reader, writer):
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                await writer.drain()
                writer.close()
                await writer.wait_closed()

            server = await asyncio.start_server(reply, "127.0.0.1", 0)
            client = Http(f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}", kernel_source=True)
            try:
                stamps = {}
                status, _, _ = await client.request("GET", "/", {}, None, stamps, None)
                self.assertEqual(status, 200)
                self.assertLessEqual(stamps["socketReadyNs"], stamps["sentNs"])
                self.assertIsNone(client.sources)
            finally:
                server.close()
                await server.wait_closed()

        asyncio.run(check())
