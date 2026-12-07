"""冻结抢券顺序、独立预发券、完成计窗及四档停止规则的离线回归。"""

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from arrival_replay import redemption_overlay
from batch import Batch, validate_batch_plan
from capacity_config import batch_settings
from redemption_capacity import driver_window, redemption_window, valley_recovery
from run import ROOT, arguments
from workload import Workload


class RedemptionCapacityTest(unittest.TestCase):
    def test_016_configuration_and_actual_reference_projection(self):
        with TemporaryDirectory() as temp:
            jar = Path(temp) / "app.jar"
            with ZipFile(jar, "w") as archive:
                archive.write(ROOT / "src/main/resources/application.properties", "BOOT-INF/classes/application.properties")
            flags = ["--out", str(Path(temp) / "future"), "--jar", str(jar), "--agent", str(jar)]
            with patch("experiment.os.sched_getaffinity", return_value=set(range(12))):
                batch = arguments(["--config", str(ROOT / "eval/016-redemption-capacity/016-1.toml"), *flags])
                source = arguments(["--config", str(ROOT / "eval/013-admission-rate/013-18.toml"),
                                    "--round", "healthy-131705-aimd", "--dry-run", *flags])
            validate_batch_plan(batch)
            old = next(iter(source.rounds.values())).options.workload
            claims = [r for r in old.rows if r["kind"] == "claim"]
            for rate, trial in zip((10, 60, 120, 240), batch.rounds.values(), strict=True):
                workload = trial.options.workload
                self.assertEqual(claims, [r for r in workload.rows if r["kind"] == "claim"])
                red = [r for r in workload.rows if r["kind"] == "redeem"]
                self.assertEqual(1500 + 180 * rate, len({r["coupon"] for r in red}))
                self.assertEqual(44700, workload.redemption_coupons)
                self.assertEqual((900, 600), tuple(sum(r["phase"] == phase for r in red)
                                                   for phase in ("warmup", "valley")))

    def test_overlay_keeps_claim_ties_and_fixture_size(self):
        claims = [{"kind": "claim", "offset": 1, "seq": seq} for seq in (2, 1)]
        base = Workload(tuple(claims), 2, 3, 10, "base")
        stages = [{"name": "burst", "role": "burst", "start_seconds": 1, "seconds": 1, "redemption_rate": 1},
                  {"name": "valley", "role": "recovery", "start_seconds": 2, "seconds": 1, "redemption_rate": 1}]
        a, receipt = redemption_overlay(base, stages, 1, 1, 1, 5)
        b, higher = redemption_overlay(base, stages, 1, 1, 3, 5)
        self.assertEqual([r for r in b.rows if r["kind"] == "claim"], claims)
        self.assertEqual(receipt["claim_sha256"], higher["claim_sha256"])
        self.assertNotEqual(receipt["redeem_sha256"], higher["redeem_sha256"])
        self.assertEqual((3, 5), (receipt["planned_redemptions"], higher["planned_redemptions"]))
        self.assertEqual((5, 5), (a.redemption_coupons, b.redemption_coupons))
        self.assertEqual(5, len({r["coupon"] for r in b.rows if r["kind"] == "redeem"}))
        with self.assertRaisesRegex(ValueError, "预发券"):
            redemption_overlay(base, stages, 1, 1, 4, 5)

    def test_start_completion_and_unverified_response_at_window_edges(self):
        def row(number, planned, start, end):
            return {"kind": "redeem", "request_no": str(number), "sent": True, "offset": planned,
                    "submitted_s": start, "start_s": start, "done_s": end}
        sent = [row(1, .9, .91, 1), row(2, 1.95, 1.96, 2), row(3, 1.5, 1.51, 1.8)]
        driver = driver_window([*sent, {"kind": "redeem", "offset": 1.1, "sent": False,
                                       "omission_reason": "concurrency_full"}], 1, 2)
        self.assertEqual((3, 2), (driver["redeem"]["planned"], driver["redeem"]["sent"]))
        self.assertEqual({"concurrency_full": 1}, driver["redeem"]["omissions"])
        completed = redemption_window(sent, {"1", "2"}, 1, 2)
        self.assertEqual((1, ["1"], ["2"], 1), (completed["completed"], completed["carry_in"],
                                                completed["carry_out"], completed["inflight_at_end"]))

    def test_valley_accepts_new_work_while_clearing_old_ids(self):
        ev = SimpleNamespace(origin=0, acceptances={"old": 89, "new": 91}, terminals={"old": 90, "new": 92},
                             pairs={"paired_ms": {"old": 1, "new": 1}}, accepted={"old", "new"})
        stage = {"start_seconds": 90, "seconds": 60}
        recovery = valley_recovery(ev, stage)
        self.assertEqual((True, 1, 0), (recovery["confirmed"], recovery["peak_end_pending"],
                                        recovery["cleared_after_s"]))
        ev.terminals["old"] = 155
        self.assertFalse(valley_recovery(ev, stage)["confirmed"])
        ev.pairs["paired_ms"].clear()
        self.assertIsNone(valley_recovery(ev, stage)["confirmed"])

    def test_four_slots_stop_on_failure_or_invalid(self):
        names = ["r10", "r60", "r120", "r240"]
        passed = {"business_passed": True, "failures": []}
        failed = {"business_passed": False, "failures": ["redemption"]}
        for outcomes, count in (([passed] * 4, 4), ([passed, failed], 2), ([None], 1)):
            with self.subTest(count=count), TemporaryDirectory() as temp:
                batch = Batch.__new__(Batch)
                batch.settings = {"strategy": "redemption_steps", "sequence": names}
                batch.options = SimpleNamespace(out=Path(temp) / "batch")
                batch.hashes, batch.stopped = {}, None
                batch.save = Mock()
                def slot(phase, name):
                    value = outcomes[names.index(name)]
                    if value is None:
                        batch.stopped = "invalid_retry_budget"
                    return value
                batch.slot = Mock(side_effect=slot)
                with patch("batch.validate_batch_plan"), patch("batch.describe_plan", return_value={}):
                    if count == 4:
                        batch.run()
                    else:
                        with self.assertRaisesRegex(RuntimeError, "批次已停止"):
                            batch.run()
                self.assertEqual([c.args[1] for c in batch.slot.call_args_list], names[:count])
        with self.assertRaisesRegex(ValueError, "重试预算"):
            batch_settings({"strategy": "redemption_steps", "retry_invalid_per_round": 1,
                            "sequence": names}, dict.fromkeys(names))
