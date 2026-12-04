"""用合成回执验证发券减速配置、发流时钟、跨阶段释放和实发券统计。"""

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from evidence import write_json
from grant_pacing import run_with_pacing
from scenario_config import stage_settings
from test_scenario_analysis import Fixture, ORIGIN, stage


class GrantPacingTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name)
        self.slow = stage("slow", "burst", 20, 30, grant_rate_min=0, grant_pacing_rate=220)
        self.parts = [stage("before", "burst", 0, 20), self.slow, stage("restored", "burst", 50, 60)]
        self.plan = {"startMs": int(ORIGIN + 20) * 1000, "endMs": int(ORIGIN + 50) * 1000, "rate": 220}
        self.final = {**self.plan, "enabledMs": self.plan["startMs"] + 6,
                      "releasedMs": self.plan["endMs"] + 10, "permits": 50}

    def test_runner_arms_from_dispatch_and_recounts_successes(self):
        app = SimpleNamespace(work=self.path, request=Mock(side_effect=[
            (200, {"rate": 0}), (200, self.plan), (200, self.final)]))
        during = Mock()

        def load(options, instance, rows, seconds, prepare):
            prepare(100)
            return "finished"

        with patch("grant_pacing.time.time_ns", return_value=int(ORIGIN) * 10**9), \
                patch("grant_pacing.time.monotonic", return_value=100):
            self.assertEqual("finished", run_with_pacing(load, SimpleNamespace(stages=self.parts),
                                                         app, [], 110, during))
        during.assert_called_once_with(100)
        self.assertEqual(app.request.call_args_list[1].kwargs["body"], self.plan)
        fixture = Fixture(self.path, self.parts)
        report = fixture.evaluate()
        row = report["stage_results"][1]
        self.assertTrue(row["grant_pacing"]["valid"])
        self.assertEqual(60, row["grant_pacing"]["confirmed_grants"])
        self.assertGreater(row["grant_pacing"]["actual_grant_tps"], 1.9)
        self.assertEqual(row["grant_pacing"], fixture.evaluate()["stage_results"][1]["grant_pacing"])

    def test_missing_mismatched_or_late_evidence_invalidates_stage(self):
        fixture = Fixture(self.path, self.parts)
        raw = {"stage": "slow", "arm_status": 200, "read_status": 200, "plan": self.plan,
               "armed": self.plan, "final": self.final}
        for change in [None, {"rate": 100}, {"enabledMs": self.plan["startMs"] + 1200},
                       {"releasedMs": 0}, {"permits": 0}]:
            with self.subTest(change=change):
                if change is not None:
                    write_json(self.path / "grant-pacing.json", {**raw, "final": {**self.final, **change}})
                self.assertIn("stage:slow:grant_pacing", fixture.evaluate()["invalid"])

    def test_no_pacing_preserves_load_and_unavailable_endpoint_aborts_before_dispatch(self):
        load, app = Mock(), Mock(work=self.path)
        simple = SimpleNamespace(stages=[])
        run_with_pacing(load, simple, app, [], 3)
        load.assert_called_once_with(simple, app, [], 3, None)
        app.request.assert_not_called()
        app.request.return_value = (404, {})
        with self.assertRaisesRegex(RuntimeError, "管理端点"):
            run_with_pacing(load, SimpleNamespace(stages=self.parts), app, [], 110)
        self.assertEqual(load.call_count, 1)

    def test_config_rejects_ambiguous_stages_and_invalid_rates(self):
        fields = {k: v for k, v in self.slow.items() if k not in ("start_seconds", "end_seconds")}
        for changes in ({"grant_pacing_rate": 0}, {"grant_pacing_rate": True}, {"claim_rate": 0}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "grant_pacing_rate"):
                stage_settings([{**fields, **changes}], {"activity_count": 1}, "mixed", "round")
        with self.assertRaisesRegex(ValueError, "一个 grant_pacing_rate"):
            stage_settings([fields, {**fields, "name": "again"}], {"activity_count": 1}, "mixed", "round")
