"""离线覆盖固定速率长峰的确认边界、增长裁决、对账和升档条件。"""

from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from batch import Batch, validate_batch_plan
from scenario_analysis import evaluate_scenario
from test_scenario_analysis import Fixture, OBSERVE, stage, stamp


class FixedRateTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name)
        peak = stage("pressure", "burst", 0, 180, grant_rate_min=1, fixed_rate_calibration=True)
        self.f = Fixture(self.path, [peak, stage("recovery", "recovery", 180, 60)])
        self.f.options.rate = 2
        self.f.options.steady_thresholds["pending_growth_max"] = 2.2
        for p in self.f.admission:
            p["rate"] = 2
        for r in self.f.rows:
            key = r["request_id"]
            r["body"] = {"requestId": key, "activityId": 1, "status": "PENDING"}
            self.f.claims[key].update(coupon_source=key.replace("-", "").upper(),
                                      coupon_activity=1, coupon_user=r["user"])

    def evaluate(self):
        self.f.write()
        for name, data in {
            "database.json": {"claims": self.f.claims, "redemptions": {}, "violations": {},
                              "stock_buckets": {"1/0": 1000 - len(self.f.claims)}},
            "plan.json": {"rows": self.f.rows}, "buckets-before.json": {"1/0": 1000}, "unknown-rechecks.json": [],
        }.items():
            (self.path / name).write_text(json.dumps(data))
        return evaluate_scenario(self.path, self.f.trial, self.f.whole, deepcopy(self.f.base), OBSERVE)

    def test_stable_boundary_and_reconciliation(self):
        self.f.admission[29]["observed_at_s"] = 30.01
        for i in range(150, 180):
            self.f.admission[i]["pending"] = 2 + (i < 156)
        report = self.evaluate()
        peak = report["stage_results"][0]
        self.assertEqual(report["invalid"], [])
        self.assertTrue(report["business_passed"])
        self.assertEqual(480, report["reconciliation"]["stock_used"])
        self.assertEqual(2.2, peak["fixed_rate"]["pending_last_minus_first"])
        self.assertEqual("within_limit", peak["fixed_rate"]["pending_trend"])
        self.assertEqual(30, peak["fixed_rate"]["windows"][0]["samples"])
        self.assertEqual([60] * 6, [w["terminal"] for w in peak["fixed_rate"]["windows"]])

    def test_late_crossings_and_deduplicated_event_times(self):
        # 每个后段窗口多积一笔，最后一窗的三个终态在降流边界完成。
        for record in self.f.records:
            if record["event"] == "claim_terminal_confirmed":
                n = int(record["claim_request_id"].split("-")[1])
                if n in (240, 299, 300, 358, 359, 360):
                    record["confirmed_at"] = stamp(30 * ((n - 1) // 60 + 1))
        self.f.records.extend(deepcopy(self.f.records[-3:]))
        for i in range(90, 180):
            self.f.admission[i]["pending"] = i // 30
        peak = self.evaluate()["stage_results"][0]
        data = peak["fixed_rate"]
        self.assertEqual("sustained_growth", data["pending_trend"])
        self.assertEqual([1, 1, 1], [w["net"] for w in data["windows"][3:]])
        self.assertEqual((3, 3), (data["last_90s_net"], peak["cohort_confirmed_after_window"]))
        self.assertEqual(360, peak["paired_terminals"])
        self.assertIn("pending_growth", peak["failures"])

    def test_transient_pause_and_rate_mismatch(self):
        for i in range(150, 180):
            self.f.admission[i]["pending"] = 12
        self.f.admission[61].update(paused=1, oldest_pending_seconds=6)
        peak = self.evaluate()["stage_results"][0]
        self.assertEqual("growth_over_limit", peak["fixed_rate"]["pending_trend"])
        self.assertAlmostEqual(61.2, peak["fixed_rate"]["first_pause_after_burst_s"])
        self.assertAlmostEqual(62.2, peak["fixed_rate"]["first_resume_after_burst_s"])
        self.assertIn("before_first_pause", peak["fixed_rate"])
        self.assertTrue({"hard_protection", "oldest_pending"} <= set(peak["failures"]))
        self.f.admission[60]["rate"] = 3
        self.f.admission = [p for p in self.f.admission if not 65 <= p["at_s"] < 69]
        peak = self.evaluate()["stage_results"][0]
        self.assertIn("fixed_token_rate", peak["invalid"])
        self.assertIn("fixed_window_samples:60", peak["invalid"])
        self.assertEqual("unverified", peak["fixed_rate"]["pending_trend"])

    def test_receipt_with_wrong_final_coupon_fails_reconciliation(self):
        self.f.claims["claim-1"]["coupon_user"] = -1
        result = self.evaluate()
        self.assertIn("correctness", result["failures"])
        self.assertFalse(result["reconciliation"]["passed"])

    def test_worker_hands_phase_metrics_and_reconciliation_to_batch(self):
        scored = self.evaluate()
        digest = "plan"
        plan = {"hash": digest}
        jar = self.path / "app.jar"
        opts = SimpleNamespace(claim_rate=100, redemption_rate=10, workload=SimpleNamespace(logical_sha256=digest),
                               scenario=self.f.options.scenario, stages=self.f.stages)
        trial = SimpleNamespace(options=opts)
        batch = Batch.__new__(Batch)
        batch.options = SimpleNamespace(out=self.path / "batch", cli={}, jar=jar, agent=None)
        batch.attempts, batch.consecutive_invalid = [], 0
        batch.hashes = {str(jar): "jar-hash"}
        batch.cooldown, batch.verify_frozen, batch.save = Mock(return_value=0), Mock(), Mock()

        def worker(command, **kwargs):
            report = Path(command[command.index("--out") + 1])
            report.mkdir()
            (report / "steady-summary.json").write_text(json.dumps({"rounds": [dict(scored, logical_sha256=digest)]}))
            (report / "environment.json").write_text(json.dumps({"jar_sha256": "jar-hash", "rounds": {"a": plan}}))
            return Mock(wait=Mock(return_value=0))

        with patch("batch.subprocess.Popen", worker), patch("batch.derived_trial", return_value=trial), patch(
                "batch.round_archive", return_value=plan):
            row = batch.attempt("calibrate", "a", None, "first", 0)
        self.assertEqual([], row["invalid"])
        self.assertEqual(2, row["fixed_rate"]["accepted_per_second"])
        self.assertEqual(2, row["pressure"]["grant_tps"])
        self.assertTrue(row["reconciliation"]["passed"])
        self.assertTrue(row["recovery"][0]["confirmed"])


def valid(accepted, passed=True):
    return {"fixed_rate": {"accepted_per_second": accepted}, "pressure": {"grant_tps": accepted},
            "business_passed": passed, "scenario_match": True, "failures": [] if passed else ["terminal_p99"]}


class RateStepsTest(unittest.TestCase):
    def test_preflight_rejects_unmatched_curves_and_wrong_floor(self):
        opts = SimpleNamespace(rate=175, effective_app={"voucherx.claim.admission.adaptive": False},
                               steady_thresholds={"throughput_ratio_min": .855})
        rounds = {"a": SimpleNamespace(options=opts),
                  "b": SimpleNamespace(options=SimpleNamespace(**{**vars(opts), "rate": 205}))}
        batch = SimpleNamespace(batch={"strategy": "fixed_rate_steps", "sequence": list(rounds), "repeat": 3},
                                rounds=rounds)
        plan = {"logical_sha256": "same", "app_overrides": {}, "effective_app": {},
                "scenario": {"minimum_valid_trials": 3},
                "stages": [{"fixed_rate_calibration": True, "claim_rate": 300, "grant_rate_min": 149.625}]}
        for changed, floor in ((False, 175.275), (True, 175.275), (False, 166.25)):
            second = deepcopy(plan)
            second["stages"][0]["grant_rate_min"] = floor
            if changed:
                second["logical_sha256"] = "different"
            with self.subTest(changed=changed, floor=floor), patch("batch.round_archive", side_effect=[plan, second]):
                if changed or floor == 166.25:
                    with self.assertRaises(ValueError):
                        validate_batch_plan(batch)
                else:
                    validate_batch_plan(batch)

    def run_steps(self, rows):
        batch = Batch.__new__(Batch)
        batch.settings = {"sequence": ["a", "b", "c"], "repeat": 3}
        batch.decisions, batch.stopped = [], None
        batch.slot = Mock(side_effect=rows)
        batch.save = Mock()
        batch.calibrate_rates()
        return batch

    def test_nine_valid_trials_and_medians(self):
        batch = self.run_steps([valid(n) for n in (174, 176, 175, 204, 206, 205, 244, 246, 245)])
        self.assertIsNone(batch.stopped)
        self.assertEqual([175, 205, 245], [d["accepted_tps_median"] for d in batch.decisions])

    def test_stop_after_three_including_valid_failure_or_flat_admission(self):
        batch = self.run_steps([valid(175), valid(175, False), valid(176)])
        self.assertEqual("fixed_rate_step_failed", batch.stopped)
        self.assertEqual({"terminal_p99": 1}, batch.decisions[0]["failure_counts"])
        batch = self.run_steps([valid(175)] * 6)
        self.assertEqual("accepted_rate_did_not_increase", batch.stopped)

    def test_each_step_has_its_own_replacement_and_drain_stops_immediately(self):
        batch = Batch.__new__(Batch)
        batch.settings = {"strategy": "fixed_rate_steps", "retry_invalid_per_step": 1,
                          "retry_invalid_per_round": 1, "retry_invalid_total": 3, "stop_after_consecutive_invalid": 2}
        batch.consecutive_invalid, batch.retry_count, batch.stopped = 0, 1, None
        batch.attempts = [{"template": "a", "retry": 1}]
        invalid = {"invalid": ["pool_leases"], "failures": []}
        batch.attempt = Mock(side_effect=[invalid, invalid, {"invalid": [], "failures": []},
                                          {"invalid": ["drained_with_evidence"], "failures": []}])
        self.assertIsNone(batch.slot("fixed", "a"))
        self.assertEqual("invalid_retry_budget", batch.stopped)
        batch.stopped = None
        self.assertEqual([], batch.slot("fixed", "b")["invalid"])
        self.assertIsNone(batch.slot("fixed", "b"))
        self.assertEqual("missing_drain_or_calibration_evidence", batch.stopped)
