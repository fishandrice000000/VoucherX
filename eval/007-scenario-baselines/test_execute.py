"""007 编排器离线边界夹具，不启动 run.py 或 Docker。"""

from copy import deepcopy
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import tomllib
import unittest
from unittest.mock import Mock, patch


MODULE = run_path(str(Path(__file__).with_name("execute.py")))
POLICY = run_path(str(Path(__file__).with_name("peak_adjustment.py")))
Controller, Attention = MODULE["Controller"], MODULE["Attention"]
TEMPLATE = Path(__file__).with_name("candidates.toml")


def observation(rate, outcome, severity=0, formal=False):
    return {"rate": rate, "outcome": outcome, "severity": severity, "formal": formal,
            "details": [{"fraction": severity / 85}] if outcome == "under" else []}


def receipt(*, valid=True, passed=True, eligible=True):
    return {"invalid": [] if valid else ["stage:steady:driver"], "failures": [] if passed else ["throughput"],
            "business_passed": passed, "scenario_match": True, "trial_eligible": eligible,
            "configuration_sha256": "same-config", "logical_sha256": "same-plan"}


class ExecutionTest(unittest.TestCase):
    def test_identity_artifact_and_missing_receipts_cannot_be_acknowledged_as_measurement_retries(self):
        allowed = MODULE["retryable_measurement"]
        self.assertTrue(allowed([{"invalid": ["stage:burst:driver", "wall_clock", "cpu_samples"]}]))
        self.assertFalse(allowed([{"invalid": []}]))
        for invalid in ("frozen_input_changed", "artifact_mismatch", "configuration_mismatch", "logical_plan_mismatch",
                        "missing_environment", "missing_steady_report", "worker_exit",
                        "batch_exit_or_missing_receipt", "cpu_missing", "stage:burst:activity_identity", "unrecognized"):
            with self.subTest(invalid=invalid):
                self.assertFalse(allowed([{"invalid": ["driver", invalid]}]))

    def test_small_local_entry_excess_uses_five_and_widespread_excess_uses_larger_step(self):
        stage = {"name": "burst-1", "role": "burst", "claim_rate": 255, "failures": []}
        bad = dict(stage, name="burst-3", failures=["entry_p99", "accepted_entry_p99"],
                   entry_p99_ms=191.97, accepted_entry_p99_ms=191.97)
        trial = {"stage_results": [stage, dict(stage, name="burst-2"), bad],
                 "business_passed": False, "scenario_match": True, "failures": ["stage:burst-3:entry_p99"],
                 "scenario_match_checks": {"cpu_target": True, "dispatch_matches_plan": True},
                 "steady_thresholds": {"entry_p99_ms_max": 150}, "scenario": {}}
        result = POLICY["assess_trial"](trial)
        select = POLICY["next_action"]
        high = dict(result, rate=255, formal=False)
        low = observation(205, "under", 9.25)
        self.assertAlmostEqual(high["severity"], (191.97 / 150 - 1) / 3)
        self.assertEqual(high["details"][0]["affected_phases"], 1)
        self.assertEqual(select({205: low, 255: high}, 255)["rate"], 250)
        trial["stage_results"] = [dict(bad, name=f"burst-{i}") for i in range(1, 4)]
        widespread = dict(POLICY["assess_trial"](trial), rate=255, formal=False)
        self.assertEqual(select({255: widespread}, 255)["rate"], 245)

    def test_cpu_deficit_selects_step_and_explicit_overload_preserves_fit(self):
        select = POLICY["next_action"]
        for deficit, step in ((.19, 5), (4.1, 10), (9.25, 15), (17, 25)):
            self.assertEqual(select({250: observation(250, "under", deficit)}, 250)["rate"], 250 + step)
        trial = {"business_passed": True, "scenario_match": False,
                 "scenario_match_checks": {"cpu_target": True, "dispatch_matches_plan": True},
                 "scenario_witness": [{"stage": "opening", "observed": False, "cpu_average_pct": 84.81,
                                       "cpu_threshold_pct": 85}]}
        self.assertAlmostEqual(POLICY["assess_trial"](trial)["severity"], .19)
        trial["scenario_match"] = True
        self.assertEqual(POLICY["assess_trial"](trial)["outcome"], "fit")

    def test_bracket_range_budget_and_frozen_group_are_independent(self):
        select = POLICY["next_action"]
        self.assertEqual(select({}, 255)["rate"], 255)
        self.assertEqual(select({250: observation(250, "under", .2), 255: observation(255, "over", .09)}, 255)["rate"], 252)
        self.assertEqual(select({254: observation(254, "under", .2), 255: observation(255, "over", .09)}, 255)["phase"], "stop")
        self.assertEqual(select({400: observation(400, "under", 10)}, 400)["phase"], "stop")
        self.assertEqual(select({200: observation(200, "over", 2)}, 200)["phase"], "stop")
        four = {h: observation(h, "under", 1) for h in (220, 225, 230, 235)}
        self.assertEqual(select(four, 220)["reason"], "candidate_budget")
        four[235]["formal"] = True
        self.assertEqual(select(four, 220)["rate"], 240)
        self.assertEqual(select({250: observation(250, "fit")}, 255)["phase"], "confirmation")
        self.assertEqual(select({250: observation(250, "fit", formal=True)}, 255)["phase"], "done")

    def test_new_adjustment_starts_at_latest_trial_instead_of_distant_diagnostic(self):
        select = POLICY["next_action"]
        history = {205: observation(205, "under", 9.25), 255: observation(255, "over", .0933),
                   250: observation(250, "over", .1943, formal=True)}
        action = select(history, 255, previous_rate=250)
        self.assertEqual((action["anchor_rate"], action["delta_rate"], action["rate"]), (250, -10, 240))
        history[250]["severity"] /= 5
        self.assertEqual(select(history, 255, previous_rate=250)["rate"], 245)
        history[245] = observation(245, "under", .2)
        self.assertEqual(select(history, 255, previous_rate=245)["rate"], 247)

    def test_five_trial_frequency_changes_step_without_changing_the_failure(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            stage = {"name": "burst-1", "role": "burst", "claim_rate": 250, "failures": []}
            trial = {"scenario_match_checks": {"cpu_target": True, "dispatch_matches_plan": True}, "scenario": {},
                     "scenario_match": True, "steady_thresholds": {"entry_p99_ms_max": 150},
                     "stage_results": [dict(stage, name=f"burst-{i}") for i in range(1, 4)],
                     "business_passed": True, "failures": []}
            rows = []
            for n in range(5):
                actual = deepcopy(trial)
                if n == 0:
                    actual["business_passed"] = False
                    actual["failures"] = ["stage:burst-3:entry_p99"]
                    actual["stage_results"][-1].update(failures=["entry_p99"], entry_p99_ms=237.42)
                name = f"{n}.json"
                MODULE["save"](root / name, {"rounds": [actual]})
                rows.append({"invalid": [], "result_file": name})
            result = POLICY["assess_group"](root, {"attempts": rows, "verdict": {"qualified": False}})
            self.assertEqual((result["outcome"], result["affected_trials"], result["valid_trials"]), ("over", 1, 5))
            self.assertAlmostEqual(result["worst_trial_severity"], (237.42 / 150 - 1) / 3)
            self.assertAlmostEqual(result["severity"], (237.42 / 150 - 1) / 3 / 5)

    def test_recovery_records_closest_complete_window_and_actual_limit(self):
        stage = {"failures": ["recovery"], "grant_rate_min": 95, "recovery": {"candidates": [
            {"invalid": [], "start_after_drop_seconds": off, "checks": {"pending_reference": False}, "pending_peak": peak}
            for off, peak in ((0, 12), (1, 9))]}}
        result, = POLICY["stage_gaps"](stage, {}, 7)
        self.assertEqual((result["value"], result["limit"], result["recovery_start_seconds"]), (9, 7, 1))

    def test_adaptive_entry_freezes_five_and_resumes_without_replaying_completed_trials(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = {"groups": {}}
            controller = SimpleNamespace(root=root, state={"scenes": {"007-3": state}},
                                         template=tomllib.loads(TEMPLATE.read_text()), persist=Mock())
            def group(case, phase, key, doc, expected, *, formal):
                high = next(s["claim_rate"] for s in doc["rounds"][0]["stages"] if s["role"] == "burst")
                self.assertEqual((expected, formal), (5, True) if phase == "confirmation" else (1, False))
                attempts = []
                for i in range(expected):
                    name = f"{phase}-{i}.json"
                    trial = {"stage_results": [{"role": "burst", "claim_rate": high}],
                             "business_passed": True, "scenario_match": True,
                             "scenario_match_checks": {"dispatch_matches_plan": True, "cpu_target": True}}
                    MODULE["save"](root / name, {"rounds": [trial]})
                    attempts.append({"result_file": name, "invalid": []})
                state["groups"][f"{phase}/{key}"] = {"expected": expected, "attempts": attempts,
                                                     "verdict": {"valid_count": expected, "qualified": True}}
            controller.group = Mock(side_effect=group)
            for _ in range(2):
                POLICY["run_peak_trials"](controller, "007-3", 100, 7, 250, MODULE["make_document"])
            self.assertEqual(controller.group.call_count, 2)
            self.assertEqual((state["status"], state["selected_rate"], state["selected_confirmation_group"]),
                             ("qualified", 250, "confirmation/frozen"))

    def test_formal_failure_cannot_be_replaced_with_a_sixth_pass(self):
        grade = MODULE["group_verdict"]
        rows = [receipt() for _ in range(4)] + [receipt(passed=False)]
        self.assertFalse(grade(rows, 5, formal=True)["qualified"])
        self.assertFalse(grade(rows + [receipt()], 5, formal=True)["qualified"])
        self.assertTrue(grade([receipt(valid=False)] + [receipt() for _ in range(5)], 5, formal=True)["qualified"])
        self.assertFalse(grade([receipt(eligible=False) for _ in range(5)], 5, formal=True)["qualified"])

    def test_batch_exit_after_five_valid_passes_blocks_formal_qualification(self):
        rows = [receipt() for _ in range(5)]
        hard = {"invalid": ["batch_exit_or_missing_receipt"], "failures": [], "exit_status": 1}
        verdict = MODULE["group_verdict"](rows + [hard], 5, formal=True)
        self.assertEqual(verdict["valid_count"], 5)
        self.assertEqual(verdict["hard_invalid"], ["batch_exit_or_missing_receipt"])
        self.assertFalse(verdict["qualified"])
        self.assertFalse(MODULE["retryable_measurement"]([hard]))
        self.assertTrue(MODULE["group_verdict"]([receipt(valid=False)] + rows, 5, formal=True)["qualified"])

    def test_configuration_mixing_and_correctness_stop_qualification(self):
        rows = [receipt() for _ in range(5)]
        rows[-1]["configuration_sha256"] = "other"
        self.assertFalse(MODULE["group_verdict"](rows, 5, formal=True)["qualified"])
        bad = receipt(valid=False)
        bad["failures"] = ["stock_buckets"]
        self.assertFalse(MODULE["group_verdict"]([bad] + [receipt() for _ in range(5)], 5, formal=True)["qualified"])

    def test_templates_preserve_environment_and_generate_toml_with_matching_hot_warmup(self):
        original = tomllib.loads(TEMPLATE.read_text())
        for low in (100, 75, 50):
            document = MODULE["make_document"](original, "007-4", low, 325, 7, frozen=True, repeat=5)
            parsed = tomllib.loads(MODULE["toml_text"](document))
            self.assertEqual(parsed, document)
            selected = parsed["rounds"][0]
            self.assertEqual(selected["fixtures"]["hot_activity_share"], (low - 25) / low)
            self.assertTrue(all(stage["activity_rates"][1] == 25 for stage in selected["stages"]))
            self.assertEqual(parsed["environment"], original["environment"])
            self.assertEqual(parsed["batch"]["repeat"], 5)
            self.assertEqual(parsed["batch"]["retry_invalid_per_round"], 0)
            self.assertEqual(selected["scenario"]["recovery_pending_max"], 7)

    def test_approved_pending_count_applies_only_to_repeated_burst_with_reference_seven(self):
        template = tomllib.loads(TEMPLATE.read_text())
        for scene, reference, expected in (("007-3", 7, 8), ("007-3", 6, None), ("007-4", 7, None)):
            doc = MODULE["make_document"](template, scene, 100, 245, reference, frozen=True)
            scenario = doc["rounds"][0]["scenario"]
            self.assertEqual(reference, scenario["recovery_pending_max"])
            self.assertEqual(expected, scenario.get("recovery_pending_limit"))

    def test_calibration_is_three_repetitions_of_only_the_low_steady_stage(self):
        original = tomllib.loads(TEMPLATE.read_text())
        document = MODULE["make_document"](original, "007-4", 75, calibration=True, repeat=3)
        selected = document["rounds"][0]
        self.assertEqual(len(selected["stages"]), 1)
        self.assertEqual(selected["stages"][0]["seconds"], 180)
        self.assertEqual(selected["stages"][0]["activity_rates"], [50, 25])
        self.assertFalse(selected["scenario"]["require_overload"])
        self.assertFalse(selected["scenario"]["frozen"])

    def test_pending_reference_excludes_warmup_and_records_raw_max_without_margin(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            report = root / "attempt/report/steady-summary.json"
            work = report.parent / "light-medium"
            result = {"rounds": [{"round": "light-medium", "stage_results": [{"name": "steady", "role": "steady",
                "seconds": 180, "start_seconds": 90, "end_seconds": 270, "pending_peak": 7}]}]}
            MODULE["save"](report, result)
            MODULE["save"](work / "app-config.json", {"observation": {"sample_interval_ms": 1000}})
            rows = [{"at_s": second + .2, "observed_at_s": second + .21,
                     "pending": 100 if second < 90 else 7 if second == 100 else 0,
                     "paused": 0, "oldest_pending_seconds": 0, "sample.age.seconds": .1}
                    for second in range(270)]
            MODULE["save"](work / "admission.json", rows)
            attempt = {**receipt(), "result_file": str(report.relative_to(root))}
            reference = MODULE["pending_reference"](root, [attempt])
            self.assertEqual(reference["value"], 7)
            self.assertEqual(reference["sources"][0]["maximum_at_s"], [100.2])
            self.assertEqual(reference["sources"][0]["sample_count"], 180)
            rows[100]["sample.age.seconds"] = 6
            MODULE["save"](work / "admission.json", rows)
            with self.assertRaisesRegex(ValueError, "不完整或过期"):
                MODULE["pending_reference"](root, [attempt])

    def test_completed_group_is_not_reexecuted_on_resume(self):
        with TemporaryDirectory() as temporary:
            controller = Controller.__new__(Controller)
            controller.root = Path(temporary)
            document = {"batch": {"repeat": 5}}
            group = {"fingerprint": MODULE["fingerprint"]({"batch": {}}), "expected": 5,
                     "segments": [], "attempts": [receipt() for _ in range(5)]}
            controller.state = {"scenes": {"007-1": {"groups": {"confirmation/frozen": group}}}}
            controller.persist = Mock()
            controller.verify_frozen = Mock(side_effect=AssertionError("不得启动已完成组"))
            result = controller.group("007-1", "confirmation", "frozen", document, 5, formal=True)
            self.assertTrue(result["verdict"]["qualified"])
            controller.verify_frozen.assert_not_called()

    def test_invalid_resume_requires_explicit_ack_and_each_scene_has_two_replacements(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            jar, agent = root / "app.jar", root / "agent.jar"
            jar.write_bytes(b"fixture")
            agent.write_bytes(b"fixture-agent")
            args = SimpleNamespace(result_root=root, template=TEMPLATE, jar=jar, agent=agent,
                                   resume=False, ack_invalid=None)
            controller = Controller(args)
            controller.state.update(status="needs_attention", attention={"scene": "007-2", "retry_allowed": True})
            controller.persist()
            args.resume = True
            with self.assertRaises(Attention):
                Controller(args)
            args.ack_invalid = "已核查计量证据"
            resumed = Controller(args)
            self.assertEqual(resumed.state["scenes"]["007-2"]["invalid_replacements"], 1)
            self.assertEqual(resumed.state["scenes"]["007-1"]["invalid_replacements"], 0)
            resumed.state["scenes"]["007-2"]["invalid_replacements"] = 2
            resumed.state.update(status="needs_attention", attention={"scene": "007-2", "retry_allowed": True})
            resumed.persist()
            with self.assertRaises(Attention):
                Controller(args)


if __name__ == "__main__":
    unittest.main()
