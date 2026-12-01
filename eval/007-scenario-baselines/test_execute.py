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
Controller, Attention = MODULE["Controller"], MODULE["Attention"]
TEMPLATE = Path(__file__).with_name("candidates.toml")


def observed(rate, business=True, overload=False, fit=False):
    return {"rate": rate, "business_passed": business, "overload": overload, "fit": fit}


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

    def test_peak_moves_only_inside_bounds_and_stops_after_fit(self):
        select = MODULE["next_peak"]
        self.assertEqual(select([]), 300)
        self.assertEqual(select([observed(300, business=False)]), 250)
        self.assertEqual(select([observed(300)]), 350)
        self.assertIsNone(select([observed(300), observed(350), observed(400)]))
        self.assertIsNone(select([observed(300, overload=True, fit=True)]))
        self.assertIsNone(select([observed(200, business=False)]))

    def test_one_bracket_refinement_and_four_candidate_limit(self):
        select = MODULE["next_peak"]
        history = [observed(300), observed(350, business=False)]
        self.assertEqual(select(history), 325)
        self.assertIsNone(select(history + [observed(325)]))
        self.assertIsNone(select(history + [observed(325), observed(400)]))

    def test_inherited_non_fifty_start_does_not_consume_refinement(self):
        select = MODULE["next_peak"]
        self.assertEqual(select([observed(275), observed(325, business=False)], 275), 300)
        self.assertEqual(select([observed(325, business=False), observed(275)], 325), 300)
        self.assertIsNone(select([observed(275), observed(325, business=False), observed(300)], 275))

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
