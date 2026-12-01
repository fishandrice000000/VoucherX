"""离线验证探索边界、固定长窗验收和无效重试预算。"""

import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from batch import Batch, candidate_rates, next_screen_rate, recommendation, scenario_groups


SETTINGS = {"initial_rates": [150, 175], "min_rate": 100, "max_rate": 225,
            "max_screen_rounds": 4, "cpu_min_pct": 50, "cpu_max_pct": 70}


def result(rate, cpu, *, failures=(), invalid=(), phase="screen"):
    return {"claim_rate": rate, "cpu_pct": cpu, "cpu_band_passed": 50 <= cpu <= 70,
            "failures": list(failures), "invalid": list(invalid), "phase": phase}


class BatchTest(unittest.TestCase):
    def test_search_starts_low_and_avoids_raising_a_failed_first_rate(self):
        self.assertEqual(next_screen_rate([], SETTINGS), 150)
        self.assertEqual(next_screen_rate([result(150, 60)], SETTINGS), 175)
        self.assertEqual(next_screen_rate([result(150, 75)], SETTINGS), 125)
        self.assertEqual(next_screen_rate([result(150, 60, failures=["terminal_p99"])], SETTINGS), 125)

    def test_search_bounds_and_midpoint(self):
        low = [result(150, 40), result(175, 45)]
        self.assertEqual(next_screen_rate(low, SETTINGS), 200)
        self.assertEqual(next_screen_rate(low + [result(200, 48)], SETTINGS), 225)
        self.assertIsNone(next_screen_rate(low + [result(200, 48), result(225, 49)], SETTINGS))
        self.assertEqual(next_screen_rate([result(150, 45), result(175, 75)], SETTINGS), 165)
        self.assertIsNone(next_screen_rate([result(150, 60), result(175, 75)], SETTINGS))

    def test_candidate_requires_all_three_outcomes(self):
        rows = [result(125, 45), result(150, 60), result(175, 65, failures=["pending_growth"]),
                result(200, 70, invalid=["wall_clock"])]
        self.assertEqual(candidate_rates(rows), [150])

    def test_confirmations_preserve_failure_and_ignore_invalid_replacement(self):
        rows = [result(150, 60, phase="confirm"), result(150, 61, phase="confirm"),
                result(150, 59, phase="confirm", failures=["terminal_p99"])]
        self.assertIsNone(recommendation(rows, 3)["recommended"])
        rows[-1]["failures"] = []
        rows.append(result(150, 40, phase="confirm", invalid=["wall_clock"]))
        self.assertEqual(recommendation(rows, 3)["recommended"]["claim_rate"], 150)

    def test_no_extra_valid_attempt_can_hide_a_failed_confirmation(self):
        rows = [result(150, 60, phase="confirm") for _ in range(4)]
        self.assertIsNone(recommendation(rows, 3)["recommended"])

    def batch(self, responses):
        batch = Batch.__new__(Batch)
        batch.settings = {"retry_invalid_per_round": 1, "retry_invalid_total": 3,
                          "stop_after_consecutive_invalid": 2}
        batch.attempts = []
        batch.retry_count = 0
        batch.consecutive_invalid = 0
        batch.stopped = None
        iterator = iter(responses)

        def attempt(*args):
            row = next(iterator)
            batch.attempts.append(row)
            batch.consecutive_invalid = batch.consecutive_invalid + 1 if row["invalid"] else 0
            return row

        batch.attempt = attempt
        batch.resolve_invalid = lambda row: True
        return batch

    def test_only_invalid_results_consume_retry_budget(self):
        failed = result(150, 60, failures=["terminal_p99"])
        batch = self.batch([failed])
        self.assertIs(batch.slot("confirm", "long", 150), failed)
        self.assertEqual(batch.retry_count, 0)
        valid = result(150, 60)
        batch = self.batch([result(150, 60, invalid=["pool_leases"]), valid])
        self.assertIs(batch.slot("confirm", "long", 150), valid)
        self.assertEqual(batch.retry_count, 1)

    def test_consecutive_invalid_stops_and_correctness_never_retries(self):
        invalid = result(150, 60, invalid=["pool_leases"])
        batch = self.batch([invalid, invalid])
        self.assertIsNone(batch.slot("confirm", "long", 150))
        self.assertEqual(batch.stopped, "consecutive_invalid")
        batch = self.batch([result(150, 60, failures=["stock_buckets"])])
        self.assertIsNone(batch.slot("confirm", "long", 150))
        self.assertEqual(batch.retry_count, 0)

    def test_scenario_baseline_requires_exactly_five_valid_eligible_trials(self):
        metadata = {"description": "opening", "minimum_valid_trials": 5, "frozen": True}
        rounds = {"opening": SimpleNamespace(options=SimpleNamespace(scenario=metadata))}
        rows = [{**result(100, 60), "template": "opening", "attempt": i, "directory": str(i),
                 "trial_eligible": True, "logical_sha256": "plan", "configuration_sha256": "config"}
                for i in range(1, 6)]
        self.assertTrue(scenario_groups(rows, rounds)["opening"]["baseline_qualified"])
        rows.append({**rows[0], "invalid": ["wall_clock"]})
        self.assertTrue(scenario_groups(rows, rounds)["opening"]["baseline_qualified"])
        rows[0]["failures"] = ["terminal_p99"]
        rows[0]["trial_eligible"] = False
        self.assertFalse(scenario_groups(rows, rounds)["opening"]["baseline_qualified"])
        rows.append({**rows[1], "attempt": 7})
        self.assertIn("valid_trial_count", scenario_groups(rows, rounds)["opening"]["reasons"])

    def test_scenario_unfrozen_or_mixed_configuration_cannot_be_baseline(self):
        metadata = {"description": "opening", "minimum_valid_trials": 5, "frozen": False}
        rounds = {"opening": SimpleNamespace(options=SimpleNamespace(scenario=metadata))}
        rows = [{**result(100, 60), "template": "opening", "attempt": i, "directory": str(i),
                 "trial_eligible": True, "logical_sha256": "plan", "configuration_sha256": "config"}
                for i in range(1, 6)]
        self.assertIn("configuration_unfrozen", scenario_groups(rows, rounds)["opening"]["reasons"])
        metadata["frozen"] = True
        rows[-1]["configuration_sha256"] = "changed"
        self.assertIn("configuration_mismatch", scenario_groups(rows, rounds)["opening"]["reasons"])

    def test_worker_actual_configuration_and_post_run_freeze_are_checked(self):
        for changed_plan, changed_source in ((False, False), (True, False), (False, True)):
            with self.subTest(plan=changed_plan, source=changed_source), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                jar = root / "app.jar"
                jar.write_bytes(b"test fixture")
                batch = Batch.__new__(Batch)
                batch.options = SimpleNamespace(out=root / "out", cli={}, jar=jar, agent=None)
                batch.attempts = []
                batch.hashes = {str(jar): "jar-hash"}
                batch.consecutive_invalid = 0
                batch.cooldown = Mock(return_value=60)
                batch.verify_frozen = Mock(side_effect=[None, None, RuntimeError("changed") if changed_source else None])
                batch.save = Mock()
                plan = {"load": {"claim_rate": 175}, "pool": 32}
                trial = SimpleNamespace(options=SimpleNamespace(
                    claim_rate=175, redemption_rate=10, workload=SimpleNamespace(logical_sha256="plan")))

                class Worker:
                    def __init__(self, command, **kwargs):
                        report = Path(command[command.index("--out") + 1])
                        report.mkdir()
                        (report / "steady-summary.json").write_text(json.dumps({"rounds": [{
                            "invalid": [], "failures": [], "logical_sha256": "plan",
                            "cpu": {"service": {"average_pct": 66}}}]}))
                        (report / "environment.json").write_text(json.dumps({
                            "jar_sha256": "jar-hash", "rounds": {
                                "opening": {**plan, "pool": 24} if changed_plan else plan}}))
                        self.returncode = 0

                    def wait(self):
                        return 0

                with patch("batch.derived_trial", return_value=trial), patch("batch.round_archive", return_value=plan), patch(
                        "batch.subprocess.Popen", Worker):
                    row = batch.attempt("fixed", "opening", None, "slot", 0)
                self.assertEqual(3, batch.verify_frozen.call_count)
                self.assertEqual(changed_plan, "configuration_mismatch" in row["invalid"])
                self.assertEqual(changed_source, "frozen_input_changed" in row["invalid"])
                if not changed_plan:
                    self.assertEqual(row["configuration_sha256"], row["observed_configuration_sha256"])


if __name__ == "__main__":
    unittest.main()
