"""用临时回执演练停止、补跑和探针计数，全程不创建应用或中间件。"""

from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import run_011 as runner
from evidence import fixture_preflight
from evidence_011 import COMMON_APP, ORDINARY_MAX, POOL, peak_cohort
from evidence_010 import ReconciliationError, reconcile_business
from probes import NS, business_leases, probe_window, slow_windows


class PairScheduleTest(unittest.TestCase):

    def exercise(self, outcomes, resources=None, entry=False, entry_arm=None, wait_causes=False, versions=False):
        calls, clock = [], [0.0]
        with TemporaryDirectory() as temp, ExitStack() as mocks:
            out = Path(temp)
            inputs = out / "inputs"
            inputs.mkdir()
            schedule = {"inputs": {}, "artifacts": {}}
            if entry:
                schedule.update(experiment="011-2", orders=runner.ENTRY_ORDER, max_replacements=0)
            if wait_causes:
                schedule.update(experiment="012-3", orders=runner.WAIT_ORDER)
            if entry_arm:
                schedule.update(orders=((entry_arm,),), entry_arm=entry_arm)
            arms = runner.ENTRY_ORDER[0] if entry else (32, 40)
            if versions:
                schedule.update(experiment="012-4", orders=runner.VERSION_ORDERS, max_replacements=0)
                arms = runner.VERSION_ORDERS[0]
            for n in arms:
                path = inputs / f"pool-{n}.toml"
                path.write_text(f'jar = "{n}.jar"\n' if versions else str(n))
                schedule["inputs"][str(n)] = {"file": path.name, "sha256": runner.digest(path)}

            def batch(folder):
                value = (folder / "input.toml").read_text()
                calls.append(runner.tomllib.loads(value)["jar"] if versions else (value if entry else int(value)))
                clock[0] += 5
                return 0

            def score(*_, **kwargs):
                outcome = outcomes[len(calls) - 1]
                clock[0] += 7
                if versions:
                    self.assertEqual(calls[-1], kwargs["version_jar"])
                return {"invalid": ["driver"] if "invalid" in outcome else [], "correctness": "wrong" not in outcome,
                        "business_passed": outcome == "pass", "scenario_match": outcome == "pass", "drain_seconds": 1}

            def sleep(seconds):
                clock[0] += seconds

            snapshot = set if resources is None else iter(resources).__next__
            for name, value in (("clock_preflight", lambda: 0), ("run_batch", batch), ("score", score), ("deployments", snapshot)):
                mocks.enter_context(patch.object(runner, name, value))
            mocks.enter_context(patch.object(runner.time, "monotonic", lambda: clock[0]))
            mocks.enter_context(patch.object(runner.time, "sleep", sleep))
            try:
                runner.run_pairs(out, schedule, check_collector=(lambda *_: {}) if wait_causes or versions else None)
            except RuntimeError:
                pass
            except SystemExit as error:
                self.assertEqual(1, error.code)
            result = runner.read(out / "pairs.json")
            trials = [t for attempt in result["attempts"] for t in attempt["trials"]]
            self.assertTrue(all((out / t["directory"] / "execution.json").is_file() for t in trials))
            self.assertTrue(all(t["cooldown_seconds"] >= 60 for t in trials[1:]))
            return calls, result

    def test_entry_pair_has_two_40_runs_and_no_replacement(self):
        calls, result = self.exercise(["pass", "pass"], entry=True)
        self.assertEqual(["reference", "diagnostic"], calls)
        self.assertEqual([40, 40], [t["ordinary_max"] for t in result["attempts"][0]["trials"]])
        self.assertEqual({"reference": 1, "diagnostic": 1}, result["valid_in_completed_pairs"])
        for failures in (["invalid"], ["pass", "invalid"], ["wrong"]):
            calls, result = self.exercise(failures, entry=True)
            self.assertEqual(len(failures), len(calls))
            self.assertEqual(("stopped", 0), (result["status"], result["replacements"]))

    def test_wait_causes_runs_one_reference_and_two_diagnostics(self):
        calls, result = self.exercise(["pass"]*3, entry=True, wait_causes=True)
        self.assertEqual(["reference","diagnostic","diagnostic"], calls)
        self.assertEqual({"reference":1,"diagnostic":2}, result["valid_in_completed_pairs"])
        calls, result = self.exercise(["pass","invalid"], entry=True, wait_causes=True)
        self.assertEqual(["reference","diagnostic"], calls)
        self.assertEqual(("stopped",0), (result["status"],result["replacements"]))

    def test_three_version_groups_preserve_nine_attempts_without_retries(self):
        for outcomes, expected in ((["pass"] * 9, "completed"),
                                   (["pass", "invalid"] + ["pass"] * 7, "completed_with_invalid_trials")):
            calls, result = self.exercise(outcomes, versions=True)
            self.assertEqual(["a.jar", "b.jar", "c.jar"] * 3, calls)
            self.assertEqual((expected, 0), (result["status"], result["replacements"]))

    def test_entry_single_runs_only_the_named_arm(self):
        for arm in runner.ENTRY_ORDER[0]:
            calls, result = self.exercise(["pass"], entry=True, entry_arm=arm)
            self.assertEqual([arm], calls)
            self.assertEqual((0, arm, "completed"),
                             (result["completed_pairs"], result["completed_single_arm"], result["status"]))
        calls, result = self.exercise(["invalid"], entry=True, entry_arm="diagnostic")
        self.assertEqual(["diagnostic"], calls)
        self.assertEqual(("stopped", None, 0),
                         (result["status"], result["completed_single_arm"], result["replacements"]))

    def test_complete_including_business_failure(self):
        calls, result = self.exercise(["pass", "over_sla"] + ["pass"] * 4)
        self.assertEqual([32, 40, 40, 32, 32, 40], calls)
        self.assertEqual((3, 0, "completed"), (result["completed_pairs"], result["replacements"], result["status"]))
        self.assertEqual({"32": 3, "40": 3}, result["valid_in_completed_pairs"])
        self.assertEqual(5, result["business_passed_in_completed_pairs"])

    def test_invalid_second_arm_repeats_whole_reversed_pair(self):
        calls, result = self.exercise(["pass"] * 3 + ["invalid"] + ["pass"] * 4)
        self.assertEqual([32, 40, 40, 32, 40, 32, 32, 40], calls)
        self.assertEqual([1, 2, 2, 3], [a["pair"] for a in result["attempts"]])
        self.assertEqual((3, 1), (result["completed_pairs"], result["replacements"]))

    def test_budget_shared_by_all_pairs(self):
        calls, result = self.exercise(["invalid", "pass", "pass", "invalid"])
        self.assertEqual([32, 32, 40, 40], calls)
        self.assertEqual("pair_retry_budget_exhausted", result["stop_reason"])
        self.assertEqual((1, 1), (result["completed_pairs"], result["replacements"]))

    def test_correctness_precedes_invalid(self):
        calls, result = self.exercise(["wrong invalid"])
        self.assertEqual([32], calls)
        self.assertEqual((0, "business_correctness"), (result["replacements"], result["stop_reason"]))

    def test_cleanup_must_finish_before_next_trial(self):
        calls, result = self.exercise(["pass"], [set(), {"network/vx06-test"}])
        self.assertEqual([32], calls)
        self.assertIn("cleanup_failed", result["stop_reason"])
        self.assertIsNone(result["attempts"][0]["trials"][0]["cleaned_at"])

    def test_known_correctness_failure_survives_missing_exit_receipt(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            runner.save(folder / "report/batch-summary.json", {"stop_reason": "business_correctness", "status": "stopped",
                        "attempts": [{"directory": "attempt-1", "template": "repeated-burst", "invalid": ["driver"],
                                      "failures": ["stock_buckets"]}]})
            trial = runner.score(folder, 1, 32, {})
            self.assertIs(trial["correctness"], False)
            self.assertIn("driver", trial["invalid"])

    def test_version_acceptance_uses_frozen_summary_without_recomputing_cases(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            report = folder / "report"
            worker = report / "attempt-1"
            work = worker / "report/repeated-burst"
            runner.save(folder / "exit.status", 0)
            runner.save(worker / "exit.status", 0)
            runner.save(report / "batch-summary.json", {
                "stop_reason": None, "status": "completed",
                "attempts": [{"directory": "attempt-1", "template": "repeated-burst", "invalid": [],
                              "failures": [], "exit_status": 0, "frozen_input_error": None,
                              "business_passed": True, "scenario_match": True}],
            })
            runner.save(work.parent / "environment.json", {
                "arguments": {"jar": "/build/a.jar", "agent": "/build/agent.jar"},
                "jar_sha256": "application", "agent_sha256": "agent",
            })
            runner.save(work / "steady-summary.json", {
                "drain_confirmed_upper_s": 0.1, "generator_omissions": {},
                "invalid": [], "scenario_match": True, "business_passed": True,
            })
            artifacts = {"/build/a.jar": "application", "/build/agent.jar": "agent"}
            with patch.object(runner, "audit", return_value=({"passed": True},)), \
                    patch.object(runner, "verify_runtime", return_value={}), \
                    patch.object(runner, "trial_metrics") as metrics:
                trial = runner.score(folder, 0, 40, artifacts, version_jar="/build/a.jar")
                metrics.assert_not_called()
            self.assertEqual([], trial["invalid"])
            self.assertTrue(trial["correctness"])
            self.assertEqual(0.1, trial["drain_seconds"])


def sample(second, active, pending, queued, full_ns=0):
    pools = {name: {"active": value, "idle": idle, "pending": waiting, "acquireCount": second * 10,
                    "acquireNanos": second * 1000, "timeouts": 0}
             for name, value, idle, waiting in (("ordinary", active, 40 - active, pending), ("redemption", 1, 1, 0))}
    return {"at_ns": second * NS, "pools": pools, "callbacks": 18 if queued else 17, "waiting": queued, "full_ns": full_ns}


class TrialEvidenceTest(unittest.TestCase):

    def test_timed_out_redemption_can_be_committed_but_must_match_its_coupon(self):
        row = {"kind": "redeem", "sent": True, "request_no": "R1", "coupon": 1, "status": None}
        stock = {"8/0": 10}
        db = {"claims": {}, "violations": {}, "stock_buckets": stock, "redemptions": {"R1": {"coupon": 1}}}
        self.assertEqual(1, reconcile_business("trial", {"rows": [row]}, 8, stock, [row], db, rechecks=[])[2])
        db["redemptions"]["R1"]["coupon"] = 2
        with self.assertRaises(ReconciliationError):
            reconcile_business("trial", {"rows": [row]}, 8, stock, [row], db, rechecks=[])

    def test_active_and_full_queued_overlap_use_same_point(self):
        points = [sample(0, 32, 0, 0), sample(1, 33, 2, 0, 100), sample(2, 32, 1, 5, 400),
                  sample(3, 40, 4, 6, 900), sample(4, 31, 0, 1, 1000)]
        row = probe_window(points, [(NS, 3 * NS), (4 * NS, 5 * NS)])
        pool = row["pools"]["ordinary"]
        self.assertEqual((1, 1 / 3, 40, 30), (pool["active_gt_32_samples"], pool["active_gt_32_share"],
                                                pool["active_plus_idle_peak"], pool["borrow_count"]))
        self.assertEqual((2, 5, 1), (row["full_queued_samples"], row["waiting_messages_peak"], row["full_queued_and_pool_wait_samples"]))
        self.assertAlmostEqual(500 / NS, row["callback_full_seconds"])
        self.assertEqual(0, probe_window(points, [(2 * NS, 3 * NS)])["pools"]["ordinary"]["active_gt_32_samples"])

    def test_actual_send_cohort_includes_cross_phase_terminal(self):
        responses = [{"kind": "claim", "sent": True, "start_s": sec, "offset": off, "request_id": key,
                      "status": code, "body": {}} for sec, off, key, code in (
                          (89.99, 90.01, "early", 202), (109.99, 109.98, "late", 202),
                          (102, 102, "denied", 429), (98, 98, "unknown", None), (110, 109.99, "next", 202))]
        ids, result = peak_cohort(responses, {"late": 2000, "early": 100, "next": 5000},
                                  {"name": "burst", "start_seconds": 90, "end_seconds": 110,
                                   "accepted_cohort": 1, "paired_terminals": 1, "terminal_p99_ms": 2000})
        self.assertEqual({"late"}, ids)
        self.assertEqual({"sent": 3, "accepted": 1, "paired": 1, "rejected": 1, "unresolved": 1}, result)

    def test_stage_borrow_mean_is_weighted_and_excludes_recovery(self):
        def bucket(n, ns):
            return {"GRANT_WRITE": {"borrowed": n, "waitNs": ns, "commitNs": 22}}

        lease = {"seconds": {"0": bucket(1, 1000), "1": bucket(100, 90000), "3": bucket(3, 9000)}}
        result = business_leases(lease, [(0, 1), (3, 4)])["GRANT_WRITE"]
        self.assertEqual(4, result["borrows"])
        self.assertEqual(0.0025, result["mean_acquire_ms"])

    def test_multisession_overlap_uses_acceptance_to_terminal_interval(self):
        clusters = [(NS, 2 * NS, [(NS, 2 * NS, 1, "CLAIM_WRITE"), (NS, 2 * NS, 2, "GRANT_WRITE")])]
        points = [sample(s, 32, 0, s) for s in (0, 1, 2)]
        rows = slow_windows(clusters, 0, [("peak", 0, 2 * NS), ("recovery", 2 * NS, 3 * NS)], points,
                            {"in": 1500, "after": 100}, {"in": 3 * NS, "after": 3 * NS}, {"in"})
        self.assertEqual((["peak"], 1, 1500, 1), (rows[0]["phases"], rows[0]["overlapping_peak_pairs"],
                                                 rows[0]["overlapping_terminal_p99_ms"], len(rows[0]["queue_inside"])))

    def test_preflight_rejects_wrong_min_or_one_wrong_bucket(self):
        opts = SimpleNamespace(effective_app=COMMON_APP | {ORDINARY_MAX: 40, POOL + "pool-name": "voucherx-ordinary"},
                               buckets=2, fixtures={"activity_count": 1}, environment={"rocketmq": {"read_queues": 8, "write_queues": 8}},
                               workload=SimpleNamespace(quantity_per_activity=5, claim_users=4, redemption_coupons=1))
        def gauges(low, high):
            return {k: [{"statistic": "VALUE", "value": v}] for k, v in (("min", low), ("max", high))}
        observed = {"pools": {"voucherx-ordinary": gauges(32, 40), "voucherx-redemption": gauges(0, 4)},
                    "grant_consumer_concurrency": 18, "fixture_accounts": 5, "last_claim_account_checked": 4,
                    "rocketmq_queues": [{"read_queues": 8, "write_queues": 8}]}
        stock = {"7/0": 3, "7/1": 2, "8/0": 0}
        self.assertTrue(fixture_preflight(opts, observed, stock, {7})["passed"])
        observed["pools"]["voucherx-ordinary"] = gauges(40, 40)
        checks = fixture_preflight(opts, observed, stock | {"7/1": 1}, {7})["checks"]
        self.assertFalse(checks["voucherx-ordinary"])
        self.assertFalse(checks["initial_stock"])


if __name__ == "__main__":
    unittest.main()
