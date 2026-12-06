"""用原始 JSON/日志夹具检查阶段边界、拒绝、恢复以及独立资格判定。"""

from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from scenario_analysis import evaluate_scenario, finalize_qualification
from steady_runtime import components, report_results


OBSERVE = components()[0].observe
ORIGIN = Decimal(1_000_000)


def stamp(seconds):
    return datetime.fromtimestamp(float(ORIGIN + Decimal(str(seconds))), timezone.utc).isoformat(timespec="microseconds")


def stage(name, role, start, seconds, rate=2, redemption=0, **extra):
    return {"name": name, "role": role, "start_seconds": start, "end_seconds": start + seconds,
            "seconds": seconds, "claim_rate": rate, "redemption_rate": redemption, **extra}


class Fixture:
    """构造已排空且每条请求具有提交确认的完整场景证据。"""

    def __init__(self, folder, stages, *, scenario=None, warmup=0):
        self.folder, self.stages = folder, stages
        self.rows, self.records, self.claims = [], [], {}
        self.end = stages[-1]["end_seconds"]
        self.options = SimpleNamespace(
            stages=stages, scenario={"frozen": True, "require_overload": False, "recovery_pending_max": 1,
                                     "minimum_valid_trials": 5, **(scenario or {})},
            measurement={"warmup_seconds": warmup, "steady_seconds": self.end - warmup,
                         "pending_window_seconds": 10, "segment_seconds": 30},
            observation={"sample_interval_ms": 1000, "admission_sample_validity_seconds": 2},
            steady_thresholds={"throughput_ratio_min": .95, "entry_p99_ms_max": 150,
                               "terminal_p99_ms_max": 500, "redemption_success_min": .99,
                               "redemption_p99_ms_max": 150, "pending_growth_max": 2,
                               "oldest_pending_seconds_max": 5, "drain_seconds_max": 10}, targets={})
        self.trial = SimpleNamespace(name="fixture", options=self.options)
        self.whole = {"window_start_at": stamp(0), "drained": True, "business_violations": {}}
        self.base = {"round": "fixture", "invalid": [], "failures": [], "terminal_p99_ms": 20,
                     "cpu": {"service": {"average_pct": 60}}, "cpu_band_passed": None,
                     "logical_sha256": "fixture", "measurement": self.options.measurement,
                     "steady_thresholds": self.options.steady_thresholds,
                     "bucket_inventory": {"1/0": {"before": 10000, "after": 10000, "used": 0}}}
        number = 0
        intervals = ([stage("warmup", "warmup", 0, warmup)] if warmup else []) + stages
        for part in intervals:
            rates = part.get("activity_rates") or [part["claim_rate"]]
            for activity, rate in enumerate(rates, 1):
                for index in range(part["seconds"] * rate):
                    number += 1
                    offset = part["start_seconds"] + index / rate
                    key = f"claim-{number}"
                    row = {"kind": "claim", "phase": part["name"], "stage_role": part["role"], "offset": offset,
                           "seq": number, "request_id": key, "user": number, "activity": activity,
                           "logical_activity": activity, "planned_replay": False, "sent": True,
                           "status": 202, "body": {}, "start_s": offset + .001, "done_s": offset + .031,
                           "sent_at": stamp(offset + .001), "reply_at": stamp(offset + .031)}
                    self.rows.append(row)
                    self.claims[key] = {"status": "SUCCEEDED", "coupon": number, "activity": activity,
                                        "user": number, "accepted_at": str(ORIGIN + Decimal(str(offset + .01))),
                                        "completed_at": str(ORIGIN + Decimal(str(offset + .029)))}
                    self.records.extend([
                        {"event": "claim_entry_outcome", "claim_request_id": key, "activity_id": str(activity),
                         "user_id": str(number), "verify_only": "false", "arrived_at": stamp(offset + .002),
                         "outcome": "NEW_RESERVATION"},
                        {"event": "claim_acceptance_confirmed", "claim_request_id": key,
                         "first_acceptance": "true", "confirmed_at": stamp(offset + .01)},
                        {"event": "claim_terminal_confirmed", "claim_request_id": key,
                         "first_completion": "true", "confirmed_at": stamp(offset + .03),
                         "granted": "true", "coupon_id": str(number)},
                    ])
            for index in range(part["seconds"] * part["redemption_rate"]):
                offset = part["start_seconds"] + index / part["redemption_rate"]
                self.rows.append({"kind": "redeem", "phase": part["name"], "stage_role": part["role"],
                                  "offset": offset, "request_no": f"{part['name']}-{index}", "coupon": index,
                                  "sent": True, "status": 200, "body": {},
                                  "start_s": offset + .001, "done_s": offset + .021})
        self.rows.sort(key=lambda row: row["offset"])
        self.admission = [{"at_s": second + .2, "observed_at_s": second + .201,
                           "pending": 0, "paused": 0, "oldest_pending_seconds": 0,
                           "sample.age.seconds": .1} for second in range(self.end)]
        self.cpu = []
        for second in range(self.end):
            self.cpu.append({"at_s": second + .2, "cores": {
                "cpu0": [second * 100, second * 40, 0, 0],
                "cpu1": [second * 100, second * 40, 0, 0]}})

    def reject_claims(self, *, outcome="OVERLOADED"):
        for row in self.rows:
            if row["kind"] == "claim":
                row.update(status=503, body={"code": "BUSY"})
        self.claims.clear()
        self.records = [row for row in self.records if row["event"] == "claim_entry_outcome"]
        for row in self.records:
            row["outcome"] = outcome

    def write(self):
        for name, value in (("responses.json", self.rows), ("database.json", {"claims": self.claims}),
                            ("admission.json", self.admission), ("cpu-affinity.json", {"service": "0-1", "driver": "2"})):
            (self.folder / name).write_text(json.dumps(value))
        (self.folder / "cpu.jsonl").write_text("".join(json.dumps(row) + "\n" for row in self.cpu))
        (self.folder / "app.log").write_text("".join(
            stamp(0) + " " + " ".join(f'{key}="{value}"' for key, value in row.items()) + "\n"
            for row in self.records))

    def evaluate(self):
        self.write()
        return evaluate_scenario(self.folder, self.trial, self.whole, deepcopy(self.base), OBSERVE)


class ScenarioAnalysisTest(unittest.TestCase):
    def test_terminal_cohort_crosses_boundary_and_carry_in_does_not_raise_current_tps(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1),
                                                stage("steady", "steady", 20, 60)])
            key = next(row["request_id"] for row in fixture.rows if row["kind"] == "claim" and row["offset"] == 19.5)
            for event in fixture.records:
                if event.get("claim_request_id") == key and event["event"] == "claim_terminal_confirmed":
                    event["confirmed_at"] = stamp(20.03)
            fixture.claims[key]["completed_at"] = str(ORIGIN + Decimal("20.009"))
            result = fixture.evaluate()
            peak, after = result["stage_results"]
            self.assertEqual(peak["terminal_over_500_ms_count"], 1)
            self.assertEqual(peak["terminal_over_500_ms_share"], 1 / 40)
            self.assertEqual(peak["accepted_cohort"], 40)
            self.assertEqual(peak["paired_terminals"], 40)
            self.assertEqual(peak["cohort_confirmed_after_window"], 1)
            self.assertEqual(after["carry_in_grants"], 1)
            self.assertAlmostEqual(after["grant_tps"] - after["current_cohort_grant_tps"], 1 / 60)
            self.assertEqual(result["terminal_p99_ms"], 20)

    def test_all_explicitly_rejected_is_valid_but_fails_throughput(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1)],
                              scenario={"require_overload": True})
            fixture.reject_claims()
            fixture.base.update(invalid=["drained_with_evidence"], failures=["drain_sla", "stock_buckets"])
            result = fixture.evaluate()
            self.assertEqual(result["invalid"], [])
            self.assertTrue(result["scenario_match"])
            self.assertIn("stage:burst:throughput", result["failures"])
            self.assertNotIn("stock_buckets", result["failures"])
            self.assertEqual(result["drain_confirmed_upper_s"], 0)
            self.assertFalse(result["trial_eligible"])

    def test_busy_dependency_error_cannot_be_counted_as_allowed_overload(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1)],
                              scenario={"require_overload": True})
            fixture.reject_claims(outcome="CONNECTION_FAILED")
            result = fixture.evaluate()
            self.assertFalse(result["scenario_match"])
            self.assertEqual(result["stage_results"][0]["overload_rejections"], 0)
            self.assertIn("stage:burst:claim_results", result["failures"])

    def test_single_cpu_peak_and_pending_growth_do_not_prove_burst_overload(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1)],
                              scenario={"require_overload": True})
            for index, row in enumerate(fixture.cpu):
                for values in row["cores"].values():
                    values[1] -= 35 if index >= 10 else 0
            for row in fixture.admission:
                row["pending"] = 10 if row["at_s"] >= 15 else 0
            result = fixture.evaluate()
            self.assertEqual(result["stage_results"][0]["cpu"]["group_peak_pct"], 95)
            self.assertTrue(result["scenario_witness"][0]["pending_growth_observed"])
            self.assertFalse(result["scenario_match"])

    def test_mean_cpu_witness_does_not_require_rejection(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1)],
                              scenario={"require_overload": True})
            for index, row in enumerate(fixture.cpu):
                for values in row["cores"].values():
                    values[1] = index * 10
            result = fixture.evaluate()
            self.assertTrue(result["scenario_match"])
            self.assertTrue(result["trial_eligible"])

    def test_recovery_starts_within_ten_seconds_and_requires_full_thirty_seconds(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("recovery", "recovery", 0, 60)])
            for row in fixture.admission:
                if row["at_s"] < 9.3:
                    row.update(pending=8, paused=1)
            result = fixture.evaluate()
            recovery = result["stage_results"][0]["recovery"]
            self.assertTrue(recovery["confirmed"])
            self.assertEqual(recovery["started_after_drop_seconds"], 10)
            self.assertEqual(recovery["confirmed_after_drop_seconds"], 40)
            self.assertTrue(result["trial_eligible"])
            fixture.admission[10].update(pending=8, paused=1)
            result = fixture.evaluate()
            self.assertFalse(result["recovery_confirmed"])
            self.assertIn("stage:recovery:recovery", result["failures"])

    def test_missing_recovery_reference_is_unconfirmed_not_business_passed(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("recovery", "recovery", 0, 60)],
                              scenario={"frozen": False, "recovery_pending_max": None})
            result = fixture.evaluate()
            self.assertIsNone(result["recovery_confirmed"])
            self.assertEqual(result["failures"], [])
            self.assertFalse(result["business_passed"])
            self.assertFalse(result["trial_eligible"])
            report = report_results([result], OBSERVE)
            self.assertEqual(report["groups"][0]["business_passed_rounds"], 0)

    def test_redemption_during_initial_recovery_still_obeys_entire_stage_slo(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("recovery", "recovery", 0, 60, redemption=1)])
            for row in fixture.rows:
                if row["kind"] == "redeem" and row["offset"] < 5:
                    row["done_s"] = row["start_s"] + .2
            result = fixture.evaluate()
            self.assertTrue(result["recovery_confirmed"])
            self.assertIn("stage:recovery:redemption", result["failures"])

    def test_original_measurement_invalid_is_never_removed_by_valid_stages(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("steady", "steady", 0, 60)])
            fixture.base["invalid"] = ["wall_clock", "driver"]
            result = fixture.evaluate()
            self.assertEqual(result["invalid"], ["driver", "wall_clock"])
            self.assertEqual(result["qualification_status"], "invalid")

    def test_short_stage_missing_cpu_samples_is_invalid_even_if_full_round_looks_valid(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1),
                                                stage("steady", "steady", 20, 60)])
            fixture.cpu = [row for row in fixture.cpu if not 3 <= row["at_s"] < 8]
            result = fixture.evaluate()
            self.assertIn("stage:burst:cpu_samples", result["invalid"])

    def test_light_cpu_target_and_frozen_flag_control_eligibility(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("steady", "steady", 0, 60)])
            fixture.options.targets = {"cpu": {"min_pct": 0, "max_pct": 55}}
            fixture.base["cpu_band_passed"] = False
            result = fixture.evaluate()
            self.assertFalse(result["scenario_match"])
            fixture.base["cpu_band_passed"] = True
            fixture.options.scenario["frozen"] = False
            result = fixture.evaluate()
            self.assertTrue(result["business_passed"])
            self.assertEqual(result["qualification_status"], "unfrozen")
            self.assertFalse(result["trial_eligible"])

    def test_unconfigured_burst_throughput_cannot_qualify(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20)])
            result = fixture.evaluate()
            self.assertIsNone(result["stage_results"][0]["checks"]["throughput"])
            self.assertEqual(result["qualification_status"], "threshold_unconfirmed")

    def test_explicit_cpu_target_is_not_silently_ignored_for_multiple_stages(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, grant_rate_min=1),
                                                stage("steady", "steady", 20, 60)])
            fixture.options.targets = {"cpu": {"min_pct": 0, "max_pct": 55}}
            fixture.base["cpu_band_passed"] = False
            result = fixture.evaluate()
            self.assertFalse(result["scenario_match_checks"]["cpu_target"])
            self.assertFalse(result["trial_eligible"])

    def test_activity_b_cannot_disappear_while_total_arrivals_still_match(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("burst", "burst", 0, 20, activity_rates=[1, 1], grant_rate_min=1)])
            self.assertTrue(fixture.evaluate()["scenario_match"])
            for row in fixture.rows:
                row["logical_activity"] = 1
            result = fixture.evaluate()
            self.assertFalse(result["stage_results"][0]["activity_dispatch"]["2"]["matched"])
            self.assertFalse(result["scenario_match"])

    def test_probe_invalid_recomputes_previously_eligible_qualification(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("steady", "steady", 0, 60)])
            result = fixture.evaluate()
            self.assertTrue(result["trial_eligible"])
            result["invalid"].append("otel")
            finalize_qualification(result)
            self.assertFalse(result["trial_eligible"])

    def test_different_shapes_are_not_merged_by_legacy_rate_and_duration(self):
        with TemporaryDirectory() as temporary:
            fixture = Fixture(Path(temporary), [stage("steady", "steady", 0, 60)])
            first = fixture.evaluate()
            second = deepcopy(first)
            second["stages"][0]["name"] = "other-shape"
            grouped = report_results([first, second], OBSERVE)
            self.assertEqual(len(grouped["groups"]), 2)


if __name__ == "__main__":
    unittest.main()
