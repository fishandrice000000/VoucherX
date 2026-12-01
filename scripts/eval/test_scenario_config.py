"""验证阶段计划的时间、活动速率、夹具预算与候选冻结边界。"""

from collections import Counter
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest
from zipfile import ZipFile

from config import configure, round_archive


class ScenarioConfigurationTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.folder = Path(directory.name)
        self.root = Path(__file__).resolve().parents[2]
        self.jar = self.folder / "app.jar"
        with ZipFile(self.jar, "w") as archive:
            archive.write(self.root / "src/main/resources/application.properties", "BOOT-INF/classes/application.properties")
        self.document = {
            "version": 1, "mode": "capacity",
            "load": {"claim_rate": 3, "redemption_rate": 1},
            "measurement": {"warmup_seconds": 2, "warmup_low_rate_seconds": 2,
                            "warmup_claim_rate_ratio": .5, "pending_window_seconds": 1, "segment_seconds": 2},
            "fixtures": {"activity_count": 2, "buckets": 1, "max_users": 49, "quantity_per_activity": 50},
            "app": {"voucherx.claim.redis.tokens-per-second": 4},
            "observation": {"sample_interval_ms": 25},
            "rounds": [{"name": "pulse", "scenario": {"description": "低段与突发", "require_overload": True},
                        "stages": [
                            {"name": "before", "role": "steady", "seconds": 2, "claim_rate": 3, "redemption_rate": 1},
                            {"name": "peak", "role": "burst", "seconds": 2, "claim_rate": 8, "redemption_rate": 2,
                             "grant_rate_min": 4},
                            {"name": "after", "role": "recovery", "seconds": 4, "claim_rate": 3, "redemption_rate": 1,
                             "recovery_start_seconds": 1, "recovery_stable_seconds": 2},
                        ]}],
        }

    def parse(self, document=None, **cli):
        return configure({"out": self.folder / "out", "jar": self.jar, **cli}, self.root,
                         self.document if document is None else document)

    def test_integer_pending_override_requires_reference_and_is_applied_once(self):
        doc = deepcopy(self.document)
        doc["thresholds"] = {"relative_tolerance": .10}
        scenario = doc["rounds"][0]["scenario"]
        scenario["recovery_pending_limit"] = 8
        with self.assertRaisesRegex(ValueError, "recovery_pending_limit"):
            self.parse(doc)
        scenario["recovery_pending_max"] = 7
        trial = self.parse(doc).rounds["pulse"]
        self.assertEqual(8, round_archive(trial)["scenario"]["recovery_pending_max"])
        self.assertEqual(7, scenario["recovery_pending_max"])
        for invalid in (-1, 7.7, True):
            scenario["recovery_pending_limit"] = invalid
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "recovery_pending_limit"):
                self.parse(doc)

    def test_total_duration_boundaries_and_actual_request_budget(self):
        result = self.parse()
        options = result.rounds["pulse"].options
        self.assertEqual(10, options.seconds)
        self.assertEqual(8, options.measurement["steady_seconds"])
        self.assertEqual([(2, 4), (4, 6), (6, 10)],
                         [(s["start_seconds"], s["end_seconds"]) for s in options.stages])
        counts = Counter((r["phase"], r["kind"]) for r in options.workload.rows)
        self.assertEqual({("warmup", "claim"): 3, ("warmup", "redeem"): 2,
                          ("before", "claim"): 6, ("before", "redeem"): 2,
                          ("peak", "claim"): 16, ("peak", "redeem"): 4,
                          ("after", "claim"): 12, ("after", "redeem"): 4}, dict(counts))
        self.assertEqual(37, options.workload.claim_users)
        self.assertEqual(12, options.workload.redemption_coupons)
        self.assertEqual(49, len(options.workload.rows))
        for stage in [{"name": "warmup", "role": "warmup", "start_seconds": 0, "end_seconds": 2}, *options.stages]:
            rows = [r for r in options.workload.rows if r["phase"] == stage["name"]]
            self.assertTrue(all(stage["start_seconds"] <= r["offset"] < stage["end_seconds"] for r in rows))
            self.assertEqual({stage["role"]}, {r["stage_role"] for r in rows})
        self.assertFalse((self.folder / "out").exists())

    def test_activity_b_keeps_its_absolute_rate_across_peak(self):
        document = deepcopy(self.document)
        for stage, rates in zip(document["rounds"][0]["stages"], ([2, 1], [7, 1], [2, 1])):
            stage["activity_rates"] = rates
        options = self.parse(document).rounds["pulse"].options
        for stage in options.stages:
            claims = [r for r in options.workload.rows if r["kind"] == "claim" and r["phase"] == stage["name"]]
            self.assertEqual([stage["start_seconds"] + second for second in range(stage["seconds"])],
                             [r["offset"] for r in claims if r["activity"] == 2])
            self.assertTrue(all(r["logical_activity"] == r["activity"] for r in claims))
            self.assertEqual({1: stage["seconds"] * stage["activity_rates"][0], 2: stage["seconds"]},
                             dict(Counter(r["activity"] for r in claims)))
        original = options.workload
        document["rounds"][0]["stages"][1]["activity_rates"] = [6, 2]
        changed = self.parse(document).rounds["pulse"].options.workload
        self.assertNotEqual(original.logical_sha256, changed.logical_sha256)

    def test_zero_rate_stage_does_not_generate_requests(self):
        document = deepcopy(self.document)
        document["rounds"][0]["stages"][0].update(claim_rate=0, redemption_rate=0, activity_rates=[0, 0])
        options = self.parse(document).rounds["pulse"].options
        self.assertFalse(any(r["phase"] == "before" for r in options.workload.rows))
        self.assertEqual(10, options.seconds)

    def test_candidate_defaults_and_archive_preserve_unconfirmed_thresholds(self):
        trial = self.parse().rounds["pulse"]
        scenario = trial.options.scenario
        self.assertFalse(scenario["frozen"])
        self.assertIsNone(scenario["recovery_pending_max"])
        self.assertEqual(85, scenario["overload_cpu_pct"])
        self.assertEqual(5, scenario["minimum_valid_trials"])
        archive = round_archive(trial)
        self.assertEqual(scenario, archive["scenario"])
        self.assertEqual(trial.options.stages, archive["stages"])
        self.assertEqual(49, archive["fixture_plan"]["accounts"])

    def test_frozen_scenario_requires_explicit_peak_and_recovery_gates(self):
        document = deepcopy(self.document)
        scenario = document["rounds"][0]["scenario"]
        scenario["frozen"] = True
        with self.assertRaisesRegex(ValueError, "recovery_pending_max"):
            self.parse(document)
        scenario["recovery_pending_max"] = 3
        self.assertTrue(self.parse(document).rounds["pulse"].options.scenario["frozen"])
        peak = document["rounds"][0]["stages"][1]
        for value in (None, 0):
            if value is None:
                peak.pop("grant_rate_min")
            else:
                peak["grant_rate_min"] = value
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "grant_rate_min"):
                self.parse(document)

    def test_only_burst_may_exceed_unchanged_token_rate(self):
        options = self.parse().rounds["pulse"].options
        self.assertEqual(4, options.effective_app["voucherx.claim.redis.tokens-per-second"])
        document = deepcopy(self.document)
        document["rounds"][0]["scenario"]["require_overload"] = False
        document["rounds"][0]["stages"][1]["role"] = "steady"
        with self.assertRaisesRegex(ValueError, "仅 burst"):
            self.parse(document)

    def test_duration_and_flattening_overrides_are_rejected(self):
        for cli in ({"claim_rate": 3}, {"redemption_rate": 1}, {"burst_rate": 8}, {"seconds": 10}, {"steady": 8}):
            with self.subTest(cli=cli), self.assertRaisesRegex(ValueError, "stages"):
                self.parse(**cli)
        document = deepcopy(self.document)
        document["measurement"]["steady_seconds"] = 9
        with self.assertRaisesRegex(ValueError, "stages 总时长"):
            self.parse(document)
        document["rounds"][0]["measurement"] = {"steady_seconds": 8}
        self.assertEqual(10, self.parse(document).rounds["pulse"].options.seconds)
        document["rounds"][0]["measurement"]["steady_seconds"] = 8.0
        with self.assertRaisesRegex(ValueError, "正整数"):
            self.parse(document)
        document["rounds"][0]["measurement"]["steady_seconds"] = 8
        document["load"]["seconds"] = 8
        with self.assertRaisesRegex(ValueError, "预热与稳态总时长"):
            self.parse(document)

    def test_configuration_reparse_keeps_exact_final_plan(self):
        result = self.parse()
        derived = self.parse(result.document)
        self.assertEqual(result.rounds["pulse"].options.workload, derived.rounds["pulse"].options.workload)
        document = deepcopy(self.document)
        document["fixtures"]["max_users"] = 100
        moved = self.parse(document, warmup=3, ramp_seconds=3)
        self.assertEqual(3, moved.rounds["pulse"].options.stages[0]["start_seconds"])
        self.assertNotEqual(result.rounds["pulse"].options.workload.logical_sha256,
                            moved.rounds["pulse"].options.workload.logical_sha256)

    def test_actual_fixture_shortage_is_rejected_before_output(self):
        document = deepcopy(self.document)
        document["fixtures"]["max_users"] = 48
        with self.assertRaisesRegex(ValueError, "49 个账号"):
            self.parse(document)
        document["fixtures"].update(max_users=49, quantity_per_activity=12)
        with self.assertRaisesRegex(ValueError, "库存"):
            self.parse(document)
        self.assertFalse((self.folder / "out").exists())

    def test_malformed_or_ambiguous_stage_configs_are_rejected(self):
        mutations = (
            lambda r: r["stages"][1].update(name="before"),
            lambda r: r["stages"][0].update(name="warmup"),
            lambda r: r["stages"][0].update(role="unknown"),
            lambda r: r["stages"][0].update(seconds=True),
            lambda r: r["stages"][0].update(claim_rate=-1),
            lambda r: r["stages"][0].update(activity_rates=[3]),
            lambda r: r["stages"][0].update(activity_rates=[1, 1]),
            lambda r: r["stages"][0].update(recovery_start_seconds=1),
            lambda r: r["stages"][2].update(recovery_start_seconds=3),
            lambda r: r["stages"][1].update(grant_rate_min=float("nan")),
            lambda r: r["scenario"].update(frozen="false"),
            lambda r: r["scenario"].update(overload_cpu_pct=101),
            lambda r: r["scenario"].update(recovery_pending_max=-1),
        )
        for index, mutate in enumerate(mutations):
            document = deepcopy(self.document)
            mutate(document["rounds"][0])
            with self.subTest(index=index), self.assertRaises(ValueError):
                self.parse(document)
        document = deepcopy(self.document)
        document["rounds"][0]["stages"][0]["activity_rates"] = [2, 1]
        document["load"]["replay_share"] = .1
        with self.assertRaisesRegex(ValueError, "同号重放"):
            self.parse(document)

    def test_stages_require_measured_capacity_and_sequence_batch(self):
        document = deepcopy(self.document)
        document.pop("measurement")
        with self.assertRaisesRegex(ValueError, "measurement"):
            self.parse(document)
        document = deepcopy(self.document)
        document["batch"] = {"strategy": "cpu_band"}
        with self.assertRaisesRegex(ValueError, "sequence"):
            self.parse(document)

    def test_each_stage_has_cpu_budget_and_steady_pending_windows_do_not_overlap(self):
        document = deepcopy(self.document)
        document["rounds"][0]["stages"][0]["seconds"] = 1
        document["rounds"][0]["stages"][2]["seconds"] = 60
        document["fixtures"].update(max_users=1000, quantity_per_activity=1000)
        document["observation"]["sample_interval_ms"] = 1000
        with self.assertRaisesRegex(ValueError, "至少 2 个 CPU"):
            self.parse(document)
        document = deepcopy(self.document)
        document["measurement"]["pending_window_seconds"] = 2
        with self.assertRaisesRegex(ValueError, "稳态阶段积压首尾窗口不能重叠"):
            self.parse(document)

    def test_legacy_metadata_does_not_change_plan_or_enable_stage_scoring(self):
        document = deepcopy(self.document)
        document["rounds"][0].pop("stages")
        document["rounds"][0].pop("scenario")
        document["measurement"]["steady_seconds"] = 8
        plain = self.parse(document).rounds["pulse"]
        document["rounds"][0]["scenario"] = {"description": "既有稳态基线", "frozen": True}
        labeled = self.parse(document).rounds["pulse"]
        self.assertEqual(plain.options.workload, labeled.options.workload)
        self.assertIsNone(labeled.options.stages)
        self.assertFalse(any("stage_role" in row for row in labeled.options.workload.rows))
        self.assertFalse(any("logical_activity" in row for row in labeled.options.workload.rows))
        self.assertNotIn("stages", round_archive(labeled))
        self.assertTrue(round_archive(labeled)["scenario"]["frozen"])


if __name__ == "__main__":
    unittest.main()
