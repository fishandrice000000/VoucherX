"""验证可配置稳态计划在启动环境前完成预算、依赖与批次校验。"""

from copy import deepcopy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from config import configure
from experiment import configured_cpu


class CapacityConfigurationTest(unittest.TestCase):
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
            "measurement": {"warmup_seconds": 2, "steady_seconds": 2, "warmup_low_rate_seconds": 2,
                            "warmup_claim_rate_ratio": .5, "pending_window_seconds": 1, "segment_seconds": 1},
            "fixtures": {"activity_count": 1, "buckets": 1, "user_distribution": "round-robin",
                         "claim_users": 9, "max_users": 13, "quantity_per_activity": 9},
            "observation": {"sample_interval_ms": 25},
            "rounds": [{"name": "a"}, {"name": "b"}],
        }

    def parse(self, document=None, **cli):
        return configure({"out": self.folder / "out", "jar": self.jar, **cli}, self.root,
                         self.document if document is None else document)

    def test_final_ramped_plan_uses_actual_budget_and_stable_identity(self):
        result = self.parse()
        left, right = (trial.options for trial in result.rounds.values())
        claims = [row for row in left.workload.rows if row["kind"] == "claim"]
        self.assertEqual(4, left.seconds)
        self.assertEqual(9, len(claims))
        self.assertEqual(9, len({row["user"] for row in claims}))
        self.assertEqual(3, sum(row["phase"] == "warmup" for row in claims))
        self.assertEqual([0, 2 / 3, 4 / 3], [row["offset"] for row in claims[:3]])
        self.assertEqual(left.workload.logical_sha256, right.workload.logical_sha256)
        self.assertEqual({"a", "b"}, set(result.batch["sequence"]))
        self.assertFalse((self.folder / "out").exists())

    def test_round_overrides_and_explicit_cli_take_precedence(self):
        document = deepcopy(self.document)
        document["rounds"][1]["measurement"] = {"warmup_claim_rate_ratio": 1}
        document["fixtures"].update(claim_users=12, max_users=16, quantity_per_activity=12)
        document["thresholds"] = {"terminal_p99_ms_max": 400}
        document["rounds"][1]["thresholds"] = {"terminal_p99_ms_max": 450}
        options = self.parse(document, warmup_ratio=.5, consumer=12, ordinary_pool=24)
        for trial in options.rounds.values():
            self.assertEqual(.5, trial.options.measurement["warmup_claim_rate_ratio"])
            self.assertEqual(12, trial.options.effective_app["voucherx.claim.delivery.consumer-concurrency"])
            self.assertEqual(24, trial.options.effective_app["spring.datasource.hikari.maximum-pool-size"])
        self.assertEqual(450, options.rounds["b"].options.steady_thresholds["terminal_p99_ms_max"])
        derived = self.parse(options.document)
        self.assertEqual(options.rounds["b"].options.workload, derived.rounds["b"].options.workload)

    def test_relative_tolerance_expands_only_performance_boundaries(self):
        from capacity_config import effective_performance_limits
        gates = {"relative_tolerance": .10}
        stages = [{"role": "burst", "grant_rate_min": 166.25},
                  {"role": "recovery", "recovery_start_seconds": 10, "recovery_stable_seconds": 30}]
        scenario = {"overload_cpu_pct": 85, "recovery_pending_max": 7}
        target = {"cpu": {"min_pct": 50, "max_pct": 70}}
        limits = effective_performance_limits(gates, stages, scenario, target)
        self.assertEqual((165, 550, .891, .855), tuple(limits[k] for k in
                         ("entry_p99_ms_max", "terminal_p99_ms_max", "redemption_success_min", "throughput_ratio_min")))
        self.assertEqual((149.625, 11, 30), (stages[0]["grant_rate_min"], stages[1]["recovery_start_seconds"],
                                            stages[1]["recovery_stable_seconds"]))
        self.assertEqual({"overload_cpu_pct": 76.5, "recovery_pending_max": 7.7}, scenario)
        for ratio in (0, .10):
            explicit = {"overload_cpu_pct": 85, "recovery_pending_max": 7, "recovery_pending_limit": 8}
            effective_performance_limits({"relative_tolerance": ratio}, [], explicit, {})
            self.assertEqual(8, explicit["recovery_pending_max"])
        self.assertEqual({"cpu": {"min_pct": 45, "max_pct": 77}}, target)
        self.document["thresholds"] = gates
        self.document["rounds"][1]["thresholds"] = {"relative_tolerance": 0}
        config = self.parse()
        self.assertEqual(165, config.rounds["a"].options.steady_thresholds["entry_p99_ms_max"])
        self.assertEqual(150, config.rounds["b"].options.steady_thresholds["entry_p99_ms_max"])
        self.assertEqual(165, self.parse(config.document).rounds["a"].options.steady_thresholds["entry_p99_ms_max"])
        self.document["thresholds"]["relative_tolerance"] = 1
        with self.assertRaisesRegex(ValueError, "relative_tolerance"):
            self.parse()

    def test_budget_and_window_conflicts_are_rejected_before_output(self):
        changes = (
            ("load", "seconds", 5), ("fixtures", "max_users", 12),
            ("fixtures", "claim_users", 8), ("fixtures", "quantity_per_activity", 8),
            ("measurement", "warmup_low_rate_seconds", 3),
            ("measurement", "pending_window_seconds", 2),
            ("measurement", "warmup_claim_rate_ratio", float("nan")),
        )
        for table, key, value in changes:
            document = deepcopy(self.document)
            document[table][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.parse(document)
            self.assertFalse((self.folder / "out").exists())

    def test_probe_dependencies_and_mysql_capacity_are_explicit(self):
        document = deepcopy(self.document)
        document["observation"]["probes"] = {"claim_entry_details": True}
        with self.assertRaisesRegex(ValueError, "commit_details"):
            self.parse(document)
        document["observation"]["probes"] = {"pool_leases": True}
        with self.assertRaisesRegex(ValueError, "grant"):
            self.parse(document)
        document["observation"]["probes"]["grant"] = True
        document["environment"] = {"mysql": {"events_statements_history_long_size": 24000}}
        result = self.parse(document)
        self.assertEqual(24000, result.mysql["events_statements_history_long_size"])
        self.assertEqual(50000, result.rounds["a"].options.environment["mysql"]["events_waits_history_long_size"])
        document["observation"]["probes"]["commit_details"] = True
        with self.assertRaisesRegex(ValueError, "OTel"):
            self.parse(document)

    def test_commit_pairing_scope_inheritance_and_invalid_value(self):
        self.document["observation"]["commit_pairing_scope"] = "target_window"
        self.document["rounds"][1]["observation"] = {"commit_pairing_scope": "whole_round"}
        rounds = self.parse(self.document).rounds
        self.assertEqual("target_window", rounds["a"].options.observation["commit_pairing_scope"])
        self.assertEqual("whole_round", rounds["b"].options.observation["commit_pairing_scope"])
        self.document["observation"]["commit_pairing_scope"] = "unknown"
        with self.assertRaisesRegex(ValueError, "commit_pairing_scope"):
            self.parse(self.document)

    def test_group_commit_chain_requires_boolean_and_commit_details(self):
        self.document["observation"]["group_commit_chain"] = "true"
        with self.assertRaisesRegex(ValueError, "group_commit_chain 须为布尔"):
            self.parse()
        self.document["observation"]["group_commit_chain"] = True
        with self.assertRaisesRegex(ValueError, "group_commit_chain 需要 commit_details"):
            self.parse()

    def test_redo_lsn_requires_chain_and_boolean(self):
        self.document["observation"]["redo_lsn"] = 1
        with self.assertRaisesRegex(ValueError, "redo_lsn 须为布尔"):
            self.parse()
        self.document["observation"]["redo_lsn"] = True
        with self.assertRaisesRegex(ValueError, "redo_lsn 需要 group_commit_chain"):
            self.parse()

    def test_group_commit_window_checks_integer_dependency_and_steady_length(self):
        keys = self.document["observation"]
        for invalid in (False, 0.5, -1):
            keys["group_commit_window_start_s"] = invalid
            with self.assertRaisesRegex(ValueError, "group_commit_window_start_s 须为非负整数"):
                self.parse()
        keys["group_commit_window_start_s"] = 0
        with self.assertRaisesRegex(ValueError, "group_commit_window_start_s 需要 group_commit_chain"):
            self.parse()
        keys["group_commit_window_start_s"] = 124
        keys["group_commit_chain"] = True
        with patch("config.probe_settings", return_value={"commit_details": True}):
            with self.assertRaisesRegex(ValueError, "覆盖第 154 秒"):
                self.parse()

    def test_cpu_collector_masks_and_target_bounds(self):
        with (patch("experiment.os.sched_getaffinity", return_value=set(range(12))),
              patch("experiment.shutil.which", return_value="/usr/bin/taskset")):
            cpu = configured_cpu({"service_cpus": "0-3", "driver_cpus": "4-5", "collector_cpus": "6-7"})
            self.assertEqual(frozenset({6, 7}), cpu.collector)
            with self.assertRaisesRegex(ValueError, "互斥"):
                configured_cpu({"service_cpus": "0-3", "driver_cpus": "4-5", "collector_cpus": "3,6"})
            document = deepcopy(self.document)
            document["environment"] = {"cpu": {"service_cpus": "0-3", "driver_cpus": "4-5"}}
            document["targets"] = {"cpu": {"min_pct": 50, "max_pct": 70}}
            result = self.parse(document)
            self.assertEqual({"cpu": {"min_pct": 50, "max_pct": 70}}, result.rounds["a"].options.targets)
            document["targets"]["cpu"]["max_pct"] = 49
            with self.assertRaisesRegex(ValueError, "min_pct"):
                self.parse(document)

    def test_batch_sequence_and_cpu_search_are_bounded(self):
        document = deepcopy(self.document)
        document["batch"] = {"sequence": ["a", "b", "b", "a"], "repeat": 2, "cooldown_seconds": 60,
                             "retry_invalid_per_round": 1, "retry_invalid_total": 3}
        self.assertEqual(["a", "b", "b", "a"], self.parse(document).batch["sequence"])
        document["batch"]["sequence"] = ["missing"]
        with self.assertRaisesRegex(ValueError, "sequence"):
            self.parse(document)
        document["batch"] = {"strategy": "cpu_band", "screen_round": "a", "confirm_round": "b",
                             "initial_rates": [3, 4], "min_rate": 1, "max_rate": 8}
        with self.assertRaisesRegex(ValueError, "CPU 目标"):
            self.parse(document)
        with self.assertRaisesRegex(ValueError, "confirm_repetitions"):
            self.parse(document, repeat=2)
        with self.assertRaisesRegex(ValueError, "initial_rates"):
            self.parse(document, claim_rate=3)

    def test_sampling_budget_is_checked_before_running(self):
        document = deepcopy(self.document)
        document["observation"]["sample_interval_ms"] = 1000
        with self.assertRaisesRegex(ValueError, "55"):
            self.parse(document)

    def test_legacy_capacity_retains_original_profile(self):
        document = {"version": 1, "mode": "capacity", "load": {"seconds": 2, "claim_rate": 3, "redemption_rate": 1},
                    "rounds": [{"name": "old"}]}
        result = self.parse(document)
        trial = result.rounds["old"].options
        self.assertFalse(result.measurement_enabled)
        self.assertIsNone(result.batch)
        self.assertEqual({}, result.mysql)
        self.assertIsNone(trial.measurement)
        self.assertEqual(8, len(trial.workload.rows))
        self.assertEqual({"steady"}, {row["phase"] for row in trial.workload.rows})
        with self.assertRaisesRegex(ValueError, "measurement"):
            self.parse(document, steady=60)


if __name__ == "__main__":
    unittest.main()
