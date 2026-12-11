"""离线验证矩阵顺序、冻结到达、身份映射和所有专项分母。"""

import collections
import unittest
from bt_plan import (BATCHES, COUNTS, FAST_RUN_PROFILE, active_run_profile, arrivals, fast_gate_fixtures, frozen,
                     issue_observation_seconds, rest_after_deploy_seconds, trial_config, validate)


class MatrixTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.trials = [trial_config(b, i) for b, count in zip(BATCHES, COUNTS) for i in range(1, count + 1)]

    def test_all_40_exact_arrivals(self):
        report = validate(self.trials)
        self.assertEqual(report["trials"], 40)
        self.assertEqual(COUNTS, (2, 6, 6, 4, 2, 4, 4, 4, 4, 4))
        self.assertEqual(tuple(report["batches"].values()), COUNTS)
        for b in BATCHES:
            rounds = [v for v in report["inputs"] if v["batch"] == b]
            if b in ("bt-001", "bt-005", "bt-006"):
                self.assertEqual({r["targetCount"] for r in rounds}, {600})
            if b == "bt-010":
                self.assertEqual(
                    rounds[0]["formal"],
                    {"purchase": 90000, "gate": 3600, "pending-get": 4500, "issued-get": 4500},
                )

    def test_order_and_default_omission(self):
        grouped = collections.defaultdict(list)
        for t in self.trials:
            grouped[t["batch"]].append(t)
        self.assertEqual(
            [t["arm"] for t in grouped["bt-002"]],
            ["fixed", "aimd", "aimd", "fixed", "aimd", "fixed"],
        )
        self.assertEqual(
            [(t["condition"], t["seed"], t["fault"]["kind"]) for t in grouped["bt-002"][::2]],
            [("healthy", 131701, "none"), ("degraded", 131701, "lock-pacing"), ("healthy", 131702, "none")],
        )
        self.assertEqual([int(t["arm"]) for t in grouped["bt-003"]], [1, 64, 128, 128, 64, 1])
        self.assertTrue(all(t["fixtures"]["omitBuckets"] == (t["arm"] == "128") for t in grouped["bt-003"]))
        for b in BATCHES[6:]:
            self.assertEqual([t["arm"] for t in grouped[b]], ["enabled", "bypass", "bypass", "enabled"])
        self.assertEqual([t["condition"] for t in grouped["bt-008"]], ["fixed"] * 2 + ["random"] * 2)
        self.assertEqual([t["fault"]["start"] for t in grouped["bt-008"]], [30] * 2 + [20] * 2)
        for batch, count in zip(BATCHES, COUNTS):
            with self.assertRaises(ValueError):
                trial_config(batch, count + 1)
        for t in self.trials:
            self.assertEqual(t["otelRatio"], 0.05 if t["batch"] in ("bt-002", "bt-003") else 0)

    def test_three_quarters_preserves_source_rows_and_selects_each_phase(self):
        t = trial_config("bt-002", 1, three_quarter_purchase=True)
        full = trial_config("bt-002", 1)
        del full["load"]["purchaseStride"]
        source = list(arrivals(full))
        picked = list(arrivals(t))
        self.assertEqual(collections.Counter((r["action"], r["phase"]) for r in picked), {
            ("purchase", "warmup"): 5063, ("purchase", "formal"): 29267, ("purchase", "valley"): 4500,
            ("gate", "warmup"): 900, ("gate", "formal"): 1800, ("gate", "valley"): 600,
        })
        for phase in ("warmup", "formal", "valley"):
            originals = [r for r in source if r["action"] == "purchase" and r["phase"] == phase]
            self.assertEqual([r for i, r in enumerate(originals) if i % 4 < 3],
                             [r for r in picked if r["action"] == "purchase" and r["phase"] == phase])
        self.assertEqual([r for r in source if r["action"] == "gate"], [r for r in picked if r["action"] == "gate"])
        with self.assertRaises(ValueError):
            trial_config("bt-002", 2, three_quarter_purchase=True)

    def test_half_random_arrivals_keep_original_ids_offsets_and_all_gates(self):
        for group, seed in enumerate((131701, 131702)):
            t = trial_config("bt-003", 1 + 3 * group)
            f = frozen(seed)
            rows = [r for r in arrivals(t) if r["action"] == "purchase"]
            times = list(x - 90_000_000 for x in f["regular_offsets_us"]["warmup_claim"])
            start = 0
            for stage in f["stages"]:
                times.extend(start + x for x in f["claim_offsets_us"][stage["name"]])
                start += stage["seconds"] * 1_000_000
            old = trial_config("bt-003", 1 + 3 * group)
            del old["load"]["purchaseStride"]
            old["load"]["purchasePerSecond"] = 175
            legacy = list(arrivals(old))
            full = [r for r in legacy if r["action"] == "purchase"]
            self.assertEqual([r["offsetUs"] for r in full], times)
            self.assertEqual(rows, full[::2])
            self.assertEqual([r for r in arrivals(t) if r["action"] == "gate"],
                             [r for r in legacy if r["action"] == "gate"])
            self.assertEqual(collections.Counter(r["phase"] for r in rows),
                             {"warmup": 3375, "formal": (19511, 18978)[group], "valley": 3000})

    def test_half_fixed_load_keeps_fault_roster(self):
        t = trial_config("bt-001", 1)
        self.assertEqual(87.5, t["load"]["purchasePerSecond"])
        old = trial_config("bt-001", 1)
        del old["load"]["purchaseStride"]
        old["load"]["purchasePerSecond"] = 175
        self.assertEqual([r for r in arrivals(t) if r["target"]], [r for r in arrivals(old) if r["target"]])
        self.assertEqual(10500, sum(r["phase"] == "formal" and r["action"] == "purchase" for r in arrivals(t)))
        self.assertEqual(500, trial_config("bt-004", 1)["load"]["purchasePerSecond"])
        self.assertNotIn("purchaseStride", trial_config("bt-009", 1)["load"])

    def test_healthy_threshold_scope(self):
        limits = {"visibleLockP99Ms": 5000, "firstPaymentToIssueP99Ms": 10000, "firstCheckInP99Ms": 500}
        for kind in ("formal", "rerun", "prerun"):
            self.assertEqual(limits, trial_config("bt-002", 1, kind)["score"])
            self.assertEqual(limits, trial_config("bt-003", 1, kind)["score"])
        self.assertEqual(limits, trial_config("bt-002", 1, three_quarter_purchase=True)["score"])
        self.assertNotIn("score", trial_config("bt-002", 3))
        self.assertNotIn("score", trial_config("bt-002", 1, "smoke"))

    def test_fast_profile_preserves_traffic_and_limits_its_timing_changes(self):
        old = trial_config("bt-002", 1)
        fast = trial_config("bt-002", 1, run_profile=FAST_RUN_PROFILE)
        self.assertEqual(dict(old, runProfile=FAST_RUN_PROFILE), fast)
        self.assertEqual((60, 60), (rest_after_deploy_seconds(old), issue_observation_seconds(old)))
        self.assertEqual((30, 30), (rest_after_deploy_seconds(fast), issue_observation_seconds(fast)))
        self.assertEqual(60, fast["load"]["valleySeconds"])
        self.assertTrue(fast_gate_fixtures(fast))
        self.assertFalse(fast_gate_fixtures(trial_config("bt-002", 3, run_profile=FAST_RUN_PROFILE)))
        smoke = trial_config("bt-002", 1, "smoke")
        self.assertEqual((0, 60), (rest_after_deploy_seconds(smoke), issue_observation_seconds(smoke)))
        with self.assertRaises(ValueError):
            trial_config("bt-002", 1, "smoke", run_profile=FAST_RUN_PROFILE)
        with self.assertRaises(ValueError):
            active_run_profile(dict(old, runProfile=None))
        with self.assertRaises(ValueError):
            trial_config("bt-002", 1, run_profile="unknown")

    def test_single_target_wire_smokes(self):
        for batch, fault in (("bt-001", "pause-lock"), ("bt-005", "lose-reservation"), ("bt-007", "none")):
            t = trial_config(batch, 1, "smoke")
            rows = list(arrivals(t))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["target"], batch != "bt-007")
            self.assertEqual(t["fault"]["kind"], fault)
            self.assertEqual(t["load"]["warmupSeconds"], 0)
            self.assertEqual(rows[0]["action"], "purchase")

    def test_target_retry_and_nonformal_namespace(self):
        rows = list(arrivals(trial_config("bt-009", 1)))
        original = {r["requestId"]: r for r in rows if r["action"] == "payment"}
        for r in rows:
            if r["action"] == "recovery":
                old = original[r["requestId"]]
                self.assertEqual(
                    (r["accountId"], r["attemptId"], r["offsetUs"] - 30_000_000),
                    (old["accountId"], old["attemptId"], old["offsetUs"]),
                )
        self.assertEqual(1, len(list(arrivals(trial_config("bt-010", 1, "smoke")))))
        self.assertRaises(ValueError, trial_config, "bt-009", 1, "directed", "last-return")
