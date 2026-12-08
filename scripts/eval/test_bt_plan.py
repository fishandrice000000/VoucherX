"""离线验证矩阵顺序、冻结到达、身份映射和所有专项分母。"""

import collections
import unittest
from bt_plan import arrivals, BATCHES, BUCKETS, COUNTS, frozen, trial_config, validate


class MatrixTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.trials = [trial_config(b, i) for b, count in zip(BATCHES, COUNTS) for i in range(1, count + 1)]

    def test_all_80_exact_arrivals(self):
        report = validate(self.trials)
        self.assertEqual(report["trials"], 80)
        self.assertEqual(tuple(report["batches"].values()), COUNTS)
        for b in BATCHES:
            rounds = [v for v in report["inputs"] if v["batch"] == b]
            if b in ("bt-001", "bt-005", "bt-006"):
                self.assertEqual({r["targetCount"] for r in rounds}, {600})
            if b == "bt-010":
                self.assertEqual(
                    rounds[0]["formal"],
                    {"purchase": 180000, "gate": 3600, "pending-get": 4500, "issued-get": 4500},
                )

    def test_order_and_default_omission(self):
        grouped = collections.defaultdict(list)
        for t in self.trials:
            grouped[t["batch"]].append(t)
        self.assertEqual(
            [t["arm"] for t in grouped["bt-002"]],
            [
                "fixed",
                "aimd",
                "aimd",
                "fixed",
                "aimd",
                "fixed",
                "fixed",
                "aimd",
                "fixed",
                "aimd",
                "aimd",
                "fixed",
            ],
        )
        self.assertEqual([int(t["arm"]) for t in grouped["bt-003"]], [v for block in BUCKETS for v in block])
        self.assertTrue(all(t["fixtures"]["omitBuckets"] == (t["arm"] == "128") for t in grouped["bt-003"]))
        for b in BATCHES[6:]:
            self.assertEqual([t["arm"] for t in grouped[b]], ["enabled", "bypass", "bypass", "enabled"] * 2)
        self.assertEqual([t["condition"] for t in grouped["bt-008"]], ["fixed"] * 4 + ["random"] * 4)
        self.assertEqual([t["fault"]["start"] for t in grouped["bt-008"]], [30] * 4 + [20] * 4)
        for t in self.trials:
            self.assertEqual(t["otelRatio"], 0.05 if t["batch"] in ("bt-002", "bt-003") else 0)

    def test_entire_random_arrivals_match_archived_microseconds(self):
        for group, seed in enumerate(range(131701, 131705)):
            t = trial_config("bt-003", 1 + 3 * group)
            f = frozen(seed)
            rows = [r for r in arrivals(t) if r["action"] == "purchase"]
            times = list(x - 90_000_000 for x in f["regular_offsets_us"]["warmup_claim"])
            start = 0
            for stage in f["stages"]:
                times.extend(start + x for x in f["claim_offsets_us"][stage["name"]])
                start += stage["seconds"] * 1_000_000
            self.assertEqual([r["offsetUs"] for r in rows], times)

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
