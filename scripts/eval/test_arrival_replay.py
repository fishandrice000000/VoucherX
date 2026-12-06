"""六号场景的离线合约：逐笔配对、四类流量预算、独立发券窗口和输入冻结。"""

from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import tomllib
import unittest

from arrival_replay import read_arrivals
from freeze_scenario_six import BANDS, CONFIG, freeze
from grant_pacing import pacing_stage
from scenario_config import offset_stages, stage_settings


class ArrivalReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc = tomllib.loads(CONFIG.read_text())

    def test_frozen_curves_and_pairs(self):
        doc = self.doc
        rounds = {r["name"]: r for r in doc["rounds"]}
        order = [rounds[name] for name in doc["batch"]["sequence"]]
        self.assertEqual(len(rounds), 12)
        self.assertCountEqual(doc["batch"]["sequence"], rounds.keys())
        pairs = Counter()
        fixed_first = 0
        for a, b in zip(order[::2], order[1::2]):
            seed = a["load"]["seed"]
            state = a["name"].split("-")[0]
            self.assertEqual((seed, state), (b["load"]["seed"], b["name"].split("-")[0]))
            self.assertEqual(a["arrivals"], b["arrivals"])
            apps = [{**doc["app"], **r.get("app", {})} for r in (a, b)]
            self.assertEqual({(app["voucherx.claim.admission.adaptive"], app["voucherx.claim.redis.tokens-per-second"])
                              for app in apps}, {(False, 210), (True, 200)})
            fixed_first += not apps[0]["voucherx.claim.admission.adaptive"]
            pairs[(seed, state)] += 1
        self.assertEqual(fixed_first, 3)
        for seed, count in ((131701, 39022), (131702, 37955), (131703, 39745)):
            healthy = rounds[f"healthy-{seed}-aimd"]["arrivals"]
            slow = rounds[f"slow-{seed}-aimd"]["arrivals"]
            self.assertEqual((1, 1), (pairs[(seed, "healthy")], pairs[(seed, "slow")]))
            self.assertEqual(healthy, {k: v for k, v in slow.items() if not k.startswith("pacing_")})
            plan = read_arrivals(healthy, CONFIG, seed)
            self.assertEqual(plan, freeze(seed, doc))
            self.assertIsNone(pacing_stage(plan["stages"]))
            paced = read_arrivals(slow, CONFIG, seed)
            self.assertEqual(paced["logical_sha256"], plan["logical_sha256"])
            stages = offset_stages(stage_settings(paced["stages"], doc["fixtures"], "mixed", "test",
                                                  paced["claim_offsets_us"]), 90)
            window = pacing_stage(stages)
            self.assertEqual(window["grant_pacing_rate"], 150)
            self.assertTrue(35 <= window["start_seconds"] - 90 <= 75 and 45 <= window["seconds"] <= 65)
            self.assertEqual(330, stages[-1]["end_seconds"])
            offsets = [t + (stage["start_seconds"] - 90) * 1_000_000
                       for stage in stages[:-1] for t in plan["claim_offsets_us"][stage["name"]]]
            self.assertEqual(count, len(offsets))
            self.assertTrue(all(x <= y for x, y in zip(offsets, offsets[1:])))
            self.assertGreater(len(set(b - a for a, b in zip(offsets, offsets[1:]))), 100)
            self.assertEqual(6000, len(plan["claim_offsets_us"]["valley"]))
            self.assertEqual(6750, len(plan["regular_offsets_us"]["warmup_claim"]))
            self.assertEqual(list(range(0, 330_000_000, 100_000)), plan["regular_offsets_us"]["redeem"])
            for band, total, lo, hi, min_rate, max_rate in BANDS:
                group = [s for s in plan["segments"] if s["band"] == band]
                self.assertEqual((2, total), (len(group), sum(s["seconds"] for s in group)))
                for s in group:
                    self.assertTrue(lo <= s["seconds"] <= hi and min_rate <= s["rate"] <= max_rate)
                    start = s["start_seconds"] * 1_000_000
                    self.assertEqual(sum(start <= t < start + s["seconds"] * 1_000_000 for t in offsets),
                                     s["rate"] * s["seconds"])
            self.assertTrue(all(a["band"] != b["band"] for a, b in zip(plan["segments"], plan["segments"][1:])))

    def test_changed_artifact_wrong_seed_bad_offsets_and_pacing_fail(self):
        row = self.doc["rounds"][0]
        spec, seed = row["arrivals"], row["load"]["seed"]
        with self.assertRaisesRegex(ValueError, "摘要"):
            read_arrivals({**spec, "sha256": "0" * 64}, CONFIG, seed)
        with self.assertRaisesRegex(ValueError, "种子"):
            read_arrivals(spec, CONFIG, seed + 1)
        with self.assertRaisesRegex(ValueError, "pacing_stage"):
            read_arrivals({**spec, "pacing_stage": "absent", "pacing_rate": 150}, CONFIG, seed)
        plan = read_arrivals(spec, CONFIG, seed)
        plan["claim_offsets_us"]["event"][0] = -1
        raw = json.dumps(plan).encode()
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "bad.gz").write_bytes(gzip.compress(raw))
            with self.assertRaisesRegex(ValueError, "越界"):
                read_arrivals({"file": "bad.gz", "sha256": hashlib.sha256(raw).hexdigest()},
                              Path(tmp) / "config.toml", seed)
