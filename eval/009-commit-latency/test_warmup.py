"""009-3 只改变预热低速段。核对单对额度、上游证据、两种预测与干预方向。"""

from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import tomllib
import unittest
from unittest.mock import patch

import warmup


class WarmupTest(unittest.TestCase):
    def test_prepare_only_changes_ratio_between_arms(self):
        with TemporaryDirectory() as directory:
            out = Path(directory)
            warmup.prepare(out)
            doc = tomllib.loads((out / "pair-01/input.toml").read_text())
            a, b = doc["rounds"]
            self.assertEqual(doc["batch"]["sequence"], [a["name"], b["name"]])
            self.assertEqual((a["measurement"], b["measurement"]), ({"warmup_claim_rate_ratio": .5},
                                                                     {"warmup_claim_rate_ratio": .25}))
            self.assertEqual(doc["batch"]["retry_invalid_total"], 0)
            self.assertEqual(doc["app"][warmup.RUN["CONCURRENCY"]], 18)
            self.assertTrue(doc["observation"]["probes"]["commit_details"])
            self.assertTrue(doc["observation"]["group_commit_chain"])
            self.assertFalse((out / "pairs.json").exists())
            with self.assertRaises(FileExistsError):
                warmup.prepare(out)

    def test_gate_requires_verified_prior_success_within_two_pairs(self):
        raw = {"summary": {"experiment": "009-2", "decision": "sufficient", "started_pairs": 2,
                           "job_status": "completed", "job_exit_status": 0, "review_errors": []},
               "pairs": [{"trials": {"diagnosis": {"settings": dict.fromkeys(("logical_sha256", "common_configuration_sha256",
                        "jar_sha256", "agent_sha256"), "hash"), "chain": {"decision": "sufficient",
                        "chains": [{"kind": "redo_governor_resource_chain"}],
                        "redo": {"decision": "sufficient", "evidence_sufficient": True, "chains": [{"operations": [
                            {"operation": "fsync", "identity": {"kind": "ext4_directory_brackets_inode",
                             "name": "/var/lib/mysql/#innodb_redo"}}]}]}}}}}]}
        with patch.object(warmup, "replay", return_value=raw), patch.object(warmup, "receipt_digest", return_value="hash"):
            self.assertEqual(warmup.prerequisite(Path("prior"))["started_pairs"], 2)
            with patch.dict(raw["summary"], job_status="stopped", job_exit_status=147, supplemental_evidence=True):
                self.assertEqual(warmup.prerequisite(Path("prior"))["acceptance"], "supplemental_evidence")
                with patch.dict(raw["summary"], started_pairs=1), self.assertRaises(ValueError):
                    warmup.prerequisite(Path("prior"))
            for changes in ({"started_pairs": 3}, {"job_status": "stopped", "job_exit_status": 143}, {"decision": "insufficient"},
                            {"review_errors": ["bad"]}, {"job_exit_status": 1}):
                with patch.dict(raw["summary"], changes), self.assertRaises(ValueError):
                    warmup.prerequisite(Path("prior"))

    def test_redo_source_requires_same_inode_class_and_two_step_renames_when_all_watched(self):
        def proof(kind, name, count):
            chain = {"operations": [{"operation": "fsync", "identity": {"kind": kind, "name": name}}]}
            if count is not None:
                chain["redo_renames"] = {"verified": True, "verified_recycled_inode_count": count}
            return warmup.fingerprints({"decision": "sufficient", "chains": [{"kind": "redo_governor_resource_chain"}],
                         "redo": {"decision": "sufficient", "evidence_sufficient": True, "chains": [chain]}})

        directory = ("ext4_directory_brackets_inode", "/var/lib/mysql/#innodb_redo")
        two = proof(*directory, 2)
        self.assertIn("verified_two_step_same_inode_recycling", next(iter(warmup.same_fingerprints(two, two, two))))
        self.assertIn("verified_two_step_same_inode_recycling", next(iter(warmup.same_fingerprints(two, two, proof(*directory, 1)))))
        self.assertNotIn("verified_two_step_same_inode_recycling", next(iter(warmup.same_fingerprints(two, two, proof(*directory, 0)))))
        self.assertIn("redo_directory_fsync", next(iter(warmup.same_fingerprints(two, two, proof(*directory, None)))))
        file = proof("fd_during_sync", "#ib_redo24_tmp", None)
        self.assertEqual(warmup.same_fingerprints(two, two, file), set())

    def test_comparison_uses_observed_sends_and_matching_proven_fingerprints(self):
        source = {"fingerprints": [["proof"]], "reference_settings": {"jar": "v1"}}
        a = {"reference_settings": {"jar": "v1"}, "chain": {"decision": "sufficient"}, "common_sha256": "shared", "logical_sha256": "A", "warmup_actual_claims": 800,
             "fingerprints": [["proof"]], "diagnosis_evidence_sufficient": True,
             "window": {"steady_start_ns": 0, "target": {"cluster_start_ns": 130_000_000_000,
                                                         "cumulative_sent": 100}}}
        b = deepcopy(a)
        b.update(logical_sha256="B", warmup_actual_claims=700)
        sent = [41 + i for i in range(160)]
        for sec, decision in ((140, "supports_cumulative_count"), (130, "supports_elapsed_time"),
                              (135, "inconclusive")):
            b["window"]["target"]["cluster_start_ns"] = sec * 10**9
            outcome = warmup.comparison({"half": a, "quarter": b}, sent, source)
            self.assertEqual(outcome["decision"], decision)
            self.assertEqual(outcome["count_prediction_interval_s"], [140, 141])
        b["fingerprints"] = [["other"]]
        self.assertEqual(warmup.comparison({"half": a, "quarter": b}, sent, source)["common_fingerprints"], [])
        b["chain"] = {"decision": "blind_spot", "reason": "trace_loss"}
        self.assertEqual(warmup.comparison({"half": a, "quarter": b}, sent, source)["decision"], "instrumentation_blind_spot")
        b["common_sha256"] = "changed"
        with self.assertRaisesRegex(ValueError, "除预热"):
            warmup.comparison({"half": a, "quarter": b}, sent, source)

    def test_any_started_attempt_prevents_another_allocation(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            prior = root / "upstream"
            prior.mkdir()
            source = {"resumptions": [], "started_pairs": 2, "fingerprints": [["proof"]]}
            with patch.object(warmup, "prerequisite", return_value=source), patch.dict(
                    warmup.RUN, run_batch=lambda _: 77):
                with self.assertRaisesRegex(ValueError, "77"):
                    warmup.execute(root / "first", prior.name)
                state = warmup.read(root / "first/pairs.json")
                self.assertEqual((state["started_pairs"], state["status"]), (1, "stopped"))
                with self.assertRaisesRegex(ValueError, "first"):
                    warmup.execute(root / "second", prior.name)
                self.assertFalse((root / "second").exists())


if __name__ == "__main__":
    unittest.main()
