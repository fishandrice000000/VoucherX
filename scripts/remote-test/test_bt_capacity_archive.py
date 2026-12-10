import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from bt_capacity import EVAL, MOCK, ORIGIN, PLATFORM, RECEIPT, ROUND, check_receipt, identity, orphan_manifest, recount, verdict
from bt_job import digest
from bt_plan import capacity_trial


def descriptor(stage="coarse", rate=150):
    return dict(series="a" * 12, revision="b" * 40, version=1, trial=capacity_trial(stage, rate, 1))


class CapacityArchiveTest(unittest.TestCase):
    def test_identity_is_stable_and_depends_on_frozen_stage_and_version(self):
        plan = descriptor()
        self.assertEqual(identity(plan), identity(dict(reversed(list(plan.items())))))
        self.assertNotEqual(identity(plan), identity(descriptor("coarse", 180)))
        self.assertNotEqual(identity(plan), identity(dict(plan, revision="c" * 40)))
        with self.assertRaises(ValueError):
            identity(dict(plan, series="../bad"))

    def test_interrupted_originals_are_sealed_without_inventing_exit(self):
        plan = descriptor()
        token = identity(plan)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            job = token + "-20261211T000000Z-aBcDeF"
            (folder / ORIGIN).write_text(json.dumps(dict(job=job, token=token, descriptor=plan)))
            (folder / "task.log").write_text("processing\n")
            manifest = orphan_manifest(folder)
            receipt = dict(job=job, exit=None, files=len(manifest), sha256=manifest)
            (folder / RECEIPT).write_text(json.dumps(receipt))
            self.assertEqual(plan, check_receipt(folder, receipt))
            self.assertFalse((folder / "exit.status").exists())
            (folder / "task.log").write_text("changed\n")
            with self.assertRaises(ValueError):
                check_receipt(folder, receipt)

    def test_decision_orders_invalid_safety_and_performance_independently(self):
        summary = dict(trial=descriptor()["trial"], measurement=True, business=True,
                       performance={"verdict": "fail"})
        self.assertEqual("performance-fail", verdict(summary, []))
        self.assertEqual("invalid", verdict(summary, ["missing-exit"]))
        self.assertEqual("invalid", verdict(dict(summary, measurement=False), []))
        self.assertEqual("safety-fail", verdict(dict(summary, business=False), []))
        self.assertEqual("safety-fail", verdict(dict(summary, measurement=False,
                                                    provenSafetyIssues=["duplicate-ticket"]), ["missing-exit"]))
        self.assertEqual("pass", verdict(dict(summary, trial=descriptor("calibration", 300)["trial"]), []))

    def test_sealed_ended_round_recounts_across_hash_seeds_and_refuses_tampering(self):
        def manifest(folder):
            return {p.relative_to(folder).as_posix(): digest(p) for p in folder.rglob("*") if p.is_file()}

        def write(path, value):
            path.write_text(json.dumps(value))

        plan = descriptor()
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / "archived"
            raw = folder / ROUND
            (raw / "client").mkdir(parents=True)
            token = identity(plan)
            job = token + "-20261211T000000Z-ZzYyXx"
            write(folder / ORIGIN, dict(job=job, token=token, descriptor=plan))
            write(folder / "selection.json", [plan["trial"]])
            build = dict(revision=plan["revision"], artifacts={PLATFORM: "c" * 64, MOCK: "d" * 64})
            write(folder / "build.json", build)
            write(raw / "runtime.json", build)
            write(raw / "trial.json", plan["trial"])
            write(raw / "client/run.json", dict(epochNs=100_000_000_000, stopNs=340_000_000_000))
            (folder / "task.log").write_text("offline fixture\n")
            (folder / "boot.id").write_text("boot-id\n")
            for path in (folder / "exit.status", raw / "exit.status", raw / "driver.exit"):
                path.write_text("0\n")
            subprocess.run([sys.executable, "-B", EVAL / "bt_score.py", "round", raw, "--output", raw / "report.json",
                            "--capacity-summary", raw / "capacity-summary.json"], check=True,
                           env=dict(os.environ, PYTHONHASHSEED="11"))
            write(raw / "sha256.json", manifest(raw))
            files = manifest(folder)
            write(folder / RECEIPT, dict(job=job, exit=0, files=len(files), sha256=files))
            with patch.dict(os.environ, PYTHONHASHSEED="22"):
                result = recount(folder, Path(tmp) / "derived")
            self.assertEqual([], result["evidenceIssues"])
            self.assertEqual("invalid", result["verdict"])
            self.assertIn("empty-plan", result["summary"]["measurementIssues"])
            (raw / "runtime.json").write_text("{}")
            with self.assertRaises(ValueError):
                recount(folder, Path(tmp) / "tampered")

    def test_retry_launch_with_existing_wsl_job_never_starts_another(self):
        from bt_capacity import worker

        plan = descriptor()
        with tempfile.TemporaryDirectory() as tmp:
            runner = Path(tmp)
            src = runner / "src"
            src.mkdir()
            (runner / ".source-replica").touch()
            job = identity(plan) + "-20261211T000000Z-rEcPtA"
            work = runner / "results" / job
            work.mkdir(parents=True)
            (work / "exit.status").write_text("73\n")
            with patch("bt_capacity.ROOT", src), patch("bt_capacity.RUNNER", runner), \
                    patch("bt_capacity.subprocess.check_output") as launch:
                self.assertEqual(worker("ensure", plan), worker("ensure", plan))
                self.assertEqual(73, worker("status", plan)["exit"])
            launch.assert_not_called()
            self.assertEqual(job, json.loads((work / ORIGIN).read_text())["job"])

    def test_reviewed_artifact_mismatch_aborts_before_deployment(self):
        from bt_capacity import worker

        plan = descriptor()
        plan["trial"] = capacity_trial("calibration", 300, 4)
        proof = dict(number=3, revision="e" * 40, buildTimestamp=1796938714,
                     artifacts={PLATFORM: "c" * 64, MOCK: "d" * 64})
        plan["reviewedReference"] = proof
        with tempfile.TemporaryDirectory() as tmp:
            runner = Path(tmp)
            src = runner / "src"
            src.mkdir()
            (runner / ".source-replica").touch()
            job = identity(plan) + "-20261211T000000Z-aBcDeF"
            work = runner / "results" / job
            work.mkdir(parents=True)
            with (patch("bt_capacity.ROOT", src), patch("bt_capacity.RUNNER", runner),
                  patch("bt_capacity.revision", return_value=plan["revision"]),
                  patch.dict(os.environ, VOUCHERX_RESULT_DIR=str(work)),
                  patch("bt_capacity.bt_job.freeze_build", return_value=Path(PLATFORM)) as build,
                  patch("bt_capacity.bt_job.digest", return_value="f" * 64),
                  patch("bt_capacity.bt_job.record_round") as deploy):
                with self.assertRaisesRegex(ValueError, "尚未部署"):
                    worker("execute", plan)
            self.assertEqual(proof["buildTimestamp"], build.call_args.kwargs["build_timestamp"])
            self.assertEqual(proof["revision"], json.loads((work / "build.json").read_text())["artifactSourceRevision"])
            deploy.assert_not_called()


if __name__ == "__main__":
    unittest.main()
