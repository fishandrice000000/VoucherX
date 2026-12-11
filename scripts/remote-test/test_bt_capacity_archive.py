from argparse import Namespace
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from bt_capacity import (EVAL, MOCK, ORIGIN, PLATFORM, RECEIPT, ROUND, archive_for, arrival_fingerprint,
                         check_receipt, dependencies_match, identity, local, orphan_manifest, read, recount,
                         verdict, write, worker)
from bt_job import digest, mysql_redo_matches
from bt_plan import arrivals, capacity_trial


def descriptor(stage="coarse", rate=150):
    return dict(series="a" * 12, revision="b" * 40, version=1, trial=capacity_trial(stage, rate, 1))


class CapacityArchiveTest(unittest.TestCase):
    def test_replay_keeps_original_input_number_and_reserves_independent_archive_number(self):
        source = capacity_trial("stable", 130, 18)
        rows = list(arrivals(source))[:2]
        fingerprint = arrival_fingerprint(rows)
        source_hashes = dict(sourceReceiptSha256="a" * 64, sourceReportSha256="b" * 64, scoreInputHash="c" * 64)
        replay = dict(number=18, archiveNumber=20, redoCapacityBytes=256 * 1024**2, buildTimestamp=1796955891,
                      artifacts={PLATFORM: "c" * 64, MOCK: "d" * 64}, arrivalFingerprint=fingerprint, **source_hashes)
        plan = dict(descriptor(), trial=source, startCoarse=True, reviewedReplay=replay)
        self.assertEqual("bt-000-020", archive_for(plan).name)
        token = identity(plan)
        self.assertTrue(token.startswith("btc-replay-0020-"))
        self.assertEqual(fingerprint, arrival_fingerprint([dict(row, expectedSessionId=123) for row in rows]))
        self.assertNotEqual(fingerprint, arrival_fingerprint(reversed(rows)))
        self.assertNotEqual(fingerprint, arrival_fingerprint(list(arrivals(capacity_trial("stable", 130, 20)))[:2]))
        with self.assertRaises(ValueError):
            identity(dict(plan, trial=capacity_trial("stable", 130, 20)))
        with tempfile.TemporaryDirectory() as tmp:
            runner = Path(tmp)
            src = runner / "src"
            src.mkdir()
            (runner / ".source-replica").touch()
            job = token + "-20261211T000000Z-aBcDeF"
            result = runner / "results" / job
            result.mkdir(parents=True)
            (result / "exit.status").write_text("0\n")
            with (patch("bt_capacity.ROOT", src), patch("bt_capacity.RUNNER", runner),
                  patch("bt_capacity.subprocess.check_output") as launch):
                self.assertEqual(0, worker("ensure", plan)["exit"])
                with self.assertRaises(ValueError):
                    worker("ensure", dict(plan, series="e" * 12))
            launch.assert_not_called()

    def test_redo_evidence_requires_effective_capacity_and_original_durability(self):
        capacity = 256 * 1024**2
        defaults = dict(innodb_redo_log_capacity=100 * 1024**2, innodb_flush_log_at_trx_commit=1, sync_binlog=1)
        proof = dict(image="image", version="8.0.46", volume="isolated_platform-data",
                     command=[f"--innodb-redo-log-capacity={capacity}"], imageDefaults=defaults,
                     innodb_redo_log_capacity=capacity, innodb_redo_log_capacity_resized=capacity,
                     innodb_flush_log_at_trx_commit=1, sync_binlog=1)
        self.assertTrue(mysql_redo_matches(proof, "image", "isolated", capacity))
        for drift in (dict(innodb_redo_log_capacity_resized=100 * 1024**2), dict(sync_binlog=0),
                      dict(volume="old_platform-data"), dict(image="other"), dict(command=[])):
            with self.subTest(drift=drift):
                self.assertFalse(mysql_redo_matches(dict(proof, **drift), "image", "isolated", capacity))

    def test_identity_is_stable_and_depends_on_frozen_stage_and_version(self):
        plan = descriptor()
        self.assertEqual(identity(plan), identity(dict(reversed(list(plan.items())))))
        self.assertNotEqual(identity(plan), identity(descriptor("coarse", 180)))
        self.assertNotEqual(identity(plan), identity(dict(plan, revision="c" * 40)))
        self.assertNotEqual(identity(plan), identity(dict(plan, mysqlRedoCapacityBytes=268435456)))
        with self.assertRaises(ValueError):
            identity(dict(plan, series="../bad"))
        with self.assertRaises(ValueError):
            identity(dict(plan, mysqlRedoCapacityBytes=0))

    def test_direct_start_requires_current_budget_and_freezes_without_reviewed_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            state, raw = path / "state", path / "raw"
            raw.mkdir()
            with patch("bt_capacity.RAW", raw), patch("bt_capacity.revision", return_value="b" * 40):
                info = local(Namespace(state=state, command="init", first_number=13,
                                       start_coarse=True, reviewed_reference=None))
                self.assertEqual((True, [], None, None),
                                 tuple(info[key] for key in ("startCoarse", "history", "pending", "artifacts")))
                self.assertEqual(268435456, info["mysqlRedoCapacityBytes"])
                plan = local(Namespace(state=state, command="freeze"))
                self.assertEqual(capacity_trial("coarse", 150, 13), plan["trial"])
                self.assertEqual(268435456, plan["mysqlRedoCapacityBytes"])
                self.assertEqual(plan, read(state / (identity(plan) + ".json")))
                self.assertEqual(plan, local(Namespace(state=state, command="freeze")))
        self.assertNotIn("reviewedReference", plan)
        self.assertNotEqual(identity(plan), identity({k: v for k, v in plan.items() if k != "startCoarse"}))
        for invalid in (dict(startCoarse=False), dict(reviewedReference={}),
                        dict(trial=capacity_trial("reference", 150, 13)),
                        dict(trial=capacity_trial("calibration", 300, 13)),
                        dict(trial=capacity_trial("coarse", 150, 13, async_confirmation=False))):
            with self.subTest(invalid=invalid.keys()), self.assertRaises(ValueError):
                identity(dict(plan, **invalid))

    def test_old_state_replays_using_its_frozen_budget(self):
        plan = descriptor("reference", 150)
        plan["trial"] = capacity_trial("reference", 150, 1, async_confirmation=False)
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            info = dict(plan, firstNumber=1, history=[dict(trial=plan["trial"], verdict="pass")], pending=None,
                        artifacts=None)
            write(state / "series.json", info)
            next_plan = local(Namespace(state=state, command="next"))
            self.assertEqual(capacity_trial("calibration", 300, 2, async_confirmation=False), next_plan["trial"])
            with patch("bt_capacity.RAW", state / "raw"):
                self.assertNotIn("mysqlRedoCapacityBytes", local(Namespace(state=state, command="freeze")))

    def test_only_new_baseline_descriptors_require_redo_capacity_evidence(self):
        old_plan = descriptor()
        capacity = 268435456
        plan = dict(old_plan, mysqlRedoCapacityBytes=capacity)
        runtime = dict(project="isolated", containers={"mysql": {"image": "image"}}, mysqlRedoCapacityBytes=capacity)
        proof = dict(image="image", version="8.0.46", volume="isolated_platform-data",
                     command=[f"--innodb-redo-log-capacity={capacity}"],
                     imageDefaults=dict(innodb_redo_log_capacity=104857600, innodb_flush_log_at_trx_commit=1,
                                        sync_binlog=1),
                     innodb_redo_log_capacity=capacity, innodb_redo_log_capacity_resized=capacity,
                     innodb_flush_log_at_trx_commit=1, sync_binlog=1)
        issue = "mysql-redo-capacity-mismatch"
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            raw = folder / ROUND
            raw.mkdir()
            write(raw / "runtime.json", runtime)
            self.assertNotIn(issue, dependencies_match(folder, old_plan, {"exit": 0})[0])
            self.assertIn(issue, dependencies_match(folder, plan, {"exit": 0})[0])
            write(raw / "mysql-redo.json", proof)
            self.assertNotIn(issue, dependencies_match(folder, plan, {"exit": 0})[0])
            write(raw / "mysql-redo.json", dict(proof, innodb_redo_log_capacity_resized=104857600))
            self.assertIn(issue, dependencies_match(folder, plan, {"exit": 0})[0])

    def test_direct_recount_only_reclassifies_valid_business_failure_with_payment_proof(self):
        plan = dict(descriptor(), startCoarse=True)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            client = folder / ROUND / "client"
            client.mkdir(parents=True)
            for file in (client / "run.json", client.parent / "trial.json", folder / RECEIPT):
                write(file, {})

            def score(command, **_):
                for original, output in zip(("report.json", "capacity-summary.json"), command[-3::2], strict=True):
                    value = summary if original == "capacity-summary.json" else {}
                    write(client.parent / original, value)
                    write(Path(output), value)
                return subprocess.CompletedProcess(command, 0)

            base = dict(trial=plan["trial"], measurement=True, business=False, provenSafetyIssues=[],
                        performance={"verdict": "fail"})
            proof = {"rejectedOriginals": ["purchase-1"], "executorRejections": {"full": 1}, "settledOrders": 1}
            cases = [({}, [], proof, "payment-overload"), ({}, [], None, "safety-fail"),
                     ({}, ["missing-round-file"], proof, "invalid"),
                     ({"provenSafetyIssues": ["duplicate-ticket"]}, [], proof, "safety-fail")]
            for i, (overrides, issues, result, expected) in enumerate(cases):
                summary = dict(base, **overrides)
                with (self.subTest(expected=expected), patch("bt_capacity.check_receipt", return_value=plan),
                      patch("bt_capacity.dependencies_match", return_value=(issues, {})),
                      patch("bt_capacity.subprocess.run", side_effect=score),
                      patch("bt_capacity.payment_overload", return_value=result) as review):
                    write(folder / RECEIPT, {"job": "offline", "exit": 0})
                    outcome = recount(folder, folder / f"case-{i}")
                    self.assertEqual(expected, outcome["verdict"])
                    self.assertEqual(not issues and not summary["provenSafetyIssues"], review.called)
                    self.assertEqual(result if expected == "payment-overload" else None, outcome.get("paymentOverload"))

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
