"""只用管理命令回执重放冷启动 Broker 的暂态错误。"""

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from bt_job import wait_topic


class ConsumerProfileSelection(unittest.TestCase):
    def test_only_healthy_throughput_uses_direct_payment(self):
        from bt_job import direct_payment
        from bt_plan import trial_config
        for batch, trial, kind, direct in (
            ("bt-002", 1, "formal", True), ("bt-002", 2, "formal", True),
            ("bt-002", 1, "smoke", True), ("bt-003", 1, "formal", True),
            ("bt-002", 3, "formal", False), ("bt-009", 1, "formal", False),
        ):
            self.assertEqual(direct, direct_payment(trial_config(batch, trial, kind)))
        self.assertFalse(direct_payment(trial_config("bt-009", 1, "directed", "payment-recovery")))

    def test_frozen_platform_supplies_reader_classes_and_skips_platform_build(self):
        from zipfile import ZipFile
        from bt_job import freeze_build
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            jar = root / "platform.jar"
            with ZipFile(jar, "w") as bundle:
                bundle.writestr("BOOT-INF/lib/client.jar", b"frozen-client")
            with patch("bt_job.run") as run:
                self.assertEqual(jar, freeze_build(root, 123, jar))
            self.assertEqual(b"frozen-client", (root / "client.jar").read_bytes())
            self.assertEqual(["mvn", "javac"], [c.args[0] for c in run.call_args_list])
            self.assertIn("mock-channel/pom.xml", run.call_args_list[0].args)

    def test_deployment_profile_preserves_exact_driver_input(self):
        import json
        import os
        import sys
        import bt_job
        from bt_plan import trial_config

        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            runner = home / "voucherx-runner"
            out = runner / "results/example"
            out.mkdir(parents=True)
            args = ["bt_job", "--batch", "bt-002", "--trial", "1", "--kind", "formal", "--consumer-profile", "split32",
                    "--platform-cpus", "8", "--lock-order-resources", "32", "32", "--fixed-admission-rate", "150",
                    "--purchase-load-percent", "75", "--platform-mysql-max-connections", "312"]
            with (patch.object(Path, "home", return_value=home), patch.object(bt_job, "ROOT", runner / "src"),
                  patch.dict(os.environ, VOUCHERX_RESULT_DIR=str(out)), patch.object(sys, "argv", args),
                  patch("bt_job.freeze_build"), patch("bt_job.trial") as trial, patch("bt_job.os.umask"),
                  patch("bt_job.signal.signal")):
                self.assertEqual(0, bt_job.main())
            frozen = bt_job.current_trial(trial_config("bt-002", 1, "formal", None, three_quarter_purchase=True))
            self.assertEqual([frozen], json.loads((out / "selection.json").read_text()))
            self.assertEqual(frozen, trial.call_args.args[3])
            self.assertEqual("split32", trial.call_args.args[-1])
            self.assertEqual([32, 32], trial.call_args.kwargs["lock_resources"])
            profile = json.loads((out / "consumer-profile.json").read_text())
            self.assertEqual([32, 32], profile["lockOrderResources"])
            self.assertEqual(8, trial.call_args.kwargs["platform_cpus"])
            self.assertEqual(150, trial.call_args.kwargs["fixed_admission_rate"])
            self.assertEqual(312, trial.call_args.kwargs["platform_mysql_max"])

    def test_credentials_cover_the_actual_three_quarter_plan(self):
        import json
        import os
        import sys
        from bt_job import EVAL
        from bt_plan import accounts, trial_config

        plan = trial_config("bt-002", 1, three_quarter_purchase=True)
        with tempfile.TemporaryDirectory() as tmp:
            raw, auth = Path(tmp) / "trial.json", Path(tmp) / "auth.tsv"
            raw.write_text(json.dumps(plan))
            subprocess.run([sys.executable, "-B", str(EVAL / "bt_plan.py"), "credentials",
                            "--trial-config", str(raw), "--output", str(auth)], check=True,
                           env=dict(os.environ, BT_AUTH_SECRET="test-only-secret"))
            registered = sorted(int(account) for _, role, account in (
                line.split("\t") for line in auth.read_text().splitlines()) if role == "USER")
            self.assertEqual(accounts(plan), registered)
            self.assertGreater(len(registered), len(accounts(trial_config("bt-002", 1))))

    def test_retired_registration_and_handoff_flags_are_rejected(self):
        import sys
        import bt_job
        for flag, value in (("--registration-mode", "adaptive"), ("--registration-workers", "4"),
                            ("--purchase-handoff", "broker")):
            argv = ["bt_job", "--batch", "bt-002", "--trial", "1", flag, value]
            with self.subTest(argv=argv), patch.object(sys, "argv", argv), patch("sys.stderr"), self.assertRaises(SystemExit) as exc:
                bt_job.main()
            self.assertEqual(2, exc.exception.code)

    def test_historical_lock_retry_fault_and_pending_replay_use_the_old_source(self):
        from bt_job import current_trial
        from bt_plan import trial_config
        with self.assertRaises(ValueError):
            current_trial(trial_config("bt-006", 2))
        with self.assertRaises(ValueError):
            current_trial(trial_config("bt-001", 1, "directed", "dual-accepted"))
        with self.assertRaises(ValueError):
            current_trial(trial_config("bt-006", 1, "directed", "notice-recovery"))
        self.assertEqual("outbox-recovery", current_trial(trial_config("bt-006", 1, "directed", "outbox-recovery"))["case"])
        old = trial_config("bt-005", 1)
        current = current_trial(old)
        self.assertIn("bethere.recovery.lock-order.scan-delay", old["app"])
        self.assertNotIn("bethere.recovery.lock-order.scan-delay", current["app"])
        self.assertEqual({**old["load"], "paymentHttpTimeoutMs": 5000}, current["load"])

    def test_fixed_rate_rejects_invalid_values_and_other_trials_before_deploy(self):
        import sys
        import bt_job
        for number, rate in (("1", "0"), ("1", "-1"), ("1", "2147483648"), ("2", "150"), ("all", "150")):
            argv = ["bt_job", "--batch", "bt-002", "--trial", number, "--fixed-admission-rate", rate]
            with self.subTest(argv=argv), patch.object(sys, "argv", argv), patch("sys.stderr"), self.assertRaises(SystemExit) as exc:
                bt_job.main()
            self.assertEqual(2, exc.exception.code)


class TopicReadiness(unittest.TestCase):
    def test_raw_queue_evidence_preserves_wait_flags_and_accepts_legacy_rows(self):
        import json
        from bt_job import archive_broker

        for synchronous in (False, True):
            with self.subTest(synchronous=synchronous), tempfile.TemporaryDirectory() as tmp:
                raw = Path(tmp)
                suffix = "\tapplication\ttrue" if synchronous else ""

                def pull(*args, stdout, **kwargs):
                    stdout.write("QUEUE\t0\t0\t1\n")
                    stdout.write(f"MESSAGE\t0\t0\t11\toriginal\tLOCK_ORDER\tfirst{suffix}\n")
                    for queue in range(1, 8):
                        stdout.write(f"QUEUE\t{queue}\t0\t0\n")
                    stdout.write("END\t8\n")

                with patch("bt_job.run", side_effect=pull):
                    archive_broker(raw, raw, synchronous=synchronous)
                message = json.loads((raw / "broker.jsonl").read_text())
                self.assertEqual(synchronous, "waitStoreMsgOK" in message)
                self.assertEqual(synchronous, message.get("signedApplication", False))
                self.assertEqual(synchronous, message.get("waitStoreMsgOK", False))

    def test_default_broker_uses_one_sync_flush_value_and_checks_the_readback(self):
        import json
        from bt_job import broker_configuration, check_synchronous_broker
        for base in ("listenPort=11911\n", "listenPort=11911\nflushDiskType=ASYNC_FLUSH\n",
                     "listenPort=11911\nflushDiskType=SYNC_FLUSH\n"):
            self.assertEqual("listenPort=32911\nflushDiskType=SYNC_FLUSH\n", broker_configuration(base))
        for actual, expected in (("flushDiskType   =  SYNC_FLUSH", "SYNC_FLUSH"),
                                 ("flushDiskType = ASYNC_FLUSH", None),
                                 ("flushDiskType = SYNC_FLUSH\nflushDiskType = ASYNC_FLUSH", None)):
            with self.subTest(actual=actual), tempfile.TemporaryDirectory() as tmp, patch("bt_job.output", return_value=actual):
                raw = Path(tmp)
                if expected:
                    self.assertEqual(expected, check_synchronous_broker(["docker", "compose"], raw))
                    self.assertEqual({"flushDiskType": expected}, json.loads((raw / "broker-config.json").read_text()))
                else:
                    with self.assertRaisesRegex(RuntimeError, "SYNC_FLUSH"):
                        check_synchronous_broker(["docker", "compose"], raw)

    def test_old_platform_jars_are_rejected_by_runtime_readback(self):
        import json
        from bt_job import check_platform_outcome_store
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "platform.log"
            settings = {"bethere.purchase.handoff": "broker"}
            log.write_text("BETHERE_RUNTIME_SETTINGS " + json.dumps({"settings": settings}) + "\n")
            with self.assertRaises(RuntimeError):
                check_platform_outcome_store(log)
            settings["bethere.purchase.outcome-store"] = "ticket_order"
            log.write_text("BETHERE_RUNTIME_SETTINGS " + json.dumps({"settings": settings}) + "\n")
            self.assertEqual("ticket_order", check_platform_outcome_store(log))

    def test_cold_admin_and_route_can_recover(self):
        def result(code, output=""):
            return subprocess.CompletedProcess([], code, stdout=output)

        ready = '{"queueDatas":[{"readQueueNums":8,"writeQueueNums":8}],"other":Set[]}'
        replies = [
            subprocess.TimeoutExpired("mqadmin", 25),
            result(1),
            result(0),
            result(0, "{}"),
            result(0, ready.replace('"readQueueNums":8', '"readQueueNums":1')),
            result(0, ready),
        ]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("bt_job.subprocess.run", side_effect=replies) as calls,
            patch("bt_job.time.sleep"),
        ):
            self.assertEqual(8, wait_topic(["docker", "compose"], Path(tmp))[0]["readQueueNums"])
            self.assertEqual(6, calls.call_count)
            self.assertIn("本次命令超时", (Path(tmp) / "topic-admin.log").read_text())


class ArchiveCopy(unittest.TestCase):
    def test_verify_log_payload_and_exit(self):
        from bt_archive import digest, verify_transfer

        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "exit.status").write_text("1\n")
            (folder / "task.log").write_text("broker not registered\n")
            wanted = {p.name: digest(p) for p in folder.iterdir()}
            receipt = verify_transfer(folder, wanted, "test-job")
            self.assertEqual((1, 2), (receipt["exit"], receipt["files"]))
            (folder / "task.log").write_text("")
            with self.assertRaisesRegex(ValueError, "task.log"):
                verify_transfer(folder, wanted, "test-job")
            (folder / "task.log").unlink()
            with self.assertRaisesRegex(ValueError, "清单"):
                verify_transfer(folder, wanted, "test-job")

    def test_early_build_failure_has_a_rebuildable_report(self):
        import json
        from bt_archive import digest, rebuild, verify_transfer

        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / "early"
            job.mkdir()
            (job / "exit.status").write_text("75\n")
            (job / "task.log").write_text("source lock held\n")
            manifest = {p.name: digest(p) for p in job.iterdir()}
            (job / "archive-receipt.json").write_text(
                json.dumps(verify_transfer(job, manifest, "job-early"))
            )
            out = Path(tmp) / "out"
            rebuild(job, out)
            report = json.loads((out / "001-early.json").read_text())
            self.assertEqual(75, report["exit"])
            self.assertFalse(report["measurement"]["pass"])
            self.assertIsNone(report["business"]["pass"])
