"""验证运行环境、脱敏和归档评分。"""

import io
import json
from pathlib import Path
from subprocess import CompletedProcess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from evidence import stable_recovery
from experiment import CpuAffinity, JVM, OTEL, agent_environment, archive_output, capacity_performance
from recount import recount_recovery
from run import Application, Services, bind_driver, restart_mixed


class ExperimentEvidenceTest(unittest.TestCase):
    def test_recovery_uses_archived_sample_validity_and_stable_window(self):
        samples = [
            {"at_s": 0, "pending": 12, "paused": 0, "sample.age.seconds": 0.1},
            {"at_s": 1, "pending": 8, "paused": 0, "sample.age.seconds": 2.5},
            {"at_s": 1.5, "pending": 8, "paused": 0, "sample.age.seconds": 2.6},
            {"at_s": 2, "pending": 8, "paused": 0, "sample.age.seconds": 2.7},
        ]
        self.assertIsNone(stable_recovery(samples, 10, 1, 0.7, 2))
        self.assertEqual(2, stable_recovery(samples, 10, 1, 0.7, 3))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "restart-mixed").mkdir()
            (root / "restart-mixed/recovery.json").write_text(json.dumps({
                "admission_samples": samples, "pending_recovery_limit": 10, "pending_stability_s": 0.7,
                "sample_validity_s": 3, "release_stages": [{"offset_s": 1}], "recovery_deadline_s": 35,
                "mix_window": {"window_start_at": "2026-11-28T00:00:05Z"}, "restart_at": "2026-11-28T00:00:00Z",
            }))
            self.assertEqual({"global_pending_recovered_s": 7.0, "global_pending_recovery_status": "recovered",
                              "sample_validity_s": 3, "recovery_deadline_s": 35}, recount_recovery(root))

    def test_mixed_restart_runtime_and_recount_share_the_restart_deadline(self):
        samples = [
            {"at_s": 0, "pending": 12, "paused": 0, "sample.age.seconds": 0.1},
            {"at_s": 1.4, "pending": 8, "paused": 0, "sample.age.seconds": 0.2},
            {"at_s": 1.99, "observed_at_s": 2.226, "pending": 8, "paused": 0, "sample.age.seconds": 0.2},
        ]
        window = {"window_start_at": "2026-11-28T00:00:10Z"}

        def load(_args, _app, _rows, _seconds, during):
            during(110)
            return [], samples, window, 110

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "restart-mixed").mkdir()
            for budget, elapsed in ((12, None), (12.226, 12.226), (35, 12.226)):
                with self.subTest(budget=budget):
                    args = SimpleNamespace(seconds=8, claim_rate=24, redemption_rate=12,
                                           effective_app={"voucherx.claim.admission.resume-limit": 10},
                                           observation={"recovery_stable_seconds": 0.5,
                                                        "admission_sample_validity_seconds": 3,
                                                        "sample_interval_ms": 125,
                                                        "recovery_timeout_seconds": budget})
                    with (patch("run.run_load", side_effect=load),
                          patch("run.release_pending", return_value=[{"offset_s": 0.7}]),
                          patch("run.collect_originals", return_value=({"original": {}}, 1, [])),
                          patch("run.time.monotonic", return_value=100 + budget + 1)):
                        originals, _, _, _, runtime = restart_mixed(None, args, None, {}, 1, [], 100, 100 + budget)
                    self.assertEqual({"original": {}}, originals)
                    self.assertEqual(elapsed, runtime["global_pending_recovered_s"])
                    expected_status = "timed_out" if elapsed is None else "recovered"
                    self.assertEqual(expected_status, runtime["global_pending_recovery_status"])
                    report = {**runtime, "recovery_deadline_s": budget, "restart_at": "2026-11-28T00:00:00Z"}
                    archive = root / "restart-mixed/recovery.json"
                    archive.write_text(json.dumps(report))
                    recounted = recount_recovery(root)
                    self.assertEqual(elapsed, recounted["global_pending_recovered_s"])
                    self.assertEqual(expected_status, recounted["global_pending_recovery_status"])

    def test_export_credentials_only_enter_the_agent_process_and_are_redacted_from_logs(self):
        header = "authorization=B%20secret,x-key=second-secret"
        with patch.dict("os.environ", {"TRIAL_TRACE_HEADER": header}):
            env = agent_environment({
                "service_name": "vx", "sampler": "traceidratio", "sampler_arg": 0.5,
                "bsp_schedule_delay_ms": 250, "protocol": "http/protobuf",
                "traces_exporter": "logging", "logs_exporter": "none", "metrics_exporter": "none",
                "endpoint": None, "headers_env": "TRIAL_TRACE_HEADER",
            })
        self.assertEqual(header, env["OTEL_EXPORTER_OTLP_HEADERS"])
        self.assertEqual("0.5", env["OTEL_TRACES_SAMPLER_ARG"])
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "app.log"
            source = io.StringIO(f"p=trial-db token=trial-token-7 header={header}\nb=B secret key=second-secret\n")
            archive_output(source, log, ("trial-db", "trial-token", header))
            self.assertEqual("p=[redacted] token=[redacted]-7 header=[redacted]\nb=[redacted] key=[redacted]\n",
                             log.read_text())

    def test_capacity_scores_only_applicable_thresholds_and_keeps_uncertainty(self):
        values = {"actual_grants_per_second": 4, "possible_grants_per_second": 6}
        self.assertEqual({
            "actual_grant_rate": None, "redemption_success": "not_applicable", "redemption_p99": "not_applicable",
        }, capacity_performance(values, "claim", {"grant_rate_min": 5, "redemption_p99_ms_max": 50}))
        self.assertEqual("ungraded", capacity_performance(values, "claim", {})["actual_grant_rate"])
        self.assertFalse(capacity_performance(values, "claim", {"grant_rate_min": 7})["actual_grant_rate"])
        self.assertTrue(capacity_performance(values, "claim", {"grant_rate_min": 4})["actual_grant_rate"])

    def test_rocketmq_cli_route_reads_queues_when_broker_address_has_unquoted_numeric_key(self):
        route = ('{"brokerDatas":[{"brokerAddrs":{0:"127.0.0.1:42027"}}],'
                 '"queueDatas":[{"brokerName":"vx","readQueueNums":4,"writeQueueNums":5}]}')
        db = Services(Path("unused"), {})
        with patch.object(db, "docker", return_value=CompletedProcess([], 0, route, "")):
            self.assertEqual([{"broker": "vx", "read_queues": 4, "write_queues": 5}], db.topic_queues("trial"))


class CpuAffinityTest(unittest.TestCase):
    cpu = CpuAffinity({"service_cpus": "4-7", "driver_cpus": "8-9"}, frozenset(range(4, 8)),
                      frozenset({8, 9}), frozenset(range(10)), "/usr/bin/taskset")

    def test_driver_checks_dependencies_then_sets_and_reads_affinity(self):
        with (patch("run.command", return_value=CompletedProcess([], 0, "linux true\n", "")) as command,
              patch("run.os.sched_setaffinity") as set_affinity,
              patch("run.os.sched_getaffinity", return_value={8, 9}) as get_affinity):
            self.assertEqual({8, 9}, bind_driver(self.cpu))
        self.assertIn(self.cpu.taskset, command.call_args_list[1].args)
        set_affinity.assert_called_once_with(0, self.cpu.driver)
        get_affinity.assert_called_once_with(0)

    def test_all_service_launches_receive_the_same_cpuset(self):
        roles = {"mysql", "redis", "namesrv", "broker"}
        with tempfile.TemporaryDirectory() as directory:
            db = Services(Path(directory), {"rdb_save": [], "appendonly": False, "appendfsync": "everysec"}, self.cpu)
            responses = {"port": "127.0.0.1:3306", "inspect": "42"}
            with (patch.object(db, "docker", side_effect=lambda action, *_args, **_kwargs:
                               CompletedProcess([], 0, responses.get(action, ""), "")) as docker,
                  patch("run.eventually"), db):
                calls = [call.args for call in docker.call_args_list if call.args[0] == "run"]
                self.assertEqual(4, len(calls))
                self.assertEqual(roles, {args[args.index("--network-alias") + 1] for args in calls})
                for args in calls:
                    self.assertIn("--cpuset-cpus=4-7", args)
                responses.update(inspect="4-7\n", exec="Name:\ttest\nCpus_allowed_list:\t4-7\n")
                self.assertEqual({db.name(role): {"docker_cpuset_cpus": "4-7", "effective_cpus": "4-7"}
                                  for role in roles}, db.observe_cpus())

    def test_both_jvm_launches_use_service_cpus_and_archive_readback(self):
        services = SimpleNamespace(cpu=self.cpu, mysql_port=3306, redis_port=6379, namesrv_port=9876,
                                   token="test-token", root_password="test-root", app_password="test-password")
        options = SimpleNamespace(app={}, jar=Path("app.jar"), environment={"otel": OTEL, "jvm": JVM})
        trial = SimpleNamespace(name="restart-off", options=options, tracing=False)
        processes = [Mock(pid=1234, stdout=io.StringIO()), Mock(pid=1235, stdout=io.StringIO())]
        with (tempfile.TemporaryDirectory() as directory, patch("run.round_archive", return_value={}),
              patch("run.subprocess.Popen", side_effect=processes) as popen, patch("run.eventually"),
              patch("run.os.sched_getaffinity", return_value=self.cpu.service) as affinity):
            for label, process in zip(("before", "after"), processes):
                with Application(services, Path(directory), trial, 1, label):
                    self.assertEqual([self.cpu.taskset, "-c", "4-7", "java"], popen.call_args.args[0][:4])
                    self.assertIn("-XX:ActiveProcessorCount=4", popen.call_args.args[0])
                    affinity.assert_called_with(process.pid)
                    report = json.loads((Path(directory) / f"{label}-config.json").read_text())
                    self.assertEqual({"pid": process.pid, "effective_cpus": "4-7"}, report["cpu"])
