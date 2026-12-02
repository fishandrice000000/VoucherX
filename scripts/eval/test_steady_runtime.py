"""用离线原始证据验证分组 CPU、探针容量及稳态目标，避免启动真实负载。"""

import gzip
from copy import deepcopy
import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from steady_runtime import components, cpu_target, evaluate_trial, recount, report_results, score_sql_review, validate_tracing


ROOT = Path(__file__).resolve().parents[2]
CAPACITY, DIAGNOSTIC, TRACING = components()
OBSERVE = CAPACITY.observe
POOL = run_path(str(ROOT / "eval/005-grant-latency/pool-review.py"))


def cpu_records(folder):
    """四个非历史编号的 CPU 中，仅前两个属于服务组。"""
    (folder / "cpu-affinity.json").write_text(json.dumps({"service": "0-1", "driver": "2", "collector": "3"}))
    rows = []
    for second in range(60):
        core = {f"cpu{index}": [second * 100, second * (100 - busy), 0, 0]
                for index, busy in enumerate((25, 75, 10, 90))}
        core["cpu"] = [second * 400, second * 200, 0, 0]
        rows.append({"at_s": second, "wall_ns": second * 10**9, "monotonic_ns": second * 10**9,
                     "cores": core, "cpu_seconds": {name: second * .1 for name in
                                                     ("java", "mysql", "redis", "broker", "namesrv", "driver")}})
    (folder / "cpu.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))


class SteadyRuntimeTest(unittest.TestCase):
    def test_missing_commit_write_class_can_be_scored_in_target_window(self):
        options = SimpleNamespace(measurement={"warmup_seconds": 90}, observation={}, workload=None,
                                  probes={"pool_leases": True, "commit_details": True, "sql_details": False},
                                  targets={}, effective_app={"voucherx.redemption.database.maximum-pool-size": 4})
        trial = SimpleNamespace(name="diagnosis", kind="mixed", tracing=False, options=options)
        measure = lambda *args: {"invalid": [], "service_cpu_segments_pct": [60]}
        review = Mock(return_value={"paired_by_stage": {"CLAIM_WRITE": 2, "GRANT_WRITE": 3},
                                    "pair_counts": {}, "coverage_gaps": []})
        loaded = (SimpleNamespace(measure=measure), {"review_commits": review, "score_probe": Mock()}, {})
        legacy = evaluate_trial(Path("."), trial, {}, loaded)
        self.assertEqual(["commit_details"], legacy["invalid"])
        options.observation["commit_pairing_scope"] = "target_window"
        result = evaluate_trial(Path("."), trial, {}, loaded)
        self.assertEqual([], result["invalid"])
        self.assertEqual(["REDEMPTION"], result["commit_diagnostics"]["missing_write_stages"])
        review.side_effect = ValueError("提交采集未完成")
        damaged = evaluate_trial(Path("."), trial, {}, loaded)
        self.assertEqual(["commit_details"], damaged["invalid"])
        self.assertEqual("提交采集未完成", damaged["commit_diagnostics"]["error"])

    def test_legacy_report_uses_original_aggregator_without_new_qualification(self):
        rows = [{"round": "old", "invalid": [], "failures": []}]
        called = []
        observer = SimpleNamespace(steady_report=lambda supplied: called.append(supplied) or {"original": supplied})
        self.assertEqual(report_results(rows, observer), {"original": rows})
        self.assertEqual(called, [rows])

    def test_scenario_runtime_and_archive_recount_are_identical(self):
        from test_scenario_analysis import Fixture, stage

        with TemporaryDirectory() as temporary:
            report = Path(temporary)
            work = report / "fixture"
            work.mkdir()
            fixture = Fixture(work, [stage("steady", "steady", 0, 60)], scenario={"frozen": False})
            fixture.write()
            fixture.base["service_cpu_segments_pct"] = [60, 60]
            fixture.options.probes = {name: False for name in (
                "grant", "pool_leases", "commit_details", "sql_details", "jvm_pauses")}
            fixture.options.environment = {"otel": {"enabled": False, "traces_exporter": "none"}}
            fixture.options.effective_app = {"voucherx.redemption.database.maximum-pool-size": 4,
                                             "voucherx.claim.redis.tokens-per-second": 400}
            fixture.options.workload = SimpleNamespace(logical_sha256="fixture")
            fixture.trial.kind, fixture.trial.tracing = "claim", False
            config = {
                "kind": "claim", "load": {"seconds": 60, "claim_rate": 2}, "fixtures": {"buckets": 1},
                "effective_app": {key: {"value": value} for key, value in fixture.options.effective_app.items()},
                "run_environment": fixture.options.environment, "observation": fixture.options.observation,
                "measurement": fixture.options.measurement, "probes": fixture.options.probes,
                "targets": {}, "steady_thresholds": fixture.options.steady_thresholds,
                "stages": fixture.options.stages, "scenario": fixture.options.scenario,
                "logical_sha256": "fixture",
            }
            (work / "app-config.json").write_text(json.dumps(config))
            (report / "summary.json").write_text(json.dumps({"rounds": [{"label": "fixture", **fixture.whole}]}))
            measured = SimpleNamespace(measure=lambda *args: deepcopy(fixture.base), observe=OBSERVE)
            loaded = (measured, {}, {})
            with patch("steady_runtime.components", return_value=loaded):
                running = evaluate_trial(report, fixture.trial, fixture.whole, loaded)
                replayed = recount(report)["rounds"][0]
            self.assertEqual(running, replayed)
            self.assertEqual(replayed["qualification_status"], "unfrozen")
            self.assertFalse(replayed["trial_eligible"])

    def test_cpu_statistics_use_archived_masks_and_segments(self):
        with TemporaryDirectory() as temporary:
            folder = Path(temporary)
            cpu_records(folder)
            report = OBSERVE.cpu_summary(folder, 60, 0)
            self.assertEqual(report["service"]["per_cpu_average_pct"], {"cpu0": 25, "cpu1": 75})
            self.assertEqual(report["service"]["average_pct"], 50)
            self.assertEqual(report["driver"]["average_pct"], 10)
            self.assertEqual(report["collector"]["average_pct"], 90)
            self.assertEqual(CAPACITY.cpu_segments(folder, 0, 60, 30, 1), [50, 50])

    def test_cpu_archive_missing_a_group_is_not_silently_replaced(self):
        with TemporaryDirectory() as temporary:
            folder = Path(temporary)
            (folder / "cpu-affinity.json").write_text('{"service":"0-1"}')
            with self.assertRaisesRegex(ValueError, "缺少"):
                OBSERVE.cpu_groups(folder)

    def test_process_cpu_denominator_uses_service_group_size(self):
        with TemporaryDirectory() as temporary:
            folder = Path(temporary)
            cpu_records(folder)
            (folder / "meters.json").write_text(json.dumps({phase: {"voucherx.auth.token.lookup": []}
                                                           for phase in ("before", "after")}))
            options = SimpleNamespace(seconds=60, buckets=64, measurement=None, observation={"sample_interval_ms": 1000},
                                      effective_app={"voucherx.claim.delivery.consumer-concurrency": 16,
                                                     "spring.datasource.hikari.maximum-pool-size": 32})
            trial = SimpleNamespace(options=options)
            measured = {"cpu": OBSERVE.cpu_summary(folder, 60, 0)}
            with patch.object(OBSERVE, "evaluate", return_value=measured):
                result = CAPACITY.measure(folder, trial, {}, 0)
            self.assertEqual(result["service_process_cpu_pct"], 25)

    def test_cpu_target_inclusive_bounds_and_missing_measurement(self):
        target = {"min_pct": 50, "max_pct": 70}
        for value, expected in ((49.99, False), (50, True), (60, True), (70, True), (70.01, False),
                                (None, None), (float("nan"), None)):
            with self.subTest(value=value):
                self.assertIs(cpu_target({"cpu": {"service": {"average_pct": value}}}, target), expected)
        self.assertIsNone(cpu_target({}, {}))

    def test_explicit_pending_window_and_segments_are_independent(self):
        samples = [{"at_s": second, "pending": 1 if second < 90 else 3} for second in range(120)]
        window, growth, segments = OBSERVE.pending_statistics(samples, 0, 120, window=20, segment_seconds=40)
        self.assertEqual(window, 20)
        self.assertEqual(growth, 2)
        self.assertEqual(segments, [1, 1, 2.5])

    def test_pool_lease_limit_uses_archived_capacity(self):
        lease = {"steadyStartNs": 0, "borrowed": 1, "returned": 1, "active": 0, "preAnchorReturns": 0,
                 "borrowFailures": 0, "seconds": {"0": {"GRANT_WRITE": {
                     "heldNs": 1_500_000_000, "returned": 1, "histogram": [1],
                     "commitNs": 0, "stockNs": 0, "completedHoldNs": 1_500_000_000,
                 }}}}
        report = {"start_at_epoch": "0", "ordinary_pool": 2, "redemption_pool": 1}
        self.assertEqual(POOL["verify"](lease, report)["ordinary_peak_connection_ms"], 1500)
        with self.assertRaisesRegex(AssertionError, "普通池"):
            POOL["verify"](lease, {**report, "ordinary_pool": 1})

    def test_otel_counts_and_agent_drops_are_independent(self):
        with TemporaryDirectory() as temporary:
            report = Path(temporary)
            folder, work = report / "collector/round", report / "round"
            folder.mkdir(parents=True)
            work.mkdir()
            (work / "app.log").write_text("")
            keys = ("otelcol_receiver_accepted_spans", "otelcol_receiver_refused_spans",
                    "otelcol_exporter_sent_spans", "otelcol_exporter_send_failed_spans")
            (folder / "before.prom").write_text("".join(f"{key} 0\n" for key in keys))
            (folder / "after.prom").write_text("".join(f"{key} {count}\n" for key, count in zip(keys, (2, 0, 2, 0))))
            with gzip.open(folder / "traces.jsonl.gz", "wt") as stream:
                stream.write(json.dumps({"resourceSpans": [{"scopeSpans": [{"spans": [{}, {}]}]}]}) + "\n")
            self.assertTrue(validate_tracing(report, "round", TRACING)["valid"])
            (work / "app.log").write_text("BatchSpanProcessor dropped 3 span(s) because the queue is full\n")
            measured = validate_tracing(report, "round", TRACING)
            self.assertTrue(measured["collector_counters_match_file"])
            self.assertFalse(measured["valid"])
            self.assertEqual(measured["agent_queue_dropped_spans_reported"], 3)
            (work / "app.log").write_text("")
            (folder / "after.prom").write_text("".join(f"{key} {count}\n" for key, count in zip(keys, (3, 0, 3, 0))))
            self.assertFalse(validate_tracing(report, "round", TRACING)["valid"])

    def test_missing_trace_file_cannot_be_treated_as_zero_spans(self):
        with TemporaryDirectory() as temporary:
            report = Path(temporary)
            (report / "round").mkdir()
            (report / "round/app.log").write_text("")
            (report / "collector/round").mkdir(parents=True)
            for name in ("before.prom", "after.prom"):
                (report / "collector/round" / name).write_text("")
            with self.assertRaises(FileNotFoundError):
                validate_tracing(report, "round", TRACING)

    def test_failed_sql_subprocess_is_preserved_by_archive_recount(self):
        with TemporaryDirectory() as temporary:
            report = Path(temporary)
            work = report / "round"
            work.mkdir()
            config = {
                "kind": "mixed", "load": {"seconds": 60, "claim_rate": 100}, "fixtures": {"buckets": 64},
                "effective_app": {key: {"value": value} for key, value in {
                    "voucherx.claim.redis.tokens-per-second": 400,
                    "voucherx.redemption.database.maximum-pool-size": 4,
                }.items()},
                "run_environment": {"otel": {"enabled": True, "traces_exporter": "otlp"}},
                "observation": {}, "measurement": {"warmup_seconds": 0},
                "probes": {"pool_leases": True, "commit_details": True, "sql_details": True},
                "targets": {"cpu": {"min_pct": 50, "max_pct": 70}}, "steady_thresholds": {},
                "logical_sha256": "fixture-plan",
            }
            (work / "app-config.json").write_text(json.dumps(config))
            (report / "summary.json").write_text('{"rounds":[{"label":"round"}]}')
            # 与 SQL 脚本证据不足退出相同的真实回执结构，同时保留另一个业务失败。
            (work / "sql-review.json").write_text(json.dumps({
                "attribution_usable": False, "coverage": {}, "measurement_invalid": [],
                "business_failures": ["pending_growth"], "sampled_successful_callbacks": 0,
            }))
            (work / "sql-review-execution.json").write_text(json.dumps({
                "exit_status": 1, "stderr": "SQL 诊断证据不足，请核对复算回执\n",
            }))
            base = {"round": "round", "invalid": [], "failures": ["pending_growth"],
                    "cpu": {"service": {"average_pct": 60}}, "service_cpu_segments_pct": [60, 60]}
            measured = SimpleNamespace(measure=lambda *args: deepcopy(base),
                                       observe=SimpleNamespace(steady_report=lambda rows: {"rounds": rows}))
            diagnostic = {"score_probe": lambda *args: None, "review_commits": lambda *args: {
                "paired_by_stage": {key: 1 for key in ("CLAIM_WRITE", "GRANT_WRITE", "REDEMPTION")},
                "pair_counts": {}, "coverage_gaps": [],
            }}
            options = SimpleNamespace(
                measurement=config["measurement"], probes=config["probes"], targets=config["targets"],
                environment=config["run_environment"], effective_app={key: value["value"]
                                                                       for key, value in config["effective_app"].items()},
                workload=SimpleNamespace(logical_sha256="fixture-plan"),
            )
            trial = SimpleNamespace(name="round", kind="mixed", tracing=True, options=options)
            loaded = (measured, diagnostic, {})
            with patch("steady_runtime.validate_tracing", return_value={"valid": True}), \
                    patch("steady_runtime.components", return_value=loaded):
                running = evaluate_trial(report, trial, {}, loaded, include_sql=False)
                score_sql_review(work, running)
                replayed = recount(report)["rounds"][0]
            self.assertEqual(running, replayed)
            self.assertEqual(replayed["invalid"], ["sql_details"])
            self.assertEqual(replayed["failures"], ["pending_growth"])
            self.assertEqual(replayed["sql_diagnostics"]["exit_status"], 1)

    def test_sql_success_requires_both_process_and_diagnostic_evidence(self):
        with TemporaryDirectory() as temporary:
            work = Path(temporary)
            for status, usable, expected in ((0, True, True), (0, False, False), (1, True, False)):
                with self.subTest(status=status, usable=usable):
                    (work / "sql-review-execution.json").write_text(json.dumps({"exit_status": status}))
                    (work / "sql-review.json").write_text(json.dumps({"attribution_usable": usable}))
                    result = {"invalid": []}
                    score_sql_review(work, result)
                    self.assertEqual(result["sql_diagnostics"]["valid"], expected)
                    self.assertEqual("sql_details" in result["invalid"], not expected)
            (work / "sql-review-execution.json").unlink()
            missing = {"invalid": []}
            score_sql_review(work, missing)
            self.assertIn("sql_details", missing["invalid"])
            self.assertIn("missing:sql-review-execution.json", missing["sql_diagnostics"]["reasons"])


if __name__ == "__main__":
    unittest.main()
