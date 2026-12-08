"""用合成的小归档验证离线命令、时间边界和导入原子性。"""

import gzip
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import duckdb


HERE = Path(__file__).resolve().parent
ROUTE = "POST /api/activities/{activityId}/claims"
START = 1_700_000_000_000_000_000
FIRST_TRACE, LAST_TRACE = "a" * 32, "b" * 32
FIRST_SPAN, LAST_SPAN = "1" * 16, "2" * 16


class AnalysisTest(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "test.duckdb"

    def cli(self, *args, ok=True):
        result = subprocess.run(
            [sys.executable, "-B", HERE / "analyze.py", *args], capture_output=True, text=True, check=False
        )
        if ok:
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        return result.stderr

    def archive(self, run, rounds):
        report = self.root / run / "report"
        report.mkdir(parents=True)
        summary = []
        for round_name, enabled, export in rounds:
            summary.append({"round": round_name, "otel": enabled, "start_at_epoch": "1700000000",
                            "end_at_epoch": "1700000001"})
            if export is None:
                continue
            folder = report / "collector" / round_name
            folder.mkdir(parents=True)
            with gzip.open(folder / "traces.jsonl.gz", "wt") as stream:
                stream.write(export)
        (report / "steady-summary.json").write_text(json.dumps({"rounds": summary}))
        return report

    def spans(self):
        spans = []
        for trace_id, span_id, offset in (
            (FIRST_TRACE, "0" * 16, -1), (FIRST_TRACE, FIRST_SPAN, 0),
            (LAST_TRACE, LAST_SPAN, 10**9),
        ):
            spans.append({"name": ROUTE, "kind": 2, "traceId": trace_id, "spanId": span_id,
                          "startTimeUnixNano": str(START + offset), "endTimeUnixNano": str(START + offset + 10**6)})
        return json.dumps({"resourceSpans": [{"scopeSpans": [{"spans": spans}]}]}) + "\n"

    def test_bethere_uses_client_formal_window(self):
        report = self.root / "one-job" / "bt-002-formal-01"
        (report / "client").mkdir(parents=True)
        (report / "otel").mkdir()
        (report / "trial.json").write_text(json.dumps({"otelRatio": 0.05, "load": {"formalSeconds": 1}}))
        (report / "client/run.json").write_text(json.dumps({"epochNs": START}))
        with gzip.open(report / "otel/traces.jsonl.gz", "wt") as stream:
            stream.write(self.spans())
        entry, = self.cli("prepare", report, "--db", self.db)["rounds"]
        self.assertEqual((3, START, 0.05), (entry["span_count"], entry["steady_start_ns"], entry["sample_rate"]))

    def test_boundary_counts_and_idempotency(self):
        report = self.archive("first", [("same", True, self.spans())])
        first = self.cli("prepare", report, "--db", self.db)
        self.assertEqual(first["rounds"][0]["span_count"], 3)
        self.assertEqual(self.cli("prepare", report, "--db", self.db)["reused"], ["same"])
        other = self.archive("second", [("same", True, ""), ("missing", True, None), ("disabled", False, None)])
        missing = other / "missing"
        missing.mkdir()
        (missing / "app.log").write_text("BatchSpanProcessor dropped 4 span(s) because the queue is full\n")
        manifest = self.cli("prepare", other, "--db", self.db)
        rounds = {row["round"]: row for row in manifest["rounds"]}
        self.assertEqual(rounds["missing"]["agent_queue_dropped_spans_reported"], 4)
        self.assertIsNone(rounds["disabled"]["agent_queue_dropped_spans_reported"])
        results = self.cli("query", self.db, "--sql", HERE / "queries/http-latency.sql")
        claims = {(row["run_id"], row["round"]): row for row in results if row["route"] == ROUTE}
        self.assertEqual(claims["first", "same"]["sample_count"], 1)
        self.assertEqual(claims["first", "same"]["p99_ms"], 1.0)
        self.assertEqual(claims["second", "same"]["sample_count"], 0)
        self.assertEqual(claims["second", "same"]["trace_status"], "empty")
        self.assertEqual(claims["second", "missing"]["trace_status"], "missing")
        self.assertEqual(claims["second", "disabled"]["trace_status"], "disabled")
        self.assertIsNone(claims["second", "missing"]["sample_count"])
        self.assertIsNone(claims["second", "disabled"]["sample_count"])

    def test_sampling_rate_falls_back_to_merged_round_toml(self):
        for config_name in ("effective.toml", "compare.toml"):
            with self.subTest(config=config_name):
                report = self.archive(config_name, [
                    ("inherit", True, None), ("override", True, None), ("runtime", True, None),
                    ("disabled", False, None),
                ])
                (report.parent / config_name).write_text(
                    '[environment.otel]\nsampler="traceidratio"\nsampler_arg=0.05\n'
                    '[[rounds]]\nname="override"\n[rounds.environment.otel]\nsampler_arg=0.02\n'
                    '[[rounds]]\nname="runtime"\n[rounds.environment.otel]\nsampler_arg=0.10\n'
                )
                (report / "environment.json").write_text(json.dumps({"rounds": {
                    "runtime": {"run_environment": {"otel": {
                        "sampler": "parentbased_traceidratio", "sampler_arg": 0.01,
                    }}},
                }}))
                expected = {"inherit": 0.05, "override": 0.02, "runtime": 0.01, "disabled": None}
                result = self.cli("prepare", report, "--db", self.db)
                self.assertEqual({row["round"]: row["sample_rate"] for row in result["rounds"]}, expected)
                (report.parent / "measurement.json").write_text('{"sample_rate": 0.03}')
                result = self.cli("prepare", report, "--db", self.db, "--run", config_name + "-measurement")
                self.assertEqual({row["round"]: row["sample_rate"] for row in result["rounds"]},
                                 expected | {"inherit": 0.03})

    def test_pending_growth_window_distinguishes_existing_and_new_rounds(self):
        legacy = self.archive("legacy", [("one", False, None)])
        original_schema = (HERE / "schema.sql").read_text().split("ALTER TABLE rounds", 1)[0]
        with duckdb.connect(str(self.db)) as db:
            db.execute(original_schema)
            db.execute("""
                INSERT INTO rounds (run_id, round, report, otel_enabled, steady_start_ns,
                                    steady_end_ns, window_source, trace_status, pending_last_minus_first)
                VALUES ('legacy', 'one', ?, false, ?, ?, 'steady-summary.json', 'disabled', 3.4)
            """, [str(legacy.resolve()), START, START + 10**9])
        previous = self.cli("prepare", legacy, "--db", self.db)
        self.assertEqual(previous["reused"], ["one"])
        self.assertEqual(previous["rounds"][0]["pending_growth_window_seconds"], 10)

        current = self.archive("current", [("old", False, None), ("new", False, None)])
        summary_path = current / "steady-summary.json"
        summary = json.loads(summary_path.read_text())
        summary["rounds"][0].update(pending_last_minus_first=3.4)
        summary["rounds"][1].update(pending_last_minus_first=1.5, pending_growth_window_seconds=30)
        summary_path.write_text(json.dumps(summary))
        result = self.cli("prepare", current, "--db", self.db)
        self.assertEqual({row["round"]: row["pending_growth_window_seconds"] for row in result["rounds"]},
                         {"old": 10, "new": 30})

    def test_operation_latency_includes_mysql_driver_transactions(self):
        span = {"traceId": FIRST_TRACE, "spanId": FIRST_SPAN, "startTimeUnixNano": str(START),
                "endTimeUnixNano": str(START + 2_000_000)}
        scopes = []
        for scope, operation, kind in (
            ("MySQL Connector/J", "Commit", 3),
            ("io.opentelemetry.jdbc", "SELECT voucher", 3),
            ("io.opentelemetry.rocketmq-client-4.8", "grant publish", 4),
            ("io.opentelemetry.spring-webmvc", ROUTE, 2),
        ):
            scopes.append({"scope": {"name": scope}, "spans": [span | {"name": operation, "kind": kind}]})
        export = json.dumps({"resourceSpans": [{"scopeSpans": scopes}]}) + "\n"
        report = self.archive("operations", [("one", True, export)])
        self.cli("prepare", report, "--db", self.db)
        operations = self.cli("query", self.db, "--sql", HERE / "queries/operation-latency.sql")
        self.assertEqual({row["name"]: row["operation_type"] for row in operations},
                         {"Commit": "database", "SELECT voucher": "database", "grant publish": "messaging"})
        commit = next(row for row in operations if row["name"] == "Commit")
        self.assertEqual((commit["sample_count"], commit["p99_ms"]), (1, 2.0))

    def test_business_events_link_two_traces_and_preserve_log_only_events(self):
        report = self.archive("batch", [("sample", True, self.spans())])
        round_dir = report / "sample"
        round_dir.mkdir()
        (round_dir / "app.log").write_text(
            f'2023-11-14T22:13:20Z trace_id={FIRST_TRACE} span_id={FIRST_SPAN} '
            'event="claim_acceptance_confirmed" claim_request_id="req" first_acceptance="true"\n'
            f'2023-11-14T22:13:21Z trace_id={LAST_TRACE} span_id={LAST_SPAN} '
            'event="claim_terminal_confirmed" claim_request_id="req" first_completion="true" granted="true"\n'
            '2023-11-14T22:13:20Z redemption_request_no="log-only" first_redemption="true"\n'
        )
        self.cli("prepare", report, "--db", self.db)
        command = ("trace", self.db, "--run", "batch", "--round", "sample", "--request-id")
        result = self.cli(*command, "req")
        self.assertEqual(result["trace_ids"], [FIRST_TRACE, LAST_TRACE])
        self.assertEqual([row["span_evidence"] for row in result["events"]], ["found", "found"])
        self.assertIn(START + 10**9, [row["start_ns"] for row in result["spans"]])
        log_only = self.cli(*command, "log-only")
        self.assertEqual(log_only["events"][0]["span_evidence"], "no_context")
        self.assertEqual(log_only["events"][0]["app_log_line"], 3)
        self.assertEqual(log_only["spans"], [])

    def test_failed_round_rolls_back_entire_import(self):
        good = self.archive("good", [("first", False, None)])
        self.cli("prepare", good, "--db", self.db)
        broken = self.archive("broken", [("first", True, self.spans()), ("broken", True, "{")])
        error = self.cli("prepare", broken, "--db", self.db, ok=False)
        self.assertIn("导入轮次 broken 失败", error)
        sql = self.root / "check.sql"
        sql.write_text("SELECT (SELECT count(*) FROM rounds) rounds, (SELECT count(*) FROM spans) spans")
        self.assertEqual(self.cli("query", self.db, "--sql", sql), [{"rounds": 1, "spans": 0}])
        sql.write_text("DELETE FROM rounds")
        self.assertIn("SELECT", self.cli("query", self.db, "--sql", sql, ok=False))


if __name__ == "__main__":
    unittest.main()
