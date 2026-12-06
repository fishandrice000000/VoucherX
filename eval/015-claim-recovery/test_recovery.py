"""用合成主库、Broker 和日志验证中断判读，不运行中间件。"""
from decimal import Decimal
from contextlib import ExitStack
from http.client import IncompleteRead
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import experiment_015 as experiment
from recovery import broker_evidence, health_gate, read, retry_sql_work, score
from evidence import write_json

ID = "596c0a83-678a-4954-8d7d-15a9974ab222"
SCAN = "SELECT `request_id` FROM `claim_request` WHERE STATUS = ? AND `next_retry_at` <= (?)"


class RecoveryTest(unittest.TestCase):
    def test_targeted_batch_uses_six_in_band_cuts_even_after_dispatch_failure(self):
        plan = experiment.plan(targeted=True)
        cuts = plan["interruptions"]
        self.assertEqual([c["formal_offset_ms"] for c in cuts], [34000, 16000, 125000, 76000, 36000, 26000])
        self.assertEqual([c["band"] for c in cuts], ["spike", "busy"] * 3)
        visited = []

        def worker(command, **kwargs):
            name = command[command.index("--cut") + 1]
            visited.append(name)
            dest = Path(command[command.index("--out") + 1])
            write_json(dest / "result.json", {"errors": ["dispatch"], "missing_first": 0})
            return SimpleNamespace(returncode=1)

        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "report"
            with patch.object(experiment, "sha", return_value=experiment.HEALTHY_JAR_SHA256), \
                    patch.object(experiment.time, "sleep"), patch.object(experiment.subprocess, "run", worker):
                self.assertEqual(experiment.batch(dest, Path(tmp) / "test.jar", targeted=True), 1)
            self.assertEqual(visited, [c["name"] for c in cuts])
            self.assertEqual([f["missing_first"] for f in read(dest / "batch.json")["faults"]], [0] * 6)

    def test_retries_only_until_qualified_then_exactly_three_faults(self):
        names = []
        def attempt(name, seed):
            names.append(name)
            return {"errors": [], "health_gate": {"passed": name == "healthy-3"}}
        self.assertTrue(experiment.sequence(attempt)["passed"])
        self.assertEqual(names, ["healthy-1", "healthy-2", "healthy-3", "interrupt-1", "interrupt-2", "interrupt-3"])

    def test_no_qualified_health_stops_after_three(self):
        calls = []
        result = experiment.sequence(lambda n, s: calls.append(n))
        self.assertEqual(calls, ["healthy-1", "healthy-2", "healthy-3"])
        self.assertFalse(result["passed"])
        self.assertEqual(result["faults"], [])

    def test_first_healthy_suffices_and_failed_fault_is_not_replaced(self):
        calls = []
        def attempt(name, seed):
            calls.append(name)
            if name == "interrupt-2":
                return None
            return {"errors": [], "health_gate": {"passed": True}}
        result = experiment.sequence(attempt)
        self.assertFalse(result["passed"])
        self.assertEqual(calls, ["healthy-1", "interrupt-1", "interrupt-2", "interrupt-3"])

    def test_gate_uses_exact_aimd_observations_inclusively(self):
        history = read(experiment.HERE / "history.json")
        for r in history["rounds"]:
            gate = health_gate({"terminal_p99_ms": r["terminal_p99_ms"], "accepted_share": r["accepted"]/r["sent"]}, history)
            self.assertEqual(gate["passed"], r["name"].endswith("-aimd"))
        self.assertFalse(health_gate({"terminal_p99_ms": None, "accepted_share": 1}, history)["passed"])

    def test_missing_queue_gap_or_unseen_confirmed_send_is_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"broker.tsv"
            for raw in ("QUEUE\t0\t0\t1\nEND\t1\n", "QUEUE\t0\t0\t0\n",
                        "QUEUE\t0\t0\t0\nEND\t1\n"):
                path.write_text(raw)
                with self.assertRaises(ValueError):
                    broker_evidence(path, 1, {ID}, Decimal(100), {("old", ID): 1})

    def test_truncated_http_response_is_an_uncertain_original(self):
        class TruncatedResponse:
            def request(self):
                raise IncompleteRead(b"half")

        application = experiment.tagged_applications(TruncatedResponse)
        status, body = application.request(object.__new__(application))
        self.assertIsNone(status)
        self.assertIn("transport_error", body)

    def test_scan_and_postpone_are_separate_from_successful_grant_work(self):
        postpone = "UPDATE `claim_request` SET `next_retry_at` = (?) WHERE `request_id` = ?"
        success = "UPDATE `claim_request` SET STATUS = ? , `next_retry_at` = ?"
        result = retry_sql_work({"before": {SCAN: [1, 0, 0, 9]},
                                 "after": {SCAN: [20, 0, 0, 19], postpone: [3, 3, 2, 100], success: [10] * 4}})
        self.assertEqual(result["scan"]["calls"], 19)
        self.assertEqual(result["scan"]["rows_examined"], 0)
        self.assertEqual(result["postpone"]["rows_affected"], 2)

    def test_interrupt_takes_snapshot_before_starting_on_same_route(self):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as resources:
            old = MagicMock(work=Path(tmp), users=8, http_port=101, management_port=102)
            old.process.pid = 31
            old.process.wait.return_value = -9
            db = MagicMock()
            db.sql.side_effect = [[["0"]], [["100", "1"], [ID, "99", "104"]]]
            db.database_counters.return_value = {}
            db.snapshot.return_value = {}
            trial = SimpleNamespace(name="healthy-131704-aimd", options=SimpleNamespace(drain_timeout=30))
            restored = MagicMock(launched_at="1970-01-01T00:01:41Z")
            restored.process.pid = 32
            ready = threading.Event()

            def start(*args):
                old.process.kill.assert_called_once()
                self.assertIn("WITH CONSISTENT SNAPSHOT", db.sql.call_args.args[0])
                return restored

            restored.__enter__.side_effect = start

            def gauge(name):
                ready.set()
                return 18

            restored.gauge.side_effect = gauge

            def load(options, app, rows, seconds, during):
                during(time.monotonic() - 90 - experiment.offset_ms(15001) / 1000)
                ready.wait(3)
                return [], [], {}, 0

            def measure(services, selected, *, measure):
                return measure(old, [], [1], 330)

            with patch.object(experiment.run, "run_round", measure), patch.object(experiment.run, "run_load", load), \
                    patch.object(experiment.run, "Application", return_value=restored) as factory, \
                    patch.object(experiment.run, "drained", return_value=True):
                self.assertTrue(experiment.interrupted_round(db, trial, resources, 15001))
            factory.assert_called_once_with(db, old.work / "restored", trial, old.users, "app", generation="new",
                                            ports=(101, 102), route=experiment.run.round_route(trial.name))
            event = read(old.work / "interruption.json")
            self.assertEqual((event["old_pid"], event["new_pid"], event["old_exit_status"]), (31, 32, -9))
            self.assertEqual(event["boundary"]["pending"], {ID: {"accepted_at": "99", "due": "104"}})

    def test_cut_scoring_and_missing_confirmation(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = Path(tmp)
            (w/"restored").mkdir()
            row = {"kind":"claim", "request_id":ID, "user":1, "activity":1, "offset":100}
            claim = {"activity":1, "user":1, "accepted_at":"100", "completed_at":"107", "status":"SUCCEEDED",
                     "coupon":7, "coupon_activity":1, "coupon_user":1, "coupon_source":ID.replace("-","").upper()}
            write_json(w/"database.json", {"claims":{ID:claim}, "redemptions":{}, "stock_buckets":{"1/0":9},
                                          "violations":{}})
            write_json(w/"plan.json", {"rows":[row]})
            write_json(w/"responses.json", [row | {"sent":True,"start_s":100,"status":202,
                        "body":{"requestId":ID,"activityId":1,"status":"PENDING"}}])
            write_json(w/"unknown-rechecks.json", [])
            write_json(w/"buckets-before.json", {"1/0":10})
            write_json(w/"fixture-preflight.json", {"passed":True})
            write_json(w/"load-window.json", {"window_end_at":"1970-01-01T00:05:30Z"})
            write_json(w/"drain.json", {"drained":True})
            write_json(w/"database-counters.json", {"before":{}, "after":{SCAN:[1, 0, 0, 1]}})
            (w/"cpu.jsonl").write_text('{"wall_ns":100,"monotonic_ns":1}\n{"wall_ns":200,"monotonic_ns":101}\n')
            write_json(w/"interruption.json", {"seed":15001,"formal_offset_ms":134545,"kill_lag_ms":1,
                       "exited_at":"1970-01-01T00:01:42Z","launched_at":"1970-01-01T00:01:43Z",
                       "old_exit_status":-9,"boundary":{"accepted":1,"pending":{ID:{"accepted_at":"100","due":"105"}}}})
            (w/"app.log").write_text("")
            (w/"restored/app.log").write_text(
                '1970-01-01T00:01:44Z event="claim_retry_scan"\n'
                f'1970-01-01T00:01:46Z event="claim_retry_scheduled" claim_request_id="{ID}"\n'
                f'1970-01-01T00:01:47Z event="claim_terminal_confirmed" claim_request_id="{ID}" '
                'first_completion="true" granted="true" coupon_id="7" confirmed_at="1970-01-01T00:01:47Z"\n')
            (w/"broker-reader.exit").write_text("0")
            prefix = "".join(f"QUEUE\t{i}\t0\t0\n" for i in range(1,8))
            def tape(origins):
                messages = "".join(f"MESSAGE\t0\t{n}\t106000\t{ID}\t{g}\t{k}\n" for n,(g,k) in enumerate(origins))
                (w/"broker-messages.tsv").write_text(f"{prefix}QUEUE\t0\t0\t{len(origins)}\n{messages}END\t8\n")
            for extra, group, missing, needs in [
                    ([], "needs_recovery", 1, 1), ([("old","retry")], "retry_received", 1, 0),
                    ([("old","first")], "first_received", 0, 0)]:
                tape(extra+[("new","retry")])
                result = score(w, [], True)
                self.assertEqual(result["errors"], [])
                self.assertEqual((result["missing_first"],result["needs_recovery"]), (missing,needs))
                record = result["pending_requests"][ID]
                self.assertEqual(record["group"], group)
                self.assertEqual(record["retry_to_terminal_ms"], 1000)
                self.assertEqual(record["launch_to_retry_ms"], 3000)
                self.assertIsNone(record["accepted_to_terminal_ms"])
                self.assertEqual(record["registered_to_terminal_upper_ms"], 7000)
                self.assertIsNone(result["formal"]["terminal_p99_ms"])
            (w/"app.log").write_text(
                f'1970-01-01T00:01:41Z event="claim_acceptance_confirmed" claim_request_id="{ID}" '
                'first_acceptance="true" confirmed_at="1970-01-01T00:01:41Z"\n')
            record = score(w, [], True)["pending_requests"][ID]
            self.assertEqual(record["accepted_to_retry_ms"], 5000)
            self.assertEqual(record["accepted_to_terminal_ms"], 6000)
            event = read(w/"interruption.json")
            event["boundary"]["pending"] = {}
            write_json(w/"interruption.json", event)
            zero = score(w, [], True)
            self.assertEqual((zero["cut_pending"], zero["needs_recovery"], zero["errors"]), (0, 0, []))
            self.assertIsNone(zero["all_recovered_after_launch_ms"])
            self.assertEqual(zero["outside_cut_pending"]["rescheduled_count"], 1)
            event.update(target_cut="spike-1", formal_offset_ms=34000, kill_at="1970-01-01T00:01:42Z")
            write_json(w/"interruption.json", event)
            window = read(w/"load-window.json")
            window["window_start_at"] = "1969-12-31T23:59:38Z"
            write_json(w/"load-window.json", window)
            responses = read(w/"responses.json")
            responses[0]["sent_at"] = "1970-01-01T00:01:41.500Z"
            write_json(w/"responses.json", responses)
            cut = score(w, experiment.segments(), True)
            self.assertEqual(cut["errors"], [])
            self.assertEqual(cut["cut_load"]["preceding_second_sent"], 1)
            self.assertEqual(cut["cut_load"]["preceding_second_db_registered"], 0)
            event["kill_at"] = "1970-01-01T00:01:48Z"
            write_json(w/"interruption.json", event)
            self.assertIn("target_segment", score(w, experiment.segments(), True)["errors"])
            (w/"broker-messages.tsv").write_text(prefix)
            self.assertIsNone(score(w, experiment.segments(), True)["missing_first"])
