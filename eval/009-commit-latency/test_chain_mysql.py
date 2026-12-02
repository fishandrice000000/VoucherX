"""验证组提交探针的启动核验、活动事件选择与短窗原始回执。"""

from contextlib import nullcontext
import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
CHAIN = run_path(str(HERE / "chain_mysql.py"))
HISTORY = run_path(str(HERE.parent / "005-grant-latency/mysql_commit.py"))


class ChainMysqlTest(unittest.TestCase):
    def test_startup_needs_timed_classes_and_physical_instances(self):
        names = CHAIN["MUTEX"] + CHAIN["COND"]
        args = CHAIN["startup_args"]()
        self.assertEqual(len(set(args)), len(names) + 1)
        self.assertIn(f"--performance-schema-instrument={CHAIN['WAIT_CLOCK']}=ON", args)
        timers = [{"type": "chain_instrument", "name": name, "enabled": "YES", "timed": "YES"} for name in names]
        instances = [{"type": "chain_instance", "name": name, "object_instance": i} for i, name in enumerate(names, 1)]
        CHAIN["validate_setup"](timers + instances)
        with self.assertRaisesRegex(ValueError, "缺少实例.*COND_wait_for_group_turn"):
            CHAIN["validate_setup"](timers + instances[:-1])
        timers[0]["timed"] = "NO"
        with self.assertRaisesRegex(ValueError, "缺少计时项.*LOCK_log"):
            CHAIN["validate_setup"](timers + instances)

    def test_history_enrichment_is_conditional_and_current_is_active_only(self):
        baseline = HISTORY["event_query"](1, 2)
        with self.assertRaisesRegex(ValueError, "WAIT 自身时钟水位"):
            HISTORY["event_query"](1, 2, chain=CHAIN)
        enriched = HISTORY["event_query"](1, 2, chain=CHAIN, wait_bounds=(901, 902))
        self.assertEqual(enriched.count("e.TIMER_END > 1 AND e.TIMER_END <= 2"), 2)
        self.assertIn("e.TIMER_END > 901 AND e.TIMER_END <= 902", enriched)
        self.assertNotIn("MYSQL_BIN_LOG::COND_done", baseline)
        self.assertIn(CHAIN["EXACT_WAITS"], enriched)
        self.assertIn("e.OBJECT_INSTANCE_BEGIN", enriched)
        self.assertIn("t.THREAD_OS_ID", enriched)
        self.assertIn("events_waits_history_long", enriched)
        self.assertIn("e.END_EVENT_ID IS NULL", CHAIN["CURRENT_SQL"])
        self.assertIn("s.END_EVENT_ID IS NULL", CHAIN["CURRENT_SQL"])
        self.assertIn("g.END_EVENT_ID IS NULL", CHAIN["CURRENT_SQL"])
        self.assertNotIn("history_long", CHAIN["CURRENT_SQL"])

    def test_calibration_uses_unique_nested_wait_in_same_connection(self):
        client = Mock()
        wait = {"thread": 41, "event": 10, "name": CHAIN["WAIT_CLOCK"], "start_ps": 9001, "end_ps": 9050}
        event = {"thread": 41, "event": 9, "start_ps": 101, "end_ps": 160, "wait": wait}
        client.query.side_effect = [[b"0\tvx0053-clock-1"], [json.dumps(event).encode()]]
        marker = HISTORY["calibrate"](client, 1, CHAIN)
        self.assertEqual((marker["wait"]["sent_ns"], marker["wait"]["received_ns"]),
                         (marker["sent_ns"], marker["received_ns"]))
        lookup = client.query.call_args.args[0]
        self.assertIn("w.THREAD_ID=s.THREAD_ID", lookup)
        self.assertIn("w.EVENT_ID > s.EVENT_ID AND w.EVENT_ID <= s.END_EVENT_ID", lookup)
        for candidates in ([], [b"{}", b"{}"]):
            client.query.side_effect = [[b"0\tvx0053-clock-1"], candidates]
            with self.assertRaisesRegex(RuntimeError, "缺失或不唯一"):
                HISTORY["calibrate"](client, 1, CHAIN)

    def test_current_sampler_records_bounded_queries_and_failure(self):
        with TemporaryDirectory() as scratch:
            work = Path(scratch) / "attempt" / "report" / "diagnosis"
            work.mkdir(parents=True)
            anchor = 1_800_000_000_000_000_000
            (work / "pool-lease-clock.json").write_text(json.dumps({"steadyStartNs": anchor}))
            now = [anchor]

            def wait(seconds):
                now[0] += round(seconds * 1e9)
                return False

            stop = Mock()
            stop.is_set.return_value = False
            stop.wait.side_effect = wait

            def query(sql):
                if "server_uuid" in sql:
                    return [b"db-uuid"]
                now[0] += 1_000_000
                return [b'{"type":"wait","thread":5}']

            client = Mock()
            client.query.side_effect = query
            app = SimpleNamespace(work=work, services=None)
            with patch.object(CHAIN["time"], "time_ns", side_effect=lambda: now[0]):
                CHAIN["collect_current"](app, stop, lambda *_: nullcontext(client))
                rows = [json.loads(line) for line in (work / "mysql-chain-current.jsonl").read_text().splitlines()]
                self.assertEqual((rows[0]["run"], rows[0]["round"], rows[0]["instance"]), ("attempt", "diagnosis", "db-uuid"))
                self.assertEqual(rows[0]["steady_start_ns"], anchor)
                self.assertEqual(rows[1]["started_ns"], anchor + 115_000_000_000)
                self.assertEqual(rows[1]["finished_ns"] - rows[1]["started_ns"], 1_000_000)
                self.assertEqual(rows[2]["started_ns"] - rows[1]["started_ns"], 25_000_000)
                self.assertEqual(rows[-1], {"type": "complete", "samples": 1200})
                client.query.side_effect = RuntimeError("client failure")
                CHAIN["collect_current"](app, stop, lambda *_: nullcontext(client))
                self.assertEqual(json.loads((work / "mysql-chain-current.jsonl").read_text())["type"], "error")


if __name__ == "__main__":
    unittest.main()
