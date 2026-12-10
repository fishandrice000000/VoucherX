"""容量采样保持固定时钟，使用真实结果，超时隔离并舍弃旧会话。"""

import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from bt_observe import CapacityMysql, capacity_sample


class SampleClock:
    def __init__(self, start, limit):
        self.ns = start
        self.limit = limit

    def wait(self, delay):
        self.ns += round(delay * 1e9)
        return self.ns >= self.limit

    def mono(self):
        return self.ns

    def real(self):
        return self.ns + 1000


class CapacityObserverTests(unittest.TestCase):
    def sample(self, durations, periods, *, fail_at=None):
        period = 250_000_000
        origin = 10 * period
        clock = SampleClock(origin, origin + periods * period)
        ready = threading.Event()
        state = {}
        reads = iter(enumerate(durations))

        def read():
            index, delay = next(reads)
            clock.ns += delay
            if index == fail_at:
                raise TimeoutError("real probe timeout")
            return {"value": clock.ns}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.jsonl"
            with patch("bt_observe.time.monotonic_ns", clock.mono), patch("bt_observe.time.time_ns", clock.real):
                capacity_sample(clock, path, period, origin, read, lambda row: "value" in row, ready, state)
            rows = [json.loads(line) for line in path.read_text().splitlines()]
        self.assertTrue(ready.is_set())
        return rows, origin, period

    def test_slow_success_immediately_reads_one_due_sample(self):
        rows, origin, period = self.sample((282_000_000, 0, 0), 3)
        self.assertEqual([origin, origin + period, origin + 2 * period],
                         [r["scheduledMonoNs"] for r in rows])
        self.assertEqual([origin, origin + 282_000_000, origin + 2 * period],
                         [r["startedMonoNs"] for r in rows])
        self.assertEqual([0, 0, 0], [r["missedIntervals"] for r in rows])
        self.assertEqual(origin + 282_000_000 + 1000, rows[0]["receivedNs"])
        self.assertEqual(rows[0]["endedMonoNs"], rows[1]["startedMonoNs"])

    def test_probe_crossing_multiple_periods_skips_only_expired_points(self):
        rows, origin, period = self.sample((750_000_005, 0, 0, 0), 6)
        self.assertEqual([origin + i * period for i in (0, 3, 4, 5)],
                         [r["scheduledMonoNs"] for r in rows])
        self.assertEqual([2, 0, 0, 0], [r["missedIntervals"] for r in rows])
        self.assertEqual(origin + 750_000_005, rows[1]["startedMonoNs"])
        self.assertEqual(origin + 750_000_005 + 1000, rows[0]["receivedNs"])

    def test_timeout_preserves_duration_and_error_then_reads_next_due_sample(self):
        rows, origin, period = self.sample((480_000_000, 0, 0), 3, fail_at=0)
        self.assertEqual([origin, origin + period, origin + 2 * period],
                         [r["scheduledMonoNs"] for r in rows])
        self.assertEqual(480_000_000, rows[0]["endedMonoNs"] - rows[0]["startedMonoNs"])
        self.assertNotIn("receivedNs", rows[0])
        self.assertIn("real probe timeout", rows[0]["error"])
        self.assertEqual(origin + 480_000_000 + 1000, rows[1]["receivedNs"])

    def test_incomplete_probe_never_marks_ready(self):
        period = 250_000_000
        clock = SampleClock(0, period)
        ready = threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.jsonl"
            with patch("bt_observe.time.monotonic_ns", clock.mono), patch("bt_observe.time.time_ns", clock.real):
                capacity_sample(clock, path, period, 0, lambda: {"value": None}, lambda row: False, ready, {})
            row = json.loads(path.read_text())
        self.assertFalse(ready.is_set())
        self.assertIsNone(row["value"])
        self.assertEqual("incomplete-sample", row["error"])
        self.assertNotIn("receivedNs", row)

    def test_mysql_timeout_discards_the_pipe_and_next_read_uses_fresh_answer(self):
        first, second = Mock(), Mock()
        for proc in (first, second):
            proc.poll.return_value = None
            proc.stdin.fileno.return_value = 100
            proc.stdout.fileno.return_value = 101
        reader = CapacityMysql(["docker", "compose"])
        with (
            patch("bt_observe.subprocess.Popen", side_effect=[first, second]) as open_mysql,
            patch("bt_observe.os.set_blocking"),
            patch("bt_observe.os.write", side_effect=lambda fd, statement: len(statement)) as send,
            patch("bt_observe.select.select", side_effect=[([], [], []), ([second.stdout], [], [])]),
            patch("bt_observe.os.read", return_value=b'{"waits":[],"connections":"3"}\n'),
        ):
            with self.assertRaisesRegex(TimeoutError, "480 ms"):
                reader.read()
            first.kill.assert_called_once()
            self.assertIsNone(reader.proc)
            self.assertEqual({"waits": [], "connections": "3"}, reader.read())
            self.assertEqual(2, open_mysql.call_count)
            statement = send.call_args.args[1]
            self.assertIn(b"MAX_EXECUTION_TIME(500)", statement)
            self.assertIn(b"STRAIGHT_JOIN performance_schema.data_locks l FORCE INDEX (PRIMARY)", statement)
            self.assertIn(b"STRAIGHT_JOIN performance_schema.data_locks b", statement)
        reader.close()

    def test_mysql_accepts_a_282_ms_read_without_restarting(self):
        proc = Mock()
        proc.stdin.fileno.return_value = 100
        proc.stdout.fileno.return_value = 101
        reader = CapacityMysql(["docker", "compose"])
        with (
            patch("bt_observe.subprocess.Popen", return_value=proc),
            patch("bt_observe.os.set_blocking"),
            patch("bt_observe.os.write", side_effect=lambda fd, statement: len(statement)),
            patch("bt_observe.time.monotonic", side_effect=(5.0, 5.0, 5.282)),
            patch("bt_observe.select.select", return_value=([proc.stdout], [], [])),
            patch("bt_observe.os.read", return_value=b'{"waits":[],"connections":"3"}\n'),
        ):
            self.assertEqual({"waits": [], "connections": "3"}, reader.read())
            self.assertIs(proc, reader.proc)
            proc.kill.assert_not_called()
        reader.close()
