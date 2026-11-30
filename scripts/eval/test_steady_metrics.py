"""验证稳态判定口径与计量有效轮的汇总。"""

import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch


OBSERVE = run_path(str(Path(__file__).resolve().parents[2] / "eval/002-otel-impact/observe.py"))


class SteadyMetricsTest(unittest.TestCase):
    def evaluate(self, directory, tail_count, *, legacy=False, duration=180):
        warmup = 90
        samples = [{
            "at_s": warmup + second, "observed_at_s": warmup + second + .1,
            "pending": float(2 + (second % 3 == 0) + (tail_count if second >= duration - 30 else 0)),
            "oldest_pending_seconds": 0, "paused": 0, "sample.age.seconds": .1,
        } for second in range(duration)]
        for name, content in {
            "responses.json": [], "database.json": {"claims": {}, "stock_buckets": {}},
            "admission.json": samples, "buckets-before.json": {},
        }.items():
            (directory / name).write_text(json.dumps(content))
        (directory / "app.log").write_text("")
        trial = SimpleNamespace(name="test", kind="mixed", options=SimpleNamespace(
            seconds=warmup + duration, buckets=1, claim_rate=260, rate=400,
        ))
        summary = {
            "window_start_at": "2026-11-30T00:00:00Z", "window_end_at": "2026-11-30T00:04:30Z",
            "drained": False, "shed": 1, "business_violations": {"stock": 1},
            "load": {"shed_by_generator": {"concurrency_full": 1}}, "database_work": {},
        }
        evaluate = OBSERVE["evaluate"]
        cpu = {"wall_step_max_ms": 0, "service": {"average_pct": 90, "per_cpu_average_pct": {"cpu4": 90}}}
        with patch.dict(evaluate.__globals__, {"cpu_summary": lambda *args: cpu}):
            return evaluate(directory, trial, summary, warmup=warmup, save=False, legacy=legacy)

    def test_long_window_boundary_and_correctness_category(self):
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            exact = self.evaluate(directory, 2)
            beyond = self.evaluate(directory, 3)
            old = self.evaluate(directory, 2, legacy=True)
        self.assertEqual(exact["pending_growth_window_seconds"], 30)
        self.assertEqual(exact["pending_last_minus_first"], 2)
        self.assertEqual(len(exact["pending_mean_by_30s"]), 6)
        self.assertNotIn("pending_growth", exact["failures"])
        self.assertIn("pending_growth", beyond["failures"])
        for check in ("correctness", "stock_buckets"):
            self.assertIn(check, exact["failures"])
            self.assertNotIn(check, exact["invalid"])
            self.assertIn(check, old["invalid"])
        self.assertIn("driver", exact["invalid"])
        self.assertNotIn("steady_policy_version", old)

    def test_short_window_retains_ten_seconds(self):
        with TemporaryDirectory() as temporary:
            current = self.evaluate(Path(temporary), 2, duration=60)
            old = self.evaluate(Path(temporary), 2, legacy=True, duration=60)
        self.assertEqual(current["pending_growth_window_seconds"], 10)
        self.assertEqual(current["pending_mean_by_30s"], [])
        self.assertEqual(current["pending_last_minus_first"], old["pending_last_minus_first"])

    def test_groups_exclude_invalid_p99s_and_keep_window_lengths(self):
        base = {"claim_rate": 260, "duration": 180, "pending_growth_window_seconds": 30, "otel": True}
        rows = [base | row for row in (
            {"round": "pass", "terminal_p99_ms": 500, "invalid": [], "failures": []},
            {"round": "fail", "terminal_p99_ms": 600, "invalid": [], "failures": ["terminal_p99"]},
            {"round": "invalid", "terminal_p99_ms": 50, "invalid": ["pool_leases"], "failures": []},
            {"round": "old", "terminal_p99_ms": 300, "invalid": [], "failures": [],
             "pending_growth_window_seconds": 10},
        )]
        current, old = OBSERVE["steady_report"](rows)["groups"]
        self.assertEqual(current["attempts"], 3)
        self.assertEqual(current["valid_rounds"], 2)
        self.assertEqual(current["business_passed_rounds"], 1)
        self.assertEqual(current["terminal_p99_passed_rounds"], 1)
        self.assertEqual(current["terminal_p99_median_ms"], 550)
        self.assertEqual(current["terminal_p99_range_ms"], [500, 600])
        self.assertEqual(old["attempts"], 1)


if __name__ == "__main__":
    unittest.main()
