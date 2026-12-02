"""用模拟批次验证 009-1 的冻结输入、交叉顺序和中途停止。"""

import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import tomllib
import unittest
from unittest.mock import Mock, patch


spec = importlib.util.spec_from_file_location("commit_latency_runner", Path(__file__).with_name("run.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class BatchTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.calls = []
        self.plan = ["same", "same"]
        self.accept = [True, True]
        self.clock = 0
        self.replication = True
        # 只模拟外部制品的摘要，实际核对两份派生 TOML。
        real_digest = runner.digest
        fake_digest = lambda path: real_digest(path) if isinstance(path, Path) else "binary-sha"
        self.addCleanup(patch.stopall)
        patch.object(runner, "digest", side_effect=fake_digest).start()
        patch.object(runner.time, "monotonic", side_effect=lambda: self.clock).start()
        self.sleep = patch.object(runner.time, "sleep", side_effect=self.advance).start()
        self.launch = patch.object(runner, "run_batch", side_effect=self.fake_batch).start()

    def advance(self, seconds):
        self.clock += seconds

    def fake_batch(self, folder):
        order = tomllib.loads((folder / "input.toml").read_text())["batch"]["sequence"]
        self.calls.append(order)
        self.clock += 270
        attempts = [{"template": name, "invalid": [], "exit_status": 0,
                     "logical_sha256": self.plan[len(self.calls) - 1]} for name in order]
        runner.save(folder / "report/batch-summary.json",
                    {"attempts": attempts, "status": "completed", "stop_reason": None})
        (folder / "exit.status").write_text("0\n")
        return 0

    def review(self, folder, number):
        self.assertEqual(self.root / f"pair-{number:02d}", folder)
        self.clock += 4
        return {"can_continue": self.accept[number - 1], "reason": "quality-fixture"}

    def summarize(self, reviews):
        return {"evidence_replicated": len(reviews) == 2 and self.replication}

    def state(self):
        return json.loads((self.root / "pairs.json").read_text())

    def test_prepare_effective_inputs_and_exclusive_output(self):
        source = tomllib.loads(runner.BASELINE.read_text())
        runner.main(["--prepare", str(self.root)])
        for number, order in enumerate(runner.ORDERS, 1):
            derived = tomllib.loads((self.root / f"pair-{number:02d}/input.toml").read_text())
            self.assertEqual(derived["batch"].pop("sequence"), list(order))
            self.assertEqual(derived["app"][runner.CONCURRENCY], 18)
            self.assertEqual(list(derived["rounds"]), [
                {"name": name, "observation": {"probes": {"commit_details": name == "diagnosis"}}}
                for name in ("reference", "diagnosis")])
            derived["batch"]["sequence"] = source["batch"]["sequence"]
            derived["app"][runner.CONCURRENCY] = source["app"][runner.CONCURRENCY]
            derived["rounds"] = source["rounds"]
            self.assertEqual(derived, source)
        with self.assertRaises(FileExistsError):
            runner.prepare(self.root)
        self.launch.assert_not_called()
        self.assertFalse((self.root / "pairs.json").exists())

    def test_both_pairs_and_cooldown_from_child_exit(self):
        runner.execute(self.root, self.review, self.summarize)
        self.assertEqual(self.calls, [list(order) for order in runner.ORDERS])
        self.sleep.assert_called_once_with(56)
        state = self.state()
        self.assertEqual(state["status"], "completed")
        self.assertTrue(state["summary"]["evidence_replicated"])
        self.assertEqual(state["pairs"][1]["cooldown_seconds"], 60)
        self.assertEqual([pair["exit_status"] for pair in state["pairs"]], [0, 0])

    def test_first_pair_gap_stops_before_reversed_pair(self):
        self.accept[0] = False
        with self.assertRaisesRegex(ValueError, "quality-fixture"):
            runner.execute(self.root, self.review, self.summarize)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.state()["status"], "stopped")
        self.assertFalse(json.loads((self.root / "pair-01/review.json").read_text())["can_continue"])
        self.assertFalse((self.root / "pair-02/report").exists())

    def test_distinct_pair_plan_or_replication_failure_is_archived(self):
        for label in ("plan", "replication"):
            with self.subTest(label=label):
                previous = self.root
                self.root = previous / label
                self.calls.clear()
                self.plan[1] = "changed" if label == "plan" else "same"
                self.replication = label != "replication"
                with self.assertRaises(ValueError):
                    runner.execute(self.root, self.review, self.summarize)
                self.assertEqual(self.state()["status"], "stopped")
                self.assertEqual(len(self.state()["pairs"]), 2)
                self.root = previous

    def test_incomplete_batch_records_measurement_and_exit(self):
        def interrupted_batch(folder):
            runner.save(folder / "report/batch-summary.json", {"status": "stopped",
                        "stop_reason": "invalid_retry_budget", "attempts": [
                            {"template": "reference", "invalid": ["driver"], "exit_status": 1}]})
            return 1

        self.launch.side_effect = interrupted_batch
        review = Mock()
        with self.assertRaisesRegex(ValueError, "invalid_retry_budget"):
            runner.execute(self.root, review, self.summarize)
        review.assert_not_called()
        self.assertEqual(self.state()["pairs"][0]["exit_status"], 1)
        self.assertEqual(self.state()["pairs"][0]["trials"][0]["invalid"], ["driver"])


if __name__ == "__main__":
    unittest.main()
