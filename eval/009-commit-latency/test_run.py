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
        self.plan = ["same"] * 3
        self.outcomes = ["insufficient", "insufficient", "sufficient"]
        self.clock = 0
        # 只模拟外部制品的摘要，实际核对三份派生 TOML。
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
        return {"classification": self.outcomes[number - 1], "reason": f"fixture-{number}"}

    def summarize(self, reviews):
        return {"decision": reviews[-1]["classification"]}

    def state(self):
        return json.loads((self.root / "pairs.json").read_text())

    def test_prepare_effective_inputs_and_exclusive_output(self):
        source = tomllib.loads(runner.BASELINE.read_text())
        runner.main(["--prepare", str(self.root)])
        self.assertEqual(json.loads((self.root / "schedule.json").read_text())["max_pairs"], 3)
        self.assertEqual(runner.ORDERS, (("reference", "diagnosis"), ("diagnosis", "reference"),
                                         ("reference", "diagnosis")))
        for number, order in enumerate(runner.ORDERS, 1):
            derived = tomllib.loads((self.root / f"pair-{number:02d}/input.toml").read_text())
            self.assertEqual(derived["batch"].pop("sequence"), list(order))
            self.assertEqual(derived["app"][runner.CONCURRENCY], 18)
            self.assertEqual(derived["observation"].pop("commit_pairing_scope"), "target_window")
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

    def test_stops_at_first_sufficient_pair(self):
        root = self.root
        for first_sufficient in (1, 2, 3):
            with self.subTest(first_sufficient=first_sufficient):
                self.root = root / str(first_sufficient)
                self.calls.clear()
                self.sleep.reset_mock()
                self.outcomes = ["insufficient"] * (first_sufficient - 1) + ["sufficient"]
                self.assertEqual(runner.execute(self.root, self.review, self.summarize), 0)
                self.assertEqual(self.calls, [list(order) for order in runner.ORDERS[:first_sufficient]])
                self.assertEqual([call.args for call in self.sleep.call_args_list], [(56,)] * (first_sufficient - 1))
                state = self.state()
                self.assertEqual((state["status"], state["stop_reason"]), ("completed", "evidence_sufficient"))
                self.assertEqual(state["started_pairs"], first_sufficient)
                self.assertEqual([p["exit_status"] for p in state["pairs"]], [0] * first_sufficient)
                self.assertEqual([p["classification"] for p in state["pairs"]], self.outcomes)
                self.assertEqual([p["cooldown_seconds"] for p in state["pairs"][1:]], [60] * (first_sufficient - 1))
                self.assertFalse((self.root / f"pair-{first_sufficient + 1:02d}/report").exists())

    def test_third_insufficient_pair_exhausts_budget(self):
        self.outcomes = ["insufficient"] * 3
        self.assertEqual(runner.execute(self.root, self.review, self.summarize), 1)
        state = self.state()
        self.assertEqual(self.calls, [list(order) for order in runner.ORDERS])
        self.assertEqual((state["status"], state["stop_reason"]), ("exhausted", "pair_limit_reached"))
        self.assertEqual(state["started_pairs"], 3)
        self.assertEqual(len(state["pairs"]), 3)
        for pair in state["pairs"]:
            self.assertEqual(json.loads((self.root / pair["review"]).read_text())["classification"], "insufficient")

    def test_0092_prepares_one_changed_observation_and_has_an_independent_budget(self):
        runner.save(self.root / "previous" / "pairs.json", {"experiment": "009-1", "started_pairs": 1})
        runner.check_prior_runs(self.root, "009-2")
        preview = self.root / "preview"
        runner.main(["--experiment", "009-2", "--prepare", str(preview)])
        schedule = json.loads((preview / "schedule.json").read_text())
        self.assertEqual((schedule["experiment"], schedule["max_pairs"]), ("009-2", 3))
        for pair in schedule["pairs"]:
            cfg = tomllib.loads((preview / pair["directory"] / "input.toml").read_text())
            self.assertEqual(cfg["batch"]["sequence"], pair["order"])
            reference, diagnosis = cfg["rounds"]
            self.assertEqual(reference["observation"], {"probes": {"commit_details": True}})
            self.assertEqual(diagnosis["observation"], {**reference["observation"], "group_commit_chain": True})
        runner.save(self.root / "launched" / "pairs.json", {"experiment": "009-2", "started_pairs": 1})
        with self.assertRaisesRegex(ValueError, "launched"):
            runner.check_prior_runs(self.root, "009-2")

    def test_0092_stops_at_fixed_blind_spot(self):
        self.outcomes = ["insufficient", "blind_spot"]
        self.assertEqual(runner.execute(self.root, self.review, self.summarize, "009-2"), 1)
        state = self.state()
        self.assertEqual((state["experiment"], state["started_pairs"]), ("009-2", 2))
        self.assertEqual((state["status"], state["stop_reason"]), ("stopped", "instrumentation_blind_spot"))
        self.assertFalse((self.root / "pair-03/report").exists())

    def test_resume_verifies_closed_parent_and_replays_all_pairs_without_new_budget(self):
        from report import replay
        from test_report import build_pair, COMMIT, SECOND

        decisions = {1: "blind_spot", 2: "blind_spot", 3: "sufficient"}
        jobs = [self.root / name for name in ("first", "second", "third")]
        note = "修复采集缓冲区的溢出"

        def capture(folder):
            n = int(folder.name[-2:])
            build_pair(folder.parent, n, COMMIT["OFFSET"] + n * 400 * SECOND, experiment="009-2")
            self.calls.append(n)
            return 0

        def decide(work, window, diagnosis):
            n = next(int(path.name[-2:]) for path in work.parents if path.name.startswith("pair-"))
            return {"decision": decisions[n], "reason": f"evidence-{n}"}

        self.launch.side_effect = capture
        with patch("chain_review.review_chain", side_effect=decide):
            for index, job in enumerate(jobs):
                command = ["--experiment", "009-2", "--run"]
                if index:
                    command += ["--resume-from", jobs[index - 1].name, "--repair-note", note]
                with patch.dict(runner.os.environ, VOUCHERX_RESULT_DIR=str(job)):
                    self.assertEqual(runner.main(command), 0 if index == 2 else 1)
                if index == 0:
                    with self.assertRaisesRegex(ValueError, "尚未退出"):
                        runner.verify_resume(jobs[1], job.name, note)
                (job / "exit.status").write_text("0" if index == 2 else "1")
                if index == 1:
                    with self.assertRaisesRegex(ValueError, "second"):
                        runner.verify_resume(jobs[2], jobs[0].name, note)
            self.assertEqual(self.calls, [1, 2, 3])
            last = json.loads((jobs[2] / "pairs.json").read_bytes())
            self.assertEqual((last["started_pairs"], [r["pair"] for r in last["pairs"]]), (3, [3]))
            original = json.loads((jobs[0] / "pairs.json").read_bytes())
            self.assertEqual((original["started_pairs"], original["status"]), (1, "stopped"))
            result = replay(jobs[2])
            summary = result["summary"]
            self.assertEqual((summary["decision"], summary["started_pairs"], summary["review_errors"]),
                             ("sufficient", 3, []))
            self.assertEqual([r["original_reason"] for r in summary["resumptions"]], ["evidence-1", "evidence-2"])
            self.assertEqual([p["source_directory"] for p in result["pairs"]],
                             ["parents/second/parents/first/pair-01", "parents/second/pair-02", "pair-03"])
            with self.assertRaisesRegex(ValueError, "未因"):
                runner.verify_resume(self.root / "fourth", jobs[2].name, note)
            with self.assertRaisesRegex(ValueError, "third"):
                runner.verify_resume(self.root / "fork", jobs[1].name, note)
            bad = {**last, "resume_from": {**last["resume_from"], "after_pair": 1}}
            runner.save(jobs[2] / "pairs.json", bad)
            with self.assertRaisesRegex(ValueError, "父任务回执"):
                replay(jobs[2])
            self.assertEqual(self.launch.call_count, 3)

    def test_no_resume_for_empty_note_or_unrelated_termination_or_spent_budget(self):
        results = self.root / "closed"
        results.mkdir()
        (results / "exit.status").write_text("1")
        for reason, count, message in (("pair_limit_reached", 3, "未因"),
                                       ("invalid_trial", 1, "未因"),
                                       ("instrumentation_blind_spot", 3, "没有可用")):
            runner.save(results / "pairs.json", {"experiment": "009-2", "stop_reason": reason, "started_pairs": count})
            with self.assertRaisesRegex(ValueError, message):
                runner.verify_resume(self.root / "new", "closed", "设施修复")
        with self.assertRaises(SystemExit):
            runner.main(["--run", "--experiment", "009-2", "--resume-from", "closed", "--repair-note", " "])
        self.launch.assert_not_called()

    def test_new_job_cannot_reset_started_pair_budget(self):
        new_job = self.root / "second-job"
        old_receipt = self.root / "first-job" / "pairs.json"
        for state in ({"started_pairs": 1, "pairs": []}, {"pairs": [{"started_at": 1.0}]}):
            with self.subTest(state=state):
                runner.save(old_receipt, {"experiment": "009-1", **state})
                with patch.dict(runner.os.environ, VOUCHERX_RESULT_DIR=str(new_job)):
                    with self.assertRaisesRegex(ValueError, "first-job"):
                        runner.main(["--run"])
                self.launch.assert_not_called()
                self.assertFalse(new_job.exists())

    def test_zero_started_preview_and_other_experiments_preserve_budget(self):
        runner.prepare(self.root / "preview")
        runner.save(self.root / "preflight" / "pairs.json",
                    {"experiment": "009-1", "started_pairs": 0, "pairs": [{"status": "stopped"}]})
        runner.save(self.root / "other" / "pairs.json", {"experiment": "008-3", "started_pairs": 6})
        new_job = self.root / "formal"
        with patch.dict(runner.os.environ, VOUCHERX_RESULT_DIR=str(new_job)):
            with patch.object(runner, "execute", return_value=0) as execute:
                self.assertEqual(runner.main(["--run"]), 0)
                self.assertEqual(execute.call_args.args[0], new_job)

    def test_invalid_pair_is_not_retried(self):
        self.outcomes[0] = "invalid"
        with self.assertRaisesRegex(ValueError, "fixture-1"):
            runner.execute(self.root, self.review, self.summarize)
        self.assertEqual(self.state()["status"], "stopped")
        self.assertEqual(self.state()["started_pairs"], 1)

    def test_plan_mismatch_stops_before_third_pair(self):
        self.plan[1] = "changed"
        with self.assertRaisesRegex(ValueError, "计划摘要不一致"):
            runner.execute(self.root, self.review, self.summarize)
        self.assertEqual(self.state()["status"], "stopped")
        self.assertEqual(self.state()["started_pairs"], 2)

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
