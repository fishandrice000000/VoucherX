"""不连 SSH、不发 HTTP，验收进程级续跑、原件判决与远端启动幂等。"""

import collections
from contextlib import ExitStack, redirect_stdout
import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bt_campaign as c


class Interrupted(BaseException):
    """模拟协调器突然退出，已 fsync 的状态仍保留。"""


class CampaignTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = Path(self.temp.name)
        self.args = SimpleNamespace(state=self.state, not_before="2020-01-01T00:00:00+08:00")
        self.revision = "c" * 40
        self.rows = c.plan()
        self.step = self.rows[0]
        self.mocks = self.enterContext(ExitStack())
        self.mocks.enter_context(redirect_stdout(io.StringIO()))
        self.sleep = self.mock("time.sleep", return_value=None)
        self.mock("next_archive", return_value=1)
        self.result = dict(measurement={"passed": True}, business={"passed": True}, performance="fail")

    def mock(self, symbol, **kwargs):
        return self.mocks.enter_context(patch("bt_campaign." + symbol, **kwargs))

    def ready(self):
        c.write(self.state / "facility-ready.json", {"revision": self.revision})

    def single(self):
        self.mock("plan", return_value=[self.step])

    def completed(self):
        self.ready()
        self.single()
        self.mock("collect_once", return_value=self.state)
        self.mock("decision", return_value=self.result)

    def test_batch_and_case_order(self):
        counts = collections.Counter(r["kind"] for r in self.rows)
        self.assertEqual(dict(prerun=11, formal=80, directed=10), counts)
        self.assertEqual(len(self.rows), len({r["key"] for r in self.rows}))
        self.assertEqual(sorted(r["batch"] for r in self.rows), [r["batch"] for r in self.rows])
        for index, (batch, count) in enumerate(zip(c.BATCHES, c.COUNTS), 1):
            selection = [r for r in self.rows if r["batch"] == batch]
            self.assertEqual(
                [r["trial"] for r in selection if r["kind"] == "formal"], list(range(1, count + 1))
            )
            self.assertEqual(
                [r["case"] for r in selection if r["kind"] == "directed"], list(c.DIRECTED.get(index, ()))
            )
            self.assertEqual(
                [r["trial"] for r in selection if r["kind"] == "prerun"], [1, 5] if index == 8 else [1]
            )

    def test_time_ready_and_concurrent_invocation(self):
        rpc = self.mock("rpc")
        self.sleep.side_effect = Interrupted()
        with self.assertRaises(Interrupted):
            c.launch(self.args)
        self.assertEqual([], c.read_state(self.state)["attempts"])
        self.ready()
        (self.state / "campaign.json").unlink()
        self.args.not_before = "2100-01-01T00:00:00+08:00"
        with self.assertRaises(Interrupted):
            c.launch(self.args)
        with c.locked(self.state / "coordinator.lock"), self.assertRaises(RuntimeError):
            c.launch(self.args)
        rpc.assert_not_called()

    def test_crash_after_remote_enqueue_recovers_unique_task(self):
        self.completed()
        starts = []

        def rpc(op, *args):
            if op == "ensure":
                token = args[args.index("--token") + 1]
                starts.append(token)
                if len(starts) == 1:
                    raise Interrupted()
                return dict(status="running", job="same-job", startedAt="wire-start")
            return dict(status="ended", job="same-job", exit=0, startedAt="wire-start")

        self.mock("rpc", side_effect=rpc)
        with self.assertRaises(Interrupted):
            c.launch(self.args)
        self.assertFalse((self.state / "first-start.json").exists())
        self.assertEqual(0, c.launch(self.args))
        self.assertEqual([starts[0], starts[0]], starts)
        actual = c.read_state(self.state)
        self.assertEqual(1, actual["cursor"])
        self.assertEqual(1, len(actual["attempts"]))
        self.assertEqual("same-job", actual["attempts"][0]["job"])
        self.assertEqual("wire-start", c.read(self.state / "first-start.json")["time"])
        self.assertTrue((self.state / "all-collected.json").exists())
        self.assertEqual(0, c.launch(self.args))
        self.assertEqual(2, len(starts))

    def test_early_75_never_marks_first_start(self):
        self.completed()
        self.result["reason"] = "clock or source lock"
        self.mock("rpc", return_value=dict(status="ended", exit=75, job="lock-fail"))
        self.assertEqual(2, c.launch(self.args))
        actual = c.read_state(self.state)
        self.assertEqual(0, actual["cursor"])
        self.assertEqual(str(self.state), actual["attempts"][0]["archive"])
        self.assertFalse((self.state / "first-start.json").exists())

    def test_partial_orphan_preserved_without_exit(self):
        self.ready()
        self.single()
        self.mock("rpc", return_value=dict(status="orphaned", job="lost-worker"))
        self.mock("archive_orphan", return_value="/saved-partial")
        self.assertEqual(2, c.launch(self.args))
        row = c.read_state(self.state)["attempts"][0]
        self.assertEqual("/saved-partial", row["partialArchive"])
        self.assertNotIn("exit", row)
        self.assertFalse((self.state / "first-start.json").exists())

    def test_block_uses_separate_retry_number_and_preserves_prior(self):
        self.step = next(r for r in self.rows if r["kind"] == "formal")
        self.completed()
        self.mock("rpc", return_value=dict(status="ended", exit=0, job="actual-start", startedAt="s"))
        for group in ("measurement", "business"):
            self.result[group]["passed"] = False
            self.assertEqual(2, c.launch(self.args))
            s = c.read_state(self.state)
            self.assertEqual(0, s["cursor"])
            self.assertFalse(s["blocked"]["reason"][group]["passed"])
            with patch(
                "sys.argv", ["bt_campaign.py", "retry", "--state", str(self.state), "--reason", "fixed"]
            ):
                c.main()
            self.result[group]["passed"] = True
        self.assertEqual(0, c.launch(self.args))
        attempts = c.read_state(self.state)["attempts"]
        self.assertEqual(["formal", "rerun", "rerun"], [r["actualKind"] for r in attempts])
        self.assertEqual(3, len({r["token"] for r in attempts}))
        self.assertEqual(["retry-approved", "retry-approved", "archived"], [r["status"] for r in attempts])
        self.assertEqual(["fixed", "fixed"], [r["diagnosis"][0]["reason"] for r in attempts[:2]])

    def test_new_revision_repeats_entire_pair_or_three_arms_and_keeps_old_archives(self):
        for batch, number in [("bt-002", 2), ("bt-003", 3)]:
            rows = [r for r in self.rows if r["batch"] == batch and r["kind"] == "formal"][:number]
            attempts = [
                dict(r, index=i, status="archived", revision=self.revision, archive=f"raw/old-{i}")
                for i, r in enumerate(rows)
            ]
            attempts[-1]["status"] = "retry-approved"
            state = dict(attempts=attempts, cursor=number - 1)
            c.rewind_comparison(rows, state, self.revision)
            self.assertEqual(number - 1, state["cursor"])
            c.rewind_comparison(rows, state, "b" * 40)
            self.assertEqual(0, state["cursor"])
            self.assertEqual(number, len({r["archive"] for r in attempts}))
            self.assertTrue(all(r["status"] == "superseded" for r in attempts[:-1]))

    def test_decision_uses_real_exit_and_both_quality_categories(self):
        row = dict(self.step, actualKind="prerun")
        dest = self.state
        group = dest / c.result_key(row)
        group.mkdir()
        report = dict(
            measurement={"pass": False, "issues": ["missing"]},
            business={"pass": True, "issues": []},
            performance={"verdict": "fail"},
        )
        c.write(group / "report.json", report)
        (dest / "exit.status").write_text("0")
        self.assertEqual({"passed": False, "issues": ["missing"]}, c.decision(dest, row)["measurement"])
        (dest / "exit.status").write_text("1")
        self.assertEqual(1, c.decision(dest, row)["execution"])

    def test_wsl_redelivery_discovers_existing_job_and_refuses_parameter_change(self):
        runner = self.state
        src = runner / "src"
        src.mkdir()
        (runner / ".source-replica").touch()
        (runner / "state").mkdir()
        out = runner / "results"
        out.mkdir()
        self.mock("RUNNER", new=runner)
        self.mock("ROOT", new=src)
        self.mock("revision", return_value=self.revision)
        self.mock("clean_sources", return_value=True)
        token = "btm-123456789abc-000-a1"
        self.args = SimpleNamespace(
            operation="ensure",
            token=token,
            revision=self.revision,
            batch="bt-007",
            case=None,
            kind="smoke",
            trial=1,
        )

        def spawn(cmd, **kwargs):
            self.assertIn("scripts/remote-test/with-clock-sync-paused.sh", cmd)
            job = out / (token + "-example")
            job.mkdir()
            c.write(job / "campaign-start.json", {"started": "actual"})
            (job / "exit.status").write_text("0")
            return job.name

        spawns = self.mock("subprocess.check_output", side_effect=spawn)
        self.assertNotIn("startedAt", c.worker(self.args))
        folder = next(out.iterdir())
        (folder / "boot.id").write_text("test")
        c.write(folder / "selection.json", [self.step])
        self.assertEqual("actual", c.worker(self.args)["startedAt"])
        self.args.kind = "formal"
        with self.assertRaisesRegex(ValueError, "不同"):
            c.worker(self.args)
        self.assertEqual(1, spawns.call_count)

    def test_offline_partial_hashes_require_origin_and_distinguish_mutations(self):
        c.write(self.state / "campaign-origin.json", {"job": "orphan"})
        log = self.state / "task.log"
        log.write_text("pending")
        old = c.orphan_manifest(self.state)
        log.write_text("changed")
        self.assertNotEqual(old, c.orphan_manifest(self.state))
        (self.state / "exit.status").write_text("137")
        with self.assertRaises(ValueError):
            c.orphan_manifest(self.state)


if __name__ == "__main__":
    unittest.main()
