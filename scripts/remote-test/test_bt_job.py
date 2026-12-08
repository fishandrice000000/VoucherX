"""只用管理命令回执重放冷启动 Broker 的暂态错误。"""

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from bt_job import wait_topic


class TopicReadiness(unittest.TestCase):
    def test_cold_admin_and_route_can_recover(self):
        def result(code, output=""):
            return subprocess.CompletedProcess([], code, stdout=output)

        ready = '{"queueDatas":[{"readQueueNums":8,"writeQueueNums":8}],"other":Set[]}'
        replies = [
            subprocess.TimeoutExpired("mqadmin", 25),
            result(1),
            result(0),
            result(0, "{}"),
            result(0, ready.replace('"readQueueNums":8', '"readQueueNums":1')),
            result(0, ready),
        ]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("bt_job.subprocess.run", side_effect=replies) as calls,
            patch("bt_job.time.sleep"),
        ):
            self.assertEqual(8, wait_topic(["docker", "compose"], Path(tmp))[0]["readQueueNums"])
            self.assertEqual(6, calls.call_count)
            self.assertIn("本次命令超时", (Path(tmp) / "topic-admin.log").read_text())


class ArchiveCopy(unittest.TestCase):
    def test_verify_log_payload_and_exit(self):
        from bt_archive import digest, verify_transfer

        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "exit.status").write_text("1\n")
            (folder / "task.log").write_text("broker not registered\n")
            wanted = {p.name: digest(p) for p in folder.iterdir()}
            receipt = verify_transfer(folder, wanted, "test-job")
            self.assertEqual((1, 2), (receipt["exit"], receipt["files"]))
            (folder / "task.log").write_text("")
            with self.assertRaisesRegex(ValueError, "task.log"):
                verify_transfer(folder, wanted, "test-job")
            (folder / "task.log").unlink()
            with self.assertRaisesRegex(ValueError, "清单"):
                verify_transfer(folder, wanted, "test-job")

    def test_early_build_failure_has_a_rebuildable_report(self):
        import json
        from bt_archive import digest, rebuild, verify_transfer

        with tempfile.TemporaryDirectory() as tmp:
            job = Path(tmp) / "early"
            job.mkdir()
            (job / "exit.status").write_text("75\n")
            (job / "task.log").write_text("source lock held\n")
            manifest = {p.name: digest(p) for p in job.iterdir()}
            (job / "archive-receipt.json").write_text(
                json.dumps(verify_transfer(job, manifest, "job-early"))
            )
            out = Path(tmp) / "out"
            rebuild(job, out)
            report = json.loads((out / "001-early.json").read_text())
            self.assertEqual(75, report["exit"])
            self.assertFalse(report["measurement"]["pass"])
            self.assertIsNone(report["business"]["pass"])
