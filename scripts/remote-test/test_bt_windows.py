"""验证收尾只接受同场回执，并等待任务触发后的离线证据。"""

import contextlib
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from bt_windows import wait_hibernate


class HibernateReceiptTest(unittest.TestCase):
    def test_only_matching_task_and_two_consecutive_disconnects(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "receipt.json"
            due = datetime.now().astimezone().isoformat()
            entry = {"name": "another-task", "next": due}
            p.write_text(json.dumps({"hibernate": entry}))
            with self.assertRaises(ValueError):
                wait_hibernate("2026-12-09T07:00+08:00", p)
            entry["name"] = "BeThere-20261209-0700-Hibernate-after"
            p.write_text(json.dumps({"hibernate": entry}))
            sequence = [ConnectionRefusedError(), contextlib.nullcontext(), TimeoutError(), TimeoutError()]
            with patch("bt_windows.time.sleep"), patch(
                "bt_windows.subprocess.check_output", return_value="hostname 127.0.0.1\nport 22\n"
            ), patch("bt_windows.socket.create_connection", side_effect=sequence) as attempts:
                self.assertEqual(entry["name"], wait_hibernate("2026-12-09T07:00+08:00", p)["task"])
                self.assertEqual(4, attempts.call_count)
