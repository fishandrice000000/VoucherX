"""用带原始文件摘要的小型双库归档检查离线统计和原件保护。"""

import contextlib
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from bt_statistics import main, input_sources, summarize
from test_bt_score import RawFixture, write


def receipt(root):
    root.mkdir(parents=True)
    RawFixture(root)
    (root / "report.json").write_text('{"stale": true}')
    (root / "exit.status").write_text("0\n")
    write(
        root / "sha256.json",
        {
            str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob("*")
            if p.is_file()
        },
    )


class StatisticsTest(unittest.TestCase):
    def test_rebuild_deduplicate_and_read_only(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            source = base / "bt-003" / "raw" / "bt-003-1" / "bt-003-smoke-01"
            receipt(source)
            paths = [base / "stats.json", base / "stats.md"]
            args = [str(base / "bt-003"), str(source), "--json", str(paths[0]), "--markdown", str(paths[1])]
            main(args)
            result = json.loads(paths[0].read_text())
            self.assertEqual(len(result["rounds"]), 1)
            row = result["rounds"][0]
            self.assertTrue(row["measurement"]["passed"])
            self.assertTrue(row["business"]["passed"])
            self.assertEqual(row["ledgerCounts"]["channelPayments"], 1)
            self.assertEqual(row["stages"]["formal"]["issuedNs"], 1)
            self.assertEqual(row["quantiles"]["latencyMs/entry/accepted"]["n"], 1)
            self.assertEqual(row["traffic"]["formal/purchase"]["sent"], 1)
            self.assertEqual(result["groups"][0]["businessPass"], 1)
            self.assertIn("逐场分位数", paths[1].read_text())
            self.assertEqual((source / "report.json").read_text(), '{"stale": true}')
            args[3] = str(source / "report.json")
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                main(args)
            self.assertEqual((source / "report.json").read_text(), '{"stale": true}')

    def test_campaign_retains_missing_and_demonstrates_tampering(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            source = base / "archive" / "bt-003-smoke-01"
            receipt(source)
            (source / "report.json").write_text("after collection")
            missing = base / "archive2"
            state = base / "state"
            state.mkdir()
            campaign = state / "campaign.json"
            write(
                campaign,
                {
                    "attempts": [
                        dict(status="retry-approved", archive=str(source.parent), attempt=1),
                        dict(status="blocked", partialArchive=str(missing), attempt=2),
                        dict(status="planned", attempt=3),
                    ]
                },
            )
            result = summarize(*input_sources([], campaign))
            self.assertEqual(len(result["attempts"]), 3)
            self.assertEqual(len(result["incomplete"]), 2)
            self.assertFalse(result["rounds"])
            self.assertIn("report.json", result["incomplete"][0]["error"])
            self.assertEqual(result["incomplete"][1]["attempt"]["attempt"], 2)
            self.assertFalse(missing.exists())


if __name__ == "__main__":
    unittest.main()
