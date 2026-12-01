"""离线验证场景选择不会丢失批次规则，也不因列出清单启动服务。"""

from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from run import arguments
from scenario_selection import catalog, select_scenarios


class ScenarioSelectionTest(unittest.TestCase):
    def document(self):
        return {"version": 1, "mode": "capacity", "measurement": {},
                "rounds": [{"name": name, "scenario": {"description": name}}
                           for name in ("heavy", "opening", "repeated")],
                "batch": {"sequence": ["opening", "repeated", "repeated", "opening"],
                          "repeat": 5, "cooldown_seconds": 60, "retry_invalid_total": 2}}

    def test_selection_preserves_order_repeat_cooldown_and_retry_budget(self):
        document = self.document()
        chosen = select_scenarios(document, ["repeated"])
        self.assertEqual(chosen["batch"], {**document["batch"], "sequence": ["repeated", "repeated"]})
        self.assertEqual(["repeated"], [row["name"] for row in chosen["rounds"]])
        self.assertEqual(3, len(document["rounds"]))
        self.assertEqual(["heavy"], select_scenarios(document, ["heavy"])["batch"]["sequence"])

    def test_all_includes_explicit_only_historical_reference(self):
        result = select_scenarios(self.document(), all_scenarios=True)
        self.assertEqual(result["batch"]["sequence"], ["opening", "repeated", "repeated", "opening", "heavy"])
        self.assertFalse(catalog(self.document())[0]["selected_by_default"])

    def test_unknown_duplicate_and_cpu_search_are_rejected(self):
        for names in (["missing"], ["opening", "opening"]):
            with self.assertRaises(ValueError):
                select_scenarios(self.document(), names)
        document = self.document()
        document["batch"]["strategy"] = "cpu_band"
        with self.assertRaises(ValueError):
            select_scenarios(document, ["opening"])

    def test_listing_requires_neither_jar_nor_output(self):
        with tempfile.TemporaryDirectory() as folder:
            config = Path(folder) / "scenarios.toml"
            config.write_text('version = 1\nmode = "capacity"\n[[rounds]]\nname = "opening"\n')
            with patch("run.configure", side_effect=AssertionError("listing must not configure runtime")):
                result = arguments(["--config", str(config), "--list-scenarios"])
            self.assertEqual(result.scenario_catalog[0]["name"], "opening")
            self.assertEqual([config], list(Path(folder).iterdir()))

    def test_cli_selection_reaches_configuration_with_batch_intact(self):
        document = self.document()
        with patch("config.parse_document", return_value=(document, "digest")), patch(
                "run.configure", return_value=SimpleNamespace()) as configure:
            result = arguments(["--config", "/tmp/scenarios.toml", "--out", "/tmp/unused",
                                "--scenario", "opening", "--repeat", "5", "--dry-run"])
            selected = configure.call_args.kwargs["document_override"]
            self.assertEqual(["opening", "opening"], selected["batch"]["sequence"])
            self.assertEqual(60, selected["batch"]["cooldown_seconds"])
            self.assertEqual(5, configure.call_args.args[0]["repeat"])
            self.assertTrue(result.dry_run)

    def test_execution_still_requires_output(self):
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            arguments([])


if __name__ == "__main__":
    unittest.main()
