"""验证压测配置在创建任何资源前能够逐轮解析。"""

from pathlib import Path
import tempfile
import unittest
from zipfile import ZipFile

from config import ADMISSION, DELIVERY, ORDINARY_MAX, RATE
from run import ROOT, arguments, planned_rows


class ConfigurationTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.jar = self.root / "app.jar"
        with ZipFile(self.jar, "w") as jar:
            jar.write(ROOT / "src/main/resources/application.properties", "BOOT-INF/classes/application.properties")
        self.output = self.root / "output"

    def parse(self, config=None, *flags):
        cli = ["--out", str(self.output), "--jar", str(self.jar), *flags]
        if config is not None:
            path = self.root / "trial.toml"
            path.write_text(config)
            cli += ["--config", str(path)]
        return arguments(cli)

    def test_old_cli_presets_and_round_constraints(self):
        experiment = self.parse(None, "--rate", "35", "--suite", "isolation", "--repeat", "1")
        shared = experiment.rounds["isolation-shared-1"].options.app
        dedicated = experiment.rounds["isolation-dedicated-1"].options.app
        self.assertEqual((shared[ORDINARY_MAX], dedicated[ORDINARY_MAX]), (12, 8))
        self.assertEqual(35, shared[RATE])
        self.assertEqual("250ms", shared[ADMISSION + "sample-delay"])
        self.assertEqual([("isolation-shared-1", "isolation-dedicated-1")], experiment.pairs["isolation"])

    def test_only_explicit_flags_override_toml_and_rounds_are_independent(self):
        document = (ROOT / "scripts/spec06/consumer-compare.toml").read_text()
        result = self.parse(document, "--claim-rate", "21")
        left, right = (trial.options for trial in result.rounds.values())
        self.assertEqual(5, left.seconds)
        self.assertEqual(21, left.claim_rate)
        self.assertEqual(100, left.effective_app[RATE])
        self.assertNotIn(RATE, left.app)
        self.assertEqual({DELIVERY + "consumer-concurrency"},
                         {key for key in left.app if left.app[key] != right.app[key]})
        self.assertEqual((4, 8), (left.app[DELIVERY + "consumer-concurrency"],
                                  right.app[DELIVERY + "consumer-concurrency"]))
        self.assertEqual(planned_rows(left, [1], "mixed", 4, "ordinary"),
                         planned_rows(right, [1], "mixed", 4, "ordinary"))

    def test_cli_rate_alias_overrides_round_and_uses_final_value_for_derivation(self):
        result = self.parse("""
version = 1
mode = "spec06"
[load]
rate = 32
[spec06]
suite = ["admission"]
repeat = 1
[[rounds]]
name = "admission-aimd-1"
[rounds.app]
"voucherx.claim.redis.tokens-per-second" = 42
""", "--rate", "75")
        settings = result.rounds["admission-aimd-1"].options.app
        self.assertEqual((75, 75), (settings[RATE], settings[ADMISSION + "maximum-rate"]))

    def test_invalid_plan_never_creates_output(self):
        cases = (
            ('[load]\nrate = 20\n[app]\n"voucherx.claim.redis.tokens-per-second" = 21', ""),
            ('[app]\n"voucherx.claim.redis.uri" = "redis://elsewhere"', ""),
            ('[app]\n"voucherx.claim.delivery.consumer-concurrncy" = 4', ""),
            ('[[rounds]]\nname = "a"\n[rounds.app]\n"voucherx.claim.delivery.consumer-concurrency" = true', ""),
            ('[fixtures]\nbuckets = 257', ""),
            ('[[rounds]]\nname = "a"', ""),
        )
        from contextlib import redirect_stderr
        from io import StringIO
        for contents, _ in cases:
            with self.subTest(contents=contents), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.parse('version = 1\nmode = "capacity"\n' + contents + '\n[[rounds]]\nname = "a"')
            self.assertFalse(self.output.exists())

    def test_isolation_conflicts_fail_in_preflight(self):
        from contextlib import redirect_stderr
        from io import StringIO
        common = 'version = 1\nmode = "spec06"\n[spec06]\nsuite = ["isolation"]\nrepeat = 1\n'
        for value in ('"voucherx.redemption.database.shared" = true',
                      '"spring.datasource.hikari.maximum-pool-size" = 7'):
            with self.subTest(value=value), redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
                self.parse(common + "[app]\n" + value)
            self.assertIn("isolation-", stderr.getvalue())
            self.assertFalse(self.output.exists())
