"""验证压测配置在创建任何资源前能够逐轮解析。"""

from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from config import ADMISSION, DELIVERY, ORDINARY_MAX, RATE
from run import ROOT, arguments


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
        with patch("experiment.shutil.which", return_value=None):
            experiment = self.parse(None, "--rate", "35", "--suite", "isolation", "--repeat", "1")
        self.assertIsNone(experiment.cpu)
        shared = experiment.rounds["isolation-shared-1"].options.app
        dedicated = experiment.rounds["isolation-dedicated-1"].options.app
        self.assertEqual((shared[ORDINARY_MAX], dedicated[ORDINARY_MAX]), (12, 8))
        self.assertEqual(35, shared[RATE])
        self.assertEqual("250ms", shared[ADMISSION + "sample-delay"])
        self.assertEqual([("isolation-shared-1", "isolation-dedicated-1")], experiment.pairs["isolation"])

    def test_capacity_round_rename_keeps_the_load_and_logical_plan(self):
        document = """
version = 1
mode = "capacity"
[load]
seconds = 5
claim_rate = 50
redemption_rate = 20
[[rounds]]
name = "ordinary"
"""
        original = self.parse(document).rounds["ordinary"].options
        renamed = self.parse(document.replace("ordinary", "restart-mixed")).rounds["restart-mixed"].options
        self.assertEqual((5, 50, 20), (renamed.seconds, renamed.claim_rate, renamed.redemption_rate))
        self.assertEqual(original.load, renamed.load)
        self.assertEqual(original.workload.logical_sha256, renamed.workload.logical_sha256)

    def test_spec06_mixed_restart_keeps_its_preset(self):
        result = self.parse(None, "--suite", "restart", "--seconds", "5", "--claim-rate", "50",
                            "--redemption-rate", "20", "--burst-rate", "25")
        mixed = result.rounds["restart-mixed"].options
        baseline = result.rounds["baseline-grant"].options
        self.assertEqual((8, 24, 12), (mixed.seconds, mixed.claim_rate, mixed.redemption_rate))
        self.assertEqual((5, 50, 20), (baseline.seconds, baseline.claim_rate, baseline.redemption_rate))

    def test_single_bucket_conflicts_fail_before_creating_output(self):
        document = """
version = 1
mode = "spec06"
[spec06]
suite = ["buckets"]
repeat = 1
[fixtures]
buckets = 4
[[rounds]]
name = "buckets-one-1"
[rounds.fixtures]
buckets = 4
"""
        with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
            self.parse(document, "--buckets", "6")
        self.assertIn("buckets-one-1.fixtures.buckets = 4 与场景固定桶数 1 冲突", stderr.getvalue())
        self.assertFalse(self.output.exists())

        matching = document.removesuffix("buckets = 4\n") + "buckets = 1\n"
        for config, expected_multi in ((matching, 4), (None, 6)):
            with self.subTest(configured=config is not None):
                flags = () if config else ("--suite", "buckets", "--repeat", "1", "--buckets", "6")
                rounds = self.parse(config, *flags).rounds
                self.assertEqual(1, rounds["buckets-one-1"].options.buckets)
                self.assertEqual(expected_multi, rounds["buckets-multi-1"].options.buckets)

    def test_only_explicit_flags_override_toml_and_rounds_are_independent(self):
        document = (ROOT / "scripts/eval/consumer-compare.toml").read_text()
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
        self.assertEqual(left.workload, right.workload)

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

    def test_filter_rebuild_round_overrides_packaged_defaults(self):
        result = self.parse("""
version = 1
mode = "capacity"
[app]
"voucherx.claim.filter-rebuild.request-page-size" = 64
[[rounds]]
name = "standard"
[[rounds]]
name = "small"
[rounds.app]
"voucherx.claim.filter-rebuild.wait-timeout" = "3s"
"voucherx.claim.filter-rebuild.retry-interval" = "25ms"
"voucherx.claim.filter-rebuild.lease-duration" = "30s"
"voucherx.claim.filter-rebuild.request-page-size" = 32
"voucherx.claim.filter-rebuild.active-scan-count" = 7
"voucherx.claim.filter-rebuild.binding-page-size" = 1
""")
        keys = ("wait-timeout", "retry-interval", "lease-duration", "request-page-size",
                "active-scan-count", "binding-page-size")
        for name, expected in (("standard", ["2s", "100ms", "10s", 64, 256, 128]),
                               ("small", ["3s", "25ms", "30s", 32, 7, 1])):
            settings = result.rounds[name].options.effective_app
            self.assertEqual(expected, [settings["voucherx.claim.filter-rebuild." + key] for key in keys])

    def test_invalid_plan_never_creates_output(self):
        cases = (
            ('[load]\nrate = 20\n[app]\n"voucherx.claim.redis.tokens-per-second" = 21', ""),
            ('[app]\n"voucherx.claim.redis.uri" = "redis://elsewhere"', ""),
            ('[app]\n"voucherx.claim.filter-rebuild.lease-duration" = "999us"', ""),
            ('[app]\n"voucherx.claim.delivery.consumer-concurrncy" = 4', ""),
            ('[[rounds]]\nname = "a"\n[rounds.app]\n"voucherx.claim.delivery.consumer-concurrency" = true', ""),
            ('[fixtures]\nbuckets = 257', ""),
            ('[[rounds]]\nname = "a"', ""),
        )
        for contents, _ in cases:
            with self.subTest(contents=contents), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.parse('version = 1\nmode = "capacity"\n' + contents + '\n[[rounds]]\nname = "a"')
            self.assertFalse(self.output.exists())

    def test_isolation_conflicts_fail_in_preflight(self):
        common = 'version = 1\nmode = "spec06"\n[spec06]\nsuite = ["isolation"]\nrepeat = 1\n'
        for value in ('"voucherx.redemption.database.shared" = true',
                      '"spring.datasource.hikari.maximum-pool-size" = 7'):
            with self.subTest(value=value), redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
                self.parse(common + "[app]\n" + value)
            self.assertIn("isolation-", stderr.getvalue())
            self.assertFalse(self.output.exists())

    def test_hot_activity_replay_and_fixtures_are_reproducible(self):
        document = """
version = 1
mode = "capacity"
[load]
seconds = 2
claim_rate = 20
redemption_rate = 3
replay_share = 0.25
[fixtures]
activity_count = 3
hot_activity_share = 0.8
user_distribution = "round-robin"
claim_users = 32
max_users = 38
buckets = 1
quantity_per_activity = 1
[[rounds]]
name = "first"
[[rounds]]
name = "second"
"""
        result = self.parse(document)
        left, right = (trial.options.workload for trial in result.rounds.values())
        self.assertEqual(left, right)
        self.assertEqual((32, 6, 1), (left.claim_users, left.redemption_coupons, left.quantity_per_activity))
        originals = {}
        replays = 0
        for row in left.rows:
            if row["kind"] == "claim":
                identity = (row["user"], row["activity"], row["request_id"])
                if row["planned_replay"]:
                    self.assertEqual(originals[row["logical_request"]], identity)
                    replays += 1
                else:
                    originals[row["logical_request"]] = identity
        self.assertEqual((30, 24, 10), (len(originals), sum(v[1] == 1 for v in originals.values()), replays))
        with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
            self.parse(document.replace("max_users = 38", "max_users = 37"))
        self.assertIn("需要 38 个账号", stderr.getvalue())
        self.assertFalse(self.output.exists())

    def test_large_fixture_plan_can_reuse_users_with_distinct_request_ids(self):
        result = self.parse("""
version = 1
mode = "capacity"
[load]
kind = "claim"
seconds = 1
claim_rate = 9
[fixtures]
user_distribution = "round-robin"
claim_users = 1105
max_users = 1105
[[rounds]]
name = "large"
[[rounds]]
name = "repeated-users"
[rounds.fixtures]
claim_users = 2
""")
        large, small = (trial.options.workload for trial in result.rounds.values())
        self.assertEqual(1105, large.claim_users)
        self.assertEqual(2, len({row["user"] for row in small.rows}))
        self.assertEqual(9, len({row["request_id"] for row in small.rows}))
        self.assertFalse(any(row["planned_replay"] for row in small.rows))

    def test_environment_and_observation_are_resolved_per_round(self):
        document = """
version = 1
mode = "capacity"

[environment.jvm]
heap_initial_mib = 192
heap_max_mib = 384
active_processors = 3
[environment.redis]
appendonly = true
rdb_save = [[60, 10]]
[environment.rocketmq]
read_queues = 5
write_queues = 4
[observation]
sample_interval_ms = 125
[thresholds]
grant_rate_min = 20
[[rounds]]
name = "first"
[rounds.app]
"voucherx.claim.admission.sample-validity" = "3s"
[rounds.environment.rocketmq]
write_queues = 2
[rounds.thresholds]
grant_rate_min = 21
[[rounds]]
name = "second"
"""
        result = self.parse(document)
        first, second = (trial.options for trial in result.rounds.values())
        self.assertEqual(3, first.observation["admission_sample_validity_seconds"])
        self.assertEqual(5, second.observation["admission_sample_validity_seconds"])
        self.assertEqual((2, 4), (first.environment["rocketmq"]["write_queues"], second.environment["rocketmq"]["write_queues"]))
        self.assertEqual((21, 20), (first.thresholds["grant_rate_min"], second.thresholds["grant_rate_min"]))
        self.assertEqual([[60, 10]], result.redis["rdb_save"])
        self.assertEqual(first.environment["redis"], second.environment["redis"])

    def test_resource_scope_and_environment_validation_precede_output(self):
        base = 'version = 1\nmode = "capacity"\n[[rounds]]\nname = "first"\n'
        for settings in ('[rounds.environment.redis]\nappendonly=true',
                         '[environment.jvm]\nheap_initial_mib=1024',
                         '[environment.otel]\nendpoint="http://user:secret@localhost"',
                         '[environment.otel]\nheaders="direct-secret"',
                         '[environment.otel]\nsampler="traceidratio"\nsampler_arg=1.5',
                         '[thresholds]\nredemption_success_min=1.1',
                         '[environment.rocketmq]\nread_queues=4\nwrite_queues=5'):
            with self.subTest(settings=settings), redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
                self.parse(base + settings)
            self.assertFalse(self.output.exists())
            self.assertNotIn("secret", stderr.getvalue())

    def test_cpu_lists_are_validated_against_caller_affinity(self):
        base = 'version = 1\nmode = "capacity"\n[environment.cpu]\n'
        round_def = '\n[[rounds]]\nname = "first"\n'
        valid = 'service_cpus = "4, 6-7"\ndriver_cpus = "8-9"'
        with (patch("experiment.os.sched_getaffinity", return_value={4, 6, 7, 8, 9}),
              patch("experiment.shutil.which", return_value="/usr/bin/taskset")):
            cpu = self.parse(base + valid + round_def).cpu
            self.assertEqual({4, 6, 7}, cpu.service)
            self.assertEqual({8, 9}, cpu.driver)
            self.assertEqual("4, 6-7", cpu.requested["service_cpus"])

            for replacement, message in (("7-6", "反向"), ("4,,7", "非法"), ("", "非空"),
                                         ("4-6", "有效 CPU 掩码"), ("4,8", "重叠"),
                                         ("4-999999999999", "有效 CPU 掩码")):
                with (self.subTest(replacement=replacement), redirect_stderr(StringIO()) as stderr,
                      self.assertRaises(SystemExit)):
                    self.parse(base + valid.replace("4, 6-7", replacement) + round_def)
                self.assertIn(message, stderr.getvalue())
                self.assertFalse(self.output.exists())

            with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
                self.parse(base + valid + round_def + '[rounds.environment.cpu]\nservice_cpus = "4"')
            self.assertIn("first.environment 含未知字段 cpu", stderr.getvalue())

            with (patch("experiment.shutil.which", return_value=None), redirect_stderr(StringIO()) as stderr,
                  self.assertRaises(SystemExit)):
                self.parse(base + valid + round_def)
            self.assertIn("需要可执行的 taskset", stderr.getvalue())
