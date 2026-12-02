"""通过小型双配对原始归档，复核 009-1 从请求时间线到跨轮验收的入口。"""

import hashlib
import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
import unittest

from report import review_pair, summarize


HERE = Path(__file__).resolve().parent
COMMIT = run_path(str(HERE.parents[1] / "scripts/eval/test_commit_review.py"))
SECOND = 1_000_000_000


def write(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj))


def trial(pair, name, ordinal, origin, *, driver="8-9", seed=123):
    directory = f"attempts/{ordinal:03d}-fixed-{name}-configured"
    attempt = pair / "report" / directory
    work = attempt / "report" / name
    diagnosis = name == "diagnosis"
    probes = {"grant": True, "pool_leases": True, "commit_details": diagnosis, "sql_details": False,
              "jvm_pauses": True}
    measurement = {"warmup_seconds": 90, "steady_seconds": 180, "warmup_low_rate_seconds": 45,
                   "warmup_claim_rate_ratio": .5, "pending_window_seconds": 30, "segment_seconds": 30}
    config = {"probes": probes, "load": {"claim_rate": 175, "redemption_rate": 10, "seed": seed},
              "measurement": measurement, "logical_sha256": "same-plan"}
    write(attempt / "input-plan.json", config)
    (attempt / "exit.status").write_text("0\n")
    write(work.parent / "environment.json", {"rounds": {name: config}, "jar_sha256": "jar",
          "agent_sha256": "agent", "cpu": {"driver": {"effective_cpus": driver}}})
    write(work.parent / "observed-services.json", {"cpu": {"containers": {
        f"vx06-test-{role}": {"effective_cpus": "4-7"} for role in ("mysql", "redis", "broker", "namesrv")}}})
    write(work / "app-config.json", {**config, "app": {"voucherx.observation.pool-commit-details": diagnosis},
                                     "cpu": {"effective_cpus": "4-7"}})
    write(work.parent / "collector" / name / "runtime.json", {"effective_cpus": "10-11"})
    write(work / "observed-config.json", {"grant_consumer_concurrency": 18})
    responses = [{"kind": "claim", "sent": True, "start_s": 90 + i / 175, "request_id": str(i)}
                 for i in range(200)]
    write(work / "responses.json", responses)
    write(work / "confirmation-pairs.json", {"paired_ms": {str(i): 300 if i in (1, 2) else 1 for i in range(200)}})
    sent = {"claim": len(responses), "redeem": 10}
    write(work / "steady-summary.json", {
        **config, "round": name, "start_at_epoch": str(origin // SECOND), "claim_rate": 175, "duration": 180,
        "consumer": 18, "db_accepted_of_sent": len(responses), "terminal_p99_ms": 1, "invalid": [], "failures": [],
        "planned": sent, "sent": sent, "generator_omissions": {}, "grant_tps": 175, "confirmed_grants": 200,
        "redemption_success": 1, "redemption_p99_ms": 10, "entry_p99_ms": 8, "drain_confirmed_upper_s": .1,
        "application_violations": {}, "pending_last_minus_first": 0, "service_cpu_s_per_1000_grants": 15,
        "cpu": {"service": {"average_pct": 66}},
    })
    # 事件的 P_S 时间轴固定，两个独立试次通过各自的时钟标记映到不同墙钟时刻。
    lease = COMMIT["lease"]((8, 20, 180), (9, 60, 181))
    lease["steadyStartNs"] = origin
    rows = lease["commitDetails"]["seconds"]["0"]["samples"]
    delta = origin - COMMIT["OFFSET"]
    for row in rows:
        row["startNs"] += delta
        row["endNs"] += delta
    lease["tails"] = {"0": [{"session": row["session"], "stage": row["stage"],
                             "commits": [[row["startNs"], row["endNs"]]]} for row in rows]}
    if not diagnosis:
        del lease["commitDetails"]
    write(work / "pool-leases.json", lease)
    write(work / "pool-lease-clock.json", {"steadyStartNs": origin})
    for file in ("jvm-pauses.log", "grant-diagnostics.jsonl", "mysql-waits.jsonl"):
        (work / file).touch()
    if diagnosis:
        event = COMMIT["event"]
        events = COMMIT["records"](event(1, 8, 22, 178), event(1, 9, 62, 180))
        events[0].update(run=attempt.name, round=name, grant_sql=False, wait_detail_min_ps=10**9)
        for marker in events[1:3]:
            marker["sent_ns"] += delta
            marker["received_ns"] += delta
        events[3].update(started_ns=origin + SECOND // 2, finished_ns=origin + SECOND // 2 + 20_000_000)
        (work / "mysql-commits.jsonl").write_text("\n".join(map(json.dumps, events)) + "\n")
    config_hash = hashlib.sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"template": name, "directory": directory, "exit_status": 0, "invalid": [], "failures": [],
            "business_passed": True, "logical_sha256": config["logical_sha256"],
            "configuration_sha256": config_hash, "observed_configuration_sha256": config_hash}


def build_pair(root, number, origin, *, diagnosis_driver="8-9", diagnosis_seed=123, exit_code=0):
    folder = root / f"pair-{number:02d}"
    order = ("reference", "diagnosis") if number == 1 else ("diagnosis", "reference")
    attempts = []
    for idx, name in enumerate(order, 1):
        opts = {"driver": diagnosis_driver, "seed": diagnosis_seed} if name == "diagnosis" else {}
        attempts.append(trial(folder, name, idx, origin if name == "diagnosis" else origin - SECOND, **opts))
    write(folder / "report/batch-summary.json", {"status": "completed", "stop_reason": None, "attempts": attempts})
    (folder / "exit.status").write_text(f"{exit_code}\n")
    return folder


class PairReportTests(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.origin = COMMIT["OFFSET"]

    def test_four_raw_trials_replicate_two_independent_windows(self):
        pairs = [review_pair(build_pair(self.root, n, self.origin + n * 400 * SECOND), n) for n in (1, 2)]
        for pair in pairs:
            self.assertTrue(pair["can_continue"], pair)
            evidence = pair["trials"]["diagnosis"]["diagnosis"]
            self.assertEqual(evidence["cluster_counts"]["eligible_paired_sessions"], [8, 9])
        result = summarize(pairs)
        self.assertTrue(result["evidence_replicated"])
        self.assertEqual(result["business_passed_trials"], 4)

    def test_distinct_order_does_not_turn_same_origin_into_replication(self):
        pairs = [review_pair(build_pair(self.root, n, self.origin), n) for n in (1, 2)]
        result = summarize(pairs)
        self.assertEqual(result["quality_pairs"], 2)
        self.assertEqual(result["distinct_diagnostic_trials"], 1)
        self.assertFalse(result["evidence_replicated"])

    def test_different_effective_driver_or_shared_setting_blocks_pair(self):
        for name, opts in [("driver", {"diagnosis_driver": "8"}), ("seed", {"diagnosis_seed": 124})]:
            with self.subTest(name=name):
                pair = review_pair(build_pair(self.root / name, 1, self.origin, **opts), 1)
                self.assertFalse(pair["can_continue"])

    def test_batch_summary_cannot_override_real_exit(self):
        folder = build_pair(self.root, 1, self.origin, exit_code=143)
        self.assertFalse(review_pair(folder, 1)["can_continue"])

    def test_worker_exit_and_frozen_input_are_independently_checked(self):
        folder = build_pair(self.root, 1, self.origin)
        attempts = sorted((folder / "report/attempts").iterdir())
        (attempts[0] / "exit.status").write_text("143\n")
        write(attempts[1] / "input-plan.json", {})
        pair = review_pair(folder, 1)
        self.assertFalse(pair["can_continue"])
        self.assertIn("worker_exit_mismatch", pair["trials"]["reference"]["review_errors"])
        self.assertIn("input_plan_mismatch", pair["trials"]["diagnosis"]["settings"]["invalid"])


if __name__ == "__main__":
    unittest.main()
