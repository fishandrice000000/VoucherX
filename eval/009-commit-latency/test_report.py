"""通过合成原始归档，复核 009-1 的证据、按需配对与执行回执。"""

import hashlib
import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from report import SUPPLEMENTAL_INPUTS, file_digest, main, parent_receipt, replay, review_pair, summarize


HERE = Path(__file__).resolve().parent
COMMIT = run_path(str(HERE.parents[1] / "scripts/eval/test_commit_review.py"))
SECOND = 1_000_000_000


def write(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj))


def trial(pair, name, ordinal, origin, *, driver="8-9", seed=123, experiment="009-1"):
    directory = f"attempts/{ordinal:03d}-fixed-{name}-configured"
    attempt = pair / "report" / directory
    work = attempt / "report" / name
    diagnosis = name == "diagnosis"
    commit_details = diagnosis or experiment == "009-2"
    probes = {"grant": True, "pool_leases": True, "commit_details": commit_details, "sql_details": False,
              "jvm_pauses": True}
    measurement = {"warmup_seconds": 90, "steady_seconds": 180, "warmup_low_rate_seconds": 45,
                   "warmup_claim_rate_ratio": .5, "pending_window_seconds": 30, "segment_seconds": 30}
    config = {"probes": probes, "load": {"claim_rate": 175, "redemption_rate": 10, "seed": seed},
              "measurement": measurement, "logical_sha256": "same-plan"}
    if experiment == "009-2":
        config["observation"] = {"group_commit_chain": True} if diagnosis else {}
    write(attempt / "input-plan.json", config)
    (attempt / "exit.status").write_text("0\n")
    write(work.parent / "environment.json", {"rounds": {name: config}, "jar_sha256": "jar",
          "agent_sha256": "agent", "cpu": {"driver": {"effective_cpus": driver}}})
    write(work.parent / "observed-services.json", {"cpu": {"containers": {
        f"vx06-test-{role}": {"effective_cpus": "4-7"} for role in ("mysql", "redis", "broker", "namesrv")}}})
    write(work / "app-config.json", {**config, "app": {"voucherx.observation.pool-commit-details": commit_details},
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
    if not commit_details:
        del lease["commitDetails"]
    write(work / "pool-leases.json", lease)
    write(work / "pool-lease-clock.json", {"steadyStartNs": origin})
    for file in ("jvm-pauses.log", "grant-diagnostics.jsonl", "mysql-waits.jsonl"):
        (work / file).touch()
    if commit_details:
        event = COMMIT["event"]
        events = COMMIT["records"](event(1, 8, 22, 178), event(1, 9, 62, 180))
        events[0].update(run=attempt.name, round=name, grant_sql=False, wait_detail_min_ps=10**9)
        if experiment == "009-2" and diagnosis:
            events[0]["group_commit_chain"] = True
        for marker in events[1:3]:
            marker["sent_ns"] += delta
            marker["received_ns"] += delta
        events[3].update(started_ns=origin + SECOND // 2, finished_ns=origin + SECOND // 2 + 20_000_000)
        (work / "mysql-commits.jsonl").write_text("\n".join(map(json.dumps, events)) + "\n")
    config_hash = hashlib.sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"template": name, "directory": directory, "exit_status": 0, "invalid": [], "failures": [],
            "business_passed": True, "logical_sha256": config["logical_sha256"],
            "configuration_sha256": config_hash, "observed_configuration_sha256": config_hash}


def build_pair(root, number, origin, *, diagnosis_driver="8-9", diagnosis_seed=123, exit_code=0, reproduced=True,
               experiment="009-1"):
    folder = root / f"pair-{number:02d}"
    order = ("reference", "diagnosis") if number % 2 else ("diagnosis", "reference")
    attempts = []
    for idx, name in enumerate(order, 1):
        opts = {"driver": diagnosis_driver, "seed": diagnosis_seed} if name == "diagnosis" else {}
        row = trial(folder, name, idx, origin if name == "diagnosis" else origin - SECOND, experiment=experiment, **opts)
        attempts.append(row)
        if name == "diagnosis" and not reproduced:
            path = folder / "report" / row["directory"] / "report" / name / "pool-leases.json"
            leases = json.loads(path.read_bytes())
            leases["tails"] = {}
            write(path, leases)
    write(folder / "report/batch-summary.json", {"status": "completed", "stop_reason": None, "attempts": attempts})
    (folder / "exit.status").write_text(f"{exit_code}\n")
    return folder


class PairReportTests(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.origin = COMMIT["OFFSET"]

    def test_one_valid_pair_supplies_evidence(self):
        pair = review_pair(build_pair(self.root, 1, self.origin), 1)
        self.assertEqual(pair["classification"], "sufficient")
        evidence = pair["trials"]["diagnosis"]["diagnosis"]
        self.assertEqual(evidence["cluster_counts"]["eligible_paired_sessions"], [8, 9])
        result = summarize([pair])
        self.assertEqual((result["decision"], result["first_sufficient_pair"], result["business_passed_trials"]),
                         ("sufficient", 1, 2))
        self.assertFalse(result["evidence_replicated"])

    def test_distinct_order_does_not_turn_same_origin_into_an_independent_trial(self):
        pairs = [review_pair(build_pair(self.root, n, self.origin, reproduced=n == 2), n) for n in (1, 2)]
        result = summarize(pairs)
        self.assertEqual(result["decision"], "invalid")
        self.assertIn("duplicate_diagnostic_trial", result["reasons"])

    def test_chain_decision_is_required_beyond_per_session_evidence(self):
        folder = build_pair(self.root, 1, self.origin, experiment="009-2")
        for decision in ("insufficient", "blind_spot", "sufficient"):
            chain = {"decision": decision, "reason": "chain-fixture"}
            with self.subTest(decision=decision), patch("chain_review.review_chain", return_value=chain) as review:
                result = review_pair(folder, 1, experiment="009-2")
                self.assertEqual(result["classification"], decision)
                self.assertTrue(result["trials"]["reference"]["diagnosis"]["evidence_sufficient"])
                self.assertEqual(result["trials"]["diagnosis"]["chain"], chain)
                self.assertEqual(summarize([result])["decision"], decision)
                review.assert_called_once()

    def test_report_checks_actual_chain_capture_switch(self):
        folder = build_pair(self.root, 1, self.origin, experiment="009-2")
        capture = next(folder.glob("report/attempts/*/report/reference/mysql-commits.jsonl"))
        records = capture.read_text().splitlines()
        setup = json.loads(records[0])
        setup["group_commit_chain"] = True
        records[0] = json.dumps(setup)
        capture.write_text("\n".join(records))
        with patch("chain_review.review_chain", return_value={"decision": "sufficient", "reason": "chain-fixture"}):
            result = review_pair(folder, 1, experiment="009-2")
        self.assertEqual(result["classification"], "invalid")
        self.assertIn("reference:group_commit_chain_capture_mismatch", result["reasons"])

    def test_replay_retains_fixed_blind_spot_and_validates_experiment_id(self):
        build_pair(self.root, 1, self.origin, experiment="009-2")
        schedule = {"experiment": "009-2", "max_pairs": 3, "pairs": [{"pair": n} for n in (1, 2, 3)]}
        job = {"experiment": "009-2", "max_pairs": 3, "started_pairs": 1, "status": "stopped",
               "stop_reason": "instrumentation_blind_spot", "pairs": [{"pair": 1, "started_at": 1}]}
        write(self.root / "schedule.json", schedule)
        write(self.root / "pairs.json", job)
        (self.root / "exit.status").write_text("1")
        with patch("chain_review.review_chain", return_value={"decision": "blind_spot", "reason": "no_objects"}):
            summary = replay(self.root)["summary"]
        self.assertEqual(summary["decision"], "blind_spot")
        self.assertIn("no_objects", summary["reasons"])
        self.assertEqual(summary["review_errors"], [])
        write(self.root / "pairs.json", {**job, "experiment": "009-1"})
        with self.assertRaisesRegex(ValueError, "实验编号"):
            replay(self.root)

    def test_cross_pair_plan_check_includes_insufficient_pairs(self):
        pairs = [review_pair(build_pair(self.root, n, self.origin + n * 400 * SECOND, reproduced=n == 2), n)
                 for n in (1, 2)]
        # 模拟两对共同输入漂移，每一对内部的参照与诊断仍一致。
        for arm in pairs[0]["trials"].values():
            arm["settings"]["jar_sha256"] = "older"
        result = summarize(pairs)
        self.assertEqual(result["decision"], "invalid")
        self.assertIn("cross_pair_mismatch:jar_sha256", result["reasons"])

    def archive(self, outcomes, *, legacy=False):
        limit = 2 if legacy else 3
        schedule = {"pairs": [{"pair": n} for n in range(1, limit + 1)]}
        entries = []
        for n, found in enumerate(outcomes, 1):
            build_pair(self.root, n, self.origin + n * 400 * SECOND, reproduced=found)
            entries.append({"pair": n, "started_at": n})
        status = "completed" if any(outcomes) else "exhausted"
        job = {"status": status, "pairs": entries}
        if not legacy:
            job.update(max_pairs=limit, started_pairs=len(outcomes),
                       stop_reason="evidence_sufficient" if any(outcomes) else "pair_limit_reached")
            schedule["max_pairs"] = limit
        write(self.root / "pairs.json", job)
        write(self.root / "schedule.json", schedule)
        (self.root / "exit.status").write_text("0" if any(outcomes) else "1")

    def test_verified_second_pair_signal_preserves_frozen_exit_and_requires_both_sidecars(self):
        archive = self.root / 'continued'
        parent = archive/'parents'/'first'
        parent.mkdir(parents=True)
        csum = hashlib.sha256(b'frozen').hexdigest()
        schedule = {'experiment':'009-2','max_pairs':3,'pairs':[{'pair':i,'config_sha256':csum} for i in (1,2,3)]}
        for folder in (parent, archive):
            write(folder/'schedule.json',schedule)
            write(folder/'artifacts.json',{'app':'hash'})
        first=build_pair(parent,1,self.origin,experiment='009-2')
        with patch('chain_review.review_chain',return_value={'decision':'blind_spot','reason':'lost'}):
            original=review_pair(first,1,experiment='009-2')
            write(first/'review.json',original)
            job={'experiment':'009-2','started_pairs':1,'max_pairs':3,'status':'stopped','stop_reason':'instrumentation_blind_spot',
                 'pairs':[{'pair':1,'started_at':1,'classification':'blind_spot','status':'reviewed','reason':original['reason']}],
                 'summary':{'decision':'blind_spot'}}
            write(parent/'pairs.json',job)
            (parent/'exit.status').write_text('1')
            resume=parent_receipt(parent,'switch collector',replay(parent))
        two=build_pair(archive,2,self.origin+400*SECOND,experiment='009-2')
        (two/'input.toml').write_bytes(b'frozen')
        three=archive/'pair-03'
        three.mkdir()
        (three/'input.toml').write_bytes(b'frozen')
        with patch('chain_review.review_chain',return_value={'decision':'insufficient','reason':'missing_file'}):
            frozen=review_pair(two,2,experiment='009-2')
        write(two/'review.json',frozen)
        batch=json.loads((two/'report/batch-summary.json').read_bytes())
        job={'experiment':'009-2','max_pairs':3,'started_pairs':2,'status':'stopped','stop_reason':'SystemExit: 143',
             'summary':{'decision':'insufficient'},'resume_from':resume,'finished_at':12.1,
             'pairs':[{'pair':2,'status':'reviewed','classification':'insufficient','started_at':7,'finished_at':10,
                       'reason':frozen['reason'],'review':'pair-02/review.json','exit_status':0,'batch_status':'completed',
                       'trials':batch['attempts']},{'pair':3,'status':'stopped','reason':'SystemExit: 143'}]}
        write(archive/'pairs.json',job)
        (archive/'exit.status').write_text('147')
        (archive/'boot.id').write_text('boot')
        (archive/'task.log').write_text('a'*40+'\n## main\npid 100\nWSL time sync paused for evaluation\nWSL time sync after evaluation: active\n')
        work=two/'report'/frozen['trials']['diagnosis']['directory']
        for name in SUPPLEMENTAL_INPUTS:
            (work/name).write_bytes(name.encode())
        observer='Held before third pair, all current tests completed'
        script=archive/'supplemental-observer.py'
        script.write_text(f"p='/tmp/results/continued'\npid=109\nos.kill(pid, signal.SIGSTOP)\nprint('{observer}')\n")
        receipt={'schema':2,'job':'continued','source_commit':'a'*40,'boot_id':'boot','reason':'supplemental_evidence_sufficient',
                 'action':'SIGSTOP','orchestrator_pid':109,'recorded_after_exit_epoch_ns':13*SECOND,
                 'outer_exit':147,'orchestrator_exit':143,'observer_stdout':observer,'observer_script_sha256':file_digest(script),
                 'started_pairs':2,'completed_pair':2,'next_pair':3,'next_started':False,'pair_review_sha256':file_digest(two/'review.json'),
                 'diagnostic_inputs_sha256':{name:file_digest(work/name) for name in SUPPLEMENTAL_INPUTS}}
        body={'decision':'sufficient','evidence_sufficient':True,'lost':0,'sidecars':{'directories':2,'inotify':15},
              'chains':[{'redo_renames':{'verified':True,'paired_rename_count':4,'verified_recycled_inode_count':2},
                         'operations':[{'identity':{'kind':'ext4_directory_brackets_inode'}}]}]}
        write(archive/'supplemental-chain.json',{'decision':'sufficient','redo':body})
        receipt['supplemental_chain_sha256']=file_digest(archive/'supplemental-chain.json')
        write(archive/'supplemental-stop.json',receipt)
        def analysis(work, window, diagnostic):
            if 'parents' in work.parts:
                return {'decision':'blind_spot','reason':'lost'}
            return {'decision':'sufficient','reason':'named-files','redo':body}
        with patch('chain_review.review_chain',side_effect=analysis):
            summary=replay(archive)['summary']
            self.assertEqual((summary['decision'],summary['job_exit_status'],summary['review_errors']),('sufficient',147,[]))
            self.assertTrue(summary['supplemental_evidence'])
            self.assertEqual(summary['supplemental_stop']['frozen_pair_classification'],'insufficient')
            body['chains'][0]['redo_renames']['verified']=False
            self.assertEqual(replay(archive)['summary']['decision'],'invalid')
            body['chains'][0]['redo_renames']['verified']=True
            (work/SUPPLEMENTAL_INPUTS[0]).write_bytes(b'changed')
            self.assertIn('SHA256',str(replay(archive)['summary']['review_errors']))
            (work/SUPPLEMENTAL_INPUTS[0]).write_bytes(SUPPLEMENTAL_INPUTS[0].encode())
            (archive/'exit.status').write_text('143')
            self.assertEqual(replay(archive)['summary']['decision'],'invalid')
            (archive/'exit.status').write_text('147')
            (three/'report').mkdir()
            self.assertTrue(replay(archive)['summary']['review_errors'])

    def test_early_success_ignores_unused_inputs(self):
        self.archive([True])
        for number in (2, 3):
            write(self.root / f"pair-{number:02d}/input.toml", "")
        doc = replay(self.root)
        self.assertEqual(doc["summary"]["started_pairs"], 1)
        self.assertEqual(doc["summary"]["review_errors"], [])
        self.assertEqual(main([str(self.root), "--out", str(self.root / "replay.json")]), 0)

    def test_second_then_third_decisions_and_exhaustion(self):
        for outcomes, decision in (([False, True], "sufficient"), ([False, False, True], "sufficient"),
                                   ([False, False, False], "insufficient")):
            with self.subTest(outcomes=outcomes), TemporaryDirectory() as directory:
                self.root = Path(directory)
                self.archive(outcomes)
                doc = replay(self.root)
                self.assertEqual(doc["summary"]["decision"], decision)
                self.assertEqual(doc["summary"]["review_errors"], [])
                self.assertEqual(doc["summary"]["reviewed_trials"], len(outcomes) * 2)
                self.assertIn("target_not_reproduced", doc["pairs"][0]["reasons"])
                self.assertEqual(main([str(self.root), "--out", str(self.root / "replay.json")]),
                                 0 if any(outcomes) else 1)

    def test_run_after_sufficient_pair_is_flagged(self):
        self.archive([True, True])
        data = replay(self.root)["summary"]
        self.assertEqual(data["decision"], "invalid")
        self.assertIn("pair_started_after_stop", data["reasons"])

    def test_abnormal_extra_started_pair_is_detected_without_batch_receipt(self):
        self.archive([True])
        (self.root / "pair-04/report").mkdir(parents=True)
        data = replay(self.root)["summary"]
        self.assertIn("unexpected_pair:pair-04", data["review_errors"])
        self.assertEqual(main([str(self.root), "--out", str(self.root / "replay.json")]), 1)

    def test_legacy_two_pair_archive_keeps_original_replication_result(self):
        self.archive([True, True], legacy=True)
        data = replay(self.root)["summary"]
        self.assertEqual(data["policy"], "fixed_two_pairs")
        self.assertEqual(data["decision"], "sufficient")
        self.assertTrue(data["evidence_replicated"])
        self.assertEqual(data["review_errors"], [])

    def test_different_effective_driver_or_shared_setting_blocks_pair(self):
        for name, opts in [("driver", {"diagnosis_driver": "8"}), ("seed", {"diagnosis_seed": 124})]:
            with self.subTest(name=name):
                pair = review_pair(build_pair(self.root / name, 1, self.origin, **opts), 1)
                self.assertEqual(pair["classification"], "invalid")

    def test_batch_summary_cannot_override_real_exit(self):
        folder = build_pair(self.root, 1, self.origin, exit_code=143)
        self.assertEqual(review_pair(folder, 1)["classification"], "invalid")

    def test_worker_exit_and_frozen_input_are_independently_checked(self):
        folder = build_pair(self.root, 1, self.origin)
        attempts = sorted((folder / "report/attempts").iterdir())
        (attempts[0] / "exit.status").write_text("143\n")
        write(attempts[1] / "input-plan.json", {})
        pair = review_pair(folder, 1)
        self.assertEqual(pair["classification"], "invalid")
        self.assertIn("worker_exit_mismatch", pair["trials"]["reference"]["review_errors"])
        self.assertIn("input_plan_mismatch", pair["trials"]["diagnosis"]["settings"]["invalid"])


if __name__ == "__main__":
    unittest.main()
