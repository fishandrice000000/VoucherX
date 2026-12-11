import copy
from collections import Counter
from itertools import islice
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bt_capacity_score import (audit, audit_admission_control, check_dispatch_schedule, experiment_b_rejections,
                               growth, window_metrics)
from bt_capacity_sequence import next_experiment_b, next_trial
from bt_plan import (EXPERIMENT_B_AIMD_240, EXPERIMENT_B_LONG, FAST_RUN_PROFILE, accounts, arrivals, capacity_trial,
                     experiment_b_trial, trial_config, validate_capacity_trial)
from bt_score import NS
from bt_score_environment import expected_settings
from bt_score_sampling import capacity_samples, coverage


class PlanTest(unittest.TestCase):
    def test_experiment_b_reuses_exact_arrivals_and_preserves_historical_limits(self):
        fixed, aimd = experiment_b_trial("fixed", 37), experiment_b_trial("aimd", 38)
        self.assertEqual((180, 200), (fixed["capacity"]["limit"], aimd["capacity"]["limit"]))
        self.assertEqual(accounts(fixed), accounts(aimd))
        self.assertEqual(fixed["seed"], 131701)
        self.assertEqual(fixed["runProfile"], FAST_RUN_PROFILE)
        counts = Counter()
        starts = {}
        for left, right in zip(arrivals(fixed), arrivals(aimd), strict=True):
            self.assertEqual(left, right)
            at = left["offsetUs"]
            period = (at // 1_000_000)
            counts[left["action"], period] += 1
            starts.setdefault((left["action"], period), at)
        for start, end, rate in ((-90, -45, 90), (-45, 0, 135), (0, 30, 130), (30, 120, 250),
                                 (120, 180, 220), (180, 240, 70)):
            for second in range(start, end):
                self.assertEqual(rate, counts["purchase", second])
                self.assertEqual(10, counts["gate", second])
                self.assertEqual(second * 1_000_000, starts["purchase", second])
        self.assertEqual(39_600, sum(counts["purchase", i] for i in range(180)))
        self.assertEqual(3_300, sum(counts["gate", i] for i in range(-90, 240)))
        self.assertEqual(200, expected_settings(aimd)["bethere.admission.maximum-rate"])
        self.assertEqual(180, expected_settings(fixed)["bethere.admission.fixed-rate"])
        legacy = expected_settings(trial_config("bt-002", 1))
        self.assertEqual((210, 300), (legacy["bethere.admission.fixed-rate"], legacy["bethere.admission.maximum-rate"]))
        aimd["capacity"]["purchaseSegments"][1][0] += 1
        with self.assertRaises(ValueError):
            validate_capacity_trial(aimd)

    def test_experiment_b_aimd_240_reuses_inputs_and_preserves_old_scoring_configuration(self):
        old = experiment_b_trial("aimd", 40)
        followup = experiment_b_trial("aimd", 41, admission_profile=EXPERIMENT_B_AIMD_240)
        validate_capacity_trial(followup)
        self.assertEqual(old["app"], followup["app"])
        self.assertEqual(accounts(old), accounts(followup))
        for previous, current in zip(arrivals(old), arrivals(followup), strict=True):
            self.assertEqual(previous, current)
        before, after = expected_settings(old), expected_settings(followup)
        self.assertEqual({
            "bethere.admission.maximum-rate": (200, 240),
            "bethere.admission.increase-step": (10, 20),
            "bethere.admission.decrease-factor": (0.75, 0.70),
        }, {key: (value, after[key]) for key, value in before.items() if value != after[key]})
        with self.assertRaises(ValueError):
            validate_capacity_trial(dict(old, capacity=dict(old["capacity"], admissionProfile=EXPERIMENT_B_AIMD_240)))
        with self.assertRaises(ValueError):
            experiment_b_trial("fixed", 41, admission_profile=EXPERIMENT_B_AIMD_240)

    def test_reference_reuses_all_legacy_arrivals_and_accounts(self):
        baseline = capacity_trial("reference", 150, 1)
        legacy = trial_config("bt-002", 1, three_quarter_purchase=True)
        counts = Counter()
        for left, right in zip(arrivals(baseline), arrivals(legacy), strict=True):
            self.assertEqual(left, right)
            counts[left["phase"], left["action"]] += 1
        self.assertEqual([5063, 29267, 4500], [counts[p, "purchase"] for p in ("warmup", "formal", "valley")])
        self.assertEqual(accounts(legacy), accounts(baseline))

    def test_long_experiment_b_freezes_both_random_inputs_and_token_reference(self):
        for seed, first_rates, expected_accepted in (
            (131701, [160, 120, 200, 180, 140, 100], 49923),
            (131702, [200, 100, 160, 120, 180, 140], 49914),
        ):
            fixed = experiment_b_trial("fixed", 42, admission_profile=EXPERIMENT_B_LONG, seed=seed)
            aimd = experiment_b_trial("aimd", 45, admission_profile=EXPERIMENT_B_LONG, seed=seed)
            self.assertEqual(accounts(fixed), accounts(aimd))
            self.assertEqual(first_rates, [row[2] for row in fixed["capacity"]["purchaseSegments"][2:8]])
            counts = Counter()
            credit, last, accepted = 50000, 0, 0
            for left, right in zip(arrivals(fixed), arrivals(aimd), strict=True):
                self.assertEqual(left, right)
                phase, action, offset = (left[key] for key in ("phase", "action", "offsetUs"))
                counts[phase, action] += 1
                if phase == "formal" and action == "purchase":
                    ms = offset // 1000
                    credit = min(50000, credit + (ms - last) * 180)
                    if credit >= 1000:
                        accepted += 1
                        credit -= 1000
                    last = ms
            self.assertEqual((12600, 55800, 4800), tuple(counts[p, "purchase"] for p in ("warmup", "formal", "valley")))
            self.assertEqual(4500, sum(count for (_, action), count in counts.items() if action == "gate"))
            self.assertEqual(expected_accepted, accepted)
            self.assertEqual(50, expected_settings(aimd)["bethere.admission.token-capacity"])
            self.assertEqual("PT0.25S", expected_settings(fixed)["bethere.admission.sample-delay"])

    def test_open_loop_uses_rational_times_and_separate_accounts(self):
        # 0.75 × 150 = 112.5/s，第二段 45 秒为 5063 个小于边界的有理时点。
        t = capacity_trial("coarse", 150, 3)
        purchase = [r for r in arrivals(t) if r["action"] == "purchase"]
        counts = Counter(r["phase"] for r in purchase)
        self.assertEqual({"warmup": 8438, "formal": 27000, "valley": 3600}, counts)
        offsets = [r["offsetUs"] for r in purchase]
        self.assertEqual([-90_000_000, -89_986_667], offsets[:2])
        self.assertEqual([-45_000_000, -44_991_112], offsets[3375:3377])
        self.assertEqual([0, 6666, 13333], offsets[8438:8441])
        self.assertEqual(len(purchase), len({r["requestId"] for r in purchase}))
        self.assertEqual(accounts(t), sorted({r["accountId"] for r in arrivals(t)} | set(accounts(t)[-80:])))
        retry = capacity_trial("coarse", 150, 4)
        self.assertTrue(set(accounts(t)).isdisjoint(accounts(retry)))
        self.assertNotEqual(next(arrivals(retry))["requestId"], purchase[0]["requestId"])

    def test_largest_stock_budget_and_working_rate(self):
        t = capacity_trial("stable", 300, 8)
        self.assertEqual((90, 300, 60), tuple(t["load"][k] for k in ("warmupSeconds", "formalSeconds", "valleySeconds")))
        c = Counter(r["phase"] for r in arrivals(t) if r["action"] == "purchase")
        self.assertEqual(97200, c["formal"] + c["valley"])
        normal = capacity_trial("normal", 230, 9, 290)
        overload = capacity_trial("overload", 435, 10, 290)
        self.assertEqual((500, 230), (normal["capacity"]["limit"], overload["capacity"]["limit"]))
        self.assertEqual((20, 30, 10), tuple(capacity_trial("calibration", 300, 2)["load"][k]
                                             for k in ("warmupSeconds", "formalSeconds", "valleySeconds")))

    def test_refuses_bad_stage_rate_or_mutated_fixture_before_any_row(self):
        for args in (("unknown", 150, 1), ("coarse", 151, 1), ("fine", True, 1), ("stable", 300, 0),
                     ("overload", 400, 1, 280), ("normal", 225, 1, 280), ("reference", 150, 1, 150)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                capacity_trial(*args)
        t = capacity_trial("fine", 160, 4)
        for root, name, value in (("capacity", "version", True), ("load", "pollMs", 1000),
                                  ("fixtures", "buckets", 64), ("app", "bethere.admission.protection-limit", "900")):
            changed = copy.deepcopy(t)
            changed[root][name] = value
            with self.subTest(name=name), self.assertRaises(ValueError):
                validate_capacity_trial(changed)
            with self.assertRaises(ValueError):
                list(islice(arrivals(changed), 1))


class SequenceTest(unittest.TestCase):
    def setUp(self):
        self.history = []

    def advance(self, stage, rate, verdict):
        trial = next_trial(self.history)["trial"]
        self.assertEqual((stage, rate), (trial["capacity"]["stage"], trial["capacity"]["rate"]))
        self.history.append(dict(trial=trial, verdict=verdict))

    def start(self):
        self.advance("reference", 150, "pass")
        self.advance("calibration", 300, "pass")

    def test_fast_series_freezes_a_profile_without_rewriting_legacy_trials(self):
        old = next_trial([])["trial"]
        fast = next_trial([], run_profile=FAST_RUN_PROFILE)["trial"]
        self.assertEqual(dict(old, runProfile=FAST_RUN_PROFILE), fast)
        validate_capacity_trial(old)
        validate_capacity_trial(fast)
        self.assertEqual(list(islice(arrivals(old), 10)), list(islice(arrivals(fast), 10)))
        for profile, trial in ((None, old), (FAST_RUN_PROFILE, fast)):
            history = [dict(trial=trial, verdict="pass")]
            next_config = next_trial(history, run_profile=profile)["trial"]
            self.assertEqual(capacity_trial("calibration", 300, 2, run_profile=profile), next_config)
            wrong_profile = None if profile == FAST_RUN_PROFILE else FAST_RUN_PROFILE
            with self.assertRaises(ValueError):
                next_trial(history, run_profile=wrong_profile)
        with self.assertRaises(ValueError):
            validate_capacity_trial(dict(fast, runProfile="unknown"))

    def test_experiment_b_advances_on_performance_only_and_stops_after_one_pair(self):
        fixed = next_experiment_b([], 37)["trial"]
        self.assertEqual(fixed["arm"], "fixed")
        for verdict in ("pass", "performance-fail", "payment-overload"):
            history = [dict(trial=fixed, verdict=verdict, released=True)]
            aimd = next_experiment_b(history, 37)["trial"]
            self.assertEqual(aimd, experiment_b_trial("aimd", 38))
            history.append(dict(trial=aimd, verdict=verdict, released=True))
            self.assertEqual({"status": "complete", "trial": None}, next_experiment_b(history, 37))
        for verdict, released, status in (("invalid", True, "measurement-stop"),
                                          ("invalid", None, "measurement-stop"),
                                          ("safety-fail", False, "safety-stop")):
            history = [dict(trial=fixed, verdict=verdict, released=released)]
            self.assertEqual({"status": status, "trial": None}, next_experiment_b(history, 37))
        startup = [dict(trial=fixed, verdict="invalid", released=False)]
        self.assertEqual(experiment_b_trial("fixed", 38), next_experiment_b(startup, 37)["trial"])

    def test_experiment_b_aimd_240_runs_one_arm_and_only_retries_before_release(self):
        def select(history):
            return next_experiment_b(history, 41, admission_profile=EXPERIMENT_B_AIMD_240)

        aimd = select([])["trial"]
        self.assertEqual(("aimd", 41), (aimd["arm"], aimd["capacity"]["number"]))
        for verdict, released, status in (("pass", True, "complete"), ("performance-fail", True, "complete"),
                                          ("payment-overload", True, "complete"), ("invalid", True, "measurement-stop"),
                                          ("invalid", None, "measurement-stop"), ("safety-fail", True, "safety-stop")):
            with self.subTest(verdict=verdict, released=released):
                self.assertEqual(dict(status=status, trial=None),
                                 select([dict(trial=aimd, verdict=verdict, released=released)]))
        startup = select([dict(trial=aimd, verdict="invalid", released=False)])
        self.assertEqual("ready", startup["status"])
        self.assertEqual(experiment_b_trial("aimd", 42, admission_profile=EXPERIMENT_B_AIMD_240), startup["trial"])

    def test_long_experiment_b_keeps_four_releases_and_pair_order(self):
        def select(history):
            return next_experiment_b(history, 42, admission_profile=EXPERIMENT_B_LONG)

        history = []
        first = select(history)["trial"]
        self.assertEqual("measurement-stop", select([dict(trial=first, verdict="invalid", released=True)])["status"])
        self.assertEqual("safety-stop", select([dict(trial=first, verdict="safety-fail", released=True)])["status"])
        retry = select([dict(trial=first, verdict="invalid", released=False)])["trial"]
        self.assertEqual(("fixed", 131701, 43), (retry["arm"], retry["seed"], retry["trial"]))
        for i, (mode, seed) in enumerate((("fixed", 131701), ("aimd", 131701), ("aimd", 131702), ("fixed", 131702)), 42):
            trial = select(history)["trial"]
            self.assertEqual((mode, seed, i), (trial["arm"], trial["seed"], trial["trial"]))
            history.append(dict(trial=trial, verdict="performance-fail" if i == 42 else "pass", released=True))
        self.assertEqual(dict(status="complete", trial=None), select(history))

    def test_invalid_round_retries_and_stable_failure_restarts_three_passes(self):
        self.start()
        self.advance("coarse", 150, "invalid")
        self.advance("coarse", 150, "pass")
        self.advance("coarse", 180, "performance-fail")
        self.advance("fine", 160, "pass")
        self.advance("fine", 170, "performance-fail")
        self.advance("boundary", 170, "invalid")
        self.advance("boundary", 170, "pass")
        self.advance("stable", 160, "pass")
        self.advance("stable", 160, "performance-fail")
        self.advance("stable", 150, "pass")
        self.advance("stable", 150, "invalid")
        self.advance("stable", 150, "pass")
        self.advance("stable", 150, "pass")
        self.advance("normal", 120, "performance-fail")
        self.advance("overload", 225, "pass")
        result = next_trial(self.history)
        self.assertEqual(("complete", 150, 120, 170), (result["status"], result["capacity"],
                                                       result["normalRate"], result["shortFailRate"]))
        self.assertEqual("performance-fail", result["normal"])

    def test_first_failed_coarse_downshifts_and_retains_failed_floor(self):
        self.start()
        self.advance("coarse", 150, "performance-fail")
        self.advance("coarse", 120, "performance-fail")
        self.assertEqual("no-passing-floor", next_trial(self.history)["status"])

    def test_fully_passing_grid_can_prove_a_lower_bound(self):
        self.start()
        for rate in range(150, 301, 30):
            self.advance("coarse", rate, "pass")
        for _ in range(3):
            self.advance("stable", 300, "pass")
        result = next_trial(self.history)
        self.assertTrue(result["capacityIsLowerBound"])
        self.assertIsNone(result["shortFailRate"])
        self.assertEqual(240, result["normalRate"])

    def test_reference_waits_for_explicit_retest_and_safety_stops(self):
        self.advance("reference", 150, "performance-fail")
        self.assertEqual("reference-stop", next_trial(self.history)["status"])
        self.history[-1]["retryReference"] = True
        self.advance("reference", 150, "pass")
        self.advance("calibration", 300, "safety-fail")
        self.assertEqual("safety-stop", next_trial(self.history)["status"])
        self.history.append(dict(self.history[-1]))
        with self.assertRaises(ValueError):
            next_trial(self.history)


class ScoringTest(unittest.TestCase):
    def test_long_controller_receipts_detect_a_missing_tick_and_split_real_pause_rejections(self):
        trial = experiment_b_trial("aimd", 43, admission_profile=EXPERIMENT_B_LONG)
        counts = dict(pending=541, accepted=1000, completed=500, rejected=0)
        ticks = []
        for i, at in enumerate((0, NS, 2 * NS, 3 * NS), 1):
            fields = dict(outcome="published", sample=counts, hardProtection=True, windows=[counts],
                          policyInputRate=180, policyInputRound=1, policyInputPaused=True,
                          targetRate=180, targetPaused=True, rate=180, round=1)
            if i == 2:
                fields["writeTarget"] = dict(round=1, rate=180, retry=True)
                fields["writeReceipt"] = dict(confirmedNs=at + 1, round=1, rate=180, kind="retained",
                                              creditMilli=18300, creditAtMs=1001)
            ticks.append(dict(atNs=at + 5, observedNs=at, tick=i, mode="aimd", detail=fields, paused=True,
                              recoveryRequired=True,
                              publications=[dict(atNs=at + 2, validUntilNs=at + 5 * NS, paused=True)]))
        pause = [dict(requestId="a", reason="backlog"), dict(requestId="b", reason="stale")]
        problems = []
        source = SimpleNamespace(trial=trial, stop=3 * NS, extra={},
                                 event={"admission_control": ticks, "admission_paused": pause},
                                 problem=lambda *args: problems.append(args))
        self.assertEqual(541, audit_admission_control(source, NS, {"a": "admission", "b": "admission"}))
        self.assertFalse(problems)
        result = source.extra["experimentBController"]
        self.assertEqual({"backlog": 1, "stale": 1}, result["pauseRejections"])
        self.assertEqual({"retained": 1}, result["writes"])
        self.assertEqual(2, result["hardProtectionSamples"])
        del ticks[1]
        audit_admission_control(source, NS, {"unknown": "admission"})
        self.assertEqual(["experiment-b-controller-evidence", "experiment-b-admission-pause-reason"],
                         [problem[0] for problem in problems])

    def test_experiment_b_needs_unique_same_request_token_evidence(self):
        busy = dict(status=503, body={"code": "BUSY"}, sentNs=NS, returnedNs=NS + 5_000_000)
        submits = {rid: busy for rid in ("token", "admission", "late", "duplicate", "missing")}
        submits["accepted"] = dict(busy, status=202, body={})
        events = [dict(requestId=rid, reason=reason, atNs=when) for rid, reason, when in (
            ("token", "token", NS + 1), ("admission", "admission", NS + 1), ("late", "token", 2 * NS),
            ("duplicate", "token", NS + 1), ("duplicate", "token", NS + 2), ("fixture", "token", NS + 1),
        )]
        source = SimpleNamespace(event={"reserve_overload": events})
        reasons, anomalous, counters = experiment_b_rejections(source, submits)
        self.assertEqual({"token": "token", "admission": "admission"}, reasons)
        self.assertEqual(["admission", "late", "duplicate", "missing"], anomalous)
        self.assertEqual(Counter(token=4, admission=1), counters)

    def test_commit_window_and_cohort_capture_crossings_exactly_once(self):
        rows = {"warm": dict(mqAcceptedNs=-NS, lockCommitNs=0, paidNs=29 * NS, confirmedCommitNs=30 * NS,
                             issueCommitNs=61 * NS),
                "formal": dict(mqAcceptedNs=31 * NS, lockCommitNs=32 * NS, paidNs=33 * NS,
                               confirmedCommitNs=34 * NS, issueCommitNs=50 * NS)}
        calls = {"warm": dict(sentNs=-2 * NS, status=202), "formal": dict(sentNs=30 * NS, status=202)}
        warm, first, second, valley = window_metrics(rows, calls, {}, 0, 60 * NS, 90 * NS, warmup_start=-30 * NS)
        self.assertEqual(1, warm["firstSent"]["issued"])
        self.assertEqual(1, warm["committedLater"]["issued"])
        self.assertEqual(1, first["fromEarlier"]["locked"])
        self.assertEqual(0, first["committed"]["issued"])
        self.assertEqual(2, second["committed"]["confirmed"])
        self.assertEqual(1, valley["committed"]["issued"])
        self.assertEqual(1, valley["fromEarlier"]["issued"])

    def test_growth_needs_a_clear_tail_gap_and_continuity_or_debt(self):
        zero = [0] * 6
        self.assertTrue(growth([10, 15, 25, 35, 50, 80], zero, zero, 150)["sustained"])
        self.assertFalse(growth([10, 15, 60, 15, 15, 15], zero, zero, 150)["sustained"])
        self.assertTrue(growth([0, 0, 60, 61, 59, 60], [0, 0, 60, 1, 0, 5], zero, 150)["sustained"])
        self.assertIsNone(growth([10, 0, None, 50], zero, zero, 150))

    def test_capacity_samples_preserve_uncertainty_and_refuse_forged_points(self):
        period = NS
        samples = [dict(ns=i * period, endedNs=i * period + 1, receivedNs=i * period + 1,
                        scheduledMonoNs=i * period, startedMonoNs=i * period, endedMonoNs=i * period + 1,
                        missedIntervals=0)
                   for i in range(4)]
        self.assertTrue(coverage(capacity_samples(samples, 0, period), 0, 3 * period, period, bool)["covered"])
        self.assertFalse(coverage(capacity_samples(samples[:1] + samples[2:], 0, period),
                                  0, 3 * period, period, bool)["covered"])
        samples[2]["scheduledMonoNs"] = period
        self.assertFalse(coverage(capacity_samples(samples, 0, period), 0, 3 * period, period, bool)["covered"])

    def test_missing_fulfillment_is_business_and_low_commits_are_performance(self):
        issues, thresholds = [], {}
        start = 100 * NS
        t = capacity_trial("coarse", 150, 1)
        plan_call = dict(action="purchase", requestId="old", sentNs=start, status=202)
        row = dict(acceptedNs=None, mqAcceptedNs=start + 1, sentNs=start, orderId=1, paidNs=None,
                   confirmedNs=None, lockCommitNs=start + 2, lockTxnMs=1, ticketId=None)
        s = SimpleNamespace(trial=t, begin=start, end=start + 180 * NS, stop=start + 240 * NS, clock_ok=True,
                            event={"reserve_overload": []}, calls=[plan_call], extra={"paymentFulfillment": {
                                "formal": {"paymentHttpMs": {}}}}, thresholds=thresholds, snapshot_complete=lambda: True,
                            problem=lambda code, *args, business=False: issues.append((code, business)),
                            threshold=lambda name, actual, bound, minimum=False: thresholds.update({
                                name: {"pass": actual >= bound if minimum else actual <= bound}}))

        def samples(s, windows):
            for w in windows:
                w["samples"] = {"paused": {"peak": 0}}
            return 0

        with patch("bt_capacity_score.check_configuration"), patch("bt_capacity_score.check_sessions"), \
                patch("bt_capacity_score.driver_timing"), patch("bt_capacity_score.cpu_windows"), \
                patch("bt_capacity_score.collect_samples", samples), patch("bt_capacity_score.check_dispatch_schedule"):
            audit(s, {"old": row})
        self.assertIn(("capacity-accepted-original-unfulfilled", True), issues)
        self.assertTrue(thresholds["capacity-http202-rate"]["pass"])
        self.assertFalse(thresholds["capacity-window-locked"]["pass"])
        self.assertFalse(thresholds["capacity-window-issued"]["pass"])

    def test_dispatch_schedule_uses_frozen_primary_and_previous_real_response(self):
        request = dict(requestId="p", status=202, plannedNs=NS + 123_000,
                       returnedNs=NS + 400_000, body={"requestId": "p"})
        poll = dict(actionId="purchase-0/poll-1", action="poll-1", lane="follow", path="/api/purchase-requests/p",
                    plannedNs=request["returnedNs"] + 250_000_000, returnedNs=2 * NS, sentNs=NS + 260_000_000,
                    receiptSent=True, status=200, body=dict(requestId="p", progress="AWAITING_PAYMENT", order={"id": 7}))
        pay = dict(actionId="purchase-0/pay", action="pay", plannedNs=2 * NS, path="/api/orders/7/payments")
        gate = dict(actionId="gate-0", action="gate", plannedNs=NS + 42_000, sentNs=NS + 42_000)
        plan = [dict(actionId="purchase-0", action="purchase", requestId="p", phase="formal", offsetUs=123),
                dict(actionId="gate-0", action="gate", phase="formal", offsetUs=42)]
        issues = []
        s = SimpleNamespace(trial=capacity_trial("coarse", 150, 1), plan=plan, begin=NS, stop=25 * NS,
                            calls=[gate], call_by_request={"p": [poll, pay]}, problem=lambda code, *args: issues.append(code))
        check_dispatch_schedule(s, {"p": request})
        self.assertFalse(issues)
        gate["plannedNs"] += 1
        poll["receiptSent"] = False
        pay["plannedNs"] += 1
        check_dispatch_schedule(s, {"p": request})
        self.assertEqual(["capacity-poll-schedule", "capacity-payment-schedule", "capacity-primary-planned-time"],
                         issues)


if __name__ == "__main__":
    unittest.main()
