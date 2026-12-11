"""少量合成回执检验离线评分边界；不发送实验流量。"""

import json
import gzip
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from bt_plan import FAST_RUN_PROFILE, arrivals, capacity_trial, trial_config
from bt_score import NS, MS, Round, distribution
from bt_score_batches import fallback, lock_window, overlap, read_broker, wire_window, mock_receipts
from bt_score_compare import compare
from test_bethere import fixture


def write(path, data):
    if path.suffix == ".jsonl":
        path.write_text("".join(json.dumps(r) + "\n" for r in data))
    else:
        path.write_text(json.dumps(data))


class ConsumerResources(unittest.TestCase):
    def test_fixed_admission_rate_uses_the_requested_deployment_without_changing_the_plan(self):
        from bt_score_environment import expected_settings
        key = "bethere.admission.fixed-rate"
        frozen = trial_config("bt-002", 1)
        self.assertEqual(150, expected_settings(frozen, {key: 150})[key])
        self.assertEqual(210, expected_settings(frozen)[key])
        self.assertEqual("500", expected_settings(trial_config("bt-003", 1))[key])
        self.assertNotIn(key, frozen["app"])

    def test_registration_budget_is_checked_only_when_requested(self):
        from bt_score_environment import expected_settings
        frozen = trial_config("bt-002", 1)
        requested = {"bethere.purchase.registration." + key: value for key, value in
                     (("mode", "adaptive"), ("workers", 2), ("max-batch-size", 32), ("queue-capacity", 256))}
        self.assertTrue(requested.items() <= expected_settings(frozen, requested).items())
        self.assertTrue(requested.keys().isdisjoint(expected_settings(frozen)))

    def test_order_outcome_settings_require_runtime_facts_and_dead_letter_budgets(self):
        from bt_score_environment import expected_settings
        settings = expected_settings(trial_config("bt-002", 1), order_outcomes=True)
        self.assertEqual("broker", settings["bethere.purchase.handoff"])
        self.assertEqual("ticket_order", settings["bethere.purchase.outcome-store"])
        self.assertEqual(2, settings["bethere.purchase.dead-letter.max-rounds"])
        self.assertNotIn("bethere.recovery.lock-order.scan-delay", settings)

    def test_batch_summary_uses_commit_window_and_per_request_denominator(self):
        from bt_score_environment import registration_batches
        rows = [dict(atNs=at, requestIds=ids, queueNs=wait, transactionNs=10 * MS,
                     commitNs=8 * MS, connectionNs=9 * MS)
                for at, ids, wait in [(0, ["a", "b"], [MS, 3 * MS]), (NS, ["c"], [2 * MS]), (2 * NS, ["d"], [0])]]
        result = registration_batches({"acceptance_batch": rows,
                                       "accepted": [{"requestId": x} for x in "abcde"]}, 0, 2 * NS)
        self.assertEqual((2, 1, 3), (result["commits"], result["commitsPerSecond"], result["requests"]))
        self.assertEqual(1.5, result["batchSize"]["mean"])
        self.assertEqual(2, result["queueMs"]["mean"])
        self.assertEqual(8, result["commitMs"]["p99"])
        self.assertEqual(6, result["connectionMsPerRequest"])
        self.assertEqual(1, result["allPhases"]["acceptedOutsideBatches"])
        self.assertIsNone(registration_batches({}, 0, NS)["connectionMsPerRequest"])

    def test_isolated_groups_and_filtered_queue_tails(self):
        from bt_consumer_resources import profile_settings, ready, pending, subscriptions, pools_ready
        settings = profile_settings("isolated")
        groups = {}
        for name, (tag, threads) in subscriptions(settings).items():
            groups[name] = dict(tag=tag, threadsMin=threads, threadsMax=threads,
                                queues=[dict(queue=q, cached=0, callbacks=0, localConsumedOffset=10) for q in range(8)],
                                brokerQueues=[dict(queue=q, maxOffset=10) for q in range(8)])
        self.assertTrue(ready({"groups": groups}, settings))
        self.assertFalse(pools_ready({"pools": {"ordinary": {}}}, settings))
        last = groups.pop(next(reversed(groups)))
        self.assertFalse(ready({"groups": groups}, settings))
        self.assertFalse(list(pending(last)))
        last["queues"][2]["localConsumedOffset"] -= 1
        self.assertEqual(2, next(pending(last))[0]["queue"])

    def test_shared_and_isolated_connection_budgets(self):
        from bt_consumer_resources import profile_settings, pool_budgets
        for profile, budget in (("shared18", 44), ("shared32", 60), ("isolated", 84), ("isolated32", 132), ("split32", 220)):
            self.assertEqual(budget, sum(pool_budgets(profile_settings(profile)).values()))

    def test_split_pool_samples_distinguish_full_and_waiting(self):
        from bt_consumer_resources import profile_settings, pool_budgets, pool_summary
        settings = profile_settings("split32")
        self.assertEqual({"ordinary": 24, "payment": 96, "callback": 32, "checkin": 4,
                          "lock-order": 32, "payment-notice": 16, "issue-ticket": 16}, pool_budgets(settings))
        rows = [dict(active=a, pending=p, max=16, acquireCount=i, acquireNanos=i, timeouts=0)
                for i, (a, p) in enumerate(((15, 0), (16, 0), (16, 3)))]
        result = pool_summary(rows)
        self.assertEqual((2, 1), (result["fullSamples"], result["fullWithWaitersSamples"]))

    def test_foreground_override_only_changes_three_maxima(self):
        from bt_consumer_resources import profile_settings, pool_budgets
        base = profile_settings("split32", (24, 48, 16))
        self.assertEqual(sum(pool_budgets(base).values()), 156)
        raised = profile_settings("split32", (48, 96, 32))
        self.assertEqual({k: v for k, v in raised.items() if base[k] != v}, {
            "spring.datasource.hikari.maximum-pool-size": 48,
            "bethere.database.ordinary.payment.maximum-pool-size": 96,
            "bethere.database.ordinary.callback.maximum-pool-size": 32,
        })
        self.assertEqual(sum(pool_budgets(raised).values()), 244)
        with self.assertRaises(ValueError):
            profile_settings("split32", (48, 10, 32))
        with self.assertRaises(ValueError):
            profile_settings("isolated32", (48, 96, 32))

    def test_payment_notice_thread_and_pool_overrides_are_independent(self):
        from bt_consumer_resources import profile_settings, pool_budgets
        base = profile_settings("split32", (48, 96, 32))
        changed = profile_settings("split32", (48, 96, 32), (24, 32))
        self.assertEqual({k: v for k, v in changed.items() if base[k] != v}, {
            "bethere.background.payment-notice.concurrency": 24,
            "bethere.background.payment-notice.maximum-pool-size": 32,
        })
        self.assertEqual(sum(pool_budgets(changed).values()), 260)
        with self.assertRaises(ValueError):
            profile_settings("shared18", notice_resources=(32, 32))
        with self.assertRaises(ValueError):
            profile_settings("split32", notice_resources=(0, 32))

    def test_lock_override_with_three_isolated_groups(self):
        from bt_consumer_resources import profile_settings, pool_budgets, subscriptions
        settings = profile_settings("split32", (48, 96, 32), (48, 48), (48, 48), lock_resources=(48, 48))
        self.assertEqual({"LOCK_ORDER": 48, "PAYMENT_NOTICE": 48, "ISSUE_TICKET": 48},
                         dict(subscriptions(settings).values()))
        self.assertEqual(324, sum(pool_budgets(settings).values()))
        separate = profile_settings("split32", lock_resources=(40, 48))
        self.assertEqual(40, dict(subscriptions(separate).values())["LOCK_ORDER"])
        self.assertEqual(48, pool_budgets(separate)["lock-order"])
        self.assertEqual(10, separate["bethere.background.lock-order.minimum-idle"])
        for profile, resources in (("shared18", (48, 48)), ("split32", (0, 48)), ("split32", (48, 9))):
            with self.assertRaises(ValueError):
                profile_settings(profile, lock_resources=resources)

    def test_redistribute_notice_and_issue_budget(self):
        from bt_consumer_resources import profile_settings, pool_budgets, subscriptions
        balanced = profile_settings("split32", (48, 96, 32), (24, 24), (24, 24))
        self.assertEqual({"LOCK_ORDER": 32, "PAYMENT_NOTICE": 24, "ISSUE_TICKET": 24},
                         dict(subscriptions(balanced).values()))
        self.assertEqual(260, sum(pool_budgets(balanced).values()))
        separate = profile_settings("split32", issue_resources=(12, 24))
        self.assertEqual(12, dict(subscriptions(separate).values())["ISSUE_TICKET"])
        self.assertEqual(24, pool_budgets(separate)["issue-ticket"])
        self.assertEqual(16, pool_budgets(separate)["payment-notice"])
        for profile, resources in (("shared18", (24, 24)), ("split32", (0, 24)), ("split32", (24, 4))):
            with self.assertRaises(ValueError):
                profile_settings(profile, issue_resources=resources)

    def test_large_profile_threads_and_pools(self):
        from bt_consumer_resources import profile_settings, pool_budgets, subscriptions
        settings = profile_settings("isolated32")
        self.assertEqual(dict(subscriptions(settings).values()),
                         {"LOCK_ORDER": 32, "PAYMENT_NOTICE": 16, "ISSUE_TICKET": 16})
        self.assertEqual(pool_budgets(settings),
                         {"ordinary": 64, "checkin": 4, "lock-order": 32, "payment-notice": 16, "issue-ticket": 16})


class RawFixture:
    """只准备一个已出票原号；克隆到每个反例的临时目录。"""

    def __init__(self, path):
        self.path = path
        (path / "snapshot").mkdir()
        (path / "client").mkdir()
        self.trial = trial_config("bt-003", 1, "smoke")
        # 早期原件缺少该字段，按付款后主动查票的协议复算。
        del self.trial["load"]["pollAfterPayment"]
        (row,) = arrivals(self.trial)
        self.rid = rid = row["requestId"]
        self.row = row
        platform, channel = fixture()
        for req in platform["requests"]:
            req.update(request_id=rid, account_id=row["accountId"], completed_at=2)
        platform["orders"][0].update(purchase_request_id=rid, account_id=row["accountId"])
        platform["tickets"][0]["account_id"] = row["accountId"]
        write(path / "snapshot/platform.json", platform)
        write(path / "snapshot/channel.json", channel)
        write(path / "snapshot/clocks.json", {k: dict(lowMs=-1, highMs=1) for k in ("platform", "channel")})
        write(path / "clock.jsonl", [dict(ns=j * NS, monoNs=j * NS) for j in (0, 2)])
        write(path / "client/run.json", dict(epochNs=NS, stopNs=2 * NS))
        write(path / "client/plan.jsonl", [row])
        write(path / "trial.json", self.trial)
        from bt_score_environment import expected_settings

        write(
            path / "deployment-phases.json",
            dict(
                deployStart=0,
                deployEnd=0,
                restEnd=0,
                driverEnd=11 * NS,
                cleanupStart=11 * NS,
                cleanupEnd=12 * NS,
            ),
        )
        write(path / "execution-errors.json", [])
        write(
            path / "runtime.json",
            dict(
                masks={
                    **{
                        k: "4-7"
                        for k in ("platform", "mysql", "redis", "rocketmq-broker", "rocketmq-namesrv")
                    },
                    "mock-channel": "20-21",
                    "channel-mysql": "22-23",
                    "proxy": "10-11",
                    "collector-process": "10-11",
                    "collector": "10-11",
                    "driver": "8-9",
                },
                revision="synthetic",
                artifacts={"platform": "1", "mock": "2"},
                otelRatio=0.05,
                actualOtel={
                    "OTEL_TRACES_SAMPLER": "parentbased_traceidratio",
                    "OTEL_TRACES_SAMPLER_ARG": "0.05",
                    "OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:14318",
                },
                jvmActual="InitialHeapSize=268435456 MaxHeapSize=805306368 ActiveProcessorCount=4",
                queues=[dict(readQueueNums=8, writeQueueNums=8)],
            ),
        )
        write(
            path / "snapshot/deployment.json",
            dict(
                revision="synthetic",
                settings={
                    "platform": {"settings": expected_settings(self.trial)},
                    "channel": {
                        "settings": {
                            "spring.datasource.hikari.maximum-pool-size": 16,
                            "spring.datasource.hikari.minimum-idle": 2,
                        }
                    },
                },
            ),
        )
        write(path / "app-samples.jsonl", [dict(ns=NS, meters=[])])
        write(path / "bucket-waits.jsonl", [dict(ns=NS, waits=[])])
        write(
            path / "final-queues.json",
            dict(
                queues=[dict(queue=n, localConsumedOffset=0) for n in range(8)],
                brokerQueues=[dict(queue=n, maxOffset=0) for n in range(8)],
            ),
        )
        oid = 13
        order = dict(
            id=oid,
            userId=row["accountId"],
            purchaseRequestId=rid,
            sessionId=5,
            sourceBucketNo=0,
            priceCents=18000,
            ticketId=47,
        )
        read = dict(row, actionId="lookup", action="poll-1", plannedNs=10 * NS)
        write(path / "client/actions.jsonl", [read])
        self.calls = [
            dict(
                row,
                sentNs=NS,
                returnedNs=NS + 5 * MS,
                status=202,
                path="/api/sessions/5/purchase-requests",
                method="POST",
                body=dict(requestId=rid, sessionId=5, status="PENDING"),
            ),
            dict(
                read,
                sentNs=10 * NS,
                returnedNs=10 * NS + MS,
                status=200,
                path="/api/purchase-requests/" + rid,
                method="GET",
                body=dict(requestId=rid, order=order),
            ),
        ]
        write(path / "client/http.jsonl", self.calls)
        events = [dict(event="http_received", actionId=r["actionId"], atNs=r["sentNs"]) for r in self.calls]
        events += [
            dict(event="accepted", requestId=rid, atNs=NS),
            dict(event="lock_tx_start", requestId=rid, txn=123, atNs=2 * NS - 100),
            dict(
                event="lock_committed",
                requestId=rid,
                orderId=13,
                bucket=0,
                txn=123,
                startNs=123,
                monoNs=223,
                atNs=2 * NS,
            ),
        ]
        (path / "otel").mkdir()
        for name in ("before.prom", "after.prom"):
            (path / "otel" / name).write_text("otelcol_process_uptime_seconds_total 1.0\n")
        with gzip.open(path / "otel/traces.jsonl.gz", "wb") as spans:
            spans.write(b"")
        (path / "platform.log").write_text(
            "INFO io.opentelemetry.javaagent.tooling.VersionLogger - opentelemetry-javaagent - version: 2.28.1\n"
            + "".join("INFO BETHERE_EVAL " + json.dumps(e) + "\n" for e in events)
        )


class FastTimingTests(unittest.TestCase):
    def test_issue_window_uses_last_actual_send_and_rechecks_later_channel_payment(self):
        with TemporaryDirectory() as tmp:
            raw = Path(tmp)
            fixture = RawFixture(raw)
            score = Round(raw)
            score.trial = trial_config("bt-003", 1, run_profile=FAST_RUN_PROFILE)
            score.run_profile = FAST_RUN_PROFILE
            score.stop = 25 * NS
            score.extra["overWindow"] = {}
            score.channel["channel"][0]["paid_at"] = 8
            payment = dict(method="POST", path="/api/orders/13/payments", phase="formal", sentNs=4 * NS)
            score.calls = [payment, dict(payment, sentNs=15 * NS), dict(payment, phase="fixture", sentNs=24 * NS)]
            stages = {fixture.rid: dict(firstPaymentSentNs=4 * NS, paidNs=8 * NS, issueCommitNs=42 * NS)}
            proof = dict(lastPaymentSentNs=15 * NS, lastChannelPaidNs=8 * NS, deadlineNs=45 * NS,
                         channelReadStartedNs=45 * NS, channelReadFinishedNs=45 * NS + 1, observedNs=45 * NS + 1)

            def audit():
                score.invalid.clear()
                write(raw / "client/drain.json", dict(atNs=100 * NS, issueObservation=proof))
                score.audit_issue_observation(stages)
                return score.extra["issueObservation"]["complete"]

            self.assertTrue(audit())
            self.assertEqual([], score.extra["overWindow"]["fulfillment"])
            proof["channelReadStartedNs"] -= 1
            self.assertFalse(audit())
            self.assertEqual(["incomplete-issue-observation"], [row["issue"] for row in score.invalid])

            score.channel["channel"][0]["paid_at"] = 46
            stages[fixture.rid].update(paidNs=46 * NS, issueCommitNs=76 * NS + 1)
            proof["channelReadStartedNs"] = 45 * NS
            self.assertFalse(audit())
            proof.update(lastChannelPaidNs=46 * NS, deadlineNs=76 * NS, channelReadStartedNs=76 * NS,
                         channelReadFinishedNs=76 * NS + 1, observedNs=76 * NS + 1)
            self.assertTrue(audit())
            self.assertEqual([fixture.rid], score.extra["overWindow"]["fulfillment"])

    def test_rest_and_readiness_use_independent_marks_without_requiring_score_end(self):
        from bt_score_environment import fast_phases, fast_readiness

        with TemporaryDirectory() as tmp:
            raw = Path(tmp)
            RawFixture(raw)
            score = Round(raw)
            score.trial = trial_config("bt-003", 1, run_profile=FAST_RUN_PROFILE)
            score.run_profile = FAST_RUN_PROFILE
            score.extra["clock"]["firstSampleNs"] = 15 * NS
            score.extra["driverDrain"] = dict(atNs=421 * NS)
            score.begin, score.end, score.stop = 150 * NS, 330 * NS, 390 * NS
            score.run = dict(prepStartNs=49 * NS, preparedNs=54 * NS, warmupStartNs=60 * NS, warmupEndNs=150 * NS)
            phases = {name: seconds * NS for name, seconds in dict(
                buildStart=1, buildEnd=5, setupStart=6, credentialsStart=7, credentialsEnd=8, deployStart=9,
                composeUpEnd=10, proxyReady=11, brokerReady=12, platformReady=13, observerReady=14, deployEnd=15,
                restStart=16, restEnd=46, restStartMonoNs=16, restEndMonoNs=46, driverStart=47, driverEnd=424,
                checksStart=425, checksEnd=426, snapshotStart=427, snapshotEnd=428, finalProofStart=429,
                brokerArchiveStart=430, brokerArchiveEnd=431, finalProofEnd=432, cleanupStart=433, cleanupEnd=434,
                exportStart=435, exportEnd=436, scoreStart=437,
            ).items()}
            runtime = dict(runProfile=FAST_RUN_PROFILE, restAfterDeploySeconds=30)

            def mark(seconds):
                return dict(atNs=seconds * NS, monotonicNs=seconds * NS)

            readiness = dict(
                fixture=dict(started=mark(49), finished=mark(53)),
                driver=dict(started=mark(48), joined=mark(54), released=mark(55), cleanupStarted=mark(422),
                            cleanupFinished=mark(423)),
            )
            write(raw / "client/readiness.json", readiness)
            durations = fast_phases(score, phases, runtime)
            self.assertEqual((4000, 30000, 1000), tuple(durations[k] for k in ("build", "restAfterDeploy", "snapshot")))
            self.assertEqual(durations, fast_phases(score, dict(phases, scoreEnd=440 * NS), runtime))
            self.assertEqual(4000, fast_readiness(score, phases))
            self.assertEqual([], score.invalid)

            phases["restEndMonoNs"] -= 1
            fast_phases(score, phases, runtime)
            self.assertIn("rest-after-deployment-too-short", {row["issue"] for row in score.invalid})
            readiness["fixture"]["started"] = mark(45)
            score.run["prepStartNs"] = 45 * NS
            write(raw / "client/readiness.json", readiness)
            fast_readiness(score, phases)
            self.assertIn("fast-driver-phase-order", {row["issue"] for row in score.invalid})

            score.invalid.clear()
            score.trial = capacity_trial("coarse", 150, 1, run_profile=FAST_RUN_PROFILE)
            score.run["prepStartNs"] = 49 * NS
            readiness["fixture"]["started"] = mark(49)
            readiness["driver"]["planReady"] = mark(53)
            worker_marks = dict(bindingStarted=mark(48), bindingFinished=mark(52), ready=mark(54))
            readiness["driver"]["workers"] = {cpu: dict(worker_marks) for cpu in (8, 9)}
            score.run["workers"] = [dict(cpu=cpu, readiness=worker_marks) for cpu in (8, 9)]
            write(raw / "client/readiness.json", readiness)
            self.assertEqual(4000, fast_readiness(score, phases))
            self.assertEqual([], score.invalid)
            readiness["driver"]["workers"][8]["ready"] = mark(53)
            write(raw / "client/readiness.json", readiness)
            fast_readiness(score, phases)
            self.assertIn("fast-worker-readiness", {row["issue"] for row in score.invalid})

    def test_fast_gate_uses_isolated_stock_and_exact_frozen_ticket_count(self):
        from bt_score_environment import audit_fast_gate

        with TemporaryDirectory() as tmp:
            raw = Path(tmp)
            RawFixture(raw)
            score = Round(raw)
            score.platform["sessions"] = [dict(id=99, total_quantity=10000, bucket_count=128, defaulted_buckets=0)]
            score.platform["tickets"] = [dict(id=7, session_id=99, account_id=100)]
            score.plan = [dict(action="gate", expectedTicketId=7, expectedSessionId=99, accountId=100)]
            proof = dict(sessionId=1, warmupSessionId=2, gateSessionId=99, preparedGateTickets=1,
                         gateInventory=dict(quantity=10000, buckets=128, defaultedBuckets=False))
            score.invalid.clear()
            write(raw / "client/fixtures.json", proof)
            audit_fast_gate(score)
            self.assertEqual([], score.invalid)

            proof["preparedGateTickets"] = 2
            write(raw / "client/fixtures.json", proof)
            audit_fast_gate(score)
            self.assertEqual(["fast-gate-fixture"], [row["issue"] for row in score.invalid])


class ScoreTest(unittest.TestCase):
    def test_dead_letter_scoring_counts_queue_records_and_unresolved_originals_separately(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        from bt_score_handoff import score_dead_letters

        def record(offset, original, source, claimed, state):
            return dict(dlq="%DLQ%lock-order", queue_offset=offset, request_id=original,
                        source_round=source, claimed_round=claimed, state=state)

        platform = {"dead_letters": [record(0, "a", 0, 1, "SENT"), record(1, "a", 1, 2, "RESOLVED"),
                                     record(2, "b", 0, None, "MANUAL"), record(3, None, 0, None, "OTHER")]}
        score = SimpleNamespace(platform=platform, extra={}, problem=Mock())
        score_dead_letters(score, {"a"})
        self.assertEqual(4, score.extra["lockDeadLetters"]["persistedMessages"])
        self.assertEqual(2, score.extra["lockDeadLetters"]["persistedOriginals"])
        self.assertEqual(2, score.extra["lockDeadLetters"]["maxClaimedRound"])
        self.assertEqual(["b"], score.extra["lockDeadLetters"]["unresolvedOriginals"])
        score.problem.assert_called_once_with("mq-dead-letter-without-lock-decision-after-drain", "b", business=True)

    def test_order_outcome_scores_confirmation_and_lock_commit_without_registration(self):
        from bt_score_environment import expected_settings

        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            f = RawFixture(path)
            rid = f.rid
            runtime = path / "runtime.json"
            write(runtime, dict(json.loads(runtime.read_text()), outcomeStore="ticket_order", brokerFlushDiskType="SYNC_FLUSH"))
            deploy_path = path / "snapshot/deployment.json"
            deployment = json.loads(deploy_path.read_text())
            deployment["settings"]["platform"]["settings"] = expected_settings(f.trial, order_outcomes=True)
            write(deploy_path, deployment)
            platform_path = path / "snapshot/platform.json"
            platform = json.loads(platform_path.read_text())
            del platform["requests"]
            platform["orders"][0].update(reservation_version=1, arrived_at=0.999, lock_decided_at=2,
                                         failure_reason=None, winning_request_id=None)
            platform["dead_letters"] = []
            write(platform_path, platform)
            f.calls[0]["receiptReceived"] = True
            write(path / "client/http.jsonl", f.calls)
            write(path / "broker-config.json", {"flushDiskType": "SYNC_FLUSH"})
            write(path / "broker.jsonl", [
                dict(id=rid, kind="LOCK_ORDER", queue=0, offset=0, storeMs=1000, origin="first",
                     signedApplication=True, waitStoreMsgOK=True),
            ])
            write(path / "broker-queues.json", [dict(q=q, begin=0, end=int(q == 0), read=int(q == 0)) for q in range(8)])
            with (path / "platform.log").open("a") as log:
                log.write("INFO BETHERE_EVAL " + json.dumps(dict(event="mq_acceptance", requestId=rid, atNs=NS,
                                                               result="CONFIRMED", sendNs=2 * MS)) + "\n")

            report = Round(path).build()
            self.assertTrue(report["measurement"]["pass"], report["measurement"]["issues"])
            self.assertTrue(report["business"]["pass"], report["business"]["issues"])
            stage = report["originals"][rid]
            self.assertEqual((NS, 2 * NS, 2 * NS), (stage["mqAcceptedNs"], stage["dbDecidedNs"], stage["lockCommitNs"]))
            self.assertIsNone(stage["acceptedCommitNs"])
            self.assertIsNone(stage["acceptedNs"])
            self.assertEqual("ISSUED", stage["lockDecisionStatus"])
            self.assertEqual({"succeeded": 1, "failed": 0, "requestClosed": 0}, report["business"]["ledger"]["lockDecisions"])
            metrics = report["metrics"]
            self.assertNotIn("registrationBatches", metrics)
            self.assertNotIn("registeredOriginals", metrics["mqAcceptance"])
            self.assertEqual(1, metrics["mqAcceptance"]["decidedOriginals"])
            self.assertEqual(1, metrics["mqAcceptance"]["confirmedAwaitingDecisionAtFormalEnd"])
            self.assertEqual(0, metrics["lockDeadLetters"]["persistedOriginals"])

    def test_broker_handoff_scores_confirmation_and_registration_separately(self):
        from bt_score_handoff import score_handoff
        from bt_score_environment import registration_batches

        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            fixture = RawFixture(path)
            rid = fixture.rid
            runtime = path / "runtime.json"
            write(runtime, dict(json.loads(runtime.read_text()), requestedApp={"bethere.purchase.handoff": "broker"}))
            write(path / "broker.jsonl", [
                dict(id=rid, kind="LOCK_ORDER", queue=0, offset=0, storeMs=1000, origin="first",
                     signedApplication=True, waitStoreMsgOK=True),
                dict(id=rid, kind="LOCK_ORDER", queue=0, offset=1, storeMs=1001, origin="retry",
                     signedApplication=False, waitStoreMsgOK=False),
            ])
            write(path / "broker-queues.json", [dict(q=q, begin=0, end=2 if q == 0 else 0, read=2 if q == 0 else 0)
                                                for q in range(8)])
            score = Round(path)
            score.calls[0]["receiptReceived"] = True
            score.event["mq_acceptance"].append(dict(requestId=rid, atNs=NS + 3 * MS, result="CONFIRMED", sendNs=2 * MS))
            score.event["accepted"][0]["atNs"] = NS + 3 * MS
            score.event["acceptance_batch"].append(dict(requestIds=[rid], atNs=NS + MS, queueNs=[MS],
                                                         transactionNs=MS, commitNs=MS, connectionNs=MS))
            rows = score.stages()
            score_handoff(score, rows)
            self.assertEqual([], score.incorrect)
            self.assertEqual(NS + 3 * MS, rows[rid]["mqAcceptedNs"])
            self.assertEqual(NS + MS, rows[rid]["acceptedCommitNs"])
            self.assertEqual(NS, rows[rid]["mqStoredNs"])
            formal = score.extra["mqAcceptance"]["formalWindow"]
            self.assertEqual((1, 1, 1), (formal["confirmedOriginals"], formal["registeredOriginals"],
                                         formal["registeredBeforeConfirmation"]))
            self.assertEqual(-2, formal["confirmationToRegistrationMs"]["p99"])
            self.assertEqual({"true": 1, "false": 1}, score.extra["mqAcceptance"]["brokerWaitStoreByTag"]["LOCK_ORDER"])
            result = registration_batches(score.event, NS, 2 * NS, registered=[rid, "another-registration"])
            self.assertEqual(1, result["allPhases"]["acceptedOutsideBatches"])

    def test_broker_pending_lookup_cannot_hide_an_unresolved_original(self):
        from bt_score_handoff import score_handoff

        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            fixture = RawFixture(path)
            rid = fixture.rid
            runtime = path / "runtime.json"
            write(runtime, dict(json.loads(runtime.read_text()), requestedApp={"bethere.purchase.handoff": "broker"}))
            write(path / "broker.jsonl", [])
            write(path / "broker-queues.json", [dict(q=q, begin=0, end=0, read=0) for q in range(8)])
            score = Round(path)
            score.requests.clear()
            score.orders.clear()
            score.probe_locks.clear()
            score.calls[0].update(status=503, body={"code": "OUTCOME_UNKNOWN"})
            score.calls[1]["body"] = dict(requestId=rid, status="PENDING")
            score.event["accepted"].clear()
            score.event_by_request[rid]["accepted"].clear()
            score.event["mq_acceptance"].append(dict(requestId=rid, atNs=NS + MS, result="CONFIRMATION_UNKNOWN", sendNs=MS))
            rows = score.stages()
            self.assertFalse(score.incorrect)
            score_handoff(score, rows)
            self.assertEqual([rid], score.extra["mqAcceptance"]["unresolvedUnknownOriginals"])
            self.assertIn("mq-unresolved-after-drain", {x["issue"] for x in score.incorrect})

    def test_healthy_p99_limits_include_boundary_and_keep_legacy_scoring(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            f = RawFixture(p)
            for extra in (0, MS):
                score = Round(p)
                score.trial = trial_config("bt-003", 1)
                stages = score.stages()
                row = stages[f.rid]
                row.update(seenLockNs=row["sentNs"] + 5 * NS + extra,
                           firstPaymentSentNs=7 * NS, issueCommitNs=17 * NS + extra)
                score.event["ticket_issued"].append(dict(orderId=13, atNs=row["issueCommitNs"]))
                score.performance(stages)
                score.payment_fulfillment(stages)
                for name, limit in (("visible-lock-success", 5000), ("first-payment-to-issue-ms", 10000)):
                    self.assertEqual(score.thresholds[name],
                                     dict(actual=limit + extra / MS, maximum=limit, **{"pass": extra == 0}))
                self.assertEqual(int(extra > 0), score.extra["latencyMs"]["firstVisibleLock"]["success"]["over"])
                payment = score.extra["paymentFulfillment"]["formal"]
                self.assertEqual(int(extra > 0), payment["firstPaymentToIssueMs"]["over"])
                self.assertIsNone(payment["paidToIssueMs"]["over"])
                del score.trial["score"]
                score.thresholds.clear()
                score.performance(stages)
                score.payment_fulfillment(stages)
                self.assertEqual(1000, score.thresholds["visible-lock-success"]["maximum"])
                self.assertNotIn("first-payment-to-issue-ms", score.thresholds)

    def test_first_checkin_uses_frozen_limit_and_keeps_legacy_150_ms(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            score = Round(p)
            score.trial = trial_config("bt-003", 1)
            gate = dict(action="gate", checkInNo="G", status=200, sentNs=NS,
                        body=dict(requestNo="G", ticketId=47))
            score.formal.append(gate)
            score.receipts["G"] = dict(ticket_id=47)
            stages = score.stages()
            for limit, elapsed in ((500, 500), (500, 501), (150, 150), (150, 376)):
                with self.subTest(limit=limit, elapsed=elapsed):
                    if limit == 150:
                        score.trial["score"].pop("firstCheckInP99Ms", None)
                    gate["returnedNs"] = NS + elapsed * MS
                    score.performance(stages)
                    self.assertEqual(score.thresholds["first-checkin-p99-ms"],
                                     {"actual": elapsed, "maximum": limit, "pass": elapsed <= limit})
                    self.assertEqual(score.thresholds["first-checkin-success-rate"]["minimum"], 0.99)
                    self.assertEqual(score.thresholds["entry-all"]["maximum"], 150)
            del score.trial["score"]
            score.performance(stages)
            self.assertEqual(score.thresholds["first-checkin-p99-ms"]["maximum"], 150)

    def test_payment_timeout_receipts_are_distinct_and_legacy_unknown_is_preserved(self):
        from types import SimpleNamespace
        from bt_plan import outbox_trial, trial_config
        from bt_score_environment import payment_http
        from bt_score_payment import unknown_receipt

        legacy = trial_config("bt-009", 1)
        trial = outbox_trial(legacy)
        old = {"status": 200, "body": {"attemptStatus": "SENT_UNKNOWN"}}
        actual = {"status": 504, "body": {"code": "PAYMENT_RESULT_UNKNOWN"}}
        self.assertTrue(unknown_receipt(old, legacy))
        self.assertFalse(unknown_receipt(actual, legacy))
        self.assertTrue(unknown_receipt(actual, trial))
        self.assertFalse(unknown_receipt(old, trial))
        defaults = {"default": 4000, "payment": 5000}
        payment = {"method": "POST", "path": "/api/orders/7/payments", "sentNs": 1, "clientTimeoutMs": 5000}
        problems, extra = [], {}
        score = SimpleNamespace(trial=trial, run={"httpTimeoutsMs": defaults}, extra=extra,
                                problem=lambda *issue: problems.append(issue), calls=[
            dict(payment, **actual),
            dict(payment, status=0, body={"error": "TimeoutError"}),
            dict(payment, status=503, body={"code": "PAYMENT_BUSY", "reason": "PREPARATION_CONNECTION"}),
            dict(payment, status=503, body={"code": "PAYMENT_BUSY", "reason": "CHANNEL_CIRCUIT_OPEN"}),
        ])
        payment_http(score, {"clientHttpTimeoutsMs": defaults})
        self.assertEqual([], problems)
        self.assertEqual({"platformUnknown": 1, "clientTimeout": 1, "preparationConnection": 1, "channelCircuitOpen": 1},
                         extra["paymentHttp"]["outcomes"])

    def test_successful_original_and_exact_quantile(self):
        self.assertEqual(distribution(range(1, 101), 98), dict(n=100, p50=50, p99=99, max=100, over=2))
        self.assertIsNone(distribution([])["p99"])
        with TemporaryDirectory() as d:
            p = Path(d)
            f = RawFixture(p)
            report = Round(p).build()
            self.assertEqual([], report["measurement"]["issues"])
            self.assertEqual([], report["business"]["issues"])
            self.assertEqual(47, report["originals"][f.rid]["ticketId"])
            self.assertEqual(1, report["business"]["ledger"]["bucketBalances"][0]["issued"])
            self.assertEqual("not-applicable", report["performance"]["verdict"])

    def test_platform_budgets_are_checked_against_the_request_for_each_run(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            RawFixture(path)
            runtime = path / "runtime.json"
            budget = {"bethere.background.concurrency": 24, "spring.datasource.hikari.maximum-pool-size": 48}
            write(runtime, dict(json.loads(runtime.read_text()), requestedApp=budget))
            issues = Round(path).build()["measurement"]["issues"]
            self.assertCountEqual(issues, [
                {"issue": "actual-platform-setting", "ids": ["bethere.background.concurrency", 24, 18]},
                {"issue": "actual-platform-setting", "ids": ["spring.datasource.hikari.maximum-pool-size", 48, 40]},
            ])
            deployment = path / "snapshot/deployment.json"
            data = json.loads(deployment.read_text())
            data["settings"]["platform"]["settings"].update(budget)
            write(deployment, data)
            self.assertEqual([], Round(path).build()["measurement"]["issues"])

    def test_all_platform_roles_and_jvm_use_eight_logical_cpus(self):
        from bt_consumer_resources import PLATFORM_CPU_ROLES

        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            RawFixture(path)
            runtime = path / "runtime.json"
            data = json.loads(runtime.read_text())
            data["platformCpuCount"] = 8
            data["masks"].update(dict.fromkeys(PLATFORM_CPU_ROLES, "4-7,12-15"))
            data["jvmActual"] = data["jvmActual"].replace("Count=4", "Count=8")
            write(runtime, data)
            self.assertEqual([], Round(path).build()["measurement"]["issues"])
            data["masks"]["mysql"] = "4-7"
            data["jvmActual"] = data["jvmActual"].replace("Count=8", "Count=80")
            write(runtime, data)
            issues = Round(path).build()["measurement"]["issues"]
            self.assertIn({"issue": "actual-cpu-mask", "ids": ["mysql", "4-7,12-15", "4-7"]}, issues)
            self.assertIn({"issue": "actual-jvm", "ids": ["ActiveProcessorCount=8"]}, issues)

    def test_verified_mock_pool_uses_requested_budget(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            RawFixture(path)
            runtime = path / "runtime.json"
            write(runtime, dict(json.loads(runtime.read_text()), requestedMockPoolMaximum=64))
            report = Round(path).build()
            self.assertIn(
                {"issue": "actual-mock-setting", "ids": ["spring.datasource.hikari.maximum-pool-size", 64, 16]},
                report["measurement"]["issues"],
            )
            deployment = path / "snapshot/deployment.json"
            data = json.loads(deployment.read_text())
            data["settings"]["channel"]["settings"]["spring.datasource.hikari.maximum-pool-size"] = 64
            write(deployment, data)
            self.assertEqual([], Round(path).build()["measurement"]["issues"])

    def test_issue_commit_durations_without_client_ticket_get(self):
        with TemporaryDirectory() as tmp:
            p = Path(tmp)
            f = RawFixture(p)
            f.trial["load"]["pollAfterPayment"] = False
            write(p / "trial.json", f.trial)
            lookup = f.calls[-1]
            lookup["body"]["order"]["ticketId"] = None
            lookup["body"]["progress"] = "AWAITING_PAYMENT"
            lookup.update(plannedNs=3 * NS, sentNs=3 * NS, returnedNs=3 * NS + MS)
            pay = dict(f.row, actionId="payment-one", action="pay", method="POST", path="/api/orders/13/payments",
                       attemptId="A", status=0, body={"error": "TimeoutError"}, plannedNs=4 * NS,
                       sentNs=4 * NS, returnedNs=8 * NS)
            write(p / "client/actions.jsonl", [lookup, pay])
            write(p / "client/http.jsonl", [*f.calls, pay])
            with (p / "platform.log").open("a") as dst:
                for event in (dict(event="http_received", actionId=pay["actionId"], atNs=4 * NS),
                              dict(event="ticket_issued", orderId=13, atNs=10 * NS + MS)):
                    dst.write("BETHERE_EVAL " + json.dumps(event) + "\n")
            write(p / "clock.jsonl", [dict(ns=j * NS, monoNs=j * NS) for j in (0, 2, 68)])
            obs = dict(lastPaymentSentNs=4 * NS, lastChannelPaidNs=8 * NS, deadlineNs=68 * NS, observedNs=68 * NS)
            write(p / "client/drain.json", dict(atNs=68 * NS, issueObservation=obs))
            report = Round(p).build()
            self.assertEqual([], report["measurement"]["issues"] + report["business"]["issues"])
            metrics = report["metrics"]["paymentFulfillment"]["formal"]
            self.assertEqual((6001, 2001), (metrics["firstPaymentToIssueMs"]["p99"], metrics["paidToIssueMs"]["p50"]))
            self.assertIsNone(report["metrics"]["latencyMs"]["paidToFirstVisible"])
            self.assertEqual([], metrics["sentWithoutTicket"])

            write(p / "clock.jsonl", [dict(ns=0, monoNs=0), dict(ns=68 * NS, monoNs=67 * NS)])
            report = Round(p).build()
            self.assertEqual(0, report["metrics"]["paymentFulfillment"]["formal"]["firstPaymentToIssueMs"]["n"])
            self.assertFalse(report["measurement"]["pass"])
            write(p / "clock.jsonl", [dict(ns=j * NS, monoNs=j * NS) for j in (0, 2, 68)])
            repeated = dict(lookup, sentNs=8 * NS, action="ticket-poll-2", actionId="forbidden")
            write(p / "client/http.jsonl", [*f.calls, pay, repeated])
            report = Round(p).build()
            self.assertIn("unexpected-ticket-poll", {i["issue"] for i in report["measurement"]["issues"]})
            write(p / "client/http.jsonl", [*f.calls, pay])

            platform = json.loads((p / "snapshot/platform.json").read_text())
            platform["tickets"].clear()
            write(p / "snapshot/platform.json", platform)
            obs["observedNs"] -= 1
            write(p / "client/drain.json", dict(atNs=68 * NS, issueObservation=obs))
            report = Round(p).build()
            metrics = report["metrics"]["paymentFulfillment"]["formal"]
            self.assertEqual(([f.rid], [f.rid], 0), (metrics["paidWithoutTicket"], metrics["sentWithoutTicket"],
                                                      metrics["firstPaymentToIssueMs"]["n"]))
            self.assertFalse(report["business"]["pass"])
            self.assertIn("incomplete-issue-observation", {i["issue"] for i in report["measurement"]["issues"]})

    def test_synthetic_defects_return_ids_and_preserve_failed_report(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            f = RawFixture(p)
            platform = json.loads((p / "snapshot/platform.json").read_text())
            channel = json.loads((p / "snapshot/channel.json").read_text())
            platform["attempts"][0]["attempt_id"] = "WRONG"
            platform["tickets"].append(dict(platform["tickets"][0], id=99))
            platform["buckets"][0]["remaining_quantity"] = 1
            platform["refunds"].append(
                dict(
                    order_id=13,
                    payment_id="P",
                    transaction_id="C",
                    refund_id="F",
                    amount_cents=18000,
                    refunded_at=11,
                )
            )
            platform["requests"].append(
                dict(platform["requests"][0], request_id="STUCK", status="PENDING", completed_at=None)
            )
            write(p / "snapshot/platform.json", platform)
            write(p / "snapshot/channel.json", channel)
            write(p / "client/http.jsonl", f.calls[1:])
            report = Round(p).build()
            causes = {r["issue"] for r in report["business"]["issues"]}
            self.assertTrue(
                {
                    "paid-attempt-mismatch",
                    "duplicate-ticket-for-order",
                    "source-bucket-balance",
                    "platform-refund-without-channel-refund",
                    "undrained-request",
                }
                <= causes
            )
            self.assertIn({"issue": "undrained-request", "ids": ["STUCK"]}, report["business"]["issues"])
            self.assertEqual("omitted-action", report["measurement"]["issues"][0]["issue"])
            self.assertFalse(report["measurement"]["pass"])

    def test_missing_wire_hit_is_distinct_from_ledger_success(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            s = Round(p)
            s.trial["fault"] = dict(kind="mock-pay", start=0, duration=1)
            write(p / "wire-window.json", dict(kind="mock-pay", startNs=NS, endNs=2 * NS))
            events = [
                dict(event="window-open", kind="mock-pay", ns=NS),
                dict(event="wire", kind="mock-pay", blocked=False, id="P", ns=NS + 1),
                dict(event="window-close", kind="mock-pay", ns=2 * NS),
            ]
            write(p / "proxy.jsonl", events)
            wire_window(s)
            self.assertIn({"issue": "fault-not-hit", "ids": ["mock-pay"]}, s.invalid)
            self.assertEqual([], s.incorrect)
            events[1]["blocked"] = True
            write(p / "proxy.jsonl", events)
            src = Round(p)
            src.trial["fault"] = s.trial["fault"]
            wire_window(src)
            self.assertEqual([], src.invalid)
            events.insert(2, dict(event="wire", kind="mock-pay", blocked=False, id="LEAK", ns=NS + 2))
            events[-1]["ns"] = NS + 3
            write(p / "proxy.jsonl", events)
            wire_window(src)
            self.assertTrue(
                {"fault-window-wrong-second", "unblocked-target-wire"} <= {i["issue"] for i in src.invalid}
            )

    def test_dispatch_group_uses_warmup_origin_and_ignores_unsent_timestamp(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            f = RawFixture(p)
            s = Round(p)
            r = dict(f.row, phase="warmup", offsetUs=-100, actionId="W")
            s.plan = [r]
            s.actions = []
            s.run["warmupEpochNs"] = 500 * NS
            planned = 500 * NS - 100000
            s.calls = [
                dict(r, plannedNs=planned, sentNs=planned + 1, returnedNs=planned + 5, status=200, path="")
            ]
            s.received["W"] = 1
            self.assertLess(s.traffic()["warmup/purchase"]["lagMs"]["p99"], 0.001)
            s.calls[0]["sentNs"] = None
            self.assertEqual(0, s.traffic()["warmup/purchase"]["sent"])

    def test_jumped_clock_suppresses_cross_clock_samples(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            write(p / "clock.jsonl", [dict(ns=NS, monoNs=NS), dict(ns=2 * NS, monoNs=2 * NS + 11 * MS)])
            s = Round(p)
            self.assertFalse(s.clock_ok)
            self.assertIsNone(lock_window(s, s.stages(), NS, 2 * NS))
            self.assertEqual(0, s.build()["metrics"]["latencyMs"]["paidToFirstVisible"]["n"])

    def test_optional_absence_does_not_hide_incomplete_broker_history_or_partial_overlap(self):
        starts = [dict(monoNs=i, actionId=i) for i in range(8)]
        ends = [dict(monoNs=i + 10, actionId=i) for i in range(8)]
        ev = dict(x_start=starts, x_end=ends)
        self.assertTrue(overlap(ev, "x", set(range(8))))
        ends[0]["monoNs"] = 7
        self.assertFalse(overlap(ev, "x", set(range(8))))
        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            write(p / "broker-queues.json", [dict(q=n, begin=0, end=int(n == 0), read=0) for n in range(8)])
            write(p / "broker.jsonl", [])
            s = Round(p)
            read_broker(s)
            self.assertEqual("broker-offset-gap", s.invalid[-1]["issue"])

    def test_fallback_denominator_and_cross_window_cohort(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            f = RawFixture(p)
            s = Round(p)
            s.trial["arm"] = "enabled"
            pc = dict(
                action="pending-get",
                requestId=f.rid,
                expectedOrderId=13,
                expectedTicketId=None,
                expectedPaymentDeadline="D",
                expectedSessionId=5,
                accountId=1,
            )
            plans = [dict(pc, actionId=i) for i in range(3)]
            response = dict(
                requestId=f.rid,
                status="SUCCEEDED",
                progress="AWAITING_PAYMENT",
                sessionId=5,
                order=dict(
                    id=13,
                    userId=1,
                    purchaseRequestId=f.rid,
                    sessionId=5,
                    status="AWAITING_PAYMENT",
                    paymentDeadline="D",
                ),
            )
            s.frozen = plans
            s.formal = [
                dict(plans[0], sentNs=0, returnedNs=100 * MS, status=200, body=response),
                dict(plans[1], sentNs=NS, returnedNs=5 * NS, status=0, body={}),
            ]
            s.purchases = []
            fallback(s)
            m = s.extra["fallback"]["pending-get"]
            self.assertEqual(
                (3, 2, 1, 0.5, 100),
                (m["planned"], m["sent"], m["correct"], m["correctRate"], m["correctMs"]["p99"]),
            )
            response["progress"] = "ISSUED"
            fallback(s)
            self.assertEqual(0, s.extra["fallback"]["pending-get"]["correct"])
            rows = s.stages()
            inside = lock_window(s, rows, NS, 2 * NS)
            later = lock_window(s, rows, 2 * NS, 3 * NS)
            self.assertEqual(
                (0, 1, [f.rid]),
                (inside["commitCount"], inside["acceptedStarts"], inside["startsDecidedLater"]),
            )
            self.assertEqual(
                (1, 0, [f.rid]),
                (later["commitCount"], later["acceptedStarts"], later["earlierStartsCommittedInWindow"]),
            )

    def test_directed_success_receipt_cannot_replace_missing_identity_proof(self):
        from bt_score_directed import directed

        with TemporaryDirectory() as d:
            path = Path(d)
            RawFixture(path)
            s = Round(path)
            stages = s.stages()
            for batch, case in (
                ("bt-001", "last-device"),
                ("bt-001", "dual-accepted"),
                ("bt-001", "checkin-race"),
                ("bt-001", "issue-replay"),
                ("bt-005", "last-return"),
            ):
                with self.subTest(case=case):
                    s.trial = trial_config(batch, 1, "directed", case)
                    s.batch = batch
                    s.incorrect.clear()
                    s.case = {"case": case, "passed": True, "samples": [{}], "issues": []}
                    directed(s, stages)
                    self.assertTrue(s.incorrect)
                    self.assertTrue(any(not proof["pass"] for proof in s.extra["directedEvidence"]))

    def test_fallback_correlates_gate_and_budget_to_real_rows(self):
        from bt_score_fallback import checkins, sql_per_original, recovery_purchase

        with TemporaryDirectory() as directory:
            p = Path(directory)
            f = RawFixture(p)
            s = Round(p)
            s.trial["arm"] = "enabled"
            write(p / "client/fixtures.json", dict(sessionId=2, gateSessionId=5))
            gate = dict(
                action="gate",
                actionId="G",
                checkInNo="C",
                requestId="G-ORIG",
                accountId=f.row["accountId"],
                expectedSessionId=5,
                expectedTicketId=47,
                expectedOrderId=13,
                status=200,
                body={"requestNo": "C", "ticketId": 47},
                sentNs=NS,
                returnedNs=NS + MS,
            )
            s.formal = [gate]
            s.receipts["C"] = {"ticket_id": 47}
            self.assertEqual(1, checkins(s, {"G": gate})["correct"])
            gate["body"]["requestNo"] = "ANOTHER"
            self.assertEqual(0, checkins(s, {"G": gate})["correct"])
            self.assertIn("outage-gate-unconfirmed", [i["issue"] for i in s.incorrect])
            c = f.calls[0]
            s.formal = [c]
            s.event["lookup_rejected"].append({"branch": "post", "requestId": f.rid, "bypass": False})
            s.event["entry_sql"].append(
                {"actionId": c["actionId"], "requestId": f.rid, "statement": "purchase_request"}
            )
            sql_per_original(s)
            recovery_purchase(s)
            self.assertTrue(
                {"post-outage-new-purchase-count", "fallback-permit-sql-mismatch"}
                <= {i["issue"] for i in s.invalid}
            )

    def test_otel_zero_samples_requires_actual_agent_sampler_and_collector(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            self.assertEqual(Round(p).build()["metrics"]["otel"]["status"], "enabled-zero-samples")
            rt = json.loads((p / "runtime.json").read_text())
            rt["actualOtel"] = {}
            write(p / "runtime.json", rt)
            (p / "platform.log").write_text("")
            (p / "otel/after.prom").write_text(
                "otelcol_process_uptime_seconds_total 1.0\notelcol_receiver_accepted_spans_total 1\n"
            )
            report = Round(p).build()
            issues = {i["issue"] for i in report["measurement"]["issues"]}
            self.assertTrue(
                {"actual-otel-sampler", "otel-agent-initialization-or-export", "otel-span-count-mismatch"}
                <= issues
            )
            self.assertEqual(report["metrics"]["otel"]["status"], "unverified")

    def test_clock_and_resource_samples_cover_the_observed_window(self):
        from bt_score_sampling import coverage

        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            write(p / "clock.jsonl", [dict(ns=i, monoNs=i) for i in (0, 250 * MS)])
            self.assertFalse(Round(p).clock_ok)
        check = lambda r: "waits" in r
        rows = [dict(ns=i * NS, waits=[]) for i in range(6)]
        self.assertTrue(coverage(rows, NS, 5 * NS, NS, check)["covered"])
        result = coverage(rows[:2] + [dict(ns=2 * NS, error="lost")] + rows[4:], NS, 5 * NS, NS, check)
        self.assertFalse(result["covered"])
        self.assertEqual(result["errors"][0]["error"], "lost")
        self.assertEqual(len(result["unobservedIntervals"]), 1)

    def test_payment_120s_and_natural_deadline_are_distinct(self):
        from bt_score_payment import final_drain

        with TemporaryDirectory() as directory:
            p = Path(directory)
            f = RawFixture(p)
            s = Round(p)
            s.trial["fault"] = {"kind": "mock-pay"}
            stages = s.stages()
            r = stages[f.rid]
            t = 5 * NS
            r.update(deadlineNs=200 * NS, issuedNs=130 * NS)
            before = dict(
                dbReadNs=t + 120 * NS,
                requestId=f.rid,
                orderId=r["orderId"],
                paymentId=r["paymentId"],
                paymentDeadlineNs=r["deadlineNs"],
                status="PAYMENT_VERIFYING",
            )
            final = dict(
                before,
                dbReadNs=t + 129 * NS,
                status=r["orderStatus"],
                ticketId=r["ticketId"],
                issuedNs=r["issuedNs"],
            )
            write(p / "proxy.jsonl", [dict(event="window-close", ns=t, kind="mock-pay")])
            write(
                p / "client/payment-recovery-window.json",
                dict(
                    scheduledNs=t + 120 * NS,
                    queryStartedNs=t + 120 * NS,
                    queryFinishedNs=t + 121 * NS,
                    originals=[before],
                ),
            )
            after = dict(
                startedNs=t + 122 * NS,
                finishedNs=t + 130 * NS,
                originals=[final],
                overdueOriginals=[],
                latestDeadlineGraceNs=r["deadlineNs"] + 60 * NS,
            )
            write(p / "client/payment-final-drain.json", after)
            final_drain(s, stages)
            self.assertEqual([f.rid], s.extra["paymentRecoveryWindows"]["awaitingDecisionAt120s"])
            self.assertEqual([], s.invalid + s.incorrect)
            after["originals"][0]["issuedNs"] = r["deadlineNs"] + 61 * NS
            write(p / "client/payment-final-drain.json", after)
            final_drain(s, stages)
            self.assertIn("payment-drain-overdue-roster", {i["issue"] for i in s.invalid})
            self.assertIn("payment-undecided-by-own-deadline-plus-grace", {i["issue"] for i in s.incorrect})

    def test_absent_runtime_in_smoke_is_identified(self):
        with TemporaryDirectory() as d:
            p = Path(d)
            RawFixture(p)
            (p / "runtime.json").unlink()
            report = Round(p).build()
            self.assertFalse(report["measurement"]["pass"])
            self.assertIn({"issue": "missing-file", "ids": ["runtime.json"]}, report["measurement"]["issues"])

    def test_mock_receipt_uses_service_clock_before_ledger(self):
        with TemporaryDirectory() as d:
            p = Path(d) / "services.log"
            p.write_text(
                "mock-channel-1 | 1970-01-01T08:00:02.123+08:00 INFO [x] com.bethere.mock.ChannelHttp : operation=pay payment=P attempt=A\n"
            )
            self.assertEqual(list(mock_receipts(p)), [dict(paymentId="P", attemptId="A", atNs=2123000000)])

    def test_polling_workloads_cannot_form_a_pair(self):
        reports = [
            dict(trial=trial_config("bt-002", i), inputHash="X", metrics={}, measurement={"pass": True},
                 business={"pass": True}, performance={"verdict": "pass"})
            for i in (1, 2)
        ]
        del reports[0]["trial"]["load"]["pollAfterPayment"]
        group = compare(reports)["groups"][0]
        self.assertEqual(("different-ticket-polling", []), (group["status"], group["comparisons"]))

    def test_healthy_aggregate_uses_each_matrix_and_requires_complete_pairs(self):
        def reports(matrix, numbers):
            return [
                dict(trial=trial_config("bt-002", i, matrix=matrix), inputHash="same",
                     measurement={"pass": True}, business={"pass": True}, performance={"verdict": "pass"},
                     metrics={"environment": {"matrixSize": matrix} if matrix == 40 else {},
                              "windows": {"formal": {"commitCount": i}}})
                for i in numbers
            ]

        new = reports(40, [1, 2, 5, 6])
        old = reports(80, [1, 2, 5, 6, 9, 10])
        mixed = compare(old + new)
        self.assertEqual(2, len(mixed["summary"]))
        self.assertEqual(7, mixed["healthyAimdTotalLocks"]["comparison"])
        self.assertEqual(17, mixed["healthyAimdThreePairTotalLocks"]["comparison"])
        self.assertIsNone(compare(new[:-1])["healthyAimdTotalLocks"])
        self.assertIsNone(compare(old[:-1])["healthyAimdThreePairTotalLocks"])
        inherited = compare([dict(r, matrixSize=40) for r in old[:4]])
        self.assertEqual(mixed["healthyAimdTotalLocks"], inherited["healthyAimdTotalLocks"])
        self.assertIsNone(inherited["healthyAimdThreePairTotalLocks"])
        partial = compare([old[0], new[1]])["groups"]
        self.assertEqual(["incomplete-or-ambiguous"] * 2, [g["status"] for g in partial])

    def test_comparison_excludes_invalid_round_and_duplicate_rerun(self):
        def make(i, calls):
            return dict(
                trial=trial_config("bt-007", i),
                inputHash="X",
                measurement={"pass": True},
                business={"pass": True},
                performance={"verdict": "pass"},
                metrics={"wire": {"blockedCalls": calls}},
            )

        enabled, bypass = make(1, 3), make(2, 9)
        pair = compare([enabled, bypass])["groups"][0]
        self.assertAlmostEqual(100 * (9 - 3) / 9, pair["comparisons"][0]["metrics"]["wireReductionPercent"])
        bypass["measurement"]["pass"] = False
        pair = compare([enabled, bypass])["groups"][0]
        self.assertEqual("invalid-measurement", pair["status"])
        self.assertNotIn("wireReductionPercent", pair["comparisons"][0]["metrics"])
        self.assertEqual("incomplete-or-ambiguous", compare([enabled, bypass, bypass])["groups"][0]["status"])


if __name__ == "__main__":
    unittest.main()
