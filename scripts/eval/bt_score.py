#!/usr/bin/env python3
"""从一场 BeThere 的原始回执重建报告，或按原计划比较多场报告。仅使用 Python 标准库。"""

import argparse
from collections import Counter, defaultdict
from decimal import Decimal
from hashlib import sha256
import json
import re
from pathlib import Path
import sys

import bt_mock
from bethere_ledger import (CHANNEL, OUTCOME_PLATFORM, OUTCOME_SETTING, OUTCOME_STORE, PLATFORM, clock_check,
                            outcome_status, payable_orders, verify)
from bt_plan import FAST_RUN_PROFILE, active_run_profile, experiment_b_long, issue_observation_seconds, payment_post

NS = 1_000_000_000
MS = 1_000_000
CAPACITY_REQUEST_EVENTS = {"accepted", "lock_committed", "lock_tx_start", "lock_failed"}
CAPACITY_EVENTS = CAPACITY_REQUEST_EVENTS | {
    "acceptance_batch", "broker_store", "issue_recovered", "message_applied", "mq_acceptance",
    "notice_committed", "notice_fast_ack", "outbox_published", "payment_confirmed", "reserve_overload",
    "ticket_issued",
}


def distribution(values, limit=None):
    ordered = sorted(x for x in values if x is not None)
    size = len(ordered)
    return {
        "n": size,
        "p50": ordered[(size * 50 + 99) // 100 - 1] if size else None,
        "p99": ordered[(size * 99 + 99) // 100 - 1] if size else None,
        "max": ordered[-1] if size else None,
        "over": sum(x > limit for x in ordered) if limit is not None else None,
    }


def delta_ms(end, start):
    return (end - start) / MS if end is not None and start is not None else None


def db_ns(value):
    return None if value is None else int(Decimal(str(value)) * NS)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def jsonl(path):
    with path.open(encoding="utf-8") as src:
        for n, line in enumerate(src, 1):
            try:
                yield json.loads(line)
            except ValueError as exc:
                raise ValueError(f"{path}:{n}: {exc}") from exc


def platform_events(path, agent):
    from bt_score_otel import agent_line

    marker = "BETHERE_EVAL "
    with path.open(encoding="utf-8") as src:
        for number, line in enumerate(src, 1):
            if marker not in line:
                agent_line(agent, line, number)
            else:
                yield json.loads(line.split(marker, 1)[1])


def index(rows, key):
    return {row[key]: row for row in rows}


def group(rows, key):
    by_key = defaultdict(list)
    for row in rows:
        by_key[row.get(key)].append(row)
    return by_key


def body(call):
    data = call.get("body")
    return data if isinstance(data, dict) else {}


def in_window(ns, start, end):
    return ns is not None and start <= ns < end


def first(rows, key):
    return min((r[key] for r in rows if r.get(key) is not None), default=None)


def accepted_original(row):
    return row["acceptedNs"] is not None or row.get("mqAcceptedNs") is not None


def identity(row):
    return row["actionId"]


def lane(row):
    return re.sub(r"-[0-9]+$", "", row["action"])


class Round:
    """计量缺证、已证实的业务错误与性能目标分别汇总。"""

    def __init__(self, root):
        self.root = root
        self.invalid = []
        self.incorrect = []
        self.thresholds = {}
        self.extra = {}
        self.trial = read_json(root / "trial.json")
        self.run_profile = active_run_profile(self.trial)
        if "capacity" in self.trial:
            from bt_plan import validate_capacity_trial

            validate_capacity_trial(self.trial)
        self.capacity = "capacity" in self.trial
        self.batch = self.trial["batch"]
        runtime = root / "runtime.json"
        runtime_data = read_json(runtime) if runtime.is_file() else {}
        deployment_file = root / "snapshot/deployment.json"
        deployment = read_json(deployment_file) if deployment_file.is_file() else {}
        platform_settings = deployment.get("settings", {}).get("platform", {}).get("settings", {})
        self.mock_memory = (bool(runtime_data.get("mockLedgerFormat"))
                            or (root / "snapshot/channel-memory.json").exists()
                            or deployment.get("settings", {}).get("channel", {}).get("settings", {})
                            .get("bethere.mock.ledger-format") == bt_mock.FORMAT)
        self.mock_snapshot_ok = not self.mock_memory
        import bt_consumer_resources as consumers
        self.payment_outbox = (self.trial.get("paymentContract") == consumers.OUTBOX
                               or platform_settings.get(consumers.PAYMENT_CONTRACT) == consumers.OUTBOX
                               or runtime_data.get("requestedApp", {}).get(consumers.PAYMENT_CONTRACT) == consumers.OUTBOX)
        self.order_outcomes = (runtime_data.get("outcomeStore") == OUTCOME_STORE
                               or platform_settings.get(OUTCOME_SETTING) == OUTCOME_STORE)
        self.broker_handoff = (self.order_outcomes
                               or runtime_data.get("requestedApp", {}).get("bethere.purchase.handoff") == "broker")
        self.poll_after_payment = self.trial["load"].get("pollAfterPayment", True)
        directed = self.trial["kind"] == "directed"
        self.case = self.file("client/case.json", {}) if directed else {}
        # 定向组件只产生逐单和测试回执，没有常规定速到达计划。
        self.run = (
            read_json(root / "client/run.json")
            if (root / "client/run.json").is_file()
            else {"epochNs": self.case.get("startedNs", 0), "stopNs": self.case.get("endedNs", 0)}
        )
        if not directed and not (root / "client/run.json").is_file():
            self.problem("missing-file", "client/run.json")
        self.begin = self.run["epochNs"]
        self.end = self.begin + self.trial["load"]["formalSeconds"] * NS
        self.stop = self.run.get("stopNs", self.end)
        self.plan = (
            list(self.rows("client/plan.jsonl"))
            if not directed or (root / "client/plan.jsonl").exists()
            else []
        )
        self.actions = list(self.rows("client/actions.jsonl"))
        self.calls = list(self.rows("client/http.jsonl"))
        self.call_by_request = group(self.calls, "requestId")
        self.event = defaultdict(list)
        self.received = Counter()
        self.arrived_ns = {}
        self.event_by_request = defaultdict(lambda: defaultdict(list))
        self.agent = {"versions": [], "exportErrorLines": []}
        for e in self.rows("platform.log", parser=lambda path: platform_events(path, self.agent)):
            name = e["event"]
            if name == "http_received":
                aid = e.get("actionId")
                self.received[aid] += 1
                self.arrived_ns[aid] = e["atNs"]
            elif name != "http_finished":
                if not self.capacity or name in CAPACITY_EVENTS:
                    self.event[name].append(e)
                elif name in ("admission_control", "admission_paused") and (experiment_b_long(self.trial) or "final" in self.trial):
                    self.event[name].append(e)
                if not self.capacity or name in CAPACITY_REQUEST_EVENTS:
                    self.event_by_request[str(e.get("requestId", e.get("businessId")))][name].append(e)
        from bethere_ledger import OUTBOX_PLATFORM
        platform_schema = OUTBOX_PLATFORM if self.payment_outbox else OUTCOME_PLATFORM if self.order_outcomes else PLATFORM
        self.platform = self.file("snapshot/platform.json", {k: [] for k in platform_schema})
        self.channel = self.file("snapshot/channel.json", {k: [] for k in CHANNEL})
        self.missing_tables = []
        for db, name, schema in ((self.platform, "platform", platform_schema), (self.channel, "channel", CHANNEL)):
            for table_name in schema.keys() - db.keys():
                self.missing_tables.append((name, table_name))
                self.problem("missing-snapshot-table", name, table_name)
                db[table_name] = []
            for table in db.values():
                for row in table:
                    for key, value in row.items():
                        if value is not None and (
                            key.endswith("_at")
                            or key in ("deadline", "payment_deadline", "admission_start", "admission_end")
                        ):
                            row[key] = Decimal(str(value))
        self.requests = index(self.platform.get("requests", ()), "request_id")
        order_rows = self.platform["orders"]
        self.decisions = index(order_rows, "purchase_request_id") if self.order_outcomes else {}
        self.orders = index(payable_orders(order_rows) if self.order_outcomes else order_rows, "purchase_request_id")
        self.tickets = index(self.platform["tickets"], "order_id")
        self.pay = index(self.platform["payments"], "order_id")
        self.channels = index(self.channel["channel"], "payment_id")
        self.receipts = index(self.platform["checkins"], "request_no")
        self.clock_ok = self.check_clocks()
        if self.mock_memory:
            self.check_mock_evidence(runtime_data)
        self.frozen = [x for x in self.plan if x["phase"] == "formal"]
        self.formal = [x for x in self.calls if x["phase"] == "formal" and x.get("sentNs") is not None]
        self.purchases = [x for x in self.formal if x["action"] == "purchase"]
        self.targets = {r["requestId"] for r in self.frozen if r.get("target") and r["action"] == "purchase"}
        self.new_plan = {r["requestId"]: r for r in self.plan if r["action"] == "purchase"}
        self.probe_locks = {
            r: sorted(events["lock_committed"], key=lambda e: e["atNs"])
            for r, events in self.event_by_request.items()
            if events.get("lock_committed")
        }

    def check_mock_evidence(self, runtime):
        raw = self.file("snapshot/channel-memory.json", {})
        transport = self.file("snapshot/channel-transport.json", {})
        end_clock = self.file("snapshot/clocks.json", {}).get("channel", {})
        try:
            issues = list(bt_mock.evidence_issues(raw, transport, runtime, end_clock))
            normalized = bt_mock.ledger(raw)
            for name, rows in normalized.items():
                if self.capacity:
                    # 大场逐行核对，避免同时构造两份完整的账本序列化字符串。
                    channel = self.channel[name]
                    different = len(rows) != len(channel) or any(
                        json.dumps(a, default=str, sort_keys=True) != json.dumps(b, default=str, sort_keys=True)
                        for a, b in zip(rows, channel)
                    )
                else:
                    different = json.dumps(rows, default=str, sort_keys=True) != json.dumps(
                        self.channel[name], default=str, sort_keys=True
                    )
                if different:
                    issues.append("snapshot-normalization-" + name)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            issues = ["snapshot-evidence-incomplete"]
        for issue in issues:
            self.problem(issue, "mock-channel")
        self.mock_snapshot_ok = not issues

    def problem(self, code, *ids, business=False):
        (self.incorrect if business else self.invalid).append({"issue": code, "ids": list(ids)})

    def rows(self, name, parser=jsonl):
        path = self.root / name
        if not path.is_file():
            self.problem("missing-file", name)
            return ()
        return parser(path)

    def file(self, name, default):
        path = self.root / name
        if not path.is_file():
            self.problem("missing-file", name)
            return default
        return read_json(path)

    def check_clocks(self):
        clocks = self.file("snapshot/clocks.json", {})
        points = list(self.rows("clock.jsonl"))

        def realtime(sample):
            return sample.get("realtimeNs", sample["ns"])

        offsets = [realtime(row) - row["monoNs"] for row in points if "monoNs" in row]
        gaps = [abs(right - left) / MS for left, right in zip(offsets, offsets[1:])]
        span = (max(offsets) - min(offsets)) / MS if offsets else None
        samples = [realtime(r) for r in points if "monoNs" in r]
        # 采集器每 250 ms 取一次时间对；覆盖到本轮停发或定向观察终点所在的采样周期。
        start, end = self.begin, self.stop
        if not self.poll_after_payment:
            start = self.run.get("warmupStartNs", start)
            drain = self.file("client/drain.json", {})
            observed = (drain.get("issueObservation") or {}).get("observedNs", 0)
            if self.run_profile != FAST_RUN_PROFILE or type(observed) is int:
                end = max(end, observed)
        covers = bool(
            samples and min(samples) <= start + 250 * MS and max(samples) >= end - 250 * MS
        )
        ok = bool(
            covers and gaps and len(offsets) == len(points) and max(gaps) <= 10 and clock_check(clocks, 10)
        )

        if self.mock_memory:
            initial = self.file("runtime.json", {}).get("mockClockStart", {})
            ok = ok and bool(initial) and all(
                abs(initial.get(bound, float("inf"))) <= 10 for bound in ("lowMs", "highMs")
            )

        if not ok:
            self.problem("clock-not-calibrated")
        self.extra["clock"] = {
            "accepted": ok,
            "databaseBoundsMs": clocks,
            "coversRun": covers,
            "firstSampleNs": min(samples, default=None),
            "lastSampleNs": max(samples, default=None),
            "offsetRangeMs": span,
            "jumpMs": distribution(gaps, 10),
        }
        return ok

    def threshold(self, name, value, limit, minimum=False):
        ok = None if value is None else (value >= limit if minimum else value <= limit)
        self.thresholds[name] = {"actual": value, "minimum" if minimum else "maximum": limit, "pass": ok}

    def traffic(self):
        plan = {}
        for row in self.plan + self.actions:
            aid = identity(row)
            if aid in plan:
                self.problem("duplicate-planned-action", aid)
            plan[aid] = row
        sent = {}
        for call in self.calls:
            aid = identity(call)
            if call.get("sentNs") is None:
                continue
            if aid in sent:
                self.problem("duplicate-sent-action", aid)
            sent[aid] = call
            expected = plan.get(aid)
            if not expected:
                self.problem("unplanned-action", aid)
            elif any(
                call.get(k) != expected.get(k)
                for k in ("requestId", "accountId", "attemptId", "phase", "action")
            ):
                self.problem("changed-action-identity", aid, expected["requestId"])
        groups = defaultdict(
            lambda: {
                "planned": 0,
                "sent": 0,
                "serverReceived": 0,
                "responses": 0,
                "noResponse": [],
                "omitted": [],
                "lagMs": [],
                "perSecond": defaultdict(Counter),
            }
        )
        if getattr(self, "payment_outbox", False):
            bad_auth = Counter((r["phase"], lane(r)) for r in sent.values()
                               if r["phase"] in ("warmup", "formal", "valley") and r["status"] in (401, 403))
            for (phase, action), count in sorted(bad_auth.items()):
                self.problem("planned-authentication-rejected", phase, action, count)
        for aid in sorted(plan.keys() | sent.keys()):
            row = plan.get(aid) or sent[aid]
            if not self.poll_after_payment and lane(row) == "ticket-poll":
                self.problem("unexpected-ticket-poll", row["requestId"], aid)
            g = groups[row["phase"] + "/" + lane(row)]
            epoch = self.run.get("warmupEpochNs", self.begin) if row["phase"] == "warmup" else self.begin
            expect = row["plannedNs"] if "plannedNs" in row else epoch + row["offsetUs"] * 1000
            second = (expect - self.begin) // NS
            if aid in plan:
                g["planned"] += 1
                g["perSecond"][second]["planned"] += 1
            call = sent.get(aid)
            if call is None:
                g["omitted"].append(aid)
                self.problem("omitted-action", aid, row["requestId"])
                continue
            g["sent"] += 1
            g["perSecond"][(call["sentNs"] - self.begin) // NS]["sent"] += 1
            g["lagMs"].append(delta_ms(call["sentNs"], expect))
            g["serverReceived"] += self.received[aid]
            if aid in self.arrived_ns and self.clock_ok:
                g["perSecond"][(self.arrived_ns[aid] - self.begin) // NS]["serverReceived"] += self.received[
                    aid
                ]
            if call.get("path", "").startswith("/api/") and self.received[aid] != 1:
                self.problem("server-receipt-count", aid, self.received[aid])
            if call["status"] and call.get("returnedNs") is not None:
                g["responses"] += 1
            else:
                g["noResponse"].append(aid)
        for name, g in groups.items():
            g["lagMs"] = distribution(g["lagMs"], 20)
            g["omitted"].sort()
            g["noResponse"].sort()
            if (
                self.trial["kind"] in ("formal", "rerun", "prerun")
                and name.split("/", 1)[0] in ("warmup", "formal", "valley")
                and g["lagMs"]["n"]
                and g["lagMs"]["p99"] > 20
            ):
                self.problem("dispatch-p99", name, g["lagMs"]["p99"])
        if not self.plan and self.trial["kind"] != "directed":
            self.problem("empty-plan")
        return dict(sorted(groups.items()))

    def stages(self):
        stages = {}
        registration = {}
        if self.broker_handoff and not self.order_outcomes:
            from bt_score_handoff import registration_commit_times

            registration = registration_commit_times(self.event["acceptance_batch"])
        confirms = group(self.event["payment_confirmed"], "orderId")
        issues = group(self.event["ticket_issued"], "orderId")
        notices = index(self.platform["notices"], "notice_id")
        paid_attempts = defaultdict(set)
        for a in self.channel["channel_attempts"]:
            if a["result"] == "PAID":
                paid_attempts[a["payment_id"]].add(a["attempt_id"])
        for rid in sorted((self.new_plan.keys() | self.call_by_request.keys()) - {None}):
            calls = self.call_by_request.get(rid, [])
            active_calls = [c for c in calls if c.get("sentNs") is not None and c["phase"] != "fixture"]
            polls = sorted(
                (
                    c
                    for c in active_calls
                    if c.get("method") == "GET" and c.get("path") == f"/api/purchase-requests/{rid}"
                ),
                key=lambda c: c["sentNs"],
            )
            for c in polls:
                if c["status"] == 200 and body(c).get("requestId") != rid:
                    self.problem("wrong-original-on-get", rid, c["actionId"], business=True)
            for left, right in zip(polls, polls[1:]):
                if left.get("returnedNs") and right["sentNs"] < left["returnedNs"]:
                    self.problem("overlapping-original-get", rid, left["actionId"], right["actionId"])
            get = sorted(
                (
                    c
                    for c in active_calls
                    if c.get("method") == "GET" and c["status"] == 200 and body(c).get("requestId") == rid
                ),
                key=lambda c: c["returnedNs"],
            )
            order = self.orders.get(rid, {})
            oid = order.get("id")
            request = self.requests.get(rid, {})
            decision = self.decisions.get(rid, {})
            owner = decision if self.order_outcomes else request
            status = outcome_status(decision) if self.order_outcomes else request.get("status")
            age = next((e["atNs"] for e in self.event_by_request[rid]["accepted"]), None)
            p = self.pay.get(oid, {})
            channel = self.channels.get(p.get("payment_id"), {})
            ticket = self.tickets.get(oid, {})
            submit = [x for x in active_calls if x["action"] == "purchase"]
            clicks = [x for x in active_calls if x["action"] in ("pay", "payment", "restore-pay")]
            first_pay = first(clicks, "sentNs")
            if not self.poll_after_payment and first_pay is not None:
                for c in polls:
                    smoke_read = self.trial["kind"] == "smoke" and c["action"] == "smoke-ticket-get"
                    if c["sentNs"] >= first_pay and not smoke_read and lane(c) != "ticket-poll":
                        self.problem("unexpected-post-payment-get", rid, identity(c))
            if (
                clicks
                and channel.get("paid_at") is not None
                and not (paid_attempts[p["payment_id"]] & {c.get("attemptId") for c in clicks})
            ):
                self.problem("wrong-paid-attempt-for-planned-click", rid, business=True)
            send = first(submit, "sentNs")
            for c in submit:
                if c["status"] == 202 and (body(c).get("requestId") != rid
                        or (not self.order_outcomes and request.get("accepted_at") is None)
                        or (owner and (owner.get("account_id") != c.get("accountId")
                                       or owner.get("session_id") != body(c).get("sessionId")))):
                    self.problem("202-without-matching-acceptance", rid, identity(c), business=True)
                if (
                    body(c).get("code") in ("BUSY", "NO_QUOTA_AVAILABLE")
                    and (age if self.order_outcomes else request.get("accepted_at")) is not None
                ):
                    self.problem("rejected-new-request-was-accepted", rid, business=True)
            seen_lock = seen_ticket = None
            for c in get:
                answer = body(c)
                got = answer.get("order") or {}
                if got and (
                    got.get("id") != oid
                    or got.get("userId") != owner.get("account_id")
                    or got.get("purchaseRequestId") != rid
                    or got.get("sessionId") != owner.get("session_id")
                    or got.get("sourceBucketNo") != order.get("source_bucket_no")
                    or got.get("priceCents") != order.get("price_cents")
                    or (got.get("ticketId") is not None and got["ticketId"] != ticket.get("id"))
                ):
                    self.problem("client-order-mismatch", rid, identity(c), business=True)
                if (self.order_outcomes and answer.get("status") in ("FAILED", "CLOSED")
                        and (answer["status"] != status or answer.get("failureReason") != decision.get("failure_reason")
                             or answer.get("winningRequestId") != decision.get("winning_request_id"))):
                    self.problem("client-lock-decision-mismatch", rid, identity(c), business=True)
                if seen_lock is None and (got or answer.get("status") in ("CLOSED", "FAILED")):
                    seen_lock = c["returnedNs"]
                if seen_ticket is None and got.get("ticketId") is not None:
                    seen_ticket = c["returnedNs"]
            if not owner and any(
                not self.broker_handoff or body(c).get("status") != "PENDING" or body(c).get("order") for c in get
            ):
                self.problem("visible-original-without-durable-request", rid, business=True)
            commits = self.probe_locks.get(rid, [])
            if len(commits) > 1:
                self.problem("multiple-lock-commits", rid, len(commits), business=True)
            commit = commits[0] if commits else {}
            txn_ms = delta_ms(commit.get("monoNs"), commit.get("startNs"))
            if commit and not any(
                e["txn"] == commit["txn"] for e in self.event_by_request[rid]["lock_tx_start"]
            ):
                self.problem("missing-lock-txn-start", rid, commit["txn"])
                txn_ms = None
            failures = self.event_by_request[rid]["lock_failed"]
            failure_commit = first(failures, "atNs")
            if self.order_outcomes and (len(failures) > 1 or (failure_commit is not None and status != "FAILED")):
                self.problem("failure-commit-outcome-mismatch", rid, business=True)
            if commit and (
                commit.get("bucket") != order.get("source_bucket_no") or commit.get("orderId") != oid
            ):
                self.problem("lock-commit-bucket-or-order", rid, business=True)
            planned = self.new_plan.get(rid, {})
            epoch = (
                self.run.get("warmupEpochNs", self.begin) if planned.get("phase") == "warmup" else self.begin
            )
            stages[rid] = {
                "plannedNs": epoch + planned["offsetUs"] * 1000 if planned else None,
                "serverFirstReceivedNs": self.arrived_ns.get(planned.get("actionId")),
                "phase": planned.get("phase"),
                "accountId": owner.get("account_id"),
                "sessionId": owner.get("session_id"),
                "orderId": oid,
                "plannedActionIds": [identity(c) for c in submit],
                "firstPaymentSentNs": first_pay,
                "paidAttemptIds": sorted(paid_attempts[p.get("payment_id")]),
                "failureCommitNs": failure_commit,
                "confirmedCommitNs": first(confirms[oid], "atNs"),
                "issueCommitNs": first(issues[oid], "atNs"),
                "noticeNs": db_ns(notices.get(p.get("confirmation_notice_id"), {}).get("received_at")),
                "sourceBucket": order.get("source_bucket_no"),
                "paymentId": p.get("payment_id"),
                "transactionId": channel.get("transaction_id"),
                "paidCents": channel.get("received_cents"),
                "ticketId": ticket.get("id"),
                "sentNs": send,
                "acceptedNs": db_ns(request.get("accepted_at")),
                "acceptedCommitNs": registration.get(rid) if self.broker_handoff else age,
                "lockCommitNs": commit.get("atNs"),
                "lockTxnMs": txn_ms,
                "dbLockedNs": db_ns(order.get("locked_at")),
                "dbDecidedNs": db_ns(decision.get("lock_decided_at") if self.order_outcomes else request.get("completed_at")),
                "paidNs": db_ns(channel.get("paid_at")),
                "confirmedNs": db_ns(p.get("confirmed_at")),
                "confirmationSource": p.get("confirmation_source"),
                "issuedNs": db_ns(ticket.get("issued_at")),
                "seenLockNs": seen_lock,
                "seenTicketNs": seen_ticket,
                "returnedNs": db_ns(order.get("returned_at")),
                "deadlineNs": db_ns(order.get("payment_deadline")),
                "requestStatus": status,
                "orderStatus": order.get("status"),
            }
            if self.broker_handoff:
                stages[rid]["mqAcceptedNs"] = age
            if self.order_outcomes:
                stages[rid].update(lockDecisionStatus=decision.get("status"),
                                   reservationVersion=decision.get("reservation_version"),
                                   reservedArrivalNs=db_ns(decision.get("arrived_at")),
                                   failureReason=decision.get("failure_reason"),
                                   winningRequestId=decision.get("winning_request_id"))
        return stages

    def performance(self, stages):
        purchase_ids = set(x["requestId"] for x in self.purchases)
        accepted = {
            rid: r for rid, r in stages.items() if rid in purchase_ids and accepted_original(r)
        }
        healthy = self.trial["kind"] in ("formal", "rerun", "prerun") and (
            self.batch in ("bt-003", "bt-004")
            or (self.batch == "bt-002" and self.trial["condition"] == "healthy")
        )
        entries = {
            "all": self.purchases,
            "accepted": [x for x in self.purchases if x["status"] == 202],
            "busy": [x for x in self.purchases if body(x).get("code") == "BUSY"],
        }
        entry = {
            k: distribution((delta_ms(x.get("returnedNs"), x.get("sentNs")) for x in xs), 150)
            for k, xs in entries.items()
        }
        lock_limit = self.trial.get("score", {}).get("visibleLockP99Ms", 1000)
        waits = {
            name: distribution(
                (
                    delta_ms(r["seenLockNs"], r["sentNs"])
                    for r in accepted.values()
                    if r["requestStatus"] in states
                ),
                lock_limit,
            )
            for name, states in (("success", ("SUCCEEDED",)), ("failure", ("FAILED", "CLOSED")))
        }
        unknown = sorted(k for k, r in accepted.items() if r["seenLockNs"] is None)
        timing = list(stages.values())
        paid_late = [
            p["payment_id"]
            for p in self.channel["channel"]
            if p.get("paid_at") is not None and self.clock_ok and db_ns(p["paid_at"]) >= self.stop
        ]
        late = {rid: r for rid, r in stages.items() if accepted_original(r) and rid in self.new_plan}
        unresolved = sorted(k for k, r in late.items() if r["dbDecidedNs"] is None)
        missing_commit = sorted(
            k for k, r in late.items() if (r["orderId"] is not None and not r["lockCommitNs"])
            or (self.order_outcomes and r["requestStatus"] == "FAILED" and not r["failureCommitNs"])
        )
        committed = [
            r["lockCommitNs"] or r["failureCommitNs"] or r["dbDecidedNs"]
            for r in late.values()
            if r["dbDecidedNs"] is not None
        ]
        drain = (
            max(0, delta_ms(max(committed), self.stop))
            if committed and not unresolved and not missing_commit and self.clock_ok
            else None
        )
        if missing_commit:
            self.problem("missing-commit-boundary", *missing_commit)
        if healthy:
            for k, dist in entry.items():
                self.threshold("entry-" + k, dist["p99"], 150)
            if self.batch != "bt-004":
                for k, dist in waits.items():
                    self.threshold("visible-lock-" + k, dist["p99"], lock_limit)
                if unknown:
                    self.problem("accepted-result-not-observed", *unknown, business=True)
            self.threshold("lock-drain-ms", drain, 10000)
        healthy_gate = [x for x in self.formal if x["action"] == "gate"]
        gate_success = [
            x
            for x in healthy_gate
            if x["status"] == 200
            and (saved := self.receipts.get(x["checkInNo"]))
            and body(x).get("ticketId") == saved["ticket_id"]
            and body(x).get("requestNo") == x["checkInNo"]
        ]
        if healthy_gate and healthy:
            self.threshold("first-checkin-success-rate", len(gate_success) / len(healthy_gate), 0.99, True)
            self.threshold(
                "first-checkin-p99-ms",
                distribution(delta_ms(c.get("returnedNs"), c["sentNs"]) for c in healthy_gate)["p99"],
                self.trial.get("score", {}).get("firstCheckInP99Ms", 150),
            )
        self.extra["latencyMs"] = {
            "entry": entry,
            "firstVisibleLock": {} if self.batch == "bt-004" else waits,
            "unknownAccepted": unknown,
            "undrained": unresolved,
            "missingCommitBoundary": missing_commit,
            "lockDrainMs": drain,
            "afterInputPaymentIds": paid_late,
            "paidToFirstVisible": distribution(
                delta_ms(r["seenTicketNs"], r["paidNs"])
                for r in timing
                if self.clock_ok and self.batch != "bt-004" and r["sentNs"] is not None
            ),
            "confirmToIssue": distribution(
                delta_ms(r["issueCommitNs"], r["confirmedCommitNs"])
                for r in timing
                if r["sentNs"] is not None
            ),
            "firstCheckin": {"sent": len(healthy_gate), "correct": len(gate_success)},
        }
        if self.poll_after_payment:
            waiting = [
                k for k, r in stages.items() if r["firstPaymentSentNs"] and r["paidNs"] and not r["seenTicketNs"]
            ]
            self.extra["latencyMs"]["paidButNeverSeen"] = waiting
            if healthy and waiting:
                self.problem("paid-original-ticket-not-visible", *waiting, business=True)
        if self.batch == "bt-004" or not self.poll_after_payment:
            self.extra["latencyMs"]["paidToFirstVisible"] = None
        if (self.root / "client/drain.json").exists():
            observed = self.file("client/drain.json", {})
            self.extra["driverDrain"] = observed
            if observed.get("driverErrors"):
                self.problem("driver-exceptions", observed["driverErrors"])
            # 未获知包含入口超时、可能已提交但驱动未见终态等；保留客户端的独立事实。
            self.extra["unknownToDriver"] = sorted(set(observed.get("unresolved", [])) | set(unknown))
        self.extra["overWindow"] = {
            "lock": sorted(
                k
                for k, r in late.items()
                if r["dbDecidedNs"] is None or (self.clock_ok and r["dbDecidedNs"] > self.stop + 30 * NS)
            ),
            "fulfillment": sorted(
                k
                for k, r in stages.items()
                if r["paidNs"] is not None
                and (r["issuedNs"] is None or (self.clock_ok and r["issuedNs"] > max_paid + 60 * NS))
            )
            if (max_paid := max((r["paidNs"] for r in timing if r["paidNs"] is not None), default=None))
            else [],
        }

    def payment_fulfillment(self, stages):
        """按首次购票所属阶段统计付款起发至出票提交，保留付款或履约不完整的原号。"""

        pay_limit = self.trial.get("score", {}).get("firstPaymentToIssueP99Ms")

        def duration(ids, start):
            samples = []
            if self.clock_ok:
                for rid in sorted(ids):
                    ms = delta_ms(stages[rid]["issueCommitNs"], stages[rid][start])
                    if ms < 0:
                        if not self.poll_after_payment:
                            self.problem("negative-issue-duration", rid, start)
                    else:
                        samples.append(ms)
            return distribution(samples, pay_limit if start == "firstPaymentSentNs" else None)

        ticket_counts = Counter(ticket["order_id"] for ticket in self.platform["tickets"])
        commits = Counter(event["orderId"] for event in self.event["ticket_issued"])
        phases = {}
        for phase in ("warmup", "formal", "valley"):
            rows = {rid: stages[rid] for rid, plan in self.new_plan.items() if plan["phase"] == phase}
            clicked = {rid for rid, row in rows.items() if row["firstPaymentSentNs"] is not None}
            paid = {rid for rid, row in rows.items() if row["paidNs"] is not None}
            issued = {rid for rid, row in rows.items() if row["ticketId"] is not None}
            complete = {
                rid for rid in issued & paid
                if ticket_counts[rows[rid]["orderId"]] == commits[rows[rid]["orderId"]] == 1
            }
            missing_commit = sorted(rid for rid in issued & paid if rows[rid]["issueCommitNs"] is None)
            ambiguous = sorted((issued & paid) - complete - set(missing_commit))
            if not self.poll_after_payment:
                if missing_commit:
                    self.problem("missing-ticket-issue-commit", *missing_commit)
                if ambiguous:
                    self.problem("ambiguous-ticket-issue", *ambiguous)
                if paid - clicked:
                    self.problem("missing-payment-dispatch", *sorted(paid - clicked))
            payments = [
                call for rid in clicked for call in self.call_by_request[rid]
                if call["action"] == "pay" and call.get("sentNs") is not None
            ]
            phases[phase] = dict(
                paymentSent=len(clicked), channelPaid=len(paid), paidAndIssued=len(paid & issued),
                sentWithoutTicket=sorted(clicked - issued), paidWithoutTicket=sorted(paid - issued),
                missingIssueCommit=missing_commit, ambiguousIssue=ambiguous,
                paymentNoResponse=sum(not call["status"] for call in payments),
                paymentHttpMs=distribution(
                    delta_ms(c.get("returnedNs"), c["sentNs"]) for c in payments if c["status"]
                ),
                firstPaymentToIssueMs=duration(complete & clicked, "firstPaymentSentNs"),
                paidToIssueMs=duration(complete, "paidNs"),
            )
        self.extra["paymentFulfillment"] = phases
        if pay_limit is not None:
            self.threshold("first-payment-to-issue-ms", phases["formal"]["firstPaymentToIssueMs"]["p99"], pay_limit)
        if self.poll_after_payment:
            return
        self.audit_issue_observation(stages)

    def audit_issue_observation(self, stages):
        """比对实际付款起发、最终实收及观察截止，按归档版本复算越窗。"""
        drain = self.file("client/drain.json", {})
        observation = drain.get("issueObservation") or {}
        fast = self.run_profile == FAST_RUN_PROFILE
        if fast:
            last_send = max((c["sentNs"] for c in self.calls if c.get("sentNs") is not None
                             and c["phase"] != "fixture" and payment_post(c.get("method"), c.get("path") or "")),
                            default=0)
        else:
            last_send = max((r["firstPaymentSentNs"] or 0 for r in stages.values()), default=0)
        last_paid = max((db_ns(c.get("paid_at")) or 0 for c in self.channel["channel"]), default=0)
        window = issue_observation_seconds(self.trial)
        deadline = max(last_send, last_paid) + window * NS
        observed, drain_end = observation.get("observedNs", 0), drain.get("atNs", 0)
        matching = (observation.get("lastChannelPaidNs") == last_paid
                    and observation.get("lastPaymentSentNs") == last_send
                    and observation.get("deadlineNs") == deadline)
        if fast:
            read_start = observation.get("channelReadStartedNs")
            read_end = observation.get("channelReadFinishedNs")
            complete = (all(type(stamp) is int for stamp in (read_start, read_end, observed, drain_end))
                        and max(deadline, self.stop) <= read_start <= read_end == observed <= drain_end)
            self.extra["issueObservation"] = dict(
                seconds=window, lastPaymentSentNs=last_send, lastChannelPaidNs=last_paid,
                deadlineNs=deadline, complete=matching and complete,
            )
        else:
            complete = deadline <= observed <= drain_end
        if not (matching and complete):
            self.problem("incomplete-issue-observation")
        if self.clock_ok:
            cutoff = deadline if fast else last_paid + window * NS
            over_window = sorted(
                rid for rid, row in stages.items()
                if rid in self.new_plan and row["paidNs"] is not None
                and (row["issueCommitNs"] is None or row["issueCommitNs"] > cutoff)
            )
            self.extra["overWindow"]["fulfillment"] = over_window

    def build(self):
        from bt_score_batches import batch_metrics

        ledger = verify(self.platform, self.channel, self.trial.get("expectedRefundOrderIds", ()),
                        order_outcomes=self.order_outcomes)
        self.incorrect.extend(ledger.pop("issues"))
        traffic = self.traffic()
        rows = self.stages()
        self.performance(rows)
        if self.batch in ("bt-002", "bt-003"):
            self.payment_fulfillment(rows)
        from bt_score_environment import environment

        environment(self)
        if self.broker_handoff:
            from bt_score_handoff import score_handoff

            score_handoff(self, rows)
            if self.order_outcomes:
                ledger["accepted"] = self.extra["mqAcceptance"]["confirmedOriginals"]
        if self.payment_outbox:
            from bt_score_outbox import audit
            audit(self, rows)
        batch_metrics(self, rows)
        if "capacity" in self.trial:
            from bt_capacity_score import audit as audit_capacity

            audit_capacity(self, rows)
        if (
            self.batch == "bt-009"
            and self.trial["kind"] in ("formal", "rerun", "directed")
            and self.trial["fault"]["kind"] in ("mock-pay", "mock-all")
        ):
            from bt_score_payment import final_drain

            final_drain(self, rows)
        order = sorted(self.frozen, key=lambda x: (x["offsetUs"], str(x["actionId"])))
        cols = ("phase", "action", "requestId", "accountId", "attemptId", "checkInNo", "target", "offsetUs")
        digest = sha256()
        for row in order:
            digest.update(json.dumps([row.get(k) for k in cols], separators=(",", ":")).encode() + b"\n")
        performance_flags = [v["pass"] for v in self.thresholds.values() if v["pass"] is not None]
        perf = (
            "fail"
            if False in performance_flags
            else ("unverified" if self.invalid else ("pass" if performance_flags else "not-applicable"))
        )
        if self.capacity:
            # 双端重算须使用相同的证据顺序，排除哈希种子对问题清单排序的影响。
            by_evidence = lambda row: json.dumps(row, default=str, sort_keys=True)
            self.invalid.sort(key=by_evidence)
            self.incorrect.sort(key=by_evidence)
        return {
            "schema": 1,
            "trial": self.trial,
            "inputHash": digest.hexdigest(),
            "measurement": {"pass": not self.invalid, "issues": self.invalid},
            "business": {
                "pass": not self.incorrect and self.snapshot_complete(),
                "issues": self.incorrect,
                "ledger": ledger,
            },
            "performance": {"verdict": perf, "checks": self.thresholds},
            "traffic": traffic,
            "metrics": self.extra,
            "originals": rows,
        }

    def snapshot_complete(self):
        return self.mock_snapshot_ok and not self.missing_tables and all(
            (self.root / "snapshot" / (name + ".json")).is_file() for name in ("platform", "channel")
        )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="command", required=True)
    one = sub.add_parser("round")
    one.add_argument("directory", type=Path)
    one.add_argument("--capacity-summary", type=Path)
    many = sub.add_parser("compare")
    many.add_argument("reports", type=Path, nargs="+")
    for command in (one, many):
        command.add_argument("--output", type=Path)
    args = ap.parse_args()
    if args.command == "round":
        result = Round(args.directory).build()
        if args.capacity_summary:
            from bt_capacity_score import summarize

            with args.capacity_summary.open("x", encoding="utf-8") as out:
                json.dump(summarize(result), out, ensure_ascii=False, default=str, sort_keys=True)
                out.write("\n")
    else:
        from bt_score_compare import compare

        result = compare([read_json(p) for p in args.reports])
    if args.output:
        with args.output.open("w", encoding="utf-8") as out:
            json.dump(result, out, ensure_ascii=False, default=str, sort_keys=True)
            out.write("\n")
    else:
        json.dump(result, sys.stdout, ensure_ascii=False, default=str, sort_keys=True)
        print()


if __name__ == "__main__":
    main()
