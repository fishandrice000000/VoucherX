#!/usr/bin/env python3
"""离线复核 bt-final-003/004/006 的有效正式配对，输出逐对值及降幅分布。"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import json
import re
from pathlib import Path
from statistics import median

from bethere_ledger import verify
from bt_mock import ledger as mock_ledger
from bt_final_plan import VARIABLE, identity
from bt_final_report import ROOT, hard_pause_metrics, inventory_background, observations
from bt_score import NS, body, delta_ms, in_window, jsonl, read_json

PAYMENT_BREAKER = "bethere.breaker.payment-channel."
TRANSITION_FIELDS = re.compile(r'([a-z_]+)="([^"]*)"')
CHARGE_FAILURE = re.compile(r"Channel response unknown payment=(\S+) attempt=(\S+)")
RECONCILE_FAILURE = re.compile(r"channel operation=(\S+) payment=(\S+) result=unknown")
LOG_THREAD = re.compile(r" --- \[bethere\] \[ *([^\]]+)\]")
PAYMENT_EVENTS = ("breaker_permit", "breaker_rejected", "channel_call_start", "channel_call_end",
                  "reconcile_permit", "reconcile_returned")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def attempt_for(roots, seed, arm):
    valid = []
    for root in roots:
        for path in root.glob(f"{seed}-{arm.lower()}-a[0-9]*"):
            decision = path / "decision.json"
            if decision.is_file() and (receipt := read_json(decision)).get("valid") is True:
                valid.append((path, receipt))
    if len(valid) != 1:
        raise ValueError(f"{seed} {arm}：需恰有一个有效尝试，实际为 {[str(p) for p, _ in valid]}")
    return valid[0]


def inventory_wait(directory, begin, end, planned):
    path = directory / "bucket-waits.jsonl"
    rows = [r for r in jsonl(path) if in_window(r.get("ns"), begin, end) and isinstance(r.get("waits"), list)]
    return {
        "plannedSamples": planned,
        "usableSamples": len(rows),
        "samplesWithInventoryWait": sum(any(wait.get("table") == "inventory_bucket" for wait in r["waits"])
                                        for r in rows) if rows else None,
    }


def mixed(directory, report):
    metrics = report["metrics"]
    begin = read_json(directory / "client/run.json")["epochNs"]
    seconds = report["trial"]["load"]["formalSeconds"]
    waits = inventory_wait(directory, begin, begin + seconds * NS, seconds * 4)
    recorded = metrics["bucketWait"]
    if waits["usableSamples"] != recorded["usableSamples"] or (
            waits["usableSamples"] and waits["samplesWithInventoryWait"] != recorded["samplesWithInventoryWait"]):
        raise ValueError(f"{directory}：行锁采样与原报告不一致")
    metrics["bucketWait"] = waits
    metrics["hardProtection"] = hard_pause_metrics(directory, report)
    group = report["trial"]["final"]["group"]
    if group == 4:
        metrics["lockCallbacks"] = inventory_background(directory, report)
    comparison = dict(observations(group, metrics))
    comparison.update({
        "硬阈值暂停次数": metrics["hardProtection"]["count"],
        "硬阈值暂停毫秒": metrics["hardProtection"]["milliseconds"],
        "硬阈值暂停拒绝": metrics["hardProtection"]["admissionRejected"],
        "库存等待采样命中": waits["samplesWithInventoryWait"],
        "库存等待有效采样": waits["usableSamples"],
        "库存等待计划采样": waits["plannedSamples"],
    })
    comparison = {label: (value["p99"], value["n"]) if isinstance(value, dict) else (value, None)
                  for label, value in comparison.items()}
    return comparison, {"cohort": metrics["cohort"], "bucketWait": waits,
                        "checks": report["checks"], "businessIssues": report["businessIssues"]}


def latency(calls):
    durations = sorted(delta_ms(r["returnedNs"], r["sentNs"]) for r in calls
                       if r.get("returnedNs") is not None and r["returnedNs"] >= r["sentNs"])
    n = len(durations)
    return {"n": n, "missingTiming": len(calls) - n,
            **{f"p{p}": durations[(n * p + 99) // 100 - 1] if n else None for p in (50, 95, 99)}}


def open_reject(call):
    return call["status"] == 503 and body(call).get("reason") == "CHANNEL_CIRCUIT_OPEN"


def load_payment_posts(directory):
    plan = {r["actionId"]: r for r in jsonl(directory / "client/plan.jsonl") if r["action"] == "payment"}
    posts = [r for r in jsonl(directory / "client/http.jsonl") if r.get("method") == "POST"
             and r["action"] == "payment" and r.get("sentNs") is not None]
    for field in ("actionId", "requestId", "attemptId", "expectedOrderId"):
        if len({r[field] for r in posts}) != len(posts):
            raise ValueError(f"{directory}：实发付款 POST 的 {field} 重复")
    for post in posts:
        expected = plan.get(post["actionId"], {})
        if any(post[field] != expected.get(field) for field in
               ("requestId", "attemptId", "expectedOrderId", "accountId", "phase")):
            raise ValueError(f"{directory}：{post['actionId']} 与原号名册不一致")
    return posts, len(plan)


def normalize_timestamps(tables):
    for table in tables.values():
        for row in table:
            for key, value in row.items():
                if value is not None and (key.endswith("_at") or key in
                        ("deadline", "payment_deadline", "admission_start", "admission_end")):
                    row[key] = Decimal(str(value))
    return tables


def ledger_by_original(platform, channel, groups):
    orders = {r["id"]: r for r in platform["orders"]}
    payments = {r["order_id"]: r for r in platform["payments"]}
    attempts = {r["attempt_id"]: r for r in platform["attempts"]}
    tickets = Counter(r["order_id"] for r in platform["tickets"])
    channel_by_order = {r["order_id"]: r for r in channel["channel"]}
    channel_attempts = {r["attempt_id"]: r for r in channel["channel_attempts"]}
    output = {}
    for label, posts in groups.items():
        counts, states = Counter(), Counter()
        unresolved, issues = [], []
        for post in posts:
            oid, aid = post["expectedOrderId"], post["attemptId"]
            order, payment = orders.get(oid, {}), payments.get(oid, {})
            ch, att, ch_att = channel_by_order.get(oid, {}), attempts.get(aid, {}), channel_attempts.get(aid, {})
            paid = (ch.get("received_cents") or 0) > 0
            confirmed = payment.get("confirmed_at") is not None
            counts.update(channelPaid=paid, channelPaidCents=ch.get("received_cents") or 0, confirmed=confirmed,
                          issued=tickets[oid] == 1, paidUnconfirmed=paid and not confirmed,
                          paidWithoutUniqueTicket=paid and tickets[oid] != 1)
            state = order.get("status")
            states[state or "missingOrder"] += 1
            original = {"requestId": post["requestId"], "orderId": oid, "attemptId": aid,
                        "paymentId": payment.get("payment_id"), "orderStatus": state,
                        "attemptStatus": att.get("status"), "channelPaidCents": ch.get("received_cents"),
                        "platformPossiblySent": payment.get("possibly_sent"),
                        "independentChannelAttemptSeen": bool(ch_att)}
            if state in ("PAYMENT_VERIFYING", "CLOSE_VERIFYING", "PAID_PENDING_ISSUE", "REFUND_PENDING"):
                unresolved.append(original)
            if (order.get("purchase_request_id"), order.get("account_id")) != (post["requestId"], post["accountId"]):
                issues.append(dict(original, issue="order-owner-mismatch"))
            if any(r and r["payment_id"] != payment.get("payment_id") for r in (att, ch_att, ch)):
                issues.append(dict(original, issue="payment-attempt-owner-mismatch"))
            if open_reject(post) and (state != "AWAITING_PAYMENT" or payment or att or ch or ch_att or tickets[oid]):
                issues.append(dict(original, issue="local-rejection-with-obligation"))
        output[label] = dict(counts, states=dict(states), unresolved=unresolved, issues=issues)
    return output


def breaker_log(path):
    events = defaultdict(list)
    transitions, failed = [], set()
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if 'event="dependency_transition"' in line:
                fields = dict(TRANSITION_FIELDS.findall(line))
                transitions.append(dict(fields, wallNs=wall_ns(line.split(maxsplit=1)[0]), thread=log_thread(line)))
            elif failure := CHARGE_FAILURE.search(line):
                failed.add(failure.groups())
            elif failure := RECONCILE_FAILURE.search(line):
                operation, payment = failure.groups()
                events["reconcile_failure"].append((log_thread(line), operation, payment))
            elif "BETHERE_EVAL " in line and any(f'"event":"{name}"' in line for name in PAYMENT_EVENTS):
                event = json.loads(line.split("BETHERE_EVAL ", 1)[1])
                if not event["event"].startswith("breaker_") or event.get("dependency") == "payment":
                    events[event["event"]].append(dict(event, thread=log_thread(line)))
    return events, transitions, failed


def log_thread(line):
    match = LOG_THREAD.search(line)
    return match[1].strip() if match else None


def wall_ns(value):
    stamp = datetime.fromisoformat(value) - EPOCH
    return (stamp.days * 86400 + stamp.seconds) * NS + stamp.microseconds * 1000


def backend_probe(left, right, call, events, lookup_404, leases, order_by_payment):
    """以开启线程或已登记租约证明本次共享熔断许可取得于半开。"""
    operation, payment, thread = call["operation"], call["paymentId"], call["thread"]
    if operation not in ("lookup", "close") or not (thread or "").startswith("virtual-"):
        return None
    oid = order_by_payment.get(payment)
    lease = leases.get((thread, oid))
    begin = int(left["mono_ns"])
    # 持久租约的 reconcile_permit 在提交虚拟线程前发布。grantNs 是更早的本机额度时间。
    if thread == left["thread"]:
        attribution = "thread-opened-half-open"
    elif lease and begin <= lease["permit"]["monoNs"] <= call["monoNs"] <= lease["returned"]["monoNs"]:
        attribution = "lease-issued-during-half-open"
    else:
        return None
    ends = [e for e in events["channel_call_end"] if e["thread"] == thread
            and (e["operation"], e["paymentId"]) == (operation, payment) and e["monoNs"] >= call["monoNs"]]
    outcome = "unknown"
    if len(ends) == 1:
        if (thread, operation, payment) in events["reconcile_failure"]:
            outcome = "failed"
        elif (right and right["thread"] == thread and ends[0]["monoNs"] <= int(right["mono_ns"])
                and right["to"] in ("OPEN", "CLOSED")):
            outcome = "failed" if right["to"] == "OPEN" else "responded"
        elif operation == "lookup" and any(call["atNs"] <= t <= ends[0]["atNs"] for t in lookup_404[payment]):
            outcome = "responded"
    return {"paymentId": payment, "orderId": oid, "operation": operation, "outcome": outcome,
            "attribution": attribution, "lease": lease["permit"]["lease"] if lease else None}


def half_open_rounds(transitions, events, failed, posts, lookup_404, order_by_payment):
    persisted = {e["lease"]: e for e in events["reconcile_permit"] if not e["refund"]}
    leases = {}
    for event in events["reconcile_returned"]:
        permit = persisted.get(event["lease"])
        if event["sent"] and permit and event["orderId"] == permit["orderId"]:
            leases[event["thread"], event["orderId"]] = {"permit": permit, "returned": event}
    attempts = defaultdict(list)
    for start in events["channel_call_start"]:
        if start["operation"] == "attempts":
            attempts[start["paymentId"]].append(start)
    ends = {e["paymentId"] for e in events["channel_call_end"] if e["operation"] == "attempts"}
    replies = {(body(r).get("paymentId"), r["attemptId"]) for r in posts if r["status"] == 200}
    probes = [e for e in events["breaker_permit"] if e["phase"] == "HALF_OPEN"]
    rounds, assigned = [], set()
    for i, left in enumerate(transitions):
        if left["to"] != "HALF_OPEN":
            continue
        right = transitions[i + 1] if i + 1 < len(transitions) else None
        begin = int(left["mono_ns"])
        end = int(right["mono_ns"]) if right else float("inf")
        observed, starts = [], set()
        for probe in probes:
            if not begin <= probe["monoNs"] < end:
                continue
            p, a = probe["businessId"], probe["attemptId"]
            assigned.add((p, a))
            candidate = [e for e in attempts[p] if e["monoNs"] >= probe["monoNs"]]
            if len(candidate) != 1:
                outcome = "missing-or-ambiguous-start"
            else:
                starts.add(candidate[0]["monoNs"])
                outcome = ("failed" if (p, a) in failed else
                           "responded" if p in ends and (p, a) in replies else "unknown")
            observed.append({"paymentId": p, "attemptId": a, "outcome": outcome})
        other = Counter()
        background = []
        for call in events["channel_call_start"]:
            if not begin <= call["monoNs"] < end or call["monoNs"] in starts:
                continue
            if probe := backend_probe(left, right, call, events, lookup_404, leases, order_by_payment):
                background.append(probe)
            else:
                other[call["operation"]] += 1
        rounds.append({"round": int(left["round"]), "openedHalfNs": left["wallNs"],
                       "nextState": right["to"] if right else None, "clientProbes": observed,
                       "backendProbes": background, "unattributedChannelStartsWithinHalfOpen": dict(other)})
    unassigned = [{"paymentId": e["businessId"], "attemptId": e["attemptId"]} for e in probes
                  if (e["businessId"], e["attemptId"]) not in assigned]
    return rounds, unassigned


def breaker_stats(directory, posts, proxy, edges, enabled, report, platform):
    events, transitions, failed = breaker_log(directory / "platform.log")
    ids = {str(e["breakerId"]) for e in events["breaker_permit"]}
    transitions = sorted((r for r in transitions if r["breaker_id"] in ids), key=lambda r: int(r["round"]))
    if enabled and (len(ids) != 1 or (transitions and (
            [int(r["round"]) for r in transitions] != list(range(1, len(transitions) + 1))
            or transitions[0]["from"] != "CLOSED"
            or any(a["to"] != b["from"] for a, b in zip(transitions, transitions[1:]))))):
        raise ValueError(f"{directory}：支付熔断器实例或阶段转换回执不连续")
    if not enabled and transitions:
        raise ValueError(f"{directory}：旁路臂出现付款渠道熔断状态转换")

    def signature(rows):
        return [(r["breaker_id"], r["mono_ns"], r["from"], r["to"], r["round"]) for r in rows]

    if signature(transitions) != signature(report["metrics"]["paymentBreakerTransitions"]):
        raise ValueError(f"{directory}：原件与评分的付款熔断阶段转换不同")
    release = edges["window-close"]
    first_open = next((r for r in transitions if r["to"] == "OPEN"), None)
    stable = transitions[-1] if transitions and transitions[-1]["to"] == "CLOSED" else None
    stable_ns = max(release, stable["wallNs"]) if stable else None
    observation_end = report["timing"]["lastSampleNs"]
    lookup_404 = defaultdict(list)
    for event in proxy:
        if (event["event"], event.get("kind"), event.get("status")) == ("forwarded-response", "mock-lookup", 404):
            lookup_404[event["id"]].append(event["ns"])
    order_by_payment = {p["payment_id"]: p["order_id"] for p in platform["payments"]}
    rounds, unassigned = half_open_rounds(transitions, events, failed, posts, lookup_404, order_by_payment)
    outcomes = [probe["outcome"] for r in rounds for probe in r["clientProbes"]]
    backend_outcomes = [probe["outcome"] for r in rounds for probe in r["backendProbes"]]
    unattributed = sum(sum(r["unattributedChannelStartsWithinHalfOpen"].values()) for r in rounds)
    incomplete = outcomes.count("missing-or-ambiguous-start")
    started = len(outcomes) - incomplete + len(backend_outcomes)
    exact_starts = not (unassigned or unattributed or incomplete)
    exact_outcomes = exact_starts and "unknown" not in outcomes + backend_outcomes
    if any(r["nextState"] is None for r in rounds):
        exact_starts = exact_outcomes = False
    # HALF_OPEN→OPEN 本身也证明至少一次失败，同轮的一次已匹配失败不能重复计入。
    minimum_failures = sum(max(int(r["nextState"] == "OPEN"), sum(
        p["outcome"] == "failed" for p in r["clientProbes"] + r["backendProbes"])) for r in rounds)
    if minimum_failures > outcomes.count("failed") + backend_outcomes.count("failed"):
        exact_outcomes = False
    # 上界只涵盖本次原件中确有出站或许可证据的候选。
    candidates = unattributed + incomplete + len(unassigned)
    maximum_starts = started + candidates
    maximum_failures = outcomes.count("failed") + backend_outcomes.count("failed") + candidates + (
        outcomes + backend_outcomes).count("unknown")
    recovery_rejects = [r["sentNs"] for r in posts if r["sentNs"] >= release and open_reject(r)]
    return events, {
        "firstOpenAfterFaultStartMs": delta_ms(first_open["wallNs"], edges["window-open"]) if first_open else None,
        "firstOpenTransitionSamples": int(first_open["samples"]) if first_open else None,
        "firstOpenTransitionFailures": int(first_open["failures"]) if first_open else None,
        "firstStableClosedAfterReleaseMs": delta_ms(stable_ns, release),
        "closedObservedThroughNs": observation_end if stable_ns is not None and stable_ns <= observation_end else None,
        "recoveryOpenRejectedAfterProxyRelease": len(recovery_rejects),
        "lastOpenRejectedAfterReleaseMs": delta_ms(max(recovery_rejects, default=None), release),
        "openRejectedSentAtOrAfterStableClosed": sum(t >= stable_ns for t in recovery_rejects)
        if stable_ns is not None else None,
        "halfOpenRounds": len(rounds),
        "halfOpenReopenedRounds": sum(r["nextState"] == "OPEN" for r in rounds),
        "halfOpenClientProbesConfirmedStarted": sum(o != "missing-or-ambiguous-start" for o in outcomes),
        "halfOpenClientProbesConfirmedFailed": outcomes.count("failed"),
        "halfOpenBackendProbesConfirmedStarted": len(backend_outcomes),
        "halfOpenProbesStarted": started if exact_starts else None,
        "halfOpenProbesStartedAtLeast": max(started, minimum_failures),
        "halfOpenProbesStartedEvidenceAtMost": max(maximum_starts, minimum_failures),
        "halfOpenProbesFailed": minimum_failures if exact_outcomes else None,
        "halfOpenProbesFailedAtLeast": minimum_failures,
        "halfOpenProbesFailedEvidenceAtMost": max(maximum_failures, minimum_failures),
        "unattributedChannelStartsWithinHalfOpen": unattributed,
        "halfOpenClientProbesIncomplete": sum(o in ("missing-or-ambiguous-start", "unknown") for o in outcomes),
        "unassignedHalfOpenClientProbes": unassigned,
        "rounds": rounds,
        "transitions": transitions,
    }


def outbound_charge_breakdown(events, proxy, posts, begin, end, edges, transitions):
    permits = {e["businessId"]: e for e in events["breaker_permit"]}
    clients = {r["attemptId"]: r for r in posts}
    first_open = next((int(r["mono_ns"]) for r in transitions if r["to"] == "OPEN"), None)
    charge = [e for e in events["channel_call_start"] if e["operation"] == "attempts"]
    nominal = [e for e in charge if in_window(e["atNs"], begin, end)]
    proxy_window = [e for e in charge if in_window(e["atNs"], edges["window-open"], edges["window-close"])]

    def phase(permit):
        return clients.get(permit.get("attemptId"), {}).get("phase", "unlinked")

    output = {"nominalWindowStarts": len(nominal), "proxyWindowStarts": len(proxy_window)}
    for label, starts in (("nominal", nominal), ("actualProxy", proxy_window)):
        output[label] = {
            "startsFromClientPhase": dict(Counter(phase(permits.get(x["paymentId"], {})) for x in starts)),
            "startsByPermitPhase": dict(Counter(permits.get(x["paymentId"], {}).get("phase", "unlinked")
                                               for x in starts)),
            "beforeFirstOpen": sum(x["monoNs"] < first_open for x in starts) if first_open is not None else None,
            "atOrAfterFirstOpen": sum(x["monoNs"] >= first_open for x in starts) if first_open is not None else None,
        }
    output["proxyInjectedByClientPhase"] = dict(Counter(phase(e) for e in proxy if e["event"] == "final-delay-injected"))
    output["formalChargeStartsAfterNominalEnd"] = sum(
        e["atNs"] >= end and phase(permits.get(e["paymentId"], {})) == "formal" for e in charge)
    return output


def rejection_edges(posts, events, nominal_end, release):
    rejects = [p for p in posts if open_reject(p)]
    probes = {(r["orderId"], r["attemptId"]): r for r in events["breaker_rejected"]}
    summaries = Counter()
    boundary_cases = []
    for post in rejects:
        decision = probes.get((post["expectedOrderId"], post["attemptId"]), {})
        sent, returned = post["sentNs"], post.get("returnedNs")
        received = wall_ns(post["serverReceivedAt"]) if post.get("serverReceivedAt") else None
        at = decision.get("atNs")
        summaries.update({
            "clientSentAfterNominalEnd": sent >= nominal_end,
            "clientSentAfterProxyRelease": sent >= release,
            "platformReceivedAfterProxyRelease": received is not None and received >= release,
            "platformRejectedAfterProxyRelease": at is not None and at >= release,
            "clientReturnedAfterProxyRelease": returned is not None and returned >= release,
            "missingPlatformReceiveTime": received is None,
            "missingPlatformRejectTime": at is None,
            "missingClientReturnTime": returned is None,
        })
        if (sent >= nominal_end) != (sent >= release) or (sent < release <= (at or sent)):
            boundary_cases.append({
                "actionId": post["actionId"], "attemptId": post["attemptId"],
                "phase": post["phase"], "observedBreakerPhase": decision.get("phase"),
                "sentAfterReleaseMs": delta_ms(sent, release), "receivedAfterReleaseMs": delta_ms(received, release),
                "rejectedAfterReleaseMs": delta_ms(at, release), "returnedAfterReleaseMs": delta_ms(returned, release),
            })
    return dict(summaries, boundaryCases=boundary_cases)


def enrich_unresolved(summary, posts, events, proxy):
    clients = {r["attemptId"]: r for r in posts}
    operations = defaultdict(Counter)
    wires = defaultdict(Counter)
    replies = defaultdict(Counter)
    for event in events["channel_call_start"]:
        operations[event["paymentId"]][event["operation"]] += 1
    for event in proxy:
        if event["event"] == "wire":
            wires[event["id"]][event["kind"]] += 1
        if event["event"] == "forwarded-response" and event["kind"] == "mock-lookup":
            replies[event["id"]][str(event["status"])] += 1
    for window in summary.values():
        for original in window["ledger"]["unresolved"]:
            post, pid = clients[original["attemptId"]], original["paymentId"]
            original.update({
                "httpStatus": post["status"], "httpBody": body(post),
                "clientLatencyMs": delta_ms(post.get("returnedNs"), post["sentNs"]),
                "platformChannelStarts": dict(operations[pid]),
                "proxyWireCounts": dict(wires[pid]), "proxyLookupResponses": dict(replies[pid]),
            })


def payments(directory, report, settings):
    posts, planned = load_payment_posts(directory)
    trial, metrics = report["trial"], report["metrics"]
    run = read_json(directory / "client/run.json")
    begin, stop = run["epochNs"], run["stopNs"]
    end = begin + trial["load"]["formalSeconds"] * NS
    proxy = list(jsonl(directory / "proxy.jsonl"))
    edges = {e["event"]: e["ns"] for e in proxy if e["event"] in ("window-open", "window-close")}
    if edges != {label: metrics["window"][label]["ns"] for label in ("window-open", "window-close")}:
        raise ValueError(f"{directory}：代理实际开关窗与原报告不一致")
    groups = {"all": posts, "fault": [r for r in posts if in_window(r["sentNs"], begin, end)],
              "recovery": [r for r in posts if in_window(r["sentNs"], end, stop)]}
    if not groups["fault"] or len(groups["fault"]) != metrics["sent"]:
        raise ValueError(f"{directory}：原件与评分的故障窗付款名册计数不同")
    platform = normalize_timestamps(read_json(directory / "snapshot/platform.json"))
    channel = normalize_timestamps(mock_ledger(read_json(directory / "snapshot/channel-memory.json")))
    if channel != normalize_timestamps(read_json(directory / "snapshot/channel.json")):
        raise ValueError(f"{directory}：独立渠道原账与导出快照不同")
    ledger = verify(platform, channel, order_outcomes=True)
    balance = ledger_by_original(platform, channel, groups)
    summary, comparable = {}, {}
    for label, calls in groups.items():
        open_calls = [r for r in calls if open_reject(r)]
        lat, rejected = latency(calls), latency(open_calls)
        responses = Counter((str(r["status"]), body(r).get("code") or "", body(r).get("reason") or "") for r in calls)
        summary[label] = {"sent": len(calls), "responses": dict(Counter(str(r["status"]) for r in calls)),
                          "responseBranches": {"/".join(key): value for key, value in responses.items()},
                          "latencyMs": lat, "openRejected": len(open_calls), "openRejectLatencyMs": rejected,
                          "ledger": balance[label]}
        for p in (50, 95, 99):
            comparable[f"{label}.POST_P{p}_ms"] = lat[f"p{p}"], lat["n"]
        comparable[f"{label}.openReject_P99_ms"] = rejected["p99"], rejected["n"]
        comparable[f"{label}.openRejected"] = len(open_calls), len(calls)
        for key in ("channelPaid", "confirmed", "issued"):
            comparable[f"{label}.{key}"] = (balance[label][key] if calls else None), len(calls)
    enabled = settings[f"{PAYMENT_BREAKER}enabled"]
    if enabled != (trial["arm"] == "B") or enabled != trial["app"][f"{PAYMENT_BREAKER}enabled"]:
        raise ValueError(f"{directory}：支付熔断器实装开关与试次不一致")
    events, breaker = breaker_stats(directory, posts, proxy, edges, enabled, report, platform)
    enrich_unresolved(summary, posts, events, proxy)
    operations = Counter(e["operation"] for e in events["channel_call_start"] if in_window(e["atNs"], begin, end))
    if operations["attempts"] != metrics["chargeCalls"]:
        raise ValueError(f"{directory}：原件与评分的故障窗主动扣款次数不同")
    fault_count = len(groups["fault"])
    comparable.update({"fault.chargeCalls": (operations["attempts"], fault_count),
                       "fault.chargePer10000Posts": (operations["attempts"] * 10000 / fault_count, fault_count),
                       "fault.openMs": (metrics["openMsInFault"], None)})
    details = {"postedAcrossAllStages": len(posts), "plannedAcrossAllStages": planned,
               "nominalFaultWindowNs": [begin, end], "proxyFaultEdgesNs": edges,
               "windows": summary, "faultChannelCalls": dict(operations),
               "outboundChargeBreakdown": outbound_charge_breakdown(
                   events, proxy, posts, begin, end, edges, breaker["transitions"]),
               "rejectionEdges": rejection_edges(posts, events, end, edges["window-close"]),
               "faultDelayedAndSeenByChannel": metrics["channelReceivesForInjected"],
               "faultProxyTraffic": metrics["proxyOperationsAndCallbacks"],
               "faultCallbackReplies": metrics.get("callbackRepliesInFault"), "breaker": breaker,
               "ledgerVerifierIssues": ledger["issues"], "reportBusinessIssues": report["businessIssues"]}
    return comparable, details


def measure(directory, receipt, group, seed, arm):
    report = read_json(directory / "report.json")
    trial = report["trial"]
    if not report["valid"] or (trial["final"]["group"], trial["kind"], trial["seed"], trial["arm"]) != (
            group, "formal", seed, arm):
        raise ValueError(f"{directory}：报告的有效性或试次身份与配对不一致")
    environment = read_json(directory / "pair-environment.json")
    deployed = read_json(directory / "snapshot/deployment.json")["settings"]["platform"]["settings"]
    # 比较跨批次的有效参数。首批与补测可以使用不同制品，只有组内对照项能变化。
    config = {"load": trial["load"], "fault": trial["fault"],
              "settings": {k: v for k, v in deployed.items() if k != VARIABLE[group]},
              "resources": {k: environment[k] for k in ("brokerFlush", "masks", "redo")}}
    if group == 6:
        comparable, details = payments(directory, report, deployed)
        config["planVersion"] = trial["final"]["version"]
    else:
        comparable, details = mixed(directory, report)
    identity_data = {"path": str(directory), "decision": receipt, "pairInputHash": report["pairInputHash"],
                     "environment": environment, "config": config}
    return identity_data, comparable, details


def compare(a, b):
    av, an = a
    bv, bn = b
    return {"A": av, "B": bv, "nA": an, "nB": bn,
            "reductionPct": 100 * (av - bv) / av if av is not None and av > 0 and bv is not None else None}


def review(group, seeds, roots):
    pairs, reductions, issuance = [], defaultdict(list), []
    reference = None
    for seed in seeds:
        a, ma, da = measure(*attempt_for(roots, seed, "A"), group, seed, "A")
        b, mb, db = measure(*attempt_for(roots, seed, "B"), group, seed, "B")
        if a["pairInputHash"] != b["pairInputHash"] or a["environment"] != b["environment"] or a["config"] != b["config"]:
            raise ValueError(f"{seed}：A/B 输入指纹、环境或配置不一致")
        if reference is not None and reference != a["config"]:
            raise ValueError(f"{seed}：负载、故障、资源或平台生效参数跨对不一致")
        reference = a["config"]
        if a["decision"]["startedNs"] == b["decision"]["startedNs"]:
            raise ValueError(f"{seed}：两臂启动时间相同，无法确认顺序")
        order = "AB" if a["decision"]["startedNs"] < b["decision"]["startedNs"] else "BA"
        compared = {label: compare(value, mb[label]) for label, value in ma.items()}
        for label, row in compared.items():
            if row["reductionPct"] is not None:
                reductions[label].append(row["reductionPct"])
        pair = {"seed": seed, "order": order, "A": {**a, **da}, "B": {**b, **db}, "comparison": compared}
        if group in (3, 4):
            av, bv = ma["最终出票"][0], mb["最终出票"][0]
            pair["issueDifference"] = {"bMinusA": bv - av, "retentionPct": 100 * bv / av if av else None}
            issuance.append(bv - av)
        pairs.append(pair)
    summary = {label: spread(values) for label, values in reductions.items()}
    return {"group": group, "pairs": pairs, "summaryReductionPct": summary,
            "summaryIssueDifference": spread(issuance) if issuance else None}


def spread(values):
    return {"n": len(values), "median": median(values), "min": min(values), "max": max(values)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", type=int, choices=(3, 4, 6))
    parser.add_argument("seed", nargs="+", type=int, help="列出本次纳入的全部正式配对种子")
    parser.add_argument("--raw", type=Path, action="append", help="直接包含试次目录的原件根目录，可重复传入")
    args = parser.parse_args()
    if len(set(args.seed)) != len(args.seed):
        parser.error("配对种子不可重复")
    roots = args.raw or [ROOT / "eval" / identity(args.group) / "raw"]
    try:
        result = review(args.group, args.seed, roots)
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"{exc}\n")
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
