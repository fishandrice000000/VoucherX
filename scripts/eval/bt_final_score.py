"""Score a new final attempt without reading evidence from any other attempt."""

import argparse
from collections import Counter, defaultdict
import json
import re
from datetime import datetime
from itertools import pairwise
from pathlib import Path

from bethere_ledger import verify
from bt_final_plan import SUPPLEMENT_VERSION, arrivals, digest_values, fingerprint
from bt_score import MS, NS, Round, body, delta_ms, distribution, in_window, jsonl


def read_latency(rows, limit=None):
    return distribution((delta_ms(r.get("returnedNs"), r["sentNs"]) for r in rows if r["status"]), limit)


def is_formal(s, row):
    return row.get("phase") == "formal" and in_window(row.get("sentNs"), s.begin, s.end)


def partition(s):
    expected = list(arrivals(s.trial))
    columns = tuple(expected[0])
    actual = ({k: row.get(k) for k in columns} for row in s.plan)
    if digest_values(actual) != fingerprint(s.trial):
        s.problem("final-frozen-arrival-hash")
    workers = s.file("client/driver-workers.json", [])
    if sorted(x["cpu"] for x in workers if x["exitCode"] == 0) != [8, 9]:
        s.problem("final-driver-worker-exits")
    for worker in workers:
        r = worker.get("result", {})
        if any(r.get(k) for k in ("driverErrors", "evidenceErrors", "evidenceDropped")):
            s.problem("final-driver-evidence", worker["cpu"])
    planned = {row["actionId"] for row in expected if row["phase"] == "formal"}
    for row in s.calls:
        if row["actionId"] in planned and row["sentNs"] is not None and not is_formal(s, row):
            s.problem("final-primary-outside-window", row["actionId"])


def mixed(s, rows, events):
    cohort = [row for row in rows.values() if row["phase"] == "formal" and in_window(row["sentNs"], s.begin, s.end)]
    locked = [r for r in cohort if r["lockCommitNs"]]
    visible = [r for r in locked if r["seenLockNs"]]
    if len(locked) != sum(r["lockTxnMs"] is not None for r in locked):
        s.problem("final-lock-txn-coverage")
    locked_rows = [r for r in cohort if r["orderId"]]
    if len(locked_rows) != len(locked):
        s.problem("final-lock-probe-to-sql", len(locked_rows), len(locked))
    window = [publication for e in events["admission_control"] for publication in e["publications"]]
    if not any(in_window(e["atNs"], s.begin, s.end) for e in window):
        s.problem("final-controller-coverage")
    intervals = []
    current = None
    for event in sorted(window, key=lambda event: event["atNs"]):
        if event["paused"] is True and current is None:
            current = event["atNs"]
        elif event["paused"] is False and current is not None:
            intervals.append((current, event["atNs"]))
            current = None
    if current is not None:
        intervals.append((current, s.end))
    intervals = [(max(start, s.begin), min(end, s.end)) for start, end in intervals
                 if max(start, s.begin) < min(end, s.end)]
    seen = distribution((delta_ms(r["seenLockNs"], r["sentNs"]) for r in visible), 5000)
    issue = distribution((delta_ms(r["issueCommitNs"], r["firstPaymentSentNs"])
                          for r in cohort if r["issueCommitNs"] and r["firstPaymentSentNs"]), 10000)
    entry = read_latency([r for r in s.purchases if is_formal(s, r)], 150)
    gates = [r for r in s.formal if r["action"] == "gate" and is_formal(s, r)]
    gate_ok = sum(r["status"] == 200 and (saved := s.receipts.get(r["checkInNo"])) is not None
                  and saved["ticket_id"] == body(r).get("ticketId") for r in gates)
    latest = max((r["lockCommitNs"] for r in locked), default=None)
    lock_drain = max(0, delta_ms(latest, s.stop)) if latest else None
    for name, metric, limit in (("entry", entry, 150), ("visibleLock", seen, 5000), ("payToIssue", issue, 10000),
                                ("checkIn", read_latency(gates), 500)):
        s.threshold(name, metric["p99"], limit)
    s.threshold("checkInSuccess", gate_ok / len(gates) if gates else None, .99, True)
    s.threshold("lockDrain", lock_drain, 10000)
    by_request = defaultdict(Counter)
    for e in events["lock_tx_start"]:
        by_request[e["requestId"]]["tries"] += 1
    formal_ids = {r["requestId"] for r in s.purchases}
    fixture = s.file("client/fixtures.json", {})
    if (fixture.get("buckets") != s.trial["fixtures"]["buckets"]
            or fixture.get("quantity") != s.trial["fixtures"]["quantity"]):
        s.problem("final-primary-inventory-fixture")
    physical_buckets = fixture.get("buckets") or 1
    first_buckets = Counter((r["accountId"] ^ (r["accountId"] >> 32)) % physical_buckets for r in s.purchases)
    bucket_samples = [row for row in s.rows("bucket-waits.jsonl") if in_window(row.get("ns"), s.begin, s.end)]
    inventory_wait_samples = sum(any(wait.get("table") == "inventory_bucket" for wait in row.get("waits", []))
                                 for row in bucket_samples)
    return {
        "firstBucketByFrozenAccount": dict(first_buckets),
        "bucketWait": {"usableSamples": sum(isinstance(row.get("waits"), list) for row in bucket_samples),
                       "plannedSamples": s.trial["load"]["formalSeconds"] * 4,
                       "samplesWithInventoryWait": inventory_wait_samples},
        "cohort": dict(sent=len(cohort), locked=len(locked), visible=len(visible),
                       issued=sum(r["issuedNs"] is not None for r in cohort),
                       visibleWithin5s=sum(r["seenLockNs"] - r["sentNs"] <= 5 * NS for r in visible)),
        "http": dict(Counter(str(r["status"]) + "/" + body(r).get("code", "") for r in s.purchases if is_formal(s, r))),
        "entryMs": entry, "lockTxnMs": distribution(r["lockTxnMs"] for r in locked),
        "visibleLockMs": seen, "firstPayToIssueMs": issue, "lockDrainMs": lock_drain,
        "lockAttempts": distribution(by_request[r]["tries"] for r in formal_ids if r in by_request),
        "lockedInWindow": sum(in_window(e["atNs"], s.begin, s.end) for e in events["lock_committed"]),
        "issuedInWindow": sum(in_window(e["atNs"], s.begin, s.end) for e in events["ticket_issued"]),
        "pauses": dict(intervals=intervals, milliseconds=sum((b - a) / MS for a, b in intervals),
                       admissionRejected=sum(e.get("reason") == "admission" and e["requestId"] in formal_ids
                                             for e in events["reserve_overload"])),
        "checkIn": {"sent": len(gates), "confirmed": gate_ok, "latencyMs": read_latency(gates)},
    }


def entry_reads(s, events):
    sent = [r for r in s.purchases if is_formal(s, r)]
    actual = {(r["actionId"], r["requestId"]) for r in sent}
    entry = Counter(e["reason"] for e in events["entry_sql"]
                    if (e.get("actionId"), e.get("requestId")) in actual and e["statement"] != "detail")
    if any(in_window(r.get("sentNs"), s.begin, s.end) and r["action"] != "purchase" for r in s.calls):
        s.problem("foreign-client-input-in-entry-window")
    cause = {e["requestId"]: e["reason"] for e in events["reserve_overload"]}
    counts = dict(Counter("202" if r["status"] == 202 else cause.get(r["requestId"])
                          or f"{r['status']}/{body(r).get('code', '')}" for r in sent))
    independent = s.file("client/sql-digest.json", {})
    if (not independent.get("before") or not independent.get("after")
            or not all(independent.get("timers", {}).get(k) is not None for k in ("started", "ended"))):
        s.problem("final-mysql-independent-statement-count")
    bounds = {}
    if independent.get("before") and independent.get("after"):
        before, after = independent["before"], independent["after"]
        selected = [(e.get("atNs"), e["reason"]) for e in events["entry_sql"]
                    if e["statement"] != "detail"]
        for reason in ("request", "session", "account"):
            low = sum(kind == reason and before["endNs"] <= at < after["beginNs"] for at, kind in selected)
            high = sum(kind == reason and before["beginNs"] <= at < after["endNs"] for at, kind in selected)
            actual_count = sum(r["delta"] for r in independent["summary"] if r["reason"] == reason)
            bounds[reason] = {"mysql": actual_count, "mappedLower": low, "mappedUpper": high,
                              "withinBoundary": low <= actual_count <= high}
            if not bounds[reason]["withinBoundary"]:
                s.problem("final-mysql-statement-counter-disagrees", reason, actual_count, low, high)
    if s.trial["arm"] == "A" and (not entry["request"] or not entry["session"]):
        s.problem("final-front-path-unobserved")
    return {
        "sent": len(sent), "outcomes": counts,
        "sql": {reason: {"count": entry[reason], "per10000": 10000 * entry[reason] / len(sent) if sent else None}
                for reason in ("request", "session", "account")},
        "independentSql": independent.get("summary"), "digestCrossCheck": bounds,
        "acceptedMs": read_latency([r for r in sent if r["status"] == 202]),
        "tokenRejectedMs": read_latency([r for r in sent if cause.get(r["requestId"]) == "token"]),
        "entryAcceptedAbsentAtDrain": [r["requestId"] for r in sent
                                       if r["status"] == 202 and r["requestId"] not in s.decisions],
    }


def payment_transitions(s, events):
    refs = [e for e in events["breaker_permit"] + events["breaker_rejected"]
            if e.get("dependency") == "payment" and "breakerId" in e]
    ids = {str(e["breakerId"]) for e in refs}
    if len(ids) != 1:
        s.problem("final-unmatched-payment-breaker", sorted(ids))
        return [], []
    transitions = []
    with (s.root / "platform.log").open() as log:
        for line in log:
            if 'event="dependency_transition"' not in line:
                continue
            fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', line))
            if fields.get("breaker_id") not in ids:
                continue
            stamp = datetime.fromisoformat(line.split(maxsplit=1)[0])
            transitions.append(dict(fields, wallNs=int(stamp.timestamp() * NS)))
    intervals = [(max(s.begin, left["wallNs"]), min(s.end, right["wallNs"])) for left, right in pairwise(transitions)
                 if left["to"] == "OPEN" and max(s.begin, left["wallNs"]) < min(s.end, right["wallNs"])]
    # A final open interval can extend beyond the frozen fault cutoff.
    if transitions and transitions[-1]["to"] == "OPEN" and transitions[-1]["wallNs"] < s.end:
        intervals.append((max(s.begin, transitions[-1]["wallNs"]), s.end))
    return transitions, intervals


def payments(s, events):
    wire = list(s.rows("proxy.jsonl"))
    windows = {r["event"]: r for r in wire if r["event"] in ("window-open", "window-close")}
    if windows.keys() != {"window-open", "window-close"}:
        s.problem("final-proxy-window-receipts")
    else:
        for edge, expected in (("window-open", s.begin), ("window-close", s.end)):
            if abs(windows[edge]["ns"] - expected) > 100 * MS:
                s.problem("final-proxy-window-skew", edge, windows[edge]["ns"], expected)
    starts = [e for e in events["channel_call_start"] if in_window(e["atNs"], s.begin, s.end)]
    count = Counter(e["operation"] for e in starts)
    end_by_payment = defaultdict(list)
    for e in events["channel_call_end"]:
        end_by_payment[e["paymentId"], e["operation"]].append(e["atNs"])
    timed_out = sum(any(900 <= delta_ms(end, e["atNs"]) <= 1250 for end in end_by_payment[e["paymentId"], "attempts"])
                    for e in starts if e["operation"] == "attempts")
    sent = [r for r in s.formal if r["action"] == "payment" and is_formal(s, r)]
    if not timed_out or not any(e["event"] == "final-delay-injected" for e in wire):
        s.problem("final-no-real-channel-timeout")
    injected = [e for e in wire if e["event"] == "final-delay-injected"]
    forwarded = {e["attemptId"]: e for e in wire if e["event"] == "forwarded-response" and e["kind"] == "mock-pay"}
    callback_replies = Counter(str(e["status"]) for e in wire if e["event"] == "forwarded-response"
                               and e["kind"] == "mock-callback" and in_window(e["ns"], s.begin, s.end))
    if s.trial["final"]["version"] == SUPPLEMENT_VERSION:
        if not any(status.startswith("2") for status in callback_replies):
            s.problem("final-no-live-callback-in-fault-window")
    raw_attempts = {r["attempt_id"]: r for r in s.channel["channel_attempts"]}
    planned = {r["actionId"]: r for r in s.plan if r["action"] == "payment"}
    transactions = []
    for call in s.calls:
        if call["action"] != "payment" or call.get("sentNs") is None:
            continue
        r = planned[call["actionId"]]
        order_id = r["expectedOrderId"]
        p = s.pay.get(order_id, {})
        channel = raw_attempts.get(r["attemptId"])
        p_id = p.get("payment_id")
        ch = s.channels.get(p_id, {})
        if channel and channel["payment_id"] != p_id:
            s.problem("final-channel-attempt-owner", r["requestId"], business=True)
        if body(call).get("reason") == "CHANNEL_CIRCUIT_OPEN" and (channel or p_id):
            s.problem("final-new-open-order-created-intent", r["requestId"], business=True)
        transactions.append(dict(requestId=r["requestId"], orderId=order_id, attemptId=r["attemptId"],
                                 paymentId=p_id, http=call["status"], code=body(call).get("code"),
                                 reason=body(call).get("reason"), attempt=body(call).get("attemptStatus"),
                                 phase=call["phase"], paidCents=ch.get("received_cents"),
                                 confirmed=p.get("confirmed_at"), ticketId=s.tickets.get(order_id, {}).get("id"),
                                 sentNs=call["sentNs"], returnedNs=call["returnedNs"]))
    paid_unconfirmed = [r["requestId"] for r in transactions if r["paidCents"] and not r["confirmed"]]
    open_times = sorted(e["atNs"] for e in events["breaker_rejected"] if e.get("dependency") == "payment")
    groups = []
    for timestamp in open_times:
        if not groups or timestamp - groups[-1][-1] > NS:
            groups.append([timestamp, timestamp])
        else:
            groups[-1][-1] = timestamp
    transitions, open_intervals = payment_transitions(s, events)
    return {
        "window": windows, "sent": len(sent), "actualChannelStarts": dict(count),
        "chargeCalls": count["attempts"], "chargePer10000": count["attempts"] * 10000 / len(sent) if sent else None,
        "callDurationNearTimeout": timed_out, "proxyInjected": len(injected),
        "proxyForwardedWithStatus": dict(Counter(str(forwarded[e["attemptId"]]["status"])
                                            for e in injected if e["attemptId"] in forwarded)),
        "channelReceivesForInjected": sum(e["attemptId"] in raw_attempts for e in injected),
        "proxyOperationsAndCallbacks": dict(Counter(e["kind"] for e in wire if e["event"] == "wire"
                                                    and in_window(e["ns"], s.begin, s.end))),
        **({"callbackRepliesInFault": dict(callback_replies)}
           if s.trial["final"]["version"] == SUPPLEMENT_VERSION else {}),
        "paymentBreakerTransitions": transitions,
        "openIntervalsNs": open_intervals,
        "openMsInFault": sum((end - start) / MS for start, end in open_intervals),
        "observedLocalRejectRangesNs": groups,
        "openRejectLatencyMs": read_latency([r for r in sent if body(r).get("reason") == "CHANNEL_CIRCUIT_OPEN"]),
        "outcomes": dict(Counter(f"{r['status']}/{body(r).get('code', '')}/{body(r).get('reason', '')}/"
                                 f"{body(r).get('attemptStatus', '')}" for r in sent)),
        "drained": dict(channelPaid=sum((r["paidCents"] or 0) > 0 for r in transactions),
                        confirmed=sum(r["confirmed"] is not None for r in transactions),
                        issued=sum(r["ticketId"] is not None for r in transactions), paidUnconfirmed=paid_unconfirmed),
        "transactions": transactions,
    }


def score(raw):
    s = Round(raw)
    group = s.trial["final"]["group"]
    partition(s)
    events = defaultdict(list)
    for name in ("admission_control", "lock_tx_start", "lock_committed", "ticket_issued", "reserve_overload"):
        events[name] = s.event[name]
    from bt_score import platform_events
    from bt_score_sampling import coverage

    if s.trial["final"]["version"] == SUPPLEMENT_VERSION:
        from bt_score_environment import breaker_settings

        expected = breaker_settings(s.trial, dependency_breakers=True)
        startup = s.file("runtime.json", {}).get("breakerSettings", {})
        snapshot = s.file("snapshot/deployment.json", {}).get("settings", {}).get("platform", {}).get("settings", {})
        for key, value in expected.items():
            if startup.get(key) != value or snapshot.get(key) != value:
                s.problem("final-actual-breaker-setting", key, value, startup.get(key), snapshot.get(key))

    for event in platform_events(raw / "platform.log", {"versions": [], "exportErrorLines": []}):
        if event["event"] in ("entry_sql", "channel_call_start", "channel_call_end", "breaker_rejected", "breaker_permit"):
            events[event["event"]].append(event)
    traffic = s.traffic()
    coverage_metrics = {}
    for name, period, usable in (
        ("clock", 250 * MS, lambda row: "monoNs" in row),
        ("host", NS, lambda row: bool(row.get("cpu"))),
        ("queue-progress", NS, lambda row: bool(row.get("diagnostics"))),
        ("app-samples", 250 * MS, lambda row: bool(row.get("meters"))),
    ):
        sample = coverage(s.rows(name + ".jsonl"), s.begin, s.end, period, usable)
        coverage_metrics[name] = sample
        if not sample["covered"] and name in ("clock", "host"):
            s.problem("final-probe-coverage", name)
    ledger = verify(s.platform, s.channel, order_outcomes=True)
    s.incorrect.extend(ledger.pop("issues"))
    rows = s.stages() if group in (3, 4) else {}
    if group in (3, 4):
        from bt_capacity_score import check_dispatch_schedule

        check_dispatch_schedule(s, {c["requestId"]: c for c in s.calls if c["action"] == "purchase"
                                    and c.get("sentNs") is not None and c["phase"] in ("warmup", "formal", "valley")})
    metrics = (mixed(s, rows, events) if group in (3, 4) else entry_reads(s, events) if group == 5
               else payments(s, events))
    mock_drain = raw / "mock-drain.json"
    if mock_drain.is_file():
        ending = json.loads(mock_drain.read_text())
        metrics["callbackObservation"] = {k: ending[k] for k in ("outstanding", "sends", "callbacks") if k in ending}
    return dict(trial=s.trial, pairInputHash=fingerprint(s.trial), valid=not s.invalid,
                measurementIssues=s.invalid, businessIssues=s.incorrect, ledger=ledger,
                checks=s.thresholds, traffic=traffic, coverage=coverage_metrics, timing=s.extra.get("clock"), metrics=metrics, originals=rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(score(args.raw), indent=2, ensure_ascii=False, default=str) + "\n")
