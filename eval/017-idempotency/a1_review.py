"""从计划、客户端回执、Redis 事件和独立主库快照复算 A1。"""

from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json

from evidence import (KEY_VALUE, ReconciliationError, epoch_seconds, events, inspect_receipts,
                      percentile, reconcile_business, write_json)


def read(path):
    return json.loads(path.read_text())


def target_rows(rows):
    # 在每个连续的 35 笔中选择中间一笔，避开开场第一批连接建立时刻。
    return {r["request_id"]: r for r in rows if r["kind"] == "claim" and r.get("phase") != "warmup" and r["seq"] % 35 == 18}


def key(row):
    return row["request_id"] if row["kind"] == "claim" else row["request_no"]


def state(receipt):
    body = receipt.get("body")
    return body.get("status") if isinstance(body, dict) else None


def problem(receipt, status, code):
    return (receipt.get("status") == status and isinstance(receipt.get("body"), dict)
            and receipt["body"].get("code") == code)


def latency(values):
    return {"samples": len(values), "p50_ms": percentile(values, .5), "p99_ms": percentile(values),
            "max_ms": max(values, default=None)}


def inspect_target(arm, row, first, trace, redis_events, confirmations, snapshot, end):
    request, user, activity = row["request_id"], row["user"], row["activity"]
    stored = snapshot["claims"].get(request, {})
    faults = []
    reserves = [e for e in redis_events if e["op"] == "reserve" and e["result"].startswith("NEW:")]
    dropped = [e for e in redis_events if e["dropped"]]
    original_new = [e for e in reserves if e["request"] == request and e["user"] == str(user)
                    and e["activity"] == str(activity) and e["version"] == "1"]
    expected_hold = f"HELD:1:{trace['arrived']}" if trace.get("arrived") else "HELD:1"
    verified = [e for e in redis_events if e["op"] == "find" and e["result"] == expected_hold
                and e["user"] == str(user) and e["activity"] == str(activity)]
    lookup, verify = trace.get("lookup", {}), trace.get("verify", {})
    polls = trace.get("polls", [])
    final = polls[-1] if polls else {}
    sent = bool(first.get("sent"))
    hit = bool(arm == "fault" and sent and any(e["dropped"] for e in original_new)
               and trace.get("holder") == request and trace.get("binding") == f"{activity}:1:{user}"
               and trace.get("claim_rows") == 0 and trace.get("coupon_rows") == 0)
    if not sent:
        faults.append("first_not_sent")
    if trace.get("first") != first or trace.get("error"):
        faults.append("trace_missing_or_incomplete")
    if len(reserves) != 1 or len(original_new) != 1:
        faults.append("new_reservation_count_or_owner")
    if arm == "fault":
        if len(dropped) != 1 or not hit:
            faults.append("expected_cut_window")
        if not problem(first, 503, "OUTCOME_UNKNOWN"):
            faults.append("first_not_unknown")
        if not problem(lookup, 404, "CLAIM_NOT_FOUND"):
            faults.append("lookup_before_recovery")
        if len(verified) != 1 or state(verify) != "PENDING" or verify.get("status") != 202:
            faults.append("original_hold_not_accepted")
        due = trace.get("due_ms")
        if (due in (None, "-") or not verify.get("sent_at")
                or epoch_seconds(verify["sent_at"]) * 1000 >= Decimal(due)
                or any(Decimal(e["at_us"]) / 1000 >= Decimal(due) for e in verified)):
            faults.append("inspection_due_before_verify")
    else:
        if dropped or not sent or first.get("status") != 202 or state(first) != "PENDING":
            faults.append("control_first")
        if lookup.get("status") != 200 or state(lookup) not in ("PENDING", "SUCCEEDED"):
            faults.append("control_lookup")
        if verify.get("status") not in (200, 202) or state(verify) not in ("PENDING", "SUCCEEDED"):
            faults.append("control_verify")

    replies = [(first, "POST"), (lookup, "GET"), (verify, "POST"), *((p, "GET") for p in polls)]
    receipt_errors = inspect_receipts([{**row, **receipt, "method": method} for receipt, method in replies],
                                      {"claims": snapshot["claims"], "redemptions": {}, "violations": {}})
    if any(p.get("status") != 200 or state(p) not in ("PENDING", "SUCCEEDED") for p in polls):
        faults.append("unexpected_poll_receipt")
    if receipt_errors:
        faults.append("receipt:" + str(receipt_errors.get(request)))
    if final.get("status") != 200 or state(final) != "SUCCEEDED" or stored.get("status") != "SUCCEEDED":
        faults.append("no_final_coupon")
    if (str(user) in end["holders"] or request in end["active"] or f"{user}:{request}" in end["due_set"]
            or not any(e["op"] == "settle" and e["result"] == "SETTLED" for e in redis_events)):
        faults.append("hold_not_settled")

    accept = [e for e in confirmations if e["event"] == "claim_acceptance_confirmed"
              and e.get("first_acceptance") == "true"]
    grant = [e for e in confirmations if e["event"] == "claim_terminal_confirmed"
             and e.get("first_completion") == "true" and e.get("granted") == "true"
             and e.get("coupon_id") == str(stored.get("coupon"))]
    if arm == "fault" and hit and len(verified) == 1 and verify.get("sent_at") and accept:
        times = [Decimal(original_new[0]["at_us"]) / 1_000_000, epoch_seconds(first["reply_at"]),
                 epoch_seconds(trace["observe_start"]), epoch_seconds(trace["observe_end"]),
                 epoch_seconds(verify["sent_at"]), Decimal(verified[0]["at_us"]) / 1_000_000,
                 epoch_seconds(accept[0]["confirmed_at"]), epoch_seconds(verify["reply_at"])]
        if times != sorted(times):
            faults.append("fault_timeline_order")
    if len(accept) != 1 or len(grant) != 1:
        faults.append("commit_confirmation_missing_or_duplicated")
    client_ms = service_ms = None
    if hit and final.get("reply_at") and verify.get("sent_at") and first.get("reply_at") and len(grant) == 1:
        client_ms = float(1000 * (epoch_seconds(final["reply_at"]) - epoch_seconds(first["reply_at"])))
        service_ms = float(1000 * (epoch_seconds(grant[0]["confirmed_at"]) - epoch_seconds(verify["sent_at"])))
        if min(client_ms, service_ms) < 0:
            faults.append("clock_order")
    recovered = (hit and state(final) == stored.get("status") == "SUCCEEDED" and
                 not inspect_receipts([{**row, **final, "method": "GET"}],
                                      {"claims": snapshot["claims"], "redemptions": {}, "violations": {}})
                 and final.get("status") == 200)
    return {"request_id": request, "user": user, "activity": activity, "sent": sent,
            "dropped": bool(dropped), "hit": hit, "recovered": recovered, "passed": not faults, "errors": faults,
            "coupon": stored.get("coupon"), "db_status": stored.get("status"),
            "first_reply_at": first.get("reply_at"), "new_at_us": [e["at_us"] for e in reserves],
            "find_held_at_us": [e["at_us"] for e in verified], "verify_sent_at": verify.get("sent_at"),
            "verify_status": verify.get("status"), "final_reply_at": final.get("reply_at"),
            "accepted_at": stored.get("accepted_at"), "db_completed_at": stored.get("completed_at"),
            "confirmed_grant_at": grant[0]["confirmed_at"] if grant else None,
            "client_ms": client_ms, "service_ms": service_ms}


def review_arm(work, arm, *, save_details=False):
    plan, responses = read(work / "plan.json"), read(work / "responses.json")
    rows = plan["rows"]
    targets = target_rows(rows)
    formal = [r for r in rows if r["phase"] == "steady"]
    formal_start = int(min(r["offset"] for r in formal))
    activity, = {r["activity"] for r in rows if r["kind"] == "claim"}
    snapshot, end, before = read(work / "database.json"), read(work / "end.json"), read(work / "before.json")
    invalid, failures = [], []
    if not read(work / "preflight.json")["passed"]:
        invalid.append("preflight")
    per_second_targets = Counter(int(r["offset"]) - formal_start for r in targets.values())
    target_users = {r["user"] for r in targets.values()}
    if (list(targets) != read(work / "targets.json") or len(target_users) != 600
            or per_second_targets != {second: 5 for second in range(120)}):
        invalid.append("target_manifest")
    planned = {key(r): r for r in rows}
    received = {key(r): r for r in responses}
    normalized = [{**r, "activity": 1} if r["kind"] == "claim" else r for r in rows]
    logical = hashlib.sha256(json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if logical != plan["logical_sha256"] or any(
            k not in planned or any(r.get(field) != v for field, v in planned[k].items()) for k, r in received.items()):
        invalid.append("load_identity")
    planned_rates = Counter((r["kind"], int(r["offset"]) - formal_start) for r in formal)
    expected_rates = {(kind, sec): rate for sec in range(120) for kind, rate in (("claim", 175), ("redeem", 10))}
    if (planned_rates != expected_rates or len(planned) != len(rows) or len(received) != len(responses)
            or planned.keys() != received.keys()):
        invalid.append("planned_responses")
    counts = Counter(r["kind"] for r in responses if r["sent"] and r["phase"] == "steady")
    warmup_counts = Counter(r["kind"] for r in responses if r["sent"] and r["phase"] == "warmup")
    warmup_rates = Counter((r["kind"], int(r["offset"])) for r in rows if r["phase"] == "warmup")
    if formal_start:
        expected_warmup = {(kind, sec): rate for sec in range(90)
                           for kind, rate in (("claim", 50 if sec < 45 else 100), ("redeem", 10))}
        if formal_start != 90 or warmup_rates != expected_warmup or warmup_counts != {"claim": 6750, "redeem": 900}:
            invalid.append("warmup_dispatch")
    if counts != {"claim": 21000, "redeem": 1200}:
        invalid.append("dispatch")

    by_request = defaultdict(list)
    for event in read(work / "redis-events.json"):
        by_request[event["request"]].append(event)
    dropped = {k for k, evs in by_request.items() if any(e["dropped"] for e in evs)}
    if dropped != set(end["dropped"]) or not by_request.keys() <= targets.keys():
        failures.append("unexpected_injection")
    confirms = defaultdict(list)
    for e in events(work / "app.log"):
        if e.get("claim_request_id") in targets:
            confirms[e["claim_request_id"]].append(e)
    trace_list = [json.loads(line) for line in (work / "target-traces.jsonl").read_text().splitlines()]
    traces = {r["request_id"]: r for r in trace_list}
    if len(trace_list) != len(traces) or not traces.keys() <= targets.keys():
        invalid.append("target_trace_identity")
    end["due_set"] = set(end["due"])
    details = [inspect_target(arm, r, received.get(k, {}), traces.get(k, {}), by_request[k], confirms[k], snapshot, end)
               for k, r in targets.items()]
    if save_details:
        write_json(work / "target-results.json", details)

    probe = read(work / "recovery-probe.json")
    claims = probe["claim"]
    follow = [{**claims, **probe["submit"], "sent": True},
              *({**claims, **p, "method": "GET", "sent": True} for p in probe["polls"])]
    redemption = probe.get("redemption", {})
    if redemption:
        follow.extend([{**redemption, **probe[n], "method": method, "sent": True}
                       for n, method in (("redeem", "POST"), ("readback", "GET"))])
    if (claims["user"] in {r["user"] for r in rows if r["kind"] == "claim"} or claims["activity"] != activity
            or key(claims) in planned or probe["submit"].get("status") != 202
            or not probe["polls"] or state(probe["polls"][-1]) != "SUCCEEDED" or not redemption
            or redemption.get("coupon") != snapshot["claims"].get(key(claims), {}).get("coupon")
            or any(probe[n]["status"] != 200 for n in ("redeem", "readback"))):
        failures.append("new_user_recovery")
    combined = [*responses, *follow]
    errors = inspect_receipts(combined, snapshot)
    if errors:
        failures.append("mysql_or_receipt")
    try:
        reconcile_business(work, {"rows": [*rows, claims]}, activity, before, combined,
                           {**snapshot, "stock_buckets": end["stock_buckets"]})
    except ReconciliationError as exc:
        failures.append(str(exc))
    pending = [k for k, v in snapshot["claims"].items() if v["status"] == "PENDING"]
    remaining = sum(end["stock_buckets"].values())
    if not end["drained"] or pending or end["holders"] or end["due"] or end["active"] or end["quota"] != remaining:
        failures.append("not_drained_or_quota_mismatch")
    background = [r for r in responses if key(r) not in targets and r["sent"]]
    reasons = Counter(f"{r['kind']}/{r.get('status')}/{receipt_label(r)}"
                      for r in background if r["phase"] == "steady")
    bad_background = [key(r) for r in background
                      if (r["kind"] == "redeem" and r.get("status") != 200)
                      or (r["kind"] == "claim" and (r.get("status") != 202 and not (
                          problem(r, 503, "BUSY") and key(r) not in snapshot["claims"])))]
    if bad_background or not any(r["kind"] == "claim" and r.get("status") == 202 for r in background):
        failures.append("background")
    breaker = [dict(at=line.split()[0], **dict(KEY_VALUE.findall(line))) for line in
               (work / "app.log").read_text(errors="replace").splitlines() if 'operation="NEW_RESERVATION"' in line
               and 'breaker_state="' in line]
    if not breaker or any(e["breaker_state"] != "CLOSED" for e in breaker):
        invalid.append("reservation_breaker")
    recovered = [r for r in details if r["passed"] and r["hit"]]
    if not all(r["passed"] for r in details):
        failures.append("targets")
    per_second = defaultdict(Counter)
    for row in targets.values():
        per_second[int(row["offset"]) - formal_start]["planned"] += 1
    for detail in details:
        if detail["sent"]:
            sec = int(received[detail["request_id"]]["start_s"]) - formal_start
            for field in ("sent", "dropped", "hit", "recovered"):
                per_second[sec][field] += int(detail[field])
    return {"arm": arm, "targets_by_first_send_second": dict(sorted(per_second.items())), "logical_sha256": logical, "planned_targets": len(targets),
            "sent_targets": sum(r["sent"] for r in details), "cut_targets": len(dropped),
            "confirmed_hits": sum(r["hit"] for r in details), "recovered_hits": sum(r["recovered"] for r in details),
            "fully_passed_hits": len(recovered),
            "passed_targets": sum(r["passed"] for r in details), "first_sends": counts, "warmup_sends": warmup_counts,
            "client_recovery": latency([r["client_ms"] for r in recovered]),
            "verify_to_grant": latency([r["service_ms"] for r in recovered]),
            "background": reasons, "background_errors": bad_background, "receipt_errors": errors,
            "stock_debit": sum(before.values()) - remaining, "pending": pending, "breaker": breaker,
            "invalid": invalid, "failures": failures, "passed": not invalid and not failures}


def receipt_label(row):
    body = row.get("body")
    if isinstance(body, dict):
        return body.get("code") or body.get("status", "")
    return ""
