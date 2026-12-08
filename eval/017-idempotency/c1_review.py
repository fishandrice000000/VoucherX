"""从原始回执、Broker 全量队列及数据库快照逐号复算 C1。"""
from collections import Counter, defaultdict
from decimal import Decimal

from a1_review import key, latency, read, state, target_rows
from b2_review import recovery_passed
from evidence import (accepted_ids, confirmation_times, epoch_seconds, events, inspect_receipts, load_counts,
                      reconcile_business, ReconciliationError, reply_code, write_json)
from recovery import broker_evidence
from review import cohort


def target_result(row, first, proxy, follow, final, stored, logs, messages):
    rid = row["request_id"]
    retry, lookup = follow.get("retry", {}), follow.get("lookup", {})
    window = follow.get("before_retry") or {}
    release = logs["c1_gate_release"]
    entered = logs["c1_gate_enter"]
    debit = logs["c1_debit"]
    sent = bool(first.get("sent"))
    cut = proxy.get("cut") is True and proxy.get("downstream_bytes") == 0
    disconnected = (sent and first.get("status") is None
                    and (first.get("body") or {}).get("transport_error") == "RemoteDisconnected")
    pending = (window.get("status") == "PENDING" and window.get("coupons") == 0
               and (window["user"], window["activity"]) == (row["user"], row["activity"]))
    released_at = Decimal(release[0]["epoch_ms"]) / 1000 if len(release) == 1 else None
    hit = bool(cut and disconnected and pending and len(entered) == 1 and released_at is not None
               and release[0]["reason"] == "client" and retry
               and epoch_seconds(proxy["received_at"]) <= epoch_seconds(first["reply_at"])
               <= epoch_seconds(lookup["sent_at"]) <= epoch_seconds(retry["sent_at"]) < released_at + Decimal(".001"))
    receipt_rows = [row | trace | {"method": method} for trace, method in (
        (proxy, "POST"), (lookup, "GET"), (retry, "POST"), (final, "GET")) if trace.get("status") is not None]
    errors = []
    if hit and (lookup.get("status"), state(lookup), retry.get("status"), state(retry)) != (200, "PENDING", 202, "PENDING"):
        errors.append("pending_receipts")
    if stored.get("status") != "SUCCEEDED" or not stored.get("coupon") or (
            final.get("status"), state(final)) != (200, "SUCCEEDED"):
        errors.append("missing_final_coupon")
    if pending and stored.get("accepted_at") != window["accepted_at"]:
        errors.append("acceptance_changed")
    if len(debit) != 1 or int(debit[0]["coupon"]) != stored.get("coupon"):
        errors.append("committed_debit_count_or_coupon")
    first_accept = [e for e in logs["claim_acceptance_confirmed"] if e["first_acceptance"] == "true"]
    sends = [(e["first"], e["send_result"]) for e in logs["claim_message_sent"]]
    if len(first_accept) != 1 or sends != [("true", "CONFIRMED")] or [e["origin"] for e in messages] != ["first"]:
        errors.append("acceptance_or_delivery_count")
    if hit and (not window["due_at"] or not stored.get("completed_at")
                or not epoch_seconds(retry["sent_at"]) <= Decimal(stored["completed_at"]) < Decimal(window["due_at"])):
        errors.append("completion_outside_window")
    errors.extend(inspect_receipts(receipt_rows, {"violations": {}, "claims": {rid: stored}, "redemptions": {}}).values())
    return dict(request_id=rid, sent=sent, cut=cut, disconnected=disconnected, pending=pending, hit=hit,
                lookup_sent=bool(lookup), retry_sent=bool(retry), errors=errors, passed=hit and not errors,
                coupon=stored.get("coupon"), accepted_at=stored.get("accepted_at"),
                completed_at=stored.get("completed_at"), release=release, debit=debit, messages=messages)


def review(base, *, save=False):
    proxy = read(base / "c1/proxy.json")

    def inspect(row, first, follow, final, stored, logs, messages):
        return target_result(row, first, proxy.get(row["request_id"], {}), follow, final, stored, logs, messages)

    fields = ("sent", "cut", "disconnected", "pending", "lookup_sent", "retry_sent", "hit", "passed")
    return review_trial(base, "c1", inspect, fields, save=save, observed_ids=proxy.keys())


def review_trial(base, name, inspect, fields, *, save=False, observed_ids=()):
    work = base / name
    plan, rows, db, fixture = (read(work / name) for name in
                              ("plan.json", "responses.json", "database.json", "fixtures.json"))
    activity = fixture["activity"]
    targets = target_rows(plan["rows"])
    manifest = (base / "targets.txt").read_text().splitlines()
    replies = {key(r): r for r in rows}
    followups, finals = (read(work / name) for name in ("followups.json", "target-final.json"))
    follow = {r["request_id"]: r for r in followups}
    final = {r["request_id"]: r for r in finals}
    invalid, violations = [], []
    planned = {key(r): r for r in plan["rows"]}
    if len(targets) != 600 or list(targets) != manifest or len(replies) != len(rows) or replies.keys() != planned.keys():
        invalid.append("manifest_or_plan")
    if (Counter(r["request_id"] for r in finals) != Counter(targets.keys()) or set(observed_ids) - targets.keys()
            or Counter(r["request_id"] for r in followups) != Counter(k for k in targets if replies.get(k, {}).get("sent"))
            or any(any(r.get(k) != v for k, v in planned[key(r)].items()) for r in rows if key(r) in planned)):
        invalid.append("identity_or_trace_coverage")

    logs = list(events(work / "app.log"))
    by_id = defaultdict(lambda: defaultdict(list))
    for event in logs:
        if (rid := event.get("claim_request_id")) in targets:
            by_id[rid][event["event"]].append(event)
    rc = int((work / "broker-reader.exit").read_text())
    try:
        ends, messages = broker_evidence(work / "broker-messages.tsv", 8, targets, 0)
        wire = [tuple(row) for row in read_jsonl(base / "wire.jsonl")]
        counts = Counter((rid, origin) for _, _, rid, origin, _ in wire if rid in targets)
        if (rc or (base / "link-errors.jsonl").stat().st_size or sum(ends.values()) != len(wire)
                or any(dropped for _, _, _, _, dropped in wire)
                or counts != Counter((rid, msg["origin"]) for rid, records in messages.items() for msg in records)):
            invalid.append("broker_history")
    except (OSError, ValueError) as exc:
        invalid.append(f"broker_history: {exc}")
        messages = {}

    details = {rid: inspect(row, replies.get(rid, {}), follow.get(rid, {}), final.get(rid, {}),
                            db["claims"].get(rid, {}), by_id[rid], messages.get(rid, []))
               for rid, row in targets.items()}
    counts = {field: sum(r[field] for r in details.values()) for field in fields}
    if counts["hit"] != len(targets):
        invalid.append("target_window_coverage")
    if any(r["errors"] for r in details.values() if r["hit"]):
        violations.append("target_business")
    hot = {k: v for k, v in fixture["initial"].items() if k.startswith(f"{activity}/")}
    registered = {rid for rid, r in db["claims"].items() if r["activity"] == activity and r["accepted_at"] is not None}
    rechecks = read(work / "rechecks.json")
    problems = inspect_receipts(rows + rechecks, db)
    if problems:
        violations.append({"receipt_errors": problems})
    used = {}
    try:
        accepted, used, _ = reconcile_business(work, plan, activity, hot, rows, db, rechecks=rechecks)
        if registered != accepted:
            violations.append({"unexpected_acceptance": sorted(registered - accepted)})
    except ReconciliationError as exc:
        violations.append(str(exc))
    target_buckets = Counter(f"{activity}/{e['bucket']}" for r in details.values() for e in r["debit"])
    if any(amount > used.get(bucket, 0) for bucket, amount in target_buckets.items()):
        violations.append("target_bucket_balance")

    start, end = confirmation_times(logs, registered)
    if start.keys() != registered or end.keys() != registered:
        invalid.append("completion_evidence")
    stop = float(epoch_seconds(read(work / "load.json")["window_end_at"]))
    ordinary = [r for r in rows if r["phase"] == "steady" and key(r) not in targets]
    background = cohort([r for r in ordinary if r["sent"]], {k: float(t) for k, t in start.items()},
                        {k: float(t) for k, t in end.items()}, stop,
                        {r["claim_request_id"]: r["outcome"] for r in logs if r["event"] == "claim_entry_outcome"})
    background["load"] = load_counts([r for r in plan["rows"] if r["phase"] == "steady" and key(r) not in targets],
                                     ordinary)
    anomalous = [key(r) for r in rows if r["sent"] and key(r) not in targets and not (
        r["kind"] == "redeem" and r["status"] == 200 or r["kind"] == "claim" and (
            (r["status"] == 202 and key(r) in registered)
            or (r["status"] == 503 and reply_code(r) == "BUSY" and key(r) not in registered)))]
    if anomalous:
        violations.append({"unexplained_background_reply": anomalous})
    recovered = recovery_passed(work, db, activity, rows)
    timings = [float((Decimal(r["completed_at"]) - Decimal(r["release"][0]["epoch_ms"]) / 1000) * 1000)
               for r in details.values() if r["passed"]]
    result = dict(passed=not invalid and not violations and recovered, invalid=invalid, violations=violations,
                  planned=len(targets), counts=counts, background=background, issued=len(registered),
                  stock_remaining=sum(db["stock_buckets"].values()), recovered=recovered,
                  release_to_terminal_ms=latency(timings), drain_after_stop_s=max(0, float(max(end.values(), default=0))-stop))
    if save:
        write_json(work / "target-results.json", details)
        write_json(base / "result.json", result)
    return result


def read_jsonl(path):
    import json
    with path.open() as stream:
        return [json.loads(line) for line in stream]
