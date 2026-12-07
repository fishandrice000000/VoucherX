"""从 A2 原始回执复算巡检发券、末张归属与主库守恒。"""

from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json
from uuid import UUID

from a1_review import key, latency, problem, read, state, target_rows
from evidence import epoch_seconds, inspect_receipts, reconcile_business, ReconciliationError

LIMIT_SECONDS = 60
QUIET_SECONDS = 30
STOCK = 27751


def extra_rows(activity, last_load_user):
    """末张原用户、争抢末张的用户和独立活动恢复用户，均使用新账号。"""
    return [dict(kind="claim", activity=activity, user=last_load_user + i,
                 request_id=str(UUID(int=i, version=4))) for i in range(1, 4)]


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def group(records, field):
    result = defaultdict(list)
    for record in records:
        result[record[field]].append(record)
    return result


def micros(receipt, field):
    return int(epoch_seconds(receipt[field]) * 1_000_000)


def coupon_receipt(row, reply):
    body = reply.get("body")
    coupon = body.get("coupon") if isinstance(body, dict) else None
    return (reply.get("status") == 200 and state(reply) == "SUCCEEDED" and isinstance(coupon, dict)
            and body.get("activityId") == row["activity"] and body.get("requestId") == key(row)
            and coupon.get("claimRequestId") == key(row) and coupon.get("userId") == row["user"]
            and coupon.get("activityId") == row["activity"] and bool(coupon.get("id")))


def settled_grant(event):
    return (event.get("action") == "GRANTED" and event.get("result") == "SETTLED"
            and event["before"] is not False and event["after"] == event["before"]
            and all(event.get(k) is False for k in ("holder", "binding", "due_ms", "arrived")))


def inspect_original(row, posts, traces, events, finals, stored):
    """命中与客户端/业务结果分别计数，错误答复不能抹掉已独立确认的命中。"""
    invalid, failures = [], []
    rid, user, activity = key(row), row["user"], row["activity"]
    sent = [p for p in posts if p.get("sent")]
    trace = traces[0] if len(traces) == 1 else {}
    new = [e for e in events if e["op"] == "reserve" and e["result"] == "NEW:1"]
    cut = [e for e in new if e["dropped"]]
    due = [e for e in events if e["op"] == "due"]
    settled = [e for e in events if e["op"] == "settle" and e["result"] == "SETTLED"]
    binding = f"{activity}:1:{user}"
    owned = all(e["request"] == rid and e["user"] == str(user) and e["activity"] == str(activity)
                and e["version"] == "1" for e in events)
    if not owned:
        invalid.append("event_identity")
    hit = False
    total_ms = late_ms = None
    if len(cut) == 1 and sent and trace.get("due_ms") not in (None, "-", False):
        reserve = cut[0]
        at, deadline = int(reserve["at_us"]), int(trace["due_ms"]) * 1000
        hit = (reserve["holder"] == trace.get("holder") == rid and reserve["binding"] == trace.get("binding") == binding
               and reserve["due_ms"] == trace["due_ms"] and int(reserve["before"]) - int(reserve["after"]) == 1
               and reserve["user"] == str(user) and reserve["activity"] == str(activity) and reserve["version"] == "1"
               and trace.get("claim_rows") == trace.get("coupon_rows") == 0
               and micros(sent[0], "sent_at") <= at <= micros(sent[0], "reply_at") <= micros(trace, "observe_start")
               <= micros(trace, "observe_end") < deadline)
        if not micros(sent[0], "sent_at") // 1000 + 15_000 <= deadline // 1000 <= at // 1000 + 15_000:
            invalid.append("inspection_delay")
    if not hit:
        invalid.append("missing_window")
    if len(sent) > 1 or sum(e["op"] == "reserve" for e in events) > 1 or any(e["op"] == "find" for e in events):
        failures.append("original_replayed")
    if any(p.get("activity") != activity or p.get("user") != user for p in sent + finals):
        invalid.append("http_identity")
    if sent and not problem(sent[0], 503, "OUTCOME_UNKNOWN"):
        failures.append("first_receipt")
    lookup = trace.get("lookup", {})
    if trace and not problem(lookup, 404, "CLAIM_NOT_FOUND"):
        (failures if lookup else invalid).append("lookup_before_acceptance")
    if not due:
        invalid.append("scheduler_witness")
    if (len(settled) > 1 or any(not settled_grant(e) for e in settled)
            or any(e["before"] != e["after"] for e in events if e["op"] == "settle" and e["result"] != "SETTLED")):
        failures.append("incorrect_settlement")
    issued = bool(stored and stored["status"] == "SUCCEEDED" and stored["user"] == user and stored["activity"] == activity
                  and stored.get("coupon") and stored.get("coupon_source") == rid.replace("-", "").upper()
                  and stored.get("coupon_user") == user and stored.get("coupon_activity") == activity
                  and stored.get("accepted_at") is not None)
    if stored and not issued:
        failures.append("wrong_mysql_outcome")
    if hit:
        stamp = trace.get("arrived")
        if not (isinstance(stamp, str) and len(stamp) == 26 and stamp.isascii() and stamp.isdigit()
                and stamp == reserve.get("arrived") == reserve.get("original_arrival")
                and all(e.get("arrived") == stamp for e in due)):
            invalid.append("original_arrival_evidence")
        elif issued:
            # timeKey 使用相对 Instant.MIN 的秒及九位纳秒。
            expected = Decimal(stamp[:17]) - 31557014167219200 + Decimal(stamp[17:]) / 1_000_000_000
            if stored.get("arrived_at") is None or Decimal(stored["arrived_at"]) != expected:
                failures.append("wrong_original_arrival")
    if hit and len(settled) == 1:
        done = int(settled[0]["at_us"])
        total_ms, late_ms = (done - at) / 1000, (done - deadline) / 1000
        if total_ms > LIMIT_SECONDS * 1000 or late_ms < 0:
            failures.append("settlement_outside_window")
        if due and not (deadline <= int(due[0]["at_us"]) and deadline <= int(due[0]["cutoff_ms"]) * 1000
                        and int(due[0]["at_us"]) <= done):
            failures.append("scan_order")
        if issued and due:
            accepted = Decimal(stored["accepted_at"]) * 1_000_000
            completed = Decimal(stored["completed_at"]) * 1_000_000
            if not int(due[0]["at_us"]) <= accepted <= completed <= done:
                failures.append("mysql_grant_order")
        if finals and micros(finals[0], "sent_at") < done:
            invalid.append("final_lookup_order")
    if not stored or not settled or len(finals) != 1:
        invalid.append("incomplete_grant_evidence")
    elif not coupon_receipt(row, finals[0]) or (issued and finals[0]["body"]["coupon"]["id"] != stored["coupon"]):
        failures.append("coupon_lookup")
    return dict(request_id=rid, sent=bool(sent), cut=bool(cut), hit=hit, issued=issued,
                reserve_to_settlement_ms=total_ms, due_to_settlement_ms=late_ms,
                invalid=invalid, failures=failures, passed=not invalid and not failures)


def checkpoint_ok(point, stock, quota, *, held=0, initial=STOCK, buckets=128):
    return (point.get("quota") == quota and sum(point["buckets"].values()) == stock
            and len(point["buckets"]) == buckets and min(point["buckets"].values()) >= 0
            and point["statuses"] == ({"SUCCEEDED": initial - stock} if stock < initial else {})
            and all(point[k] == held for k in ("holders", "bindings", "due", "ledger_count"))
            and point["state"] == "ENABLED" and point["version"] == "1")


def grant_ok(row, replies, db):
    posts = [r for r in replies if r["method"] == "POST"]
    gets = [r for r in replies if r["method"] == "GET"]
    return (len(posts) == 1 and posts[0]["status"] == 202 and state(posts[0]) == "PENDING"
            and len(gets) + 1 == len(replies) and replies[0] == posts[0]
            and bool(gets) and micros(posts[0], "reply_at") <= micros(gets[0], "sent_at") and gets[-1]["status"] == 200 and state(gets[-1]) == "SUCCEEDED"
            and all(r["status"] == 200 and state(r) in ("PENDING", "SUCCEEDED") for r in gets)
            and all(all(r[k] == row[k] for k in row) for r in replies)
            and not inspect_receipts(replies, db))


def partial_counts(work):
    """终场快照缺失时仍按现存原件计数，缺少某一分母的证据时保留空值。"""
    totals = dict(planned_targets=None, sent=None, cut=None, hit=None)
    try:
        targets = target_rows(read(work / "plan.json")["rows"])
        totals["planned_targets"] = len(targets)
        first = group([r for r in lines(work / "first.jsonl") if r["kind"] == "claim"], "request_id")
        totals["sent"] = sum(any(p.get("sent") for p in first[rid]) for rid in targets)
        events = group(read(work / "redis-events.json"), "request")
        totals["cut"] = sum(any(e["op"] == "reserve" and e.get("dropped") for e in events[rid]) for rid in targets)
        windows = group(lines(work / "windows.jsonl"), "request_id")
        totals["hit"] = sum(inspect_original(row, first[rid], windows[rid], events[rid], [], None)["hit"]
                            for rid, row in targets.items())
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError):
        pass
    return totals


def review(work):
    plan, fixture, db = (read(work / name) for name in ("plan.json", "preflight.json", "database.json"))
    rows = plan["rows"]
    activity, = {r["activity"] for r in rows if r["kind"] == "claim"}
    planned = {key(r): r for r in rows}
    targets = target_rows(rows)
    extra = extra_rows(activity, max(r["user"] for r in rows if r["kind"] == "claim"))
    abandoned, denied_user, probe_template = extra
    originals = {**targets, key(abandoned): abandoned}
    first, checks = lines(work / "first.jsonl"), lines(work / "checks.jsonl")
    receipts, issues = first + checks, lines(work / "issues.jsonl")
    invalid = [i for i in issues if i["category"] == "invalid"]
    failures = [i for i in issues if i["category"] == "failure"]

    def flag(collection, reason, identity=None):
        collection.append({"reason": reason, "id": identity})
    physical = [{**r, "activity": 1} if r["kind"] == "claim" else r for r in rows]
    digest = hashlib.sha256(json.dumps(physical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    warm = {("warmup", k, s): rate for s in range(90)
            for k, rate in (("claim", 50 if s < 45 else 100), ("redeem", 10))}
    steady = {("steady", k, s): rate for s in range(90, 210) for k, rate in (("claim", 175), ("redeem", 10))}
    frequency = Counter((r["phase"], r["kind"], int(r["offset"])) for r in rows)
    first_by = group([{**r, "id": key(r)} for r in first], "id")
    if (frequency != {**warm, **steady} or digest != plan["logical_sha256"] or len(rows) != len(planned)
            or len({r["user"] for r in rows if r["kind"] == "claim"}) != STOCK - 1
            or Counter(int(r["offset"]) for r in targets.values()) != {s: 5 for s in range(90, 210)}
            or {key(r) for r in extra} & planned.keys()):
        flag(invalid, "plan")
    if (not fixture["passed"] or fixture["initial_quantity"] != STOCK or fixture["bucket_count"] != 128
            or fixture["redemption_inputs"] != {"issued": 2100, "activities": 1, "eligible": 2100, "already_redeemed": 0}
            or read(work / "targets.json") != list(originals)):
        flag(invalid, "fixtures_or_manifest")
    missing = [k for k, row in planned.items() if len(first_by[k]) != 1 or not first_by[k][0].get("sent")
               or any(first_by[k][0].get(f) != v for f, v in row.items())]
    if missing or set(first_by) != set(planned):
        flag(invalid, "dispatch", missing)
    ev = group(read(work / "redis-events.json"), "request")
    traces = group(lines(work / "windows.jsonl"), "request_id")
    by_id = group([{**r, "id": key(r)} for r in checks], "id")
    if set(ev) - originals.keys() - {key(denied_user)} or set(traces) - originals.keys():
        flag(invalid, "unexpected_observed_id")
    details = {}
    for rid, row in originals.items():
        posts = first_by.get(rid, []) + [r for r in by_id[rid] if r["method"] == "POST"]
        finals = [r for r in by_id[rid] if r["step"] == "recovered" and r["method"] == "GET"]
        details[rid] = inspect_original(row, posts, traces[rid], ev[rid], finals, db["claims"].get(rid))
        for category, dest in (("invalid", invalid), ("failures", failures)):
            if details[rid][category]:
                flag(dest, details[rid][category], rid)
    if set(read(work / "dropped.json")) != {k for k in originals if details[k]["cut"]}:
        flag(invalid, "drop_manifest")
    normal = [r for r in first if r["sent"] and key(r) not in targets]
    bad = [key(r) for r in normal if (r["kind"] == "claim" and (r["status"] != 202
           or state(r) != "PENDING" or db["claims"].get(key(r), {}).get("status") != "SUCCEEDED"))
           or (r["kind"] == "redeem" and r["status"] != 200)]
    if bad:
        flag(failures, "ordinary_receipts", bad)
    errors = inspect_receipts(receipts, db)
    if errors:
        flag(failures, "receipt_or_mysql", errors)
    point_rows = lines(work / "points.jsonl")
    points = group(point_rows, "name")
    expected = {"start": (STOCK, STOCK, 0), "bulk": (1, 1, 0), "held": (1, 0, 1),
                "granted": (0, 0, 0), "quiet_start": (0, 0, 0), "quiet_end": (0, 0, 0)}
    for name, (stock, quota, held) in expected.items():
        if len(points[name]) != 1:
            flag(invalid, "checkpoint_missing", name)
        elif not checkpoint_ok(points[name][0], stock, quota, held=held):
            flag(failures, "checkpoint_balance", name)
    if (not issues and ([p["name"] for p in point_rows] != list(expected)
                        or [p["mono"] for p in point_rows] != sorted(p["mono"] for p in point_rows))):
        flag(invalid, "stage_order")
    if points["quiet_start"] and points["quiet_end"]:
        if points["quiet_end"][0]["mono"] - points["quiet_start"][0]["mono"] < QUIET_SECONDS:
            flag(invalid, "quiet_window_short")
    allowed = {**originals, **{key(r): r for r in extra}}
    unexpected = [key(r) for r in checks if key(r) not in allowed and key(r) != "a2-recovery-redemption"]
    if unexpected:
        flag(invalid, "unexpected_client_identity", unexpected)
    denied = by_id[key(denied_user)]
    reserves = [e for e in ev[key(denied_user)] if e["op"] == "reserve"]
    last_settled = [e for e in ev[key(abandoned)] if e["op"] == "settle" and settled_grant(e)]
    if not (len(denied) == len(reserves) == len(last_settled) == 1
            and all(denied[0].get(k) == v for k, v in denied_user.items())
            and denied[0]["step"] == "deny" and denied[0]["method"] == "POST"
            and problem(denied[0], 409, "NO_QUOTA_AVAILABLE") and key(denied_user) not in db["claims"]
            and reserves[0]["result"] == "NO_QUOTA_AVAILABLE" and reserves[0]["before"] == reserves[0]["after"] == "0"
            and last_settled[0]["before"] == "0" and points["held"] and points["granted"]
            and micros(points["held"][0], "at") <= micros(denied[0], "sent_at") <= int(reserves[0]["at_us"])
            <= micros(denied[0], "reply_at") < int(last_settled[0]["at_us"]) <= micros(points["granted"][0], "at")):
        flag(failures, "last_quota_ownership")
    probe = by_id[key(probe_template)]
    probe_activity = probe[0]["activity"] if probe else None
    probe_row = {**probe_template, "activity": probe_activity}
    if (not probe or probe_activity == activity or not grant_ok(probe_row, probe, db)
            or not points["granted"] or micros(probe[0], "sent_at") < micros(points["granted"][0], "at")):
        flag(failures, "recovery_claim")
    coupon = db["claims"].get(key(probe_template), {}).get("coupon")
    redeem = by_id["a2-recovery-redemption"]
    if ([(r["method"], r["status"]) for r in redeem] != [("POST", 200), ("GET", 200)]
            or not coupon or any(r["coupon"] != coupon for r in redeem) or not points["quiet_start"] or not probe
            or not micros(probe[-1], "reply_at") <= micros(redeem[0], "sent_at")
            <= micros(redeem[0], "reply_at") <= micros(redeem[1], "sent_at")
            <= micros(redeem[1], "reply_at") <= micros(points["quiet_start"][0], "at")):
        flag(failures, "recovery_redemption")
    if points["start"] and points["quiet_end"]:
        try:
            reconcile_business(work, {"rows": [*rows, abandoned]}, activity, points["start"][0]["buckets"],
                               [r for r in receipts if key(r) != key(probe_template)],
                               {**db, "stock_buckets": points["quiet_end"][0]["buckets"]})
        except ReconciliationError as exc:
            flag(failures, str(exc))
        expected_ids = {key(r) for r in [*rows, abandoned] if r["kind"] == "claim"}
        if {k for k, c in db["claims"].items() if c["activity"] == activity} != expected_ids:
            flag(failures, "hot_claim_set")
    bulk = [details[k] for k in targets]
    passed = [r for r in bulk if r["passed"] and r["hit"]]
    counts = Counter((r["phase"], r["kind"]) for r in first if r["sent"])
    ordinary = [r for r in normal if r["phase"] == "steady"]
    normal_grants = sum(r["kind"] == "claim" and r["status"] == 202
                        and db["claims"].get(key(r), {}).get("status") == "SUCCEEDED" and key(r) not in errors
                        for r in ordinary)
    normal_redemptions = sum(r["kind"] == "redeem" and r["status"] == 200 and key(r) not in errors for r in ordinary)
    last_send = max((micros(r, "sent_at") for r in first if r.get("sent")), default=None)
    drain_ms = ((micros(points["bulk"][0], "at") - last_send) / 1000 if points["bulk"] and last_send else None)
    return {"ordinary_grants": normal_grants, "ordinary_redemptions": normal_redemptions,
            "stop_to_bulk_empty_observed_ms": drain_ms,
            "planned_targets": len(targets), **{k: sum(r[k] for r in bulk) for k in ("sent", "cut", "hit", "issued")},
            "passed_targets": len(passed), "dispatch": {"/".join(k): v for k, v in counts.items()},
            "reserve_to_settlement": latency([r["reserve_to_settlement_ms"] for r in passed]),
            "due_to_settlement": latency([r["due_to_settlement_ms"] for r in passed]),
            "last_original": details[key(abandoned)], "targets": bulk, "invalid": invalid, "failures": failures,
            "passed": not invalid and not failures}
