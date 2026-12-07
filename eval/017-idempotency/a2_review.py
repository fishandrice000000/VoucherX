"""从 A2 原始回执复算巡检回收、末张流转与主库守恒。"""

from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json
from uuid import UUID

from a1_review import key, latency, problem, read, state, target_rows
from evidence import epoch_seconds, inspect_receipts, reconcile_business, ReconciliationError

LIMIT_SECONDS = 60
QUIET_SECONDS = 30
REFILL = 599
STOCK = 27750


def extra_rows(activity, last_load_user):
    """599 个填充用户、放弃末张的甲、再次来领的乙，均在主发流账号之后。"""
    return [dict(kind="claim", activity=activity, user=last_load_user + i,
                 request_id=str(UUID(int=i, version=4))) for i in range(1, REFILL + 3)]


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def group(records, field):
    result = defaultdict(list)
    for record in records:
        result[record[field]].append(record)
    return result


def micros(receipt, field):
    return int(epoch_seconds(receipt[field]) * 1_000_000)


def closed_receipt(row, reply):
    body = reply.get("body")
    return (reply.get("status") == 200 and state(reply) == "CLOSED"
            and body.get("activityId") == row["activity"] and body.get("requestId") == key(row)
            and body.get("coupon") is None and body.get("failureReason") is None)


def released(event):
    return (event.get("action") == "CLOSED" and event.get("result") == "SETTLED"
            and event["before"] is not False and int(event["after"]) == int(event["before"]) + 1
            and all(event.get(k) is False for k in ("holder", "binding", "due_ms")))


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
    hit = False
    total_ms = late_ms = None
    if len(cut) == 1 and sent and trace.get("due_ms") not in (None, "-", False) and owned:
        reserve = cut[0]
        at, deadline = int(reserve["at_us"]), int(trace["due_ms"]) * 1000
        hit = (reserve["holder"] == trace.get("holder") == rid and reserve["binding"] == trace.get("binding") == binding
               and reserve["due_ms"] == trace["due_ms"] and int(reserve["before"]) - int(reserve["after"]) == 1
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
        (failures if lookup else invalid).append("lookup_before_close")
    if not due:
        invalid.append("scheduler_witness")
    if (len(settled) > 1 or any(not released(e) for e in settled)
            or any(e["before"] != e["after"] for e in events if e["op"] == "settle" and e["result"] != "SETTLED")):
        failures.append("incorrect_return")
    if stored and (stored["status"] != "CLOSED" or stored["user"] != user or stored["activity"] != activity
                   or stored["coupon"] or stored["accepted_at"] is not None):
        failures.append("wrong_mysql_outcome")
    if hit and len(settled) == 1:
        done = int(settled[0]["at_us"])
        total_ms, late_ms = (done - at) / 1000, (done - deadline) / 1000
        if total_ms > LIMIT_SECONDS * 1000 or late_ms < 0:
            failures.append("return_outside_window")
        if due and not (deadline <= int(due[0]["at_us"]) and deadline <= int(due[0]["cutoff_ms"]) * 1000
                        and int(due[0]["at_us"]) <= done):
            failures.append("scan_order")
        if stored and stored["status"] == "CLOSED" and due:
            closed_at = Decimal(stored["completed_at"]) * 1_000_000
            if not int(due[0]["at_us"]) <= closed_at <= done:
                failures.append("mysql_close_order")
        if finals and micros(finals[0], "sent_at") < done:
            invalid.append("final_lookup_order")
    if not stored or not settled or len(finals) != 1:
        invalid.append("incomplete_close_evidence")
    elif not closed_receipt(row, finals[0]):
        failures.append("closed_lookup")
    return dict(request_id=rid, sent=bool(sent), cut=bool(cut), hit=hit, returned=len(settled) == 1
                and released(settled[0]), reserve_to_return_ms=total_ms, due_to_return_ms=late_ms,
                invalid=invalid, failures=failures, passed=not invalid and not failures)


def checkpoint_ok(point, stock, quota, closed, *, held=0):
    return (point.get("quota") == quota and sum(point["buckets"].values()) == stock
            and len(point["buckets"]) == 128 and min(point["buckets"].values()) >= 0
            and point["statuses"] == {k: v for k, v in (("SUCCEEDED", STOCK - stock), ("CLOSED", closed)) if v}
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


def review(work):
    plan, fixture, db = (read(work / name) for name in ("plan.json", "preflight.json", "database.json"))
    rows = plan["rows"]
    activity, = {r["activity"] for r in rows if r["kind"] == "claim"}
    planned = {key(r): r for r in rows}
    targets = target_rows(rows)
    extra = extra_rows(activity, max(r["user"] for r in rows if r["kind"] == "claim"))
    abandoned, winner = extra[-2:]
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
            or len({r["user"] for r in rows if r["kind"] == "claim"}) != STOCK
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
    if set(ev) - originals.keys() - {key(winner)} or set(traces) - originals.keys():
        flag(invalid, "unexpected_observed_id")
    details = {}
    for rid, row in originals.items():
        posts = first_by.get(rid, []) + [r for r in by_id[rid] if r["method"] == "POST"]
        finals = [r for r in by_id[rid] if r["step"] == "closed" and r["method"] == "GET"]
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
    expected = {"start": (STOCK, STOCK, 0, 0), "bulk": (600, 600, 600, 0), "last_one": (1, 1, 600, 0),
                "held": (1, 0, 600, 1), "released": (1, 1, 601, 0),
                "quiet_start": (0, 0, 601, 0), "quiet_end": (0, 0, 601, 0)}
    for name, (stock, quota, closed, held) in expected.items():
        if len(points[name]) != 1:
            flag(invalid, "checkpoint_missing", name)
        elif not checkpoint_ok(points[name][0], stock, quota, closed, held=held):
            flag(failures, "checkpoint_balance", name)
    if (not issues and ([p["name"] for p in point_rows] != list(expected)
                        or [p["mono"] for p in point_rows] != sorted(p["mono"] for p in point_rows))):
        flag(invalid, "stage_order")
    if points["quiet_start"] and points["quiet_end"]:
        if points["quiet_end"][0]["mono"] - points["quiet_start"][0]["mono"] < QUIET_SECONDS:
            flag(invalid, "quiet_window_short")
    allowed = {**originals, **{key(r): r for r in extra}}
    unexpected = [key(r) for r in checks if key(r) not in allowed and key(r) != "a2-last-redemption"]
    if unexpected:
        flag(invalid, "unexpected_client_identity", unexpected)
    for row in extra[:-2]:
        history = by_id[key(row)]
        if (not grant_ok(row, history, db) or not points["bulk"] or not points["last_one"]
                or not micros(points["bulk"][0], "at") <= micros(history[0], "sent_at")
                <= micros(history[-1], "reply_at") <= micros(points["last_one"][0], "at")):
            flag(failures if by_id[key(row)] else invalid, "refill", key(row))
    win = by_id[key(winner)]
    denied = [r for r in win if r["step"] == "deny" and r["method"] == "POST"]
    granted = [r for r in win if r["step"] in ("grant", "query")]
    reserves = [e for e in ev[key(winner)] if e["op"] == "reserve"]
    winner_ms = None
    if not (len(win) == len(denied) + len(granted) and len(denied) == 1 and problem(denied[0], 409, "NO_QUOTA_AVAILABLE")
            and all(denied[0][k] == v for k, v in winner.items()) and grant_ok(winner, granted, db)
            and [e["result"] for e in reserves] == ["NO_QUOTA_AVAILABLE", "NEW:1"]
            and [(e["before"], e["after"]) for e in reserves] == [("0", "0"), ("1", "0")]
            and all((e["activity"], e["user"], e["version"], e["dropped"]) ==
                    (str(activity), str(winner["user"]), "1", False) for e in reserves)):
        flag(failures if win else invalid, "winner_flow", key(winner))
    else:
        returns = [e for e in ev[key(abandoned)] if e["op"] == "settle" and released(e)]
        if (len(returns) != 1 or not points["held"] or not points["released"]
                or int(returns[0]["before"]) != 0 or int(returns[0]["after"]) != 1
                or not micros(points["held"][0], "at") <= micros(denied[0], "sent_at")
                or not int(returns[0]["at_us"]) <= micros(points["released"][0], "at") <= micros(granted[0], "sent_at")
                or not int(reserves[0]["at_us"]) < int(returns[0]["at_us"]) < int(reserves[1]["at_us"])):
            flag(failures, "last_quota_order")
        else:
            winner_ms = (micros(granted[-1], "reply_at") - int(returns[0]["at_us"])) / 1000
            if (winner_ms < 0 or not micros(denied[0], "sent_at") <= int(reserves[0]["at_us"])
                    <= micros(denied[0], "reply_at") < int(returns[0]["at_us"])
                    <= micros(granted[0], "sent_at") <= int(reserves[1]["at_us"])
                    <= micros(granted[0], "reply_at")):
                flag(invalid, "last_http_order")
    coupon = db["claims"].get(key(winner), {}).get("coupon")
    redeem = by_id["a2-last-redemption"]
    if ([(r["method"], r["status"]) for r in redeem] != [("POST", 200), ("GET", 200)]
            or any(r["coupon"] != coupon for r in redeem) or not points["quiet_start"] or not granted
            or not micros(granted[-1], "reply_at") <= micros(redeem[0], "sent_at")
            <= micros(redeem[0], "reply_at") <= micros(redeem[1], "sent_at")
            <= micros(redeem[1], "reply_at") <= micros(points["quiet_start"][0], "at")):
        flag(failures if redeem else invalid, "winner_redemption")
    if points["start"] and points["quiet_end"]:
        try:
            reconcile_business(work, {"rows": [*rows, *extra]}, activity, points["start"][0]["buckets"], receipts,
                               {**db, "stock_buckets": points["quiet_end"][0]["buckets"]})
        except ReconciliationError as exc:
            flag(failures, str(exc))
        expected_ids = {key(r) for r in [*rows, *extra] if r["kind"] == "claim"}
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
            "stop_to_bulk_empty_observed_ms": drain_ms, "last_return_to_winner_coupon_ms": winner_ms,
            "planned_targets": len(targets), **{k: sum(r[k] for r in bulk) for k in ("sent", "cut", "hit", "returned")},
            "passed_targets": len(passed), "dispatch": {"/".join(k): v for k, v in counts.items()},
            "reserve_to_return": latency([r["reserve_to_return_ms"] for r in passed]),
            "due_to_return": latency([r["due_to_return_ms"] for r in passed]),
            "last_original": details[key(abandoned)], "targets": bulk, "invalid": invalid, "failures": failures,
            "passed": not invalid and not failures}
