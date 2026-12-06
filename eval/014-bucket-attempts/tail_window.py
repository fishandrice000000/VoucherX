"""014 的确定性账号计划、尾券计量与逐笔对账。"""

from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/eval"))
from evidence import (ReconciliationError, accepted_ids, confirmation_times, epoch_seconds, events,
                      inspect_receipts, pair_confirmation_times, percentile, reconcile_business,
                      reply_code, stock_debit_work, unresolved_claims)

BUCKETS = 128
QUANTITY = 2048
TAIL = 256
ACCOUNTS = QUANTITY + TAIL
RANDOM_ACCOUNTS = 8192
SEED = 1401
ATTEMPTS = "voucherx.claim.max-bucket-attempts"


def read(path):
    return json.loads(path.read_bytes())


def make_plan(random_accounts=False):
    """账号均为正 int 范围，Java Long.hashCode 在该范围等于账号本身。"""
    rng = random.Random(SEED)
    if random_accounts:
        users = rng.sample(range(1, RANDOM_ACCOUNTS + 1), QUANTITY)
        prepare, tail = users[:-TAIL], users[-TAIL:]
    else:
        prepare = [user for user in range(1, QUANTITY + 1)
                   if user % BUCKETS < 64 or user <= 12 * BUCKETS]
        tail = list(range(QUANTITY + 1, ACCOUNTS + 1))
    rows = []
    for phase, users in (("prepare", prepare), ("tail", tail)):
        if not random_accounts:
            rng.shuffle(users)
        for i, user in enumerate(users):
            offset = i / 128 if phase == "prepare" else (i // 16) / 10
            rows.append({"phase": phase, "kind": "claim", "activity": 1, "user": user,
                         "first_bucket": user % BUCKETS, "offset": offset, "seq": len(rows) + 1,
                         "request_id": str(uuid.UUID(int=rng.getrandbits(128), version=4))})
    return rows


def digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def tail_balances(activity, rows):
    """从发布余额按准备请求及环形换桶规则推算计量起点，供两场独立核对。"""
    balances = [QUANTITY // BUCKETS] * BUCKETS
    for row in rows:
        if row["phase"] == "prepare":
            bucket = row["first_bucket"]
            while balances[bucket] == 0:
                bucket = (bucket + 1) % BUCKETS
            balances[bucket] -= 1
    return {f"{activity}/{i}": quantity for i, quantity in enumerate(balances)}


def score(work, budget):
    """从本场原始证据复算。计量无效、业务违规和未获得足够受理分别报告。"""
    plan = read(work / "plan.json")
    activity = plan["activity"]
    canonical = make_plan(plan.get("random_accounts", False))
    expected = [{**r, "activity": activity} for r in canonical if r["phase"] == "tail"]
    replies = read(work / "tail-responses.json")
    db = read(work / "database-after.json")
    before = read(work / "database-before.json")
    capture = read(work / "window.json")
    snapshots = read(work / "database-counters.json")
    meters = read(work / "event-counters.json")
    invalid, failures = [], []
    config = read(work / "app-config.json")
    entry = read(work / "entry-before.json")
    if (config["app"].get(ATTEMPTS) != budget or
            config["effective_app"].get(ATTEMPTS) != {"value": budget, "source": "process_override"}):
        invalid.append("budget_override")
    if not read(work / "fixture.json")["passed"] or (
            entry["state"], entry["quota"], entry["holds"], entry["rate"], entry["observed_rate"],
            entry["paused"], entry["available_credit"]) != ("ENABLED", TAIL, 0, 200, 200, 0, 100000):
        invalid.append("fixture_or_entry")
    if plan["rows"] != [{**r, "activity": activity} for r in canonical] or plan["logical_sha256"] != digest(canonical):
        invalid.append("plan")
    if len(replies) != len(expected) or any(
            any(actual.get(k) != v for k, v in row.items()) for actual, row in zip(replies, expected)):
        invalid.append("replay_identity")
    sent = [r for r in replies if r["sent"]]
    ids = accepted_ids(db, {r["request_id"] for r in sent})
    grants = {k for k in ids if db["claims"][k]["status"] == "SUCCEEDED"}
    starting_stock = tail_balances(activity, canonical)
    empty_success = sum(starting_stock[f"{activity}/{r['first_bucket']}"] == 0
                        and r["request_id"] in grants for r in expected)
    pending = sorted(k for k in ids if db["claims"][k]["status"] == "PENDING")
    failed = Counter(db["claims"][k]["failure_reason"] for k in ids if db["claims"][k]["status"] == "FAILED")
    checks = read(work / "unknown-rechecks.json")
    errors = inspect_receipts([*sent, *checks], db)
    if errors or unresolved_claims(sent):
        failures.append("receipts")
    rejected = Counter(reply_code(r) or str(r["status"]) for r in sent if r["status"] not in (200, 202))
    for r in sent:
        if r["status"] in (200, 202):
            continue
        if (r["status"], reply_code(r)) not in {(503, "BUSY"), (409, "NO_QUOTA_AVAILABLE")} or r["request_id"] in ids:
            failures.append("unexpected_response")
            break
    if before["stock_buckets"] != starting_stock:
        invalid.append("starting_stock")
    try:
        reconcile_business(work, plan, activity, before["stock_buckets"], sent, db, rechecks=checks)
    except ReconciliationError as error:
        failures.append(str(error))
    if set(db["claims"]) - set(before["claims"]) != ids:
        failures.append("unexpected_claims")

    records = [r for r in events(work / "app.log") if r.get("claim_request_id") in ids]
    accepted, completed = confirmation_times(records, ids)
    pairs = pair_confirmation_times(accepted, completed, ids)
    if len(pairs["paired_ms"]) != len(ids):
        invalid.append("confirmation_pairs")
    for record in records:
        if record["event"] == "claim_terminal_confirmed" and record.get("first_completion") == "true":
            if record.get("granted") != str(record["claim_request_id"] in grants).lower():
                failures.append("terminal_disagrees_with_mysql")
                break
    lag = percentile([(r["start_s"] - r["offset"]) * 1000 for r in sent])
    if len(sent) != TAIL or lag is None or lag > 20:
        invalid.append("dispatch")
    clocks = read(work / "clock.json")
    steps = [abs(b - a) / 1e6 for a, b in zip(clocks, clocks[1:])]
    if not steps or max(steps) > 10:
        invalid.append("clock")
    try:
        costs = stock_debit_work(snapshots["before"], snapshots["after"])
    except ValueError as error:
        invalid.append(f"stock_sql_counters: {error}")
        costs = dict.fromkeys(("decrement_calls", "decrement_affected", "decrement_ms", "positive_bucket_queries"))
    updates, affected, queries = (costs[k] for k in ("decrement_calls", "decrement_affected", "positive_bucket_queries"))
    if updates is not None and (affected < len(grants) or updates - affected < empty_success or queries < empty_success):
        invalid.append("stock_sql_coverage")
    counts = {k: v - meters["before"][k] for k, v in meters["after"].items()}
    if min(counts.values()) < 0 or counts["first_acceptance"] != len(ids):
        invalid.append("event_counters")
    if counts["new_reservation"] != len(ids) or counts["no_quota"] != rejected["NO_QUOTA_AVAILABLE"]:
        failures.append("entry_reconciliation")
    if pending or not capture["drained"]:
        failures.append("pending")
    end = epoch_seconds(capture["window_end_at"])
    first_sent = min((epoch_seconds(r["sent_at"]) for r in sent), default=None)
    grant_times = sorted(completed[k] for k in grants if k in completed)
    p99 = percentile([pairs["paired_ms"][k] for k in grants if k in pairs["paired_ms"]])
    complete = len(grant_times) == TAIL
    drain_ms = None
    if capture["drained"] and len(pairs["paired_ms"]) == len(ids):
        drain_ms = max(0., float((max(completed.values(), default=end) - end) * 1000))
    entry_p99 = percentile([(r["done_s"] - r["start_s"]) * 1000 for r in sent])
    if drain_ms is not None and drain_ms > 10000:
        failures.append("drain_sla")
    if p99 is not None and p99 > 500:
        failures.append("grant_sla")
    if entry_p99 is not None and entry_p99 > 150:
        failures.append("entry_sla")
    return {"invalid": invalid, "failures": failures, "sent": len(sent), "accepted": len(ids),
            "short_of_target": TAIL - len(grants), "granted": len(grants), "rejected": dict(rejected),
            "remaining": sum(db["stock_buckets"].values()), "pending_ids": pending, "failed_terminals": dict(failed),
            "empty_first_success": empty_success, "confirmation_pairs": pairs, "receipt_errors": errors,
            "dispatch_lag_p99_ms": lag, "clock_step_max_ms": max(steps, default=None), "entry_p99_ms": entry_p99,
            "grant_p99_ms": p99, "grant_p99_samples": len(grants.intersection(pairs["paired_ms"])), "drain_ms": drain_ms,
            "last_coupon_ms": float((grant_times[-1] - first_sent) * 1000) if complete else None,
            "last_32_ms": float((grant_times[-1] - grant_times[-33]) * 1000) if complete else None,
            "event_counts": counts, **costs,
            "updates_per_grant": updates / len(grants) if grants and updates is not None else None,
            "queries_per_grant": queries / len(grants) if grants and queries is not None else None}
