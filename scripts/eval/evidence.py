"""VoucherX 稳定性评测的回执、提交事件和主库证据核验。"""

from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from heapq import heappop, heappush
import json
import math
import re

KEY_VALUE = re.compile(r'(\w+)="([^"]*)"')
TRACE_ID = re.compile(r"\btrace_id=([0-9a-f]{32})\b")
ACCEPTED_STATES = {"PENDING", "SUCCEEDED", "FAILED"}
FAILURE_REASONS = {"USE_WINDOW_ENDED", "ALREADY_CLAIMED", "SOLD_OUT"}
RECEIPT_STATUSES = {("claim", "POST"): (200, 202), ("claim", "GET"): (200,),
                    ("redeem", "POST"): (200,), ("redeem", "GET"): (200,)}


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def fixture_preflight(options, observed, balances, activities):
    """在发流前用 Hikari、消费端和主库的实值核对计划中的连接池和活动夹具。"""
    app = options.effective_app
    ordinary = "spring.datasource.hikari."
    redemption = "voucherx.redemption.database."
    expected = {app[ordinary + "pool-name"]: ordinary}
    if not app[redemption + "shared"]:
        expected["voucherx-redemption"] = redemption
    pools, checks = {}, {}
    for name, prefix in expected.items():
        gauges = observed["pools"].get(name, {})
        pools[name] = {key: next((m["value"] for m in gauges.get(key, []) if m["statistic"] == "VALUE"), None)
                       for key in ("min", "max")}
        checks[name] = pools[name] == {"min": app[prefix + "minimum-idle"], "max": app[prefix + "maximum-pool-size"]}
    count = options.buckets
    quantity = options.workload.quantity_per_activity
    hot = {f"{activity}/{i}": quantity // count + (i < quantity % count)
           for activity in activities for i in range(count)}
    remaining = balances.keys() - hot.keys()
    checks.update(
        concurrency=observed["grant_consumer_concurrency"] == app["voucherx.claim.delivery.consumer-concurrency"],
        accounts=observed["fixture_accounts"] == max(1, options.workload.claim_users + options.workload.redemption_coupons),
        last_claim_account=observed["last_claim_account_checked"] == (options.workload.claim_users or None),
        claim_activities=len(activities) == options.fixtures["activity_count"],
        initial_stock=all(balances.get(key) == value for key, value in hot.items()),
        redemption_fixture=(len(remaining) == int(options.workload.redemption_coupons > 0)
                            and all(balances[key] == 0 and key.endswith("/0") for key in remaining)),
        queues=[(q["read_queues"], q["write_queues"]) for q in observed["rocketmq_queues"]]
               == [(options.environment["rocketmq"]["read_queues"], options.environment["rocketmq"]["write_queues"])],
    )
    if "preissued_redemptions" in getattr(options, "fixtures", {}):
        budget = options.fixtures["preissued_redemptions"]
        checks["eligible_preissued_coupons"] = observed.get("redemption_fixture") == {
            "issued": budget, "activities": 1, "eligible": budget, "already_redeemed": 0}
    return {"passed": all(checks.values()), "checks": checks, "pools": pools,
            "consumer_concurrency": observed["grant_consumer_concurrency"], "fixture_accounts": observed["fixture_accounts"],
            "claim_activities": sorted(activities), "bucket_count": len(hot),
            "initial_quantity": sum(balances.get(key, 0) for key in hot)}


def percentile(values, fraction=0.99):
    values = sorted(values)
    return values[math.ceil(len(values) * fraction) - 1] if values else None


def events(log):
    """读取逐笔事件及可用的追踪号。"""
    for line in log.read_text(errors="replace").splitlines():
        fields = dict(KEY_VALUE.findall(line))
        if "event" in fields:
            fields["line_time"] = line.split(" ", 1)[0]
            trace_id = TRACE_ID.search(line)
            if trace_id:
                fields["trace_id"] = trace_id.group(1)
            yield fields


def epoch_seconds(iso_time):
    """保留 Java 和 MySQL 共有的九位小数。"""
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", iso_time)
    if not match:
        raise ValueError(f"不能解析回执时刻 {iso_time!r}")
    whole, fraction, zone = match.groups()
    zero = datetime(1970, 1, 1, tzinfo=timezone.utc)
    seconds = datetime.fromisoformat(whole + zone) - zero
    return Decimal(seconds.days * 86400 + seconds.seconds) + Decimal("0." + (fraction or "0"))


def accepted_ids(snapshot, ids):
    """从主库受理事实确定应有确认事件的原号集合。"""
    return {key for key in ids if (row := snapshot["claims"].get(key))
            and row["status"] in ACCEPTED_STATES and row.get("accepted_at", "legacy") is not None}


def confirmation_times(records, ids):
    """按主库受理原号保留首次受理和首次终态确认时刻。"""
    accepted, completed = {}, {}
    for record in records:
        request_id = record.get("claim_request_id")
        if request_id not in ids:
            continue
        if record["event"] == "claim_acceptance_confirmed" and record.get("first_acceptance") == "true":
            accepted.setdefault(request_id, epoch_seconds(record["confirmed_at"]))
        elif record["event"] == "claim_terminal_confirmed" and record.get("first_completion") == "true":
            completed.setdefault(request_id, epoch_seconds(record["confirmed_at"]))
    return accepted, completed


def confirmation_pairs(records, ids):
    return pair_confirmation_times(*confirmation_times(records, ids), ids)


def pair_confirmation_times(accepted, completed, ids):
    paired = {}
    reversed_clocks = []
    for request_id in accepted.keys() & completed.keys():
        elapsed = float((completed[request_id] - accepted[request_id]) * 1000)
        if elapsed >= 0:
            paired[request_id] = elapsed
        else:
            reversed_clocks.append(request_id)
    return {
        "paired_ms": paired,
        "missing_acceptance": sorted(ids - accepted.keys()),
        "missing_terminal": sorted(ids - completed.keys()),
        "missing_both": sorted(ids - (accepted.keys() | completed.keys())),
        "reversed_clocks": sorted(reversed_clocks),
        "p99_ms": percentile(paired.values()),
    }


def unresolved_claims(replies):
    """标识已发出却未确认受理结果的申请。"""
    return {row["request_id"] for row in replies if row["kind"] == "claim" and row["sent"]
            and (row["status"] is None or reply_code(row) == "OUTCOME_UNKNOWN")}


def reply_code(reply):
    """读出可用的错误码，保留无效正文供成功回执核验。"""
    body = reply.get("body")
    return body.get("code") if isinstance(body, dict) else None


def successful_http(status):
    return status is not None and 200 <= status < 300


def grant_window(snapshot, ids, records, start, end, unresolved=()):
    """使用写入时间与应用确认夹住实际提交，单列无法归入固定窗口的券。"""
    confirmed = {record["claim_request_id"]: record for record in records
                 if record["event"] == "claim_terminal_confirmed" and record.get("first_completion") == "true"}
    included, outside, uncertain = [], [], {}
    for key in sorted(ids):
        row = snapshot["claims"].get(key)
        if not row and key in unresolved:
            uncertain[key] = "unresolved_submission"
        if not row or row["status"] != "SUCCEEDED" or not row["coupon"]:
            if row and row["status"] == "PENDING":
                accepted = row.get("accepted_at")
                if accepted is None or Decimal(accepted) < end:
                    uncertain[key] = "still_pending"
                else:
                    outside.append(key)
            continue
        lower = Decimal(row["completed_at"])
        event = confirmed.get(key)
        upper = (epoch_seconds(event["confirmed_at"]) if event and event.get("granted") == "true"
                 and event.get("coupon_id") == str(row["coupon"]) else None)
        if upper is not None and upper < lower:
            uncertain[key] = "clock_order"
        elif lower >= end or (upper is not None and upper < start):
            outside.append(key)
        elif upper is None:
            uncertain[key] = "missing_commit_confirmation"
        elif lower >= start and upper < end:
            included.append(key)
        else:
            uncertain[key] = "straddles_window_edge"
    duration = end - start
    return {"confirmed_in_window": included, "outside_window": outside, "uncertain": uncertain,
            "actual_grants_per_second": float(len(included) / duration),
            "possible_grants_per_second": float((len(included) + len(uncertain)) / duration)}


def claim_receipt_error(reply, stored):
    body = reply.get("body")
    if not isinstance(body, dict):
        return "successful claim receipt is missing its body"
    if not stored or stored["activity"] != reply["activity"] or stored["user"] != reply["user"]:
        return "successful claim receipt has no matching row"
    if body.get("requestId") != reply["request_id"] or body.get("activityId") != stored["activity"]:
        return "claim receipt has a different request or activity"
    state = body.get("status")
    read_only = reply.get("method", "POST") == "GET"
    expected_http = 200 if read_only or state != "PENDING" else 202
    if not isinstance(state, str) or state not in ACCEPTED_STATES | {"CLOSED"} or reply["status"] != expected_http:
        return "claim receipt HTTP status disagrees with its claim status"
    if (state in ACCEPTED_STATES and
            (stored["status"] not in ACCEPTED_STATES or stored.get("accepted_at", "legacy") is None)):
        return "claim receipt has no accepted request"
    if state != "PENDING" and state != stored["status"]:
        return "terminal receipt disagrees with the stored claim status"
    coupon, failure = body.get("coupon"), body.get("failureReason")
    if state == "SUCCEEDED":
        if (not isinstance(coupon, dict) or not stored["coupon"]
                or coupon.get("id") != stored["coupon"] or coupon.get("claimRequestId") != reply["request_id"]
                or coupon.get("activityId") != stored["activity"] or coupon.get("userId") != stored["user"]
                or failure is not None):
            return "successful receipt has missing or mismatched voucher evidence"
        if "coupon_source" in stored and (stored["coupon_source"] != coupon["claimRequestId"].replace("-", "").upper()
                or stored["coupon_activity"] != coupon["activityId"] or stored["coupon_user"] != coupon["userId"]):
            return "voucher evidence disagrees with MySQL"
    elif coupon is not None:
        return "a non-successful claim receipt contains a voucher"
    if state == "FAILED":
        if (not isinstance(failure, str) or failure not in FAILURE_REASONS
                or ("failure_reason" in stored and stored["failure_reason"] != failure)):
            return "failed claim receipt has an invalid failure reason"
    elif failure is not None:
        return "failure reason supplied for a non-failed claim"
    return None


def inspect_receipts(replies, snapshot):
    """用独立主库快照验证每个客户端成功回执。"""
    errors = {name: count for name, count in snapshot["violations"].items() if count}
    for reply in replies:
        if not successful_http(reply.get("status")):
            continue
        kind, method = reply["kind"], reply.get("method", "POST")
        original = reply["request_id" if kind == "claim" else "request_no"]
        if reply["status"] not in RECEIPT_STATUSES.get((kind, method), ()):
            errors[original] = f"unexpected HTTP {reply['status']} for {method} {kind} receipt"
            continue
        if kind == "claim":
            error = claim_receipt_error(reply, snapshot["claims"].get(original))
            if error:
                errors[original] = error
        elif kind == "redeem":
            body = reply.get("body")
            stored = snapshot["redemptions"].get(original)
            if (not isinstance(body, dict) or not stored or stored["coupon"] != reply["coupon"]
                    or body.get("couponId") != stored["coupon"] or body.get("requestNo") != original):
                errors[original] = "successful redemption receipt has no matching row"
                continue
            try:
                matches_time = epoch_seconds(body.get("redeemedAt")) == Decimal(stored["redeemed_at"])
            except (TypeError, ValueError):
                matches_time = False
            if not matches_time:
                errors[original] = "redemption receipt timestamp disagrees with MySQL"
    return errors


class ReconciliationError(ValueError):
    """主库或客户端回执中已发现业务正确性差异。"""


def reconcile_business(work, plan, activity, hot, responses, db, *, rechecks=None):
    """独立核对受理、发券归属、库存扣减及按原号查回的核销结果。"""
    accepted = accepted_ids(db, {r["request_id"] for r in responses if r["sent"] and r["kind"] == "claim"})
    if any(key not in db["stock_buckets"] for key in hot):
        raise ReconciliationError(f"{work} 主库期末缺少库存桶")
    used = {key: initial - db["stock_buckets"][key] for key, initial in hot.items()}
    redeemed = {row["request_no"]: row["coupon"] for row in responses
                if row["kind"] == "redeem" and row.get("status") == 200}
    stored = {key: row["coupon"] for key, row in db["redemptions"].items()}
    if rechecks is not None:
        # 客户端超时后事务仍可能提交。核对原号与券号，业务成功率仍按首次 HTTP 回执评分。
        for row in responses:
            if (row["kind"] == "redeem" and row["sent"] and row["request_no"] in stored
                    and (row["status"] is None or reply_code(row) == "OUTCOME_UNKNOWN")):
                redeemed[row["request_no"]] = row["coupon"]
        redeemed.update({row["request_no"]: row["coupon"] for row in rechecks
                         if row["kind"] == "redeem" and row.get("status") == 200})
    claims = {row["request_id"]: row for row in plan["rows"] if row["kind"] == "claim"}
    coupons = set()
    for request_id in accepted:
        claim = db["claims"][request_id]
        if (claim["status"] != "SUCCEEDED" or not claim["coupon"] or claim["coupon"] in coupons
                or (claim["coupon_source"] or "").lower() != request_id.replace("-", "")
                or claim["activity"] != activity or claim["coupon_activity"] != activity
                or claim["user"] != claims[request_id]["user"] or claim["coupon_user"] != claim["user"]):
            raise ReconciliationError(f"{work} 申请与券归属对账失败 {request_id}")
        coupons.add(claim["coupon"])
    if (any(db["violations"].values()) or sum(used.values()) != len(coupons)
            or not all(0 <= debit <= hot[key] for key, debit in used.items())
            or redeemed != stored):
        raise ReconciliationError(f"{work} 库存或核销对账失败")
    return accepted, used, len(redeemed)


def load_counts(plan, replies):
    return {
        "planned": dict(Counter(row["kind"] for row in plan)),
        "sent": dict(Counter(row["kind"] for row in replies if row["sent"])),
        "with_response": dict(Counter(row["kind"] for row in replies if row.get("status") is not None)),
        "shed_by_generator": dict(Counter(row["kind"] for row in replies if not row["sent"])),
        "timed_out_or_transport_unknown": dict(
            Counter(row["kind"] for row in replies if row["sent"] and row.get("status") is None)),
        "statuses": dict(Counter(f"{row['kind']}:{row.get('status')}:{reply_code(row) or ''}"
                                 for row in replies)),
    }


def stock_debit_work(before, after):
    """从 MySQL 语句摘要的两次采样复算扣桶与正余额候选查询。"""
    def debit(key):
        return key.startswith("UPDATE `stock_bucket`") and "`remaining_quantity` -" in key

    def candidates(key):
        return key.startswith("SELECT `bucket_no` FROM `stock_bucket`") and "`remaining_quantity` >" in key

    def delta(key):
        if key not in after:
            raise ValueError(f"库存 SQL 摘要在计量期间丢失 {key}")
        changes = [b - a for a, b in zip(before.get(key, [0] * 4), after[key], strict=True)]
        if len(changes) != 4 or min(changes) < 0:
            raise ValueError(f"库存 SQL 摘要计数不完整或回退 {key}")
        return changes

    keys = before.keys() | after.keys()
    decrement, = [key for key in keys if debit(key)]
    calls, _, affected, timer = delta(decrement)
    queries = sum(delta(key)[0] for key in keys if candidates(key))
    return {"decrement_calls": calls, "decrement_affected": affected,
            "decrement_ms": timer / 1e9, "positive_bucket_queries": queries}


def database_work(before, after, sent):
    """从窗口前后 MySQL 摘要差计算业务点读、写入和核账成本。"""
    values = Counter()
    tables = r"\b(?:coupon_activity|stock_bucket|claim_request|user_coupon|coupon_redemption)\b"
    point_filter = re.compile(r"\bwhere\s+(?:\w+\s*\.\s*)?"
                              r"(?:request_id|id|claim_request_id|coupon_id)\s*=\s*\?"
                              r"|\bwhere\s+(?:merchant_id|activity_id)\s*=\s*\?\s+and\s+"
                              r"(?:request_no|user_id)\s*=\s*\?")
    for digest, current in after.items():
        if len(current) != 4:
            continue
        old = before.get(digest, [0, 0, 0, 0])
        calls, scanned, affected, time_ps = [count - prior for count, prior in zip(current, old, strict=True)]
        statement = digest.lower().replace("`", "")
        if calls <= 0 or not re.search(tables, statement):
            continue
        if statement.startswith("select"):
            if point_filter.search(statement) and "count (" not in statement:
                values["business_point_reads"] += calls
            if "discrepancy_count" in statement or "minimum_bucket_no" in statement:
                values["audit_sql_calls"] += calls
                values["audit_rows_examined"] += scanned
                values["audit_sql_elapsed_ps"] += time_ps
        if statement.startswith(("insert ", "update ", "delete ")):
            values["business_write_statements"] += calls
            values["business_rows_affected"] += affected
    return {
        **values,
        "business_point_reads_per_10000": 10000 * values["business_point_reads"] / sent if sent else None,
        "business_writes_per_10000": 10000 * values["business_write_statements"] / sent if sent else None,
        "innodb_rows_read": after.get("Innodb_rows_read", [0])[0] - before.get("Innodb_rows_read", [0])[0],
        "innodb_row_lock_waits": after.get("Innodb_row_lock_waits", [0])[0] - before.get("Innodb_row_lock_waits", [0])[0],
        "innodb_row_lock_time_ms":
            after.get("Innodb_row_lock_time", [0])[0] - before.get("Innodb_row_lock_time", [0])[0],
    }


def entry_events_match(windows, arrived):
    """检查每次发送能否各对应一个事件。优先使用最早结束的在途窗口。"""
    if len(windows) != len(arrived):
        return False
    open_until = []
    pending = iter(windows)
    window = next(pending, None)
    for at, _ in arrived:
        while window is not None and window[0] <= at:
            heappush(open_until, window[1])
            window = next(pending, None)
        if not open_until or heappop(open_until) <= at:
            return False
    return True


def entry_attribution(attempts, events):
    """归因首次调用并计数重放。相交的调用共享候选事件，每条证据只对应一次发送。"""
    if not all(attempt.get("sent_at") and attempt.get("reply_at") for attempt in attempts):
        return None, 0, False
    windows = sorted(((epoch_seconds(row["sent_at"]), epoch_seconds(row["reply_at"])) for row in attempts),
                     key=lambda interval: interval[0])
    ordered_events = sorted(events, key=lambda event: event[0])
    first_reason, replays, unknown_first = None, 0, False
    index = 0
    while index < len(windows):
        start, end = windows[index]
        stop = index + 1
        while stop < len(windows) and windows[stop][0] < end:
            end = max(end, windows[stop][1])
            stop += 1
        group = windows[index:stop]
        arrived = [(at, reason) for at, reason in ordered_events if start <= at < end]
        if entry_events_match(group, arrived):
            replays += sum(outcome == "REPLAY" for _, outcome in arrived)
            if index == 0:
                possible = {outcome for _, outcome in arrived}
                if len(possible) > 1:
                    # 固定首个窗口的候选，再检查余下调用是否仍能一一匹配。
                    possible = {outcome for j, (at, outcome) in enumerate(arrived) if at < group[0][1]
                                and entry_events_match(group[1:], arrived[:j] + arrived[j + 1:])}
                if len(possible) == 1:
                    first_reason = possible.pop()
                else:
                    unknown_first = True
        elif index == 0 and (len(group) > 1 or len(arrived) > 1):
            unknown_first = True
        index = stop
    return first_reason, replays, unknown_first


def activity_rejections(replies, records):
    """按归属和首次实际提交去重。逐笔证据缺失的 BUSY 单列为原因未知。"""
    reasons = {"OVERLOADED": "overload", "BREAKER_OPEN": "breaker", "CONNECTION_FAILED": "connection_failure",
               "NO_QUOTA_AVAILABLE": "no_quota", "REPLAY": "replay", "NEW_RESERVATION": "new_reservation"}
    outcomes = defaultdict(list)
    for record in records:
        if record["event"] == "claim_entry_outcome" and record.get("verify_only") == "false":
            key = (record["activity_id"], record["user_id"], record["claim_request_id"])
            outcomes[key].append((epoch_seconds(record["arrived_at"]), record["outcome"]))
    requests = defaultdict(list)
    for row in replies:
        if row["kind"] == "claim":
            requests[(str(row["activity"]), str(row["user"]), row["request_id"])].append(row)
    activities = {}
    for key, attempts in requests.items():
        counts = activities.setdefault(key[0], Counter())
        counts["planned"] += 1
        sent = sorted((row for row in attempts if row["sent"]), key=lambda row: row.get("start_s", row.get("offset", 0)))
        if not sent:
            counts["generator_omitted"] += 1
            continue
        counts["sent"] += 1
        first = sent[0]
        code = reply_code(first)
        if first["status"] in (200, 202):
            counts["recorded"] += 1
        elif first["status"] is None:
            counts["unknown_transport"] += 1
        by_dispatch = {}
        for row in sent:
            by_dispatch.setdefault((row.get("sent_at"), row.get("start_s")), row)
        unique_attempts = list(by_dispatch.values())
        counts["retry_attempts"] += len(unique_attempts) - 1
        outcome, replays, unknown = entry_attribution(unique_attempts, outcomes[key])
        reason = reasons.get(outcome)
        counts["replay_attempts"] += replays
        if unknown:
            counts["unknown_attribution"] += 1
            continue
        if reason != "replay":
            counts["first_new_candidates"] += 1
        if first["status"] is None and not reason:
            counts["unclassified_transport"] += 1
        if reason:
            counts[reason] += 1
        elif code == "BUSY":
            counts["unknown_busy_reason"] += 1
        elif code == "NO_QUOTA_AVAILABLE":
            counts["no_quota"] += 1
        elif code:
            counts[code] += 1
    return {key: {**counts,
                  "overload_rate": counts["overload"] / counts["first_new_candidates"]
                  if (counts["first_new_candidates"] and not counts["unknown_busy_reason"]
                      and not counts["unclassified_transport"] and not counts["unknown_attribution"]) else None}
            for key, counts in activities.items()}


def stable_recovery(samples, limit, after, stable_for, sample_validity, *, deadline=None):
    """确认在负载时钟的截止点前观测到了需要的稳定窗口。"""
    saw_backlog = False
    since = None
    for sample in samples:
        pending = sample["pending"]
        at = sample["at_s"]
        observed_at = sample.get("observed_at_s", at)
        if deadline is not None and Decimal(str(observed_at)) > deadline:
            break
        if isinstance(pending, (int, float)) and pending > limit:
            saw_backlog = True
        age = sample.get("sample.age.seconds")
        if (not saw_backlog or at < after or sample["paused"] != 0 or not isinstance(pending, (int, float))
                or pending > limit or not isinstance(age, (int, float)) or not 0 <= age < sample_validity):
            since = None
        elif since is None:
            since = observed_at
        elif observed_at - since >= stable_for:
            return observed_at
    return None


def mixed_recovery_elapsed(samples, limit, after, stable_for, sample_validity, *, load_start, budget):
    """把相对负载起点的样本换算为重启后耗时，只采信截止点内完成的观察。"""
    load_start = Decimal(str(load_start))
    recovered = stable_recovery(samples, limit, after, stable_for, sample_validity,
                                deadline=Decimal(str(budget)) - load_start)
    return None if recovered is None else float(load_start + Decimal(str(recovered)))
