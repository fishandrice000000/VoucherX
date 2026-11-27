"""VoucherX 稳定性评测的回执、提交事件和主库证据核验。"""

from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import re

KEY_VALUE = re.compile(r'(\w+)="([^"]*)"')
TRACE_ID = re.compile(r"\btrace_id=([0-9a-f]{32})\b")


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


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


def confirmation_pairs(records, ids):
    accepted, completed = {}, {}
    for record in records:
        request_id = record.get("claim_request_id")
        if request_id not in ids:
            continue
        if record["event"] == "claim_acceptance_confirmed" and record.get("first_acceptance") == "true":
            accepted.setdefault(request_id, epoch_seconds(record["confirmed_at"]))
        elif record["event"] == "claim_terminal_confirmed" and record.get("first_completion") == "true":
            completed.setdefault(request_id, epoch_seconds(record["confirmed_at"]))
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
        "missing_acceptance": sorted(completed.keys() - accepted.keys()),
        "missing_terminal": sorted(accepted.keys() - completed.keys()),
        "reversed_clocks": sorted(reversed_clocks),
        "p99_ms": percentile(paired.values()),
    }


def inspect_receipts(replies, snapshot):
    """用独立主库快照验证每个客户端成功回执。"""
    errors = {name: count for name, count in snapshot["violations"].items() if count}
    for reply in replies:
        body = reply.get("body")
        if reply["kind"] == "claim" and reply.get("status") in (200, 202):
            request_id = reply["request_id"]
            stored = snapshot["claims"].get(request_id)
            if not stored or stored["activity"] != reply["activity"] or stored["user"] != reply["user"]:
                errors[request_id] = "successful claim receipt has no matching row"
            elif body.get("requestId") != request_id:
                errors[request_id] = "successful claim receipt has a different original number"
            elif body.get("coupon") and int(body["coupon"]["id"]) != stored["coupon"]:
                errors[request_id] = "claim receipt has a different voucher"
        elif reply["kind"] == "redeem" and reply.get("status") == 200:
            original = reply["request_no"]
            stored = snapshot["redemptions"].get(original)
            if (not stored or stored["coupon"] != reply["coupon"] or int(body["couponId"]) != stored["coupon"]
                    or body.get("requestNo") != original):
                errors[original] = "successful redemption receipt has no matching row"
            elif epoch_seconds(body["redeemedAt"]) != Decimal(stored["redeemed_at"]):
                errors[original] = "redemption receipt timestamp disagrees with MySQL"
    return errors


def load_counts(plan, replies):
    return {
        "planned": dict(Counter(row["kind"] for row in plan)),
        "sent": dict(Counter(row["kind"] for row in replies if row["sent"])),
        "with_response": dict(Counter(row["kind"] for row in replies if row.get("status") is not None)),
        "shed_by_generator": dict(Counter(row["kind"] for row in replies if not row["sent"])),
        "timed_out_or_transport_unknown": dict(
            Counter(row["kind"] for row in replies if row["sent"] and row.get("status") is None)),
        "statuses": dict(Counter(f"{row['kind']}:{row.get('status')}:{(row.get('body') or {}).get('code', '')}"
                                 for row in replies)),
    }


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


def activity_rejections(replies):
    """各活动本轮唯一首申请号按回执分类，并标出发生器漏发和回执未知。"""
    activities = {}
    for row in replies:
        if row["kind"] != "claim":
            continue
        counts = activities.setdefault(str(row["activity"]), Counter())
        counts["planned"] += 1
        if not row["sent"]:
            counts["generator_omitted"] += 1
            continue
        counts["sent"] += 1
        if row["status"] in (200, 202):
            counts["recorded"] += 1
        elif row["status"] is None:
            counts["unknown_transport"] += 1
        else:
            code = row["body"].get("code", f"http_{row['status']}")
            counts[code] += 1
    return {key: {**counts, "busy_rate": counts["BUSY"] / counts["sent"] if counts["sent"] else None}
            for key, counts in activities.items()}
