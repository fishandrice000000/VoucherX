"""为选场额外复核付款执行前拒绝的证据，不修改原评分。"""

from collections import Counter
from math import isfinite

import bt_consumer_resources as consumers
from bt_score import body, jsonl, read_json

REJECTED = "bethere.payment.executor.rejected"
REASONS = {"queue_timeout", "full"}
OUTBOX_GAUGES = {"bethere.payment.outbox.active", "bethere.payment.outbox.send.queue",
                 "bethere.payment.outbox.ack.queue"}


def executor_balance(raw, stopped, rejected_until, expected):
    """从预热前和所需尾部的真实应用样本读取执行器累计拒绝差。"""
    run = read_json(raw / "client/run.json")
    before = after = None
    for row in jsonl(raw / "app-samples.jsonl"):
        if "error" in row:
            continue
        counts = {}
        for meter in row["meters"]:
            if meter["name"] == REJECTED:
                reason, count = meter["tags"]["reason"], meter["value"]
                if (meter["statistic"] != "COUNT" or reason in counts or not isfinite(count)
                        or int(count) != count or count < 0):
                    return None
                counts[reason] = int(count)
        if row["ns"] < run["warmupStartNs"]:
            before = counts
        if row["ns"] >= max(stopped, rejected_until):
            after = counts
    if before is None or after is None:
        return None
    delta = Counter(after)
    delta.subtract(before)
    if any(count < 0 or count and reason not in REASONS for reason, count in delta.items()):
        return None
    return dict(+delta) if delta.total() == expected else None


def payment_overload(raw, expected_trial):
    """逐号验证唯一的异常是执行器排队拒绝，缺证和不符均由原安全停档处理。"""
    try:
        return inspect_overload(raw, expected_trial)
    except (KeyError, TypeError, ValueError, ArithmeticError, OSError):
        return None


def inspect_overload(raw, expected_trial):
    score = read_json(raw / "report.json")
    business, performance = score["business"], score["performance"]
    metrics = score["metrics"]
    cap = metrics["capacity"]
    if (score["trial"] != expected_trial or cap["snapshotComplete"] is not True
            or score["measurement"] != {"pass": True, "issues": []} or business["pass"] is not False):
        return None
    bad = Counter(cap["payment"]["rejectedOriginals"])
    if (not bad or any(n != 1 for n in bad.values()) or cap["payment"]["unresolvedOriginals"]
            or Counter(cap["unfulfilledOriginals"]) != bad):
        return None
    issues = Counter((row["issue"], tuple(row["ids"])) for row in business["issues"])
    expected = Counter({("scheduled-payment-unsuccessful", (rid,)): 1 for rid in bad})
    expected[("capacity-accepted-original-unfulfilled", tuple(sorted(bad)))] = 1
    if issues != expected:
        return None
    if expected_trial["capacity"]["stage"] != "calibration":
        limit = performance["checks"]["capacity-payment-rejections"]
        if performance["verdict"] != "fail" or limit != {"actual": len(bad), "maximum": 0, "pass": False}:
            return None
    elif performance["verdict"] not in ("pass", "fail"):
        return None
    if any(metrics["mqAcceptance"][key] for key in ("unresolvedUnknownOriginals", "confirmedUndecidedOriginals")):
        return None
    end = read_json(raw / "payment-drain.json")
    if (end != metrics["paymentOutbox"]["end"] or set(end["gauges"]) != OUTBOX_GAUGES
            or any(end["gauges"].values()) or any(end[k] for k in ("pendingEvents", "pendingIssues", "pendingNotices"))):
        return None
    final = read_json(raw / "final-queues.json")
    settings = read_json(raw / "runtime.json")["requestedApp"]
    if not consumers.ready(final, settings) or any(list(consumers.pending(g)) for g in consumers.groups(final).values()):
        return None

    originals = {rid: score["originals"][rid] for rid in bad}
    if any(row["requestStatus"] != "SUCCEEDED" or row["orderStatus"] != "AWAITING_PAYMENT"
           or not all(row[k] is not None for k in ("orderId", "mqAcceptedNs", "lockCommitNs", "seenLockNs", "firstPaymentSentNs"))
           or any(row[k] is not None for k in ("paidNs", "paymentId", "confirmedNs", "issueCommitNs", "ticketId", "returnedNs"))
           or row["paidAttemptIds"] for row in originals.values()):
        return None
    excluded = {row["orderId"]: rid for rid, row in originals.items()}
    if len(excluded) != len(bad):
        return None
    order_paths = {f"/api/orders/{oid}/payments": rid for oid, rid in excluded.items()}
    clicks, accepts, rejected_attempts = Counter(), Counter(), set()
    last = 0
    for call in jsonl(raw / "client/http.jsonl"):
        rid, path = call.get("requestId"), call["path"]
        if (rid in bad and call["action"] == "pay") or path in order_paths and call["method"] == "POST":
            if (rid not in bad or order_paths.get(path) != rid or call["action"] != "pay" or call["method"] != "POST"
                    or call["status"] != 503 or body(call) != {"code": "PAYMENT_BUSY"} or not call["serverReceivedAt"]
                    or call.get("omitted") is not False or call["sentNs"] != originals[rid]["firstPaymentSentNs"]
                    or call["accountId"] != originals[rid]["accountId"] or call["phase"] != originals[rid]["phase"]
                    or not call["attemptId"] or call["returnedNs"] < call["sentNs"]):
                return None
            clicks[rid] += 1
            rejected_attempts.add(call["attemptId"])
            last = max(last, call["returnedNs"])
        if rid in bad and call["action"] == "purchase":
            if call["status"] != 202 or body(call).get("requestId") != rid or call.get("receiptReceived") is not True:
                return None
            accepts[rid] += 1
    if clicks != bad or accepts != bad or len(rejected_attempts) != len(bad):
        return None

    platform = read_json(raw / "snapshot/platform.json")
    channel = read_json(raw / "snapshot/channel.json")
    held = {r["id"]: r for r in platform["orders"] if r["status"] == "AWAITING_PAYMENT"}
    if (len(held) != len(bad) or set(held) != set(excluded) or any(
        (r["purchase_request_id"], r["account_id"], r["session_id"]) !=
        (excluded[oid], originals[excluded[oid]]["accountId"], originals[excluded[oid]]["sessionId"])
        or r["ticket_id"] is not None or r["returned_at"] is not None or r["lock_decided_at"] is None
        for oid, r in held.items()
    )):
        return None
    settled = {r["id"] for r in platform["orders"] if r["status"] in ("ISSUED", "CHECKED_IN")}
    if (len(settled) + len(held) != len(platform["orders"]) or not settled or platform["refunds"]):
        return None
    for rows in (platform["payments"], platform["tickets"], platform["payment_outbox"], channel["channel"]):
        if len(rows) != len(settled) or {r["order_id"] for r in rows} != settled:
            return None  # 每个已出票订单都有且只有一次实收、确认、Outbox 和票；拒绝原单无这些事实。
    payment_ids = {r["payment_id"] for r in platform["payments"]}
    for rows, field, status in ((platform["attempts"], "status", "PAID"), (channel["channel_attempts"], "result", "PAID")):
        if ({r["payment_id"] for r in rows} != payment_ids or any(
                r[field] != status or r["attempt_id"] in rejected_attempts for r in rows)):
            return None
    if (any(r["confirmed_at"] is None for r in platform["payments"])
            or any(r["published_at"] is None or r["next_publish_at"] is not None for r in platform["payment_outbox"])
            or any(r["status"] != "PAID" or r["refund_id"] is not None for r in channel["channel"])
            or any(not r["acknowledged"] or r["payment_id"] not in payment_ids for r in channel["callbacks"])):
        return None
    counter = executor_balance(raw, read_json(raw / "client/run.json")["stopNs"], last, len(bad))
    if counter is None:
        return None
    return {"rejectedOriginals": sorted(bad), "executorRejections": counter, "settledOrders": len(settled)}
