"""读取单场 Mock 私有控制面并保存精确的独立渠道原件。"""

from collections import Counter
from decimal import Decimal
import json
import os
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


FORMAT = "mock-memory-v1"
STATES = {"PENDING", "IN_FLIGHT", "ACKNOWLEDGED", "EXHAUSTED"}


def expected_settings(delay):
    low, high = delay
    return {
        "bethere.mock.ledger-format": FORMAT,
        "bethere.mock.artificial-delay": "PT0S",
        "bethere.mock.pay-delay-min-millis": low,
        "bethere.mock.pay-delay-max-millis": high,
        "bethere.mock.callback.connect-timeout": "PT0.3S",
        "bethere.mock.callback.call-timeout": "PT1S",
        "bethere.mock.callback.max-attempts": 4,
        "bethere.mock.callback.retry-delays": ["PT1S", "PT3S", "PT10S"],
        "bethere.mock.callback.concurrency": 256,
        "bethere.mock.fault-injection.enabled": False,
    }


def request(path, expected=None, timeout=3, *, env=os.environ):
    base = env.get("BETHERE_MOCK_OBSERVATION_URL", "http://127.0.0.1:28090")
    if urlsplit(base).hostname not in ("127.0.0.1", "::1", "localhost"):
        raise ValueError("渠道控制面须通过本机回环访问")
    token = env["BETHERE_MOCK_OBSERVATION_TOKEN"]
    with urlopen(Request(f"{base}/internal/mock-ledger/{path}", headers={"BeThere-Mock-Token": token}),
                 timeout=timeout) as response:
        value = json.load(response, parse_float=Decimal)
    if value.get("format") != FORMAT or not value.get("bootId") or not value.get("runId"):
        raise ValueError("渠道控制面缺少已知版本或进程标识")
    if expected is None:
        expected = {key: env[name] for key, name in (
            ("bootId", "BT_MOCK_BOOT_ID"), ("runId", "BT_MOCK_RUN_ID")) if name in env}
    for key, wanted in expected.items():
        if value.get(key) != wanted:
            raise ValueError(f"渠道控制面 {key} 不匹配：期望 {wanted}，实际 {value.get(key)}")
    return value


def sample_clock(env=os.environ):
    """以最窄往返记录渠道实时钟偏差，保留所有原件和启动身份。"""
    samples = []
    for _ in range(6):
        before = time.time_ns()
        status = request("status", env=env)
        now = int(Decimal(status["now"]) * 1_000_000_000)
        after = time.time_ns()
        samples.append(dict(sentNs=before, dbNs=now, returnedNs=after, lowMs=(now-after)/1e6,
                            highMs=(now-before)/1e6, bootId=status["bootId"], runId=status["runId"]))
    if len({(r["runId"], r["bootId"]) for r in samples}) != 1:
        raise ValueError("校钟期间 Mock 启动身份变化")
    best = min(samples, key=lambda r: r["returnedNs"] - r["sentNs"])
    return dict(lowMs=best["lowMs"], highMs=best["highMs"], samples=samples)


def snapshot():
    """捕获原始账本和接收证据，核验导出前后的身份、收款与发送进度。"""
    before = request("status")
    identity = {key: before[key] for key in ("runId", "bootId", "startedAt")}
    sent = time.time_ns()
    raw = request("snapshot", identity, timeout=30)
    returned = time.time_ns()
    after = request("status", identity)
    return raw, {"before": before, "after": after, "sentNs": sent, "returnedNs": returned}


def ledger(raw):
    """将独立快照映射到历史评分的表形输出，原件仍保存在同目录。"""
    def payment(r):
        fields = (
            ("payment_id", "paymentId"), ("order_id", "orderId"), ("amount_cents", "amountCents"),
            ("deadline", "deadline"), ("status", "status"), ("transaction_id", "transactionId"),
            ("received_cents", "receivedCents"), ("paid_at", "paidAt"), ("refund_id", "refundId"),
            ("refunded_cents", "refundedCents"), ("refunded_at", "refundedAt"),
        )
        return {target: r[source] for target, source in fields}

    originals = [payment(r) for r in raw["payments"]]
    attempts, callbacks = [], []
    for row in raw["attempts"]:
        attempt, delivery = row["result"], row["delivery"]
        notice = delivery["notice"]
        attempts.append(dict(payment_id=attempt["paymentId"], attempt_id=attempt["attemptId"],
                             result=attempt["attemptResult"]))
        callbacks.append(dict(notice_id=notice["noticeId"], payment_id=attempt["paymentId"],
                              attempt_id=attempt["attemptId"], sent_count=delivery["sentCount"],
                              acknowledged=delivery["status"] == "ACKNOWLEDGED", state=delivery["status"],
                              acknowledged_at=delivery["acknowledgedAt"], next_send_at=delivery["nextSendAt"],
                              payload=notice))
    return {
        "channel": sorted(originals, key=lambda r: r["payment_id"]),
        "channel_attempts": sorted(attempts, key=lambda r: (r["payment_id"], r["attempt_id"])),
        "callbacks": sorted(callbacks, key=lambda r: r["notice_id"]),
    }


def evidence_issues(raw, transport, runtime, end_clock):
    """核对导出原件是否来自本场启动且覆盖全部账目，核对回调已完成或耗尽。"""
    wanted = (FORMAT, runtime["project"], runtime["mockBootId"])
    identity = ("format", "runId", "bootId")
    rows = [raw, transport["before"], transport["after"]]
    if any(tuple(r.get(k) for k in identity) != wanted for r in rows):
        yield "snapshot-instance"
    clock_samples = [*runtime["mockClockStart"]["samples"], *end_clock["samples"]]
    if (len(clock_samples) != 12
            or any((r.get("runId"), r.get("bootId")) != wanted[1:] for r in clock_samples)):
        yield "clock-instance"
    started, captured = (Decimal(raw[k]) for k in ("startedAt", "capturedAt"))
    before, after = transport["before"], transport["after"]
    if not (
        all(Decimal(r["startedAt"]) == started for r in rows)
        and started <= Decimal(before["now"]) <= captured <= Decimal(after["now"])
        and transport["sentNs"] + min(0, int(end_clock["lowMs"] * 1_000_000)) <= captured * 1_000_000_000
        <= transport["returnedNs"] + max(0, int(end_clock["highMs"] * 1_000_000))
    ):
        yield "snapshot-clock"
    if not (
        len(raw["payments"]) == before["payments"] == after["payments"]
        and len(raw["attempts"]) == before["attempts"] == after["attempts"]
    ):
        yield "snapshot-count"
    originals = {r["paymentId"]: r for r in raw["payments"]}
    seen = set()
    deliveries = []
    for row in raw["attempts"]:
        result, delivery = row["result"], row["delivery"]
        key = (result["paymentId"], result["attemptId"])
        original = originals.get(key[0])
        if (key in seen or not original or any(result[k] != original[k] for k in ("orderId", "deadline", "amountCents"))
                or delivery["notice"]["statement"] != result):
            yield "snapshot-attempt-payload"
            break
        state = delivery["status"]
        if (
            (state == "ACKNOWLEDGED") != (delivery["acknowledgedAt"] is not None)
            or (state == "PENDING") != (delivery["nextSendAt"] is not None)
            or not 0 <= delivery["sentCount"] <= 4
            or (state in ("ACKNOWLEDGED", "IN_FLIGHT") and not delivery["sentCount"])
            or (state == "EXHAUSTED" and delivery["sentCount"] != 4)
            or (delivery["acknowledgedAt"] is not None and not started <= Decimal(delivery["acknowledgedAt"]) <= captured)
        ):
            yield "snapshot-notification-state"
            break
        if result["attemptResult"] in ("PAID", "ALREADY_PAID") and any(
            result[k] != original[k] for k in ("transactionId", "paidAt", "receivedCents")
        ):
            yield "snapshot-attempt-funds"
            break
        seen.add(key)
        deliveries.append(delivery)
    counts = Counter(r["status"] for r in deliveries)
    if (
        counts.keys() - STATES or dict(counts) != {k: v for k, v in after["callbacks"].items() if v}
        or sum(r["sentCount"] for r in deliveries) != after["sends"]
        or counts["PENDING"] or counts["IN_FLIGHT"] or after["scheduled"] or after["outstanding"]
    ):
        yield "snapshot-callback-count"
