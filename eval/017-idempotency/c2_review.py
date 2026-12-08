"""逐号复算同时在途的重提区间和 C2 业务结果。"""
from decimal import Decimal

from a1_review import state
from c1_review import review_trial
from c2 import NAME, RETRIES
from evidence import epoch_seconds, inspect_receipts


def overlaps(attempts, start):
    """使用同一 JVM 的单调时钟，计算所有调用共有的正长度区间。"""
    return bool(attempts and max(int(a[start]) for a in attempts) < min(int(a["finished_ns"]) for a in attempts))


def inspect(row, first, follow, final, stored, logs, messages):
    rid = row["request_id"]
    window = follow.get("before_retry") or {}
    retries = [r for r in follow.get("retries", []) if "sent_at" in r]
    attempts = logs["c2_retry"]
    release = logs["c1_gate_release"]
    debit = logs["c1_debit"]
    sent = bool(first.get("sent"))
    first_ok = sent and (first.get("status"), state(first)) == (202, "PENDING")
    pending = (window.get("status") == "PENDING" and window.get("coupons") == 0
               and (window["user"], window["activity"]) == (row["user"], row["activity"]))
    released_at = Decimal(release[0]["epoch_ms"]) / 1000 if len(release) == 1 else None
    attempt_ids = list(range(1, RETRIES + 1))
    hit = bool(first_ok and pending and len(logs["c1_gate_enter"]) == 1 and released_at is not None
               and release[0]["reason"] == "client" and [r["attempt"] for r in retries] == attempt_ids
               and sorted(int(a["attempt"]) for a in attempts) == attempt_ids
               and all(a["released"] == "true" and (int(a["user_id"]), int(a["activity_id"])) ==
                       (row["user"], row["activity"]) and epoch_seconds(first["reply_at"])
                       <= epoch_seconds(a["arrived_at"]) <= epoch_seconds(a["finished_at"])
                       < released_at + Decimal(".001") for a in attempts)
               and overlaps(attempts, "entered_ns"))
    receipts = [row | r for r in [first, *retries] if r.get("status") is not None]
    if final.get("status") is not None:
        receipts.append(row | final | {"method": "GET"})
    errors = []
    if hit and any((r.get("status"), state(r)) != (202, "PENDING") for r in retries):
        errors.append("pending_receipts")
    if stored.get("status") != "SUCCEEDED" or not stored.get("coupon") or (
            final.get("status"), state(final)) != (200, "SUCCEEDED"):
        errors.append("missing_final_coupon")
    if pending and stored.get("accepted_at") != window["accepted_at"]:
        errors.append("acceptance_changed")
    if len(debit) != 1 or int(debit[0]["coupon"]) != stored.get("coupon"):
        errors.append("committed_debit_count_or_coupon")
    accepts = [e for e in logs["claim_acceptance_confirmed"] if e["first_acceptance"] == "true"]
    sends = [(e["first"], e["send_result"]) for e in logs["claim_message_sent"]]
    if len(accepts) != 1 or sends != [("true", "CONFIRMED")] or [e["origin"] for e in messages] != ["first"]:
        errors.append("acceptance_or_delivery_count")
    if hit and (not window["due_at"] or not stored.get("completed_at")
                or not max(epoch_seconds(a["finished_at"]) for a in attempts)
                <= Decimal(stored["completed_at"]) < Decimal(window["due_at"])):
        errors.append("completion_outside_window")
    errors.extend(inspect_receipts(receipts, {"violations": {}, "claims": {rid: stored}, "redemptions": {}}).values())
    return dict(request_id=rid, sent=sent, first_ok=first_ok, pending=pending, retries_sent=len(retries),
                retries_received=len(attempts), pending_replies=sum((r.get("status"), state(r)) == (202, "PENDING")
                                                                   for r in retries),
                hit=hit, delegate_overlap=hit and overlaps(attempts, "started_ns"), errors=errors,
                passed=hit and not errors, coupon=stored.get("coupon"), accepted_at=stored.get("accepted_at"),
                completed_at=stored.get("completed_at"), release=release, debit=debit, messages=messages,
                server_retries=attempts)


def review(base, *, save=False):
    fields = ("sent", "first_ok", "pending", "retries_sent", "retries_received", "pending_replies", "hit",
              "delegate_overlap", "passed")
    return review_trial(base, NAME, inspect, fields, save=save)
