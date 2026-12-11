"""按三个原单组交叉验证 Mock 整体失联及新付款熔断期间的实际动作。"""

from collections import Counter, defaultdict

from bt_plan import PAYMENT_TIMEOUT_KEY
from bt_score import NS, body, in_window
from bt_score_identity import iso_ns


def unknown_receipt(call, trial):
    """识别该原件执行时期返回的未知付款结论。"""
    if PAYMENT_TIMEOUT_KEY in trial["load"]:
        return call["status"] == 504 and body(call).get("code") == "PAYMENT_RESULT_UNKNOWN"
    return body(call).get("attemptStatus") == "SENT_UNKNOWN"



def audit(s, stages, roster, wire, start, end, whole):
    hits = defaultdict(Counter)
    for e in wire:
        if e["event"] in ("fixture", "fixture-response-lost"):
            hits[e["id"]][e.get("action", e["event"])] += 1
    new_clicks = Counter()
    notices = {r["notice_id"]: r for r in s.platform["notices"]}
    runs = {r["requestId"] for r in roster.get("new", [])}
    if len(runs) != len(roster.get("new", [])):
        s.problem("duplicate-outage-new-roster")
    verified = roster.get("verifiedNs")
    if not verified or (s.clock_ok and verified >= start):
        s.problem("pre-outage-roster-not-verified")
    for group in ("paid", "close", "healthy"):
        for row in roster.get(group, []):
            rid = row["requestId"]
            stage = stages.get(rid, {})
            pid = stage.get("paymentId")
            calls = s.call_by_request.get(rid, [])
            prep = [
                c
                for c in calls
                if c["action"] in ("prepare-attempt", "prepare-callback")
                and unknown_receipt(c, s.trial)
                and c.get("attemptId") == row["attemptId"]
            ]
            if len(prep) != 1 or (s.clock_ok and prep[0]["returnedNs"] >= start):
                s.problem("outage-unknown-attempt-not-prepared", rid)
            if group in ("paid", "healthy"):
                if not hits[pid]["fixture-response-lost"] or not (
                    stage.get("paidNs") and stage.get("confirmedNs")
                ):
                    s.problem("outage-paid-before-original-reply-lost", rid)
                elif s.clock_ok and not (stage["paidNs"] < start <= stage["confirmedNs"]):
                    s.problem("outage-prepaid-timing", rid)
            if group == "close":
                cancel = [
                    c
                    for c in calls
                    if c["action"] == "request-close" and body(c).get("status") == "CLOSE_VERIFYING"
                ]
                late = [
                    c
                    for c in calls
                    if c["action"] == "late-attempt" and body(c).get("orderStatus") == "CLOSED"
                ]
                if not hits[pid]["suppress-before-payment"] or len(cancel) != 1 or len(late) != 1:
                    s.problem("outage-unpaid-cancel-evidence", rid)
            if not whole and group == "paid" and stage.get("confirmationSource") != "RECONCILE":
                s.problem("outage-original-not-confirmed-by-lookup", rid, business=True)
            if group == "healthy":
                notice = s.pay.get(stage.get("orderId"), {}).get("confirmation_notice_id")
                if (
                    stage.get("confirmationSource") != "NOTICE"
                    or notice not in notices
                    or not stage.get("ticketId")
                ):
                    s.problem("outage-healthy-callback-not-confirmed", rid, business=True)
            if group in ("paid", "close"):
                refresh = [
                    c
                    for c in calls
                    if c["action"] in ("refresh-0", "refresh-1")
                    and c["status"] == 200
                    and body(c).get("requestId") == rid
                ]
                if len(refresh) != 2:
                    s.problem("outage-original-refresh-count", rid, len(refresh))
    if not whole and len(roster.get("healthy", [])) != 1:
        s.problem("outage-missing-healthy-callback")
    if whole:
        for row in roster.get("new", []):
            rid = row["requestId"]
            stage = stages.get(rid, {})
            calls = s.call_by_request.get(rid, [])
            clicks = [c for c in calls if c["action"] == "payment" and c.get("sentNs") is not None]
            follow = [
                c
                for c in calls
                if c["action"] == "post-outage-order"
                and c["status"] == 200
                and body(c).get("requestId") == rid
            ]
            if len(clicks) != 1 or len(follow) != 1:
                s.problem("outage-new-click-follow-count", rid, len(clicks), len(follow))
                continue
            c = clicks[0]
            outcome = body(c).get("attemptStatus")
            if unknown_receipt(c, s.trial):
                outcome = "SENT_UNKNOWN"
            new_clicks[outcome or "missing"] += 1
            obj = body(follow[0]).get("order") or {}
            expected = {"SENT_UNKNOWN": "PAYMENT_VERIFYING", "NOT_SENT": "AWAITING_PAYMENT"}.get(outcome)
            if (
                not expected
                or not in_window(c["sentNs"], s.begin, s.stop)
                or c.get("attemptId") != row["attemptId"]
                or not row.get("expectedPaymentDeadline")
                or obj.get("paymentDeadline") != row["expectedPaymentDeadline"]
                or obj.get("status") != expected
                or obj.get("id") != row["expectedOrderId"]
                or obj.get("ticketId")
                or stage.get("paidNs")
                or stage.get("ticketId")
            ):
                s.problem("outage-new-eligibility-or-payment", rid, business=True)
            if s.clock_ok and (
                follow[0]["sentNs"] < end or iso_ns(row["expectedPaymentDeadline"]) < end + 120 * NS
            ):
                s.problem("outage-new-observation-window", rid)
    return {
        "newClickOutcomes": dict(new_clicks),
        "healthyCallbackOriginals": [r["requestId"] for r in roster.get("healthy", [])],
    }


def final_drain(s, stages):
    """解除后 120 秒的 SQL 快照与按原支付期限收尾的快照分别核对。"""
    before = s.file("client/payment-recovery-window.json", {})
    after = s.file("client/payment-final-drain.json", {})
    closes = [
        r["ns"]
        for r in s.rows("proxy.jsonl")
        if r.get("event") == "window-close" and r.get("kind") == s.trial["fault"]["kind"]
    ]
    scheduled = before.get("scheduledNs")
    checked = before.get("queryStartedNs")
    ended = before.get("queryFinishedNs")
    start = after.get("startedNs")
    finish = after.get("finishedNs")
    if not (
        len(closes) == 1
        and scheduled == closes[0] + 120 * NS
        and checked is not None
        and scheduled <= checked
        and ended is not None
        and checked <= ended
        and start is not None
        and ended <= start
        and finish is not None
        and start <= finish
    ):
        s.problem("payment-observation-windows", scheduled, checked, ended, start, finish)
    src = before.get("originals")
    final = after.get("originals")
    if not isinstance(src, list) or not isinstance(final, list):
        s.problem("missing-payment-drain-rosters")
        return
    ids = {r["requestId"]: r for r in src}
    finals = {r["requestId"]: r for r in final}
    if len(ids) != len(src) or len(finals) != len(final) or ids.keys() != finals.keys():
        s.problem("payment-drain-origin-cohort", sorted(ids.keys() ^ finals.keys()))
    over = []
    cutoffs = []
    overdue = set(after.get("overdueOriginals", []))
    statuses = Counter()
    for rid, old in ids.items():
        end_state = finals.get(rid, {})
        r = stages.get(rid, {})
        deadline = old.get("paymentDeadlineNs")
        if (
            not deadline
            or old.get("orderId") != r.get("orderId")
            or deadline != r.get("deadlineNs")
            or old.get("paymentId") != r.get("paymentId")
            or old.get("status") not in ("PAYMENT_VERIFYING", "CLOSE_VERIFYING")
        ):
            s.problem("payment-drain-window-identity", rid)
        for key in ("requestId", "orderId", "paymentId", "paymentDeadlineNs"):
            if old.get(key) != end_state.get(key):
                s.problem("payment-drain-identity-changed", rid, key)
        status = end_state.get("status")
        statuses[status or "missing"] += 1
        if end_state.get("ticketId") != r.get("ticketId") or status != r.get("orderStatus"):
            s.problem("payment-drain-final-snapshot-disagrees", rid, business=True)
        stamp = end_state.get(
            {
                "CLOSED": "returnedNs",
                "ISSUED": "issuedNs",
                "CHECKED_IN": "issuedNs",
                "REFUNDED": "refundedNs",
            }.get(status)
        )
        if status in ("CLOSED", "ISSUED", "CHECKED_IN"):
            expected_stamp = r.get("returnedNs" if status == "CLOSED" else "issuedNs")
            if stamp != expected_stamp or (stamp and old.get("dbReadNs") and stamp < old["dbReadNs"]):
                s.problem("payment-drain-final-decision-time", rid, business=True)
        if deadline is not None:
            cutoffs.append(deadline + 60 * NS)
        if not stamp or not deadline or stamp > deadline + 60 * NS:
            over.append(rid)
    if set(over) != overdue or max(cutoffs, default=None) != after.get("latestDeadlineGraceNs"):
        s.problem("payment-drain-overdue-roster", sorted(set(over) ^ overdue))
    if over:
        s.problem("payment-undecided-by-own-deadline-plus-grace", *over, business=True)
    s.extra["paymentRecoveryWindows"] = {
        "releaseNs": closes[0] if len(closes) == 1 else None,
        "scheduledNs": scheduled,
        "fixedWindowQueryStartedNs": checked,
        "fixedWindowQueryFinishedNs": ended,
        "awaitingDecisionAt120s": sorted(ids),
        "finalStatuses": dict(statuses),
        "finalReadFinishedNs": finish,
        "overdueOriginals": sorted(over),
    }
