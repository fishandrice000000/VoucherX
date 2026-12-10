"""复核定向订单和故障窗口的原始证据，逐单记录时延，不参与正式配对。"""

from collections import Counter
from bt_score import MS, NS, db_ns, delta_ms, first, group as group_by, in_window
from bt_score_batches import read_broker, broker_deliveries, check_fault_timing


def reconcile_budget(s):
    events = sorted(
        (
            r
            for name in ("reconcile_permit", "reconcile_returned")
            for r in s.event[name]
            if not r.get("refund")
        ),
        key=lambda r: r["monoNs"],
    )
    held, owners, released = {}, {}, {}
    grants = {e["grantNs"]: e for e in s.event["reconcile_budget"] if e["reason"] == "granted"}
    peak = max((e["active"] for e in s.event["reconcile_budget"]), default=0)
    duplicate, too_soon, unpaired = [], [], []
    issued = []
    for e in events:
        oid, lease, now = e["orderId"], e["lease"], e["monoNs"]
        if e["event"] == "reconcile_permit":
            if oid in owners:
                duplicate.append(oid)
            # 租约归还日志晚于 SQL UPDATE。使用真实线端关查时间另核实五秒间隔。
            owners[oid] = lease
            granted = e.get("grantNs")
            if granted not in grants or grants[granted]["orderId"] != oid:
                s.problem("missing-reconcile-budget-grant", oid, lease)
            held[lease] = granted
            peak = max(peak, len(held))
        else:
            begin = held.pop(lease, None)
            if begin is None:
                unpaired.append(lease)
            owners.pop(oid, None)
            if e["sent"] and begin is not None:
                issued.append(begin)
                released[oid] = now
    # 对每一实际许可起点和终点验证 A(j)-A(i) <= burst + rate*T。
    # 维护前序最大值，避免对所有时间窗做平方级枚举。
    import math

    greatest = -math.inf
    worst = 0
    for j, stamp in enumerate(sorted(issued)):
        adjusted = 20 * (stamp / NS) - j
        greatest = max(greatest, adjusted)
        worst = max(worst, 1 + greatest - adjusted)
    calls = group_by(
        [e for e in s.event["channel_call_start"] if e["operation"] in ("lookup", "close", "get")],
        "paymentId",
    )
    for pid, calls_for_id in calls.items():
        stamps = sorted(e["monoNs"] for e in calls_for_id)
        if any(b - a < 5 * NS for a, b in zip(stamps, stamps[1:])):
            too_soon.append(pid)
    if peak > 4 or duplicate or unpaired or held or too_soon or worst > 20.001:
        s.problem(
            "shared-reconcile-budget", peak, duplicate, unpaired, list(held), too_soon, worst, business=True
        )
    return {
        "peak": peak,
        "sentPermits": len(issued),
        "maximumCallsMinus20PerSecond": worst,
        "coalesced": len(s.event["reconcile_coalesced"]),
        "overlappingOrders": duplicate,
        "retryBeforeFiveSeconds": too_soon,
        "unreturnedLeases": list(held),
    }


def outage(s, rows, whole):
    roster = s.file("client/outage-roster.json", {})
    raw = list(s.rows("proxy.jsonl"))
    kind = "mock-all" if whole else "mock-pay"
    start, end = (
        first([r for r in raw if r["event"] == label and r["kind"] == kind], "ns")
        for label in ("window-open", "window-close")
    )
    if start is None or end is None or end <= start:
        s.problem("mock-outage-window-missing")
        return
    wire = [r for r in raw if r["event"] == "wire" and in_window(r["ns"], start, end)]
    in_scope = lambda r: r["kind"].startswith("mock-") if whole else r["kind"] == "mock-pay"
    if not any(r.get("blocked") and in_scope(r) for r in wire) or any(
        not r.get("blocked") for r in wire if in_scope(r)
    ):
        s.problem("mock-wire-scope")
    summary = {
        "timing": check_fault_timing(s, kind, start, end, None, 30 if whole else 3),
        "reconcile": reconcile_budget(s),
        "wireCalls": dict(Counter(r["kind"] for r in wire)),
        "blocked": dict(Counter(r["kind"] for r in wire if r.get("blocked"))),
    }
    if whole and (
        len(roster.get("new", [])) != 1500 or len([r for r in s.formal if r["action"] == "payment"]) != 1500
    ):
        s.problem("mock-outage-click-count")
    for group, expected in (("paid", "ISSUED"), ("close", "CLOSED")):
        original = roster.get(group, [])
        if len({r["requestId"] for r in original}) < (100 if whole else 1):
            s.problem("mock-outage-missing-roster", group)
        missing = []
        seen = []
        for plan in original:
            rid = plan["requestId"]
            r = rows.get(rid, {})
            if r.get("orderId") != plan["expectedOrderId"] or r.get("orderStatus") != expected:
                missing.append(rid)
            else:
                p = s.channels.get(r.get("paymentId"), {})
                if group == "paid" and not (
                    p.get("status") == "PAID"
                    and r.get("ticketId")
                    and r.get("paidCents") == roster["amountCents"]
                ):
                    missing.append(rid)
                if group == "close" and (
                    p.get("status") != "CLOSED"
                    or r.get("ticketId")
                    or r.get("paidNs")
                    or not r.get("returnedNs")
                ):
                    missing.append(rid)
                if s.clock_ok:
                    final = r["issuedNs"] if group == "paid" else r["returnedNs"]
                    if final is not None:
                        seen.append(delta_ms(final, end))
        if missing:
            s.problem("mock-outage-unresolved-originals", group, *missing, business=True)
        summary[group] = {
            "originals": len(original),
            "resolved": len(original) - len(missing),
            "unresolved": missing,
            "lastDecisionAfterReleaseMs": max(seen, default=None),
        }
    from bt_score_payment import audit

    summary.update(audit(s, rows, roster, raw, start, end, whole))
    s.extra["channelOutage"] = summary


def directed(s, rows):
    case = s.trial["case"]
    receipt = s.case
    if (
        receipt.get("case") != case
        or not receipt.get("samples")
        or receipt.get("passed") is not True
        or receipt.get("issues")
    ):
        s.problem("directed-case-failed-or-incomplete", case, receipt.get("issues"), business=True)
    s.extra["directedCase"] = receipt
    if case in ("last-device", "dual-accepted", "checkin-race", "issue-replay", "last-return"):
        from bt_score_identity import audit_case

        audit_case(s, rows)
    elif case in ("issue-recovery", "outbox-recovery") and getattr(s, "payment_outbox", False):
        broker = read_broker(s)
        actions = {r["action"] for r in receipt.get("samples", [])}
        expected = {"block-issue"} if case == "issue-recovery" else {"skip-outbox", "lose-outbox-ack", "block-issue"}
        if actions != expected:
            s.problem("outbox-directed-missing-faults", sorted(actions))
        for sample in receipt.get("samples", []):
            action = sample["action"]
            eid = sample["proof"]["eventId"]
            sources = Counter(m["origin"] for m in broker.get(eid, ()) if m["kind"] == "PAYMENT_CONFIRMED")
            stage = rows.get(sample["requestId"], {})
            if stage.get("ticketId") != sample["ticketId"] or sample["final"].get("eventId") != eid:
                s.problem("outbox-directed-identity", eid, business=True)
            misses_enqueue = action == "skip-outbox" and not (
                sources["first"] == 0 and sources["retry"] >= 1
                and any(e.get("businessId") == eid for e in s.event["first_skipped"]))
            misses_ack_loss = action == "lose-outbox-ack" and not (
                sources["first"] == 1 and sources["retry"] >= 1
                and any(e.get("eventId") == eid and e.get("action") == action for e in s.event["payment_fault"]))
            misses_issue_repair = action == "block-issue" and not (
                sources["first"] == 1 and sources["retry"] == 0
                and any(e.get("eventId") == eid and e.get("action") == action for e in s.event["payment_fault"])
                and any(e.get("orderId") == sample["orderId"] and e.get("settled") for e in s.event["issue_recovered"]))
            if misses_enqueue or misses_ack_loss or misses_issue_repair:
                s.problem("outbox-directed-fault-unproven", action, eid)
    elif case in ("notice-recovery", "issue-recovery"):
        broker = read_broker(s)
        kind = "PAYMENT_NOTICE" if case == "notice-recovery" else "ISSUE_TICKET"
        timing = []
        for sample in receipt.get("samples", []):
            rid = sample["requestId"]
            o = rows.get(rid, {})
            proof = sample["proof"]
            key = proof["noticeId"] if case == "notice-recovery" else str(sample["orderId"])
            retry = [m for m in broker[key] if m["kind"] == kind and m["origin"] == "retry"]
            recovered_at = min((m["storeMs"] for m in retry), default=float("inf"))
            first = [
                m
                for m in broker[key]
                if m["kind"] == kind and m["origin"] == "first" and m["storeMs"] <= recovered_at
            ]
            skip = [e for e in s.event["first_skipped"] if e["kind"] == kind and e["requestId"] == rid]
            matched = broker_deliveries(s, broker, kind, key, "retry")
            original = sample.get("naturalRetry", {})
            mid = original.get("msgId")
            handled = [
                e
                for e in s.event["message_applied"]
                if e.get("msgId") == mid
                and e["kind"] == kind
                and e["businessId"] == key
                and e["delivery"] == "retry"
            ]
            manual = min(
                (
                    c["sentNs"]
                    for c in s.calls
                    if c.get("sentNs")
                    and (
                        c.get("path") == "/internal/eval/replay"
                        or c.get("path") == "/api/payment-notifications"
                    )
                ),
                default=None,
            )
            effect = o.get("confirmedCommitNs") if kind == "PAYMENT_NOTICE" else o.get("issueCommitNs")
            scheduled = [
                e
                for e in s.event["retry_scheduled"]
                if e["kind"] == kind
                and e["businessId"] == key
                and matched.get(mid, {}).get("atNs", 0) >= e["atNs"]
            ]
            if (
                len(skip) != 1
                or first
                or not retry
                or not proof.get("nextRetryAt")
                or mid not in matched
                or len(handled) != 1
                or not manual
                or not effect
                or not scheduled
                or not (matched[mid]["atNs"] <= effect <= handled[0]["atNs"])
                or (s.clock_ok and not (handled[0]["atNs"] <= sample.get("manualReplayStartNs", 0) <= manual))
            ):
                s.problem("directed-message-fault-unproven", case, rid)
            if kind == "PAYMENT_NOTICE" and (
                o.get("confirmationSource") != "NOTICE"
                or s.pay.get(o.get("orderId"), {}).get("confirmation_notice_id") != key
            ):
                s.problem("directed-notice-not-source-of-confirmation", case, rid, business=True)
            if (
                o.get("ticketId") != sample["ticketId"]
                or o.get("paymentId") != sample["paymentId"]
                or not o.get("paidNs")
                or not o.get("seenTicketNs")
                or proof["tickets"] != 0
            ):
                s.problem("directed-message-final-mismatch", case, rid, business=True)
            notice = first_event(s.event["notice_committed"], "noticeId", proof["noticeId"])
            stamp = o.get("confirmedCommitNs")
            timing.append(
                {
                    "requestId": rid,
                    "noticeCommitToConfirmationMs": delta_ms(stamp, notice),
                    "confirmationToTicketCommitMs": delta_ms(o.get("issueCommitNs"), stamp),
                    "dueToStoreMs": delta_ms(
                        min((m["storeMs"] * MS for m in retry), default=None), db_ns(proof.get("nextRetryAt"))
                    )
                    if s.clock_ok
                    else None,
                    "paidToVisibleMs": delta_ms(o.get("seenTicketNs"), o.get("paidNs"))
                    if s.clock_ok
                    else None,
                }
            )
        s.extra["directedMessageSamples"] = timing
    elif case == "read-calibration":
        calibration(s, receipt.get("samples", []))
    elif case in ("mock-outage", "payment-recovery"):
        outage(s, rows, case == "mock-outage")


def first_event(events, key, value):
    return first([e for e in events if e.get(key) == value], "atNs")


def calibration(s, samples):
    counters = {}
    for report in samples:
        events = [
            e
            for e in s.event["entry_sql"]
            if e["requestId"] == report["requestId"]
            and e.get("actionId") == report["actionId"]
            and e.get("statement") != "detail"
        ]
        counters[report["action"]] = dict(Counter(e["reason"] for e in events))
    for action, reason in (
        ("cold-session", "session"),
        ("known-request", "request"),
        ("same-account", "account"),
    ):
        if not counters.get(action, {}).get(reason):
            s.problem("uncalibrated-read-probe", action, reason)
    s.extra["readCalibration"] = counters
