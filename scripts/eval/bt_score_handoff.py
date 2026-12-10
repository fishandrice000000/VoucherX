"""核对 Broker 受理承诺、完整申请投递、最终裁决及真实客户端结果。"""

from collections import Counter, defaultdict

from bt_score import MS, body, db_ns, delta_ms, distribution, first, in_window
from bt_score_batches import read_broker


def registration_commit_times(batches):
    committed = {}
    for batch in sorted(batches, key=lambda r: r["atNs"]):
        for rid in batch["requestIds"]:
            committed.setdefault(rid, batch["atNs"])
    return committed


def score_handoff(s, stages):
    """把发送结果、Broker 证据及数据库事实按原号关联。"""
    broker = read_broker(s)
    states = ("CONFIRMED", "NOT_SENT", "CONFIRMATION_UNKNOWN")
    sends = defaultdict(list)
    bad_sends = set()
    for event in s.event["mq_acceptance"]:
        rid, state, elapsed = event.get("requestId"), event.get("result"), event.get("sendNs")
        if not rid or state not in states or type(elapsed) is not int or elapsed < 0:
            bad_sends.add(rid or "缺少原号")
            continue
        sends[rid].append(event)
    if not sends:
        s.problem("missing-mq-acceptance-events")
    if bad_sends:
        s.problem("invalid-mq-acceptance-event", *sorted(bad_sends))

    confirmed = {rid for rid, events in sends.items() if any(e["result"] == "CONFIRMED" for e in events)}
    accepted = {e["requestId"] for e in s.event["accepted"]}
    orders_as_outcomes = getattr(s, "order_outcomes", False)
    if orders_as_outcomes:
        decided = {rid for rid, row in s.decisions.items()
                   if row["status"] != "REQUEST_CLOSED" and row.get("lock_decided_at") is not None}
    else:
        registered = {rid for rid, row in s.requests.items() if row.get("accepted_at") is not None}
        registration = registration_commit_times(s.event["acceptance_batch"])
    signed = {
        rid: [m for m in messages if m["kind"] == "LOCK_ORDER" and m.get("signedApplication") is True]
        for rid, messages in broker.items()
    }
    stored = {rid: min(m["storeMs"] * MS for m in messages) for rid, messages in signed.items() if messages}
    signed_first = {rid for rid, messages in signed.items() if any(m["origin"] == "first" for m in messages)}
    stored_messages = [message for messages in broker.values() for message in messages]
    missing_wait = [m for m in stored_messages if type(m.get("waitStoreMsgOK")) is not bool]
    wrong_wait = [m for m in stored_messages if type(m.get("waitStoreMsgOK")) is bool and (
        m["waitStoreMsgOK"] != (m.get("signedApplication", False)
                                  or (getattr(s, "payment_outbox", False) and m["kind"] == "PAYMENT_CONFIRMED"))
        or (orders_as_outcomes and m.get("signedApplication") and m["kind"] != "LOCK_ORDER"))]
    if missing_wait:
        s.problem("mq-missing-wait-store-evidence", *(f"{m['queue']}/{m['offset']}" for m in missing_wait))
    if wrong_wait:
        s.problem("mq-wait-store-mismatch", *(f"{m['queue']}/{m['offset']}" for m in wrong_wait), business=True)

    if orders_as_outcomes:
        submits = [c for c in s.calls if c.get("sentNs") is not None and c.get("method") == "POST"
                   and c.get("path", "").endswith("/purchase-requests")]
    else:
        submits = [c for c in s.calls if c.get("sentNs") is not None
                   and (c["action"] == "purchase" or c["action"].startswith("prepare-post-"))]
    accepted_calls = [c for c in submits if c["status"] == 202]
    promised = {c["requestId"] for c in accepted_calls}
    first_promises = {c["requestId"] for c in accepted_calls if c["action"] in ("purchase", "prepare-post-0")}
    unknown = {rid for rid, events in sends.items() if any(e["result"] == "CONFIRMATION_UNKNOWN" for e in events)}
    client_unknown = {c["requestId"] for c in submits if not c["status"] or body(c).get("code") == "OUTCOME_UNKNOWN"}
    settled_unknown = (
        (unknown | client_unknown) & decided if orders_as_outcomes else
        {rid for rid in unknown | client_unknown
         if rid in registered and stages.get(rid, {}).get("dbDecidedNs") is not None}
    )

    if orders_as_outcomes:
        missing_measurements = ()
        if s.event.get("acceptance_batch"):
            s.problem("unexpected-registration-batch-probe")
        outcome_issues = (
            ("mq-lock-decision-without-signed-message", decided - stored.keys()),
            ("mq-accepted-without-lock-decision-after-drain", (promised | confirmed | accepted) - decided),
        )
    else:
        missing_measurements = (("mq-registered-without-batch-probe", registered - registration.keys()),)
        outcome_issues = (
            ("mq-registered-without-signed-message", registered - stored.keys()),
            ("mq-batch-without-registered-request", registration.keys() - registered),
            ("mq-accepted-not-registered-after-drain", (promised | confirmed | accepted) - registered),
        )

    for problem, ids in (
        ("mq-accepted-without-send-confirmation-probe", accepted - confirmed),
        ("mq-confirmed-without-acceptance-probe", confirmed - accepted),
        *missing_measurements,
    ):
        if ids:
            s.problem(problem, *sorted(ids))
    for problem, ids in (
        ("mq-202-without-confirmed-acceptance", promised - (confirmed & accepted)),
        ("mq-first-202-without-signed-first", first_promises - signed_first),
        ("mq-confirmed-without-signed-message", (confirmed | accepted) - stored.keys()),
        *outcome_issues,
        ("mq-unresolved-after-drain", (unknown | client_unknown) - settled_unknown),
    ):
        if ids:
            s.problem(problem, *sorted(ids), business=True)
    without_receipt = [c["actionId"] for c in accepted_calls if not c.get("receiptReceived")]
    if without_receipt:
        s.problem("mq-202-without-receipt", *sorted(without_receipt), business=True)

    confirmed_at = {}
    for event in sorted(s.event["accepted"], key=lambda e: e["atNs"]):
        confirmed_at.setdefault(event["requestId"], event["atNs"])
    if s.clock_ok:
        sent_too_early = [c["actionId"] for c in accepted_calls if c.get("returnedNs") is not None
                          and confirmed_at.get(c["requestId"], 0) > c["returnedNs"]]
        if sent_too_early:
            s.problem("mq-reply-before-confirmation", *sorted(sent_too_early), business=True)
    for rid, row in stages.items():
        row["mqStoredNs"] = stored.get(rid)
        row["mqSendResults"] = [e["result"] for e in sends.get(rid, ())]

    def window(at):
        return in_window(at, s.begin, s.end)

    formal_sends = [e for events in sends.values() for e in events if window(e["atNs"])]
    formal_accepted = {rid for rid, at in confirmed_at.items() if window(at)}
    s.extra["mqAcceptance"] = {
        "formalWindow": {
            "sendResults": {state: sum(e["result"] == state for e in formal_sends) for state in states},
            "sendWaitMs": distribution(e["sendNs"] / MS for e in formal_sends),
            "sendWaitByResultMs": {state: distribution(e["sendNs"] / MS for e in formal_sends if e["result"] == state)
                                   for state in states},
            "confirmedOriginals": len(formal_accepted),
        },
        "confirmedOriginals": len(confirmed),
        "signedFirstOriginals": len(signed_first),
        "brokerWaitStoreByTag": {
            kind: dict(Counter(str(message.get("waitStoreMsgOK")).lower() for message in stored_messages
                               if message["kind"] == kind))
            for kind in sorted({message["kind"] for message in stored_messages})
        },
        "http202WithReceipt": sum(bool(c.get("receiptReceived")) for c in accepted_calls),
        "getWithReceipt": sum(bool(c.get("receiptSent")) for c in s.calls),
        "unknownSendOriginals": sorted(unknown),
        "unknownClientOriginals": sorted(client_unknown),
        "settledUnknownOriginals": sorted(settled_unknown),
        "unresolvedUnknownOriginals": sorted((unknown | client_unknown) - settled_unknown),
    }
    report = s.extra["mqAcceptance"]
    if orders_as_outcomes:
        score_decisions(s, report, decided, formal_accepted, confirmed_at, stored, signed)
        score_dead_letters(s, decided)
    else:
        formal_registered = {rid for rid, at in registration.items() if window(at)}
        paired = formal_accepted & registration.keys()
        report["registeredOriginals"] = len(registered)
        report["formalWindow"].update(
            registeredOriginals=len(formal_registered),
            registeredBeforeConfirmation=sum(registration[rid] < confirmed_at[rid] for rid in paired),
            confirmationToRegistrationMs=distribution(delta_ms(registration[rid], confirmed_at[rid]) for rid in paired),
            brokerStoreToRegistrationMs=distribution(delta_ms(registration[rid], stored[rid])
                                                      for rid in formal_registered & stored.keys() if s.clock_ok),
        )


def score_decisions(s, report, decided, formal_accepted, confirmed_at, stored, signed):
    """分别按受理窗和裁决提交窗统计。消费者可能先于生产端收到确认。"""
    success = {rid for rid in decided if s.decisions[rid]["status"] != "LOCK_FAILED"}
    commits = {}
    for rid in decided:
        event = "lock_committed" if rid in success else "lock_failed"
        commits[rid] = first(s.event_by_request[rid][event], "atNs")
    missing = sorted(rid for rid, at in commits.items() if at is None)
    if missing:
        s.problem("mq-decision-without-commit-probe", *missing)
    formal = {rid for rid, at in commits.items() if in_window(at, s.begin, s.end)}
    paired = {rid for rid in formal_accepted & decided if commits[rid] is not None}

    def awaiting(at):
        if not s.clock_ok:
            return None
        return sum(confirmed_at[rid] < at and
                   (rid not in decided or (commits[rid] or db_ns(s.decisions[rid]["lock_decided_at"])) >= at)
                   for rid in confirmed_at)

    report.update(
        decidedOriginals=len(decided),
        successfulLockDecisions=len(success),
        failedLockDecisions=len(decided - success),
        confirmedUndecidedOriginals=sorted(confirmed_at.keys() - decided),
        signedLockMessagesByOrigin=dict(Counter(m["origin"] for rows in signed.values() for m in rows)),
        confirmedAwaitingDecisionAtFormalEnd=awaiting(s.end),
        confirmedAwaitingDecisionAtInputStop=awaiting(s.stop),
    )
    report["formalWindow"].update(
        lockDecisions=len(formal),
        successfulLockDecisions=len(formal & success),
        failedLockDecisions=len(formal - success),
        decidedBeforeConfirmation=sum(commits[rid] < confirmed_at[rid] for rid in paired),
        confirmationToDecisionMs=distribution(delta_ms(commits[rid], confirmed_at[rid]) for rid in paired),
        brokerStoreToDecisionMs=distribution(delta_ms(commits[rid], stored[rid])
                                              for rid in formal & stored.keys() if s.clock_ok),
    )


def score_dead_letters(s, decided):
    """保存异常恢复台账的实际状态，并用原号最终裁决核对仍待处理的记录。"""
    rows = s.platform["dead_letters"]
    states = ("WAITING", "CLAIMED", "SENT", "UNKNOWN", "MANUAL", "DUPLICATE", "RESOLVED", "OTHER")
    counts = Counter(r["state"] for r in rows)
    invalid = sorted(f"{r['dlq']}/{r['queue_offset']}" for r in rows
                     if r["state"] not in states or type(r["source_round"]) is not int or r["source_round"] < 0
                     or (r["claimed_round"] is not None
                         and (type(r["claimed_round"]) is not int or r["claimed_round"] <= r["source_round"])))
    if invalid:
        s.problem("invalid-dead-letter-snapshot", *invalid)
    known_originals = {r["request_id"] for r in rows if r["request_id"] and r["state"] != "OTHER"}
    unresolved = sorted(known_originals - decided)
    if unresolved:
        s.problem("mq-dead-letter-without-lock-decision-after-drain", *unresolved, business=True)
    s.extra["lockDeadLetters"] = {
        "persistedMessages": len(rows),
        "persistedOriginals": len(known_originals),
        "stateCounts": {state: counts[state] for state in states},
        "unresolvedOriginals": unresolved,
        "maxClaimedRound": max((r["claimed_round"] for r in rows if type(r["claimed_round"]) is int), default=0),
    }
