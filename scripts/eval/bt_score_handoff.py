"""核对 Broker 受理承诺、完整申请投递、MySQL 登记及真实客户端结果。"""

from collections import Counter, defaultdict

from bt_score import MS, body, delta_ms, distribution, in_window
from bt_score_batches import read_broker


def registration_commit_times(batches):
    committed = {}
    for batch in sorted(batches, key=lambda r: r["atNs"]):
        for rid in batch["requestIds"]:
            committed.setdefault(rid, batch["atNs"])
    return committed


def score_handoff(s, stages):
    """首投证据按原号关联。消费者完成登记可以早于生产端收到确认。"""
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
    wrong_wait = [m for m in stored_messages if type(m.get("waitStoreMsgOK")) is bool
                  and m["waitStoreMsgOK"] != m.get("signedApplication", False)]
    if missing_wait:
        s.problem("mq-missing-wait-store-evidence", *(f"{m['queue']}/{m['offset']}" for m in missing_wait))
    if wrong_wait:
        s.problem("mq-wait-store-mismatch", *(f"{m['queue']}/{m['offset']}" for m in wrong_wait), business=True)

    submits = [c for c in s.calls if c.get("sentNs") is not None
               and (c["action"] == "purchase" or c["action"].startswith("prepare-post-"))]
    accepted_calls = [c for c in submits if c["status"] == 202]
    promised = {c["requestId"] for c in accepted_calls}
    first_promises = {c["requestId"] for c in accepted_calls if c["action"] in ("purchase", "prepare-post-0")}
    unknown = {rid for rid, events in sends.items() if any(e["result"] == "CONFIRMATION_UNKNOWN" for e in events)}
    client_unknown = {c["requestId"] for c in submits if not c["status"] or body(c).get("code") == "OUTCOME_UNKNOWN"}
    settled_unknown = {rid for rid in unknown | client_unknown if rid in registered and stages.get(rid, {}).get("dbDecidedNs") is not None}

    for problem, ids in (
        ("mq-accepted-without-send-confirmation-probe", accepted - confirmed),
        ("mq-confirmed-without-acceptance-probe", confirmed - accepted),
        ("mq-registered-without-batch-probe", registered - registration.keys()),
    ):
        if ids:
            s.problem(problem, *sorted(ids))
    for problem, ids in (
        ("mq-202-without-confirmed-acceptance", promised - (confirmed & accepted)),
        ("mq-first-202-without-signed-first", first_promises - signed_first),
        ("mq-confirmed-without-signed-message", (confirmed | accepted) - stored.keys()),
        ("mq-registered-without-signed-message", registered - stored.keys()),
        ("mq-batch-without-registered-request", registration.keys() - registered),
        ("mq-accepted-not-registered-after-drain", (promised | confirmed | accepted) - registered),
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
    formal_registered = {rid for rid, at in registration.items() if window(at)}
    paired = formal_accepted & registration.keys()
    s.extra["mqAcceptance"] = {
        "formalWindow": {
            "sendResults": {state: sum(e["result"] == state for e in formal_sends) for state in states},
            "sendWaitMs": distribution(e["sendNs"] / MS for e in formal_sends),
            "sendWaitByResultMs": {state: distribution(e["sendNs"] / MS for e in formal_sends if e["result"] == state)
                                   for state in states},
            "confirmedOriginals": len(formal_accepted),
            "registeredOriginals": len(formal_registered),
            "registeredBeforeConfirmation": sum(registration[rid] < confirmed_at[rid] for rid in paired),
            "confirmationToRegistrationMs": distribution(delta_ms(registration[rid], confirmed_at[rid]) for rid in paired),
            "brokerStoreToRegistrationMs": distribution(delta_ms(registration[rid], stored[rid])
                                                         for rid in formal_registered & stored.keys() if s.clock_ok),
        },
        "confirmedOriginals": len(confirmed),
        "registeredOriginals": len(registered),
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
