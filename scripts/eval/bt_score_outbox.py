"""按原支付号核对平台事件、Broker 持久原件、确认来源和实际履约结果。"""
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation

from bt_consumer_resources import EVENT_TAG
from bt_score import db_ns, delta_ms, distribution, in_window


def equal_payload(event, payload):
    values = {
        "eventId": event["event_id"], "eventVersion": event["event_version"],
        "orderId": event["order_id"], "paymentId": event["payment_id"], "attemptId": event["attempt_id"],
        "transactionId": event["transaction_id"], "receivedCents": event["received_cents"],
    }
    try:
        return (all(payload.get(key) == value for key, value in values.items())
                and Decimal(str(payload["paidAt"])) == event["paid_at"])
    except (KeyError, TypeError, InvalidOperation):
        return False


def audit(s, stages):
    paid = {r["payment_id"]: r for r in s.platform["payments"] if r.get("confirmed_at") is not None}
    paid_attempts = {(r["payment_id"], r["attempt_id"]) for r in s.platform["attempts"] if r["status"] == "PAID"}
    events = s.platform["payment_outbox"]
    by_payment = defaultdict(list)
    broker = defaultdict(list)
    sources = Counter(r["confirmation_source"] for r in paid.values())
    for row in s.rows("broker.jsonl"):
        if row["kind"] == EVENT_TAG:
            broker[row["id"]].append(row)
        elif row["kind"] != "LOCK_ORDER":
            s.problem("retired-payment-message", row["id"], row["kind"], business=True)
    published_ages = []
    verified_consumers = set()
    deliveries = defaultdict(set)
    for e in s.event["broker_store"]:
        if e["kind"] == EVENT_TAG:
            deliveries[e["businessId"]].add((e["queueId"], e["queueOffset"], e["brokerMs"], e["msgId"]))
    applied = defaultdict(set)
    for e in s.event["message_applied"]:
        if e["kind"] == EVENT_TAG:
            applied[e["businessId"]].add(e["msgId"])
    recovered = {e["orderId"] for e in s.event["issue_recovered"] if e.get("settled")}
    stage_by_order = {r.get("orderId"): r for r in stages.values() if r.get("orderId")}
    for event in events:
        pid, eid = event["payment_id"], event["event_id"]
        by_payment[pid].append(eid)
        payment = paid.get(pid)
        if (not payment or event["event_type"] != EVENT_TAG or event["event_version"] != 1
                or eid != "payment-confirmed:" + pid or (pid, event["attempt_id"]) not in paid_attempts
                or any(event[k] != payment[k] for k in ("order_id", "transaction_id", "received_cents", "paid_at"))):
            s.problem("outbox-funding-mismatch", eid, pid, business=True)
        stored = broker.pop(eid, ())
        if not stored:
            s.problem("outbox-message-missing", eid, business=True)
        if any(not equal_payload(event, msg.get("payload", {})) or msg.get("waitStoreMsgOK") is not True for msg in stored):
            s.problem("outbox-message-facts", eid, business=True)
        published = event["published_at"]
        if published is None or event["next_publish_at"] is not None:
            s.problem("outbox-not-drained", eid, business=True)
        elif stored:
            published_ages.append(delta_ms(db_ns(published), db_ns(event["created_at"])))
            if min(m["storeMs"] * 1_000_000 for m in stored) > db_ns(published) + 10_000_000:
                s.problem("outbox-written-before-broker-store", eid, business=True)
        positions = {(m["queue"], m["offset"], m["storeMs"]) for m in stored}
        if any(d[:3] in positions and d[3] in applied[eid] for d in deliveries[eid]):
            verified_consumers.add(eid)
        order = stage_by_order.get(event["order_id"], {})
        if not order.get("ticketId") and order.get("orderStatus") != "REFUNDED":
            s.problem("outbox-without-settled-fulfillment", eid, order.get("orderStatus"), business=True)
        elif eid not in verified_consumers and event["order_id"] not in recovered:
            s.problem("outbox-missing-fulfillment-path", eid)
    for pid in paid.keys() | by_payment.keys():
        if len(by_payment[pid]) != 1:
            s.problem("outbox-payment-event-count", pid, len(by_payment[pid]), business=True)
    if broker:
        s.problem("outbox-unregistered-broker-events", *sorted(broker), business=True)

    callbacks = [r for r in s.channel["callbacks"] if r.get("payment_id") in paid]
    acknowledged = sum(bool(r["acknowledged"]) for r in callbacks)
    acknowledgements = {e.get("noticeId") for kind in ("notice_committed", "notice_fast_ack") for e in s.event[kind]}
    unsupported_acks = [r["notice_id"] for r in callbacks if r["acknowledged"] and r["notice_id"] not in acknowledgements]
    if unsupported_acks:
        s.problem("outbox-mock-ack-without-platform-evidence", *unsupported_acks)
    drain = s.file("payment-drain.json", {})
    gauges = drain.get("gauges", {})
    keys = {"bethere.payment.outbox.active", "bethere.payment.outbox.send.queue", "bethere.payment.outbox.ack.queue"}
    if not {"pendingEvents", "pendingIssues", "pendingNotices"} <= drain.keys() or set(gauges) != keys:
        s.problem("outbox-final-drain-evidence")
    elif any(drain[k] for k in ("pendingEvents", "pendingIssues", "pendingNotices")) or any(gauges.values()):
        s.problem("outbox-final-undrained", drain, business=True)

    batches = [r for r in s.event["outbox_published"] if in_window(r["atNs"], s.begin, s.end)]
    if sum(r["count"] for r in s.event["outbox_published"]) != sum(r["published_at"] is not None for r in events):
        s.problem("outbox-acknowledgement-batch-count")
    copies = Counter(r["id"] for r in s.rows("broker.jsonl") if r["kind"] == EVENT_TAG)
    s.extra["paymentOutbox"] = {
        "events": len(events), "brokerMessages": sum(copies.values()), "repeatedBrokerCopies": sum(n - 1 for n in copies.values()),
        "published": sum(r["published_at"] is not None for r in events), "sources": dict(sources),
        "mockCallbacks": len(callbacks), "mockAcknowledged": acknowledged,
        "durableNoticeCount": len(s.platform["notices"]), "publishedAfterCreationMs": distribution(published_ages),
        "formalBatchSizes": distribution([r["batchSize"] for r in batches]),
        "formalOldestAckAtWriteMs": distribution([r["oldestNanos"] / 1e6 for r in batches]),
        "fulfilledThroughMq": len(verified_consumers), "recoveredOrders": sorted(recovered),
        "publishFailures": sum(e["publish_failures"] for e in events), "end": drain,
    }
