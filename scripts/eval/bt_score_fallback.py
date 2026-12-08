"""复核整库失联组四路校准、逐号主库读取、背景验票与恢复后的真实新购。"""

from collections import Counter, defaultdict

from bt_score import body, delta_ms, distribution


def calibration_calls(score, plans):
    seen = set()
    counts = defaultdict(Counter)
    lags = defaultdict(list)
    for call in score.rows("client/calibration/http.jsonl"):
        aid = call["actionId"]
        plan = plans.get(aid)
        if not plan or aid in seen:
            score.problem("calibration-unplanned-or-duplicate", aid)
            continue
        seen.add(aid)
        lane = plan["action"]
        response = body(call)
        order = response.get("order") or {}
        expected = {
            "purchase": call["status"] == 503 and response.get("code") == "BUSY",
            "gate": call["status"] == 200
            and response.get("ticketId") == plan.get("expectedTicketId")
            and response.get("requestNo") == plan["checkInNo"],
            "pending-get": call["status"] == 200
            and response.get("requestId") == plan["requestId"]
            and order.get("paymentDeadline") == plan.get("expectedPaymentDeadline")
            and order.get("status") == "AWAITING_PAYMENT",
            "issued-get": call["status"] == 200
            and response.get("requestId") == plan["requestId"]
            and order.get("ticketId") == plan.get("expectedTicketId")
            and order.get("status") == "ISSUED",
        }[lane]
        if lane in ("pending-get", "issued-get"):
            expected = (
                expected
                and order.get("userId") == plan["accountId"]
                and order.get("id") == plan.get("expectedOrderId")
                and response.get("sessionId") == plan.get("expectedSessionId")
            )
        if call.get("sentNs") is not None:
            counts[lane]["sent"] += 1
            lags[lane].append(delta_ms(call["sentNs"], call["plannedNs"]))
            if expected:
                counts[lane]["correct"] += 1
        if not expected:
            score.problem("calibration-response", aid)
    missing = plans.keys() - seen
    if missing:
        score.problem("calibration-missing-actions", *sorted(missing))
    result = {}
    planned = Counter(p["action"] for p in plans.values())
    for lane, n in planned.items():
        lag = distribution(lags[lane], 20)
        result[lane] = dict(planned=n, sent=counts[lane]["sent"], correct=counts[lane]["correct"], lagMs=lag)
        if n != counts[lane]["sent"] or n != counts[lane]["correct"] or (lag["p99"] or 0) > 20:
            score.problem("calibration-lane-delivery", lane)
    return result


def sql_per_original(score):
    calls = {
        c["requestId"]: c for c in score.formal if c["action"] in ("purchase", "pending-get", "issued-get")
    }
    sql = defaultdict(Counter)
    probes = defaultdict(Counter)
    for e in score.event["entry_sql"]:
        call = calls.get(e["requestId"])
        if call and e.get("actionId") == call["actionId"]:
            sql[e["requestId"]][e["statement"]] += 1
    for name in ("lookup_rejected", "lookup_permit", "lookup_returned"):
        for e in score.event[name]:
            rid = e["requestId"]
            if rid in calls:
                probes[rid][name] += 1
                if e.get("bypass") != (score.trial["arm"] == "bypass"):
                    score.problem("fallback-actual-bypass", rid, name)
    facts = {}
    for rid, call in calls.items():
        permit = probes.get(rid, {})
        admitted = permit.get("lookup_permit", 0)
        rejected = permit.get("lookup_rejected", 0)
        returned = permit.get("lookup_returned", 0)
        reads = sql.get(rid, {})
        facts[rid] = dict(
            lane=call["action"], admitted=admitted, rejected=rejected, returned=returned, sql=dict(reads)
        )
        if admitted != returned or (admitted and not reads) or (rejected and reads):
            score.problem("fallback-permit-sql-mismatch", rid, admitted, rejected, returned, dict(reads))
    return facts


def checkins(score, plans):
    tickets = {r["id"]: r for r in score.platform["tickets"]}
    fixtures = score.file("client/fixtures.json", {})
    gates = [c for c in score.formal if c["action"] == "gate"]
    checked = []
    for c in gates:
        plan = plans.get(c["actionId"], c)
        tid = plan.get("expectedTicketId")
        saved = score.receipts.get(plan["checkInNo"], {})
        reply = body(c)
        if (
            c["status"] == 200
            and tid is not None
            and tid == reply.get("ticketId") == saved.get("ticket_id")
            and reply.get("requestNo") == plan["checkInNo"]
            and tickets.get(tid, {}).get("order_id") == plan.get("expectedOrderId")
            and tickets.get(tid, {}).get("account_id") == plan.get("accountId")
            and tickets.get(tid, {}).get("session_id")
            == plan.get("expectedSessionId")
            == fixtures.get("gateSessionId")
            and fixtures.get("gateSessionId") != fixtures.get("sessionId")
        ):
            checked.append(c)
        else:
            score.problem("outage-gate-unconfirmed", c["actionId"], plan["checkInNo"], business=True)
    return dict(
        sent=len(gates),
        correct=len(checked),
        successMs=distribution(delta_ms(c["returnedNs"], c["sentNs"]) for c in checked),
    )


def recovery_purchase(score):
    ends = score.extra.get("wire", {}).get("endNs")
    proof = []
    for c in score.calls:
        if c.get("phase") != "recovery" or c.get("action") != "gate":
            continue
        rid = c["requestId"]
        order = score.orders.get(rid, {})
        tid = order.get("ticket_id")
        pay = score.pay.get(order.get("id"), {})
        charge = score.channels.get(pay.get("payment_id"), {})
        prior = [
            x
            for x in score.call_by_request[rid]
            if x["action"].startswith("prepare-post-") and x["status"] in (202, 200)
        ]
        receipt = score.receipts.get(c["checkInNo"], {})
        lookups = [
            x
            for x in score.call_by_request[rid]
            if x["action"] == "gate-lookup" and x["status"] == 200 and body(x) == body(c)
        ]
        passed = bool(
            len(lookups) == 1
            and lookups[0]["sentNs"] >= c["returnedNs"]
            and len(prior) == 1
            and ends
            and score.clock_ok
            and prior[0]["sentNs"] >= ends
            and c["status"] == 200
            and pay.get("confirmed_at") is not None
            and charge.get("paid_at") is not None
            and tid is not None
            and body(c).get("ticketId") == tid == receipt.get("ticket_id")
            and body(c).get("requestNo") == c["checkInNo"]
        )
        proof.append(dict(requestId=rid, orderId=order.get("id"), ticketId=tid, checked=passed))
        if not passed:
            score.problem("post-outage-new-purchase-unconfirmed", rid)
    if len(proof) != 1:
        score.problem("post-outage-new-purchase-count", len(proof))
    return proof
