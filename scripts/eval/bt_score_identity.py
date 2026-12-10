"""按冻结的定向身份，独立合并 HTTP、阶段快照、事务事件、Broker 位点和收尾双库。"""

from collections import Counter
from datetime import datetime

from bt_plan import make_row
from bt_score import NS, body, db_ns, group
from bt_score_batches import broker_deliveries, read_broker


def iso_ns(text):
    if not text:
        return None
    raw = text.replace("Z", "+00:00")
    dt = datetime.fromisoformat(raw)
    if dt.utcoffset() is None:
        return None
    frac = raw.split(".", 1)[-1] if "." in raw else ""
    for delimiter in ("+", "-"):
        frac = frac.split(delimiter, 1)[0]
    return int(dt.timestamp()) * NS + int((frac + "0" * 9)[:9])


class IdentityEvidence:
    def __init__(self, s, rows):
        self.s = s
        self.rows = rows
        self.broker = read_broker(s)
        self.sessions = {r["id"]: r for r in s.platform["sessions"]}
        self.decisions = []
        self.witness = group(s.rows("client/identity-witness.jsonl"), "stage") if s.batch == "bt-001" else {}

    def require(self, name, condition, *ids):
        self.decisions.append({"check": name, "ids": list(ids), "pass": bool(condition)})
        if not condition:
            self.s.problem("directed-" + name, *ids, business=True)

    def row(self, i):
        return make_row(self.s.trial, "directed", i, 0, "directed")

    def call(self, rid, action):
        matches = [
            c
            for c in self.s.call_by_request.get(rid, ())
            if c["action"] == action and c.get("sentNs") is not None
        ]
        self.require("single-call", len(matches) == 1, rid, action)
        return matches[0] if matches else {}

    def stage(self, name):
        xs = self.witness.get(name, [])
        self.require("stage-witness", len(xs) == 1, name)
        return xs[0] if xs else {}

    def replay(self, kind, key, least):
        key = str(key)
        msgs = broker_deliveries(self.s, self.broker, kind, key, "retry")
        applied = {
            e.get("msgId")
            for e in self.s.event["message_applied"]
            if e.get("kind") == kind and e.get("businessId") == key and e.get("delivery") == "retry"
        }
        self.require("replays-stored-and-applied", len(applied & msgs.keys()) >= least, kind, key)

    def unique_paid_ticket(self, rid):
        r = self.rows.get(rid, {})
        payments = [
            p
            for p in self.s.channel["channel"]
            if p["order_id"] == r.get("orderId")
            and p["status"] == "PAID"
            and p["received_cents"] == 18000
            and p["refund_id"] is None
        ]
        tickets = [t for t in self.s.platform["tickets"] if t["order_id"] == r.get("orderId")]
        locks = self.s.event_by_request[rid]["lock_committed"]
        self.require(
            "one-debit-charge-ticket",
            len(locks) == len(payments) == len(tickets) == 1
            and tickets[0]["id"] == r.get("ticketId")
            and payments[0]["payment_id"] == r.get("paymentId")
            and locks[0]["bucket"] == r.get("sourceBucket"),
            rid,
        )

    def last_device(self):
        left, right = (self.row(i)["requestId"] for i in (0, 1))
        row = self.rows.get(left, {})
        self.require(
            "last-single-ticket-session",
            self.sessions.get(row.get("sessionId"), {}).get("total_quantity") == 1,
            left,
        )
        hold = self.stage("reserved-only").get("proof", {})
        rdb, redis = hold.get("db", {}), hold.get("redis", {})
        self.require(
            "last-reservation",
            body(self.call(left, "abandoned")).get("code") == "OUTCOME_UNKNOWN"
            and rdb.get("requests") == rdb.get("orders") == rdb.get("tickets") == 0
            and redis.get("owner") == left
            and redis.get("quota") == "0"
            and len(self.s.event_by_request[left]["reservation_reply_lost"]) == 1,
            left,
        )
        pending = self.stage("pending-before-lock").get("proof", {}).get("db", {})
        self.require(
            "pending-without-order", pending.get("status") == "PENDING" and pending.get("orders") == 0, left
        )
        phases = (
            ("reserved", None),
            ("pending", None),
            ("awaiting", "AWAITING_PAYMENT"),
            ("paid", "PAID_PENDING_ISSUE"),
            ("issued", "ISSUED"),
            ("entered", "CHECKED_IN"),
        )
        previous = 0
        deadline = None
        for label, state in phases:
            name = "device-" + label
            c = self.call(right, name)
            result = body(c)
            oid = result.get("order") or {}
            w = self.stage(name)
            d = w.get("db", {}).get("db", {})
            good = (
                c.get("sentNs", 0) > previous
                and w.get("left") == left
                and w.get("right") == right
                and c.get("accountId") == row.get("accountId")
                and d.get("requests") == d.get("orders") == d.get("tickets") == 0
            )
            if state is None:
                good &= c.get("status") == 409 and result.get("existingRequestId") == left
            else:
                good &= (
                    c.get("status") == 200
                    and result.get("requestId") == left
                    and result.get("progress") == state
                    and oid.get("id") == row.get("orderId")
                    and oid.get("sessionId") == row.get("sessionId")
                )
                deadline = deadline or oid.get("paymentDeadline")
                good &= (
                    deadline is not None
                    and oid.get("paymentDeadline") == deadline
                    and iso_ns(deadline) == row.get("deadlineNs")
                )
                good &= oid.get("ticketId") == (
                    row.get("ticketId") if state in ("ISSUED", "CHECKED_IN") else None
                )
            self.require(name, good, left, right)
            previous = c.get("returnedNs", previous)
        self.unique_paid_ticket(left)
        self.require("right-never-accepted", right not in self.s.requests, right)
        self.replay("LOCK_ORDER", left, 1)

    def dual(self):
        for offset, mode in ((0, "paid"), (3, "closed")):
            a, b, c = (self.row(i)["requestId"] for i in range(offset, offset + 3))
            one, two = self.call(a, "first-accept"), self.call(b, "second-accept")
            row = self.rows.get(b, {})
            session = self.sessions.get(row.get("sessionId"), {})
            self.require(
                "dual-two-buckets", session.get("bucket_count") == session.get("total_quantity") == 2, a, b
            )
            req = self.s.requests.get(a, {})
            account = row.get("accountId")
            w = self.stage("two-accepted-" + mode)
            witnesses = {r.get("requestId"): r.get("db", {}) for r in w.get("beforeDelivery", [])}
            self.require(
                "independent-double-accept",
                account is not None
                and one.get("accountId") == two.get("accountId") == account
                and one.get("status") == two.get("status") == 202
                and body(one).get("requestId") == a
                and body(two).get("requestId") == b
                and set(witnesses) == {a, b}
                and all(d.get("status") == "PENDING" and d.get("orders") == 0 for d in witnesses.values())
                and w.get("beforeRetire", {}).get("redis", {}).get("owner") == a,
                a,
                b,
            )
            left, right = (self.s.event_by_request[r]["dual_debit"] for r in (a, b))
            self.require(
                "opposite-bucket-race",
                left
                and right
                and left[0]["bucket"] == 0
                and right[0]["bucket"] == 1
                and row.get("sourceBucket") == 1
                and row.get("lockCommitNs")
                and all(e["atNs"] < row["lockCommitNs"] for e in (left[0], right[0])),
                a,
                b,
            )
            loser = self.call(a, "loser-after-contention")
            self.require(
                "loser-points-to-winner",
                req.get("winning_request_id") == b
                and req.get("failure_reason") == "ALREADY_ORDERED"
                and not self.rows.get(a, {}).get("orderId")
                and body(loser).get("winningRequestId") == b,
                a,
                b,
            )
            for key in (a, b):
                self.replay("LOCK_ORDER", key, 2)
            if mode == "paid":
                self.unique_paid_ticket(b)
                own = self.call(c, "after-issue-other-number")
                self.require(
                    "paid-winner-original-returned",
                    body(own).get("requestId") == b
                    and (body(own).get("order") or {}).get("ticketId") == row.get("ticketId")
                    and self.stage("paid-winner").get("buckets") == [1, 0],
                    b,
                    c,
                )
            else:
                w = self.stage("repurchased-after-return")
                new = self.rows.get(c, {})
                old = self.call(a, "old-loser-after-repurchase")
                credit = [
                    x
                    for x in self.s.calls
                    if x.get("path") == f"/internal/eval/replay-return/{row.get('orderId')}"
                ]
                balances = [
                    b["remaining_quantity"]
                    for b in sorted(self.s.platform["buckets"], key=lambda item: item["bucket_no"])
                    if b["session_id"] == row.get("sessionId")
                ]
                self.require(
                    "old-close-replay",
                    len(credit) == 1
                    and credit[0]["status"] == 200
                    and row.get("orderStatus") == "CLOSED"
                    and row.get("returnedNs")
                    and not row.get("paidNs")
                    and w.get("redisOwner") == c
                    and new.get("accountId") == account
                    and new.get("orderId") == w.get("orderId")
                    and row.get("returnedNs") < (new.get("dbLockedNs") or 0)
                    and w.get("buckets") == balances
                    and sum(balances) == 1
                    and body(old).get("winningRequestId") == b,
                    a,
                    b,
                    c,
                )

    def checkin(self):
        for i, name in enumerate(("same-ticket-number", "same-ticket", "same-number")):
            a, b = (self.row(10 + 2 * i + j) for j in (0, 1))
            c1, c2 = self.call(a["requestId"], "race-a"), self.call(b["requestId"], "race-b")
            first_ticket = self.rows.get(a["requestId"], {}).get("ticketId")
            second_ticket = (
                self.rows.get(b["requestId"], {}).get("ticketId") if name == "same-number" else first_ticket
            )
            numbers = (a["checkInNo"], b["checkInNo"] if name == "same-ticket" else a["checkInNo"])
            expected = Counter(zip(numbers, (first_ticket, second_ticket)))
            observed = Counter(
                (e["requestNo"], e["ticketId"])
                for e in self.s.event["checkin_before_insert"]
                if e["requestNo"] in numbers and e["ticketId"] in (first_ticket, second_ticket)
            )
            self.require("unique-index-race", expected == observed and first_ticket and second_ticket, name)
            replies = [c for c in (c1, c2) if c.get("status") == 200]
            one = body(replies[0]) if replies else {}
            if name == "same-ticket-number":
                self.require("identical-receipts", len(replies) == 2 and body(c1) == body(c2), name)
            else:
                code = "ALREADY_CHECKED_IN" if name == "same-ticket" else "REQUEST_CONFLICT"
                self.require(
                    "one-race-loser",
                    len(replies) == 1
                    and len([c for c in (c1, c2) if c.get("status") == 409 and body(c).get("code") == code])
                    == 1,
                    name,
                )
            w = self.stage(name)
            records = [
                r for r in self.s.platform["checkins"] if r["ticket_id"] in (first_ticket, second_ticket)
            ]
            sid = self.rows.get(a["requestId"], {}).get("sessionId")
            boundary = db_ns(self.sessions.get(sid, {}).get("admission_end"))
            checked = iso_ns(one.get("checkedInAt"))
            final = iso_ns(w.get("replayedAt"))
            self.require(
                "persisted-in-window-checkin",
                len(records) == 1
                and checked is not None
                and boundary is not None
                and checked < boundary
                and db_ns(records[0]["checked_in_at"]) == checked
                and records[0]["request_no"] == one.get("requestNo")
                and records[0]["ticket_id"] == one.get("ticketId"),
                name,
            )
            replays = [self.call(a["requestId"], f"post-close-{n}") for n in range(10)]
            lookup = self.call(a["requestId"], "get-receipt")
            controls = [
                x
                for x in self.s.calls
                if x.get("path") == "/internal/eval/checkin-clock"
                and (x.get("requestBody") or {}).get("ids") == [one.get("requestNo")]
                and (x.get("requestBody") or {}).get("waitForInsert") is False
                and x["status"] in (200, 204)
            ]
            self.require(
                "same-receipt-after-admission",
                len(controls) == 1
                and final is not None
                and boundary is not None
                and abs(final - boundary - 5 * NS) <= 1000
                and iso_ns(controls[0]["requestBody"]["time"]) == final
                and all(
                    c.get("status") == 200 and body(c) == one and c["sentNs"] >= controls[0]["returnedNs"]
                    for c in replays + [lookup]
                ),
                name,
            )

    def issue(self):
        rid = self.row(0)["requestId"]
        row = self.rows.get(rid, {})
        self.unique_paid_ticket(rid)
        if getattr(self.s, "payment_outbox", False):
            self.replay("PAYMENT_CONFIRMED", "payment-confirmed:" + row["paymentId"], 2)
        else:
            self.replay("ISSUE_TICKET", row.get("orderId"), 2)
        seen = self.call(rid, "final-ticket")
        self.require(
            "stable-ticket-after-replays",
            (body(seen).get("order") or {}).get("ticketId") == row.get("ticketId")
            and row.get("ticketId") is not None
            and self.stage("same-issued-ticket").get("buckets") == [0],
            rid,
        )

    def last_return(self):
        a, b, c = (self.row(i)["requestId"] for i in (0, 1, 2))
        abandoned = self.call(a, "abandon")
        early, late = (self.call(b, k) for k in ("empty-before-lock", "empty-after-lock"))
        sample = next(iter(self.s.case.get("samples", [])), {})
        original = self.rows.get(a, {})
        new = self.rows.get(c, {})
        witness = group(self.s.rows("client/witness.jsonl"), "stage")
        for stage in ("last-reserved", "last-rival", "last-bucket-return", "last-closed"):
            self.require("last-return-witness", len(witness[stage]) == 1, stage)
        before = next(iter(witness["last-reserved"]), {})
        rival = next(iter(witness["last-rival"]), {})
        returned = next(iter(witness["last-bucket-return"]), {})
        closed = next(iter(witness["last-closed"]), {})
        order_outcomes = getattr(self.s, "order_outcomes", False)
        snapshot_count = "outcomes" if order_outcomes else "requests"
        originals = self.s.decisions if order_outcomes else self.s.requests

        self.require(
            "last-redis-only",
            body(abandoned).get("code") == "OUTCOME_UNKNOWN"
            and before.get("redis", {}).get("owner") == a
            and before.get("redis", {}).get("quota") == "0"
            and before.get("db", {}).get(snapshot_count) == 0
            and len(self.s.event_by_request[a]["reservation_reply_lost"]) == 1,
            a,
        )
        self.require(
            "last-rival-not-accepted",
            b not in originals
            and all(
                x.get("status") == 409 and body(x).get("code") == "NO_QUOTA_AVAILABLE" for x in (early, late)
            )
            and rival.get("requestId") == b
            and rival.get("db", {}).get(snapshot_count) == 0,
            a,
            b,
        )
        close = self.call(a, "repeat-close")
        self.require(
            "last-returned-to-original-bucket",
            original.get("orderStatus") == "CLOSED"
            and original.get("ticketId") is None
            and not original.get("paidNs")
            and body(close).get("status") == "CLOSED"
            and returned.get("remainingQuantity") == 1
            and returned.get("bucketNo") == 0
            and returned.get("sessionId") == original.get("sessionId")
            and closed.get("requestId") == a
            and closed.get("db", {}).get("tickets") == 0
            and closed.get("db", {}).get("orders") == 1
            and original.get("sourceBucket") == new.get("sourceBucket") == 0
            and original.get("returnedNs")
            and original.get("deadlineNs") <= original["returnedNs"] <= (new.get("dbLockedNs") or 0),
            a,
            c,
        )
        self.unique_paid_ticket(c)
        gate, lookup = (self.call(c, x) for x in ("checkin", "checkin-lookup"))
        self.require(
            "last-repurchase-admitted",
            sample.get("winningRequest") == c
            and new.get("accountId") == early.get("accountId")
            and new.get("sessionId") == original.get("sessionId")
            and gate.get("status") == lookup.get("status") == 200
            and body(gate) == body(lookup)
            and body(gate).get("ticketId") == new.get("ticketId"),
            b,
            c,
        )


def audit_case(s, rows):
    audit = IdentityEvidence(s, rows)
    task = {
        "last-device": audit.last_device,
        "dual-accepted": audit.dual,
        "checkin-race": audit.checkin,
        "issue-replay": audit.issue,
        "last-return": audit.last_return,
    }
    task[s.trial["case"]]()
    s.extra["directedEvidence"] = audit.decisions
