"""bt-001 定向 HTTP 夹具，从两端逐单事实、JVM 汇合和唯一索引结果核对各阶段。"""

import asyncio
from datetime import datetime, timezone
import json
import time

from bt_drive import checked, configure_target
from bt_drive_http import log
from bt_fixture import prepare_order, publish
from bt_fixture_cases import check, get, post, row, state


class IdentityCases:
    def __init__(self, exp, raw):
        self.e = exp
        self.raw = raw
        self.samples = []
        self.file = (exp.out / "identity-witness.jsonl").open("x", encoding="utf-8")

    def save(self, stage, **values):
        item = dict(stage=stage, atNs=time.time_ns(), **values)
        self.samples.append(item)
        log(self.file, item)
        self.file.flush()
        return item

    async def session(self, label, quantity, buckets):
        e = self.e
        sid = await publish(e.d, e.t, label, quantity, buckets)
        for _ in range(40):
            status = await e.stores.sql(f"SELECT entry_state FROM ticket_session WHERE id={sid}")
            if status == "OPEN":
                break
            await asyncio.sleep(0.25)
        else:
            raise RuntimeError(f"场次入口未开放 {sid}")
        return sid

    async def account_pair(self, session, left, right, stage):
        receipt = await post(self.e, right, session, "device-" + stage)
        body = receipt["body"]
        before = stage in ("reserved", "pending")
        if before:
            check(
                receipt["status"] == 409
                and body.get("code") == "OTHER_REQUEST_IN_PROGRESS"
                and body.get("existingRequestId") == left["requestId"],
                receipt,
            )
        else:
            check(receipt["status"] == 200 and body.get("requestId") == left["requestId"], receipt)
        db = await self.e.stores.witness(right, session, 1, redis=True)
        check(db["db"]["outcomes"] == 0 and db["db"]["orders"] == 0 and db["db"]["tickets"] == 0, db)
        self.save("device-" + stage, right=right["requestId"], left=left["requestId"], receipt=body, db=db)
        return body

    async def replay(self, kind, business_id):
        key = str(business_id)
        log_path = self.raw / "platform.log"
        with log_path.open(encoding="utf-8") as logs:
            logs.seek(0, 2)
            response = await checked(
                self.e.d, "POST", "/internal/eval/replay", {"kind": kind, "businessId": key}
            )
            check(response is True, ("Broker 未确认重放", kind, key, response))
            for _ in range(80):
                while True:
                    position = logs.tell()
                    line = logs.readline()
                    if not line or not line.endswith("\n"):
                        logs.seek(position)
                        break
                    if "BETHERE_EVAL " not in line:
                        continue
                    event = json.loads(line.split("BETHERE_EVAL ", 1)[1])
                    if (
                        event.get("event") == "message_applied"
                        and event.get("kind") == kind
                        and event.get("businessId") == key
                        and event.get("delivery") == "retry"
                    ):
                        self.save("replay-consumed", evidence=event)
                        return
                await asyncio.sleep(0.1)
        raise TimeoutError(f"未观察到 {kind}/{key} 的消费成功回执")

    async def last_device(self):
        e = self.e
        session = await self.session("final-device", 1, 1)
        first, second = row(e, 0), row(e, 1)
        second["accountId"] = first["accountId"]
        rid = first["requestId"]
        for action in ("lose-reservation", "skip-lock", "skip-issue"):
            await configure_target(e.d, action, [rid])
        reply = await post(e, first, session, "abandoned")
        check(reply["body"].get("code") == "OUTCOME_UNKNOWN", reply)
        hold = await e.stores.witness(first, session, 1, redis=True)
        check(
            hold["redis"]["owner"] == rid and hold["redis"]["quota"] == "0" and hold["db"]["requests"] == 0,
            hold,
        )
        self.save("reserved-only", proof=hold)
        await self.account_pair(session, first, second, "reserved")
        await state(e, first, "PENDING", 22)
        pending = await e.stores.witness(first, session, 1)
        check(pending["db"]["status"] == "PENDING" and pending["db"]["orders"] == 0, pending)
        self.save("pending-before-lock", proof=pending)
        await self.account_pair(session, first, second, "pending")
        await self.replay("LOCK_ORDER", rid)
        locked = await state(e, first, "AWAITING_PAYMENT")
        old = await self.account_pair(session, first, second, "awaiting")
        check(
            old["order"]["id"] == locked["id"]
            and old["order"]["paymentDeadline"] == locked["paymentDeadline"],
            old,
        )
        paid = await e.pay(first, locked["id"])
        check(paid["status"] == 200, paid)
        await state(e, first, "PAID_PENDING_ISSUE", 6)
        pending_issue = await self.account_pair(session, first, second, "paid")
        check(
            pending_issue["progress"] == "PAID_PENDING_ISSUE" and pending_issue["order"]["ticketId"] is None,
            pending_issue,
        )
        issued = await state(e, first, "ISSUED")
        old = await self.account_pair(session, first, second, "issued")
        check(old["progress"] == "ISSUED" and old["order"]["ticketId"] == issued["ticketId"], old)
        gate = await self.checkin(first, issued["ticketId"], first["checkInNo"], "first-admission")
        check(gate["status"] == 200, gate)
        old = await self.account_pair(session, first, second, "entered")
        check(old["progress"] == "CHECKED_IN" and old["order"]["ticketId"] == issued["ticketId"], old)

    async def inventory(self, session):
        rows = await self.e.stores.sql(
            f"SELECT bucket_no,remaining_quantity FROM inventory_bucket WHERE session_id={session} ORDER BY bucket_no"
        )
        return [int(line.split()[1]) for line in rows.splitlines()]

    async def receipts(self, session, r, expected):
        proof = await self.e.stores.witness(r, session, 1, redis=True)
        check(proof["db"]["orders"] == 1 and proof["db"]["tickets"] == expected, proof)
        order = await get(self.e, r, "read-money-proof-" + str(len(self.samples)))
        oid = int(order["body"]["order"]["id"])
        payments = await self.e.stores.channel_payments([oid])
        count = sum(r["transaction_id"] is not None and r["received_cents"] == 18000
                    and r["refund_id"] is None for r in payments)
        check(count == expected, ("实际收款", oid, count, expected))
        return dict(proof=proof, orderId=oid, channelSuccess=count, buckets=await self.inventory(session))

    async def dual(self, mode, offset):
        e = self.e
        session = await self.session("dual-" + mode, 2, 2)
        a, b, c = (row(e, offset + n) for n in range(3))
        c["accountId"] = b["accountId"] = a["accountId"]
        r1, r2 = a["requestId"], b["requestId"]
        await checked(e.d, "POST", "/internal/eval/dual", [r1, r2])
        await configure_target(e.d, "skip-lock", [r1, r2])
        first = await post(e, a, session, "first-accept")
        check(first["status"] == 202 and first["body"]["requestId"] == r1, first)
        witness = await e.stores.witness(a, session, 1, redis=True)
        check(
            witness["redis"]["owner"] == r1
            and witness["db"]["status"] == "PENDING"
            and witness["db"]["orders"] == 0,
            witness,
        )
        ok = await checked(e.d, "POST", f"/internal/eval/dual/{r1}/retire")
        check(ok is True, "未在第一笔受理后释放入口占用")
        second = await post(e, b, session, "second-accept")
        check(second["status"] == 202 and second["body"]["requestId"] == r2, second)
        both = await asyncio.gather(e.stores.witness(a, session, 1), e.stores.witness(b, session, 1))
        check(all(w["db"]["status"] == "PENDING" and w["db"]["orders"] == 0 for w in both), both)
        self.save(
            "two-accepted-" + mode,
            beforeRetire=witness,
            beforeDelivery=both,
            first=first["body"],
            second=second["body"],
        )
        await asyncio.gather(self.replay("LOCK_ORDER", r1), self.replay("LOCK_ORDER", r2))
        failed = await get(e, a, "loser-after-contention")
        check(
            failed["body"].get("failureReason") == "ALREADY_ORDERED"
            and failed["body"].get("winningRequestId") == r2,
            failed,
        )
        winner = await state(e, b, "AWAITING_PAYMENT")
        check(winner["sourceBucketNo"] == 1 and await self.inventory(session) == [1, 0], winner)
        await asyncio.gather(self.replay("LOCK_ORDER", r1), self.replay("LOCK_ORDER", r2))
        check(await self.inventory(session) == [1, 0], "重放额外扣桶")
        if mode == "paid":
            paid = await e.pay(b, winner["id"])
            check(paid["status"] == 200, paid)
            issued = await state(e, b, "ISSUED")
            again = await post(e, c, session, "after-issue-other-number")
            check(
                again["body"].get("requestId") == r2
                and again["body"]["order"]["ticketId"] == issued["ticketId"],
                again,
            )
            self.save("paid-winner", winner=r2, loser=r1, **await self.receipts(session, b, 1))
        else:
            cancel = await e.d.call(b, "cancel", "POST", f"/api/orders/{winner['id']}/cancel")
            check(cancel["body"].get("status") == "CLOSED", cancel)
            check(await self.inventory(session) == [1, 1], "未归还原桶")
            for _ in range(40):
                if (
                    await e.stores.sql(
                        f"SELECT return_sync_due IS NULL FROM ticket_order WHERE id={int(winner['id'])}"
                    )
                    == "1"
                ):
                    break
                await asyncio.sleep(0.1)
            else:
                raise TimeoutError("入口归还未确认")
            latest = await prepare_order(e.d, c, session, False)
            before = await self.inventory(session)
            response = await checked(e.d, "POST", f"/internal/eval/replay-return/{winner['id']}")
            check(response == {"raw": "APPLIED"} or response == "APPLIED", response)
            after = await self.inventory(session)
            check(before == after and sum(after) == 1, after)
            marker = await e.stores.exec(
                "redis",
                ["redis-cli", "--raw", "HGET", f"bethere:session:{session}:1:ordered", str(c["accountId"])],
            )
            check(marker == c["requestId"], ("重放误清当前归属", marker))
            old = await get(e, a, "old-loser-after-repurchase")
            check(old["body"].get("winningRequestId") == r2, old)
            self.save(
                "repurchased-after-return",
                previous=r2,
                current=c["requestId"],
                buckets=after,
                redisOwner=marker,
                orderId=latest["id"],
                loser=old["body"],
                previousOrder=await self.receipts(session, b, 0),
            )

    async def checkin(self, r, ticket, number, op):
        return await self.e.d.call(
            r, op, "POST", "/api/organizer/check-ins", dict(ticketId=ticket, requestNo=number)
        )

    async def checkin_race(self):
        e = self.e
        for ix, kind in enumerate(("same-ticket-number", "same-ticket", "same-number")):
            session = await self.session("checkin-" + kind, 2, 2)
            a, b = row(e, 10 + ix * 2), row(e, 11 + ix * 2)
            left = await prepare_order(e.d, a, session, True)
            right = await prepare_order(e.d, b, session, True) if kind == "same-number" else left
            no1 = a["checkInNo"]
            no2 = b["checkInNo"] if kind == "same-ticket" else no1
            now = datetime.now(timezone.utc).isoformat()
            await checked(
                e.d,
                "POST",
                "/internal/eval/checkin-clock",
                dict(ids=list({no1, no2}), time=now, waitForInsert=True),
            )
            replies = await asyncio.gather(
                self.checkin(a, left["ticketId"], no1, "race-a"),
                self.checkin(b, right["ticketId"], no2, "race-b"),
            )
            if kind == "same-ticket-number":
                check(
                    all(r["status"] == 200 for r in replies) and replies[0]["body"] == replies[1]["body"],
                    replies,
                )
            else:
                check(sorted(r["status"] for r in replies) == [200, 409], replies)
                loser = next(r for r in replies if r["status"] == 409)
                check(
                    loser["body"]["code"]
                    == ("ALREADY_CHECKED_IN" if kind == "same-ticket" else "REQUEST_CONFLICT"),
                    loser,
                )
            win = next(r["body"] for r in replies if r["status"] == 200)
            ticket, n = win["ticketId"], win["requestNo"]
            count = int(
                await e.stores.sql(
                    f"SELECT COUNT(*) FROM ticket_checkin WHERE ticket_id IN ({int(left['ticketId'])},{int(right['ticketId'])})"
                )
            )
            check(count == 1, ("验票唯一行", count))
            end = float(await e.stores.sql(f"SELECT admission_end FROM ticket_session WHERE id={session}"))
            past = datetime.fromtimestamp(end + 5, timezone.utc).isoformat()
            await checked(
                e.d, "POST", "/internal/eval/checkin-clock", dict(ids=[n], time=past, waitForInsert=False)
            )
            for j in range(10):
                repeat = await self.checkin(a, ticket, n, f"post-close-{j}")
                check(repeat["status"] == 200 and repeat["body"] == win, repeat)
            lookup = await e.d.call(a, "get-receipt", "GET", "/api/organizer/check-ins?requestNo=" + n)
            check(lookup["body"] == win and lookup["status"] == 200, lookup)
            self.save(
                kind,
                at=now,
                replayedAt=past,
                replays=10,
                receipt=win,
                dbCount=count,
                responses=[r["status"] for r in replies],
            )

    async def issue_replay(self):
        e = self.e
        session = await self.session("issue-replay", 1, 1)
        r = row(e, 0)
        order = await prepare_order(e.d, r, session, True)
        if e.t.get("paymentContract") == "outbox-v1":
            key = await e.stores.sql(f"SELECT event_id FROM ticket_payment_outbox WHERE order_id={int(order['id'])}")
            kind = "PAYMENT_CONFIRMED"
        else:
            key, kind = order["id"], "ISSUE_TICKET"
        await self.replay(kind, key)
        await self.replay(kind, key)
        found = await get(e, r, "final-ticket")
        check(found["body"]["order"]["ticketId"] == order["ticketId"], found)
        self.save("same-issued-ticket", ticketId=order["ticketId"], **await self.receipts(session, r, 1))


async def run_identity(exp, raw, case):
    suite = IdentityCases(exp, raw)
    try:
        if case == "dual-accepted":
            await suite.dual("paid", 0)
            await suite.dual("closed", 3)
        elif case == "checkin-race":
            await suite.checkin_race()
        elif case == "last-device":
            await suite.last_device()
        elif case == "issue-replay":
            await suite.issue_replay()
        else:
            raise ValueError(case)
        return suite.samples
    finally:
        suite.file.close()
