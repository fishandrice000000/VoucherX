"""各定向场使用单独的部署、名册与断言，保留失败时已经观测到的原件。"""

import asyncio
import datetime as dt
import json
import time
from bt_fixture import prepare_order, publish
from bt_plan import make_row, write_json
from bt_drive_http import until, log


def check(condition, detail):
    if not condition:
        raise RuntimeError(str(detail))


def row(exp, index):
    return make_row(exp.t, "directed", index, 0, "directed")


async def post(exp, r, session, action):
    return await exp.d.call(
        r, action, "POST", f"/api/sessions/{session}/purchase-requests", {"requestId": r["requestId"]}
    )


async def get(exp, r, action):
    return await exp.d.call(r, action, "GET", "/api/purchase-requests/" + r["requestId"])


async def state(exp, r, status, seconds=120):
    finish = time.monotonic() + seconds
    seq = 0
    while time.monotonic() < finish:
        seq += 1
        await asyncio.sleep(0.25)
        result = await get(exp, r, f"case-get-{status}-{seq}")
        if result["status"] == 200 and result["body"].get("progress") == status:
            check(result["body"]["requestId"] == r["requestId"], result)
            return result["body"]["order"]
    raise TimeoutError(f"{r['requestId']} 未观察到 {status}")


async def read_calibration(exp):
    # 冷场未登记路由、热场原号已登记、同账号换号三次命中不同真实读取。
    r1, r2 = row(exp, 0), row(exp, 1)
    sid = await publish(exp.d, exp.t, "read-calibration", 128, 128)
    # 只去掉本次新建的夹具场次的路由缓存标志，Redis 配额、归属和原号布隆保持真实。
    await exp.stores.exec("redis", ["redis-cli", "--raw", "HDEL", f"bethere:session:{sid}:1", "route-server"])
    cold = await post(exp, r1, sid, "cold-session")
    check(cold["status"] in (200, 202) and cold["body"].get("requestId") == r1["requestId"], cold)
    o = await state(exp, r1, "AWAITING_PAYMENT")
    replay = await post(exp, r1, sid, "known-request")
    check((replay["body"].get("order") or {}).get("id") == o["id"], replay)
    new = dict(r2, accountId=r1["accountId"])
    same = await post(exp, new, sid, "same-account")
    old = same["body"].get("order") or {}
    check(
        same["status"] == 200
        and same["body"].get("requestId") == r1["requestId"]
        and old.get("id") == o["id"]
        and old.get("paymentDeadline") == o["paymentDeadline"],
        same,
    )
    # 保存 JVM 真实执行 SQL 的读原因，按动作编号和原号离线查证。
    return [
        dict(action=x["action"], actionId=x["actionId"], requestId=x["requestId"], status=x["status"])
        for x in (cold, replay, same)
    ]


async def last_return(exp):
    from bt_drive import configure_target

    d = exp.d
    session = await publish(d, exp.t, "last-return", 1, 1)
    a, b, c = row(exp, 0), row(exp, 1), row(exp, 2)
    await configure_target(d, "lose-reservation", [a["requestId"]])
    first = await post(exp, a, session, "abandon")
    check(first["body"].get("code") == "OUTCOME_UNKNOWN", first)
    hit = await exp.stores.witness(a, session, 1, True)
    log(exp.witness, dict(hit, stage="last-reserved"))
    exp.witness.flush()
    check(hit["redis"]["owner"] == a["requestId"] and hit["db"]["outcomes"] == 0, hit)
    denied = await post(exp, b, session, "empty-before-lock")
    check(denied["body"].get("code") == "NO_QUOTA_AVAILABLE", denied)
    locked = await state(exp, a, "AWAITING_PAYMENT")
    denied = await post(exp, b, session, "empty-after-lock")
    check(denied["body"].get("code") == "NO_QUOTA_AVAILABLE", denied)
    rival = await exp.stores.witness(b, session, 1)
    log(exp.witness, dict(rival, stage="last-rival"))
    exp.witness.flush()
    check(rival["db"]["outcomes"] == 0, rival)
    await state(exp, a, "CLOSED", seconds=670)
    again = await d.call(a, "repeat-close", "POST", f"/api/orders/{locked['id']}/cancel")
    check(again["body"].get("status") == "CLOSED", again)
    qty = await exp.stores.sql(
        f"SELECT remaining_quantity FROM inventory_bucket WHERE session_id={session} AND bucket_no={int(locked['sourceBucketNo'])}"
    )
    log(
        exp.witness,
        dict(
            stage="last-bucket-return",
            requestId=a["requestId"],
            sessionId=session,
            bucketNo=locked["sourceBucketNo"],
            remainingQuantity=int(qty),
            observedNs=time.time_ns(),
        ),
    )
    exp.witness.flush()
    check(qty == "1", ("原桶归还", qty))
    c = dict(c, accountId=b["accountId"])
    paid = await prepare_order(d, c, session, True)
    gate = await d.call(
        c,
        "checkin",
        "POST",
        "/api/organizer/check-ins",
        {"ticketId": paid["ticketId"], "requestNo": c["checkInNo"]},
    )
    original = await d.call(
        c, "checkin-lookup", "GET", "/api/organizer/check-ins?requestNo=" + c["checkInNo"]
    )
    check(gate["status"] == original["status"] == 200 and gate["body"] == original["body"], original)
    final = await exp.stores.witness(a, session, 1)
    log(exp.witness, dict(final, stage="last-closed"))
    exp.witness.flush()
    check(final["db"]["tickets"] == 0, final)
    return [
        dict(
            before=hit,
            rival=rival,
            closed=final,
            sourceBucket=locked["sourceBucketNo"],
            remainingAfterReturn=int(qty),
            winningRequest=c["requestId"],
            winningTicket=paid["ticketId"],
        )
    ]


async def natural_retry(raw, kind, key):
    """在首投被截断后读取真实消费者确认；发出任何手工重放前保存自然补投来源。"""
    deadline = time.monotonic() + 120
    with (raw / "platform.log").open(encoding="utf8") as logs:
        while time.monotonic() < deadline:
            for line in logs:
                if "BETHERE_EVAL " not in line:
                    continue
                evt = json.loads(line.split("BETHERE_EVAL ", 1)[1])
                if (
                    evt.get("event") == "message_applied"
                    and evt.get("kind") == kind
                    and evt.get("delivery") == "retry"
                    and evt.get("businessId") == key
                ):
                    return evt
            await asyncio.sleep(0.05)
    raise TimeoutError(f"未查到后台自然补投的消费确认 {kind}/{key}")


async def message_recovery(exp, case):
    from bt_drive import configure_target, checked

    r = row(exp, 0)
    o = await prepare_order(exp.d, r, exp.session, False)
    kind = "skip-notice" if case == "notice-recovery" else "skip-issue"
    await configure_target(exp.d, kind, [r["requestId"]])
    pay = await exp.pay(r, o["id"])
    check(pay["status"] == 200, pay)
    raw = exp.out.parent
    if case == "notice-recovery":
        fixture_wire(raw, [], [], False, lookup=[pay["body"]["paymentId"]])
    # 独立的连接在后台首检前取证。由 Mock 渠道原交易和平台 NOT DONE/无票共同确定命中。
    stmt = f"""SELECT JSON_OBJECT('orderStatus',o.status,'confirmedAt',p.confirmed_at,'noticeId',n.notice_id,
    'noticeStatus',n.status,'noticeReceivedAt',n.received_at,'nextRetryAt',IF(n.status='DONE',o.next_retry_at,n.next_retry_at),
    'tickets',(SELECT COUNT(*) FROM electronic_ticket t WHERE t.order_id=o.id))
    FROM ticket_order o JOIN ticket_payment p ON p.order_id=o.id JOIN ticket_payment_notice n ON n.payment_id=p.payment_id
    WHERE o.id={int(o["id"])}"""
    end = time.monotonic() + 4
    proof = None
    while time.monotonic() < end:
        text = await exp.stores.sql(stmt)
        if text:
            observed = json.loads(text)
            expect = (
                not observed["confirmedAt"] and observed["noticeStatus"] != "DONE"
                if kind == "skip-notice"
                else observed["confirmedAt"]
                and observed["noticeStatus"] == "DONE"
                and observed["orderStatus"] == "PAID_PENDING_ISSUE"
            )
            if expect and observed["tickets"] == 0:
                proof = dict(observed, observedNs=time.time_ns())
                break
        await asyncio.sleep(0.03)
    check(proof, ("未在首检前查到故障状态", r["requestId"]))
    (payment,) = await exp.stores.channel_payments([o["id"]])
    check(payment["transaction_id"] and payment["received_cents"] == 18000, payment)
    channel = f"{payment['transaction_id']}\t{payment['received_cents']}"
    tag = "PAYMENT_NOTICE" if case == "notice-recovery" else "ISSUE_TICKET"
    key = proof["noticeId"] if case == "notice-recovery" else str(o["id"])
    retry, ticket = await asyncio.gather(natural_retry(raw, tag, key), state(exp, r, "ISSUED"))
    source = await exp.stores.sql(
        f"SELECT confirmation_source FROM ticket_payment WHERE order_id={int(o['id'])}"
    )
    if case == "notice-recovery":
        check(source == "NOTICE", ("收款未经原通知确认", source))
        fixture_wire(raw, [], [], False)
    manual_start = time.time_ns()
    notice = await exp.stores.sql(
        f"SELECT payload FROM ticket_payment_notice WHERE notice_id='{proof['noticeId']}'"
    )
    replay = await exp.d.control("POST", "/api/payment-notifications", json.loads(notice))
    check(replay["status"] == 204, replay)
    for tag, key in [("PAYMENT_NOTICE", proof["noticeId"]), ("ISSUE_TICKET", str(o["id"]))]:
        await checked(exp.d, "POST", "/internal/eval/replay", {"kind": tag, "businessId": key})
    final = await state(exp, r, "ISSUED")
    check(ticket["ticketId"] == final["ticketId"], final)
    return [
        dict(
            requestId=r["requestId"],
            paymentId=pay["body"]["paymentId"],
            orderId=o["id"],
            kind=kind,
            proof=proof,
            naturalRetry=retry,
            manualReplayStartNs=manual_start,
            originalConfirmationSource=source,
            channel=channel,
            ticketId=final["ticketId"],
        )
    ]


async def event_recovery(exp):
    """分别证明首投丢失、Broker 已存储但状态未写回、已发布而 MQ 履约受阻。"""
    from bt_drive import configure_target, checked

    names = ("block-issue",) if exp.t["case"] == "issue-recovery" else ("skip-outbox", "lose-outbox-ack", "block-issue")
    samples = []
    for i, action in enumerate(names):
        r = row(exp, i)
        original = await prepare_order(exp.d, r, exp.session, False)
        oid = int(original["id"])
        await configure_target(exp.d, action, [r["requestId"]])
        pay = await exp.pay(r, oid)
        check(pay["status"] == 200 and pay["body"].get("paymentId"), pay)
        statement = f"""SELECT JSON_OBJECT('eventId',x.event_id,'publishedAt',x.published_at,
          'nextAt',x.next_publish_at,'paidAt',x.paid_at,'status',o.status,'ticketId',o.ticket_id)
          FROM ticket_payment_outbox x JOIN ticket_order o ON o.id=x.order_id WHERE o.id={oid}"""
        proof = None
        deadline = time.monotonic() + (10 if action == "block-issue" else 4)
        while time.monotonic() < deadline:
            raw = await exp.stores.sql(statement)
            seen = json.loads(raw) if raw else {}
            if seen.get("eventId") and ((action == "block-issue") == (seen["publishedAt"] is not None)):
                proof = dict(seen, observedNs=time.time_ns())
                break
            await asyncio.sleep(0.05)
        check(proof, ("未在自然恢复前取到原单和 Outbox", action, oid))
        if action != "lose-outbox-ack":
            check(proof["ticketId"] is None and proof["status"] == "PAID_PENDING_ISSUE", proof)
        ticket = await state(exp, r, "ISSUED", seconds=60)
        if action != "block-issue":
            await natural_retry(exp.out.parent, "PAYMENT_CONFIRMED", proof["eventId"])
        final = json.loads(await exp.stores.sql(statement))
        deadline = time.monotonic() + 5
        while final["publishedAt"] is None and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
            final = json.loads(await exp.stores.sql(statement))
        check(final["publishedAt"] is not None and final["nextAt"] is None, final)
        if action == "skip-outbox":
            await checked(exp.d, "POST", "/internal/eval/replay",
                          {"kind": "PAYMENT_CONFIRMED", "businessId": proof["eventId"]})
        samples.append(dict(action=action, requestId=r["requestId"], paymentId=pay["body"]["paymentId"],
                            orderId=oid, ticketId=ticket["ticketId"], proof=proof, final=final))
    return samples


def fixture_wire(raw, paid, close, hold, callback=(), lookup=()):
    tmp = raw / "fixture-wire.tmp"
    tmp.write_text(
        json.dumps(
            dict(
                paidAttempts=[r["attemptId"] for r in paid],
                closeAttempts=[r["attemptId"] for r in close],
                holdRecovery=hold,
                holdLookupPayments=list(lookup),
                holdCallbackAttempts=[r["attemptId"] for r in callback],
            )
        )
    )
    tmp.replace(raw / "fixture-wire.json")


async def mock_outage(exp, raw, whole):
    from bt_drive import window
    from bt_score_payment import unknown_receipt

    d = exp.d
    n = 100 if whole else 1
    paid = [row(exp, i) for i in range(n)]
    close = [row(exp, 100 + i) for i in range(n)]
    new = [row(exp, 200 + i) for i in range(1500 if whole else 12)]
    helpers = [row(exp, 1800 + i) for i in range(300 if whole else 8)]
    healthy = [] if whole else [row(exp, 1799)]
    all_rows = helpers + new + paid + healthy + close
    for pos in range(0, len(all_rows), 48):
        part = all_rows[pos : pos + 48]
        orders = await asyncio.gather(*(prepare_order(d, r, exp.session, False) for r in part))
        for r, o in zip(part, orders):
            r.update(expectedOrderId=o["id"], expectedPaymentDeadline=o["paymentDeadline"])
    fixture_wire(raw, paid + healthy, close, True)

    async def click(r, act="prepare-attempt"):
        return await d.call(
            r,
            act,
            "POST",
            f"/api/orders/{r['expectedOrderId']}/payments",
            {"attemptId": r["attemptId"]},
            lane="fixture",
        )

    # 已有独立真实成功样本平衡准备阶段的窗口，保证目标付款实际到达，逐号检查拒绝或未知。
    old = [r for pair in zip(paid, close) for r in pair]
    for pos in range(0, len(old), 4):
        successful = await asyncio.gather(
            *(click(r, "healthy-callback") for r in helpers[pos // 4 * 6 : pos // 4 * 6 + 6])
        )
        check(all(r["status"] == 200 for r in successful), successful)
        replies = await asyncio.gather(*(click(r) for r in old[pos : pos + 4]))
        check(all(unknown_receipt(r, exp.t) for r in replies), replies)
    callback_payment = None
    if healthy:
        third = await click(healthy[0], "prepare-callback")
        check(unknown_receipt(third, exp.t), third)
        oid = int(healthy[0]["expectedOrderId"])
        callback_payment = await exp.stores.sql(
            f"SELECT payment_id FROM ticket_payment WHERE order_id={oid} AND possibly_sent=1")
        check(callback_payment, "缺少已登记过发送的回调测试原单")
    for r in close:
        cancel = await d.call(r, "request-close", "POST", f"/api/orders/{r['expectedOrderId']}/cancel")
        check(cancel["body"].get("status") == "CLOSE_VERIFYING", cancel)

    def ids(rows):
        return ",".join(str(int(r["expectedOrderId"])) for r in rows)

    platform_q = f"SELECT COUNT(*) FROM ticket_payment WHERE order_id IN ({ids(paid)}) AND transaction_id IS NULL AND possibly_sent=1"
    close_q = f"SELECT COUNT(*) FROM ticket_order WHERE id IN ({ids(close)}) AND status='CLOSE_VERIFYING'"
    paid_originals = await exp.stores.channel_payments(r["expectedOrderId"] for r in paid)
    check(len(paid_originals) == n and all(
        r["transaction_id"] and r["received_cents"] == 18000 for r in paid_originals
    ), paid_originals)
    check(await exp.stores.sql(platform_q) == str(n), platform_q)
    check(await exp.stores.sql(close_q) == str(n), close_q)
    begin = time.time_ns() + 1_000_000_000
    duration = 30 if whole else 3
    end = begin + duration * 10**9
    for r in paid + close + new:
        deadline = dt.datetime.fromisoformat(r["expectedPaymentDeadline"].replace("Z", "+00:00")).timestamp()
        check(deadline > end / 10**9 + 120, ("定向原单未覆盖解除后120秒观察窗", r["requestId"], deadline))
    write_json(exp.out / "run.json", dict(epochNs=begin, stopNs=end, sessionId=exp.session, httpTimeoutsMs=d.timeouts))
    write_json(
        exp.out / "outage-roster.json",
        dict(
            paid=paid,
            close=close,
            new=new,
            healthy=healthy,
            helpers=helpers,
            amountCents=18000,
            verifiedNs=time.time_ns(),
        ),
    )
    window(raw, "mock-all" if whole else "mock-pay", begin, end)
    exp.observe_payment_window(end)
    await until(begin + 20_000_000)
    if not whole:
        # 最少 8 笔线端超时后，本地会拒绝新付款。保留正常回调样本与两个原单的核实。
        await asyncio.gather(*(click(r, "trip-breaker") for r in new[:10]))
    fixture_wire(
        raw,
        paid,
        close,
        False,
        callback=() if whole else paid,
        lookup=[callback_payment] if callback_payment else [],
    )

    async def refresh():
        for index, r in enumerate(old):
            await until(begin + index * 100_000_000)
            for i in range(2):
                await get(exp, r, f"refresh-{i}")

    refresher = asyncio.create_task(refresh())
    sends = []
    traffic = new if whole else new[10:]
    with (exp.out / "plan.jsonl").open("x") as plans:
        for i, r in enumerate(traffic):
            when = begin + i * 20_000_000 if whole else time.time_ns()
            r.update(
                action="payment", actionId=f"outage-pay-{i}", phase="formal", offsetUs=(when - begin) // 1000
            )
            log(plans, r)
            await until(when)
            sends.append(
                asyncio.create_task(
                    d.call(
                        r,
                        "payment",
                        "POST",
                        f"/api/orders/{r['expectedOrderId']}/payments",
                        {"attemptId": r["attemptId"]},
                        lane="payment",
                        primary=True,
                        planned=when,
                        stop=end,
                    )
                )
            )
    *receipts, _ = await asyncio.gather(*sends, refresher)
    if not whole:
        check(
            any(
                resp["status"] == 503 and resp["body"].get("attemptStatus") == "NOT_SENT" for resp in receipts
            ),
            "未独立观察到新付款被本地熔断",
        )
    await until(end)
    terminal = await asyncio.gather(
        *(state(exp, r, "ISSUED") for r in paid), *(state(exp, r, "CLOSED") for r in close)
    )
    for r in close:
        late = await click(r, "late-attempt")
        check(late["body"].get("orderStatus") == "CLOSED", late)
    extra = []
    if whole:
        # 检查 1500 个预登记新单各自的付款资格和原截止。未知结果只读取平台，不补发付款。
        for pos in range(0, len(traffic), 32):
            part = traffic[pos : pos + 32]
            answers = await asyncio.gather(*(get(exp, r, "post-outage-order") for r in part))
            for i, (r, answer) in enumerate(zip(part, answers)):
                order = answer["body"].get("order") or {}
                before = receipts[pos + i]["body"].get("attemptStatus")
                expected = "AWAITING_PAYMENT" if before == "NOT_SENT" else "PAYMENT_VERIFYING"
                check(
                    before in ("NOT_SENT", "SENT_UNKNOWN")
                    and order.get("id") == r["expectedOrderId"]
                    and order.get("paymentDeadline") == r["expectedPaymentDeadline"]
                    and order.get("status") == expected
                    and not order.get("ticketId"),
                    (r["requestId"], before, answer),
                )
        traffic_originals = await exp.stores.channel_payments(r["expectedOrderId"] for r in traffic)
        check(not any(r["transaction_id"] for r in traffic_originals), "故障窗新单出现渠道收款")
    else:
        normal = await state(exp, healthy[0], "ISSUED")
        normal_source = await exp.stores.sql(
            f"SELECT confirmation_source FROM ticket_payment WHERE order_id={int(normal['id'])}"
        )
        check(normal_source == "NOTICE", ("正常回调未确认", normal_source))
        extra.append(
            dict(
                group="callback",
                requestId=healthy[0]["requestId"],
                orderId=normal["id"],
                ticketId=normal["ticketId"],
                source=normal_source,
            )
        )
        source_kind = await exp.stores.sql(
            f"SELECT confirmation_source FROM ticket_payment WHERE order_id={int(paid[0]['expectedOrderId'])}"
        )
        check(source_kind == "RECONCILE", ("原单没有经查单证实实收", source_kind))
    # 已收款的迟到回调使用同一实例固化的原通知和精确的渠道时钟值。
    from decimal import Decimal
    originals = {r["payment_id"] for r in paid_originals}
    snapshot = await exp.stores.mock_snapshot()
    source = [r["payload"] for r in snapshot["callbacks"] if r["payment_id"] in originals]
    check(len(source) == n, "渠道原通知数与固定已收组不符")
    for payload in source:
        statement = payload["statement"]
        payload = dict(payload, statement={k: str(v) if isinstance(v, Decimal) else v
                                           for k, v in statement.items()})
        replay = await d.control("POST", "/api/payment-notifications", payload)
        check(replay["status"] == 204, replay)
    fixture_wire(raw, paid, close, False)
    return extra + [
        dict(
            group=group,
            requestId=r["requestId"],
            orderId=o["id"],
            status=o["status"],
            ticketId=o.get("ticketId"),
        )
        for group, r, o in zip(["paid"] * n + ["close"] * n, paid + close, terminal)
    ]


async def run_case(exp, raw):
    case = exp.t["case"]
    result = dict(case=case, startedNs=time.time_ns(), samples=[], issues=[], passed=False)
    try:
        if exp.t["batch"] == "bt-001":
            from bt_directed_identity import run_identity

            samples = await run_identity(exp, raw, case)
        elif case == "read-calibration":
            samples = await read_calibration(exp)
        elif case == "last-return":
            samples = await last_return(exp)
        elif case in ("issue-recovery", "outbox-recovery") and exp.t.get("paymentContract") == "outbox-v1":
            samples = await event_recovery(exp)
        elif case in ("notice-recovery", "issue-recovery"):
            samples = await message_recovery(exp, case)
        elif case in ("mock-outage", "payment-recovery"):
            samples = await mock_outage(exp, raw, case == "mock-outage")
        else:
            raise ValueError(case)
        result.update(samples=samples, passed=True)
    except Exception as exc:
        result["issues"].append(repr(exc))
        raise
    finally:
        result["endedNs"] = time.time_ns()
        write_json(exp.out / "case.json", result)
        if not (exp.out / "run.json").exists():
            write_json(
                exp.out / "run.json",
                dict(epochNs=result["startedNs"], stopNs=result["endedNs"], sessionId=exp.session,
                     httpTimeoutsMs=exp.d.timeouts),
            )
        (exp.out / "plan.jsonl").touch(exist_ok=True)
