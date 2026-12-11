"""实验夹具对独立数据库/Redis 的读取。所有写入限于本场新库及真实业务 API。"""

import asyncio
import datetime as dt
from itertools import count
import json
import os
import time
from time import monotonic
import uuid
import bt_mock
from bt_plan import ORGANIZER, accounts, identifier


GATE_PREPARE_INFLIGHT = 64
GATE_PREPARE_PER_SECOND = 90


class GatePurchasePacer:
    """在每次真实购票起发前等候，慢调用和重投都不累积可突发额度。"""

    def __init__(self):
        self.send_lock = asyncio.Lock()
        self.next_send = 0

    async def before_send(self):
        async with self.send_lock:
            while (delay := self.next_send - monotonic()) > 0:
                await asyncio.sleep(delay)
            self.next_send = monotonic() + 1 / GATE_PREPARE_PER_SECOND


async def prepare_gate_orders(rows, prepare):
    """有空位即处理下一笔。任一原单失败时取消并回收同批尚未完成的任务。"""
    remaining = iter(rows)
    pacer = GatePurchasePacer()

    async def fill_slot():
        for row in remaining:
            await prepare(row, purchase_pace=pacer.before_send)

    tasks = [asyncio.create_task(fill_slot()) for _ in range(min(len(rows), GATE_PREPARE_INFLIGHT))]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


class Stores:
    def __init__(self):
        project = os.environ["BT_PROJECT"]
        if project in ("voucherx", "bethere") or not project.startswith("bt"):
            raise ValueError("实验需要独立的 bt Compose 项目")
        self.cmd = ["docker", "compose", "-p", project, "--env-file", os.environ["BT_ENV_FILE"]]
        for p in os.environ["BT_COMPOSE_FILE"].split(os.pathsep):
            self.cmd.extend(["-f", p])

    async def exec(self, service, cmd, data=None):
        proc = await asyncio.create_subprocess_exec(
            *self.cmd,
            "exec",
            "-T",
            service,
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await proc.communicate(data.encode() if data else None)
        except asyncio.CancelledError:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.communicate()
            raise
        if proc.returncode:
            raise RuntimeError(f"{service} 查询失败: {err.decode(errors='replace')[:500]}")
        return out.decode().strip()

    async def sql(self, sql, service="mysql"):
        return await self.exec(
            service,
            [
                "sh",
                "-ec",
                'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --batch --raw --skip-column-names -u "$MYSQL_USER" "$MYSQL_DATABASE"',
            ],
            sql,
        )

    async def mock_status(self):
        """每次读取时核验该次部署的启动身份。"""
        return await asyncio.to_thread(bt_mock.request, "status")

    async def mock_snapshot(self):
        """定向验收在单次读取中核对原渠道账和通知。"""
        raw = await asyncio.to_thread(bt_mock.request, "snapshot", timeout=30)
        return bt_mock.ledger(raw)

    async def channel_payments(self, order_ids):
        wanted = set(map(int, order_ids))
        snapshot = await self.mock_snapshot()
        return [r for r in snapshot["channel"] if r["order_id"] in wanted]

    async def seed(self, t):
        # 同场只允许空库。账号预置不更改任何业务事实。
        if (
            await self.sql(
                "SELECT (SELECT COUNT(*) FROM ticket_session)+(SELECT COUNT(*) FROM organizer)+(SELECT COUNT(*) FROM audience_account)"
            )
            != "0"
        ):
            raise ValueError("本场平台库已有夹具")
        channel = await self.mock_status()
        if channel["payments"] or channel["attempts"] or channel["sends"]:
            raise ValueError("本场独立渠道账本已有事实")
        await self.sql(f"INSERT INTO organizer VALUES ({ORGANIZER},'BeThere eval')")
        ids = accounts(t)
        for pos in range(0, len(ids), 2000):
            values = ",".join(f"({i},'bt-{i}')" for i in ids[pos : pos + 2000])
            await self.sql("INSERT INTO audience_account VALUES " + values)

    async def witness(self, row, session, version, redis=False):
        rid = str(uuid.UUID(row["requestId"]))
        i = int(row["accountId"])
        q = f"UUID_TO_BIN('{rid}')"
        statement = f"""SELECT JSON_OBJECT('outcomes',COUNT(*),'status',MAX(status),'lockDecidedAt',MAX(lock_decided_at),
        'orders',COUNT(CASE WHEN status NOT IN ('LOCK_FAILED','REQUEST_CLOSED') THEN 1 END),
        'tickets',(SELECT COUNT(*) FROM electronic_ticket t JOIN ticket_order o ON t.order_id=o.id WHERE o.purchase_request_id={q}),
        'dbTime', UNIX_TIMESTAMP(NOW(6))) FROM ticket_order WHERE purchase_request_id={q}"""
        receipt = dict(
            requestId=rid,
            accountId=i,
            phase=row["phase"],
            action=row["action"],
            sessionId=session,
            startedNs=time.time_ns(),
        )
        if redis:
            base = f"bethere:session:{int(session)}:{int(version)}"
            script = """local tm=redis.call('TIME'); local function h(k,f) return redis.call('HGET',k,f) or '' end
            local run=string.match(redis.call('INFO','server'),'run_id:([0-9a-f]+)')
            return cjson.encode({owner=h(KEYS[1]..':holders',ARGV[1]),originalArrival=h(KEYS[1]..':arrivals',ARGV[2]),
            active=h('bethere:active-purchases:'..run,ARGV[2]),quota=h(KEYS[1],'quota'),version=ARGV[3],
            redisTime=tm[1]..'.'..string.format('%06d',tonumber(tm[2])),
            dueMs=redis.call('ZSCORE',KEYS[1]..':due',ARGV[1]..':'..ARGV[2]) or ''})"""
            receipt["redis"] = json.loads(
                await self.exec(
                    "redis", ["redis-cli", "--raw", "EVAL", script, "1", base, str(i), rid, str(version)]
                )
            )
        receipt["db"] = json.loads(await self.sql(statement))
        receipt["observedNs"] = time.time_ns()
        return receipt

    async def missing_decisions(self, originals):
        """读回确切的原号，确保阶段基线已包含所有明确受理的裁决。"""
        pending = []
        for pos in range(0, len(originals), 1024):
            chunk = originals[pos:pos + 1024]
            values = ",".join(f"UUID_TO_BIN('{uuid.UUID(rid)}')" for rid in chunk)
            found = set((await self.sql("SELECT BIN_TO_UUID(purchase_request_id) FROM ticket_order "
                                        f"WHERE purchase_request_id IN ({values}) AND lock_decided_at IS NOT NULL")).splitlines())
            pending.extend(rid for rid in chunk if rid not in found)
        return pending


async def wait_for_admission(d, session):
    """只读等待已发布场次的 Redis 绑定和 JVM 已解除暂停的有效样本。"""
    stores = Stores()
    inspect = """
        local run = string.match(redis.call('INFO','server'), 'run_id:([0-9a-f]+)')
        local version = redis.call('GET', KEYS[1]..':current')
        local meta = KEYS[1]..':'..(version or '')
        local ledger = 'bethere:reservation-ledger:'..run
        return cjson.encode({version=version, server=redis.call('HGET',meta,'server'),
          state=redis.call('HGET',meta,'state'), quota=redis.call('HGET',meta,'quota'), run=run,
          rate=redis.call('HGET',ledger,'rate'), round=redis.call('HGET',ledger,'rate-round')})
    """
    end = time.monotonic() + 25
    witness = {}
    with (d.out / "session-readiness.jsonl").open("a", encoding="utf-8") as stream:
        while time.monotonic() < end:
            actual = json.loads(
                await stores.exec(
                    "redis", ["redis-cli", "--raw", "EVAL", inspect, "1", f"bethere:session:{session}"]
                )
            )
            response = await d.control("GET", "/actuator/evalsample")
            meters = (
                {
                    m["name"]: m["value"]
                    for m in response["body"]
                    if isinstance(m, dict) and m.get("name", "").startswith("bethere.admission.")
                }
                if response["status"] == 200
                else {}
            )
            expected = await stores.sql(
                f"SELECT CONCAT(entry_state,':',reservation_version,':',COALESCE(redis_server_id,'')) FROM ticket_session WHERE id={int(session)}"
            )
            witness = dict(
                atNs=time.time_ns(), sessionId=session, main=expected, redis=actual, admission=meters
            )
            stream.write(json.dumps(witness) + "\n")
            if (
                actual.get("state") == "ENABLED"
                and actual.get("server") == actual.get("run")
                and expected == f"OPEN:{actual['version']}:{actual['run']}"
                and int(actual.get("quota") or 0) > 0
                and int(actual.get("rate") or 0) > 0
                and meters.get("bethere.admission.rate") == int(actual["rate"])
                and meters.get("bethere.admission.round") == int(actual.get("round") or 0)
                and meters.get("bethere.admission.paused") == 0
                and 0 <= meters.get("bethere.admission.sample.age.seconds", float("inf")) < 5
            ):
                return
            await asyncio.sleep(0.25)
    raise TimeoutError(f"场次未完成开放、Redis 放行或 JVM 准入恢复: {witness}")


async def publish(d, t, label, qty, buckets):
    now = dt.datetime.now(dt.timezone.utc)

    def window(hours):
        return dict(
            start=(now - dt.timedelta(minutes=5)).isoformat(),
            end=(now + dt.timedelta(hours=hours)).isoformat(),
        )

    body = dict(
        publishRequestNo=identifier(t["seed"], ORGANIZER, label),
        name=f"BeThere {t['batch']} {label}",
        priceCents=18000,
        totalQuantity=qty,
        saleWindow=window(4),
        admissionWindow=window(5),
    )
    if buckets is not None:
        body["bucketCount"] = buckets
    r = await d.control("POST", "/api/organizer/sessions", body)
    if r["status"] not in (200, 201):
        raise RuntimeError(f"发布 {label} 失败 {r['body']}")
    session = int(r["body"]["sessionId"])
    await wait_for_admission(d, session)
    return session


async def prepare_order(d, row, session, issue, *, purchase_pace=None):
    r = dict(row, phase="fixture")
    rid = r["requestId"]
    extra = {"record_cancelled": True} if purchase_pace else {}
    purchase = dict(extra, before_send=purchase_pace) if purchase_pace else {}
    for seq in range(120):
        resp = await d.call(
            r, f"prepare-post-{seq}", "POST", f"/api/sessions/{session}/purchase-requests",
            {"requestId": rid}, **purchase,
        )
        if resp["status"] in (200, 202):
            break
        if resp["status"] not in (503, 409):
            raise ValueError((rid, resp["body"]))
        await asyncio.sleep(0.25)
    else:
        raise TimeoutError(f"夹具未受理 {rid}")
    paid = False
    # 售罄边缘的夹具可能经历 Broker 的普通重投，仍按原号观察。
    deadline = monotonic() + 120
    for seq in count():
        if monotonic() >= deadline:
            break
        await asyncio.sleep(0.25)
        resp = await d.call(r, f"prepare-get-{seq}", "GET", f"/api/purchase-requests/{rid}", **extra)
        order = resp["body"].get("order") or {}
        if resp["status"] == 200 and order.get("purchaseRequestId") == rid:
            state = order["status"]
            if state == "AWAITING_PAYMENT" and not paid:
                if not issue:
                    return order
                pay = await d.call(
                    r,
                    "prepare-pay",
                    "POST",
                    f"/api/orders/{order['id']}/payments",
                    {"attemptId": r["attemptId"]},
                    **extra,
                )
                if pay["status"] != 200:
                    raise ValueError((rid, pay["body"]))
                paid = True
            if state == "ISSUED" and issue:
                return order
    raise TimeoutError(f"夹具未就绪 {rid}")


async def payment_states(stores, condition):
    """单语句一致读平台库，保留原号、尝试、资格期限以及实际裁决时刻。"""
    statement = f"""SELECT JSON_OBJECT(
        'requestId',BIN_TO_UUID(o.purchase_request_id),'orderId',o.id,'status',o.status,
        'paymentId',p.payment_id,'attemptId',CONVERT(p.current_attempt USING utf8mb4),'attemptStatus',a.status,
        'paymentDeadlineNs',CAST(o.payment_deadline*1000000000 AS UNSIGNED),
        'returnedNs',CAST(o.returned_at*1000000000 AS UNSIGNED),'ticketId',o.ticket_id,
        'issuedNs',CAST(t.issued_at*1000000000 AS UNSIGNED),
        'refundedNs',CAST(f.refunded_at*1000000000 AS UNSIGNED),
        'dbReadNs',CAST(UNIX_TIMESTAMP(NOW(6))*1000000000 AS UNSIGNED))
        FROM ticket_order o LEFT JOIN ticket_payment p ON p.order_id=o.id
        LEFT JOIN ticket_payment_attempt a ON a.payment_id=p.payment_id AND a.attempt_id=p.current_attempt
        LEFT JOIN electronic_ticket t ON t.order_id=o.id LEFT JOIN ticket_refund f ON f.order_id=o.id
        WHERE ({condition}) AND o.status NOT IN ('LOCK_FAILED','REQUEST_CLOSED') ORDER BY o.id"""
    return [json.loads(line) for line in (await stores.sql(statement)).splitlines()]


async def payment_window(stores, out, scheduled):
    from bt_drive_http import until
    from bt_plan import write_json

    await until(scheduled)
    start = time.time_ns()
    originals = await payment_states(stores, "o.status IN ('PAYMENT_VERIFYING','CLOSE_VERIFYING')")
    write_json(
        out / "payment-recovery-window.json",
        dict(
            scheduledNs=scheduled, queryStartedNs=start, queryFinishedNs=time.time_ns(), originals=originals
        ),
    )
    return originals


async def finish_payment_drain(stores, out, original):
    from bt_plan import write_json

    start = time.time_ns()
    grace = 60_000_000_000
    cutoff = max((r["paymentDeadlineNs"] + grace for r in original), default=None)
    rows, overdue = [], []
    if original:
        ids = ",".join(str(int(r["orderId"])) for r in original)
        selection = f"o.id IN ({ids})"
        active = "o.status NOT IN ('CLOSED','ISSUED','CHECKED_IN','REFUNDED')"
        while time.time_ns() < cutoff:
            if await stores.sql(f"SELECT COUNT(*) FROM ticket_order o WHERE {selection} AND {active}") == "0":
                break
            await asyncio.sleep(min(1, max(0, (cutoff - time.time_ns()) / 1e9)))
        rows = await payment_states(stores, selection)
        by_id = {r["requestId"]: r for r in rows}
        for before in original:
            rid = before["requestId"]
            final = by_id.get(rid, {})
            field = {
                "CLOSED": "returnedNs",
                "REFUNDED": "refundedNs",
                "ISSUED": "issuedNs",
                "CHECKED_IN": "issuedNs",
            }.get(final.get("status"))
            decided = final.get(field)
            if not decided or decided > before["paymentDeadlineNs"] + grace:
                overdue.append(rid)
    write_json(
        out / "payment-final-drain.json",
        dict(
            startedNs=start,
            finishedNs=time.time_ns(),
            latestDeadlineGraceNs=cutoff,
            originals=rows,
            overdueOriginals=overdue,
        ),
    )
