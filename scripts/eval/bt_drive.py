#!/usr/bin/env python3
"""根据冻结场次驱动独立 BeThere 部署，原始计划、回执及故障取证可独立复算。"""

import argparse
import asyncio
import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
import resource
import time
from bt_drive_http import Client, log, until
from bt_fixture import (
    Stores, finish_payment_drain, payment_window, prepare_gate_orders, prepare_order, publish, wait_for_admission,
)
from bt_plan import (
    FAST_RUN_PROFILE, GATE_FIXTURE_QUANTITY, PAYMENT_TIMEOUT_KEY, arrivals, fast_gate_fixtures, http_timeouts,
    issue_observation_seconds, make_row, outbox_trial, trial_config, write_json,
)

NS = 10**9
FOLLOW_SLOTS = 512


async def configure_target(d, action, ids):
    resp = await d.control("POST", "/internal/eval/targets", {"action": action, "ids": ids})
    if resp["status"] not in (200, 204):
        raise ValueError((action, resp))


async def checked(d, method, path, body=None):
    resp = await d.control(method, path, body)
    if not 200 <= resp["status"] < 300:
        raise ValueError((path, resp))
    return resp["body"]


def window(raw, kind, start, end):
    tmp = raw / "wire-window.tmp"
    tmp.write_text(json.dumps(dict(kind=kind, startNs=start, endNs=end)))
    tmp.replace(raw / "wire-window.json")


async def observed_wire_release(path, offset, kind):
    with path.open("rb") as stream:
        stream.seek(offset)
        end = time.monotonic() + 10
        while time.monotonic() < end:
            while True:
                start = stream.tell()
                line = stream.readline()
                if not line.endswith(b"\n"):
                    stream.seek(start)
                    break
                if b'"window-close"' in line:
                    event = json.loads(line)
                    if event["event"] == "window-close" and event["kind"] == kind:
                        return int(event["ns"])
            await asyncio.sleep(0.02)
    raise TimeoutError(f"未收到代理真实解除回执 {kind}")


async def inventory(stores, session, fixture):
    check = await stores.sql(
        f"SELECT COUNT(*),SUM(remaining_quantity),MIN(s.defaulted_buckets),MIN(s.reservation_version) "
        f"FROM inventory_bucket b JOIN ticket_session s ON s.id=b.session_id WHERE b.session_id={session}"
    )
    buckets, qty, defaulted, version = map(int, check.split())
    if (buckets, qty, bool(defaulted)) != (fixture["buckets"], fixture["quantity"], fixture["omitBuckets"]):
        raise ValueError(f"场次 {session} 初始库存不符 {check}")
    return dict(buckets=buckets, quantity=qty, defaultedBuckets=bool(defaulted), version=version)


async def fixtures(d, stores, t, rows):
    prep = [r for r in rows if r["action"] in ("gate", "pending-get", "issued-get", "payment")]
    gate_rows = [r for r in prep if r["action"] == "gate"]
    fast_gate = fast_gate_fixtures(t)
    if fast_gate and len(gate_rows) > GATE_FIXTURE_QUANTITY:
        raise ValueError("冻结验票到达数超过背景专场夹具库存")
    await stores.seed(t)
    f = t["fixtures"]
    capacity = t.get("capacity")
    hot = await publish(d, t, "hot", f["quantity"], None if f["omitBuckets"] else f["buckets"])
    hot_inventory = await inventory(stores, hot, f)
    warm_session = hot
    final_group = t.get("final", {}).get("group")
    warm_fixture = f
    if capacity and capacity["stage"] != "reference" and final_group not in (5, 6):
        # 预热场显式提交桶数，正式场才按对照设计验证生产默认值。
        if final_group == 4:
            warm_fixture = dict(f, omitBuckets=False)
        warm_session = await publish(d, t, "warmup", f["quantity"], f["buckets"])
        if warm_session == hot:
            raise ValueError("容量场预热与正式场次的数据库 ID 重合")
    gate_quantity = GATE_FIXTURE_QUANTITY if fast_gate else max(128, len(gate_rows))
    bg = await publish(d, t, "gate", gate_quantity, 128) if gate_rows else None
    gate_inventory = None
    if fast_gate and bg is not None:
        if bg in (hot, warm_session):
            raise ValueError("验票夹具占用了购票场次库存")
        gate_inventory = await inventory(stores, bg, dict(buckets=128, quantity=gate_quantity, omitBuckets=False))
    # 先出票，待支付原单最后准备。准入前按各自实际截止复核。
    prep.sort(key=lambda r: r["action"] in ("payment", "pending-get"))
    by_id = {}

    async def one(r, *, purchase_pace=None):
        s = bg if r["action"] == "gate" else hot
        options = {"purchase_pace": purchase_pace} if purchase_pace else {}
        o = await prepare_order(d, r, s, r["action"] in ("gate", "issued-get"), **options)
        if purchase_pace and r["action"] == "gate" and not o.get("ticketId"):
            raise ValueError(f"背景验票原单未获取已出票 ID {r['requestId']}")
        bind = dict(
            expectedOrderId=o["id"],
            expectedPaymentDeadline=o["paymentDeadline"],
            expectedTicketId=o["ticketId"],
            expectedSessionId=s,
        )
        r.update(bind)
        by_id[r["requestId"]] = bind

    if fast_gate and gate_rows:
        await prepare_gate_orders(gate_rows, one)
        prep = [r for r in prep if r["action"] != "gate"]
    if final_group == 6:
        await prepare_gate_orders(prep, one)
        prep = []
    for pos in range(0, len(prep), 32):
        await asyncio.gather(*(one(r) for r in prep[pos : pos + 32]))
    for r in rows:
        if r["action"] == "recovery":
            r.update(by_id[r["requestId"]])
    receipt = dict(sessionId=hot, gateSessionId=bg, **hot_inventory)
    if gate_inventory is not None:
        receipt.update(gateInventory=gate_inventory, preparedGateTickets=len(gate_rows))
    if capacity:
        if bg in (hot, warm_session):
            raise ValueError("验票夹具占用了容量场购票库存")
        for session in dict.fromkeys((hot, warm_session)):
            await wait_for_admission(d, session)
        expected_hot = dict(f, quantity=f["quantity"] - len(by_id)) if final_group == 6 else f
        confirmed_hot = await inventory(stores, hot, expected_hot)
        if final_group == 6:
            receipt.update(preparedPaymentOrders=len(by_id), initialQuantity=hot_inventory["quantity"])
        warm_inventory = confirmed_hot if warm_session == hot else await inventory(stores, warm_session, warm_fixture)
        receipt.update(
            confirmed_hot,
            warmupSessionId=warm_session,
            warmupInventory=warm_inventory,
            verifiedNs=time.time_ns(),
        )
    write_json(d.out / "fixtures.json", receipt)
    return hot, receipt["version"], warm_session


def mark_readiness(timing, key):
    timing[key] = dict(atNs=time.time_ns(), monotonicNs=time.monotonic_ns())
    return timing[key]["atNs"]


async def measured_fixtures(d, stores, t, rows, timing):
    mark_readiness(timing, "started")
    try:
        result = await fixtures(d, stores, t, rows)
    except BaseException as exc:
        timing["error"] = repr(exc)
        raise
    finally:
        mark_readiness(timing, "finished")
    return result


async def issue_commit_window(stores, last_send, seconds=60):
    """按付款实际起发和到账中较晚者计算出票观察截止，渠道晚到账延长窗口。"""
    strict = seconds != 60
    while True:
        read_started = time.time_ns() if strict else None
        value = (await stores.mock_status())["lastPaidAt"]
        last_paid = int(Decimal(value) * NS)
        deadline = max(last_send, last_paid) + seconds * NS
        observed = time.time_ns()
        if observed >= deadline and (not strict or read_started >= deadline):
            receipt = dict(
                lastPaymentSentNs=last_send, lastChannelPaidNs=last_paid,
                deadlineNs=deadline, observedNs=observed,
            )
            if strict:
                receipt.update(channelReadStartedNs=read_started, channelReadFinishedNs=observed)
            return receipt
        await until(deadline)


class Experiment:
    def __init__(self, d, stores, t, session, version, out, *, warm_session=None, evidence=None):
        self.d, self.stores, self.t, self.session, self.version, self.out = (
            d,
            stores,
            t,
            session,
            version,
            out,
        )
        self.following = {}
        self.unresolved = set()
        self.failures = []
        self.payments = {}
        self.latest_payment_sent_ns = 0
        self.last_payment = 0
        self.recovery_end = 0
        self.stop = 0
        self.deadline = 0
        self.warm_session = warm_session if warm_session is not None else session
        self.evidence = evidence
        self.witness = (out / "witness.jsonl").open("x") if evidence is None else None
        self.outcomes = (out / "outcomes.jsonl").open("x") if evidence is None else None
        self.pending = set()
        self.late = []
        self.warmup_accepted = []
        self.payment_window_task = None

    def observe_payment_window(self, planned_release_ns):
        # 在发流前记下代理日志位置，按线端实际解除时间计算 120 秒。
        path = self.out.parent / "proxy.jsonl"
        offset = path.stat().st_size

        async def observe():
            await until(planned_release_ns)
            close = await observed_wire_release(path, offset, self.t["fault"]["kind"])
            self.recovery_end = close + 120 * NS
            return await payment_window(self.stores, self.out, self.recovery_end)

        self.payment_window_task = asyncio.create_task(observe())

    async def settle_payments(self):
        if self.payment_window_task:
            await finish_payment_drain(self.stores, self.out, await self.payment_window_task)
            self.payment_window_task = None

    def spawn(self, coro):
        task = asyncio.create_task(coro)
        self.pending.add(task)

        def done(task):
            self.pending.discard(task)
            if not task.cancelled() and task.exception():
                self.failures.append(repr(task.exception()))

        task.add_done_callback(done)

    async def close_tasks(self):
        while self.pending:
            await asyncio.gather(*list(self.pending), return_exceptions=True)

    def result(self, r, status, resp=None):
        row = dict(
            requestId=r["requestId"],
            phase=r["phase"],
            outcome=status,
            atNs=time.time_ns(),
            progress=(resp or {}).get("progress"),
        )
        if self.evidence is None:
            log(self.outcomes, row)
        else:
            self.evidence.write("outcomes", row)
        if status == "unknown":
            self.unresolved.add(r["requestId"])

    def follow_once(self, row, pay, *, after_payment=False, received=None, payment_gate=None):
        rid = row["requestId"]
        if rid not in self.following:
            self.following[rid] = True
            self.spawn(
                self.follow(
                    row, pay, after_payment=after_payment, received=received, payment_gate=payment_gate
                )
            )

    async def follow(self, r, pay, *, after_payment=False, received=None, payment_gate=None):
        try:
            await self.poll(r, pay, after_payment=after_payment, received=received, payment_gate=payment_gate)
        finally:
            if self.evidence is not None:
                self.d.purchase_receipts.pop((r["accountId"], r["requestId"]), None)

    async def poll(self, r, pay, *, after_payment, received, payment_gate):
        flag = after_payment
        rid = r["requestId"]
        seq = 0
        previous = received if received is not None else time.time_ns()
        while True:
            deadline = max(self.deadline, self.last_payment + 60 * NS if flag else 0)
            if r["phase"] != "warmup" and (
                r["target"] or self.t["fault"]["kind"] not in ("none", "pause-lock")
            ):
                deadline = max(deadline, self.recovery_end)
            planned = previous + 250_000_000
            if planned > deadline:
                break
            seq += 1
            code = "ticket-poll" if flag else "poll"
            resp = await self.d.call(
                r, f"{code}-{seq}", "GET", f"/api/purchase-requests/{rid}", lane="follow", planned=planned
            )
            previous = resp["returnedNs"]
            body = resp["body"]
            if resp["status"] != 200 or body.get("requestId") != rid:
                continue
            p = body.get("progress")
            order = body.get("order") or {}
            if p == "AWAITING_PAYMENT" and not flag:
                if not pay:
                    self.result(r, "locked", body)
                    return
                if payment_gate is not None:
                    await payment_gate.wait()
                if self.t.get("capacity"):
                    payment = await self.pay(r, order["id"], planned=resp["returnedNs"])
                else:
                    payment = await self.pay(r, order["id"])
                if not self.t["load"]["pollAfterPayment"]:
                    self.result(r, "payment-request-finished", body)
                    return
                previous = payment["returnedNs"]
                flag = True
            elif p in ("FAILED", "CLOSED", "REFUNDED", "ISSUED", "CHECKED_IN"):
                if self.t["kind"] == "smoke" and p == "ISSUED":
                    await self.check_smoke_ticket(r, order)
                self.result(r, p, body)
                return
        self.result(r, "unknown")

    async def check_smoke_ticket(self, r, order):
        gate = await self.d.call(
            r,
            "gate",
            "POST",
            "/api/organizer/check-ins",
            dict(ticketId=order["ticketId"], requestNo=r["checkInNo"]),
        )
        if gate["body"].get("ticketId") != order["ticketId"]:
            raise ValueError(("smoke-gate", gate))
        verify = await self.d.call(
            r, "gate-lookup", "GET", "/api/organizer/check-ins?requestNo=" + r["checkInNo"]
        )
        if verify["body"] != gate["body"]:
            raise ValueError(("smoke-gate-replay", verify))

    async def wait_for_issue_commits(self):
        """派生付款均已结束。按最后一次实发与渠道最后实收留足观察期，迟到实收延长观察。"""
        seconds = issue_observation_seconds(self.t)
        last_send = self.latest_payment_sent_ns if seconds != 60 else max(
            (r["sentNs"] for r in self.payments.values() if r.get("sentNs")), default=0
        )
        return await issue_commit_window(self.stores, last_send, seconds)

    async def pay(self, r, order, primary=False, planned=None, stop=None):
        act = "payment" if primary else "pay"
        resp = await self.d.call(
            r,
            act,
            "POST",
            f"/api/orders/{order}/payments",
            {"attemptId": r["attemptId"]},
            lane="payment",
            planned=planned,
            primary=primary,
            stop=stop,
        )
        if self.evidence is None:
            self.payments[r["requestId"]] = resp
        if resp.get("sentNs"):
            self.latest_payment_sent_ns = max(self.latest_payment_sent_ns, resp["sentNs"])
        return resp

    async def step(self, r, planned, stop):
        act = r["action"]
        batch = self.t["batch"]
        rid = r["requestId"]
        if act == "gate":
            await self.d.call(
                r,
                act,
                "POST",
                "/api/organizer/check-ins",
                dict(ticketId=r["expectedTicketId"], requestNo=r["checkInNo"]),
                primary=True,
                planned=planned,
                stop=stop,
            )
            return
        if act == "pending-get":
            await self.d.call(
                r,
                act,
                "GET",
                f"/api/purchase-requests/{rid}",
                lane="historical",
                primary=True,
                planned=planned,
                stop=stop,
            )
            return
        if act == "payment":
            resp = await self.pay(r, r["expectedOrderId"], True, planned, stop)
            if not resp.get("omitted") and self.t.get("final", {}).get("group") != 6:
                self.follow_once(r, False, after_payment=True, received=resp["returnedNs"])
            return
        if act == "recovery":
            # 原号 GET 不与常规轮询竞争；恢复检查读取真实持久尝试，未知结果仅观察。
            receipt = self.payments.get(rid, {})
            state = receipt.get("body", {}).get("attemptStatus")
            first = await self.d.call(
                r,
                act,
                "GET",
                f"/api/purchase-requests/{rid}",
                primary=True,
                planned=planned,
                stop=stop,
                lane="recovery",
            )
            if first["body"].get("progress") == "AWAITING_PAYMENT" and state not in ("NOT_SENT", "DECLINED"):
                # 仅根据该原单上已提交的尝试状态决定能否再发，不从超时推断渠道未收到。
                state = await self.stores.sql(
                    f"SELECT a.status FROM ticket_payment p JOIN ticket_payment_attempt a ON a.payment_id=p.payment_id WHERE p.order_id={int(r['expectedOrderId'])} AND a.attempt_id='{r['attemptId']}'"
                )
            if first["body"].get("progress") == "AWAITING_PAYMENT" and state in ("NOT_SENT", "DECLINED"):
                from bt_plan import identifier

                attempt = (
                    r["attemptId"]
                    if state == "NOT_SENT"
                    else identifier(self.t["seed"], r["accountId"], "second")
                )
                await self.d.call(
                    dict(r, attemptId=attempt, recoveryReason=state),
                    "restore-pay",
                    "POST",
                    f"/api/orders/{r['expectedOrderId']}/payments",
                    {"attemptId": attempt},
                    lane="recovery",
                )
            return
        session = self.warm_session if r["phase"] == "warmup" else self.session
        resp = await self.d.call(
            r,
            act,
            "POST",
            f"/api/sessions/{session}/purchase-requests",
            {"requestId": rid},
            primary=True,
            planned=planned,
            stop=stop,
        )
        if batch == "bt-005" and r["target"]:
            if self.t["kind"] != "prerun":
                await self.observe_target(r, resp)
            self.follow_once(r, False)
            return
        if resp["status"] not in (200, 202) or resp["body"].get("requestId") != rid:
            if not resp.get("omitted") and (not resp["status"] or resp["body"].get("code") == "OUTCOME_UNKNOWN"):
                # 送出过的未知请求继续按原号只读观察。仅购票业务原定付款时才付款。
                if batch == "bt-004" and self.t["kind"] != "smoke":
                    self.late.append(r)
                else:
                    self.follow_once(r, batch in ("bt-002", "bt-003") or self.t["kind"] == "smoke",
                                     received=resp["returnedNs"])
            return
        if batch == "bt-004" and self.t["kind"] != "smoke":
            self.late.append(r)
            if r["phase"] == "warmup":
                self.warmup_accepted.append(rid)
            return
        pay = (
            batch in ("bt-002", "bt-003")
            or batch == "bt-001"
            and r["target"]
            or batch in ("bt-006", "bt-007", "bt-008")
            and (r["target"] is False and r["accountId"] % 175 == 0)
            or self.t["kind"] == "smoke"
        )
        if r["target"] and self.t["kind"] != "prerun" and batch in ("bt-001", "bt-006"):
            gate = asyncio.Event()
            self.follow_once(r, pay, received=resp["returnedNs"], payment_gate=gate)
            try:
                await self.observe_target(r, resp)
            finally:
                gate.set()
        else:
            self.follow_once(r, pay, received=resp["returnedNs"])

    async def observe_target(self, r, resp):
        b = self.t["batch"]
        if b == "bt-001" and resp["status"] != 202:
            return
        w = await self.stores.witness(r, self.session, self.version, redis=b == "bt-005")
        log(self.witness, w)
        if b == "bt-005":
            await self.d.call(
                r, "fault-get", "GET", "/api/purchase-requests/" + r["requestId"], lane="witness"
            )
        if b == "bt-001" and w["db"]["outcomes"] == w["db"]["orders"] == w["db"]["tickets"] == 0:
            rid = r["requestId"]
            planned = time.time_ns()
            await asyncio.gather(
                *(
                    self.d.call(
                        r,
                        f"repeat-{n}",
                        "POST",
                        f"/api/sessions/{self.session}/purchase-requests",
                        {"requestId": rid},
                        planned=planned,
                        lane="repeat",
                        headers={"X-BeThere-Repeat": "1", "X-BeThere-Request-Id": rid},
                    )
                    for n in range(1, 9)
                )
            )
            await checked(self.d, "POST", "/internal/eval/release/" + rid)

    async def dispatch(self, rows, epoch, stop):
        for row in rows:
            when = epoch + row["offsetUs"] * 1000
            await until(when)
            self.spawn(self.step(row, when, stop))


async def execute(args):
    raw = args.out
    t = json.loads((raw / "trial.json").read_text())
    if t.get("capacity"):
        from bt_capacity_drive import run
        from bt_plan import validate_capacity_trial

        validate_capacity_trial(t)
        return await run(raw, t, args)
    expected = trial_config(t["batch"], t["trial"], t["kind"], t["case"],
                            three_quarter_purchase=t["load"].get("purchaseSampling") == "three-of-four-by-phase",
                            run_profile=t.get("runProfile"))
    if t.get("paymentContract") == "outbox-v1":
        expected = outbox_trial(expected, async_confirmation=PAYMENT_TIMEOUT_KEY in t["load"])
    if t != expected:
        raise ValueError("场次配置与受支持矩阵不符")
    rows = list(arrivals(t))
    out = raw / "client"
    out.mkdir()
    readiness = dict(fixture={}, driver={}) if t.get("runProfile") == FAST_RUN_PROFILE else None
    if readiness:
        mark_readiness(readiness["driver"], "started")
    url = os.environ["BT_BASE_URL"]
    slots = t["load"]["maxInflight"]
    purchase_slots = args.purchase_inflight or slots
    payment_slots = args.payment_inflight or t["load"]["paymentInflight"]
    # 为派生 GET 以外的调用、连接池和文件留出描述符。
    required = FOLLOW_SLOTS + 1024 + max(0, purchase_slots - slots) + max(0, payment_slots - t["load"]["paymentInflight"])
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < required:
        resource.setrlimit(resource.RLIMIT_NOFILE, (required, hard))
    d = Client(url, out, slots=slots, follow_slots=FOLLOW_SLOTS,
               purchase_slots=purchase_slots, payment_slots=payment_slots, timeouts=http_timeouts(t))
    stores = Stores()
    exp = None
    try:
        if readiness:
            session, version, _ = await measured_fixtures(d, stores, t, rows, readiness["fixture"])
            start = readiness["fixture"]["started"]["atNs"]
        else:
            start = time.time_ns()
            session, version, _ = await fixtures(d, stores, t, rows)
        exp = Experiment(d, stores, t, session, version, out)
        if t["kind"] == "directed":
            from bt_fixture_cases import run_case

            await run_case(exp, raw)
            await exp.settle_payments()
            return
        if t["batch"] == "bt-004" and t["kind"] != "smoke":
            from bt_fixture_cases import read_calibration

            write_json(out / "read-calibration.json", await read_calibration(exp))
        warm = [r for r in rows if r["phase"] == "warmup"]
        formal = [r for r in rows if r["phase"] != "warmup"]
        with (out / "plan.jsonl").open("x") as f:
            for r in rows:
                log(f, r)
        b = t["batch"]
        targets = [r["requestId"] for r in rows if r["target"]]
        fault = t["fault"]
        if fault["kind"] in ("pause-lock", "lose-reservation", "skip-lock"):
            await configure_target(d, fault["kind"], targets)
        if b == "bt-010" and t["kind"] != "smoke":
            from bt_drive_parallel import calibrate

            calibrate(formal, out / "calibration", session, t["load"]["formalSeconds"])
        prepared = mark_readiness(readiness["driver"], "joined") if readiness else time.time_ns()
        warm_epoch = prepared + 1_000_000_000 + t["load"]["warmupSeconds"] * NS
        exp.stop = warm_epoch
        exp.deadline = warm_epoch + 30 * NS
        if readiness:
            mark_readiness(readiness["driver"], "released")
        await exp.dispatch(warm, warm_epoch, warm_epoch)
        await until(warm_epoch)
        if b == "bt-004":
            await exp.close_tasks()
            # 预热积压排空后封存 SQL 探针、库存基线；正式窗口没有 GET。
            pending = exp.warmup_accepted
            limit = time.monotonic() + 30
            while time.monotonic() < limit:
                pending = await stores.missing_decisions(pending)
                if not pending:
                    break
                await asyncio.sleep(0.25)
            else:
                raise ValueError("预热30秒内未排空")
            write_json(
                out / "warmup-buckets.json",
                {
                    "atNs": time.time_ns(),
                    "rows": await stores.sql(
                        f"SELECT bucket_no,remaining_quantity FROM inventory_bucket WHERE session_id={session} ORDER BY bucket_no"
                    ),
                },
            )
        if b == "bt-010":
            # 四进程启动前须先完成预热，等待不会占用正式故障窗口。
            await exp.close_tasks()
            epoch = time.time_ns() + 4 * NS
        elif b == "bt-004":
            epoch = time.time_ns() + NS
        else:
            epoch = warm_epoch
        stop = epoch + (t["load"]["formalSeconds"] + t["load"]["valleySeconds"]) * NS
        exp.stop = stop
        exp.deadline = stop + 30 * NS
        if fault["kind"] in ("lose-reservation", "skip-lock"):
            exp.recovery_end = stop + 120 * NS
        elif fault["kind"] not in ("none", "pause-lock"):
            exp.recovery_end = epoch + (fault["start"] + fault["duration"] + 120) * NS
        for r in rows:
            if r["action"] in ("payment", "pending-get") and r["phase"] == "formal":
                valid = dt.datetime.fromisoformat(
                    r["expectedPaymentDeadline"].replace("Z", "+00:00")
                ).timestamp()
                if valid < stop / NS:
                    raise ValueError(f"预置原单将提前过期 {r['requestId']}")
        write_json(
            out / "run.json",
            dict(
                epochNs=epoch,
                stopNs=stop,
                sessionId=session,
                driverCpus=sorted(os.sched_getaffinity(0)),
                httpTimeoutsMs=d.timeouts,
                driverLimits=dict(
                    regularInflight=slots,
                    followInflight=FOLLOW_SLOTS,
                    purchaseInflight=purchase_slots,
                    paymentInflight=payment_slots,
                    openFiles=resource.getrlimit(resource.RLIMIT_NOFILE)[0],
                ),
                warmupEpochNs=warm_epoch,
                prepStartNs=start,
                preparedNs=prepared,
                warmupStartNs=warm_epoch - t["load"]["warmupSeconds"] * NS,
                warmupEndNs=warm_epoch,
            ),
        )
        if fault["kind"] in ("redis-all", "redis-reserve", "mock-all", "mock-pay", "mq-lock"):
            window(
                raw,
                fault["kind"],
                epoch + fault["start"] * NS,
                epoch + (fault["start"] + fault["duration"]) * NS,
            )
        if b == "bt-009" and fault["kind"] == "mock-pay":
            exp.observe_payment_window(epoch + (fault["start"] + fault["duration"]) * NS)
        if fault["kind"] == "lock-pacing":
            config = dict(
                rate=150,
                startMs=epoch // 10**6 + fault["start"] * 1000,
                endMs=epoch // 10**6 + (fault["start"] + fault["duration"]) * 1000,
            )
            await checked(d, "POST", "/actuator/lockpacing", config)
        if b == "bt-010" and t["kind"] != "smoke":
            from bt_drive_parallel import parallel

            # 主进程文件先刷出，再归并独立进程的回执。
            await exp.close_tasks()
            d.events.flush()
            d.plans.flush()
            parallel(formal, url, out, session, epoch, t["load"]["formalSeconds"], timeouts=d.timeouts)
            d.events.seek(0, 2)
            d.plans.seek(0, 2)
        else:
            await exp.dispatch(formal, epoch, stop)
        await until(stop)
        if t["load"]["pollAfterPayment"] and b != "bt-005" and (
            exp.payments or b in ("bt-001", "bt-002", "bt-003", "bt-006", "bt-007", "bt-008", "bt-009")
        ):
            # 读取渠道账本的实际最后到账时刻。新到账可延长观察，HTTP 首次回复时间不参与截止。
            async def observe_payments():
                while True:
                    value = (await stores.mock_status())["lastPaidAt"]
                    exp.last_payment = int(Decimal(value) * NS)
                    if not exp.pending:
                        break
                    await asyncio.sleep(1)

            await observe_payments()
        await exp.close_tasks()
        issue_observation = None
        if not t["load"]["pollAfterPayment"]:
            issue_observation = await exp.wait_for_issue_commits()
            if t["kind"] == "smoke":
                (r,) = formal
                receipt = await d.call(r, "smoke-ticket-get", "GET", "/api/purchase-requests/" + r["requestId"])
                body = receipt["body"]
                if (
                    receipt["status"] != 200 or body.get("requestId") != r["requestId"]
                    or body.get("progress") != "ISSUED"
                ):
                    raise ValueError(("smoke-ticket-after-drain", receipt))
                await exp.check_smoke_ticket(r, body["order"])
                exp.result(r, "ISSUED", body)
        if b == "bt-004":
            # 后置查回逐笔送达，30 秒锁票裁决截止仍由快照与提交证据单独评分。
            for pos in range(0, len(exp.late), 200):
                exp.deadline = time.time_ns() + 30 * NS
                for r in exp.late[pos : pos + 200]:
                    exp.follow_once(r, False)
                await exp.close_tasks()
        if fault["kind"] == "lock-pacing":
            write_json(out / "pacing.json", await checked(d, "GET", "/actuator/lockpacing"))
        if b == "bt-005" and t["kind"] != "smoke":
            # 用本场最后一单的实际截止时间观察自然关闭及归还。
            latest = await stores.sql("SELECT COALESCE(MAX(payment_deadline),0) FROM ticket_order")
            limit = float(latest) + 60
            while time.time() < limit:
                if (
                    await stores.sql(
                        "SELECT COUNT(*) FROM ticket_order WHERE returned_at IS NULL AND ticket_id IS NULL "
                        "AND status NOT IN ('LOCK_FAILED','REQUEST_CLOSED')"
                    )
                    == "0"
                ):
                    break
                await asyncio.sleep(1)

            async def read_closed(r):
                return await d.call(
                    r, "closed-get", "GET", "/api/purchase-requests/" + r["requestId"], lane="follow"
                )

            original = [r for r in rows if r["target"]]
            for pos in range(0, len(original), 32):
                await asyncio.gather(*(read_closed(r) for r in original[pos : pos + 32]))
        if b == "bt-010" and t["kind"] != "smoke":
            recovery = make_row(t, "directed", 0, 0, "recovery")
            order = await prepare_order(d, recovery, session, True)
            gate = await d.call(
                recovery,
                "gate",
                "POST",
                "/api/organizer/check-ins",
                dict(ticketId=order["ticketId"], requestNo=recovery["checkInNo"]),
            )
            saved = await d.call(
                recovery, "gate-lookup", "GET", "/api/organizer/check-ins?requestNo=" + recovery["checkInNo"]
            )
            if (
                gate["status"] != 200
                or gate["body"].get("requestNo") != recovery["checkInNo"]
                or gate["body"].get("ticketId") != order["ticketId"]
                or saved["status"] != 200
                or saved["body"] != gate["body"]
            ):
                raise ValueError(("失联恢复后的原验票回执不符", recovery["requestId"]))
        await exp.settle_payments()
        write_json(
            out / "drain.json",
            dict(atNs=time.time_ns(), unresolved=sorted(exp.unresolved), driverErrors=exp.failures,
                 issueObservation=issue_observation),
        )
        if exp.failures:
            raise RuntimeError(exp.failures[:3])
        if t["kind"] == "smoke":
            exp.outcomes.flush()
            expected = "locked" if b == "bt-005" else "ISSUED"
            if not any(
                json.loads(v)["outcome"] == expected
                for v in (out / "outcomes.jsonl").read_text().splitlines()
            ):
                raise RuntimeError(f"单笔冒烟未取得期望结果 {expected}")
    finally:
        if readiness:
            mark_readiness(readiness["driver"], "cleanupStarted")
        try:
            if exp:
                if exp.payment_window_task:
                    exp.payment_window_task.cancel()
                    await asyncio.gather(exp.payment_window_task, return_exceptions=True)
                exp.witness.close()
                exp.outcomes.close()
            d.close()
        finally:
            if readiness:
                mark_readiness(readiness["driver"], "cleanupFinished")
                write_json(out / "readiness.json", readiness)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--purchase-inflight", type=int)
    parser.add_argument("--payment-inflight", type=int)
    args = parser.parse_args()
    if any(n is not None and n < 1 for n in (args.purchase_inflight, args.payment_inflight)):
        parser.error("在途槽位必须大于零")
    asyncio.run(execute(args))


if __name__ == "__main__":
    main()
