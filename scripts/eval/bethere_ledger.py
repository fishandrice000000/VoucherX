#!/usr/bin/env python3
"""采集票务平台和独立渠道的只读快照，再按原订单逐笔校验。"""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import json
from datetime import datetime
import os
from pathlib import Path
import subprocess
import time

import bt_mock


# 每张表单独导出；渠道清单不使用来自平台的 P 或 O 过滤。
PLATFORM = {
    "sessions": ("ticket_session", "id total_quantity bucket_count organizer_id price_cents admission_start admission_end defaulted_buckets"),
    "buckets": ("inventory_bucket", "session_id bucket_no remaining_quantity"),
    "requests": ("purchase_request", "request_id session_id account_id status arrived_at accepted_at completed_at winning_request_id failure_reason next_retry_at reservation_version"),
    "orders": ("ticket_order", "id session_id account_id purchase_request_id source_bucket_no price_cents payment_deadline locked_at status returned_at ticket_id next_retry_at return_sync_due payment_window_seconds"),
    "payments": ("ticket_payment", "payment_id order_id amount_cents deadline transaction_id received_cents paid_at confirmed_at confirmation_source confirmation_notice_id next_verify_at possibly_sent"),
    "attempts": ("ticket_payment_attempt", "payment_id attempt_id status created_at"),
    "notices": ("ticket_payment_notice", "notice_id payment_id status received_at"),
    "refunds": ("ticket_refund", "order_id payment_id transaction_id amount_cents refund_id refunded_at"),
    "tickets": ("electronic_ticket", "id order_id session_id account_id issued_at"),
    "checkins": ("ticket_checkin", "ticket_id organizer_id request_no checked_in_at"),
}
OUTCOME_STORE = "ticket_order"
OUTCOME_SETTING = "bethere.purchase.outcome-store"
NON_ORDER_STATES = frozenset(("LOCK_FAILED", "REQUEST_CLOSED"))
OUTCOME_PLATFORM = {key: table for key, table in PLATFORM.items() if key != "requests"}
order_table, order_columns = PLATFORM["orders"]
OUTCOME_PLATFORM["orders"] = (order_table, order_columns
                              + " reservation_version arrived_at lock_decided_at failure_reason winning_request_id qualification")
OUTCOME_PLATFORM["dead_letters"] = ("lock_dead_letter", "dlq queue_offset message_id request_id source_round claimed_round state due_at")

OUTBOX_PLATFORM = OUTCOME_PLATFORM | {
    "payment_outbox": ("ticket_payment_outbox", "event_id event_type event_version payment_id order_id attempt_id "
                       "transaction_id received_cents paid_at created_at next_publish_at published_at "
                       "publish_failures last_failure"),
}


def payable_orders(rows):
    return [row for row in rows if row["status"] not in NON_ORDER_STATES]


def outcome_status(row):
    if not row:
        return None
    return {"LOCK_FAILED": "FAILED", "REQUEST_CLOSED": "CLOSED"}.get(row["status"], "SUCCEEDED")


CHANNEL = {
    "channel": ("channel_payment", "payment_id order_id amount_cents deadline status transaction_id received_cents paid_at refund_id refunded_cents refunded_at"),
    "channel_attempts": ("channel_attempt", "payment_id attempt_id result"),
    "callbacks": ("channel_notification", "notice_id payment_id attempt_id sent_count acknowledged"),
}


def query(table, columns, kind):
    fields = []
    for name in columns.split():
        expression = name
        if name in ("request_id", "purchase_request_id", "winning_request_id"):
            expression = f"BIN_TO_UUID({name})"
        elif name in ("attempt_id", "request_no"):
            expression = f"CONVERT({name} USING utf8mb4)"
        elif table == "lock_dead_letter" and name == "due_at":
            expression = "UNIX_TIMESTAMP(due_at)"
        fields.extend((f"'{name}'", expression))
    return f"SELECT '{kind}', JSON_OBJECT({', '.join(fields)}) FROM {table};"


def last_settings(lines, fault_sink=None, fault_since=None):
    """取最近一次成功绑定的预算，保留启动进程写出的白名单字段。"""
    marker = "BETHERE_RUNTIME_SETTINGS "
    last = None
    for line in lines:
        if fault_sink is not None and "BETHERE_FAULT_HIT " in line:
            hit = json.loads(line.split("BETHERE_FAULT_HIT ", 1)[1])
            if fault_since is None or datetime.fromisoformat(hit["time"]) >= fault_since:
                fault_sink.write(json.dumps(hit, ensure_ascii=False) + "\n")
        if marker in line:
            last = json.loads(line.split(marker, 1)[1])
    if not isinstance(last, dict):
        raise ValueError("启动日志缺少生效预算 BETHERE_RUNTIME_SETTINGS")
    return last


def sample_db_clock(run):
    """复用已建立的只读连接，取最窄请求往返界，保留全部原样本。"""
    samples = []
    with subprocess.Popen(run, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proc:
        try:
            for _ in range(6):
                before = time.time_ns()
                proc.stdin.write("SELECT UNIX_TIMESTAMP(NOW(6));\n")
                proc.stdin.flush()
                db_ns = int(Decimal(proc.stdout.readline().strip()) * 1_000_000_000)
                after = time.time_ns()
                samples.append({"sentNs": before, "dbNs": db_ns, "returnedNs": after,
                                "lowMs": (db_ns-after)/1e6, "highMs": (db_ns-before)/1e6})
        finally:
            proc.stdin.close()
        if proc.wait() != 0:
            raise RuntimeError("数据库校钟会话退出异常")
    best = min(samples, key=lambda r: r["returnedNs"] - r["sentNs"])
    return {"lowMs": best["lowMs"], "highMs": best["highMs"], "samples": samples}


def capture(args):
    dest = args.output
    dest.mkdir(parents=True, exist_ok=False)
    cmd = ["docker", "compose", "-p", args.project, "--env-file", str(args.compose_env)]
    if args.compose_file or args.compose_override or not os.environ.get("COMPOSE_FILE"):
        cmd.extend(["-f", str(args.compose_file or Path("compose.yaml"))])
    if args.compose_override:
        cmd.extend(["-f", str(args.compose_override)])
    clocks = {}
    migrations = {}
    schema = OUTBOX_PLATFORM if getattr(args, "payment_outbox", False) else OUTCOME_PLATFORM
    sources = [("platform", "mysql", schema)]
    if args.channel_service:
        sources.append(("channel", args.channel_service, CHANNEL))
    for role, service, tables in sources:
        run = cmd + ["exec", "-T", service, "sh", "-ec",
                     'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql --unbuffered --batch --raw --skip-column-names --default-character-set=utf8mb4 -u "$MYSQL_USER" "$MYSQL_DATABASE"']
        clocks[role] = sample_db_clock(run)
        sql = ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;", "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY;"]
        sql.extend(query(table, cols, key) for key, (table, cols) in tables.items())
        sql.append("SELECT 'migration', JSON_OBJECT('version', version, 'script', script, 'success', success) "
                   "FROM flyway_schema_history WHERE version IS NOT NULL ORDER BY installed_rank;")
        sql.append("COMMIT;")
        raw = subprocess.check_output(run, input="\n".join(sql), text=True)
        snapshot = {key: [] for key in tables}
        migrations[role] = []
        for line in raw.splitlines():
            key, value = line.split("\t", 1)
            parsed = json.loads(value, parse_float=Decimal)
            if key == "migration":
                migrations[role].append(parsed)
            else:
                snapshot[key].append(parsed)
        save(dest / (role + ".json"), snapshot)
    if not args.channel_service:
        clocks["channel"] = bt_mock.sample_clock()
        raw, transport = bt_mock.snapshot()
        save(dest / "channel-memory.json", raw)
        save(dest / "channel-transport.json", transport)
        save(dest / "channel.json", bt_mock.ledger(raw))
    save(dest / "clocks.json", clocks)
    ids = subprocess.check_output(cmd + ["ps", "-q"], text=True).split()
    runtime = []
    if ids:
        # 仅导出运行预算，不导出容器环境中的密码或令牌。
        for row in json.loads(subprocess.check_output(["docker", "inspect", *ids], text=True)):
            host = row["HostConfig"]
            pid = row["State"].get("Pid")
            mask = None
            if pid and Path(f"/proc/{pid}/status").is_file():
                mask = next((line.split()[-1] for line in Path(f"/proc/{pid}/status").read_text().splitlines()
                             if line.startswith("Cpus_allowed_list:")), None)
            runtime.append({"name": row["Name"], "imageId": row["Image"], "cpuSet": host["CpusetCpus"],
                            "cpuMask": mask, "nanoCpus": host["NanoCpus"], "memoryBytes": host["Memory"]})
    platform_process = None
    if args.platform_pid:
        proc = Path(f"/proc/{args.platform_pid}/status")
        status = dict(line.split(":", 1) for line in proc.read_text().splitlines())
        platform_process = {"pid": args.platform_pid, "name": status["Name"].strip(),
                            "cpuMask": status["Cpus_allowed_list"].strip()}
    settings = {}
    if args.platform_log:
        with args.platform_log.open(encoding="utf-8") as platform_log:
            settings["platform"] = last_settings(platform_log)
        command = cmd + ["logs", "--no-color", "--no-log-prefix", "mock-channel"]
        with (dest / "channel-faults.jsonl").open("x", encoding="utf-8") as faults:
            with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
                settings["channel"] = last_settings(process.stdout, faults, args.fault_since)
                if process.wait() != 0:
                    raise RuntimeError("读取 Mock 启动日志失败")
    save(dest / "deployment.json", {"containers": runtime, "platformProcess": platform_process, "project": args.project,
         "migrations": migrations, "settings": settings,
         "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
         "workspace": subprocess.check_output(["git", "status", "--porcelain"], text=True).splitlines()})


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, default=str)


def verify(platform, channel, permitted_refunds=(), *, order_outcomes=False):
    problems = []
    def fail(kind, *ids):
        problems.append({"issue": kind, "ids": list(ids)})

    def index(rows, key, label):
        group = {}
        for row in rows:
            identifier = row[key]
            if identifier in group:
                fail("duplicate-" + label, identifier)
            group[identifier] = row
        return group

    sessions = index(platform["sessions"], "id", "session")
    requests = index(platform.get("requests", ()), "request_id", "request")
    order_rows = platform["orders"]
    orders = index(payable_orders(order_rows) if order_outcomes else order_rows, "id", "order")
    tickets = index(platform["tickets"], "order_id", "ticket-for-order")
    ticket_ids = index(platform["tickets"], "id", "ticket")
    receipts = index(platform["checkins"], "ticket_id", "checkin")
    index([dict(r, key=(r["organizer_id"], r["request_no"])) for r in receipts.values()], "key", "checkin-request")
    payments = index(platform["payments"], "order_id", "platform-payment-for-order")
    index(platform["payments"], "payment_id", "platform-payment")
    refunds = index(platform["refunds"], "order_id", "platform-refund")
    notices = index(platform["notices"], "notice_id", "platform-notice")
    callbacks = index(channel["callbacks"], "notice_id", "channel-notice")
    channels = index(channel["channel"], "payment_id", "channel-payment")
    index(channel["channel"], "order_id", "channel-payment-for-order")
    paid = [r for r in channel["channel"] if r["received_cents"] is not None or r["paid_at"] is not None
            or r["transaction_id"] is not None or r["status"] in ("PAID", "REFUNDED")]
    channel_refunds = [r for r in channel["channel"] if r["refunded_cents"] is not None or r["refunded_at"] is not None
                       or r["refund_id"] is not None or r["status"] == "REFUNDED"]
    index(channel_refunds, "refund_id", "channel-refund-id")
    for r in channel_refunds:
        if r["status"] != "REFUNDED" or not r["refund_id"] or r["refunded_at"] is None:
            fail("channel-refund-state", r["order_id"], r["payment_id"], r["refund_id"])
    index(paid, "transaction_id", "channel-transaction")
    platform_paid_attempts = Counter((r["payment_id"], r["attempt_id"]) for r in platform["attempts"] if r["status"] == "PAID")
    channel_paid_attempts = Counter((r["payment_id"], r["attempt_id"]) for r in channel["channel_attempts"] if r["result"] == "PAID")
    paid_attempts = Counter()
    for (pid, attempt_id), count in channel_paid_attempts.items():
        paid_attempts[pid] += count
    for key in sorted(platform_paid_attempts.keys() | channel_paid_attempts.keys()):
        if platform_paid_attempts[key] != 1 or channel_paid_attempts[key] != 1:
            fail("paid-attempt-mismatch", *key, platform_paid_attempts[key], channel_paid_attempts[key])
    for p in paid_attempts:
        if p not in channels or channels[p]["status"] not in ("PAID", "REFUNDED"):
            fail("successful-attempt-without-receipt", p)
    held, locked = Counter(), Counter()
    active = set()
    rejected = []
    if order_outcomes:
        rejected = verify_outcomes(order_rows, orders, sessions, tickets, payments, refunds, channel["channel"], fail)
    for o in orders.values():
        oid, sid, aid = o["id"], o["session_id"], o["account_id"]
        r = requests.get(o["purchase_request_id"])
        if not order_outcomes and (r is None or (r["session_id"], r["account_id"], r["status"]) != (sid, aid, "SUCCEEDED")):
            fail("order-request-mismatch", oid, o["purchase_request_id"])
        if sid not in sessions:
            fail("order-without-session", oid, sid)
        t = tickets.get(oid)
        if o["returned_at"] is None:
            if (sid, aid) in active:
                fail("duplicate-qualification", sid, aid, oid)
            active.add((sid, aid))
            locked[sid, o["source_bucket_no"]] += 1
            if t is None:
                held[sid] += 1
        if (o["returned_at"] is not None) != (o["status"] in ("CLOSED", "REFUND_PENDING", "REFUNDED")):
            fail("order-return-mismatch", oid)
        if (t is not None) != (o["status"] in ("ISSUED", "CHECKED_IN")) or o["ticket_id"] != (t or {}).get("id"):
            fail("ticket-order-stage", oid)
        if o["status"] == "CHECKED_IN" and o["ticket_id"] not in receipts:
            fail("missing-checkin", oid, o["ticket_id"])
        if o["status"] in ("PAID_PENDING_ISSUE", "PAYMENT_VERIFYING", "CLOSE_VERIFYING", "REFUND_PENDING"):
            fail("undrained-order", oid, o["status"])
        if o["status"] == "REFUNDED" and oid not in refunds:
            fail("missing-platform-refund", oid)
    sources = index(orders.values(), "purchase_request_id", "order-for-request")
    for r in requests.values():
        if r["status"] == "SUCCEEDED" and r["request_id"] not in sources:
            fail("locked-request-without-order", r["request_id"])
        if r.get("failure_reason") == "ALREADY_ORDERED":
            winner = sources.get(r.get("winning_request_id"))
            if not winner or (winner["account_id"], winner["session_id"]) != (r["account_id"], r["session_id"]):
                fail("incorrect-original-winner", r["request_id"], r.get("winning_request_id"))
        if r["status"] == "PENDING":
            fail("undrained-request", r["request_id"])
    for n in platform["notices"]:
        if n["status"] in ("PENDING", "VERIFY"):
            fail("undrained-notice", n["notice_id"])
    bucket_rows = defaultdict(dict)
    for b in platform["buckets"]:
        sid, num = b["session_id"], b["bucket_no"]
        if num in bucket_rows[sid] or sid not in sessions:
            fail("invalid-bucket", sid, num)
        bucket_rows[sid][num] = b["remaining_quantity"]
    ticket_count = Counter(t["session_id"] for t in platform["tickets"])
    issued_by_bucket = Counter((o["session_id"], o["source_bucket_no"]) for o in orders.values() if o["id"] in tickets)
    bucket_balances = []
    session_balances = []
    for sid, s in sessions.items():
        n, quantity = s["bucket_count"], s["total_quantity"]
        buckets = bucket_rows[sid]
        if len(buckets) != n or set(buckets) != set(range(n)):
            fail("bucket-coverage", sid)
        for num, amount in buckets.items():
            original = quantity // n + (num < quantity % n)
            issued = issued_by_bucket[sid, num]
            bucket_balances.append({"sessionId": sid, "bucket": num, "initial": original, "available": amount,
                                    "heldWithoutTicket": locked[sid, num] - issued, "issued": issued})
            if amount < 0 or original != amount + locked[sid, num]:
                fail("source-bucket-balance", sid, num)
        session_balances.append({"sessionId": sid, "initial": quantity, "available": sum(buckets.values()),
                                 "heldWithoutTicket": held[sid], "issued": ticket_count[sid]})
        if quantity != sum(buckets.values()) + held[sid] + ticket_count[sid]:
            fail("session-balance", sid)
    expected_refunds = set(permitted_refunds)
    for c in paid:
        p, oid, amount = c["payment_id"], c["order_id"], c["amount_cents"]
        o, plat, t, refund = orders.get(oid), payments.get(oid), tickets.get(oid), refunds.get(oid)
        received = c["received_cents"]
        if received is None or received <= 0 or received != amount or c["status"] not in ("PAID", "REFUNDED"):
            fail("channel-charge-mismatch", oid, p)
        if paid_attempts[p] != 1:
            fail("successful-attempt-count", p, paid_attempts[p])
        if (not o or not plat or c["transaction_id"] is None or c["paid_at"] is None or
                (plat["payment_id"], plat["transaction_id"], plat["amount_cents"], plat["received_cents"],
                 plat["paid_at"], plat["deadline"]) != (p, c["transaction_id"], amount, received, c["paid_at"], c["deadline"]) or
                plat["confirmed_at"] is None or o["price_cents"] != amount or o["payment_deadline"] != c["deadline"] or
                c["paid_at"] >= c["deadline"] or c["paid_at"] < o["locked_at"]):
            fail("payment-facts-mismatch", oid, p)
        if c["status"] == "REFUNDED":
            if oid not in expected_refunds:
                fail("unexpected-refund", oid, p)
            if (t or not o or o["status"] != "REFUNDED" or not refund or c["refunded_cents"] != received
                    or c["refunded_cents"] is None or refund["amount_cents"] != c["refunded_cents"]
                    or refund["payment_id"] != p or refund["transaction_id"] != c["transaction_id"]
                    or not c["refund_id"] or refund["refund_id"] != c["refund_id"] or refund["refunded_at"] is None
                    or refund["refunded_at"] != c["refunded_at"]):
                fail("refund-mismatch", oid, p)
        elif not t or refund:
            fail("paid-without-exclusive-ticket", oid, p)
    for t in platform["tickets"]:
        oid = t["order_id"]
        o, plat = orders.get(oid), payments.get(oid)
        c = channels.get((plat or {}).get("payment_id"))
        if (not o or not plat or not c or c["status"] != "PAID" or plat["confirmed_at"] is None
                or c["received_cents"] != o["price_cents"] or plat["received_cents"] != c["received_cents"]
                or c["refunded_cents"] is not None or c["refund_id"] is not None
                or plat["confirmed_at"] > t["issued_at"] or
                (t["account_id"], t["session_id"]) != (o["account_id"], o["session_id"])):
            fail("ticket-without-confirmed-payment", t["id"], oid)
    for oid, refund in refunds.items():
        c = channels.get(refund["payment_id"])
        if not c or c["status"] != "REFUNDED" or c["order_id"] != oid:
            fail("platform-refund-without-channel-refund", oid, refund["payment_id"])
    for oid, plat in payments.items():
        c = channels.get(plat["payment_id"])
        if plat["confirmed_at"] is None:
            continue
        pid, source = plat["payment_id"], plat["confirmation_source"]
        if not c or c["status"] not in ("PAID", "REFUNDED"):
            fail("platform-receipt-without-channel-payment", oid, pid)
        nid = plat["confirmation_notice_id"]
        if source == "NOTICE":
            notice, callback = notices.get(nid, {}), callbacks.get(nid, {})
            if (notice.get("payment_id") != pid or notice.get("status") != "DONE" or
                    notice.get("received_at") is None or notice["received_at"] > plat["confirmed_at"]
                    or callback.get("payment_id") != pid or channel_paid_attempts[(pid, callback.get("attempt_id"))] != 1):
                fail("confirmation-notice-mismatch", oid, pid, nid)
        elif source not in ("DIRECT", "RECONCILE") or nid is not None:
            fail("confirmation-source-mismatch", oid, pid, source, nid)
    for r in receipts.values():
        t = ticket_ids.get(r["ticket_id"])
        session = sessions.get(t["session_id"]) if t else None
        if (not session or session["organizer_id"] != r["organizer_id"] or
                orders.get(t["order_id"], {}).get("status") != "CHECKED_IN"):
            fail("checkin-ticket-mismatch", r["ticket_id"], r["request_no"])
        checked = r["checked_in_at"]
        if session and (checked is None or not session["admission_start"] <= checked < session["admission_end"]):
            fail("checkin-outside-admission-window", r["ticket_id"], r["request_no"])
        if t and (checked is None or checked < t["issued_at"]):
            fail("checkin-before-issuance", r["ticket_id"], r["request_no"])
    for missing in expected_refunds - {r["order_id"] for r in paid if r["status"] == "REFUNDED"}:
        fail("expected-refund-missing", missing)
    result = {"issues": problems, "bucketBalances": bucket_balances, "sessionBalances": session_balances, "sessions": len(sessions),
            "ordersLocked": len(orders), "channelPayments": len(paid), "channelPaidCents": sum(r["received_cents"] for r in paid if r["received_cents"] is not None),
            "platformConfirmed": sum(p["confirmed_at"] is not None for p in payments.values()),
            "platformConfirmedCents": sum(p["received_cents"] or 0 for p in payments.values() if p["confirmed_at"] is not None),
            "tickets": len(ticket_ids), "checkins": len(receipts), "channelRefunds": len(channel_refunds),
            "channelRefundedCents": sum(r["refunded_cents"] for r in channel_refunds if r["refunded_cents"] is not None),
            "platformRefundedCents": sum(r["amount_cents"] for r in refunds.values() if r["refunded_at"] is not None)}
    if order_outcomes:
        result["lockDecisions"] = {"succeeded": len(orders), "failed": sum(r["status"] == "LOCK_FAILED" for r in rejected),
                                   "requestClosed": sum(r["status"] == "REQUEST_CLOSED" for r in rejected)}
    else:
        result["accepted"] = sum(r["accepted_at"] is not None for r in requests.values())
    return result


def verify_outcomes(rows, orders, sessions, tickets, payments, refunds, channel, fail):
    """核对裁决行字段和拒绝行的副作用。只有成功裁决进入支付及库存账。"""
    winners = {row["purchase_request_id"]: row for row in orders.values()}
    channel_orders = {row["order_id"] for row in channel}
    rejected = []
    seen_ids, seen_originals = set(), set()
    for row in rows:
        rid, oid = row["purchase_request_id"], row["id"]
        if rid in seen_originals:
            fail("duplicate-order-outcome-for-original", rid)
        if oid in seen_ids:
            fail("duplicate-order-outcome-id", oid)
        seen_ids.add(oid)
        seen_originals.add(rid)
        status = row["status"]
        version, arrived, decided = (row.get(k) for k in ("reservation_version", "arrived_at", "lock_decided_at"))
        if (not rid or row["session_id"] not in sessions or not row["account_id"] or not version or version <= 0
                or decided is None or (arrived is None) != (status == "REQUEST_CLOSED")
                or (arrived is not None and decided is not None and arrived > decided)):
            fail("invalid-order-outcome", rid, oid)
        if status not in NON_ORDER_STATES:
            if (any(row.get(key) is None for key in ("source_bucket_no", "price_cents", "payment_deadline", "locked_at"))
                    or row.get("failure_reason") is not None or row.get("winning_request_id") is not None):
                fail("invalid-successful-order-outcome", rid, oid)
            continue
        rejected.append(row)
        if (any(row.get(key) is not None for key in
                ("source_bucket_no", "price_cents", "payment_deadline", "locked_at", "returned_at", "ticket_id",
                 "payment_window_seconds", "next_retry_at", "return_sync_due", "qualification"))
                or oid in tickets or oid in payments or oid in refunds or oid in channel_orders):
            fail("rejected-lock-outcome-has-order-effects", rid, oid)
        if status == "LOCK_FAILED" and not row.get("failure_reason"):
            fail("failed-lock-outcome-without-reason", rid)
        if row.get("failure_reason") == "ALREADY_ORDERED" or row.get("winning_request_id") is not None:
            winner = winners.get(row.get("winning_request_id"))
            if (not winner or (winner["account_id"], winner["session_id"]) != (row["account_id"], row["session_id"])):
                fail("incorrect-original-winner", rid, row.get("winning_request_id"))
    return rejected



def clock_check(clocks, skew_ms):
    """两个数据库相对采集端的偏差上下界均满足要求才计算跨时钟耗时。"""
    return (skew_ms is not None and all(role in clocks and
            max(abs(clocks[role][key]) for key in ("lowMs", "highMs")) <= skew_ms
            for role in ("channel", "platform")))


def elapsed_ms(end, start):
    if end is None or start is None:
        return None
    return float(round((Decimal(str(end)) - Decimal(str(start))) * 1000, 3))


def confirmation_events(platform, channel, clocks, skew_ms):
    """从实际确认原单中读取触发来源。同原单其余重放通知不能充当首次确认。"""
    clock_ok = clock_check(clocks, skew_ms)
    notices = {r["notice_id"]: r for r in platform["notices"]}
    channels = {r["payment_id"]: r for r in channel["channel"]}
    events = {}
    for payment in platform["payments"]:
        confirmed = payment.get("confirmed_at")
        if confirmed is None:
            continue
        source = payment["confirmation_source"]
        nid = payment["confirmation_notice_id"]
        notice = notices.get(nid, {})
        received = notice.get("received_at") if source == "NOTICE" and notice.get("payment_id") == payment["payment_id"] else None
        paid = channels.get(payment["payment_id"], {}).get("paid_at")
        events[payment["order_id"]] = {"paymentId": payment["payment_id"], "confirmationSource": source,
            "confirmationNoticeId": nid, "noticeReceivedSeconds": received, "confirmedSeconds": confirmed,
            "noticeToConfirmationMs": elapsed_ms(confirmed, received),
            "reconcilePaidToConfirmationMs": elapsed_ms(confirmed, paid) if source == "RECONCILE" and clock_ok else None}
    return events


def stages(platform, channel, client, clocks, skew_ms, recoveries=None, *, order_outcomes=False):
    """按已冻结的原号合并三份回执，未知边界保留为空。"""
    run = json.loads((client / "run.json").read_text())
    plans = json.loads((client / "plan.json").read_text())
    outcomes = json.loads((client / "outcomes.json").read_text())
    submissions_file = client / "submissions.json"
    submissions = {s["submissionNo"]: s for s in json.loads(submissions_file.read_text())} if submissions_file.is_file() else {}
    by_request = defaultdict(list)
    for number, plan in enumerate(plans, 1):
        by_request[plan["requestId"]].append(dict(plan, submissionNo=number))
    http = defaultdict(list)
    for line in (client / "http.jsonl").read_text().splitlines():
        row = json.loads(line)
        http[row["requestId"]].append(row)
    requests = {r["request_id"]: r for r in platform.get("requests", ())}
    decisions = {o["purchase_request_id"]: o for o in platform["orders"]} if order_outcomes else {}
    order_rows = payable_orders(platform["orders"]) if order_outcomes else platform["orders"]
    orders = {o["purchase_request_id"]: o for o in order_rows}
    tickets = {t["order_id"]: t for t in platform["tickets"]}
    payments = {p["order_id"]: p for p in platform["payments"]}
    channels = {c["payment_id"]: c for c in channel["channel"]}
    checkins = {r["ticket_id"]: r for r in platform["checkins"]}
    confirmations = confirmation_events(platform, channel, clocks, skew_ms)
    clock_ok = clock_check(clocks, skew_ms)
    result = []
    issues = []
    for rid, copies in by_request.items():
        row = max(copies, key=lambda plan: ("submit", "lock", "pay", "checkin").index(plan["action"]))
        r = requests.get(rid, {})
        o = orders.get(rid, {})
        oid = o.get("id")
        p, t = payments.get(oid, {}), tickets.get(oid, {})
        c = channels.get(p.get("payment_id"), {})
        receipt = checkins.get(t.get("id"), {})
        calls = sorted(http[rid], key=lambda call: call["returnedNs"])
        posts = sorted((v for v in calls if v["method"] == "POST" and v["path"].endswith("/purchase-requests")),
                       key=lambda v: v["sentNs"])
        planned_posts = []
        for copy in copies:
            number = copy["submissionNo"]
            returned = submissions.get(number, {})
            # 历史单号只有一条计划，全部首提与预热重试均归这行；多行旧格式无法反推出逐行归属。
            matching = [v for v in posts if v.get("submissionNo") == number
                        or (len(copies) == 1 and v.get("submissionNo") is None)]
            planned_posts.append({"submissionNo": number, "plannedNs": run["epochNs"] + int(copy["offsetMs"] * 1_000_000),
                                  "outcome": returned.get("outcome"), "error": returned.get("error"),
                                  "calls": [{"postAttempt": v.get("postAttempt"), "plannedNs": v.get("plannedNs"),
                                             "sentNs": v["sentNs"], "returnedNs": v["returnedNs"], "status": v["status"],
                                             "serverReceivedAt": v.get("serverReceivedAt")} for v in matching]})
        details = [v for v in calls if v["status"] in (200, 202) and isinstance(v["body"], dict)
                   and v["body"].get("requestId") == rid]
        decision = decisions.get(rid, {})
        if any(v["status"] == 202 for v in posts) and not (decision if order_outcomes else r.get("accepted_at") is not None):
            issues.append({"issue": "client-accepted-without-durable-request", "ids": [rid]})
        for v in details:
            seen = v["body"].get("order") or {}
            if seen and (seen.get("id") != oid or seen.get("priceCents") != o.get("price_cents")
                         or seen.get("sourceBucketNo") != o.get("source_bucket_no")
                         or (seen.get("ticketId") is not None and seen["ticketId"] != t.get("id"))):
                issues.append({"issue": "client-order-mismatch", "ids": [rid, seen.get("id")]})
                break
        if outcomes.get(rid) == "checked-in" and receipt.get("request_no") != row.get("checkInNo"):
            issues.append({"issue": "client-checkin-mismatch", "ids": [rid, row.get("checkInNo")]})
        def first_seen(predicate):
            return next((v["returnedNs"] for v in details if predicate(v["body"])), None)
        sent = posts[0]["sentNs"] if posts else None
        first_lock = first_seen(lambda body: bool(body.get("order")) or body.get("status") in ("FAILED", "CLOSED"))
        first_ticket = first_seen(lambda body: bool((body.get("order") or {}).get("ticketId")))
        paid_at = c.get("paid_at")
        if paid_at and t and first_ticket is None and row["action"] in ("pay", "checkin"):
            issues.append({"issue": "paid-ticket-never-visible", "ids": [rid, oid]})
        resumed = bool(run.get("resumedOriginal"))
        saw_before_issue = any(v["returnedNs"] < first_ticket and not (v["body"].get("order") or {}).get("ticketId")
                               for v in details) if first_ticket is not None else False
        original_ticket_seen = first_ticket if not resumed or saw_before_issue else None
        # 实际解除时刻由注入器采集。仅接受驱动同一台主机上的原号事件。
        cleared = (recoveries or {}).get(rid)
        first_resolved = None
        if cleared is not None:
            first_resolved = next((v["returnedNs"] for v in details if v["returnedNs"] >= cleared
                                   and v["body"].get("progress") in ("ISSUED", "CHECKED_IN", "REFUNDED", "CLOSED")), None)
        clicked = next((v["sentNs"] for v in calls if v["method"] == "POST" and v["path"].endswith("/payments")), None)
        result.append({"requestId": rid, "orderId": oid, "paymentId": p.get("payment_id"), "attemptId": row["attemptId"],
            "transactionId": c.get("transaction_id"), "ticketId": t.get("id"), "refundId": c.get("refund_id"),
            "plannedCheckInNo": row.get("checkInNo"), "checkInNo": receipt.get("request_no"), "checkedInAt": receipt.get("checked_in_at"),
            "outcome": outcomes.get(rid), "plannedNs": min(s["plannedNs"] for s in planned_posts), "sentNs": sent,
            "submissions": planned_posts,
            "submittedCalls": len(posts), "observedServerReceipts": sum(v.get("serverReceivedAt") is not None for v in posts),
            "firstPostServerReceivedAt": next((v["serverReceivedAt"] for v in posts if v.get("serverReceivedAt")), None),
            "reservedArrivalSeconds": (decision if order_outcomes else r).get("arrived_at"),
            "acceptedSeconds": r.get("accepted_at"), "lockedSeconds": o.get("locked_at"),
            "firstObservedLockResultNs": first_lock, "firstLockResultNs": None if resumed else first_lock,
            "firstPaymentSentNs": clicked, "paidSeconds": paid_at, **confirmations.get(oid, {}),
            "faultClearedNs": cleared, "firstResolvedAfterRecoveryNs": first_resolved,
            "faultClearedToVisibleMs": (first_resolved-cleared)/1e6 if first_resolved is not None else None,
            "issuedSeconds": t.get("issued_at"), "firstObservedTicketNs": first_ticket, "firstTicketNs": original_ticket_seen,
            "firstLockResultMs": None if resumed or first_lock is None or sent is None else (first_lock-sent)/1e6,
            "acceptToLockMs": elapsed_ms(o.get("locked_at"), r.get("accepted_at")),
            "confirmToIssueMs": elapsed_ms(t.get("issued_at"), p.get("confirmed_at")),
            "paidToVisibleMs": elapsed_ms(Decimal(original_ticket_seen).scaleb(-9), paid_at)
                             if clock_ok and original_ticket_seen else None})
        if order_outcomes:
            result[-1]["lockDecidedSeconds"] = decision.get("lock_decided_at")
            result[-1]["lockDecision"] = outcome_status(decision)
    return {"issues": issues, "crossClockAccepted": clock_ok, "clockToleranceMs": skew_ms, "clockBoundsMs": clocks,
            "planned": len(plans), "sent": sum(x["submittedCalls"] for x in result),
            "originalRequests": len(result), "sentOriginalRequests": sum(x["sentNs"] is not None for x in result),
            "firstTickets": sum(x["firstTicketNs"] is not None for x in result),
            "timeouts": sum(x["outcome"] == "timeout" for x in result),
            "refunded": sum(x["refundId"] is not None for x in result),
            "paidWithoutVisibleTicket": [x["requestId"] for x in result if x["paidSeconds"] and not x["firstObservedTicketNs"]],
            "requests": result}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cmd = cli.add_subparsers(dest="command", required=True)
    snap = cmd.add_parser("snapshot")
    snap.add_argument("--payment-outbox", action="store_true")
    snap.add_argument("--compose-env", type=Path, required=True)
    snap.add_argument("--compose-override", type=Path, help="健康吞吐场的附加 Compose 文件")
    snap.add_argument("--compose-file", type=Path, help="显式 Compose 文件，默认采用 COMPOSE_FILE 或 compose.yaml")
    snap.add_argument("--project", default="bethere")
    snap.add_argument("--channel-service", help="仅旧 MySQL 部署采集时指定渠道容器名")
    snap.add_argument("--fault-since", type=datetime.fromisoformat, help="按带时区的 ISO-8601 时刻过滤本场 Mock 故障命中")
    snap.add_argument("--platform-log", type=Path, help="从平台日志及本部署 Mock 的 Docker 日志采集两端生效预算")
    snap.add_argument("--platform-pid", type=int, help="记录 WSL 平台进程实际 CPU 掩码")
    snap.add_argument("--output", type=Path, required=True)
    report = cmd.add_parser("verify")
    report.add_argument("directory", type=Path)
    report.add_argument("--client", type=Path)
    report.add_argument("--recovery-events", type=Path,
                        help="驱动同机故障注入器保存的 JSON 对象，键为受影响的申请号，值为实际解除故障的 Unix 纳秒")

    report.add_argument("--clock-tolerance-ms", type=float, help="同时接受时钟上下界才计算跨进程耗时")
    report.add_argument("--window", nargs=2, type=Decimal, metavar=("START_EPOCH_S", "END_EPOCH_S"),
                        help="按主库时刻分别计算此半开窗口的出票与扣桶建单量")
    report.add_argument("--expected-refund", type=int, action="append", default=[], help="故障前指定允许且要求退款的订单号")
    args = cli.parse_args()
    if args.command == "snapshot":
        if args.fault_since is not None and args.fault_since.tzinfo is None:
            cli.error("--fault-since 须包含时区")
        capture(args)
        return
    def read(source):
        def seconds(data):
            for key, item in data.items():
                if item is not None and (key.endswith("_at") or key in ("deadline", "payment_deadline", "admission_start", "admission_end")):
                    data[key] = Decimal(str(item))
            return data
        return json.loads((args.directory / (source + ".json")).read_text(), object_hook=seconds)
    platform, channel = read("platform"), read("channel")
    deployment = args.directory / "deployment.json"
    settings = read("deployment").get("settings", {}).get("platform", {}).get("settings", {}) if deployment.is_file() else {}
    order_outcomes = settings.get(OUTCOME_SETTING) == OUTCOME_STORE
    report = verify(platform, channel, args.expected_refund, order_outcomes=order_outcomes)
    clocks = read("clocks")
    report["confirmationEvents"] = list(confirmation_events(platform, channel, clocks, args.clock_tolerance_ms).values())
    if args.client:
        recoveries = json.loads(args.recovery_events.read_text()) if args.recovery_events else None
        report["stages"] = stages(platform, channel, args.client, clocks, args.clock_tolerance_ms, recoveries,
                                  order_outcomes=order_outcomes)
        report["issues"].extend(report["stages"]["issues"])
    if args.window:
        begin, end = args.window
        if end <= begin:
            cli.error("计量窗口结束时刻须晚于开始时刻")
        locked = sum(begin <= r["locked_at"] < end for r in payable_orders(platform["orders"]))
        issued = sum(begin <= r["issued_at"] < end for r in platform["tickets"])
        report["window"] = {"begin": begin, "end": end, "locks": locked, "issues": issued,
                            "locksPerSecond": locked/(end-begin), "issuesPerSecond": issued/(end-begin)}
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    if report["issues"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
