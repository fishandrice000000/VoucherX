#!/usr/bin/env python3
"""用冻结原号驱动 BeThere 购票与验票，保存逐次真实 HTTP 回执。"""
import argparse
import concurrent.futures
from collections import defaultdict
import datetime as dt
import http.client
import json
import os
from pathlib import Path
import random
import socket
import threading
import time
from urllib import error, parse, request
import uuid

from bt_plan import HTTP_TIMEOUT_MS, PAYMENT_HTTP_TIMEOUT_MS, payment_post

RECEIPT_HEADER = "X-BeThere-Receipt"


def write_json(path, value):
    with path.open("x", encoding="utf-8") as output:
        json.dump(value, output, ensure_ascii=False, indent=2)


def make_plan(seed, count, spacing_ms, token_names, action, copies=1):
    rng = random.Random(seed)

    def number():
        return str(uuid.UUID(int=rng.getrandbits(128), version=4))

    rows = []
    for i in range(count):
        purchase = {"seed": seed, "requestId": number(), "attemptId": number(), "checkInNo": number(),
                    "offsetMs": i * spacing_ms, "audienceTokenEnv": token_names[i % len(token_names)],
                    "action": action}
        for _ in range(copies):
            rows.append(dict(purchase, submissionNo=len(rows) + 1))
    return rows


class Driver:
    def __init__(self, base_url, output, deadline):
        self.base_url = base_url.rstrip("/")
        self.output = output
        self.deadline = deadline
        self.lock = threading.Lock()
        self.purchase_receipts = {}

    def call(self, r, method, path, token_env, data=None, *, submission_no=None, post_attempt=None, planned_ns=None):
        token = os.environ[token_env]
        body = None if data is None else json.dumps(data).encode()
        key = (token_env, r)
        headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
        if method == "GET" and path == f"/api/purchase-requests/{r}":
            with self.lock:
                if purchase_receipt := self.purchase_receipts.get(key):
                    headers[RECEIPT_HEADER] = purchase_receipt
        outgoing = request.Request(self.base_url + path, data=body, method=method, headers=headers)
        start = time.time_ns()
        timeout_ms = PAYMENT_HTTP_TIMEOUT_MS if payment_post(method, path) else HTTP_TIMEOUT_MS
        received = None
        accepted_receipt = None
        try:
            try:
                reply = request.urlopen(outgoing, timeout=timeout_ms / 1000)
            except error.HTTPError as failure:
                reply = failure
            with reply:
                received = reply.headers.get("X-BeThere-Received-At")
                code, raw = reply.status, reply.read()
                if code == 202 and method == "POST" and path.endswith("/purchase-requests"):
                    accepted_receipt = reply.headers.get(RECEIPT_HEADER)
        except (error.URLError, OSError, http.client.HTTPException) as failure:
            code, raw = 0, str(failure).encode()
        end = time.time_ns()
        try:
            result = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            result = {"raw": raw.decode(errors="replace")}
        receipt = {"requestId": r, "method": method, "path": path, "sentNs": start,
                   "returnedNs": end, "status": code, "body": result, "serverReceivedAt": received,
                   "clientTimeoutMs": timeout_ms}
        if submission_no is not None:
            receipt.update(submissionNo=submission_no, postAttempt=post_attempt, plannedNs=planned_ns)
        with self.lock:
            if accepted_receipt and isinstance(result, dict) and result.get("requestId") == r:
                self.purchase_receipts[key] = accepted_receipt
                receipt["receiptReceived"] = True
            if RECEIPT_HEADER in headers:
                receipt["receiptSent"] = True
            with (self.output / "http.jsonl").open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(receipt, ensure_ascii=False) + "\n")
        return code, result

    def submit(self, row, session, planned_ns, warmup_retry=False):
        r = row["requestId"]
        token = row["audienceTokenEnv"]
        until = time.monotonic() + self.deadline
        attempt = 0
        while True:
            attempt += 1
            status, result = self.call(r, "POST", f"/api/sessions/{session}/purchase-requests", token, {"requestId": r},
                                       submission_no=row["submissionNo"], post_attempt=attempt, planned_ns=planned_ns)
            if status in (200, 202):
                outcome = "accepted" if isinstance(result, dict) and result.get("requestId") == r else "different-original-request"
                break
            if not warmup_retry or status not in (409, 503, 0) or time.monotonic() >= until:
                outcome = "submit-" + str(status)
                break
            planned_ns = time.time_ns() + 250_000_000
            time.sleep(0.25)
        return {"status": status, "outcome": outcome}, result

    def follow(self, row, token, code, result):
        r, a = row["requestId"], row["attemptId"]
        until = time.monotonic() + self.deadline
        detail = "/api/purchase-requests/" + r
        order_id = None
        while time.monotonic() < until:
            # 每个原号的 GET 串行执行，收到 202 或发起付款后最早 250 ms 再查询。
            if code != 200:
                time.sleep(0.25)
                code, result = self.call(r, "GET", detail, token)
                continue
            if result.get("requestId") != r:
                return "different-original-request"
            order = result.get("order") or {}
            if order and row.get("expectedOrderId") is not None and order["id"] != row["expectedOrderId"]:
                return "original-order-mismatch"
            stage = result.get("progress", order.get("status", result.get("status")))
            if stage == "AWAITING_PAYMENT" and order_id is None:
                order_id = order["id"]
                if row["action"] == "lock":
                    return "locked"
                self.call(r, "POST", f"/api/orders/{order_id}/payments", token, {"attemptId": a})
            if stage in ("FAILED", "CLOSED", "REFUNDED"):
                return stage
            if stage in ("ISSUED", "CHECKED_IN"):
                if row["action"] != "checkin":
                    return "issued"
                body = {"ticketId": order["ticketId"], "requestNo": row["checkInNo"]}
                route = "/api/organizer/check-ins"
                code, first = self.call(r, "POST", route, "BETHERE_ORGANIZER_TOKEN", body)
                if code != 200 or first.get("ticketId") != body["ticketId"] or first.get("requestNo") != body["requestNo"]:
                    return "checkin-failed"
                replay, second = self.call(r, "POST", route, "BETHERE_ORGANIZER_TOKEN", body)
                found, original = self.call(r, "GET", route + "?" + parse.urlencode({"requestNo": row["checkInNo"]}), "BETHERE_ORGANIZER_TOKEN")
                code, progress = self.call(r, "GET", detail, token)
                if (replay == found == code == 200 and first == second == original and first.get("checkedInAt")
                        and progress.get("progress") == "CHECKED_IN" and progress["order"]["ticketId"] == body["ticketId"]):
                    return "checked-in"
                return "replay-failed"
            code = None
        return "timeout"


def execute_plan(driver, rows, session, epoch, workers, warmup_retry=False):
    """每个计划行独立发送 POST；同一原号第一次成功后才启动唯一一次后续流程。"""
    actions = ("submit", "lock", "pay", "checkin")
    original = {}
    for row in rows:
        rid = row["requestId"]
        if rid not in original or actions.index(row["action"]) > actions.index(original[rid]["action"]):
            original[rid] = row
    ownership = threading.Lock()
    following = {}
    submissions = []
    failures = defaultdict(list)

    # 两个线程池分别调度首提与后续轮询，让慢订单不会挡住同号或新号的计划提交。
    with concurrent.futures.ThreadPoolExecutor(workers) as readers, concurrent.futures.ThreadPoolExecutor(workers) as senders:
        def send(row, planned_ns):
            rid = row["requestId"]
            receipt, body = driver.submit(row, session, planned_ns, warmup_retry)
            if receipt["outcome"] == "accepted" and original[rid]["action"] != "submit":
                with ownership:
                    if rid not in following:
                        following[rid] = readers.submit(driver.follow, original[rid], row["audienceTokenEnv"],
                                                        receipt["status"], body)
            return receipt

        pending = []
        for row in rows:
            planned = epoch + int(row["offsetMs"] * 1_000_000)
            wait = (planned - time.time_ns()) / 1e9
            if wait > 0:
                time.sleep(wait)
            pending.append((row, planned, senders.submit(send, row, planned)))
        outcomes = {}
        for row, planned, future in pending:
            rid = row["requestId"]
            try:
                receipt = future.result()
            except Exception as exc:
                receipt = {"status": None, "outcome": "driver-error", "error": f"{type(exc).__name__}: {exc}"}
            submissions.append(dict(receipt, requestId=rid, submissionNo=row["submissionNo"], plannedNs=planned))
            if receipt["outcome"] == "accepted":
                outcomes[rid] = "submitted"
            else:
                failures[rid].append(receipt["outcome"])
        for rid, future in following.items():
            try:
                outcomes[rid] = future.result()
            except Exception as exc:
                outcomes[rid] = f"driver-error: {type(exc).__name__}: {exc}"
        for rid, failed in failures.items():
            if rid not in outcomes:
                outcomes[rid] = failed[0] if len(set(failed)) == 1 else "no-accepted-post"
    return submissions, outcomes


def run(args):
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    seed = args.seed if args.seed is not None else random.SystemRandom().getrandbits(63)
    smoke = args.command == "smoke"
    rows = make_plan(seed, 1, 0, ["BETHERE_AUDIENCE_TOKEN"], "checkin") if smoke else json.loads(args.plan.read_text())
    fixture = None
    if smoke and args.fixture:
        fixture = json.loads(args.fixture.read_text())
        if "requestId" not in fixture:
            raise ValueError("已有场次原单夹具缺少 requestId")
        rows[0].update({key: fixture[key] for key in ("requestId", "attemptId", "checkInNo") if key in fixture})
        rows[0]["expectedOrderId"] = fixture.get("orderId")
    if any(row["action"] not in ("submit", "lock", "pay", "checkin") for row in rows):
        raise ValueError("计划含未识别的 action")
    rows = [dict(row, submissionNo=i) for i, row in enumerate(rows, 1)]
    driver = Driver(args.base_url, out, args.deadline)
    write_json(out / "plan.json", rows)
    (out / "http.jsonl").touch()
    session = getattr(args, "session", None)
    if fixture:
        session = fixture["sessionId"]
    elif smoke:
        now = dt.datetime.now(dt.timezone.utc)
        def stamp(delta):
            return (now + dt.timedelta(minutes=delta)).isoformat()
        body = {"name": "BeThere 单笔验票冒烟", "publishRequestNo": str(uuid.uuid4()), "priceCents": 18000,
                "totalQuantity": 1, "saleWindow": {"start": stamp(-5), "end": stamp(30)},
                "admissionWindow": {"start": stamp(-5), "end": stamp(60)}}
        write_json(out / "publish.json", body)
        status, result = driver.call(None, "POST", "/api/organizer/sessions", "BETHERE_ORGANIZER_TOKEN", body)
        if status not in (200, 201):
            raise RuntimeError(f"发布失败 HTTP {status}: {result}")
        session = result["sessionId"]
    epoch = time.time_ns()
    write_json(out / "run.json", {"sessionId": session, "seed": seed if smoke else rows[0].get("seed") if rows else None,
               "host": socket.gethostname(), "epochNs": epoch, "workers": args.workers,
               "resumedOriginal": bool(fixture),
               "pollIntervalMs": 250, "httpTimeoutMs": 4000})
    submissions, outcomes = execute_plan(driver, rows, session, epoch, args.workers, smoke)
    write_json(out / "submissions.json", submissions)
    write_json(out / "outcomes.json", outcomes)
    if any(item["outcome"] == "driver-error" for item in submissions) or any(
            result.startswith("driver-error") for result in outcomes.values()):
        raise SystemExit("驱动执行中断，实际提交与原号结果已归档")
    if smoke and set(outcomes.values()) != {"checked-in"}:
        raise SystemExit(f"单笔闭环失败 {outcomes}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan")
    plan.add_argument("--seed", type=int, required=True)
    plan.add_argument("--count", type=int, required=True)
    plan.add_argument("--copies", type=int, default=1, help="每个购票原号同时计划提交几次")
    plan.add_argument("--spacing-ms", type=float, required=True)
    plan.add_argument("--token-env", action="append", required=True)
    plan.add_argument("--action", choices=["submit", "lock", "pay", "checkin"], default="pay")
    plan.add_argument("--output", type=Path, required=True)
    for name in ("run", "smoke"):
        sub = commands.add_parser(name)
        sub.add_argument("--base-url", required=True)
        sub.add_argument("--output", required=True, type=Path)
        sub.add_argument("--deadline", default=45, type=float)
        sub.add_argument("--workers", default=1, type=int)
        sub.add_argument("--seed", type=int)
        if name == "smoke":
            sub.add_argument("--fixture", type=Path, help="含已有 sessionId、requestId、可选 orderId/attemptId/checkInNo 的 JSON")
        if name == "run":
            sub.add_argument("--plan", required=True, type=Path)
            sub.add_argument("--session", required=True, type=int)
    args = parser.parse_args()
    if args.command == "plan":
        if args.count < 1 or args.copies < 1 or args.spacing_ms < 0:
            parser.error("count、copies 应为正数，spacing-ms 须非负")
        write_json(args.output, make_plan(args.seed, args.count, args.spacing_ms, args.token_env, args.action, args.copies))
    else:
        run(args)


if __name__ == "__main__":
    main()
