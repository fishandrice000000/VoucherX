"""在容量业务试次前用独立回环服务检验同一组发生器的余量。"""

import asyncio
from collections import Counter, defaultdict
import heapq
import json
import multiprocessing
import os
import signal
import time

from bt_capacity_drive import NS, SLOTS, WORKER_CPUS, workers
from bt_drive_http import PURCHASE_RECEIPT, log
from bt_plan import make_row, regular, write_json


STUB_CPU = 18
PURCHASE_RATE = 675
GATE_RATE = 120
SECONDS = 15
POLLS = 4
DISPATCH_LIMIT_MS = 20
CALIBRATION_SESSION = 1
LOOPBACK_PURCHASE_START = 200_000
LOOPBACK_GATE_START = 50_000


def load(t):
    """保留每场种子，用独立索引生成回环购票和验票名册。"""
    return heapq.merge(
        (
            make_row(t, "purchase", i, offset, "formal")
            for i, offset in enumerate(regular(SECONDS, PURCHASE_RATE), LOOPBACK_PURCHASE_START)
        ),
        (
            dict(make_row(t, "gate", i, offset, "formal"), expectedTicketId=i + 100_000)
            for i, offset in enumerate(regular(SECONDS, GATE_RATE), LOOPBACK_GATE_START)
        ),
        key=lambda row: row["offsetUs"],
    )


def stub(pipe, out):
    os.sched_setaffinity(0, {STUB_CPU})
    orders = {}
    paths = {}

    with (out / "server.jsonl").open("x", buffering=1024 * 1024) as evidence:

        async def handle(reader, writer):
            try:
                while True:
                    head = (await reader.readuntil(b"\r\n\r\n")).decode("latin1").split("\r\n")
                    method, path, _ = head[0].split()
                    headers = {
                        k.lower(): v.strip() for k, v in (line.split(":", 1) for line in head[1:] if line)
                    }
                    content = await reader.readexactly(int(headers.get("content-length", 0)))
                    data = json.loads(content) if content else {}
                    received = time.time_ns()
                    action = headers.get("x-bethere-action-id")
                    record = dict(actionId=action, receivedNs=received, path=path, method=method, body=data)
                    log(evidence, dict(record, event="received"))
                    status = "200 OK"
                    extra = b""
                    if method == "POST" and path == f"/api/sessions/{CALIBRATION_SESSION}/purchase-requests":
                        rid = data["requestId"]
                        if rid in orders:
                            raise ValueError(f"重复购票 {rid}")
                        state = orders[rid] = dict(id=len(orders) + 1, polls=0, requestId=rid, paid=False)
                        paths[f"/api/orders/{state['id']}/payments"] = state
                        body = dict(requestId=rid, sessionId=CALIBRATION_SESSION)
                        extra = f"{PURCHASE_RECEIPT}: stub:{rid}\r\n".encode()
                        status, delay = "202 Accepted", 0.055
                    elif method == "GET" and path.startswith("/api/purchase-requests/"):
                        rid = path.rsplit("/", 1)[-1]
                        state = orders[rid]
                        if state["paid"] or headers.get(PURCHASE_RECEIPT.lower()) != "stub:" + rid:
                            raise ValueError(f"原号收据缺失或付款后仍轮询 {rid}")
                        state["polls"] += 1
                        locked = state["polls"] >= POLLS
                        body = dict(requestId=rid, progress="AWAITING_PAYMENT" if locked else "PENDING")
                        if locked:
                            body["order"] = {"id": state["id"]}
                        delay = 0.060
                    elif method == "POST" and path in paths:
                        state = paths[path]
                        if state["paid"] or state["polls"] != POLLS:
                            raise ValueError(f"重复付款或首次锁票前付款 {state['requestId']}")
                        state["paid"] = True
                        body = dict(attemptId=data["attemptId"])
                        delay = 0.145
                    elif method == "POST" and path == "/api/organizer/check-ins":
                        body = data
                        delay = 0.070
                    else:
                        raise ValueError(f"未知回环调用 {method} {path}")
                    await asyncio.sleep(delay)
                    payload = json.dumps(body, separators=(",", ":")).encode()
                    writer.write(
                        f"HTTP/1.1 {status}\r\nX-BeThere-Received-At: {received}\r\n"
                        f"Content-Length: {len(payload)}\r\n".encode() + extra + b"\r\n" + payload
                    )
                    await writer.drain()
                    log(evidence, dict(actionId=action, returnedNs=time.time_ns(), event="reply"))
            except asyncio.IncompleteReadError:
                pass
            except (ValueError, KeyError, OSError) as exc:
                log(evidence, dict(event="error", error=repr(exc), atNs=time.time_ns()))
            finally:
                writer.close()

        async def serve():
            loop = asyncio.get_running_loop()
            stop = asyncio.Event()
            loop.add_signal_handler(signal.SIGTERM, stop.set)
            server = await asyncio.start_server(handle, "127.0.0.1", 0, backlog=4096)
            async with server:
                pipe.send(dict(port=server.sockets[0].getsockname()[1], cpus=sorted(os.sched_getaffinity(0)),
                               pid=os.getpid()))
                pipe.close()
                await stop.wait()

        asyncio.run(serve())


def audit(out, plan, worker_evidence):
    from bt_score import distribution, jsonl

    primary = {r["actionId"]: r for r in plan}
    expected = dict(primary)
    for action_id, row in primary.items():
        if row["action"] != "purchase":
            continue
        for i in range(1, POLLS + 1):
            expected[f"{action_id}/poll-{i}"] = row
        expected[f"{action_id}/pay"] = row
    # 派生计划必须完整覆盖全部预期查询和付款，不能只统计已创建的动作。
    derived = list(jsonl(out / "actions.jsonl"))
    expected_derived = expected.keys() - primary.keys()
    sent = Counter()
    client_rows = {}
    received_rows = {}
    received = Counter()
    replied = Counter()
    delays = defaultdict(list)
    waits = defaultdict(list)
    failures = Counter()

    def check(key, condition):
        if not condition:
            failures[key] += 1

    check("derived-plans", Counter(r["actionId"] for r in derived) == Counter({aid: 1 for aid in expected_derived}))
    for row in jsonl(out / "server.jsonl"):
        if row["event"] == "received":
            received[row["actionId"]] += 1
            received_rows[row["actionId"]] = row
        elif row["event"] == "reply":
            replied[row["actionId"]] += 1
        else:
            failures["loopback-server-error"] += 1

    for row in jsonl(out / "http.jsonl"):
        aid = row["actionId"]
        check("one-raw-http-row", aid not in client_rows)
        client_rows[aid] = row
        sent[aid] += row["sentNs"] is not None
        original = expected.get(aid)
        check("original-identity", original and all(row[key] == original[key] for key in (
            "requestId", "accountId", "attemptId", "phase"
        )))
        if row["lane"] == "purchase":
            check("purchase-response", row["status"] == 202 and row["body"].get("requestId") == row["requestId"])
        elif row["lane"] == "follow":
            check("poll-response", row["status"] == 200 and row["body"].get("requestId") == row["requestId"]
                  and row.get("receiptSent"))
        elif row["lane"] == "payment":
            check("pay-response", row["status"] == 200 and row["body"].get("attemptId") == row["attemptId"])
        else:
            check("gate-response", row["status"] == 200 and row["body"] == row["requestBody"])
        receipt = received_rows.get(aid, {})
        check("http-receipt", row["sentNs"] is not None and
              row["serverReceivedAt"] == str(receipt.get("receivedNs")) and row["path"] == receipt.get("path"))
        if row["sentNs"] is not None:
            delays[row["lane"]].append((row["sentNs"] - row["plannedNs"]) / 1e6)
            waits[row["lane"]].append((row["slotAcquiredNs"] - row["slotQueuedNs"]) / 1e6)
    all_expected = Counter({aid: 1 for aid in expected})
    check("sent-or-missing", sent == all_expected)
    check("server-receipt-count", received == all_expected)
    check("server-reply-count", replied == all_expected)
    check("exact-client-set", client_rows.keys() == expected.keys())
    for row in derived:
        aid = row["actionId"]
        parent, _, action = aid.partition("/")
        if action.startswith("poll-"):
            pos = int(action.removeprefix("poll-"))
            previous = parent if pos == 1 else f"{parent}/poll-{pos - 1}"
            interval = 250_000_000
        elif action == "pay":
            previous = f"{parent}/poll-{POLLS}"
            interval = 0
        else:
            continue
        prior = client_rows.get(previous, {}).get("returnedNs")
        actual = client_rows.get(aid, {}).get("plannedNs")
        check("derived-action-schedule", prior is not None and actual == row["plannedNs"] == prior + interval)
    check("workers-exit", len(worker_evidence) == len(WORKER_CPUS) and all(
        row["exitCode"] == 0 for row in worker_evidence
    ))
    result = {}
    for lane in SLOTS:
        lag = distribution(delays[lane], DISPATCH_LIMIT_MS)
        wait = distribution(waits[lane], DISPATCH_LIMIT_MS)
        peaks = [r["result"].get("laneStats", {}).get(lane, {}).get("peakInflight", 0) for r in worker_evidence]
        check(f"{lane}-dispatch-p99", lag["n"] and 0 <= lag["p99"] <= DISPATCH_LIMIT_MS)
        check(f"{lane}-concurrency", peaks and min(peaks) > 1)
        result[lane] = dict(dispatchLagMs=lag, slotWaitMs=wait, peakInflightByWorker=peaks)
    return dict(
        passed=not failures, failures=dict(failures), lanes=result, expected=len(expected),
        actualSent=sum(sent.values()), actualServerReceived=sum(received.values()), actualReplies=sum(replied.values())
    )


async def calibrate(client, t, slots):
    out = client / "calibration"
    out.mkdir()
    plan = list(load(t))
    with (out / "plan.jsonl").open("x") as stream:
        for row in plan:
            log(stream, row)
    ctx = multiprocessing.get_context("spawn")
    reader, writer = ctx.Pipe(False)
    process = ctx.Process(target=stub, args=(writer, out))
    report = dict(
        purchasePerSecond=PURCHASE_RATE,
        gatePerSecond=GATE_RATE,
        formalSeconds=SECONDS,
        pollsPerPurchase=POLLS,
        dispatchP99LimitMs=DISPATCH_LIMIT_MS,
        expectedStubCpu=STUB_CPU,
        slotLimitsPerWorker=slots,
    )
    result = []
    failure = None
    try:
        process.start()
        writer.close()
        deadline = time.monotonic() + 15
        while not reader.poll():
            if process.exitcode is not None:
                raise RuntimeError(f"回环进程提前退出 {process.exitcode}")
            if time.monotonic() >= deadline:
                raise TimeoutError("未收到回环服务就绪回执")
            await asyncio.sleep(0.02)
        info = reader.recv()
        report["loopback"] = info
        if info["cpus"] != [STUB_CPU]:
            raise ValueError(f"回环响应进程亲和性不符 {info}")
        trial = dict(t, load=dict(t["load"], warmupSeconds=0, formalSeconds=SECONDS, valleySeconds=0))
        result = await workers(out, trial, plan, f"http://127.0.0.1:{info['port']}",
                               CALIBRATION_SESSION, CALIBRATION_SESSION, 1, slots, dict(prepStartNs=time.time_ns()))
    except Exception as exc:
        failure = repr(exc)
    finally:
        writer.close()
        reader.close()
        if process.pid is not None:
            if process.is_alive():
                process.terminate()
            process.join(timeout=5)
            if process.is_alive():
                process.kill()
                process.join()
        report["stubExitCode"] = process.exitcode
        if failure is None:
            try:
                report.update(audit(out, plan, result))
            except Exception as exc:
                failure = repr(exc)
        report["error"] = failure
        report["pass"] = report.pop("passed", False) and process.exitcode == 0 and failure is None
        write_json(client / "calibration.json", report)
    if not report["pass"]:
        raise RuntimeError("容量回环校准未通过，见 client/calibration.json")
