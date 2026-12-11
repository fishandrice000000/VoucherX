"""bt-010 四进程共用同一时间原点；校准回包只在独立 CPU 上运行。"""

import asyncio
import collections
import functools
import json
import multiprocessing as mp
import os
import shutil
import time
from bt_drive_http import Client, log, until
from bt_plan import write_json


CPUS = (8, 12, 14, 16)
# 每核 64 槽。将查询和验票各留四槽，四条冻结流都能独立推进。
SLOTS = {"purchase": 52, "pending-get": 4, "issued-get": 4, "gate": 4}


def split_streams(rows):
    """每路单独在四核间轮转，各核所获该路到达数之差最多为 1。"""
    parts = [[] for _ in CPUS]
    seen = collections.Counter()
    for row in rows:
        action = row["action"]
        parts[seen[action] % len(CPUS)].append(row)
        seen[action] += 1
    return parts


def request(row, session):
    act, rid = row["action"], row["requestId"]
    if act == "purchase":
        return "POST", f"/api/sessions/{session}/purchase-requests", {"requestId": rid}
    if act == "gate":
        return (
            "POST",
            "/api/organizer/check-ins",
            {"ticketId": row["expectedTicketId"], "requestNo": row["checkInNo"]},
        )
    return "GET", f"/api/purchase-requests/{rid}", None


def _worker(cpu, rows, base, out, session, epoch, stop, ready, start, calibration, timeouts):
    os.sched_setaffinity(0, {cpu})

    async def run():
        client = Client(base, out, f"-cpu{cpu}", slots=64, timeouts=timeouts)
        pending = set()
        inflight = collections.Counter()
        errors = []
        counts = collections.Counter()

        async def send(row, planned):
            result = await client.call(
                row,
                row["action"],
                *request(row, session),
                planned=planned,
                lane=row["action"],
                primary=True,
                stop=stop,
            )
            if not result.get("omitted"):
                counts[row["action"] + "-sent"] += 1
                if result["status"] == (503 if row["action"] == "purchase" else 200):
                    counts[row["action"] + "-expected"] += 1

        def completed(action, task):
            pending.discard(task)
            inflight[action] -= 1
            if not task.cancelled() and task.exception():
                errors.append(repr(task.exception()))

        ready.put(cpu)
        start.wait(20)
        try:
            for row in rows:
                planned = epoch + row["offsetUs"] * 1000
                await until(planned)
                counts[row["action"] + "-planned"] += 1
                action = row["action"]
                if inflight[action] >= SLOTS[action]:
                    method, path, _ = request(row, session)
                    log(
                        client.events,
                        dict(
                            row,
                            plannedNs=planned,
                            method=method,
                            path=path,
                            sentNs=None,
                            returnedNs=None,
                            status=0,
                            body={},
                            serverReceivedAt=None,
                            omitted=True,
                            omissionReason="concurrency_full",
                        ),
                    )
                    continue
                job = asyncio.create_task(send(row, planned))
                pending.add(job)
                inflight[action] += 1
                job.add_done_callback(functools.partial(completed, action))
            if pending:
                await asyncio.gather(*pending)
            if errors:
                raise RuntimeError(errors[:3])
        finally:
            client.close()
        write_json(
            out / f"cpu{cpu}.json", dict(cpu=sorted(os.sched_getaffinity(0)), slots=SLOTS, counts=counts)
        )

    asyncio.run(run())


def stub(pipe, expected):
    os.sched_setaffinity(0, {18})

    async def handle(rd, wr):
        try:
            while True:
                header = await rd.readuntil(b"\r\n\r\n")
                length = next(
                    (
                        int(s.split(b":", 1)[1])
                        for s in header.split(b"\r\n")
                        if s.lower().startswith(b"content-length:")
                    ),
                    0,
                )
                payload = await rd.readexactly(length)
                route = header.split(b" ", 2)[1].decode()
                if route.startswith("/api/sessions/"):
                    status, answer, delay = b"503 Busy", {"code": "BUSY", "existingRequestId": None}, 0.004
                elif route == "/api/organizer/check-ins":
                    status, answer, delay = (
                        b"200 OK",
                        dict(json.loads(payload), checkedInAt="2026-01-01T00:00:00Z"),
                        0.020,
                    )
                else:
                    rid = route.rsplit("/", 1)[-1]
                    r = expected[rid]
                    state = "ISSUED" if r["action"] == "issued-get" else "AWAITING_PAYMENT"
                    order = dict(
                        id=r["expectedOrderId"],
                        purchaseRequestId=rid,
                        userId=r["accountId"],
                        sessionId=r["expectedSessionId"],
                        sourceBucketNo=1,
                        priceCents=18000,
                        lockedAt="2026-01-01T00:00:00Z",
                        paymentWindowSeconds=600,
                        paymentDeadline=r["expectedPaymentDeadline"],
                        status=state,
                        ticketId=r["expectedTicketId"],
                    )
                    status, answer, delay = (
                        b"200 OK",
                        dict(
                            requestId=rid,
                            status="SUCCEEDED",
                            progress=state,
                            sessionId=r["expectedSessionId"],
                            order=order,
                        ),
                        0.006,
                    )
                await asyncio.sleep(delay)
                raw = json.dumps(answer, separators=(",", ":")).encode()
                wr.write(
                    b"HTTP/1.1 "
                    + status
                    + b"\r\nContent-Type: application/json\r\nContent-Length: "
                    + str(len(raw)).encode()
                    + b"\r\n\r\n"
                    + raw
                )
                await wr.drain()
        except (EOFError, OSError):
            pass
        finally:
            wr.close()

    async def main():
        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        pipe.send((server.sockets[0].getsockname()[1], sorted(os.sched_getaffinity(0))))
        async with server:
            await server.serve_forever()

    asyncio.run(main())


def parallel(rows, base, out, session, epoch, seconds, calibration=False, *, timeouts=None):
    # Linux WSL 使用 fork 共享已冻结的大清单，子进程只创建各自的 HTTP 池。
    ctx = mp.get_context("fork")
    gate = ctx.Event()
    ready = ctx.Queue()
    workers = []
    try:
        for c, part in zip(CPUS, split_streams(rows)):
            worker = ctx.Process(
                target=_worker,
                args=(
                    c,
                    part,
                    base,
                    out,
                    session,
                    epoch,
                    epoch + seconds * 10**9,
                    ready,
                    gate,
                    calibration,
                    timeouts,
                ),
            )
            worker.start()
            workers.append(worker)
        if {ready.get(timeout=15) for _ in CPUS} != set(CPUS):
            raise RuntimeError("发生器未全部就绪")
        gate.set()
        for w in workers:
            w.join(max(8, (epoch - time.time_ns()) / 1e9 + seconds + 10))
            if w.exitcode != 0:
                raise RuntimeError(f"子发生器状态 {w.exitcode}")
    finally:
        for w in workers:
            if w.is_alive():
                w.terminate()
            w.join()
    for prefix in ("http", "actions"):
        with (out / f"{prefix}.jsonl").open("ab") as dst:
            for c in CPUS:
                part = out / f"{prefix}-cpu{c}.jsonl"
                with part.open("rb") as src:
                    shutil.copyfileobj(src, dst)
                part.unlink()
    if calibration:
        for c in CPUS:
            counts = json.loads((out / f"cpu{c}.json").read_text())["counts"]
            for act in ("purchase", "gate", "pending-get", "issued-get"):
                if counts.get(act + "-planned", 0) != counts.get(act + "-expected", 0):
                    raise ValueError("校准回包未完整送达")


def calibrate(rows, out, session, seconds):
    out.mkdir()
    ctx = mp.get_context("fork")
    read, write = ctx.Pipe(False)
    server = ctx.Process(
        target=stub, args=(write, {r["requestId"]: r for r in rows if r["action"].endswith("-get")})
    )
    server.start()
    try:
        if not read.poll(10):
            raise TimeoutError("CPU 18 回包器启动超时")
        port, mask = read.recv()
        write_json(out / "stub.json", {"cpus": mask})
        parallel(
            rows, f"http://127.0.0.1:{port}", out, session, time.time_ns() + 3_000_000_000, seconds, True
        )
    finally:
        server.terminate()
        server.join()
