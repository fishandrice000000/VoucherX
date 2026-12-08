"""D3 的多进程开环发生器，每个进程使用独立 CPU 和 HTTP 连接。"""
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import gc
from http.client import HTTPConnection, HTTPException
import json
import multiprocessing
import os
import threading
import time

from evidence import percentile
from run import CLAIM_PATH, REDEEM_PATH, iso, require_cpu_mask

CONTEXT = multiprocessing.get_context("spawn")
LATE_S = .1
TAIL_S = .02


def target(row):
    if row["kind"] == "claim":
        return CLAIM_PATH.format(row["activity"]), row["user"], {"requestId": row["request_id"]}
    if row["kind"] == "get":
        return "/api/claims/" + row["request_id"], row["user"], None
    return REDEEM_PATH, "merchant", {"couponId": row["coupon"], "requestNo": row["request_no"]}


def send(transport, local, row, origin, end, slots):
    try:
        port, token, timeout = transport
        path, role, body = target(row)
        headers = {"Authorization": f"Bearer {token}-{role}", "Content-Type": "application/json"}
        payload = json.dumps(body).encode() if body is not None else None
        conn = getattr(local, "connection", None)
        if conn is None:
            conn = local.connection = HTTPConnection("127.0.0.1", port, timeout=timeout)
        start = time.monotonic()
        lag = start - origin - row["offset"]
        if start >= end or lag > LATE_S:
            return dict(row, sent=False, dispatch_lag_ms=lag * 1000, omission_reason="worker_late")
        sent_at = iso(timespec="microseconds")
        try:
            conn.request("GET" if body is None else "POST", path, body=payload, headers=headers)
            response = conn.getresponse()
            status, answer = response.status, json.loads(response.read())
        except (HTTPException, OSError, ValueError) as error:
            conn.close()
            status, answer = None, {"transport_error": str(error)}
        return dict(row, sent=True, status=status, body=answer, start_s=start - origin,
                    done_s=time.monotonic() - origin, sent_at=sent_at, reply_at=iso(timespec="microseconds"))
    finally:
        slots.release()


def drive(control, cpu, rows, transport, seconds, concurrency):
    os.sched_setaffinity(0, {cpu})
    require_cpu_mask(os.sched_getaffinity(0), {cpu}, "D3 worker")
    # 回执和 Future 存活到窗口结束，避免在发流线程持有 GIL 时反复扫描这批对象。
    gc.collect()
    gc.disable()
    slots = threading.BoundedSemaphore(concurrency)
    local = threading.local()
    control.send({"cpu": cpu, "pid": os.getpid(), "concurrency": concurrency})
    origin = control.recv()
    end = origin + seconds
    futures, omitted = [], []
    with ThreadPoolExecutor(concurrency) as pool:
        for row in rows:
            due = origin + row["offset"]
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            now = time.monotonic()
            lag = now - due
            if now >= end or lag > LATE_S:
                omitted.append(dict(row, sent=False, dispatch_lag_ms=lag * 1000, omission_reason="dispatch_late"))
            elif not slots.acquire(blocking=False):
                omitted.append(dict(row, sent=False, dispatch_lag_ms=lag * 1000, omission_reason="concurrency_full"))
            else:
                futures.append(pool.submit(send, transport, local, row, origin, end, slots))
    control.send(omitted + [future.result() for future in futures])


def receive(pipe, limit):
    if not pipe.poll(limit):
        raise RuntimeError("多进程发生器未按时返回")
    return pipe.recv()


def sleep_until(at):
    time.sleep(max(0, at - time.monotonic()))


def run_parallel(rows, seconds, cpus, port, token, timeout, concurrency, capture=None):
    cpus = sorted(cpus)
    if len(cpus) > concurrency or concurrency % len(cpus):
        raise ValueError("D3 总并发必须能按发生器 CPU 平分")
    # 全部流量仍落在 60 秒窗内，末尾保留 20ms 给最后一条计划的线程调度。
    sequence = [dict(r, offset=r["offset"] * (seconds - TAIL_S) / seconds) for r in rows]
    workers = []
    try:
        for index, cpu in enumerate(cpus):
            parent, child = CONTEXT.Pipe()
            proc = CONTEXT.Process(target=drive, args=(child, cpu, sequence[index::len(cpus)],
                                   (port, token, timeout), seconds, concurrency // len(cpus)))
            proc.start()
            child.close()
            workers.append((proc, parent))
        masks = [receive(pipe, 30) for _, pipe in workers]
        wall, steady = datetime.now(timezone.utc), time.monotonic()
        utc_start = wall + timedelta(seconds=.5)
        origin = steady + .5
        for _, pipe in workers:
            pipe.send(origin)
        measures = capture(origin) if capture else (sleep_until(origin + seconds) or {})
        window = dict(window_start_at=iso(utc_start, timespec="microseconds"),
                      window_end_at=iso(utc_start + timedelta(seconds=seconds), timespec="microseconds"), **measures)
        replies = [row for _, pipe in workers for row in receive(pipe, timeout + 30)]
        for proc, _ in workers:
            proc.join(timeout=3)
            if proc.exitcode != 0:
                raise RuntimeError(f"发生器进程 {proc.pid} 退出码 {proc.exitcode}")
        return sorted(replies, key=lambda r: r["offset"]), window, masks
    finally:
        for proc, pipe in workers:
            pipe.close()
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=3)


def summary(replies, seconds, workers):
    channels = {}
    for kind in ("claim", "get", "redeem"):
        planned = [r for r in replies if r["kind"] == kind]
        sent = [r for r in planned if r["sent"]]
        by_second = Counter(int(r["start_s"]) for r in sent if 0 <= r["start_s"] < seconds)
        channels[kind] = dict(planned=len(planned), sent=len(sent), in_window=sum(by_second.values()),
                              sent_per_second=[by_second[s] for s in range(seconds)],
                              lag_p99_ms=percentile([1000 * (r["start_s"] - r["offset"]) for r in sent]),
                              omissions=dict(Counter(r["omission_reason"] for r in planned if not r["sent"])),
                              statuses=dict(Counter(str(r["status"]) for r in sent)))
    return dict(workers=workers, channels=channels)


async def reply_stub(reader, writer):
    try:
        while first := await reader.readline():
            method, path, _ = first.decode().split()
            length = 0
            while header := await reader.readline():
                if header == b"\r\n":
                    break
                name, _, value = header.partition(b":")
                if name.lower() == b"content-length":
                    length = int(value)
            body = json.loads(await reader.readexactly(length)) if length else {}
            if method == "GET":
                status = b"200 OK"
                rid = path.rsplit("/", 1)[-1]
                answer = dict(requestId=rid, activityId=1, status="SUCCEEDED",
                              coupon=dict(id=1, userId=2, claimRequestId=rid, activityId=1,
                                          grantedAt="2026-01-01T00:00:00Z"))
                delay = .006
            elif path == REDEEM_PATH:
                status = b"200 OK"
                answer = dict(**body, redeemedAt="2026-01-01T00:00:00Z")
                delay = .02
            else:
                status = b"503 Service Unavailable"
                answer = dict(code="BUSY", existingRequestId=None)
                delay = .004
            await asyncio.sleep(delay)
            data = json.dumps(answer).encode()
            writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Type: application/json\r\nContent-Length: "
                         + str(len(data)).encode() + b"\r\n\r\n" + data)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


def serve(control, cpu):
    os.sched_setaffinity(0, {cpu})
    require_cpu_mask(os.sched_getaffinity(0), {cpu}, "D3 HTTP stub")
    gc.disable()

    async def loop():
        async with await asyncio.start_server(reply_stub, "127.0.0.1", 0) as server:
            control.send(server.sockets[0].getsockname()[1])
            await server.serve_forever()

    asyncio.run(loop())


@contextmanager
def stub(cpu):
    parent, child = CONTEXT.Pipe(duplex=False)
    proc = CONTEXT.Process(target=serve, args=(child, cpu))
    proc.start()
    child.close()
    try:
        yield receive(parent, 15)
    finally:
        parent.close()
        proc.terminate()
        proc.join(timeout=3)
