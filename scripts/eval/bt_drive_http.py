"""本机 HTTP/1.1 发生器，复用连接并为各路调用独立限制在途量。"""

import asyncio
import collections
from concurrent.futures import ThreadPoolExecutor
import functools
import json
import math
import socket
import time
from urllib.parse import urlsplit
from bt_plan import HTTP_TIMEOUT_MS, ORGANIZER, PAYMENT_HTTP_TIMEOUT_MS, actor_token, payment_post

token = functools.lru_cache(maxsize=65536)(actor_token)
PURCHASE_RECEIPT = "X-BeThere-Receipt"


class SourceSockets:
    """在专用线程准备未连接的源地址 socket，供 HTTP 循环按需连接。"""

    def __init__(self, source_ip, reserve, *, defer_port=False):
        self.source = (source_ip, 0)
        self.defer_port = defer_port
        self.reserve = reserve
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="capacity-bind")
        self.prepared = collections.deque(self.executor.submit(self.bind) for _ in range(reserve))
        self.bind_ms = []
        self.bind_waits = 0
        self.peak_checked_out = 0
        self.closed = False

    def bind(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            start = time.monotonic_ns()
            if self.defer_port:
                # 允许内核在 connect 时分配端口，避免串行补位向 WSL 逐个预留闲置端口。
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_BIND_ADDRESS_NO_PORT, 1)
            sock.bind(self.source)
            elapsed = (time.monotonic_ns() - start) / 1e6
            sock.setblocking(False)
            return sock, elapsed
        except BaseException:
            sock.close()
            raise

    async def preload(self):
        await asyncio.gather(*(asyncio.wrap_future(future) for future in self.prepared))

    @staticmethod
    def discard(future):
        if not future.cancelled() and future.exception() is None:
            future.result()[0].close()

    async def take(self):
        future = self.prepared.popleft()
        self.peak_checked_out = max(self.peak_checked_out, self.reserve - len(self.prepared))
        self.bind_waits += not future.done()
        try:
            sock, bind_ms = await asyncio.wrap_future(future)
        except BaseException:
            future.add_done_callback(self.discard)
            self.replace_closed()
            raise
        self.bind_ms.append(bind_ms)
        return sock

    def replace_closed(self):
        # 已借出的连接与预绑库存使用同一预算，只在该连接关闭或取用失败后补位。
        if not self.closed:
            self.prepared.append(self.executor.submit(self.bind))

    def stats(self):
        values = sorted(self.bind_ms)
        return dict(acquired=len(values), waits=self.bind_waits,
                    peakCheckedOut=self.peak_checked_out,
                    p99Ms=values[math.ceil(len(values) * .99) - 1] if values else None,
                    maxMs=values[-1] if values else None)

    def close(self):
        self.closed = True
        while self.prepared:
            future = self.prepared.popleft()
            if not future.cancel():
                future.add_done_callback(self.discard)
        self.executor.shutdown()


class Http:
    def __init__(self, url, *, source_ip=None, defer_port=False):
        u = urlsplit(url)
        if u.scheme != "http" or u.hostname not in ("localhost", "127.0.0.1"):
            raise ValueError("仅支持本机实验 HTTP 入口")
        self.host, self.port = u.hostname, u.port or 80
        self.source_ip = source_ip
        self.defer_port = defer_port
        self.sources = None
        self.idle = []

    async def prepare_source_sockets(self, reserve):
        self.sources = SourceSockets(self.source_ip, reserve, defer_port=self.defer_port)
        await self.sources.preload()

    async def connect_source_socket(self):
        sock = await self.sources.take()
        try:
            await asyncio.get_running_loop().sock_connect(sock, (self.host, self.port))
            return await asyncio.open_connection(sock=sock)
        except BaseException:
            sock.close()
            self.sources.replace_closed()
            raise

    def discard_connection(self, writer):
        writer.close()
        if self.sources:
            self.sources.replace_closed()

    async def request(self, method, path, headers, body, clock, stop, *, before_send=None):
        while self.idle:
            reader, writer = self.idle.pop()
            if not reader.at_eof():
                break
            self.discard_connection(writer)
        else:
            if self.source_ip:
                reader, writer = await self.connect_source_socket()
            else:
                reader, writer = await asyncio.open_connection(self.host, self.port)
        reusable = False
        try:
            raw = b"" if body is None else json.dumps(body, separators=(",", ":")).encode()
            head = f"{method} {path} HTTP/1.1\r\nHost: {self.host}:{self.port}\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\n"
            if before_send:
                await before_send()
            if self.source_ip:
                wire = (head + "".join(f"{k}: {v}\r\n" for k, v in headers.items()) + "\r\n").encode() + raw
                clock["socketReadyNs"] = time.time_ns()
                if stop and clock["socketReadyNs"] >= stop:
                    reusable = True
                    return 0, {"omitted": True}, None
                writer.write(wire)
                # 写入本地 TCP 传输后记时，服务器收到的时刻另由服务器写入回执。
                clock["sentNs"] = time.time_ns()
            else:
                clock["sentNs"] = time.time_ns()
                if stop and clock["sentNs"] >= stop:
                    clock["sentNs"] = None
                    reusable = True
                    return 0, {"omitted": True}, None
                writer.write(
                    (head + "".join(f"{k}: {v}\r\n" for k, v in headers.items()) + "\r\n").encode() + raw
                )
            await writer.drain()
            lines = (await reader.readuntil(b"\r\n\r\n")).decode("latin1").split("\r\n")
            status = int(lines[0].split()[1])
            fields = {k.lower(): v.strip() for k, v in (l.split(":", 1) for l in lines[1:] if l)}
            if "chunked" in fields.get("transfer-encoding", ""):
                chunks = []
                while size := int((await reader.readline()).split(b";")[0].strip(), 16):
                    chunks.append(await reader.readexactly(size))
                    if await reader.readexactly(2) != b"\r\n":
                        raise ValueError("分块响应无结束符")
                while (tail := await reader.readline()) and tail != b"\r\n":
                    pass
                raw = b"".join(chunks)
            elif "content-length" in fields:
                raw = await reader.readexactly(int(fields["content-length"]))
            elif status in (204, 304):
                raw = b""
            else:
                raw = await reader.read()
                fields["connection"] = "close"
            try:
                result = json.loads(raw) if raw else {}
            except (UnicodeDecodeError, ValueError):
                result = {"raw": raw.decode(errors="replace")}
            if status == 202 and (receipt := fields.get(PURCHASE_RECEIPT.lower())):
                clock["purchaseReceipt"] = receipt
            reusable = fields.get("connection", "").lower() != "close"
            return status, result, fields.get("x-bethere-received-at")
        finally:
            if reusable:
                self.idle.append((reader, writer))
            else:
                self.discard_connection(writer)

    def close(self):
        for _, writer in self.idle:
            writer.close()
        self.idle.clear()
        if self.sources:
            self.sources.close()


def log(f, d):
    f.write(json.dumps(d, ensure_ascii=False, separators=(",", ":")) + "\n")


class Client:
    def __init__(self, url, out, suffix="", slots=256, *, follow_slots=None, purchase_slots=None,
                 payment_slots=None, capacity_slots=None, source_ip=None, evidence=None, timeouts=None, defer_port=False):
        self.http = Http(url, source_ip=source_ip, defer_port=defer_port)
        self.evidence = evidence
        self.timeouts = timeouts or {"default": HTTP_TIMEOUT_MS, "payment": PAYMENT_HTTP_TIMEOUT_MS}
        self.events = (out / f"http{suffix}.jsonl").open("x", buffering=256 * 1024) if not evidence else None
        self.plans = (out / f"actions{suffix}.jsonl").open("x", buffering=256 * 1024) if not evidence else None
        self.slot = collections.defaultdict(lambda: asyncio.Semaphore(slots))
        if purchase_slots is not None:
            self.slot["purchase"] = asyncio.Semaphore(purchase_slots)
        if payment_slots is None:
            payment_slots = 128 if slots == 256 else slots
        self.slot["payment"] = asyncio.Semaphore(payment_slots)
        if follow_slots is not None:
            self.slot["follow"] = asyncio.Semaphore(follow_slots)
        self.capacity = capacity_slots
        self.inflight = collections.Counter()
        self.peaks = collections.Counter()
        if self.capacity:
            self.slot.update({name: asyncio.Semaphore(cap) for name, cap in self.capacity.items()})
        self.get_locks = {}
        self.purchase_receipts = {}
        self.counters = collections.Counter()
        self.ctl = 0
        self.out = out

    def close(self):
        if not self.evidence:
            self.events.close()
            self.plans.close()
        self.http.close()

    def record(self, stream, row):
        if self.evidence:
            self.evidence.write(stream, row)
        else:
            log(self.plans if stream == "actions" else self.events, row)

    async def control(self, method, path, body=None):
        self.ctl += 1
        r = {
            "requestId": None,
            "accountId": ORGANIZER,
            "phase": "control",
            "action": "control",
            "actionId": f"control-{self.ctl}",
        }
        return await self.call(r, "control", method, path, body)

    async def call(
        self,
        row,
        action,
        method,
        path,
        body=None,
        *,
        planned=None,
        lane=None,
        headers=None,
        primary=False,
        stop=None,
        before_send=None,
        record_cancelled=False,
    ):
        identity = row["actionId"] if primary else row["actionId"] + "/" + action
        if not primary:
            self.counters[identity] += 1
            if self.counters[identity] > 1:
                identity += f"#{self.counters[identity]}"
        now = time.time_ns()
        planned = planned if planned is not None else now
        record = dict(row, action=action, actionId=identity, plannedNs=planned, method=method, path=path)
        timeout_ms = self.timeouts["payment" if payment_post(method, path) else "default"]
        record["clientTimeoutMs"] = timeout_ms
        if path.startswith("/internal/eval/") or path == "/api/organizer/check-ins":
            record["requestBody"] = body
        if not primary:
            self.record("actions", record)
        if planned > now:
            await until(planned)
        actual_lane = lane or action
        if self.capacity and actual_lane not in self.capacity:
            raise ValueError(f"未知容量发压分路 {actual_lane}")
        dispatch = time.time_ns() if self.capacity else None
        target = ORGANIZER if path.startswith("/api/organizer/") else row["accountId"]
        headers = {
            "Authorization": "Bearer " + token(target),
            "X-BeThere-Action-Id": identity,
            **(headers or {}),
        }
        receipt_key = (target, row["requestId"])
        original_get = method == "GET" and path == f"/api/purchase-requests/{row['requestId']}"
        receipt_to_send = self.purchase_receipts.get(receipt_key) if original_get else None
        if receipt_to_send:
            headers[PURCHASE_RECEIPT] = receipt_to_send
        lock = (
            self.get_locks.setdefault(row["requestId"], asyncio.Lock())
            if not self.capacity and method == "GET" and path.startswith("/api/purchase-requests/")
            else asyncio.Lock()
        )
        queued = time.time_ns() if self.capacity else None
        async with lock, self.slot[actual_lane]:
            sent = time.time_ns()
            timing = {}
            if self.capacity:
                timing = dict(lane=actual_lane, dispatchNs=dispatch, slotQueuedNs=queued, slotAcquiredNs=sent)
            if stop and sent >= stop:
                self.record(
                    "http",
                    dict(
                        record,
                        **timing,
                        sentNs=None,
                        returnedNs=None,
                        status=0,
                        body={},
                        serverReceivedAt=None,
                        omitted=True,
                    ),
                )
                return {"status": 0, "body": {}, "omitted": True}
            clock = {"sentNs": None}
            if self.capacity:
                self.inflight[actual_lane] += 1
                self.peaks[actual_lane] = max(self.peaks[actual_lane], self.inflight[actual_lane])
            cancelled = None
            try:
                if self.capacity:
                    async with asyncio.timeout(timeout_ms / 1000):
                        status, reply, server = await self.http.request(method, path, headers, body, clock, stop)
                elif record_cancelled:
                    async with asyncio.timeout(timeout_ms / 1000):
                        status, reply, server = await self.http.request(
                            method, path, headers, body, clock, stop, before_send=before_send
                        )
                else:
                    status, reply, server = await asyncio.wait_for(
                        self.http.request(method, path, headers, body, clock, stop), timeout_ms / 1000
                    )
            except asyncio.CancelledError as exc:
                if not record_cancelled:
                    raise
                cancelled = exc
                status, reply, server = 0, {"error": "CancelledError"}, None
            except (OSError, asyncio.TimeoutError, EOFError, ValueError) as exc:
                status, reply, server = 0, {"error": type(exc).__name__}, None
                if self.capacity:
                    reply.update(errno=getattr(exc, "errno", None), detail=str(exc)[:256])
            finally:
                if self.capacity:
                    self.inflight[actual_lane] -= 1
            result = dict(
                record,
                **timing,
                sentNs=clock["sentNs"],
                returnedNs=time.time_ns(),
                status=status,
                body=reply,
                serverReceivedAt=server,
                omitted=clock["sentNs"] is None,
                connectionFailed=clock["sentNs"] is None and not reply.get("omitted") and cancelled is None,
            )
            if cancelled is not None:
                result["cancelled"] = True
            if self.capacity:
                result["socketReadyNs"] = clock.get("socketReadyNs")
            if (status == 202 and method == "POST" and path.endswith("/purchase-requests")
                    and isinstance(reply, dict) and reply.get("requestId") == row["requestId"]
                    and (receipt := clock.get("purchaseReceipt"))):
                self.purchase_receipts[receipt_key] = receipt
                result["receiptReceived"] = True
            if receipt_to_send and clock["sentNs"] is not None:
                result["receiptSent"] = True
            self.record("http", result)
            if cancelled is not None:
                raise cancelled
            return result


async def until(ns):
    await asyncio.sleep(max(0, (ns - time.time_ns()) / 1e9))
