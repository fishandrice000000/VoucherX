"""本机 HTTP/1.1 发生器，复用连接并为各路调用独立限制在途量。"""

import asyncio
import collections
import functools
import json
import time
from urllib.parse import urlsplit
from bt_plan import ORGANIZER, actor_token

token = functools.lru_cache(maxsize=65536)(actor_token)
PURCHASE_RECEIPT = "X-BeThere-Receipt"


class Http:
    def __init__(self, url):
        u = urlsplit(url)
        if u.scheme != "http" or u.hostname not in ("localhost", "127.0.0.1"):
            raise ValueError("仅支持本机实验 HTTP 入口")
        self.host, self.port = u.hostname, u.port or 80
        self.idle = []

    async def request(self, method, path, headers, body, clock, stop):
        while self.idle:
            reader, writer = self.idle.pop()
            if not reader.at_eof():
                break
            writer.close()
        else:
            reader, writer = await asyncio.open_connection(self.host, self.port)
        try:
            raw = b"" if body is None else json.dumps(body, separators=(",", ":")).encode()
            head = f"{method} {path} HTTP/1.1\r\nHost: {self.host}:{self.port}\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\n"
            clock["sentNs"] = time.time_ns()
            if stop and clock["sentNs"] >= stop:
                clock["sentNs"] = None
                self.idle.append((reader, writer))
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
            if fields.get("connection", "").lower() == "close":
                writer.close()
            else:
                self.idle.append((reader, writer))
            try:
                result = json.loads(raw) if raw else {}
            except (UnicodeDecodeError, ValueError):
                result = {"raw": raw.decode(errors="replace")}
            if status == 202 and (receipt := fields.get(PURCHASE_RECEIPT.lower())):
                clock["purchaseReceipt"] = receipt
            return status, result, fields.get("x-bethere-received-at")
        except BaseException:
            writer.close()
            raise

    def close(self):
        for _, writer in self.idle:
            writer.close()
        self.idle.clear()


def log(f, d):
    f.write(json.dumps(d, ensure_ascii=False, separators=(",", ":")) + "\n")


class Client:
    def __init__(self, url, out, suffix="", slots=256, *, follow_slots=None, purchase_slots=None, payment_slots=None):
        self.http = Http(url)
        self.events = (out / f"http{suffix}.jsonl").open("x", buffering=256 * 1024)
        self.plans = (out / f"actions{suffix}.jsonl").open("x", buffering=256 * 1024)
        self.slot = collections.defaultdict(lambda: asyncio.Semaphore(slots))
        if purchase_slots is not None:
            self.slot["purchase"] = asyncio.Semaphore(purchase_slots)
        if payment_slots is None:
            payment_slots = 128 if slots == 256 else slots
        self.slot["payment"] = asyncio.Semaphore(payment_slots)
        if follow_slots is not None:
            self.slot["follow"] = asyncio.Semaphore(follow_slots)
        self.get_locks = {}
        self.purchase_receipts = {}
        self.counters = collections.Counter()
        self.ctl = 0
        self.out = out

    def close(self):
        self.events.close()
        self.plans.close()
        self.http.close()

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
    ):
        identity = row["actionId"] if primary else row["actionId"] + "/" + action
        if not primary:
            self.counters[identity] += 1
            if self.counters[identity] > 1:
                identity += f"#{self.counters[identity]}"
        now = time.time_ns()
        planned = planned if planned is not None else now
        record = dict(row, action=action, actionId=identity, plannedNs=planned, method=method, path=path)
        if path.startswith("/internal/eval/") or path == "/api/organizer/check-ins":
            record["requestBody"] = body
        if not primary:
            log(self.plans, record)
        if planned > now:
            await until(planned)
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
            if method == "GET" and path.startswith("/api/purchase-requests/")
            else asyncio.Lock()
        )
        async with lock, self.slot[lane or action]:
            sent = time.time_ns()
            if stop and sent >= stop:
                log(
                    self.events,
                    dict(
                        record,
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
            try:
                status, reply, server = await asyncio.wait_for(
                    self.http.request(method, path, headers, body, clock, stop), 4
                )
            except (OSError, asyncio.TimeoutError, EOFError, ValueError) as exc:
                status, reply, server = 0, {"error": type(exc).__name__}, None
            result = dict(
                record,
                sentNs=clock["sentNs"],
                returnedNs=time.time_ns(),
                status=status,
                body=reply,
                serverReceivedAt=server,
                omitted=clock["sentNs"] is None,
                connectionFailed=clock["sentNs"] is None and not reply.get("omitted"),
            )
            if (status == 202 and method == "POST" and path.endswith("/purchase-requests")
                    and isinstance(reply, dict) and reply.get("requestId") == row["requestId"]
                    and (receipt := clock.get("purchaseReceipt"))):
                self.purchase_receipts[receipt_key] = receipt
                result["receiptReceived"] = True
            if receipt_to_send and clock["sentNs"] is not None:
                result["receiptSent"] = True
            log(self.events, result)
            return result


async def until(ns):
    await asyncio.sleep(max(0, (ns - time.time_ns()) / 1e9))
