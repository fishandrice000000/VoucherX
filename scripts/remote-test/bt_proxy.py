"""隔离实验专用的回环协议代理。由运行器提供真实依赖端口和绝对故障窗口。"""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import struct
import time
from pathlib import Path
from urllib.parse import urlsplit


def emit(stream, event, **data):
    stream.write(json.dumps(dict(event=event, ns=time.time_ns(), **data), separators=(",", ":")) + "\n")


def mq_identity(frame):
    (marker,) = struct.unpack(">I", frame[:4])
    size = marker & 0xFFFFFF
    if marker >> 24 or size > len(frame) - 4:
        raise ValueError("非 JSON RocketMQ 帧")
    header = json.loads(frame[4 : 4 + size])
    if header["code"] not in (10, 310) or header.get("flag", 0) & 1:
        return None
    fields = header.get("extFields", {})
    props = dict(
        item.split("\x01", 1)
        for item in fields.get("i", fields.get("properties", "")).split("\x02")
        if item
    )
    if fields.get("b", fields.get("topic")) != "BeThere_TicketWork":
        return None
    raw = frame[4 + size :].decode()
    tag = props.get("TAGS")
    business = json.loads(raw).get("eventId") if tag == "PAYMENT_CONFIRMED" else raw
    if not business or props.get("KEYS") != business or props.get("BT_DELIVERY") not in ("first", "retry"):
        raise ValueError("实验消息缺少业务号或投递来源")
    return (
        {"LOCK_ORDER": "mq-lock", "ISSUE_TICKET": "mq-issue", "PAYMENT_NOTICE": "mq-notice",
         "PAYMENT_CONFIRMED": "mq-payment-confirmed"}[tag],
        business,
        props["BT_DELIVERY"],
    )


async def resp(reader):
    """保留 RESP2/3 原始帧，返回最外层命令各参数供目标判断。"""
    head = await reader.readuntil(b"\r\n")
    kind, length = head[:1], head[1:-2]
    if kind in (b"$", b"!", b"="):
        n = int(length)
        body = await reader.readexactly(n + 2) if n >= 0 else b""
        return head + body, body[:-2]
    if kind in (b"*", b"%", b"~", b">", b"|"):
        n = int(length) * (2 if kind in (b"%", b"|") else 1)
        parts = [await resp(reader) for _ in range(n)]
        return head + b"".join(raw for raw, _ in parts), [value for _, value in parts]
    if kind not in (b"+", b"-", b":", b",", b"#", b"_", b"("):
        raise ValueError("不支持的 RESP 帧")
    return head, length


class Links:
    def __init__(self, raw, events, fixture=False, final_payment=False):
        self.raw = raw
        self.events = events
        self.window = None
        self.whole_redis_connections = set()
        self.fixture = fixture
        self.final_payment = final_payment
        self.fixture_payments = set()

    def fixture_action(self, kind, payment, attempt):
        """按预登记的尝试准备渠道已收或待关闭原单，故障窗口切换后恢复原链路。"""
        path = self.raw / "fixture-wire.json"
        if not self.fixture or not path.is_file():
            return None
        policy = json.loads(path.read_text())
        if kind == "mock-lookup" and payment in policy.get("holdLookupPayments", []):
            emit(self.events, "fixture", kind=kind, id=payment, attemptId=attempt, action="hold-recovery")
            return "hold-recovery"
        if kind == "mock-callback" and attempt in policy.get("holdCallbackAttempts", []):
            emit(self.events, "fixture", kind=kind, id=payment, attemptId=attempt, action="hold-callback")
            return "hold-recovery"
        if not policy.get("holdRecovery"):
            return None
        action = None
        if kind == "mock-pay" and attempt in policy["paidAttempts"]:
            action = "lose-reply-after-payment"
        elif kind == "mock-pay" and attempt in policy["closeAttempts"]:
            action = "suppress-before-payment"
        elif payment in self.fixture_payments and kind in ("mock-lookup", "mock-close", "mock-callback"):
            action = "hold-recovery"
        if action:
            self.fixture_payments.add(payment)
            emit(self.events, "fixture", kind=kind, id=payment, attemptId=attempt, action=action)
        return action

    async def watch(self):
        plan = self.raw / "wire-window.json"
        while not plan.is_file():
            await asyncio.sleep(0.005)
        item = json.loads(plan.read_text())
        if item["endNs"] <= item["startNs"]:
            raise ValueError("代理故障窗为空")
        for name, stamp in (("window-open", item["startNs"]), ("window-close", item["endNs"])):
            await asyncio.sleep(max(0, (stamp - time.time_ns()) / 1e9))
            self.window = item["kind"] if name == "window-open" else None
            emit(self.events, name, kind=item["kind"])
            if self.window == "redis-all":
                for writer in list(self.whole_redis_connections):
                    writer.transport.abort()

    def wire(self, kind, key, origin=None, **extra):
        drop = self.window == kind or (self.window == "mock-all" and kind.startswith("mock-"))
        emit(self.events, "wire", kind=kind, id=key, origin=origin, blocked=drop, **extra)
        return drop

    async def bridge(self, reader, writer, port, protocol):
        upstream = None
        tasks = []
        try:
            if protocol == "redis-all":
                self.whole_redis_connections.add(writer)
                if self.wire("redis-all", None):
                    return
            remote, upstream = await asyncio.open_connection("127.0.0.1", port)

            async def copy(source, destination):
                while data := await source.read(65536):
                    destination.write(data)
                    await destination.drain()

            async def mq_send():
                while True:
                    prefix = await reader.readexactly(4)
                    (n,) = struct.unpack(">I", prefix)
                    if not 4 <= n <= 32 * 1024 * 1024:
                        raise ValueError("MQ 帧长错误")
                    frame = await reader.readexactly(n)
                    identity = mq_identity(frame)
                    if identity and self.wire(*identity):
                        continue
                    upstream.write(prefix + frame)
                    await upstream.drain()

            # RESP 有序回复。丢弃的命令不发往 Redis，超出真实客户端时限后补协议错误帧，
            # 使复用连接的后续回复仍按命令对齐。握手与所有健康回复直接取自本场 Redis。
            pending = asyncio.Queue()

            async def redis_send():
                while True:
                    raw, parts = await resp(reader)
                    reserve = (
                        isinstance(parts, list)
                        and len(parts) > 7
                        and parts[0].upper() in (b"EVAL", b"EVALSHA")
                        and parts[2:4] == [b"0", b"reserve"]
                    )
                    dropped = reserve and self.wire("redis-reserve", parts[7].decode())
                    if not dropped:
                        upstream.write(raw)
                        await upstream.drain()
                    await pending.put(time.monotonic() + 1.1 if dropped else None)

            async def redis_return():
                while True:
                    due = await pending.get()
                    if due is not None:
                        await asyncio.sleep(max(0, due - time.monotonic()))
                        writer.write(b"-ERR isolated evaluation timeout\r\n")
                    else:
                        raw, _ = await resp(remote)
                        writer.write(raw)
                    await writer.drain()

            send = {"mq": mq_send, "reserve": redis_send}.get(protocol)
            tasks = [
                asyncio.create_task(send() if send else copy(reader, upstream)),
                asyncio.create_task(redis_return() if protocol == "reserve" else copy(remote, writer)),
            ]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        except Exception as exc:
            emit(self.events, "error", kind=protocol, detail=repr(exc))
        finally:
            self.whole_redis_connections.discard(writer)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            writer.close()
            if upstream:
                upstream.close()

    async def http(self, reader, writer, port, callback=False):
        """平台→Mock 以及 Mock→平台走不同的监听口，保留原单、尝试及 HTTP 响应。"""
        try:
            line = await reader.readuntil(b"\r\n")
            method, path, _ = line.decode("ascii").strip().split(" ")
            fields = {}
            while (line := await reader.readuntil(b"\r\n")) != b"\r\n":
                key, val = line.decode("latin1").split(":", 1)
                fields[key.lower()] = val.strip()
            body = await reader.readexactly(int(fields.get("content-length", 0)))
            parts = urlsplit(path).path.strip("/").split("/")
            if callback:
                if method != "POST" or path != "/api/payment-notifications":
                    raise ValueError("非实验回调路径")
                msg = json.loads(body)
                statement = msg["statement"]
                kind, key, attempt = "mock-callback", statement["paymentId"], statement["attemptId"]
            else:
                if len(parts) < 2 or parts[0] != "payments":
                    raise ValueError("非实验支付路径")
                kind = "mock-" + (
                    "lookup" if len(parts) == 2 else "pay" if parts[2] == "attempts" else parts[2]
                )
                key, attempt = parts[1], parts[3] if len(parts) > 3 else None
            delay_response = self.window == "mock-final-pay" and kind == "mock-pay"
            if delay_response:
                emit(self.events, "final-delay-injected", kind=kind, id=key, attemptId=attempt)
            fixture = self.fixture_action(kind, key, attempt)
            if self.wire(kind, key, attemptId=attempt) or fixture in (
                "suppress-before-payment",
                "hold-recovery",
            ):
                await asyncio.sleep(1.25)
                return

            def forward():
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
                try:
                    headers = {
                        k: v for k, v in fields.items() if k in ("content-type", "bethere-attempt-encoding")
                    }
                    conn.request(method, path, body, headers)
                    reply = conn.getresponse()
                    return (
                        reply.status,
                        reply.reason,
                        reply.read(),
                        reply.getheader("Content-Type", "application/json"),
                    )
                finally:
                    conn.close()

            status, reason, data, mime = await asyncio.to_thread(forward)
            if self.final_payment:
                emit(self.events, "forwarded-response", kind=kind, id=key, attemptId=attempt, status=status)
            if delay_response:
                await asyncio.sleep(1.25)
            if fixture == "lose-reply-after-payment" and status == 200:
                emit(self.events, "fixture-response-lost", kind=kind, id=key, attemptId=attempt)
                await asyncio.sleep(1.25)
                return
            writer.write(
                f"HTTP/1.1 {status} {reason}\r\nContent-Type: {mime}\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode()
                + data
            )
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception as exc:
            emit(self.events, "error", kind="http", detail=repr(exc))
        finally:
            writer.close()


async def serve(args):
    http_ports = [] if args.no_payment_proxy else [28091, 28092]
    if http_ports:
        workers = ThreadPoolExecutor(max_workers=args.forward_workers, thread_name_prefix="bt-http-forward")
        asyncio.get_running_loop().set_default_executor(workers)
    with (args.out / "proxy.jsonl").open("x", buffering=1) as log:
        links = Links(args.out, log, fixture=args.fixture, final_payment=args.final_payment)
        servers = []
        try:
            listeners = [
                (32911, "127.0.0.1", lambda r, w: links.bridge(r, w, 32912, "mq")),
                (26390, "127.0.0.1", lambda r, w: links.bridge(r, w, 26389, "reserve")),
                (26391, "127.0.0.1", lambda r, w: links.bridge(r, w, 26389, "redis-all")),
            ]
            if http_ports:
                listeners.extend([
                    (28091, "127.0.0.1", lambda r, w: links.http(r, w, 28090)),
                    (28092, args.callback_bind, lambda r, w: links.http(r, w, 28089, callback=True)),
                ])
            for port, host, handler in listeners:
                servers.append(await asyncio.start_server(handler, host, port))
            ready = args.out / "proxy.ready.tmp"
            ready.write_text(json.dumps({"forwardWorkers": args.forward_workers if http_ports else 0, "paymentHttpListeners": http_ports}) + "\n")
            ready.replace(args.out / "proxy.ready")
            await links.watch()
            await asyncio.Event().wait()
        finally:
            for server in servers:
                server.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--callback-bind", required=True)
    parser.add_argument("--forward-workers", type=int, default=os.environ.get("BT_PROXY_FORWARD_WORKERS", "96"))
    parser.add_argument("--no-payment-proxy", action="store_true")
    parser.add_argument("--fixture", action="store_true")
    parser.add_argument("--final-payment", action="store_true")
    asyncio.run(serve(parser.parse_args()))
