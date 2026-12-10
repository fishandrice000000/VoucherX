"""协议级离线接线夹具，只有单帧及单笔请求。"""

import asyncio
import io
import json
import struct
import tempfile
import time
import unittest
from pathlib import Path
from bt_proxy import Links, mq_identity, resp


def send_frame(kind, origin):
    props = f"TAGS\x01{kind}\x02KEYS\x01R1\x02BT_DELIVERY\x01{origin}\x02"
    h = json.dumps({"code": 310, "extFields": {"b": "BeThere_TicketWork", "i": props}}).encode()
    return struct.pack(">I", len(h)) + h + b"R1"


class PaymentEventWireTest(unittest.TestCase):
    def test_payment_event_body_uses_original_event_key(self):
        import struct
        from bt_proxy import mq_identity

        key = "payment-confirmed:40f84049-7e79-4577-9547-87dfb237f121"
        props = "\x02".join(("KEYS\x01" + key, "TAGS\x01PAYMENT_CONFIRMED", "BT_DELIVERY\x01retry"))
        header = json.dumps({"code": 310, "extFields": {"b": "BeThere_TicketWork", "i": props}}).encode()
        frame_header = struct.pack(">I", len(header)) + header
        body = json.dumps({"eventId": key, "eventVersion": 1}).encode()
        self.assertEqual(("mq-payment-confirmed", key, "retry"), mq_identity(frame_header + body))
        with self.assertRaises(ValueError):
            mq_identity(frame_header + b'{"eventId":"different"}')


class ProxyTest(unittest.IsolatedAsyncioTestCase):
    async def test_redis_multibulk_and_resp3_handshake(self):
        r = asyncio.StreamReader()
        for raw, expected in [
            (b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n", [b"GET", b"a"]),
            (b"%1\r\n+proto\r\n:3\r\n", [b"proto", b"3"]),
        ]:
            r.feed_data(raw)
            self.assertEqual((raw, expected), await resp(r))

    async def test_mq_origin_and_selective_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            start = time.time_ns() + 20_000_000
            (folder / "wire-window.json").write_text(
                json.dumps(dict(kind="mq-lock", startNs=start, endNs=start + 120_000_000))
            )
            sink = io.StringIO()
            links = Links(folder, sink)
            watch = asyncio.create_task(links.watch())
            while links.window is None:
                await asyncio.sleep(0.001)
            self.assertTrue(links.wire(*mq_identity(send_frame("LOCK_ORDER", "retry"))))
            self.assertFalse(links.wire(*mq_identity(send_frame("ISSUE_TICKET", "first"))))
            await watch
            self.assertFalse(links.wire(*mq_identity(send_frame("LOCK_ORDER", "first"))))
            self.assertEqual(
                ["window-open", "wire", "wire", "window-close", "wire"],
                [json.loads(s)["event"] for s in sink.getvalue().splitlines()],
            )

    async def test_mock_only_new_payment_vs_whole_channel(self):
        links = Links(None, io.StringIO())
        links.window = "mock-pay"
        self.assertTrue(links.wire("mock-pay", "P"))
        for kind in ("mock-lookup", "mock-close", "mock-callback", "redis-reserve"):
            self.assertFalse(links.wire(kind, "P"))
        links.window = "mock-all"
        for kind in ("mock-pay", "mock-lookup", "mock-close", "mock-callback"):
            self.assertTrue(links.wire(kind, "P"))

    async def test_lookup_hold_is_scoped_to_one_directed_payment(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "fixture-wire.json").write_text(json.dumps({"holdLookupPayments": ["P"]}))
            links = Links(folder, io.StringIO(), fixture=True)
            self.assertEqual("hold-recovery", links.fixture_action("mock-lookup", "P", None))
            self.assertIsNone(links.fixture_action("mock-lookup", "Q", None))
            self.assertIsNone(links.fixture_action("mock-pay", "P", "A"))
            self.assertIsNone(Links(folder, io.StringIO()).fixture_action("mock-lookup", "P", None))

    async def test_real_socket_blocks_only_selected_mq_frame(self):
        seen = []

        async def upstream(reader, writer):
            try:
                length = struct.unpack(">I", await reader.readexactly(4))[0]
                seen.append(mq_identity(await reader.readexactly(length)))
                writer.write(b"OK")
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        links = Links(None, io.StringIO())
        links.window = "mq-lock"
        back = await asyncio.start_server(upstream, "127.0.0.1", 0)
        port = back.sockets[0].getsockname()[1]
        front = await asyncio.start_server(lambda r, w: links.bridge(r, w, port, "mq"), "127.0.0.1", 0)
        async with back, front:
            r, w = await asyncio.open_connection("127.0.0.1", front.sockets[0].getsockname()[1])
            for tag in ("LOCK_ORDER", "ISSUE_TICKET"):
                frame = send_frame(tag, "first")
                w.write(struct.pack(">I", len(frame)) + frame)
            await w.drain()
            self.assertEqual(b"OK", await asyncio.wait_for(r.readexactly(2), 2))
            w.close()
            await w.wait_closed()
        self.assertEqual([mq_identity(send_frame("ISSUE_TICKET", "first"))], seen)

    async def test_redis_timeout_keeps_pipelined_replies_in_order(self):
        seen = []

        async def upstream(reader, writer):
            try:
                _, command = await resp(reader)
                seen.append(command)
                writer.write(b"+PONG\r\n")
                await writer.drain()
                await reader.read()
            finally:
                writer.close()

        def command(args):
            return f"*{len(args)}\r\n".encode() + b"".join(
                f"${len(x)}\r\n".encode() + x + b"\r\n" for x in args
            )

        links = Links(None, io.StringIO())
        links.window = "redis-reserve"
        back = await asyncio.start_server(upstream, "127.0.0.1", 0)
        port = back.sockets[0].getsockname()[1]
        front = await asyncio.start_server(lambda r, w: links.bridge(r, w, port, "reserve"), "127.0.0.1", 0)
        async with back, front:
            r, w = await asyncio.open_connection("127.0.0.1", front.sockets[0].getsockname()[1])
            w.write(
                command([b"EVAL", b"script", b"0", b"reserve", b"s", b"v", b"account", b"rid"])
                + command([b"PING"])
            )
            await w.drain()
            self.assertIn(b"timeout", await asyncio.wait_for(r.readline(), 3))
            self.assertEqual(b"+PONG\r\n", await asyncio.wait_for(r.readline(), 2))
            w.close()
            await w.wait_closed()
        self.assertEqual([[b"PING"]], seen)
