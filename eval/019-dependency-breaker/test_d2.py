"""以合成回执测试 D2 实发归因，并用 TCP 检查超时代理行为。"""
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from d2_review import cohort_errors
from d2_sink import serve

RID = "01940000-0000-4000-8000-000000000004"


def frame(*args):
    parts = [arg.encode() for arg in args]
    return f"*{len(parts)}\r\n".encode() + b"".join(f"${len(p)}\r\n".encode() + p + b"\r\n" for p in parts)


class SinkTest(unittest.IsolatedAsyncioTestCase):
    async def test_ping_and_unanswered_reserve(self):
        with TemporaryDirectory() as temp:
            base = Path(temp)
            ready, wire = base / "ready", base / "wire.jsonl"
            server = asyncio.create_task(serve(0, wire, ready))
            try:
                async with asyncio.timeout(2):
                    while not ready.exists():
                        await asyncio.sleep(.001)
                    reader, writer = await asyncio.open_connection("127.0.0.1", int(ready.read_text()))
                    try:
                        writer.write(frame("PING"))
                        self.assertEqual(b"+PONG\r\n", await reader.readline())
                        writer.write(frame("EVALSHA", "test-sha", "0", "reserve", "1", "1", "42", RID))
                        with self.assertRaises(TimeoutError):
                            await asyncio.wait_for(reader.read(1), .03)
                        row, = map(json.loads, wire.read_text().splitlines())
                        self.assertEqual(RID, row["request_id"])
                        self.assertFalse(row["forwarded"])
                    finally:
                        writer.close()
                        await writer.wait_closed()
            finally:
                server.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await server


class CohortTest(unittest.TestCase):
    def test_requires_actual_wire_and_unknown_result(self):
        wire = [dict(request_id=RID, forwarded=False)]
        dispatch = {RID: {"fault": "true"}}
        routes = {RID: {"outcome": "OUTCOME_UNKNOWN"}}
        errors, hit, blocked = cohort_errors(wire, dispatch, routes, 0, 1)
        self.assertFalse(any(errors.values()))
        self.assertEqual({RID}, hit)
        self.assertFalse(blocked)
        self.assertEqual([RID], cohort_errors([], dispatch, routes, 0, 1)[0]["missing_wire"])
        self.assertEqual([RID], cohort_errors(wire * 2, dispatch, routes, 0, 1)[0]["duplicate_wire"])
