"""仅在单场隔离 Broker 的回环端口中丢弃带本场标签的发券 SEND。"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import struct
import time
from uuid import UUID


def grant(frame, topic):
    marker = int.from_bytes(frame[:4], "big")
    size = marker & 0xffffff
    if marker >> 24 or size > len(frame) - 4:
        raise ValueError("本场只支持 JSON RocketMQ 消息头")
    header = json.loads(frame[4:4 + size])
    if header["code"] not in (10, 310) or header.get("flag", 0) & 1:
        return None
    fields = header.get("extFields", {})
    if fields.get("b", fields.get("topic")) != topic:
        return None
    props = dict(pair.split("\x01", 1) for pair in fields.get("i", fields.get("properties", "")).split("\x02") if pair)
    rid = frame[4 + size:].decode()
    if (str(UUID(rid)) != rid or props.get("KEYS") != rid or props.get("VX_GENERATION") != "old"
            or props.get("VX_DELIVERY") not in ("first", "retry")):
        raise ValueError("隔离主题的发送缺少本场原号或来源")
    return rid, props["VX_DELIVERY"]


async def serve(args):
    os.sched_setaffinity(0, args.cpus)
    window = None
    work = args.work
    events = (work / "wire.jsonl").open("x", buffering=1)
    errors = (work / "link-errors.jsonl").open("x", buffering=1)

    async def handle(client, downstream):
        nonlocal window
        upstream = None
        tasks = []
        try:
            broker, upstream = await asyncio.open_connection("127.0.0.1", args.backend)

            async def receive():
                while data := await broker.read(65536):
                    downstream.write(data)
                    await downstream.drain()

            async def send():
                nonlocal window
                while True:
                    prefix = await client.readexactly(4)
                    length, = struct.unpack(">I", prefix)
                    if not 4 <= length <= 32 * 1024 * 1024:
                        raise ValueError("帧长度异常")
                    frame = await client.readexactly(length)
                    identity = grant(frame, args.topic)
                    if identity:
                        if window is None and (work / "window.json").is_file():
                            window = json.loads((work / "window.json").read_text())
                        ns = time.monotonic_ns()
                        drop = bool(window and window["start_ns"] <= ns < window["end_ns"])
                        events.write(json.dumps([ns, time.time_ns(), *identity, drop]) + "\n")
                        if drop:
                            continue
                    upstream.write(prefix + frame)
                    await upstream.drain()
            tasks = [asyncio.create_task(send()), asyncio.create_task(receive())]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        except Exception as exc:
            errors.write(json.dumps([time.time_ns(), repr(exc)]) + "\n")
        finally:
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            downstream.close()
            if upstream:
                upstream.close()
    server = await asyncio.start_server(handle, "127.0.0.1", args.port)
    (work / "link-ready").write_text(str(sorted(os.sched_getaffinity(0))))
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("port", type=int)
    parser.add_argument("backend", type=int)
    parser.add_argument("topic")
    parser.add_argument("cpus", nargs="+", type=int)
    asyncio.run(serve(parser.parse_args()))
