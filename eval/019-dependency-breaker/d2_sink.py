"""D2 预占专用超时代理。握手正常，收到实验预占命令后留在本地等待客户端超时。"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import time
from uuid import UUID


async def command(reader):
    head = await reader.readline()
    if not head:
        return None
    if not head.startswith(b"*") or not head.endswith(b"\r\n"):
        raise ValueError(f"预期 RESP 命令数组，收到 {head[:30]!r}")
    parts = []
    for _ in range(int(head[1:-2])):
        length = await reader.readline()
        if not length.startswith(b"$") or not length.endswith(b"\r\n"):
            raise ValueError("预期 RESP bulk string")
        body = await reader.readexactly(int(length[1:-2]) + 2)
        if not body.endswith(b"\r\n"):
            raise ValueError("命令参数缺少结束符")
        parts.append(body[:-2])
    return parts


async def serve(port, output, ready):
    with output.open("x", buffering=1) as log:
        async def connection(reader, writer):
            try:
                while (parts := await command(reader)) is not None:
                    name = parts[0].upper()
                    if name == b"PING":
                        writer.write(b"+PONG\r\n")
                    elif name == b"CLIENT" and parts[1].upper() == b"SETINFO":
                        writer.write(b"+OK\r\n")
                    elif name in (b"EVAL", b"EVALSHA") and parts[2:4] == [b"0", b"reserve"]:
                        rid = str(UUID(parts[7].decode("ascii")))
                        print(json.dumps(dict(request_id=rid, received_ns=time.time_ns(), forwarded=False)), file=log)
                        continue
                    else:
                        raise ValueError(f"超时代理收到非预占命令 {name!r}")
                    await writer.drain()
            except (ConnectionResetError, BrokenPipeError):
                pass
            finally:
                writer.close()

        server = await asyncio.start_server(connection, "127.0.0.1", port)
        async with server:
            ready.write_text(str(server.sockets[0].getsockname()[1]))
            await server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("cpus", type=int, nargs="+")
    args = parser.parse_args()
    os.sched_setaffinity(0, set(args.cpus))
    (args.directory / "sink-cpus.json").write_text(json.dumps(sorted(os.sched_getaffinity(0))) + "\n")
    asyncio.run(serve(0, args.directory / "wire.jsonl", args.directory / "sink-ready"))


if __name__ == "__main__":
    main()
