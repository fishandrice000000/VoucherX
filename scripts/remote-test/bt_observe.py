"""在采集 CPU 上记录每秒资源、主库行锁、八条 MQ 队列和每 250ms 应用样本。"""

import argparse
import json
import os
import signal
import subprocess
import threading
import time
import urllib.request
from pathlib import Path


def sample_until(stop, path, interval, read):
    due = time.monotonic()
    with path.open("x", buffering=1) as stream:
        while not stop.is_set():
            at = time.time_ns()
            try:
                row = read()
            except Exception as exc:
                row = {"error": repr(exc)}
            stream.write(json.dumps(dict(ns=at, endedNs=time.time_ns(), **row), separators=(",", ":")) + "\n")
            due += interval
            if due < time.monotonic():
                due = time.monotonic()
            stop.wait(max(0, due - time.monotonic()))


def api(path):
    with urllib.request.urlopen("http://127.0.0.1:28089/actuator/" + path, timeout=2) as reply:
        return json.load(reply)


def resources(pids):
    out = {}
    for name, pid in pids.items():
        base = Path(f"/proc/{pid}")
        out[name] = {"stat": (base / "stat").read_text().strip()}
        group = next((s[3:] for s in (base / "cgroup").read_text().splitlines() if s.startswith("0::")), None)
        if group and name not in ("platform", "proxy", "collector-process"):
            cgroup = Path("/sys/fs/cgroup") / group.lstrip("/")
            for key in ("cpu.stat", "memory.current", "io.stat"):
                if (cgroup / key).is_file():
                    out[name][key] = (cgroup / key).read_text().strip()
    return {
        "processes": out,
        "cpu": [line for line in Path("/proc/stat").read_text().splitlines() if line.startswith("cpu")],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    args = parser.parse_args()
    raw = args.raw
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    pids = json.loads((raw / "runtime.json").read_text())["pids"]
    compose = [
        "docker",
        "compose",
        "-p",
        os.environ["BT_PROJECT"],
        "-f",
        os.environ["BT_COMPOSE_FILE"],
        "--env-file",
        os.environ["BT_ENV_FILE"],
    ]

    # 使用一条长连接，客户端逐行即时刷新；只读取隔离库的 Performance Schema。
    def mysql_session(service):
        return subprocess.Popen(
            compose
            + [
                "exec",
                "-T",
                service,
                "sh",
                "-ec",
                'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -BNr --unbuffered',
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def query(connection, sql):
        connection.stdin.write(sql + "\n")
        connection.stdin.flush()
        return json.loads(connection.stdout.readline())

    platform = mysql_session("mysql")
    channel = mysql_session("channel-mysql")

    def locks():
        sql = """SELECT JSON_OBJECT('waits', (SELECT COALESCE(JSON_ARRAYAGG(JSON_OBJECT('lock',l.LOCK_DATA,
          'index',l.INDEX_NAME,'mode',l.LOCK_MODE,'waiting',w.REQUESTING_ENGINE_TRANSACTION_ID,
          'blocking',w.BLOCKING_ENGINE_TRANSACTION_ID)),JSON_ARRAY()) FROM performance_schema.data_lock_waits w
          JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
          WHERE l.OBJECT_SCHEMA='bethere' AND l.OBJECT_NAME='inventory_bucket'),
          'connections',(SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Threads_connected'));"""
        return query(platform, sql)

    def channel_connections():
        return query(
            channel,
            """SELECT JSON_OBJECT('connections',VARIABLE_VALUE)
                     FROM performance_schema.global_status WHERE VARIABLE_NAME='Threads_connected';""",
        )

    def clock():
        return {"monoNs": time.monotonic_ns(), "realtimeNs": time.time_ns()}

    loops = [
        ("app-samples", 0.25, lambda: {"meters": api("evalsample")}),
        ("host", 1, lambda: resources(pids)),
        ("clock", 0.25, clock),
        ("queue-progress", 1, lambda: {"diagnostics": api("lockdiagnostics?broker=true")}),
        ("bucket-waits", 1, locks),
        ("channel-connections", 1, channel_connections),
    ]
    threads = [
        threading.Thread(target=sample_until, args=(stop, raw / (name + ".jsonl"), period, fn), daemon=True)
        for name, period, fn in loops
    ]
    try:
        for thread in threads:
            thread.start()
        (raw / "observer.ready").touch(exist_ok=False)
        stop.wait()
    finally:
        stop.set()
        for proc in (platform, channel):
            proc.stdin.close()
            proc.wait(timeout=10)
        for thread in threads:
            thread.join(timeout=5)


if __name__ == "__main__":
    main()
