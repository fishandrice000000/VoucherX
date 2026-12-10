"""在采集 CPU 上记录每秒资源、主库行锁、八条 MQ 队列和每 250ms 应用样本。"""

import argparse
from http.client import HTTPConnection
import json
import os
import select
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "eval"))
import bt_mock


CAPACITY_FAST_TIMEOUT_MS = 480
CAPACITY_SLOW_TIMEOUT = 1.5


LOCKS_SQL = """SELECT JSON_OBJECT('waits', (SELECT COALESCE(JSON_ARRAYAGG(JSON_OBJECT(
          'table',l.OBJECT_NAME,'index',l.INDEX_NAME,'lock',l.LOCK_DATA,'mode',l.LOCK_MODE,
          'waiting',w.REQUESTING_ENGINE_TRANSACTION_ID,'blocking',w.BLOCKING_ENGINE_TRANSACTION_ID,
          'waitingCid',wt.PROCESSLIST_ID,'blockingCid',bt.PROCESSLIST_ID,'blockingMode',b.LOCK_MODE,
          'waitingPool',wa.ATTR_VALUE,'blockingPool',ba.ATTR_VALUE,
          'waitingSql',LEFT(ws.DIGEST_TEXT,240),'blockingSql',LEFT(bs.DIGEST_TEXT,240))),
          JSON_ARRAY()) FROM performance_schema.data_lock_waits w
          JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
          JOIN performance_schema.data_locks b ON b.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID
          LEFT JOIN performance_schema.threads wt ON wt.THREAD_ID=w.REQUESTING_THREAD_ID
          LEFT JOIN performance_schema.threads bt ON bt.THREAD_ID=w.BLOCKING_THREAD_ID
          LEFT JOIN performance_schema.session_connect_attrs wa ON wa.PROCESSLIST_ID=wt.PROCESSLIST_ID AND wa.ATTR_NAME='bt_pool'
          LEFT JOIN performance_schema.session_connect_attrs ba ON ba.PROCESSLIST_ID=bt.PROCESSLIST_ID AND ba.ATTR_NAME='bt_pool'
          LEFT JOIN performance_schema.events_statements_current ws ON ws.THREAD_ID=wt.THREAD_ID
          LEFT JOIN performance_schema.events_statements_history bs ON bs.THREAD_ID=b.THREAD_ID AND bs.EVENT_ID=b.EVENT_ID
          WHERE l.OBJECT_SCHEMA='bethere' AND l.OBJECT_NAME IN ('ticket_order','ticket_payment',
          'ticket_payment_notice','ticket_payment_attempt','inventory_bucket')),
          'connections',(SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Threads_connected'));"""

# 容量场从实际等待边开始，并按锁 ID 查两侧记录。无等待边时可跳过活跃锁扫描。
CAPACITY_LOCKS_STATEMENT = (
    LOCKS_SQL.replace("SELECT ", "SELECT /*+ MAX_EXECUTION_TIME(500) */ ", 1)
    .replace("JOIN performance_schema.data_locks ", "STRAIGHT_JOIN performance_schema.data_locks ")
    .replace("data_locks l ON", "data_locks l FORCE INDEX (PRIMARY) ON")
    .encode() + b"\n"
)


def sample_until(stop, path, interval, read):
    due = time.monotonic()
    with path.open("x", buffering=1) as stream:
        while not stop.is_set():
            at = time.time_ns()
            try:
                row = read()
            except Exception as exc:
                row = {"error": repr(exc)}
            stream.write(json.dumps(dict(ns=at, endedNs=time.time_ns(), **row), separators=(",", ":"), default=str) + "\n")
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


class CapacityMysql:
    """维持独立的主库只读客户端，超时后丢弃旧会话，防止下一点读到迟到结果。"""

    def __init__(self, compose):
        self.argv = compose + [
            "exec", "-T", "mysql", "sh", "-ec",
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -BNr --unbuffered --connect-timeout=1 --skip-reconnect',
        ]
        self.proc = None

    def close(self):
        proc, self.proc = self.proc, None
        if proc is None:
            return
        proc.stdin.close()
        proc.stdout.close()
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=1)

    def read(self):
        deadline = time.monotonic() + CAPACITY_FAST_TIMEOUT_MS / 1000
        if self.proc is None:
            self.proc = subprocess.Popen(self.argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
            os.set_blocking(self.proc.stdin.fileno(), False)
        proc = self.proc
        try:
            # 客户端截止包含冷连接开销。服务端略长的限时用于收尾，不会提前截断客户端窗口。
            if os.write(proc.stdin.fileno(), CAPACITY_LOCKS_STATEMENT) != len(CAPACITY_LOCKS_STATEMENT):
                raise OSError("MySQL 探针未完整送出查询")
            answer = bytearray()
            while True:
                ready, _, _ = select.select([proc.stdout], [], [], max(0, deadline - time.monotonic()))
                if not ready or time.monotonic() >= deadline:
                    raise TimeoutError(f"MySQL 行锁探针超过 {CAPACITY_FAST_TIMEOUT_MS} ms")
                chunk = os.read(proc.stdout.fileno(), 65536)
                if not chunk:
                    raise EOFError(f"MySQL 行锁探针会话中断，退出码 {proc.poll()}")
                answer.extend(chunk)
                if b"\n" in chunk:
                    if not answer.endswith(b"\n") or answer.count(b"\n") != 1:
                        raise ValueError("MySQL 行锁探针收到不完整或多行回执")
                    return json.loads(answer)
        except Exception as exc:
            try:
                self.close()
            except (OSError, subprocess.TimeoutExpired) as cleanup:
                raise RuntimeError(f"MySQL 采样失败 {exc!r}，清理会话失败 {cleanup!r}") from exc
            raise


class CapacityHttp:
    """各应用探针拥有自己的短超时连接，慢查询仅影响该探针。"""

    def __init__(self, path, timeout):
        self.path = path
        self.connection = HTTPConnection("127.0.0.1", 28089, timeout=timeout)

    def close(self):
        self.connection.close()

    def read(self):
        try:
            self.connection.request("GET", "/actuator/" + self.path)
            response = self.connection.getresponse()
            if response.status != 200:
                raise OSError(f"应用探针返回 HTTP {response.status}")
            return json.load(response)
        except Exception:
            self.close()
            raise


def capacity_sample(stop, path, period, origin, read, usable, ready, status):
    """按单调钟固定网格取真实回执，记录迟到与缺点，禁止补造采样。"""
    due = origin
    with path.open("x", buffering=64 * 1024) as stream:
        while not stop.wait(max(0, (due - time.monotonic_ns()) / 1e9)):
            started = time.monotonic_ns()
            before = max(0, (started - due) // period)
            due += before * period
            at = time.time_ns()
            try:
                row = read()
                if not usable(row):
                    row["error"] = "incomplete-sample"
            except Exception as exc:
                row = {"error": repr(exc)}
            ended_at = time.time_ns()
            ended = time.monotonic_ns()
            # 读完后保留最近一个到期格点，立即真实读取一次。更旧的格点直接计为缺点。
            after = max(0, (ended - due) // period - 1)
            timing = dict(
                ns=at, endedNs=ended_at, startedMonoNs=started, endedMonoNs=ended,
                scheduledMonoNs=due, missedIntervals=before + after,
            )
            if "error" not in row:
                timing["receivedNs"] = ended_at
            stream.write(json.dumps(dict(timing, **row), separators=(",", ":"), default=str) + "\n")
            status["last"] = dict(timing, error=row.get("error"))
            if not ready.is_set() and "error" not in row:
                stream.flush()
                status["firstReceivedNs"] = ended_at
                ready.set()
            due += (after + 1) * period


def capacity_observe(raw, pids, compose, settings, stop, clock):
    import bt_consumer_resources as consumers

    mysql = CapacityMysql(compose)
    app = CapacityHttp("evalsample", CAPACITY_FAST_TIMEOUT_MS / 1000)
    diagnostics = CapacityHttp("lockdiagnostics?broker=true", CAPACITY_SLOW_TIMEOUT)
    ms = 1_000_000
    loops = [
        ("app-samples", 250 * ms, lambda: {"meters": app.read()},
         lambda row: bool(row.get("meters")), app.close),
        ("host", 1000 * ms, lambda: resources(pids),
         lambda row: set(pids) <= row.get("processes", {}).keys() and bool(row.get("cpu")), None),
        ("clock", 250 * ms, clock, lambda row: "monoNs" in row, None),
        ("queue-progress", 1000 * ms, lambda: {"diagnostics": diagnostics.read()},
         lambda row: consumers.ready(row["diagnostics"], settings) and consumers.pools_ready(
             row["diagnostics"], settings
         ), diagnostics.close),
        ("bucket-waits", 250 * ms, mysql.read,
         lambda row: isinstance(row.get("waits"), list) and row.get("connections") is not None, mysql.close),
        ("mock-ledger", 1000 * ms, lambda: bt_mock.request("status", timeout=CAPACITY_SLOW_TIMEOUT),
         lambda row: {"heapUsedBytes", "payments", "attempts", "scheduled", "sends", "outstanding",
                      "callbacks", "lastPaidAt"} <= row.keys(), None),
    ]
    periods = {name: period for name, period, *_ in loops}
    ready = {name: threading.Event() for name in periods}
    status = {name: {} for name in periods}
    origin = time.monotonic_ns()

    def run(name, period, read, usable, close):
        try:
            capacity_sample(stop, raw / (name + ".jsonl"), period, origin, read, usable, ready[name], status[name])
        except Exception as exc:
            status[name]["failed"] = repr(exc)
        finally:
            if close:
                close()

    threads = {args[0]: threading.Thread(target=run, args=args, daemon=True) for args in loops}
    try:
        for thread in threads.values():
            thread.start()
        deadline = time.monotonic() + 20
        while not stop.is_set() and not all(event.is_set() for event in ready.values()):
            if any(not thread.is_alive() for thread in threads.values()):
                break
            if time.monotonic() >= deadline:
                break
            stop.wait(0.05)
        complete = all(event.is_set() for event in ready.values())
        (raw / "observer-readiness.json").write_text(json.dumps(dict(
            ready=complete, originMonoNs=origin, intervalNs=periods,
            probes={name: dict(state) for name, state in status.items()}
        ), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        if not complete:
            raise RuntimeError("未收到全部采样探针的有效首点，见 observer-readiness.json")
        (raw / "observer.ready").touch(exist_ok=False)
        while not stop.wait(0.25):
            if any(not thread.is_alive() for thread in threads.values()):
                raise RuntimeError(f"容量观测线程退出 {status}")
    finally:
        stop.set()
        for thread in threads.values():
            thread.join(timeout=2)
        (raw / "observer-status.json").write_text(json.dumps(dict(
            probes=status, threadsStillRunning=[key for key, t in threads.items() if t.is_alive()]
        ), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def clock():
    return {"monoNs": time.monotonic_ns(), "realtimeNs": time.time_ns()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    args = parser.parse_args()
    raw = args.raw
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    runtime = json.loads((raw / "runtime.json").read_text())
    pids = runtime["pids"]
    compose = [
        "docker",
        "compose",
        "-p",
        os.environ["BT_PROJECT"],
        "--env-file",
        os.environ["BT_ENV_FILE"],
    ]

    for path in os.environ["BT_COMPOSE_FILE"].split(os.pathsep):
        compose.extend(["-f", path])

    trial = raw / "trial.json"
    if trial.is_file() and json.loads(trial.read_text()).get("capacity"):
        capacity_observe(raw, pids, compose, runtime["requestedApp"], stop, clock)
        return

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

    def locks():
        return query(platform, LOCKS_SQL)

    loops = [
        ("app-samples", 0.25, lambda: {"meters": api("evalsample")}),
        ("host", 1, lambda: resources(pids)),
        ("clock", 0.25, clock),
        ("queue-progress", 1, lambda: {"diagnostics": api("lockdiagnostics?broker=true")}),
        ("bucket-waits", 0.25, locks),
        ("mock-ledger", 1, lambda: bt_mock.request("status")),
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
        platform.stdin.close()
        platform.wait(timeout=10)
        for thread in threads:
            thread.join(timeout=5)


if __name__ == "__main__":
    main()
