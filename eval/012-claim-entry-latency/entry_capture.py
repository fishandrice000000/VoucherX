"""012 采集进程。父进程只传递部署标识、读取就绪状态并通知退出。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
import json
import os
from pathlib import Path
from runpy import run_path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve()
NS = 1_000_000_000


def peak_windows(stages):
    windows = []
    offset = 0
    for stage in stages:
        if stage["role"] == "burst":
            windows.append((offset - 2, offset + stage["seconds"] + 2))
        offset += stage["seconds"]
    return windows


def check_receipt(work, config, arm):
    receipt = json.loads((work / "entry-collector.json").read_bytes())
    if (not config["observation"].get("isolated_mysql") or receipt["status"] != "complete"
            or receipt["diagnostic"] is not (arm == "diagnostic") or receipt["effective_cpus"] != [10, 11]
            or receipt["driver_cpus"] != [8, 9] or receipt["pid"] == receipt["driver_pid"]):
        raise ValueError(f"{arm} 独立采集回执不符")
    expected = peak_windows(config["stages"]) if arm == "diagnostic" else []
    if [tuple(w["offsets_s"]) for w in receipt["windows"]] != expected:
        raise ValueError(f"{arm} 采集窗与冻结负载不同")
    if config["observation"].get("wait_causes"):
        from group_probe import MYSQL_SHA256, POINTS, trace_counts
        enabled = arm == "diagnostic"
        if receipt.get("wait_causes") is not enabled or (work / "claim-waits.jfr").is_file() != enabled:
            raise ValueError("实际等待探针与分组不符")
        if enabled:
            jfr = receipt["jfr"]
            anchor = json.loads((work / "pool-lease-clock.json").read_bytes())["steadyStartNs"]
            if (jfr["events"]["jdk.DataLoss"] or jfr["pid"] != receipt["java_pid"]
                    or jfr["ready_ns"] > anchor + expected[0][0]*NS
                    or jfr["stop_requested_ns"] < anchor + expected[-1][1]*NS):
                raise ValueError("JFR 未完整覆盖三峰")
            for w in receipt["windows"]:
                group = w.get("group_probe") or {}
                if (w["os"] != "complete" or w["lost"] != 0 or w["current"] != "complete"
                        or not w["current_samples"] or group.get("sha256") != MYSQL_SHA256
                        or group.get("points") != list(POINTS)):
                    raise ValueError(f"第 {w['peak']} 峰等待证据缺失")
                counts = trace_counts(work / "entry-windows" / f"peak-{w['peak']}" / "mysql-chain-os.trace")
                w["group_hits"] = counts
                if not (all(counts[k] for k in ("vx_order", "vx_flush", "vx_notify", "vx_member", "vx_broadcast"))
                        and counts["vx_sync"] + counts["vx_sync_alt"]):
                    raise ValueError(f"第 {w['peak']} 峰缺少实际提交组事件 {counts}")
    return receipt


def save(path, receipt):
    pending = path.with_suffix(".tmp")
    pending.write_text(json.dumps(receipt, ensure_ascii=False) + "\n")
    pending.replace(path)


class Collector:
    """两臂都把采集解释器绑在采集核。子进程的 stdin 关闭时自动收尾。"""

    def __init__(self, app, stages, cpu):
        self.app = app
        self.cpus = sorted(cpu.collector)
        self.windows = peak_windows(stages)
        self.process = None

    def start(self):
        app = self.app
        args, env = app.services.mysql_command()
        config = dict(work=str(app.work.resolve()), mysql_args=args, cpus=self.cpus, driver_pid=os.getpid(),
                      driver_cpus=sorted(os.sched_getaffinity(0)), java_pid=app.process.pid,
                      containers={role: app.services.name(role) for role in ("mysql", "redis", "broker", "namesrv")},
                      diagnostic=app.claim_entry_details, wait_causes=getattr(app, "wait_causes", False), windows=self.windows, lock_interval_s=app.lock_interval_seconds)
        with (app.work / "entry-collector.log").open("xb") as errors:
            self.process = subprocess.Popen(["taskset", "-c", ",".join(map(str, self.cpus)), sys.executable,
                                             "-B", str(HERE), "--child"], env=env, text=True, stdin=subprocess.PIPE,
                                            stdout=errors, stderr=subprocess.STDOUT)
        self.process.stdin.write(json.dumps(config) + "\n")
        self.process.stdin.flush()
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline and self.process.poll() is None:
            if (app.work / "entry-collector-ready.json").exists():
                return
            time.sleep(.05)
        raise RuntimeError("独立 MySQL 采集未就绪，见 entry-collector.log")

    def end_load(self):
        if self.process and self.process.poll() is None:
            try:
                self.process.stdin.write("end-load\n")
                self.process.stdin.flush()
            except BrokenPipeError:
                pass  # close 读取实际退出码及子进程回执。

    def close(self):
        if self.process is None:
            return
        process, self.process = self.process, None
        try:
            process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            code = process.wait(75)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise RuntimeError("独立采集进程未能按时退出")
        if code:
            raise RuntimeError(f"独立采集进程退出 {code}，见 entry-collector.json 和 entry-collector.log")


def window_capture(app, config, stop, current, mysql_client, os_capture):
    from chain_mysql import steady_anchor
    anchor = steady_anchor(app, stop)
    pid = int(subprocess.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", config["containers"]["mysql"]]))
    peers = [("app", config["java_pid"])]
    for role in ("redis", "broker", "namesrv"):
        listing = subprocess.check_output(["docker", "top", config["containers"][role], "-eo", "pid,comm"], text=True)
        names = [(int(pid), comm) for pid, comm in (line.split(None, 1) for line in listing.splitlines()[1:])]
        # 容器入口可能是 shell。仅选唯一的服务进程，其他线程仍可在 sched_switch 中复查。
        ids = [pid for pid, name in names if (name.startswith("redis-server") if role == "redis" else name == "java")]
        if len(ids) == 1:
            peers.append((role, ids[0]))
    windows = []
    for peak, (left, right) in enumerate(config["windows"], 1):
        folder = app.work / "entry-windows" / f"peak-{peak}"
        folder.mkdir(parents=True)
        start = anchor + left * NS
        if stop.wait(max(0, (start - time.time_ns()) / NS - 8)):
            raise RuntimeError("试次在采集短窗前结束")
        with ThreadPoolExecutor(max_workers=1) as pool:
            active = pool.submit(current, app, stop, mysql_client, folder=folder, window=(left, right))
            try:
                options = {"wait_causes": True} if config.get("wait_causes") else {}
                os_capture(folder, pid, anchor, start, right-left, peers=peers, work=app.work, **options)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                save(folder / "mysql-chain-os.json", dict(status="error", reason=str(error)))
            active.result()
        meta = json.loads((folder / "mysql-chain-os.json").read_bytes())
        with (folder / "mysql-chain-current.jsonl").open() as stream:
            first = json.loads(next(stream))
            last = first
            for line in stream:
                last = json.loads(line)
        windows.append(dict(group_probe=meta.get("group_probe"), peak=peak, offsets_s=[left, right], os=meta["status"], lost=meta.get("lost"),
                            current=last["type"], current_samples=last.get("samples", 0)))
    return windows


def child(config):
    eval_dir = HERE.parents[1]
    for path in (eval_dir / "009-commit-latency", eval_dir / "005-grant-latency", eval_dir.parent / "scripts/eval"):
        sys.path.insert(0, str(path))
    import chain_mysql
    import chain_os
    import mysql_commit
    locks = run_path(str(eval_dir / "005-grant-latency/run.py"))["collect_locks"]
    work = Path(config["work"])
    stop, load_done = threading.Event(), threading.Event()
    cpus = sorted(os.sched_getaffinity(0))
    receipt = dict(pid=os.getpid(), driver_pid=config["driver_pid"], effective_cpus=cpus,
                   driver_cpus=config["driver_cpus"], diagnostic=config["diagnostic"], windows=[], status="starting")

    receipt.update(wait_causes=config.get("wait_causes", False), java_pid=config["java_pid"])

    def control():
        for line in sys.stdin:
            if line.strip() == "end-load":
                load_done.set()
        load_done.set()
        stop.set()

    def inserts(left, right):
        path = work / "pool-lease-clock.json"
        try:
            anchor = json.loads(path.read_bytes())["steadyStartNs"]
        except (FileNotFoundError, json.JSONDecodeError):
            return False
        return any(left <= anchor + b*NS and anchor + a*NS <= right for a, b in config["windows"])

    app = SimpleNamespace(work=work, services=SimpleNamespace(mysql_command=lambda: (config["mysql_args"], os.environ)),
                          lease_experiment=True, lock_interval_seconds=config["lock_interval_s"], sql_probe=False,
                          group_commit_chain=vars(chain_mysql), claim_insert_window=inserts)
    try:
        if cpus != config["cpus"] or set(cpus) & set(config["driver_cpus"]) or os.getpid() == config["driver_pid"]:
            raise RuntimeError("采集器与发生器的 PID 或 CPU 分组不符")
        threading.Thread(target=control, daemon=True).start()
        record = nullcontext()
        if config.get("wait_causes"):
            from java_waits import recording
            receipt["jfr"] = {}
            record = recording(config["java_pid"], work, receipt["jfr"])
        with record, ThreadPoolExecutor(max_workers=3) as pool:
            try:
                lock_worker = pool.submit(locks, app, load_done)
                if config["diagnostic"]:
                    ready = threading.Event()
                    history = pool.submit(mysql_commit.collect, app, stop, ready)
                    if not ready.wait(15) or history.done():
                        raise RuntimeError("MySQL history 初始化失败")
                    windows = pool.submit(window_capture, app, config, stop, chain_mysql.collect_current,
                                          mysql_commit.MysqlClient, chain_os.capture)
                save(work / "entry-collector-ready.json", dict(receipt, status="ready"))
                while not stop.wait(.25):
                    if lock_worker.done() and not load_done.is_set():
                        lock_worker.result()
                        raise RuntimeError("公共锁采集提前退出")
                    if config["diagnostic"]:
                        if history.done():
                            raise RuntimeError("提交历史采集提前退出，见 mysql-commits.jsonl")
                        if windows.done():
                            windows.result()
            finally:
                stop.set()
                load_done.set()
            lock_worker.result()
            if config["diagnostic"]:
                history.result()
                receipt["windows"] = windows.result()
                # 有丢事件和窗口偏移仍留原件，由离线复核逐窗判定可用性。
        receipt["status"] = "complete"
    except BaseException as error:
        receipt.update(status="error", reason=str(error))
        raise
    finally:
        save(work / "entry-collector.json", receipt)


if __name__ == "__main__" and sys.argv[1:] == ["--child"]:
    child(json.loads(sys.stdin.readline()))
