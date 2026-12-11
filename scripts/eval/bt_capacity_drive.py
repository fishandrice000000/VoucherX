"""健康 bt-002 容量场使用两个独立进程，按原号完成购票、查询和付款。"""

import asyncio
from collections import Counter, defaultdict
import faulthandler
import gc
import json
import multiprocessing
import os
from pathlib import Path
import queue
import resource
import shutil
import signal
import sys
import threading
import time
import traceback

from bt_drive_http import Client, log, until
from bt_plan import FAST_RUN_PROFILE, arrivals, http_timeouts, issue_observation_seconds, write_json


NS = 10**9
WORKER_CPUS = (8, 9)
# 按 4 秒 HTTP 超时，960 个购票槽每进程能覆盖其 225/s 连续超时。各分路连接按需
# 建立并复用，同一 worker 的总预算小于当前 WSL 每源地址约 4,096 个临时端口。
SLOTS = {"purchase": 960, "follow": 1152, "payment": 960, "gate": 64}
EVIDENCE_STREAMS = ("http", "actions", "outcomes")
EVIDENCE_LIMIT = 32768
SOURCE_IPS = ("127.0.0.2", "127.0.0.3")
WORKER_READY_TIMEOUT_SECONDS = 240


class Evidence:
    """专用线程缓冲写原件，槽位溢出在计量回执中记为错误。"""

    def __init__(self, out, names=EVIDENCE_STREAMS):
        self.queue = queue.Queue(maxsize=EVIDENCE_LIMIT)
        self.dropped = Counter()
        self.errors = []
        self.counts = defaultdict(Counter)
        self.streams = {
            name: (out / (name + ".jsonl")).open("x", buffering=1024 * 1024, encoding="utf-8")
            for name in names
        }
        self.thread = threading.Thread(target=self.drain, name="capacity-evidence", daemon=True)
        self.thread.start()

    def write(self, name, row):
        try:
            self.queue.put_nowait((name, row))
        except queue.Full:
            self.dropped[name] += 1

    def drain(self):
        try:
            while (item := self.queue.get()) is not None:
                name, row = item
                log(self.streams[name], row)
                if name == "http":
                    lane = self.counts[row["lane"]]
                    lane["recorded"] += 1
                    lane["sent"] += row["sentNs"] is not None
                    lane["responses"] += bool(row["status"])
                    lane["serverHeaders"] += row["serverReceivedAt"] is not None
                    if row.get("connectionFailed"):
                        lane["connectionFailed"] += 1
                        errno = row["body"].get("errno")
                        lane[f"connectionError:{errno or row['body'].get('error')}"] += 1
        except Exception as exc:
            self.errors.append(repr(exc))
        finally:
            for stream in self.streams.values():
                try:
                    stream.close()
                except OSError as exc:
                    self.errors.append(repr(exc))

    def close(self):
        while self.thread.is_alive():
            try:
                self.queue.put(None, timeout=0.1)
                break
            except queue.Full:
                pass
        self.thread.join()


def partition_rows(rows, workers):
    """按分路交替分配，每个原号及派生动作由同一进程处理。"""
    lanes = Counter()
    for row in rows:
        lane = row["action"]
        if lane not in ("purchase", "gate", "payment"):
            raise ValueError(f"容量场不支持主动作 {lane}")
        yield lanes[lane] % workers, row
        lanes[lane] += 1


def split_rows(rows, workers):
    parts = [[] for _ in range(workers)]
    for index, row in partition_rows(rows, workers):
        parts[index].append(row)
    return parts


def limit_files(required):
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < required:
        if hard != resource.RLIM_INFINITY and hard < required:
            raise ValueError(f"文件描述符上限 {hard} 低于容量驱动所需的 {required}")
        resource.setrlimit(resource.RLIMIT_NOFILE, (required, hard))
    return resource.getrlimit(resource.RLIMIT_NOFILE)[0]


async def dispatch(exp, rows, epoch, stop):
    # 逐个按冻结时刻调度，不等待此前 HTTP 或其派生事项。严重滞后时定期让出循环。
    overdue = 0
    for row in rows:
        when = epoch + row["offsetUs"] * 1000
        delay = when - time.time_ns()
        if delay > 0:
            await asyncio.sleep(delay / NS)
            overdue = 0
        elif overdue == 32:
            await asyncio.sleep(0)
            overdue = 0
        else:
            overdue += 1
        exp.spawn(exp.step(row, when, epoch if row["phase"] == "warmup" else stop))


def worker(*args):
    """保存子进程的回执和真实退出状态，由进程退出统一关闭它独占的 socket。"""
    faulthandler.register(signal.SIGUSR1, all_threads=True)
    try:
        run_worker(*args)
    except BaseException:
        traceback.print_exc()
        sys.stderr.flush()
        os._exit(1)
    os._exit(0)


def run_worker(pipe, cpu, source, url, out, t, rows, session, warm_session, version, slots):
    from bt_drive import Experiment, mark_readiness

    deferred = rows is None
    os.sched_setaffinity(0, {cpu})
    port_range = tuple(map(int, Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split()))
    reserve = sum(slots.values())
    if reserve + 256 > port_range[1] - port_range[0] + 1:
        raise ValueError(f"每个回环源地址的容量连接预算不足 {slots}，临时端口范围 {port_range}")
    nofile = limit_files(reserve + 256)
    evidence = Evidence(out)
    kernel_source = t.get("final", {}).get("socketMode") == "kernel-source"
    client = Client(url, out, capacity_slots=slots, source_ip=None if kernel_source else source, evidence=evidence,
                    timeouts=http_timeouts(t), kernel_source=kernel_source)
    exp = None if deferred else Experiment(
        client, None, t, session, version, out, warm_session=warm_session, evidence=evidence
    )
    info = dict(cpu=cpu, cpus=sorted(os.sched_getaffinity(0)), pid=os.getpid(),
                sourceAddress="kernel loopback" if kernel_source else source, openFiles=nofile,
                ephemeralPortRange=list(port_range), slotLimits=slots,
                sourceSocketReserve=reserve, httpTimeoutsMs=client.timeouts)
    if kernel_source:
        info["sourceSocketMode"] = "kernel-connect"
    # 避免单次扫描冻结的主计划以及准备阶段的长期对象。
    gc.collect()
    gc.freeze()
    gc.set_threshold(20_000, 20, 20)
    try:
        async def run():
            nonlocal exp, rows
            # WSL 的源地址绑定可能同步等待。首批预绑只准备本地 socket，不连接平台。
            timing = {}
            if deferred:
                mark_readiness(timing, "bindingStarted")
                pipe.send(("bindingStarted", timing["bindingStarted"]))
            begin = time.monotonic()
            if not kernel_source:
                await client.http.prepare_source_sockets(reserve)
            info["sourceSocketPrepareSeconds"] = time.monotonic() - begin
            if deferred:
                mark_readiness(timing, "bindingFinished")
                pipe.send(("bindingFinished", timing["bindingFinished"]))
                plan, bound_session, bound_warm_session, bound_version = pipe.recv()
                index = WORKER_CPUS.index(cpu)
                with plan.open() as stream:
                    parts = partition_rows((json.loads(line) for line in stream), len(WORKER_CPUS))
                    rows = [row for assigned, row in parts if assigned == index]
                exp = Experiment(client, None, t, bound_session, bound_version, out,
                                 warm_session=bound_warm_session, evidence=evidence)
                gc.collect()
                gc.freeze()
                mark_readiness(timing, "ready")
                info["readiness"] = timing
            pipe.send(("ready", info))
            epoch, stop = pipe.recv()
            pipe.close()
            exp.deadline = stop + 30 * NS
            await dispatch(exp, rows, epoch, stop)
            await exp.close_tasks()
            info["httpFinishedNs"] = time.time_ns()

        asyncio.run(run())
    finally:
        pipe.close()
        # 先等待专用写线程刷新全部原件，再公布进程回执。最后一批空闲及预绑 socket 由内核回收。
        evidence.close()
        info["evidenceFlushedNs"] = time.time_ns()
        stats = {
            lane: dict(limits=limit, peakInflight=client.peaks[lane], **evidence.counts[lane])
            for lane, limit in slots.items()
        }
        write_json(
            out / "result.tmp",
            dict(
                info,
                plannedPrimaries=dict(Counter(r["action"] for r in rows or ())),
                laneStats=stats,
                evidenceDropped=dict(evidence.dropped),
                evidenceErrors=evidence.errors,
                driverErrors=exp.failures if exp else [],
                sourceBinds=client.http.sources.stats() if client.http.sources else None,
                unresolved=sorted(exp.unresolved) if exp else [],
                lastPaymentSentNs=exp.latest_payment_sent_ns if exp else 0,
            ),
        )
        (out / "result.tmp").replace(out / "result.json")
    if (exp and exp.failures) or evidence.dropped or evidence.errors:
        raise RuntimeError("发压进程存在执行或原件写入错误")


async def workers(out, t, rows, url, session, warm_session, version, slots, start_info, *,
                  prepare_fixtures=None, readiness=None, raw=None):
    from bt_drive import mark_readiness

    if set(os.sched_getaffinity(0)) != set(WORKER_CPUS):
        raise ValueError(f"容量发压需要 CPU {WORKER_CPUS}，实际为 {sorted(os.sched_getaffinity(0))}")
    ctx = multiprocessing.get_context("spawn")
    running = []
    ready = {}
    warm = t["load"]["warmupSeconds"]
    formal = t["load"]["formalSeconds"]
    valley = t["load"]["valleySeconds"]
    preparation = None
    timing = readiness["driver"] if readiness else None
    worker_timing = {}
    plan_sent = False
    sql_digest = None
    try:
        if timing is not None:
            mark_readiness(timing, "started")
            timing["workers"] = worker_timing
        parts = [None] * len(WORKER_CPUS) if prepare_fixtures else split_rows(rows, len(WORKER_CPUS))
        for cpu, source, part in zip(WORKER_CPUS, SOURCE_IPS, parts):
            path = out / "workers" / f"cpu{cpu}"
            path.mkdir(parents=True)
            pipe, child = ctx.Pipe()
            process = ctx.Process(
                target=worker,
                args=(child, cpu, source, url, path, t, part, session, warm_session, version, slots),
            )
            try:
                process.start()
            except BaseException:
                pipe.close()
                raise
            finally:
                child.close()
            running.append((cpu, path, pipe, process))
        binding_deadline = time.monotonic() + WORKER_READY_TIMEOUT_SECONDS
        ready_deadline = binding_deadline
        if prepare_fixtures:
            mark_readiness(timing, "workersStarted")
            preparation = asyncio.create_task(prepare_fixtures())
        while len(ready) != len(running):
            for cpu, _, pipe, process in running:
                if process.exitcode is not None:
                    raise RuntimeError(f"CPU {cpu} 驱动就绪前退出 {process.exitcode}")
                while cpu not in ready and pipe.poll():
                    kind, payload = pipe.recv()
                    if kind in ("bindingStarted", "bindingFinished") and preparation is not None:
                        worker_timing.setdefault(cpu, {})[kind] = payload
                        continue
                    if kind != "ready" or (preparation is not None and not plan_sent):
                        raise ValueError(f"CPU {cpu} 驱动就绪回执阶段不符 {kind}")
                    if payload["cpus"] != [cpu]:
                        raise ValueError(f"CPU {cpu} 驱动亲和性不符 {payload}")
                    ready[cpu] = payload
                    if preparation is not None:
                        if "bindingFinished" not in worker_timing.get(cpu, {}):
                            raise ValueError(f"CPU {cpu} 驱动就绪前未确认源地址预绑")
                        worker_timing[cpu]["ready"] = payload["readiness"]["ready"]
            if preparation is not None:
                if time.monotonic() >= binding_deadline and any(
                    "bindingFinished" not in worker_timing.get(cpu, {}) for cpu in WORKER_CPUS
                ):
                    raise TimeoutError("未收到两个容量发压进程的源地址预绑回执")
                if not plan_sent and preparation.done():
                    session, version, warm_session = preparation.result()
                    start_info["prepStartNs"] = readiness["fixture"]["started"]["atNs"]
                    mark_readiness(timing, "planReady")
                    ready_deadline = time.monotonic() + WORKER_READY_TIMEOUT_SECONDS
                    for _, _, pipe, _ in running:
                        pipe.send((out / "plan.jsonl", session, warm_session, version))
                    plan_sent = True
            if (preparation is None or plan_sent) and time.monotonic() >= ready_deadline:
                raise TimeoutError("未收到两个容量发压进程的就绪回执")
            await asyncio.sleep(0.02)

        prepared = mark_readiness(timing, "joined") if timing is not None else time.time_ns()
        epoch = prepared + (warm + 2) * NS
        stop = epoch + (formal + valley) * NS
        write_json(
            out / "run.json",
            dict(
                start_info,
                epochNs=epoch,
                stopNs=stop,
                sessionId=session,
                warmupSessionId=warm_session,
                driverCpus=list(WORKER_CPUS),
                httpTimeoutsMs=http_timeouts(t),
                driverLimits=dict(
                    regularInflight=t["load"]["maxInflight"],
                    purchaseInflight=slots["purchase"] * len(ready),
                    paymentInflight=slots["payment"] * len(ready),
                    followInflight=slots["follow"] * len(ready),
                    gateInflight=slots["gate"] * len(ready),
                    openFiles=min(r["openFiles"] for r in ready.values()),
                ),
                workers=list(ready.values()),
                warmupEpochNs=epoch,
                preparedNs=prepared,
                warmupStartNs=epoch - warm * NS,
                warmupEndNs=epoch,
            ),
        )
        if raw is not None and t["final"]["group"] == 5:
            from bt_final_mysql import observe
            from bt_fixture import Stores

            sql_digest = asyncio.create_task(observe(Stores(), out / "sql-digest.json", epoch, stop))
        if raw is not None and t["final"]["group"] == 6:
            import datetime as dt

            for row in rows:
                valid_until = dt.datetime.fromisoformat(row["expectedPaymentDeadline"].replace("Z", "+00:00"))
                if valid_until.timestamp() * NS < stop:
                    raise ValueError(f"Payment fixture expires during the input window: {row['requestId']}")
            from bt_drive import window

            window(raw, t["fault"]["kind"], epoch, epoch + formal * NS)
        for _, _, pipe, _ in running:
            pipe.send((epoch, stop))
        if timing is not None:
            mark_readiness(timing, "released")

        # 一路异常退出时，另一路继续按冻结时钟发完和排空。
        deadline = time.monotonic() + warm + formal + valley + 50
        while any(process.exitcode is None for _, _, _, process in running):
            if time.monotonic() > deadline:
                for cpu, _, _, process in running:
                    if process.exitcode is None:
                        print(f"CPU {cpu} 驱动等待退出超时，PID {process.pid}", file=sys.stderr, flush=True)
                        try:
                            os.kill(process.pid, signal.SIGUSR1)
                        except ProcessLookupError:
                            pass
                await asyncio.sleep(0.1)
                raise TimeoutError("容量发压进程未在截止后完成排空")
            await asyncio.sleep(0.10)
        if timing is not None:
            mark_readiness(timing, "workersExited")
            await until(stop)
        if sql_digest is not None:
            await sql_digest
    except BaseException as exc:
        if timing is not None:
            timing["error"] = repr(exc)
        raise
    finally:
        if timing is not None:
            mark_readiness(timing, "workerCleanupStarted")
        if sql_digest is not None and not sql_digest.done():
            sql_digest.cancel()
            await asyncio.gather(sql_digest, return_exceptions=True)
        if preparation is not None and not preparation.done():
            preparation.cancel()
        for _, _, pipe, process in running:
            pipe.close()
            if process.is_alive():
                process.terminate()
        for _, _, _, process in running:
            process.join(timeout=5)
            if process.is_alive():
                process.kill()
                process.join()
        if preparation is not None:
            await asyncio.gather(preparation, return_exceptions=True)
        # 子进程不改动同一文件。各自已写的行保序归并，失败时仍保留分片。
        complete = bool(running) and all(process.exitcode == 0 for _, _, _, process in running)
        worker_rows = []
        for cpu, path, _, process in running:
            result_path = path / "result.json"
            result = json.loads(result_path.read_text()) if result_path.is_file() else {}
            worker_rows.append(dict(ready.get(cpu, {"cpu": cpu}), exitCode=process.exitcode, result=result))
        write_json(out / "driver-workers.json", worker_rows)
        for name in EVIDENCE_STREAMS:
            filename = name + ".jsonl"
            with (out / filename).open("ab") as dst:
                for _, path, _, _ in running:
                    source = path / filename
                    if source.is_file():
                        with source.open("rb") as stream:
                            shutil.copyfileobj(stream, dst)
                        if complete:
                            source.unlink()
        if timing is not None:
            mark_readiness(timing, "workerCleanupFinished")
    return worker_rows


def add_fixture_overlap(readiness):
    fixture = readiness["fixture"]
    if "finished" not in fixture:
        return
    timing = readiness["driver"]
    overlap = timing.setdefault("fixtureOverlap", {})
    for cpu, worker_times in timing.get("workers", {}).items():
        if not {"bindingStarted", "bindingFinished"} <= worker_times.keys():
            continue
        start = max(fixture["started"], worker_times["bindingStarted"], key=lambda stamp: stamp["monotonicNs"])
        end = min(fixture["finished"], worker_times["bindingFinished"], key=lambda stamp: stamp["monotonicNs"])
        if start["monotonicNs"] < end["monotonicNs"]:
            overlap[cpu] = dict(
                started=start, finished=end, durationNs=end["monotonicNs"] - start["monotonicNs"]
            )


async def run(raw, t, args):
    from bt_drive import fixtures, issue_commit_window, mark_readiness, measured_fixtures
    from bt_fixture import Stores

    loop = asyncio.get_running_loop()
    owner = asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, owner.cancel)
    readiness = None
    try:
        out = raw / "client"
        out.mkdir()
        if t.get("runProfile") == FAST_RUN_PROFILE:
            readiness = dict(fixture={}, driver={})
        slots = dict(SLOTS)
        for lane, override in (("purchase", args.purchase_inflight), ("payment", args.payment_inflight)):
            if override is not None:
                slots[lane] = override
        if t["capacity"]["stage"] == "calibration" or t.get("final", {}).get("calibration"):
            from bt_capacity_drive_calibration import calibrate

            calibration = readiness.setdefault("calibration", {}) if readiness else None
            if calibration is not None:
                mark_readiness(calibration, "started")
            try:
                await calibrate(out, t, slots)
            finally:
                if calibration is not None:
                    mark_readiness(calibration, "finished")
        rows = list(arrivals(t))
        url = os.environ["BT_BASE_URL"]
        stores = Stores()
        start_info = {}

        async def prepare():
            d = Client(url, out, slots=t["load"]["maxInflight"], timeouts=http_timeouts(t))
            try:
                if readiness:
                    ids = await measured_fixtures(d, stores, t, rows, readiness["fixture"])
                else:
                    start_info["prepStartNs"] = time.time_ns()
                    ids = await fixtures(d, stores, t, rows)
            finally:
                d.close()
            (out / "witness.jsonl").touch(exist_ok=False)
            with (out / "plan.jsonl").open("x") as stream:
                for row in rows:
                    log(stream, row)
            return ids

        if readiness:
            stats = await workers(out, t, rows, url, None, None, None, slots, start_info,
                                  prepare_fixtures=prepare, readiness=readiness, raw=raw if "final" in t else None)
        else:
            session, version, warm_session = await prepare()
            stats = await workers(out, t, rows, url, session, warm_session, version, slots, start_info)
        errors = [f"CPU {r.get('cpu')} 驱动退出 {r['exitCode']}" for r in stats if r["exitCode"] != 0]
        errors.extend(error for r in stats for error in r["result"].get("driverErrors", ()))
        last_send = max((r["result"].get("lastPaymentSentNs", 0) for r in stats), default=0)
        if t.get("final", {}).get("group") == 6:
            deadline = json.loads((out / "run.json").read_text())["stopNs"] + t["final"]["paymentSettleSeconds"] * NS
            await until(deadline)
            observation = {"deadlineNs": deadline, "observedNs": time.time_ns()}
        else:
            if "final" in t:
                await until(json.loads((out / "run.json").read_text())["stopNs"] + 30 * NS)
            observation = await issue_commit_window(stores, last_send, issue_observation_seconds(t))
        write_json(
            out / "drain.json",
            dict(
                atNs=time.time_ns(),
                unresolved=sorted(rid for row in stats for rid in row["result"].get("unresolved", ())),
                driverErrors=errors,
                issueObservation=observation,
            ),
        )
        if errors:
            raise RuntimeError(errors[:3])
    finally:
        if readiness:
            mark_readiness(readiness["driver"], "cleanupStarted")
        try:
            loop.remove_signal_handler(signal.SIGTERM)
        finally:
            if readiness:
                add_fixture_overlap(readiness)
                mark_readiness(readiness["driver"], "cleanupFinished")
                write_json(out / "readiness.json", readiness)
