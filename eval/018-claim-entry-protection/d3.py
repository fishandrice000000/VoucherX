"""D3 单场整库失联摸底，构建临时制品，采用正式 HTTP 鉴权和受理回执。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
import gc
import gzip
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time
import tomllib
from unittest.mock import patch
from uuid import NAMESPACE_OID, UUID, uuid5

import d1
from d1 import Application, balances, call, fixture_preflight, recovery_probe, redis, run, write_json
from d3_build import build
from d3_parallel import run_parallel, sleep_until, stub, summary

PARALLEL_CPUS = "8,12,14,16"
STUB_CPU = 18
BUDGET = {"voucherx.claim.lookup.post-per-second": 200, "voucherx.claim.lookup.get-per-second": 200,
          "voucherx.claim.lookup.concurrency": 8}


@dataclass(frozen=True)
class Load:
    post: int
    seconds: int = 180
    parallel: bool = False
    bounded: bool = False

    @property
    def get(self):
        return self.post // 20

    @property
    def redeem(self):
        return self.post // 50


def settings(out, jar, load):
    doc = tomllib.loads(d1.TEMPLATE.read_text())
    doc["rounds"] = [{"name": "d3"}]
    doc["load"].update(seconds=load.seconds, claim_rate=load.post, redemption_rate=load.redeem,
                       seed=1809, drain_timeout_seconds=60)
    doc["fixtures"]["max_users"] = (load.post + load.get + load.redeem) * load.seconds + 1
    doc["app"].update({"voucherx.claim.delivery.scan-delay": "500ms", "voucherx.claim.delivery.retry-batch": 64})
    if load.parallel:
        doc["environment"]["cpu"]["driver_cpus"] = PARALLEL_CPUS
    if load.bounded:
        doc["app"].update(BUDGET)
    args = d1.configure({"config": d1.TEMPLATE, "out": out, "jar": jar}, d1.ROOT, document_override=doc)
    opts = args.rounds["d3"].options
    opts.workload = replace(opts.workload, claim_users=opts.workload.claim_users + load.get * load.seconds + 1)
    return args


def historical(activity, load):
    return [dict(kind="get", method="GET", user=load.post * load.seconds + i + 1, activity=activity,
                 request_id=str(UUID(bytes=uuid5(NAMESPACE_OID, f"voucherx-d3-accepted-{i}").bytes, version=4)),
                 offset=(i + .5) / load.get)
            for i in range(load.get * load.seconds)]


def prepare(app, activity, queries):
    db = app.services
    stock = {f"{a}/{b}": int(q) for a, b, q in db.sql("SELECT activity_id,bucket_no,remaining_quantity FROM stock_bucket")}
    checks = fixture_preflight(app.options, json.loads((app.work / "observed-config.json").read_text()), stock, [activity])
    coupons = run.redemption_fixture_counts(db, app.options, [activity])
    write_json(app.work / "fixtures.json", dict(checks=checks, redemption=coupons))
    if not checks["passed"] or coupons["eligible"] != app.options.workload.redemption_coupons:
        raise RuntimeError("正式夹具与配置不符")
    path = run.CLAIM_PATH.format(activity)
    def accept(row):
        attempts = []
        for _ in range(8):
            receipt = call(app, path, row["user"], {"requestId": row["request_id"]})
            attempts.append(receipt)
            if receipt["status"] in (200, 202):
                break
            time.sleep(.25)
        return dict(user=row["user"], request_id=row["request_id"], attempts=attempts)
    start = time.monotonic()
    with ThreadPoolExecutor(24) as pool:
        futures = []
        for i, row in enumerate(queries):
            time.sleep(max(0, start + i / 65 - time.monotonic()))
            futures.append(pool.submit(accept, row))
        history = [future.result() for future in futures]
    write_json(app.work / "accepted.json", history)
    if not all(r["attempts"][-1]["status"] in (200, 202) for r in history):
        raise RuntimeError("部分原号未正常受理")
    if not run.drained(db, [activity], 60):
        raise RuntimeError("夹具发券未排空")
    initial = db.snapshot()
    write_json(app.work / "before-db.json", initial)
    if any(initial["violations"].values()) or any(
            not (c := initial["claims"].get(row["request_id"])) or c["status"] != "SUCCEEDED"
            or not c["coupon"] or c["user"] != row["user"] or c["activity"] != activity for row in queries):
        raise RuntimeError("正式 GET 夹具未取得本人原券")


def redis_ping(db):
    try:
        with socket.create_connection(("127.0.0.1", db.redis_port), timeout=.6) as client:
            client.sendall(b"*1\r\n$4\r\nPING\r\n")
            return client.recv(32).decode().strip()
    except (OSError, TimeoutError) as error:
        return type(error).__name__


def server_id(db):
    return next(line.partition(":")[2].strip() for line in redis(db, "INFO", "server") if line.startswith("run_id:"))


def worker(app, row, budget, origin):
    if row["kind"] != "get":
        return run.perform(app, row, budget, origin)
    try:
        start = time.monotonic() - origin
        reply = call(app, "/api/claims/" + row["request_id"], row["user"])
        return dict(row, **reply, sent=True, start_s=start, done_s=time.monotonic() - origin)
    finally:
        budget.release()


def sample(app, origin):
    db = app.services
    os.sched_setaffinity(0, db.cpu.collector)
    row = dict(at_s=time.monotonic() - origin, mysql_cpu_s=run.cpu_seconds(db.mysql_pid),
               app_cpu_s=run.cpu_seconds(app.process.pid))
    for pool in ("voucherx-ordinary", "voucherx-redemption"):
        for metric in ("pending", "active"):
            entries = app.metric("hikaricp.connections." + metric, "pool:" + pool)
            row[pool + "/" + metric] = next((m["value"] for m in entries if m["statistic"] == "VALUE"), None)
    return row


def save_replies(work, replies):
    with gzip.open(work / "responses.jsonl.gz", "wt", encoding="utf8") as output:
        for row in replies:
            output.write(json.dumps(row, separators=(",", ":")) + "\n")


def verify_driver(out, args, trial, load):
    opts = trial.options
    sequence = sorted(list(opts.workload.rows) + historical(1, load), key=lambda r: r["offset"])
    print(f"用本地 HTTP 回包校验 {load.post + load.get + load.redeem}/s，{load.seconds}秒", flush=True)
    with stub(STUB_CPU) as port:
        replies, window, masks = run_parallel(sequence, load.seconds, args.cpu.driver, port, "calibration",
                                              opts.request_timeout, opts.concurrency)
    result = summary(replies, load.seconds, masks)
    expected = dict(claim=(load.post, "503"), get=(load.get, "200"), redeem=(load.redeem, "200"))
    passed = all(c["planned"] == c["in_window"] == rate * load.seconds and c["statuses"] == {status: c["planned"]}
                 for kind, (rate, status) in expected.items() if (c := result["channels"][kind]))
    write_json(out / "driver-calibration.json", dict(**result, passed=passed, stub_cpu=STUB_CPU, window=window))
    if not passed:
        raise RuntimeError("本地 HTTP 校验未满额，以 driver-calibration.json 定位")
    print(f"发生器校验通过，窗内实发 {len(replies)} 笔", flush=True)


def parallel_measure(app, sequence, seconds):
    db, opts = app.services, app.options
    samples = []

    def capture(origin):
        stop = threading.Event()
        monitor = threading.Thread(target=run.observe_admission, args=(app, stop, samples, origin), daemon=True)
        monitor.start()
        try:
            sleep_until(origin + seconds)
            return dict(java_cpu=run.cpu_seconds(app.process.pid), mysql_cpu=run.cpu_seconds(db.mysql_pid))
        finally:
            stop.set()
            monitor.join(opts.request_timeout + 1)

    replies, window, masks = run_parallel(sequence, seconds, db.cpu.driver, app.http_port, db.token,
                                          opts.request_timeout, opts.concurrency, capture)
    write_json(app.work / "driver-formal.json", summary(replies, seconds, masks))
    return replies, samples, window


def measure(app, rows, activities, seconds, load):
    db, work = app.services, app.work
    activity, = activities
    queries = historical(activity, load)
    print(f"准备 {len(queries)} 个真实受理原号，核销夹具 {load.redeem * seconds} 张已造数", flush=True)
    prepare(app, activity, queries)
    sequence = sorted(rows + queries, key=lambda r: r["offset"])
    write_json(work / "queries.json", queries)
    write_json(work / "stock-before.json", balances(db, activity))
    fault = dict(before_ping=redis_ping(db), before_id=server_id(db))
    container = db.name("redis")
    if fault["before_ping"] != "+PONG":
        raise RuntimeError("故障前 Redis 尚未就绪")
    db.docker("pause", container)
    try:
        fault.update(paused_at=run.iso(), paused=db.docker("inspect", "-f", "{{.State.Paused}}", container).stdout.strip(),
                     paused_ping=redis_ping(db))
        if fault["paused"] != "true" or fault["paused_ping"] != "TimeoutError":
            raise RuntimeError(f"故障未生效 {fault}")
        # 等待健康时期的判定样本离开 10s 滑动窗口，再以真实原号校准故障分支。
        time.sleep(10)
        with ThreadPoolExecutor(12) as pool:
            fault["calibration"] = list(pool.map(lambda r: call(app, "/api/claims/" + r["request_id"], r["user"]),
                                                 queries[:12]))
        # 校准使用正式原号，复算按事件时间排除这些额外的 GET。
        write_json(work / "fault.json", fault)
        write_json(work / "metrics-before.json", run.metric_snapshot(app))
        write_json(work / "sql-before.json", db.database_counters())
        gc.collect()
        gc.disable()
        print(f"开始单场正式发流 {load.post}/{load.get}/{load.redeem}，{seconds}秒", flush=True)
        try:
            if load.parallel:
                replies, samples, window = parallel_measure(app, sequence, seconds)
            else:
                replies, samples, window, _ = run.run_load(app.options, app, sequence, seconds, worker=worker)
        finally:
            gc.enable()
        fault["last_response_at"] = max(r["reply_at"] for r in replies if r["sent"])
        fault["end_ping"] = redis_ping(db)
        write_json(work / "sql-after.json", db.database_counters())
        write_json(work / "metrics-after.json", run.metric_snapshot(app))
    finally:
        db.docker("unpause", container)
        fault.update(resumed_at=run.iso(), after_ping=redis_ping(db), after_id=server_id(db))
        write_json(work / "fault.json", fault)
    print("正式段结束，核对主库、原券、位点和恢复探针", flush=True)
    save_replies(work, replies)
    write_json(work / "samples.json", samples)
    write_json(work / "window.json", window)
    write_json(work / "after-db.json", db.snapshot())
    write_json(work / "stock-after.json", balances(db, activity))
    uncertain = []
    for r in replies:
        if r["sent"] and (r["status"] is None or (r.get("body") or {}).get("code") == "OUTCOME_UNKNOWN"):
            if r["kind"] == "redeem":
                receipt = call(app, run.REDEEM_PATH + "?requestNo=" + r["request_no"], "merchant")
            else:
                receipt = call(app, "/api/claims/" + r["request_id"], r["user"])
            uncertain.append(dict(original=r, readback=receipt))
    write_json(work / "uncertain.json", uncertain)
    lag, detail = d1.broker_lag(db, *run.round_route("d3"))
    (work / "consumer-progress.txt").write_text(detail)
    write_json(work / "drain.json", dict(mysql=run.drained(db, [activity], 60), mq=lag,
               redis=[s for s in redis(db, "HKEYS", "voucherx:active-claims:" + fault["after_id"]) if s]))
    time.sleep(3.1)
    probe = recovery_probe(app, activity, app.options.workload.claim_users)
    write_json(work / "recovery.json", probe)
    write_json(work / "final-db.json", db.snapshot())
    write_json(work / "stock-final.json", balances(db, activity))


def execute(out, load):
    from d3_review import review
    jar = out.parent / "d3.jar"
    if out.exists() or jar.exists():
        raise ValueError("D3 需要独占的新输出目录")
    manifest = build(jar, bounded=load.bounded)
    args = settings(out, jar, load)
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "build.json", manifest)
    trial = args.rounds["d3"]
    write_json(out / "settings.json", dict(duration=load.seconds, post=load.post, get=load.get, redeem=load.redeem,
               parallel=load.parallel, bounded=load.bounded, app=trial.options.effective_app,
               instrumentation=("observe original ClaimEntryReads.Budget.acquire" if load.bounded
                                else "ClaimEntryReads.acquire unconditionally permits")))
    run.require_cpu_mask(run.bind_driver(args.cpu), args.cpu.driver, "driver")
    if load.parallel:
        verify_driver(out, args, trial, load)
    with run.Services(out, args.redis, args.cpu) as db:
        cpus = db.observe_cpus()
        for name, mask in cpus.items():
            for value in mask.values():
                run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
        write_json(out / "cpu.json", dict(driver=sorted(os.sched_getaffinity(0)), services=cpus,
                                          collector=sorted(args.cpu.collector)))
        with patch.object(run, "Application", Application), patch.object(run, "sample_admission", sample):
            run.run_round(db, trial, measure=lambda *args: measure(*args, load=load))
    result = review(out)
    write_json(out / "result.json", result)
    return 0 if result["passed"] else 2


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--post-rate", type=int, default=500, help="全新 POST/s，GET 为其 5%%，核销为其 2%%")
    parser.add_argument("--seconds", type=int, default=180, help="正式段秒数")
    parser.add_argument("--parallel", action="store_true", help="多进程发流，先用本地 HTTP 服务校验供量")
    parser.add_argument("--bounded", action="store_true", help="使用真实故障回查预算，POST/GET 各 200/s、各最多 8 笔在查")
    cli = parser.parse_args()
    if cli.post_rate <= 0 or cli.post_rate % 100:
        parser.error("--post-rate 需为 100 的正整数倍，使三路请求速率均为整数")
    if cli.seconds <= 0:
        parser.error("--seconds 必须大于零")
    sys.exit(execute(cli.out.resolve(), Load(cli.post_rate, cli.seconds, cli.parallel, cli.bounded)))
