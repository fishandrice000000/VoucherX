"""D2 新预占熔断实验。build 构建试验制品，review 复算，smoke/pair 启动隔离服务。"""
import argparse
from contextlib import contextmanager
from dataclasses import replace
import gc
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import tomllib
from unittest.mock import patch

import b1
from b1 import run
from config import configure
from d2_build import build
from d2_review import review_arm, review_pair
from evidence import fixture_preflight, write_json
from experiment_a1 import call, digest, poll_claim, redis, with_warmup

HERE, ROOT = b1.HERE, b1.ROOT
TEMPLATE = HERE.parent / "017-idempotency/a1.toml"
ARM = ("enabled", "bypass")
TOPIC, GROUP = run.round_route("d2")
READY_ID = "01940000-0000-4000-8000-000000000001"
FORMAL = dict(warmup=90, offset=30, duration=30, seconds=120, claim_rate=175, redemption_rate=10)
SMOKE = dict(warmup=0, offset=5, duration=12, seconds=27, claim_rate=30, redemption_rate=4)


def settings(out, jar, smoke):
    case = SMOKE if smoke else FORMAL
    doc = tomllib.loads(TEMPLATE.read_text())
    doc["rounds"] = [{"name": "d2"}]
    doc["load"].update({k: case[k] for k in ("seconds", "claim_rate", "redemption_rate")}, seed=1904)
    doc["fixtures"]["max_users"] += 2
    doc["app"].update({"voucherx.claim.admission.adaptive": False,
                       "voucherx.claim.redis.tokens-per-second": 210,
                       "voucherx.claim.delivery.scan-delay": "500ms",
                       "voucherx.claim.delivery.retry-batch": 64,
                       "logging.level.com.voucherx.admission": "DEBUG"})
    args = configure({"config": TEMPLATE, "out": out, "jar": jar}, ROOT, document_override=doc)
    trial = args.rounds["d2"]
    opts = trial.options
    if case["warmup"]:
        opts.workload, warmup = with_warmup(opts)
        opts.seconds += warmup
    opts.workload = replace(opts.workload, claim_users=opts.workload.claim_users + 2)
    return args, trial


@contextmanager
def timeout_sink(out, cpus):
    with (out / "sink.log").open("x") as log:
        proc = subprocess.Popen([sys.executable, "-B", str(HERE / "d2_sink.py"), str(out),
                                 *map(str, sorted(cpus))], stdout=log, stderr=log)
        try:
            def ready():
                if proc.poll() is not None:
                    raise RuntimeError("超时代理退出，详见 sink.log")
                file = out / "sink-ready"
                return int(text) if file.exists() and (text := file.read_text()) else None
            yield run.eventually(ready, 10)
        finally:
            proc.terminate()
            proc.wait(timeout=10)


class Application(run.Application):
    def __init__(self, db, work, trial, users, label):
        super().__init__(db, work, trial, users, label)
        self.flags.extend([f"-Dvoucherx.d2.sink=redis://127.0.0.1:{db.sink_port}",
                           f"-Dvoucherx.d2.window={db.out / 'window-ms.txt'}",
                           f"-Dvoucherx.d2.bypass={str(db.arm == 'bypass').lower()}"])
        self.metadata["jvm"] = list(self.flags)


def preflight(app, activity):
    db, work = app.services, app.work
    observed = b1.read(work / "observed-config.json")
    initial = {f"{a}/{b}": int(q) for a, b, q in db.sql(
        "SELECT activity_id,bucket_no,remaining_quantity FROM stock_bucket")}
    fixture = fixture_preflight(app.options, observed, initial, [activity])
    coupons = run.redemption_fixture_counts(db, app.options, [activity])
    write_json(work / "fixtures.json", {"checks": fixture, "initial": initial, "activity": activity, "redeem": coupons})
    if (not fixture["passed"] or observed["initial_token_rate"] != 210
            or coupons["eligible"] != app.options.workload.redemption_coupons):
        raise RuntimeError("开场池、库存、固定令牌或核销夹具不符")
    check = app.publish("d2-ready", 1, 1)
    app.await_entry([check])
    user = app.options.workload.claim_users - 1
    submit = call(app, run.CLAIM_PATH.format(check), user, {"requestId": READY_ID})
    polls = []
    result = poll_claim(app, {"request_id": READY_ID, "user": user}, polls)
    write_json(work / "ready.json", dict(submit=submit, polls=polls))
    if submit["status"] != 202 or result["status"] != 200 or (result["body"] or {}).get("status") != "SUCCEEDED":
        raise RuntimeError("真实预占、受理与 MQ 发券开场探测失败")


def redis_snapshot(db):
    server = next(line.split(":", 1)[1].strip() for line in redis(db, "INFO", "server") if line.startswith("run_id:"))
    active = redis(db, "HKEYS", "voucherx:active-claims:" + server)
    return dict(at_ns=time.time_ns(), server=server, active=[r for r in active if r])


def sample(app, origin):
    os.sched_setaffinity(0, app.services.cpu.collector)
    row = b1.sample(app, origin)
    row["cpu"] = sorted(os.sched_getaffinity(0))
    return row


def measure(case, app, rows, activities, seconds):
    activity, = activities
    db, work = app.services, app.work
    preflight(app, activity)
    fail = []

    def capture(window):
        try:
            os.sched_setaffinity(0, db.cpu.collector)
            time.sleep(max(0, (window["end_ns"] - time.monotonic_ns()) / 1e9 - 1.0))
            write_json(work / "fault-end-redis.json", redis_snapshot(db))
        except Exception as error:
            fail.append(error)

    collectors = []
    def begin(origin):
        window = b1.monotonic_window(db.out, case, origin)
        write_json(db.out / "phase.json", {"phase": "load", "at": run.iso()})
        start, end = ((window[k] + window["epoch_offset_ns"]) // 1_000_000 for k in ("start_ns", "end_ns"))
        path = db.out / "window-ms.txt"
        temp = path.with_suffix(".tmp")
        temp.write_text(f"{start}\n{end}\n")
        temp.rename(path)
        worker = threading.Thread(target=capture, args=(window,), daemon=True)
        collectors.append(worker)
        worker.start()

    gc.collect()
    enabled = gc.isenabled()
    gc.disable()
    try:
        replies, samples, load, _ = run.run_load(app.options, app, rows, seconds, begin)
    finally:
        if enabled:
            gc.enable()
    collectors[0].join()
    if fail:
        raise fail[0]
    b1.finish_measurement(app, activity, replies, samples, load, topic=TOPIC, group=GROUP)
    write_json(work / "drain-redis.json", redis_snapshot(db))


def run_arm(out, jar, arm, smoke=False):
    args, trial = settings(out, jar, smoke)
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "inputs.json", dict(arm=arm, case=SMOKE if smoke else FORMAL, jar_sha256=digest(jar),
               logical_sha256=trial.options.workload.logical_sha256, source=b1.read(jar.parent / "source.json"),
               config=trial.options.effective_app))
    mask = os.sched_getaffinity(0)
    try:
        run.require_cpu_mask(run.bind_driver(args.cpu), args.cpu.driver, "driver")
        with timeout_sink(out, args.cpu.collector) as port, run.Services(out, args.redis, args.cpu) as db:
            db.sink_port, db.arm = port, arm
            masks = db.observe_cpus()
            write_json(out / "cpus.json", {"service": masks, "driver": sorted(os.sched_getaffinity(0))})
            for name, observed in masks.items():
                for value in observed.values():
                    run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
            with patch.object(run, "Application", Application), patch.object(run, "sample_admission", sample):
                run.run_round(db, trial, measure=lambda *vals: measure(SMOKE if smoke else FORMAL, *vals))
    finally:
        os.sched_setaffinity(0, mask)
    result = review_arm(out)
    write_json(out / "result.json", result)
    return 2 if result["violations"] else int(bool(result["invalid"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("build", "smoke", "pair", "review"):
        cmd = commands.add_parser(action)
        cmd.add_argument("out", type=Path)
        if action in ("smoke", "pair"):
            cmd.add_argument("jar", type=Path)
        if action == "pair":
            cmd.add_argument("--first", choices=ARM, default=ARM[0])
    args = parser.parse_args()
    out = args.out.resolve()
    if args.action == "build":
        build(out)
        return 0
    if args.action == "review":
        result = review_pair(out)
        print(json.dumps(result, indent=2))
        return int(not result["valid_pair"])
    if args.action == "smoke":
        return run_arm(out, args.jar.resolve(), "enabled", smoke=True)
    order = [args.first, next(arm for arm in ARM if arm != args.first)]
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "order.json", order)
    for arm in order:
        status = run_arm(out / arm, args.jar.resolve(), arm)
        if status:
            return status
    result = review_pair(out)
    write_json(out / "result.json", result)
    return int(not result["valid_pair"])


if __name__ == "__main__":
    sys.exit(main())
