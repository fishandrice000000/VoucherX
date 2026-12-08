"""在已有待发申请上执行单场八路同号并发重提。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gc
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import threading

import c1
from c1 import b1, b2, run
from a1_review import state, target_rows
from evidence import events, write_json
from experiment_a1 import call

HERE = Path(__file__).resolve().parent
NAME = "c2"
TOPIC, GROUP = run.round_route(NAME)
RETRIES = 8
GROUP_WORKERS = 8


def retry(app, first, start, attempt):
    """等本组调用都就绪后发出一次真实普通 POST。"""
    try:
        start.wait(timeout=1)
    except threading.BrokenBarrierError:
        return {"attempt": attempt, "error": "driver_barrier"}
    receipt = call(app, run.CLAIM_PATH.format(first["activity"]), first["user"],
                   {"requestId": first["request_id"]})
    return {"attempt": attempt, **receipt}


def follow(app, first, releases, clients):
    rid = first["request_id"]
    trace = {"request_id": rid, "retries": []}
    try:
        if (first.get("status"), state(first)) == (202, "PENDING"):
            trace["before_retry"] = c1.pending_before_retry(app.services, rid)
            start = threading.Barrier(RETRIES)
            tasks = [clients.submit(retry, app, first, start, attempt) for attempt in range(1, RETRIES + 1)]
            trace["retries"] = [task.result() for task in tasks]
    except Exception as exc:
        trace["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        (releases / rid).touch(exist_ok=False)
    return trace


def measure(app, rows, activities, seconds):
    activity = b1.preflight(app, activities)
    targets = target_rows(rows)
    ready = {item["event"]: item for item in events(app.log)
             if item["event"] in ("c1_probe_ready", "c2_probe_ready")}
    if (len(ready) != 2 or any(int(item["targets"]) != len(targets) or int(item["pid"]) != app.process.pid
                               for item in ready.values()) or int(ready["c2_probe_ready"]["retries"]) != RETRIES):
        raise RuntimeError("C2 实验 JVM 未确认本场名单和并发数")
    print(f"C2 就绪，开始 {seconds} 秒负载，目标 {len(targets)} 个原号，每个重提 {RETRIES} 次", flush=True)
    with ThreadPoolExecutor(GROUP_WORKERS * RETRIES) as clients, ThreadPoolExecutor(GROUP_WORKERS) as checks:
        futures = []
        lock = threading.Lock()

        def send(application, row, budget, start):
            first = run.perform(application, row, budget, start)
            if row.get("request_id") in targets:
                with lock:
                    futures.append(checks.submit(follow, app, first, app.services.out / "releases", clients))
            return first

        enabled = gc.isenabled()
        gc.collect()
        gc.disable()
        try:
            replies, samples, load, _ = run.run_load(app.options, app, rows, seconds, worker=send)
        finally:
            if enabled:
                gc.enable()
            write_json(app.work / "followups.json", [task.result() for task in futures])
    c1.finish(app, activity, targets, replies, samples, load, TOPIC, GROUP)


def instrument(jar, artifact, build):
    compiled = b2.compile_probe(jar, build, HERE / "C2RetryProbe.java", package="com/voucherx/claim/",
                                dependencies=("com/voucherx/reservation/",))
    c1.instrument(jar, artifact, build, compiled)


def execute(out, jar):
    from c2_review import review
    with tempfile.TemporaryDirectory(prefix="vx-c2-") as scratch:
        build = Path(scratch)
        artifact = build / "c2.jar"
        instrument(jar, artifact, build)
        c1.run_trial(out, jar, artifact, NAME, measure, retries_per_target=RETRIES)
    return review(out, save=True)["passed"]


def main():
    from c2_review import review
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run", "review"))
    parser.add_argument("--jar", type=Path, default=b2.JAR)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.action == "plan":
        with tempfile.TemporaryDirectory() as tmp:
            _, trial = b2.settings(Path(tmp) / "plan", args.jar, NAME)
            plan = b2.plan(trial)
            del plan["arms"]
            print(json.dumps(plan | {"retries_per_target": RETRIES, "retries_planned": plan["targets"] * RETRIES}, indent=2))
        return 0
    out = args.out
    if out is None and "VOUCHERX_RESULT_DIR" in os.environ:
        out = Path(os.environ["VOUCHERX_RESULT_DIR"]) / "report"
    if out is None:
        parser.error("需要 --out 或远程任务的 VOUCHERX_RESULT_DIR")
    if args.action == "review":
        result = review(out)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(not result["passed"])
    return int(not execute(out.resolve(), args.jar.resolve()))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, run.interrupted)
    signal.signal(signal.SIGHUP, run.interrupted)
    sys.exit(main())
