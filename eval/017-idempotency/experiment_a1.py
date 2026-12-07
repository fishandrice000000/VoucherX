"""A1 预占确认未知的配对实验。plan 和 review 不连接服务。"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import signal
import sys
import tempfile
import threading
import time
from uuid import UUID
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts/eval"))
import run
from config import configure
from evidence import fixture_preflight, write_json
from a1_review import read, review_arm, target_rows

RESOURCE = "BOOT-INF/classes/redis/reservations.lua"
PROBE_ID = "00000000-0000-4000-8000-000000001701"
WARMUP_RATES = (50, 100)
WARMUP_STAGE_SECONDS = 45


def instrument(source, destination, wrapper=HERE / "observe-result.lua"):
    """保留 Boot 嵌套依赖存储方式，在新制品里包装实际装载的 Lua。"""
    with ZipFile(source) as src, ZipFile(destination, "x") as dst:
        if src.namelist().count(RESOURCE) != 1:
            raise ValueError("输入 JAR 应恰有一个抢券脚本")
        for entry in src.infolist():
            data = src.read(entry)
            if entry.filename == RESOURCE:
                data = b'local function voucherx_original()\n' + data + b'\nend\n' + wrapper.read_bytes()
            dst.writestr(entry, data)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def redis(db, *args):
    reply = db.docker("exec", db.name("redis"), "redis-cli", "-e", "--raw", *map(str, args))
    return reply.stdout.rstrip("\n").splitlines()


def balances(db, activity):
    return {f"{activity}/{bucket}": int(quantity) for bucket, quantity in db.sql(
        f"SELECT bucket_no,remaining_quantity FROM stock_bucket WHERE activity_id={int(activity)}")}


def call(app, path, role, body=None):
    sent_at = run.iso(timespec="microseconds")
    status, response = app.request(path, role, body)
    return {"sent_at": sent_at, "reply_at": run.iso(timespec="microseconds"), "status": status, "body": response}


def poll_claim(app, row, receipts):
    deadline = time.monotonic() + app.options.drain_timeout
    while True:
        receipt = call(app, "/api/claims/" + row["request_id"], row["user"])
        receipts.append(receipt)
        body = receipt["body"]
        if isinstance(body, dict) and body.get("status") in ("SUCCEEDED", "CLOSED", "FAILED"):
            return receipt
        if time.monotonic() >= deadline:
            return receipt
        time.sleep(.10)


def observe_original(app, row, server, trace):
    """独立读取原占用、主库和只读 GET，将已取得的取证逐项保留。"""
    db = app.services
    key, user, activity = row["request_id"], row["user"], row["activity"]
    meta = f"voucherx:activity:{activity}:1"
    trace["observe_start"] = run.iso(timespec="microseconds")
    script = ("return {redis.call('HGET',KEYS[1],ARGV[1]) or '-',"
              "redis.call('HGET',KEYS[2],ARGV[2]) or '-',"
              "redis.call('ZSCORE',KEYS[3],ARGV[1]..':'..ARGV[2]) or '-',"
              "redis.call('HGET',KEYS[4],ARGV[2]) or '-'}")
    holder, binding, due_ms, arrived = redis(db, "EVAL", script, 4, meta + ":holders",
                                    "voucherx:active-claims:" + server, meta + ":due", meta + ":arrivals", user, key)
    trace.update(holder=holder, binding=binding, due_ms=due_ms, arrived=arrived)
    binary = f"UNHEX('{UUID(key).hex}')"
    counts, = db.sql(f"SELECT (SELECT COUNT(*) FROM claim_request WHERE request_id={binary}),"
                     f"(SELECT COUNT(*) FROM user_coupon WHERE claim_request_id={binary})")
    trace["claim_rows"], trace["coupon_rows"] = map(int, counts)
    trace["observe_end"] = run.iso(timespec="microseconds")
    trace["lookup"] = call(app, "/api/claims/" + key, user)


def trace_target(app, row, server):
    key, user, activity = row["request_id"], row["user"], row["activity"]
    trace = {"request_id": key, "polls": []}
    try:
        observe_original(app, row, server, trace)
        trace["verify"] = call(app, run.CLAIM_PATH.format(activity), user,
                               {"requestId": key, "verifyExistingReservation": True})
        poll_claim(app, row, trace["polls"])
    except Exception as exc:
        trace["error"] = f"{type(exc).__name__}: {exc}"
    return trace


def recovery_probe(app, activity, user):
    row = {"kind": "claim", "user": user, "activity": activity, "request_id": PROBE_ID}
    submit = call(app, run.CLAIM_PATH.format(activity), user, {"requestId": PROBE_ID})
    polls = []
    found = poll_claim(app, row, polls)
    probe = {"claim": row, "submit": submit, "polls": polls}
    body = found["body"]
    if found["status"] == 200 and isinstance(body, dict) and isinstance(body.get("coupon"), dict):
        coupon = body["coupon"].get("id")
        if type(coupon) is int and coupon > 0:
            no = "a1-recovery-redemption"
            probe["redemption"] = {"kind": "redeem", "request_no": no, "coupon": coupon}
            probe["redeem"] = call(app, run.REDEEM_PATH, "merchant", {"requestNo": no, "couponId": coupon})
            probe["readback"] = call(app, run.REDEEM_PATH + "?requestNo=" + no, "merchant")
    return probe


def measure(arm, app, rows, activities, seconds):
    work, db, opts = app.work, app.services, app.options
    activity, = activities
    targets = target_rows(rows)
    server = app.await_entry(activities)
    before = balances(db, activity)
    observed = read(work / "observed-config.json")
    # 公共预检同时核实单独的预发核销活动（仅一桶，余额为零）。
    all_buckets = {f"{a}/{b}": int(q) for a, b, q in db.sql(
        "SELECT activity_id,bucket_no,remaining_quantity FROM stock_bucket")}
    fixture = fixture_preflight(opts, observed, all_buckets, activities)
    fixture["redemption_inputs"] = run.redemption_fixture_counts(db, opts, activities)
    write_json(work / "preflight.json", fixture)
    redeem_count = opts.workload.redemption_coupons
    if not fixture["passed"] or fixture["redemption_inputs"] != {
            "issued": redeem_count, "activities": 1, "eligible": redeem_count, "already_redeemed": 0}:
        raise ValueError("开场夹具不符合计划")
    write_json(work / "before.json", before)
    manifest = [value for key in targets for value in (key, arm)]
    if redis(db, "HSET", "eval:a1:targets", *manifest) != [str(len(targets))]:
        raise RuntimeError("目标名单未在空白隔离环境中装载")
    write_json(work / "targets.json", list(targets))
    monitor_stop = threading.Event()
    samples = []
    starting = time.monotonic() + .5
    monitor = threading.Thread(target=run.observe_admission, args=(app, monitor_stop, samples, starting))
    monitor.start()
    try:
        with (work / "target-traces.jsonl").open("x", buffering=1) as stream, ThreadPoolExecutor(32) as checks:
            lock = threading.Lock()
            pending_traces = []

            def follow(first):
                trace = trace_target(app, first, server)
                with lock:
                    stream.write(json.dumps({**trace, "first": first}) + "\n")

            def send(application, row, budget, start):
                first = run.perform(application, row, budget, start)
                if row.get("request_id") in targets:
                    with lock:
                        pending_traces.append(checks.submit(follow, first))
                return first

            with ThreadPoolExecutor(opts.concurrency) as workers:
                futures, omitted = run.dispatch_rows(workers, opts, app, rows, starting, worker=send)
                responses = sorted(omitted + [f.result() for f in futures], key=lambda r: r["offset"])
                write_json(work / "responses.json", responses)
            for future in pending_traces:
                future.result()
    finally:
        monitor_stop.set()
        monitor.join()
        write_json(work / "admission.json", samples)

    probe = recovery_probe(app, activity, opts.workload.claim_users)
    write_json(work / "recovery-probe.json", probe)
    drain_start = run.iso(timespec="microseconds")
    drained = run.drained(db, activities, opts.drain_timeout)
    drain_observed = run.iso(timespec="microseconds")
    meta = f"voucherx:activity:{activity}:1"
    deadline = time.monotonic() + opts.drain_timeout
    while redis(db, "HLEN", meta + ":holders") != ["0"] and time.monotonic() < deadline:
        time.sleep(.15)
    # 不把轮末 HLEN=0 当成逐号证据，同时核实占用表、到期队列和全局绑定。
    owners = redis(db, "HGETALL", meta + ":holders")
    active = redis(db, "HGETALL", "voucherx:active-claims:" + server)
    end = {"drained": drained, "drain_started_at": drain_start, "drain_observed_at": drain_observed,
           "holders": dict(zip(owners[::2], owners[1::2], strict=True)),
           "active": dict(zip(active[::2], active[1::2], strict=True)),
           "due": redis(db, "ZRANGE", meta + ":due", 0, -1), "quota": int(redis(db, "HGET", meta, "quota")[0]),
           "dropped": redis(db, "SMEMBERS", "eval:a1:dropped"), "stock_buckets": balances(db, activity)}
    write_json(work / "redis-events.json", [json.loads(line) for line in redis(db, "LRANGE", "eval:a1:events", 0, -1)])
    write_json(work / "end.json", end)
    write_json(work / "database.json", db.snapshot())


def with_warmup(options):
    """在正式段前回放相同预热。正式请求的原号、账号和相对到达顺序沿用原计划。"""
    workload = options.workload
    claims, redemptions = workload.claim_users, workload.redemption_coupons
    warmup = []
    for index, rate in enumerate(WARMUP_RATES):
        settings = SimpleNamespace(seconds=WARMUP_STAGE_SECONDS, claim_rate=rate,
                                   redemption_rate=options.redemption_rate, seed=options.seed + index + 1)
        rows, _ = run.planned_rows(settings, [1], "mixed", options.buckets, "ordinary")
        for row in rows:
            row.update(phase="warmup", offset=row["offset"] + index * WARMUP_STAGE_SECONDS)
            if row["kind"] == "claim":
                row["user"] += claims
            else:
                row.update(coupon=row["coupon"] + redemptions,
                           request_no=f"warmup-{index}-{row['request_no']}")
        claims += rate * WARMUP_STAGE_SECONDS
        redemptions += options.redemption_rate * WARMUP_STAGE_SECONDS
        warmup.extend(rows)
    duration = len(WARMUP_RATES) * WARMUP_STAGE_SECONDS
    rows = (*warmup, *({**r, "offset": r["offset"] + duration} for r in workload.rows))
    logical = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if claims + redemptions + 1 > options.fixtures["max_users"]:
        raise ValueError("预热、正式段及恢复探针合计超过账号预算")
    return replace(workload, rows=rows, claim_users=claims + 1, redemption_coupons=redemptions,
                   logical_sha256=logical), duration


def prepare(out, jar, *, warmup=True):
    args = configure({"config": HERE / "a1.toml", "out": out, "jar": jar}, run.ROOT)
    trial = args.rounds["a1"]
    if warmup:
        trial.options.workload, duration = with_warmup(trial.options)
        trial.options.seconds += duration
    return args, trial


def execute(out, jar):
    with tempfile.TemporaryDirectory(prefix="vx-a1-") as scratch:
        derived = Path(scratch) / "a1.jar"
        instrument(jar, derived)
        args, trial = prepare(out, derived)
        cpu = run.bind_driver(args.cpu)
        run.require_cpu_mask(cpu, args.cpu.driver, "发生器")
        out.mkdir(parents=True, exist_ok=False)
        write_json(out / "environment.json", {"commit": run.command("git", "rev-parse", "HEAD").stdout.strip(),
                   "dirty": bool(run.command("git", "status", "--porcelain").stdout), "source_jar": digest(jar),
                   "experiment_jar": digest(derived), "config_sha256": digest(HERE / "a1.toml"),
                   "logical_sha256": trial.options.workload.logical_sha256, "driver_cpus": sorted(cpu)})
        results = {}
        for arm in ("control", "fault"):
            base = out / arm
            base.mkdir()
            with run.Services(base, args.redis, args.cpu) as db:
                masks = db.observe_cpus()
                write_json(base / "services.json", {"cpus": masks, "redis": db.redis_config()})
                for name, mask in masks.items():
                    for value in mask.values():
                        run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
                run.run_round(db, trial, measure=lambda *a: measure(arm, *a))
            results[arm] = review_arm(base / trial.name, arm, save_details=True)
            write_json(out / "pair.json", pair_report(out, results))
            if not results[arm]["passed"]:
                break
        return pair_report(out, results)["passed"]


def pair_report(out, results):
    frozen = read(out / "environment.json")["logical_sha256"]
    paired = set(results) == {"control", "fault"} and all(r["logical_sha256"] == frozen for r in results.values())
    return {"paired_inputs": paired, "arms": results, "passed": paired and all(r["passed"] for r in results.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run", "review"))
    parser.add_argument("--jar", type=Path, default=run.ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--out", type=Path)
    cli = parser.parse_args()
    out = cli.out or (Path(os.environ["VOUCHERX_RESULT_DIR"]) / "report" if "VOUCHERX_RESULT_DIR" in os.environ else None)
    if cli.action == "plan":
        with tempfile.TemporaryDirectory() as scratch:
            _, trial = prepare(Path(scratch) / "plan", cli.jar)
            rows = trial.options.workload.rows
            formal = [r for r in rows if r["phase"] == "steady"]
            start = int(min(r["offset"] for r in formal))
            print(json.dumps({"warmup_seconds": start, "seconds": trial.options.seconds - start,
                              "claims": sum(r["kind"] == "claim" for r in formal),
                              "redemptions": sum(r["kind"] == "redeem" for r in formal),
                              "targets": len(target_rows(rows)),
                              "logical_sha256": trial.options.workload.logical_sha256}, indent=2))
        return 0
    if out is None:
        parser.error("需要 --out 或远程任务的 VOUCHERX_RESULT_DIR")
    if cli.action == "review":
        results = {arm: review_arm(out / arm / "a1", arm) for arm in ("control", "fault")
                   if (out / arm / "a1/database.json").is_file()}
        report = pair_report(out, results)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["passed"] else 1
    return 0 if execute(out.resolve(), cli.jar.resolve()) else 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, run.interrupted)
    signal.signal(signal.SIGHUP, run.interrupted)
    sys.exit(main())
