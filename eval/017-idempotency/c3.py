"""同一账号用两个原号争末张，背景混合负载使用独立活动。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gc
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import time
from uuid import UUID

import c1
from c1 import b1, b2, run
from a1_review import state
from evidence import events, write_json
from experiment_a1 import call, redis

NAME = "c3"
TOPIC, GROUP = run.round_route(NAME)
SAMPLES = 20
BUCKETS = 128
PREFILL_RATE = 150
FIRST_OFFSET = 92
SPACING = 5


def sample_ids():
    return [(str(UUID(int=(0xC3 << 120) | (2 * i), version=4)),
             str(UUID(int=(0xC3 << 120) | (2 * i + 1), version=4))) for i in range(SAMPLES)]


def snapshot(db, row, server):
    """隔离活动内记录 Redis 持有人、R1/R2 绑定以及 MySQL 两号的可见事实。"""
    activity, user = row["activity"], row["user"]
    first, other = row["request_id"], row["other_id"]
    meta = f"voucherx:activity:{activity}:1"
    captured_after = run.iso(timespec="microseconds")
    values = redis(db, "EVAL", """
        return {redis.call('HGET',KEYS[1],'quota') or '-',
                redis.call('HGET',KEYS[1]..':holders',ARGV[1]) or '-',
                redis.call('HLEN',KEYS[1]..':holders'),
                redis.call('ZCARD',KEYS[1]..':due'),
                redis.call('HGET',KEYS[2],ARGV[2]) or '-',
                redis.call('HGET',KEYS[2],ARGV[3]) or '-',
                redis.call('SISMEMBER',KEYS[1]..':claimed',ARGV[1])}
        """, 2, meta, "voucherx:active-claims:" + server, user, first, other)
    quota, owner, holders, due, binding, other_binding, claimed = values
    r1, r2 = (f"UNHEX('{UUID(rid).hex}')" for rid in (first, other))
    (stock, buckets, status, accepted, r1_count, r2_count, user_coupons), = db.sql(f"""
        SELECT (SELECT SUM(remaining_quantity) FROM stock_bucket WHERE activity_id={activity}),
               (SELECT COUNT(*) FROM stock_bucket WHERE activity_id={activity}),
               COALESCE((SELECT status FROM claim_request WHERE request_id={r1}),'-'),
               COALESCE((SELECT accepted_at FROM claim_request WHERE request_id={r1}),0),
               (SELECT COUNT(*) FROM claim_request WHERE request_id={r1} AND activity_id={activity} AND user_id={user}),
               (SELECT COUNT(*) FROM claim_request WHERE request_id={r2}),
               (SELECT COUNT(*) FROM user_coupon WHERE activity_id={activity} AND user_id={user})""")
    return dict(started_at=captured_after, observed_at=run.iso(timespec="microseconds"),
                quota=int(quota), owner=owner, holders=int(holders), due=int(due), binding=binding,
                other_binding=other_binding, claimed=int(claimed), stock=int(stock), buckets=int(buckets),
                status=status, accepted=accepted, r1_count=int(r1_count), r2_count=int(r2_count),
                user_coupons=int(user_coupons))


def prefill(app, cases):
    """使用真实抢券链路在每个活动发出 127 张券，留一张给目标账号。"""
    planned = []
    for user in range(1, BUCKETS):
        for row in cases:
            index = len(planned)
            planned.append(dict(kind="claim", activity=row["activity"], user=user, offset=index / PREFILL_RATE,
                                request_id=str(UUID(int=(0xC4 << 120) | index, version=4))))
    with ThreadPoolExecutor(64) as pool:
        futures, omitted = run.dispatch_rows(pool, app.options, app, planned, time.monotonic() + .2)
        replies = [future.result() for future in futures] + omitted
    write_json(app.work / "prefill.json", replies)
    if any(not r["sent"] or (r.get("status"), state(r)) != (202, "PENDING") for r in replies):
        raise RuntimeError("末张夹具预发收到意外回执")
    if not run.drained(app.services, [r["activity"] for r in cases], 30):
        raise RuntimeError("末张夹具预发未排空")


def post(app, row, rid):
    return call(app, run.CLAIM_PATH.format(row["activity"]), row["user"], {"requestId": rid})


def get(app, row, rid):
    return call(app, "/api/claims/" + rid, row["user"])


def race(app, row, server):
    trace = {"case": row}
    first = row["request_id"]
    try:
        trace["before"] = snapshot(app.services, row, server)
        trace["first"] = post(app, row, first)
        trace["window"] = snapshot(app.services, row, server)
        trace["other"] = post(app, row, row["other_id"])
        pointer = (trace["other"].get("body") or {}).get("existingRequestId")
        if pointer == first:
            trace["pointed_id"] = pointer
            trace["pending_lookup"] = get(app, row, pointer)
        trace["after_other"] = snapshot(app.services, row, server)
    except Exception as exc:
        trace["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        (app.services.out / "releases" / first).touch(exist_ok=False)
    return trace


def measure(app, rows, activities, seconds):
    activity = b1.preflight(app, activities)
    users = app.options.workload.claim_users
    planned = [dict(kind="claim", activity=app.publish(f"c3-last-{i + 1}", BUCKETS, BUCKETS),
                    user=users - SAMPLES - 1 + i, request_id=r1, other_id=r2, offset=FIRST_OFFSET + i * SPACING)
               for i, (r1, r2) in enumerate(sample_ids())]
    server = app.await_entry([r["activity"] for r in planned])
    write_json(app.work / "cases.json", planned)
    ready = [event for event in events(app.log) if event["event"] == "c1_probe_ready"]
    if len(ready) != 1 or int(ready[0]["targets"]) != SAMPLES or int(ready[0]["pid"]) != app.process.pid:
        raise RuntimeError("C3 发券探针没有加载完整名单")
    prefill(app, planned)
    print(f"C3 夹具就绪，预发 {SAMPLES * (BUCKETS - 1)} 张，开始 {seconds} 秒负载", flush=True)

    def run_cases(start):
        with (app.work / "races.jsonl").open("x", buffering=1) as stream:
            for row in planned:
                time.sleep(max(0, start + row["offset"] - time.monotonic()))
                stream.write(json.dumps(race(app, row, server), ensure_ascii=False) + "\n")

    with ThreadPoolExecutor(1) as pool:
        tasks = []
        enabled = gc.isenabled()
        gc.collect()
        gc.disable()
        try:
            replies, samples, load, _ = run.run_load(app.options, app, rows, seconds,
                                                    lambda start: tasks.append(pool.submit(run_cases, start)))
        finally:
            if enabled:
                gc.enable()
        tasks[0].result()
    target_activities = [r["activity"] for r in planned]
    drained = run.drained(app.services, target_activities, app.options.drain_timeout)
    write_json(app.work / "target-drain.json", {"drained": drained, "at": run.iso(timespec="microseconds")})
    b1.finish_measurement(app, activity, replies, samples, load, topic=TOPIC, group=GROUP)
    finals = []
    for row in planned:
        rid = row["request_id"]
        finals.append(dict(request_id=rid, device_a=get(app, row, rid), device_b=get(app, row, rid),
                           other=get(app, row, row["other_id"]), snapshot=snapshot(app.services, row, server)))
    write_json(app.work / "target-final.json", finals)


def execute(out, jar):
    from c3_review import review
    with tempfile.TemporaryDirectory(prefix="vx-c3-") as tmp:
        build = Path(tmp)
        artifact = build / "c3.jar"
        c1.instrument(jar, artifact, build)
        c1.run_trial(out, jar, artifact, NAME, measure, target_ids=[r1 for r1, _ in sample_ids()],
                     extra_users=SAMPLES, target_buckets=BUCKETS, prefill_claims=SAMPLES * (BUCKETS - 1),
                     target_offsets_s=[FIRST_OFFSET + i * SPACING for i in range(SAMPLES)], prefill_rate=PREFILL_RATE)
    return review(out, save=True)["passed"]


def main():
    from c3_review import review
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run", "review"))
    parser.add_argument("--jar", type=Path, default=b2.JAR)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.action == "plan":
        with tempfile.TemporaryDirectory() as tmp:
            _, trial = b2.settings(Path(tmp) / "plan", args.jar, NAME, extra_users=SAMPLES)
            plan = b2.plan(trial)
            del plan["arms"]
            print(json.dumps(plan | {"targets": SAMPLES, "target_buckets": BUCKETS,
                                     "prefill_claims": SAMPLES * (BUCKETS - 1)}, indent=2))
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
