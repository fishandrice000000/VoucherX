#!/usr/bin/env python3
"""固定四个服务 vCPU，逐档寻找可持续的混合负载。"""

import argparse
from dataclasses import replace
import gc
import hashlib
import json
from pathlib import Path
import signal
from random import Random
import sys
from statistics import mean

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "002-otel-impact"))
import observe
from observe import run, write_json


SERVICE_PROCESSES = ("java", "mysql", "redis", "broker", "namesrv")
CPU_TARGET = 85
OPEN_RATE = 400
STOCK = 100_000
ACCOUNTS = 73_728
LADDER = (100, 125, 150, 175, 200, 250, 300)


def configuration(rates, seconds, accounts, buckets, consumer, pool, limit, repetitions, fixture_check, bucket_variants=(), ramp_seconds=0):
    stock = 24000 if fixture_check else STOCK
    head = f'''version = 1
mode = "capacity"

[load]
kind = "mixed"
seconds = {seconds}
claim_rate = 100
redemption_rate = 10
concurrency = 128
request_timeout_seconds = 4
drain_timeout_seconds = 30
seed = 20261129

[fixtures]
activity_count = 1
buckets = {buckets}
quantity_per_activity = {stock}
user_distribution = "round-robin"
claim_users = {accounts}
max_users = {accounts + seconds * 10}

[environment.cpu]
service_cpus = "4-7"
driver_cpus = "8-9"

[environment.jvm]
heap_initial_mib = 256
heap_max_mib = 512
active_processors = 4

[observation]
sample_interval_ms = 1000

[app]
"voucherx.claim.redis.tokens-per-second" = {limit}
"voucherx.claim.delivery.consumer-concurrency" = {consumer}
"spring.datasource.hikari.maximum-pool-size" = {pool}
'''
    rounds = []
    if fixture_check:
        rounds.append(f'''
[[rounds]]
name = "fixture-001"
[rounds.fixtures]
claim_users = 16384
[rounds.app]
"voucherx.claim.redis.tokens-per-second" = 100
''')
    for rate in rates:
        fresh_claims = rate * seconds - rate * ramp_seconds // 2
        if fresh_claims > min(accounts, stock) or rate > limit:
            raise ValueError(f"{rate}/s 超过单活动账号、库存或令牌预算")
        for variant in bucket_variants or (buckets,):
            for i in range(1, repetitions + 1):
                suffix = f"-b{variant}" if bucket_variants else ""
                rounds.append(f'''
[[rounds]]
name = "mix-{rate}{suffix}-r{i}"
[rounds.load]
claim_rate = {rate}
[rounds.fixtures]
buckets = {variant}
''')
    return head + "".join(rounds)


def cpu_segments(work, warmup, duration, segment_seconds=30, sample_interval_seconds=None):
    rows = [json.loads(line) for line in (work / "cpu.jsonl").read_text().splitlines()]
    segments = []
    for start in range(warmup, duration, segment_seconds):
        end = min(start + segment_seconds, duration)
        points = [row for row in rows if start <= row["at_s"] < end]
        spacing = sample_interval_seconds or 1
        if (len(points) < max(2, (end - start) / spacing * .9)
                or (sample_interval_seconds is not None and
                    points[-1]["at_s"] - points[0]["at_s"] < max(0, end - start - spacing * 3))):
            segments.append(None)
            continue
        busy = []
        for cpu in observe.cpu_groups(work)["service"]:
            total, idle, iowait, steal = [
                y - x for x, y in zip(points[0]["cores"][cpu], points[-1]["cores"][cpu])
            ]
            busy.append(100 * (total - idle - iowait - steal) / total)
        segments.append(mean(busy))
    return segments


def measure(work, trial, summary, warmup, *, explore_cpu_boundary=False, legacy=False):
    result = observe.evaluate(work, trial, summary, warmup=warmup, save=False, legacy=legacy)
    meters = json.loads((work / "meters.json").read_text())
    before, after = ({row["statistic"]: row["value"] for row in meters[phase]["voucherx.auth.token.lookup"]}
                     for phase in ("before", "after"))
    lookup_s = after.get("TOTAL_TIME", 0) - before.get("TOTAL_TIME", 0)
    lookups = after.get("COUNT", 0) - before.get("COUNT", 0)
    cpu = result["cpu"]["process_single_core_pct"]
    service_process = [cpu[role] for role in SERVICE_PROCESSES]
    measurement = getattr(trial.options, "measurement", None) or {}
    interval = getattr(trial.options, "observation", {}).get("sample_interval_ms", 1000) / 1000
    segment_seconds = measurement.get("segment_seconds", 30)
    segments = cpu_segments(work, warmup, trial.options.seconds, segment_seconds,
                           interval if measurement else None)
    cpu_count = len(result["cpu"]["service"]["per_cpu_average_pct"])
    result.update(
        auth_lookup_mean_ms=lookup_s * 1000 / lookups if lookups else None,
        auth_lookup_full_round_seconds=lookup_s,
        service_process_cpu_pct=sum(service_process) / cpu_count if None not in service_process else None,
        service_cpu_by_30s_pct=segments if segment_seconds == 30 else [],
        buckets=trial.options.buckets,
        consumer=trial.options.effective_app["voucherx.claim.delivery.consumer-concurrency"],
        ordinary_pool=trial.options.effective_app["spring.datasource.hikari.maximum-pool-size"],
    )
    if measurement:
        result.update(service_cpu_segments_pct=segments, cpu_segment_seconds=segment_seconds)
    if explore_cpu_boundary:
        result["cpu_target_passed"] = (
            result["cpu"]["service"]["average_pct"] >= CPU_TARGET
            and result["service_process_cpu_pct"] is not None
            and result["service_process_cpu_pct"] >= CPU_TARGET
            and all(value is not None for value in result["service_cpu_by_30s_pct"])
        )
    return result


def prepare_users(options, ramp_seconds=0):
    """将前缀用户均匀分散到固定凭据池，保持不同档位的查找开销可比。"""
    for trial in options.rounds.values():
        if trial.name == "fixture-001":
            continue
        workload = trial.options.workload
        users = list(range(1, workload.claim_users + 1))
        Random(trial.options.seed).shuffle(users)
        # 若未裁剪的计划超出账号池，按实际发出的抢券顺序分配不同账号。
        compact = trial.options.seconds * trial.options.claim_rate > len(users)
        claim_users = iter(users)
        rows = []
        for row in workload.rows:
            if row["kind"] == "claim":
                if row["offset"] < ramp_seconds and row["seq"] % 2 == 0:
                    continue
                user = next(claim_users) if compact else users[row["user"] - 1]
                row = {**row, "user": user}
            rows.append(row)
        rows = tuple(rows)
        digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        trial.options.workload = replace(workload, rows=rows, logical_sha256=digest)


def schedule(db, options, warmup, stop_at_boundary):
    completed, whole = [], []
    for trial in options.rounds.values():
        summary = run.run_round(db, trial)
        whole.append(summary)
        write_json(db.out / "summary.json", {"mode": "capacity", "rounds": whole, "baseline": [],
                                            "comparisons": {}, "thresholds": {}})
        result = measure(db.out / trial.name, trial, summary, warmup, explore_cpu_boundary=stop_at_boundary)
        write_json(db.out / trial.name / "steady-summary.json", result)
        completed.append(result)
        write_json(db.out / "steady-summary.json", observe.steady_report(completed))
        cpu = result["cpu"]["service"]["average_pct"]
        print(f"稳态 {trial.name} 发券 {result['grant_tps']:.2f}/s 服务组 CPU {cpu:.2f}% "
              f"业务判定 {result['invalid'] + result['failures'] or '通过'}", flush=True)
        if set(result["failures"]) & observe.CORRECTNESS_CHECKS or set(result["invalid"]) & {"wall_clock", "driver"}:
            raise RuntimeError(f"{trial.name} 的正确性、时钟或发生器证据不满足要求")
        if (stop_at_boundary and trial.name != "fixture-001"
                and (result["invalid"] or result["failures"] or result["cpu_target_passed"])):
            break


def observe_without_driver_gc(*args, **kwargs):
    """隔离发生器循环垃圾回收，轮次结束即恢复原状态。"""
    enabled = gc.isenabled()
    gc.collect()
    gc.disable()
    try:
        return observe.observe_load(*args, **kwargs)
    finally:
        if enabled:
            gc.enable()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--rate", type=int, action="append")
    parser.add_argument("--warmup", type=int, choices=(30, 60, 90), default=30)
    parser.add_argument("--steady", type=int, choices=(60, 180))
    parser.add_argument("--ramp", action="store_true", help="前半段预热以半速逐步进入全量抢券")
    parser.add_argument("--buckets", type=int, default=4)
    parser.add_argument("--bucket-variant", type=int, action="append")
    parser.add_argument("--consumer", type=int, default=4)
    parser.add_argument("--pool", type=int, default=10)
    parser.add_argument("--limit", type=int, default=OPEN_RATE)
    parser.add_argument("--accounts", type=int, default=ACCOUNTS)
    parser.add_argument("--repeat", type=int, choices=(1, 3), default=1)
    parser.add_argument("--fixture-check", action="store_true")
    parser.add_argument("--stop-at-boundary", action="store_true")
    parser.add_argument("--driver-gc-off", action="store_true")
    args = parser.parse_args()
    seconds = args.warmup + (args.steady or (60 if args.warmup == 30 else 180))
    ramp_seconds = args.warmup // 2 if args.ramp else 0
    explore_cpu_boundary = args.stop_at_boundary or args.rate is None
    write_json(args.out.parent / "measurement.json", {"warmup_seconds": args.warmup,
                                                      "half_claim_rate_seconds": ramp_seconds,
                                                      "steady_seconds": seconds - args.warmup,
                                                      "steady_policy_version": observe.STEADY_POLICY_VERSION,
                                                      "explore_cpu_boundary": explore_cpu_boundary,
                                                      "driver_cycle_gc_disabled": args.driver_gc_off})
    config = args.out.parent / "effective.toml"
    with config.open("x") as stream:
        stream.write(configuration(args.rate or LADDER, seconds, args.accounts, args.buckets,
                                   args.consumer, args.pool, args.limit, args.repeat, args.fixture_check,
                                   args.bucket_variant, ramp_seconds))
    for signum in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, run.interrupted)
    run.run_load = observe_without_driver_gc if args.driver_gc_off else observe.observe_load
    run.sample_admission = observe.observe
    run.Services.snapshot = observe.observed_snapshot
    run.run_capacity = lambda db, options: schedule(db, options, args.warmup, explore_cpu_boundary)
    sys.argv = [sys.argv[0], "--config", str(config), "--jar", str(args.jar), "--out", str(args.out)]
    parse_arguments = run.arguments

    def arguments():
        options = parse_arguments()
        prepare_users(options, ramp_seconds)
        return options

    run.arguments = arguments
    run.main()


if __name__ == "__main__":
    main()
