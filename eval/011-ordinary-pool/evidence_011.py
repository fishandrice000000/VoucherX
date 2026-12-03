"""从实际起发、首次业务确认与主库快照复算 011-1 单场证据。"""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "010-stock-buckets"))
from evidence_010 import (ReconciliationError, archive, check_trial_input, commit_clusters, peak_diagnostics,
                          read, reconcile_business)
from compare_010_3 import peak_receipts
from config import DELIVERY, ORDINARY_MAX, POOL, REDEMPTION, SHARED
from evidence import inspect_receipts, percentile, reply_code
from probes import NS, POOL_NAMES, business_leases, probe_window, samples, slow_windows

BASELINE = HERE.parent / "007-scenario-baselines/configs/007-3-confirmation-h245-pending8.toml"
COMMON_APP = {POOL + "minimum-idle": 32, SHARED: False, REDEMPTION + "maximum-pool-size": 4,
              REDEMPTION + "minimum-idle": 0, DELIVERY + "consumer-concurrency": 18}
MASKS = {"java": "4-7", "driver": "8-9", "collector": "10-11",
         "mysql": "4-7", "redis": "4-7", "broker": "4-7", "namesrv": "4-7"}


def verify_runtime(work, maximum, historical):
    app = read(work / "app-config.json")
    observed = read(work / "observed-config.json")
    env = read(work.parent / "environment.json")
    services = read(work.parent / "observed-services.json")["cpu"]
    masks = {"java": app["cpu"]["effective_cpus"], "driver": env["cpu"]["driver"]["effective_cpus"],
             "collector": read(work.parent / "collector" / work.name / "runtime.json")["effective_cpus"]}
    for name, values in services["containers"].items():
        masks[name.removeprefix(services["network"] + "-")] = values["effective_cpus"]
    expected = COMMON_APP | {ORDINARY_MAX: maximum}
    limits = {name: {key: observed["pools"]["voucherx-" + name][key][0]["value"] for key in ("min", "max")}
              for name in POOL_NAMES}
    if (masks != MASKS or limits != {"ordinary": {"min": 32, "max": maximum}, "redemption": {"min": 0, "max": 4}}
            or any(app["effective_app"][key]["value"] != value for key, value in expected.items())):
        raise ValueError(f"{work} 实际 CPU 掩码或连接池配置与试次不符")
    otel = app["run_environment"]["otel"]
    if not otel["enabled"] or otel["sampler_arg"] != 0.05:
        raise ValueError(f"{work} OTel 采样与冻结条件不符")
    if not historical:
        preflight = read(work / "fixture-preflight.json")
        if (not preflight["passed"] or not all(preflight["checks"].values())
                or preflight["bucket_count"] != 128 or preflight["initial_quantity"] != 100000
                or preflight["pools"] != {"voucherx-" + name: value for name, value in limits.items()}
                or preflight["consumer_concurrency"] != 18 or preflight["fixture_accounts"] != 75100
                or any(app["app_overrides"].get(key) != value for key, value in expected.items())):
            raise ValueError(f"{work} 发流前核验或显式覆盖不完整")
    return {"effective_cpus": masks, "pools": limits, "consumer_concurrency": observed["grant_consumer_concurrency"],
            "otel_sampler_arg": otel["sampler_arg"], "rocketmq_queues": observed["rocketmq_queues"],
            "jar_sha256": env["jar_sha256"], "agent_sha256": env["agent_sha256"]}


def audit(work, maximum):
    """先查业务违规；计量失败的场次也用可用的主库证据核查。"""
    db = read(work / "database.json")
    if any(db["violations"].values()):
        raise ReconciliationError(f"主库发现业务违规 {db['violations']}")
    responses = read(work / "responses.json")
    rechecks = read(work / "unknown-rechecks.json")
    errors = inspect_receipts(responses + rechecks, db)
    if errors:
        raise ReconciliationError(f"客户端回执与主库不符 {list(errors.items())[:5]}")
    plan, activity, hot = check_trial_input(work, 128, ordinary_max=maximum)
    accepted, debits, redeemed = reconcile_business(work, plan, activity, hot, responses, db, rechecks=rechecks)
    # 预发券与热门活动在同一份主库快照中，按原券号、活动和用户核实核销夹具。
    fixture = {row["coupon"]: row for row in db["claims"].values() if row["activity"] != activity}
    if (len(fixture) != 5100 or any(
            (claim := fixture.get(row["coupon"])) is None or claim["status"] != "SUCCEEDED"
            or claim["user"] != 70000 + row["coupon"] or claim["coupon_user"] != claim["user"]
            or claim["coupon_activity"] != claim["activity"] for row in plan["rows"] if row["kind"] == "redeem")):
        raise ReconciliationError("预发券的券号、用户或活动归属不符")
    receipt = {"passed": True, "violations": db["violations"], "granted": len(accepted), "redeemed": redeemed,
               "preissued_coupons": len(fixture), "bucket_debits": debits, "total_debit": sum(debits.values())}
    return receipt, plan["logical_sha256"], activity, responses, accepted


def peak_cohort(responses, durations, peak):
    start, end = peak["start_seconds"], peak["end_seconds"]
    cohort = [r for r in responses if r["kind"] == "claim" and r["sent"] and start <= r["start_s"] < end]
    ids = {r["request_id"] for r in cohort}
    paired = ids & durations.keys()
    rejected = sum(r["request_id"] not in paired and r["status"] is not None
                   and reply_code(r) != "OUTCOME_UNKNOWN" for r in cohort)
    if (len(ids) != len(cohort) or len(paired) != peak["accepted_cohort"] or len(paired) != peak["paired_terminals"]
            or percentile(durations[k] for k in paired) != peak["terminal_p99_ms"]):
        raise ValueError(f"{peak['name']} 逐笔实发与冻结评分不符")
    return paired, {"sent": len(cohort), "accepted": len(paired), "paired": len(paired),
                    "rejected": rejected, "unresolved": len(cohort) - len(paired) - rejected}


def meter_totals(work):
    meters = read(work / "meters.json")
    totals = {}
    for name in POOL_NAMES:
        pool = "voucherx-" + name
        before, after = (meters[side]["pools"][pool] for side in ("before", "after"))
        totals[name] = {}
        for label, key, statistic, scale in (("borrows", "acquire", "COUNT", 1), ("acquire_ms", "acquire", "TOTAL_TIME", 1000),
                                              ("timeouts", "timeout", "COUNT", 1)):
            a, b = (next(item["value"] for item in snap[key] if item["statistic"] == statistic) for snap in (before, after))
            if b < a:
                raise ValueError(f"{name} 的 {key} 全轮累计值回退")
            totals[name][label] = (b - a) * scale
    return totals


def trial_metrics(work, maximum, audited, *, historical=False):
    correctness, plan_hash, activity, responses, accepted = audited
    runtime = verify_runtime(work, maximum, historical)
    summary = read(work / "steady-summary.json")
    if (summary["ordinary_pool"], summary["redemption_pool"], summary["consumer"], summary["buckets"]) != (maximum, 4, 18, 128):
        raise ValueError("冻结评分使用的池容量、消费并发或桶数与试次不符")
    durations = read(work / "confirmation-pairs.json")["paired_ms"]
    if accepted != durations.keys():
        raise ValueError("受理申请与首次终态的完整配对集合不同")
    measured, terminals = peak_receipts(work, accepted)
    if measured != durations:
        raise ValueError("首次确认日志与存档逐笔耗时不同")
    stages = summary["stage_results"]
    peaks = [p for p in stages if p["role"] == "burst"]
    if len(peaks) != 3 or any(p["planned"]["claim"] != 4900 for p in peaks):
        raise ValueError("缺少计划为 4,900 笔抢券的三个高峰")
    if summary["scenario"]["recovery_pending_limit"] != 8 or not summary["scenario"]["frozen"]:
        raise ValueError("场景冻结或恢复上限与三号场景不同")
    warmup = summary["measurement"]["warmup_seconds"]
    lease = read(work / "pool-leases.json")
    origin = lease["steadyStartNs"] - warmup * NS
    points = samples(work, maximum)
    with (work / "mysql-waits.jsonl").open() as stream:
        locks = [json.loads(line) for line in stream]
    phases = [("warmup", 0, warmup)] + [(s["name"], s["start_seconds"], s["end_seconds"]) for s in stages]
    intervals = {name: (origin + a * NS, origin + b * NS) for name, a, b in phases}
    before = next((p for p in reversed(points) if p["at_ns"] < lease["steadyStartNs"]), None)
    if before is None or before["at_ns"] < origin:
        raise ValueError("预热结束前缺少两池的有效采样")
    warmup_end = {"sample_offset_ms": (before["at_ns"] - lease["steadyStartNs"]) / 1e6,
                  "pools": {name: {key: before["pools"][name][key] for key in ("active", "idle")} for name in POOL_NAMES}}
    probe_results = {name: probe_window(points, [intervals[name]]) for name, _, _ in phases}
    peak_ids, totals, peak_results = set(), Counter(), []
    for peak in peaks:
        ids, counts = peak_cohort(responses, durations, peak)
        peak_ids.update(ids)
        totals.update(counts)
        a, b = peak["start_seconds"], peak["end_seconds"]
        diagnostic = peak_diagnostics(locks, lease, activity, a, b, warmup)
        if not diagnostic["valid_lock_samples"]:
            raise ValueError(f"{peak['name']} 缺少库存锁有效采样")
        peak_results.append({"stage": peak["name"], **counts, "terminal_p99_ms": peak["terminal_p99_ms"],
                             "business_leases": business_leases(lease, [(a - warmup, b - warmup)]),
                             "database": diagnostic})
    spans = [(p["start_seconds"] - warmup, p["end_seconds"] - warmup) for p in peaks]
    phase_ns = [(name, *intervals[name]) for name, _, _ in phases]
    load_end = phase_ns[-1][2]
    finish = max(load_end, lease["readAtNs"])
    clusters = commit_clusters(lease["tails"], origin, finish)
    return {
        "ordinary_max": maximum, "logical_sha256": plan_hash, "runtime": runtime, "correctness": correctness,
        "measurement_invalid": summary["invalid"], "scenario_match": summary["scenario_match"],
        "business_passed": summary["business_passed"], "business_failures": summary["failures"],
        "peak_cohort": dict(totals, terminal_p99_ms=percentile(durations[k] for k in peak_ids)),
        "peaks": peak_results, "warmup_end": warmup_end,
        "three_peak_probes": probe_window(points, [intervals[p["name"]] for p in peaks]),
        "three_peak_business_leases": business_leases(lease, spans), "stage_probes": probe_results,
        "whole_load_probes": probe_window(points, [(origin, load_end)]),
        "whole_round_pools": meter_totals(work), "whole_load_business_leases": business_leases(lease, [(-warmup, phases[-1][2] - warmup)]),
        "stages": stages, "stage_resources": summary["stage_resources"], "drain_seconds": summary["drain_confirmed_upper_s"],
        "slow_commits": slow_windows(clusters, origin, phase_ns + [("drain", load_end, finish)],
                                     points, durations, terminals, peak_ids),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path, help="含 observed-config.json 的单场原始目录")
    parser.add_argument("--ordinary-max", type=int, choices=(32, 40), required=True)
    parser.add_argument("--historical-010", action="store_true", help="复算未启用发流前核验的旧 128 桶原始回执")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.historical_010 and args.ordinary_max != 32:
        parser.error("010 历史复算只支持普通池上限 32")
    result = trial_metrics(args.work, args.ordinary_max, audit(args.work, args.ordinary_max), historical=args.historical_010)
    archive["save"](args.out, result)


if __name__ == "__main__":
    main()
