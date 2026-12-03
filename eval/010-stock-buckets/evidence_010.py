"""核对 010-1 实测输入和回收证据，输出逐轮与逐对指标。"""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
from runpy import run_path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts/eval"))
from evidence import accepted_ids, percentile, reply_code

archive = run_path(str(HERE.parent / "007-scenario-baselines/execute.py"))
commit_clusters = run_path(str(HERE.parent / "008-consumer-concurrency/compare-008-2.py"))["commit_clusters"]

PLAN_DIGESTS = {
    32: "02dfaeaee71b188721d3a126ee3b05b4d25f5c6d6ab43ce7de3b8b8fa8a3fc11",
    64: "92da353319c4a278d89454cc64ffb895b727c1333427ddfcb980a8d5726c3f88",
    128: "52efbbfb95183dc4190ba92faa78c315782d93cd2fa0a3e4daf0091cac3565b7",
    192: "af8bfe0e5ee71ba11d55e578c3cd76a4fb068a8055a79eecd7bf035a2c1dcea5",
}
COMMON_DIGEST = "04509888f815f4f5c96ecd37327e34a292a24112bebc60488942e766adcdc00c"


def read(path):
    return json.loads(path.read_bytes())


def rows_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def check_trial_input(work, count, *, ordinary_max=32, plan_digests=PLAN_DIGESTS, common_digest=COMMON_DIGEST,
                      claims_planned=57450, redemptions_planned=5100):
    """还原逻辑活动号并校验逐行计划、运行配置和发流前的主库夹具。"""
    plan = read(work / "plan.json")
    rows = plan["rows"]
    claims = [row for row in rows if row["kind"] == "claim"]
    actual_ids = {row["activity"] for row in claims}
    if len(actual_ids) != 1:
        raise ValueError(f"{work} 实际抢券活动数量不符")
    activity, = actual_ids
    logical = [dict(row, activity=row.get("logical_activity", 1)) if row["kind"] == "claim" else row
               for row in rows]
    normalized = [{key: value for key, value in row.items() if key != "buckets"} for row in logical]
    if (Counter(row["kind"] for row in rows) != {"claim": claims_planned, "redeem": redemptions_planned}
            or any(row["buckets"] != count for row in claims)
            or rows_digest(logical) != plan["logical_sha256"] or plan["logical_sha256"] != plan_digests[count]
            or rows_digest(normalized) != common_digest):
        raise ValueError(f"{work} 实发计划身份、顺序或摘要不符")
    observed = read(work / "observed-config.json")
    pools = observed["pools"]
    if (observed["grant_consumer_concurrency"] != 18 or observed["initial_token_rate"] != 400
            or observed["fixture_accounts"] != 70000 + redemptions_planned
            or observed["last_claim_account_checked"] != 70000
            or pools["voucherx-ordinary"]["max"][0]["value"] != ordinary_max
            or pools["voucherx-redemption"]["max"][0]["value"] != 4
            or [(q["read_queues"], q["write_queues"]) for q in observed["rocketmq_queues"]] != [(8, 8)]
            or read(work / "cpu-affinity.json") != {"service": "4-7", "driver": "8-9", "collector": "10-11"}):
        raise ValueError(f"{work} 实际运行配置与固定条件不符")
    before = read(work / "buckets-before.json")
    hot = {key: value for key, value in before.items() if key.startswith(f"{activity}/")}
    expected = {f"{activity}/{n}": 100_000 // count + (n < 100_000 % count) for n in range(count)}
    if hot != expected or sorted(before[key] for key in before.keys() - hot.keys()) != [0]:
        raise ValueError(f"{work} 主库期初库存或核销夹具不符")
    return plan, activity, hot


def peak_diagnostics(locks, leases, activity, start, end, warmup):
    """按高峰时间窗统计有效锁采样、库存更新和已观察到的重叠提交。"""
    anchor = leases["steadyStartNs"]
    start_sec, end_sec = start - warmup, end - warmup
    begin, finish = anchor + start_sec * 10**9, anchor + end_sec * 10**9
    relevant = [row for row in locks if begin <= row["observed_ns"] < finish]
    valid = [row for row in relevant if "data" in row and "mysql_detail" in row]
    hit = 0
    bucket_numbers = set()
    for row in valid:
        numbers = set()
        for edge in row["mysql_detail"]:
            if edge["type"] != "lock" or edge["table"] != "stock_bucket" or edge["index"] != "PRIMARY":
                continue
            for key in ("waiting_key", "blocking_key"):
                parts = str(edge.get(key)).split(", ")
                if len(parts) == 2 and parts[0] == str(activity) and parts[1].isdigit():
                    numbers.add(int(parts[1]))
        hit += bool(numbers)
        bucket_numbers.update(numbers)
    sampled_updates = [(b - a) / 1e6 for rows in leases["tails"].values() for row in rows
                       if row["stage"] == "GRANT_WRITE" for a, b in row["stock"] if begin <= a < finish]
    clusters = commit_clusters(leases["tails"], begin, finish)
    return {
        "lock_samples": len(relevant), "valid_lock_samples": len(valid), "hot_bucket_wait_samples": hit,
        "hot_bucket_wait_sample_share": hit / len(valid) if valid else None, "bucket_numbers": sorted(bucket_numbers),
        "sampled_wait_edges_without_key_match": sum(row["data"]["stock_bucket_wait_edges"] > 0 and not any(
            edge["type"] == "lock" and edge["table"] == "stock_bucket" and edge.get("waiting_key")
            for edge in row["mysql_detail"]) for row in valid),
        "stock_update_ms": sum(leases["seconds"].get(str(sec), {}).get("GRANT_WRITE", {}).get("stockNs", 0)
                               for sec in range(start_sec, end_sec)) / 1e6,
        "stock_update_tail_samples": len(sampled_updates), "stock_update_tail_p99_ms": percentile(sampled_updates),
        "slow_commit_overlaps": [
            {"start_from_peak_s": (left - begin) / 1e9, "end_from_peak_s": (right - begin) / 1e9,
             "sessions": sorted({item[2] for item in intervals}),
             "maximum_commit_ms": max((b - a) / 1e6 for a, b, *_ in intervals)}
            for left, right, intervals in clusters
        ],
    }


class ReconciliationError(ValueError):
    """主库或客户端回执中已发现业务正确性差异。"""


def reconcile_business(work, plan, activity, hot, responses, db, *, rechecks=None):
    """独立核对受理、发券归属、库存扣减及按原号查回的核销结果。"""
    accepted = accepted_ids(db, {r["request_id"] for r in responses if r["sent"] and r["kind"] == "claim"})
    if any(key not in db["stock_buckets"] for key in hot):
        raise ReconciliationError(f"{work} 主库期末缺少库存桶")
    used = {key: initial - db["stock_buckets"][key] for key, initial in hot.items()}
    redeemed = {row["request_no"]: row["coupon"] for row in responses
                if row["kind"] == "redeem" and row["status"] == 200}
    stored = {key: row["coupon"] for key, row in db["redemptions"].items()}
    if rechecks is not None:
        # 客户端超时后事务仍可能提交。核对原号与券号，业务成功率仍按首次 HTTP 回执评分。
        for row in responses:
            if (row["kind"] == "redeem" and row["sent"] and row["request_no"] in stored
                    and (row["status"] is None or reply_code(row) == "OUTCOME_UNKNOWN")):
                redeemed[row["request_no"]] = row["coupon"]
        redeemed.update({row["request_no"]: row["coupon"] for row in rechecks
                         if row["kind"] == "redeem" and row["status"] == 200})
    claims = {row["request_id"]: row for row in plan["rows"] if row["kind"] == "claim"}
    coupons = set()
    for request_id in accepted:
        claim = db["claims"][request_id]
        if (claim["status"] != "SUCCEEDED" or not claim["coupon"] or claim["coupon"] in coupons
                or (claim["coupon_source"] or "").lower() != request_id.replace("-", "")
                or claim["activity"] != activity or claim["coupon_activity"] != activity
                or claim["user"] != claims[request_id]["user"] or claim["coupon_user"] != claim["user"]):
            raise ReconciliationError(f"{work} 申请与券归属对账失败 {request_id}")
        coupons.add(claim["coupon"])
    if (any(db["violations"].values()) or sum(used.values()) != len(coupons)
            or not all(0 <= debit <= hot[key] for key, debit in used.items())
            or redeemed != stored):
        raise ReconciliationError(f"{work} 库存或核销对账失败")
    return accepted, used, len(redeemed)


def reconcile_inventory(work, plan, activity, hot, responses):
    """按 010 历史口径核对每桶都已使用、核销回执数量和首次终态配对。"""
    accepted, used, redeemed = reconcile_business(work, plan, activity, hot, responses, read(work / "database.json"))
    if not all(used.values()) or redeemed != sum(row["kind"] == "redeem" and row["status"] == 200 for row in responses):
        raise ReconciliationError(f"{work} 库存或核销对账失败")
    durations = read(work / "confirmation-pairs.json")["paired_ms"]
    if accepted != durations.keys():
        raise ValueError(f"{work} 主库受理与终态配对集合不同")
    return accepted, durations, used, redeemed


def trial_result(work, count):
    """复核主库对账并从实发与首次终态配对复算合并 P99。"""
    plan, activity, hot = check_trial_input(work, count)
    result = read(work / "steady-summary.json")
    responses = read(work / "responses.json")
    accepted, durations, used, redeemed = reconcile_inventory(work, plan, activity, hot, responses)
    locks = [json.loads(line) for line in (work / "mysql-waits.jsonl").read_text().splitlines()]
    leases = read(work / "pool-leases.json")
    peaks, pooled = [], []
    for stage in result["stage_results"]:
        if stage["role"] != "burst":
            continue
        start, end = stage["start_seconds"], stage["end_seconds"]
        cohort = [r for r in responses if r["sent"] and r["kind"] == "claim" and start <= r["start_s"] < end]
        values = [durations[r["request_id"]] for r in cohort if r["request_id"] in accepted]
        if len(values) != stage["accepted_cohort"] or percentile(values) != stage["terminal_p99_ms"]:
            raise ValueError(f"{work} {stage['name']} 三峰逐笔复算与现场评分不符")
        pooled.extend(values)
        peaks.append(dict(stage, observed_rejections=len(cohort) - len(values),
                          diagnostic=peak_diagnostics(locks, leases, activity, start, end,
                                                      result["measurement"]["warmup_seconds"])))
    if len(peaks) != 3:
        raise ValueError(f"{work} 高峰数不符")
    database = result["database_work_entire_round"]
    return {
        "buckets": count, "logical_sha256": plan["logical_sha256"], "peak_p99_ms": percentile(pooled),
        "peak_sent": sum(stage["sent"].get("claim", 0) for stage in peaks),
        "peak_accepted": len(pooled), "peak_rejected": sum(stage["observed_rejections"] for stage in peaks),
        "business_passed": result["business_passed"], "scenario_match": result["scenario_match"],
        "failures": result["failures"], "start_lag_p99_ms": result["start_lag_p99_ms"],
        "wall_step_max_ms": result["cpu"]["wall_step_max_ms"],
        "drain_seconds": result["drain_confirmed_upper_s"],
        "granted": len(accepted), "redeemed": redeemed, "bucket_debits": used,
        "database_work_entire_round": database,
        "innodb_row_lock_waits_per_10000_grants": database["innodb_row_lock_waits"] * 10000 / len(accepted),
        "innodb_row_lock_ms_per_10000_grants": database["innodb_row_lock_time_ms"] * 10000 / len(accepted),
        "peaks": peaks, "recoveries": [s for s in result["stage_results"] if s["role"] == "recovery"],
        "steady": next(s for s in result["stage_results"] if s["role"] == "steady"),
    }


def results(raw):
    """保留每次尝试，基于完整配对计算逐对差值和降幅。"""
    progress = read(raw / "pairs.json")
    schedule = read(raw / "schedule.json")
    orders = dict(enumerate(schedule["orders"], schedule.get("first_pair", 1)))
    attempts, pairs = [], []
    for path in sorted(raw.glob("pair-*-attempt-*/execution.json")):
        receipt = read(path)
        attempts.append(receipt)
        if receipt["status"] != "completed":
            continue
        order = receipt["order"]
        if order != orders.get(receipt["pair"]) or any(p["pair"] == receipt["pair"] for p in pairs):
            raise ValueError(f"{path} 组别重复或顺序不符")
        report = path.parent / "report"
        trials = [trial_result(report / r["directory"] / "report" / r["template"], count)
                  for r, count in zip(receipt["trials"], order, strict=True)]
        a, b = sorted(trials, key=lambda trial: trial["buckets"])
        delta = a["peak_p99_ms"] - b["peak_p99_ms"]
        pairs.append({"pair": receipt["pair"], "order": order, "trials": trials,
                      "saved_ms": delta, "reduction_pct": 100 * delta / a["peak_p99_ms"]})
    if len(pairs) != progress["completed_pairs"]:
        raise ValueError("复算的有效配对数与任务回执不符")
    return {"exit_status": int((raw / "exit.status").read_text()), "progress": progress, "attempts": attempts,
            "pairs": pairs, "common_plan_sha256": COMMON_DIGEST,
            "median_reduction_pct": median(p["reduction_pct"] for p in pairs) if pairs else None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    archive["save"](args.out, results(args.raw))


if __name__ == "__main__":
    main()
