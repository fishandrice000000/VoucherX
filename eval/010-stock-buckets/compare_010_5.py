"""复算一号场景当天试次和 008-3 的三个 64 桶历史试次。"""

import argparse
import json
from pathlib import Path
from statistics import mean, median

from compare_010_3 import SECOND_NS, slow_commits, stock_digests
from evidence_010 import peak_diagnostics, percentile, read, reconcile_inventory
from run_010_5 import check_inputs, save, trial_paths
from steady_runtime import recount


HISTORY_PAIRS = ("pair-01-attempt-1", "pair-04-attempt-2", "pair-05-attempt-1")
# 008-3 的 175 档三个最密集慢窗覆盖稳态 129–134 秒。
SLOW_WINDOW = (129, 134)


def measure(report, work, count):
    plan, activity, hot = check_inputs(work, count)
    summary = read(work / "steady-summary.json")
    replay, = recount(report)["rounds"]
    if replay != summary:
        raise ValueError(f"{work} 现场评分与离线复算不符")
    responses = read(work / "responses.json")
    accepted, durations, debits, redeemed = reconcile_inventory(work, plan, activity, hot, responses)
    start = summary["measurement"]["warmup_seconds"]
    end = start + summary["measurement"]["steady_seconds"]
    requests = [r for r in responses if r["kind"] == "claim" and r["sent"] and start <= r["start_s"] < end]
    cohort = {r["request_id"] for r in requests} & accepted
    p99 = percentile([durations[key] for key in cohort])
    if len(cohort) != summary["db_accepted_of_sent"] or p99 != summary["terminal_p99_ms"]:
        raise ValueError(f"{work} 稳态受理数量或终态 P99 不符")
    lower, upper = (start + offset for offset in SLOW_WINDOW)
    excluded = {row["request_id"] for row in plan["rows"]
                if row["kind"] == "claim" and lower <= row["offset"] < upper}
    leases = read(work / "pool-leases.json")
    anchor = leases["steadyStartNs"]
    commits = slow_commits(leases, anchor, anchor + (end - start) * SECOND_NS, anchor)
    locks = [json.loads(line) for line in (work / "mysql-waits.jsonl").read_text().splitlines()]
    diagnostic = peak_diagnostics(locks, leases, activity, start, end, start)
    counters = summary["database_work_entire_round"]
    return {
        "source": str(work), "buckets": count, "business_passed": not summary["failures"],
        "failures": summary["failures"], "p99_ms": p99, "accepted": len(cohort),
        "rejected": len(requests) - len(cohort), "granted": len(accepted), "redeemed": redeemed,
        "bucket_debits": debits, "logical_sha256": plan["logical_sha256"],
        "fixed_window_p99_ms": percentile([durations[key] for key in cohort & excluded]),
        "outside_window_p99_ms": percentile([durations[key] for key in cohort - excluded]),
        "excluded_accepted": len(cohort & excluded), "slow_commits_200ms": [c for c in commits if c["longest_ms"] >= 200],
        "grant_tps": summary["grant_tps"], "entry_p99_ms": summary["entry_p99_ms"],
        "redemption_p99_ms": summary["redemption_p99_ms"], "redemption_success": summary["redemption_success"],
        "pending_growth": summary["pending_last_minus_first"], "pending_peak": summary["pending_peak"],
        "drain_s": summary["drain_confirmed_upper_s"], "service_cpu": summary["cpu"]["service"]["average_pct"],
        "cpu_s_per_1000_grants": summary["service_cpu_s_per_1000_grants"],
        "stock": stock_digests(work), "lock_diagnostics": diagnostic,
        "row_lock_waits_per_10000": counters["innodb_row_lock_waits"] * 10000 / len(accepted),
        "row_lock_ms_per_10000": counters["innodb_row_lock_time_ms"] * 10000 / len(accepted),
    }


def aggregate(trials):
    values = [row["p99_ms"] for row in trials if row["p99_ms"] is not None]
    outside = [row["outside_window_p99_ms"] for row in trials if row["outside_window_p99_ms"] is not None]
    return {"count": len(trials), "business_passed": sum(t["business_passed"] for t in trials),
            "p99_mean_ms": mean(values) if values else None, "p99_median_ms": median(values) if values else None,
            "p99_range_ms": [min(values), max(values)] if values else None,
            "outside_window_mean_ms": mean(outside) if outside else None, "trials": trials}


def saved_trials(current, progress):
    today = {64: [], 128: []}
    for receipt in progress["attempts"]:
        for trial in receipt["trials"]:
            if not trial["invalid"] and "terminal_p99_ms" in receipt:
                count = receipt["buckets"]
                measured = measure(*trial_paths(current / receipt["directory"], trial), count)
                if measured["p99_ms"] != receipt["terminal_p99_ms"]:
                    raise ValueError(f"{receipt['directory']} 调度回执与离线 P99 不符")
                today[count].append(measured)
    for count, rows in today.items():
        if len(rows) != progress[f"valid_{count}"]:
            raise ValueError(f"{count} 桶离线有效轮数与批次回执不符")
    return today


def compare(current, history, calibration=None, reference_128=None):
    progress = read(current / "progress.json")
    baseline = []
    for name in HISTORY_PAIRS:
        folder = history / name
        trial, = (row for row in read(folder / "report/batch-summary.json")["attempts"]
                  if row["template"] == "concurrency-18")
        if trial["invalid"] or not trial["business_passed"]:
            raise ValueError(f"{folder} 历史参照无效")
        baseline.append(measure(*trial_paths(folder, trial), 64))

    today = saved_trials(current, progress)
    if calibration is not None:
        calibrated, = saved_trials(calibration, read(calibration / "progress.json"))[64]
        if (not calibrated["business_passed"] or not progress.get("calibration")
                or calibrated["p99_ms"] != progress["calibration"]["terminal_p99_ms"]
                or read(current / "artifacts.json") != read(calibration / "artifacts.json")
                or int((calibration / "exit.status").read_text()) != 0):
            raise ValueError("续跑任务的 64 桶校准回执与指定归档不符")
        today[64].append(calibrated)
    result = {"exit_status": int((current / "exit.status").read_text()),
              "slow_window_steady_seconds": SLOW_WINDOW, "history_64": aggregate(baseline),
              "today_64": aggregate(today[64]) if today[64] else None,
              "today_128": aggregate(today[128]) if today[128] else None, "progress": progress}
    if reference_128 is not None:
        reference_progress = read(reference_128 / "progress.json")
        directories = [a["directory"] for a in reference_progress["attempts"] if "terminal_p99_ms" in a]
        if (directories != progress.get("reference_128", {}).get("trials")
                or read(current / "artifacts.json") != read(reference_128 / "artifacts.json")
                or int((reference_128 / "exit.status").read_text()) != 0):
            raise ValueError("补测任务的 128 桶参照与指定归档不符")
        reference = saved_trials(reference_128, reference_progress)[128]
        result["today_128"] = aggregate(reference)
        # 128 桶已先行完成，按有效轮次编号对应两批证据。
        pairs = []
        for index, (old, new) in enumerate(zip(today[64], reference), 1):
            p64, p128 = old["p99_ms"], new["p99_ms"]
            gain = p64 - p128 if p64 is not None and p128 is not None else None
            pairs.append({"index": index, "p99_64_ms": p64, "p99_128_ms": p128, "p99_gain_ms": gain,
                          "p99_gain_pct": 100 * gain / p64 if gain is not None and p64 else None})
        result["ordinal_pairs"] = pairs
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("current", type=Path, help="回收的 010-5 目录")
    parser.add_argument("history", type=Path, help="回收的 008-3 目录")
    comparison = parser.add_mutually_exclusive_group()
    comparison.add_argument("--calibration", type=Path, help="本次续跑所引用的 64 桶校准归档")
    comparison.add_argument("--reference-128", type=Path, help="本次补测所引用的三轮 128 桶归档")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    save(args.out, compare(args.current, args.history, args.calibration, args.reference_128))
