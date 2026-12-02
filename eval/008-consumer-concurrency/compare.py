"""从 008-1 原始归档复算五对试次的三峰合并 P99 和逐峰诊断指标。"""

import json
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts/eval"))
from evidence import accepted_ids, percentile


def read(path):
    return json.loads(path.read_bytes())


def compare_trial(report, attempt):
    name = attempt["template"]
    trial = report / attempt["directory"]
    work = trial / "report" / name
    result = read(work / "steady-summary.json")
    concurrency = result["consumer"]
    observed = read(work / "observed-config.json")["grant_consumer_concurrency"]
    if attempt["invalid"] or result["invalid"] or observed != concurrency:
        raise ValueError(f"{trial} 计量无效或运行时并发与回执不一致")

    first_sent = {}
    for row in read(work / "responses.json"):
        if row["sent"] and row["kind"] == "claim":
            key = row["request_id"]
            first_sent[key] = min(row["start_s"], first_sent.get(key, row["start_s"]))
    accepted = accepted_ids(read(work / "database.json"), first_sent)
    durations = read(work / "confirmation-pairs.json")["paired_ms"]
    if accepted != durations.keys():
        raise ValueError(f"{trial} 主库受理申请号与终态配对集合不一致")

    timeline = read(trial / "timeline.json")["rounds"][0]
    warmup = result["measurement"]["warmup_seconds"]
    pooled = []
    peaks = []
    for stage in result["stage_results"]:
        if stage["role"] != "burst":
            continue
        start, end = stage["start_seconds"], stage["end_seconds"]
        values = [durations[key] for key in accepted if start <= first_sent[key] < end]
        p99 = percentile(values)
        if len(values) != stage["accepted_cohort"] or p99 != stage["terminal_p99_ms"]:
            raise ValueError(f"{trial} {stage['name']} 的逐笔复算与阶段回执不符")
        pooled.extend(values)
        seconds = [s for s in timeline["seconds"] if start <= s["second"] + warmup < end]
        if len(seconds) != stage["seconds"] or not all(s["observed"] for s in seconds):
            raise ValueError(f"{trial} {stage['name']} 缺少逐秒诊断")
        pools = [s["pools"]["ordinary"] for s in seconds]
        peaks.append({
            "stage": stage["name"], "accepted": len(values), "terminal_p99_ms": p99,
            "current_cohort_grants": sum(v["current_cohort_grants"] for v in stage["activity_metrics"].values()),
            "overload_rejections": stage["overload_rejections"],
            "callback_full_s": sum(s["full_ms"] for s in seconds) / 1000,
            "client_waiting_peak": max(s["estimated_waiting_peak"] for s in seconds),
            "ordinary_waiters_peak": max(p["pending_peak"] for p in pools),
            "ordinary_acquire_count": sum(p["acquireCount"] for p in pools),
            "ordinary_acquire_ns": sum(p["acquireNanos"] for p in pools),
            "bucket_lock_edges_peak": max(s["locks"]["stock_bucket_wait_edges"] for s in seconds if s.get("locks")),
        })
    if len(peaks) != 3:
        raise ValueError(f"{trial} 未找到三个高峰")
    return {
        "concurrency": concurrency, "logical_sha256": result["logical_sha256"],
        "eligible": result["trial_eligible"], "failures": result["failures"],
        "accepted": len(pooled), "pooled_p99_ms": percentile(pooled), "peaks": peaks,
    }


def compare(raw):
    schedule = read(raw / "schedule.json")
    expected = dict(enumerate(schedule, 1))
    pairs = {}
    for receipt in sorted(raw.glob("pair-*-attempt-*/execution.json")):
        execution = read(receipt)
        if execution["status"] != "completed":
            continue
        index = execution["pair"]
        if index in pairs or execution["order"] != expected[index]:
            raise ValueError(f"{receipt} 配对重复或次序与预定不符")
        report = receipt.parent / "report"
        trials = [compare_trial(report, row) for row in read(report / "batch-summary.json")["attempts"]]
        if [t["concurrency"] for t in trials] != execution["order"]:
            raise ValueError(f"{receipt} 实测并发顺序不符")
        a, b = sorted(trials, key=lambda t: t["concurrency"])
        if (a["concurrency"], b["concurrency"]) != (16, 18):
            raise ValueError(f"{receipt} 配对配置不符")
        delta = b["pooled_p99_ms"] - a["pooled_p99_ms"]
        pairs[index] = {"pair": index, "directory": receipt.parent.name, "trials": trials,
                        "delta_ms": delta, "reduction_pct": -100 * delta / a["pooled_p99_ms"]}
    if pairs.keys() != expected.keys() or len(pairs) != 5:
        raise ValueError("008-1 五对有效试次不完整")
    if len({t["logical_sha256"] for pair in pairs.values() for t in pair["trials"]}) != 1:
        raise ValueError("各轮请求计划摘要不一致")
    changes = [pair["reduction_pct"] for pair in pairs.values()]
    return {"pairs": list(pairs.values()), "improved_pairs": sum(x > 0 for x in changes),
            "median_reduction_pct": median(changes)}


if __name__ == "__main__":
    print(json.dumps(compare(HERE / "raw" / "008-1"), ensure_ascii=False, indent=2, allow_nan=False))
