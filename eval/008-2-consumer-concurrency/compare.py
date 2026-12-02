"""离线复算 008-2 的三档收益与高峰慢提交样本。"""

import argparse
from bisect import bisect_left, bisect_right
from collections import defaultdict
import json
from pathlib import Path
from runpy import run_path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts/eval"))
from evidence import KEY_VALUE, epoch_seconds, percentile

PREVIOUS = HERE.parent / "008-consumer-concurrency"
PREVIOUS_COMPARE = run_path(str(PREVIOUS / "compare.py"))
read = PREVIOUS_COMPARE["read"]
compare_trial = PREVIOUS_COMPARE["compare_trial"]
ORDERS = run_path(str(PREVIOUS / "run.py"))["ORDERS"]
SECOND_NS = 1_000_000_000
SLOW_COMMIT_NS = 70_000_000
COMPARISONS = ((16, 18), (16, 20), (18, 20))


def commit_clusters(tails, start_ns, end_ns):
    """归并相互重叠的慢提交，保留至少两个物理会话的事件。"""
    intervals = sorted(
        (start, end, row["session"], row["stage"])
        for rows in tails.values() for row in rows
        if row["session"] > 0 and row["stage"] in ("CLAIM_WRITE", "GRANT_WRITE")
        for start, end in row["commits"]
        if end - start >= SLOW_COMMIT_NS and start < end_ns and end > start_ns
    )
    clusters = []
    for interval in intervals:
        if not clusters or interval[0] >= clusters[-1][1]:
            clusters.append([interval[0], interval[1], [interval]])
        else:
            clusters[-1][1] = max(clusters[-1][1], interval[1])
            clusters[-1][2].append(interval)
    return [(start, end, rows) for start, end, rows in clusters if len({row[2] for row in rows}) >= 2]


def terminal_confirmations(path):
    """流式读取全量首次成功发券确认时刻。"""
    times = []
    with path.open(errors="replace") as stream:
        for line in stream:
            if 'event="claim_terminal_confirmed"' not in line:
                continue
            event = dict(KEY_VALUE.findall(line))
            if event.get("first_completion") == "true" and event.get("granted") == "true":
                times.append(int(epoch_seconds(event["confirmed_at"]) * SECOND_NS))
    return sorted(times)


def queue_observations(path):
    """读回消费端占用、待执行消息和同次采样的 Broker 未拉取量。"""
    observations = []
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            data = row["data"] or {}
            if row["status"] != 200 or not data.get("ready") or len(data["queues"]) != 8:
                continue
            queues = data["queues"]
            broker = data.get("brokerQueues")
            observations.append({
                "at_ns": data["localAtMs"] * 1_000_000,
                "callbacks": data["activity"]["callbacks"],
                "waiting": max(0, sum(queue["cached"] - queue["callbacks"] for queue in queues)),
                "broker_not_pulled": sum(max(0, queue["maxOffset"] - queue["brokerPullOffset"])
                                        for queue in broker) if broker and len(broker) == 8 else None,
            })
    return observations


def describe_cluster(cluster, peak_start_ns, observation_end_ns, terminals, observations):
    start, end, rows = cluster
    nearby_times = terminals[max(0, bisect_right(terminals, start) - 1):bisect_left(terminals, end) + 1]
    gaps = [((right - left) / 1_000_000, (left - peak_start_ns) / SECOND_NS,
             (right - peak_start_ns) / SECOND_NS) for left, right in zip(nearby_times, nearby_times[1:])]
    before = [row for row in observations if start - SECOND_NS <= row["at_ns"] < start]
    nearby = [row for row in observations if start <= row["at_ns"] < min(end + 2 * SECOND_NS, observation_end_ns)]
    queue_peak = max(nearby, key=lambda row: row["waiting"], default=None)
    empty = next((row for row in nearby if queue_peak and row["at_ns"] > queue_peak["at_ns"]
                  and row["waiting"] == 0), None)
    durations = [(right - left) / 1_000_000 for left, right, _, _ in rows]
    return {
        "start_s": (start - peak_start_ns) / SECOND_NS, "end_s": (end - peak_start_ns) / SECOND_NS,
        "sessions": len({row[2] for row in rows}), "commit_count": len(rows),
        "stages": {stage: sum(row[3] == stage for row in rows) for stage in ("CLAIM_WRITE", "GRANT_WRITE")},
        "commit_ms": [min(durations), max(durations)],
        "max_terminal_gap": max(gaps, default=None),
        "queue_before": before[-1] if before else None,
        "queue_peak": queue_peak,
        "queue_empty_after_peak_s": (empty["at_ns"] - peak_start_ns) / SECOND_NS if empty else None,
        "queue_observed_until_s": (min(end + 2 * SECOND_NS, observation_end_ns) - peak_start_ns) / SECOND_NS,
    }


def hotspots(work, summary):
    lease = read(work / "pool-leases.json")
    origin = lease["steadyStartNs"]
    warmup = summary["measurement"]["warmup_seconds"]
    bursts = [stage for stage in summary["stage_results"] if stage["role"] == "burst"]
    hits = {}
    for stage in bursts:
        start, end = (origin + (stage[key] - warmup) * SECOND_NS for key in ("start_seconds", "end_seconds"))
        clusters = commit_clusters(lease["tails"], start, end)
        if clusters:
            hits[stage["name"]] = (start, end, clusters)
    if not hits:
        return {}
    terminals = terminal_confirmations(work / "app.log")
    observations = queue_observations(work / "grant-diagnostics.jsonl")
    result = {}
    for name, (start, end, clusters) in hits.items():
        next_starts = [cluster[0] for cluster in clusters[1:]] + [end]
        result[name] = [describe_cluster(cluster, start, min(end, next_start), terminals, observations)
                        for cluster, next_start in zip(clusters, next_starts, strict=True)]
    return result


def slowdown_by_send_second(work, summary, pooled_p99):
    """用全量配对按实际起发秒定位三峰尾延迟集中区间。"""
    first_sent = {}
    for row in read(work / "responses.json"):
        if row["kind"] == "claim" and row["sent"]:
            key = row["request_id"]
            first_sent[key] = min(row["start_s"], first_sent.get(key, row["start_s"]))
    durations = read(work / "confirmation-pairs.json")["paired_ms"]
    by_second = defaultdict(list)
    for key, duration in durations.items():
        by_second[int(first_sent[key])].append(duration)
    return {
        stage["name"]: [
            {"second": sec - stage["start_seconds"], "accepted": len(by_second[sec]),
             "terminal_p99_ms": percentile(by_second[sec]),
             "above_pooled_p99": sum(pooled_p99 is not None and value > pooled_p99 for value in by_second[sec])}
            for sec in range(stage["start_seconds"], stage["end_seconds"])
        ]
        for stage in summary["stage_results"] if stage["role"] == "burst"
    }


def trial(report, attempt):
    comparison = compare_trial(report, attempt)
    work = report / attempt["directory"] / "report" / attempt["template"]
    summary = read(work / "steady-summary.json")
    resources = summary["stage_resources"]
    return comparison | {
        "path": str(work.relative_to(report)),
        "slow_commit_events": hotspots(work, summary),
        "peak_send_seconds": slowdown_by_send_second(work, summary, comparison["pooled_p99_ms"]),
        "stage_results": summary["stage_results"],
        "stage_cpu": {"warmup": resources["warmup"]} | {row["name"]: row["cpu"] for row in resources["stages"]},
        "drain_confirmed_upper_s": summary["drain_confirmed_upper_s"],
        "redemption_success": summary["redemption_success"],
        "confirmed_grants": summary["confirmed_grants"],
    }


def compare(raw):
    expected = dict(enumerate(ORDERS["008-2"], 1))
    if read(raw / "schedule.json") != [list(order) for order in expected.values()]:
        raise ValueError("归档顺序与 008-2 计划不同")
    groups = {}
    for path in sorted(raw.glob("group-*-attempt-*/execution.json")):
        receipt = read(path)
        if receipt["status"] != "completed":
            continue
        index = receipt["group"]
        if index in groups or tuple(receipt["order"]) != expected[index] or receipt["exit_status"] != 0:
            raise ValueError(f"{path} 组号、次序或退出码异常")
        report = path.parent / "report"
        trials = [trial(report, row) for row in read(report / "batch-summary.json")["attempts"]]
        if tuple(row["concurrency"] for row in trials) != expected[index]:
            raise ValueError(f"{path} 实际试次与计划不同")
        by_concurrency = {row["concurrency"]: row["pooled_p99_ms"] for row in trials}
        reduction = {}
        for base, candidate in COMPARISONS:
            before, after = by_concurrency[base], by_concurrency[candidate]
            reduction[f"{base}-{candidate}"] = 100 * (before - after) / before if before and after is not None else None
        groups[index] = {"group": index, "directory": path.parent.name, "trials": trials, "reduction_pct": reduction}
    if groups.keys() != expected.keys():
        raise ValueError("008-2 三个完整有效组尚未齐备")
    if len({row["logical_sha256"] for group in groups.values() for row in group["trials"]}) != 1:
        raise ValueError("各轮请求计划摘要不一致")
    medians = {}
    for key in groups[1]["reduction_pct"]:
        values = [group["reduction_pct"][key] for group in groups.values()]
        medians[key] = median(values) if None not in values else None
    return {"groups": list(groups.values()), "median_reduction_pct": medians}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=HERE / "raw")
    args = parser.parse_args()
    print(json.dumps(compare(args.raw), ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
