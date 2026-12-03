"""按应用采样时刻和连接探针的秒桶汇总单轮运行证据。"""

from bisect import bisect_left
from collections import Counter
import json
from evidence import percentile

NS = 1_000_000_000
POOL_NAMES = ("ordinary", "redemption")
COUNTERS = ("acquireCount", "acquireNanos", "timeouts")
STAGES = ("CLAIM_READ", "CLAIM_WRITE", "GRANT_PREPARE", "GRANT_WRITE")


def samples(work, maximum):
    """各点保留两个池的同次读数，缓存减执行中的回调得到 RocketMQ 客户端待执行量。"""
    points = []
    with (work / "grant-diagnostics.jsonl").open() as stream:
        for line in stream:
            row = json.loads(line)
            data = row["data"] or {}
            if row["status"] != 200 or not data.get("ready") or len(data["queues"]) != 8:
                continue
            at = data["localAtMs"] * 1_000_000
            activity, pools = data["activity"], data["pools"]
            if (activity["limit"] != 18 or pools["ordinary"]["max"] != maximum or pools["redemption"]["max"] != 4
                    or len({q["queue"] for q in data["queues"]}) != 8):
                raise ValueError(f"{work} 消费并发、诊断队列或池上限与试次不符")
            if points and at <= points[-1]["at_ns"]:
                raise ValueError(f"{work} 应用采样时钟未递增")
            waiting = max(0, sum(q["cached"] - q["callbacks"] for q in data["queues"]))
            points.append({"at_ns": at, "pools": pools, "callbacks": activity["callbacks"],
                           "full_ns": activity["fullNanos"], "waiting": waiting})
    return points


def pool_window(intervals, name):
    pools = [right["pools"][name] for _, right in intervals]
    deltas = Counter()
    for left, right in intervals:
        for key in COUNTERS:
            change = right["pools"][name][key] - left["pools"][name][key]
            if change < 0:
                raise ValueError(f"{name} 的 {key} 累计值回退")
            deltas[key] += change
    above = sum(p["active"] > 32 for p in pools)
    return {
        "samples": len(pools),
        "active_min_max": [min(p["active"] for p in pools), max(p["active"] for p in pools)],
        "idle_min_max": [min(p["idle"] for p in pools), max(p["idle"] for p in pools)],
        "active_plus_idle_peak": max(p["active"] + p["idle"] for p in pools),
        "pending_peak": max(p["pending"] for p in pools), "waiting_samples": sum(p["pending"] > 0 for p in pools),
        "borrow_count": deltas["acquireCount"], "acquire_ms": deltas["acquireNanos"] / 1e6, "timeouts": deltas["timeouts"],
        **({"active_gt_32_samples": above, "active_gt_32_share": above / len(pools)} if name == "ordinary" else {}),
    }


def probe_window(points, windows):
    """每段用右端采样点归属相邻累计差值。合并三峰时分别选段，跳过其间恢复段。"""
    intervals = [(a, b) for a, b in zip(points, points[1:])
                 if any(start <= b["at_ns"] < end for start, end in windows)]
    if not intervals:
        raise ValueError("窗口没有完整的应用诊断采样")
    full = [b["full_ns"] - a["full_ns"] for a, b in intervals]
    if min(full) < 0:
        raise ValueError("消费满载累计计时回退")
    queued = [right for _, right in intervals if right["callbacks"] == 18 and right["waiting"] > 0]
    return {
        "samples": len(intervals), "max_sample_gap_ms": max((b["at_ns"] - a["at_ns"]) / 1e6 for a, b in intervals),
        "pools": {name: pool_window(intervals, name) for name in POOL_NAMES},
        "callback_full_seconds": sum(full) / NS,
        "full_queued_samples": len(queued), "full_queued_share": len(queued) / len(intervals),
        "waiting_messages_peak": max(b["waiting"] for _, b in intervals),
        "full_queued_and_pool_wait_samples": sum(b["pools"]["ordinary"]["pending"] > 0 for b in queued),
    }


def business_leases(lease, windows):
    """按取得连接的秒累计借用、取连接等待；提交时间使用连接探针同期的 JDBC 总计。"""
    stages = {name: Counter() for name in STAGES}
    for start, end in windows:
        for sec in range(start, end):
            for name, row in lease["seconds"].get(str(sec), {}).items():
                if name in stages:
                    stages[name].update({key: row[key] for key in ("borrowed", "waitNs", "commitNs")})
    return {name: {"borrows": counts["borrowed"], "acquire_ms": counts["waitNs"] / 1e6,
                   "mean_acquire_ms": counts["waitNs"] / 1e6 / counts["borrowed"] if counts["borrowed"] else None,
                   "jdbc_commit_ms": counts["commitNs"] / 1e6} for name, counts in stages.items()}


def slow_windows(clusters, origin, phases, points, durations, terminals, peak_ids):
    """记录每个多会话慢提交与阶段、队列采样和逐笔受理至终态区间的时间重叠。"""
    times = [p["at_ns"] for p in points]

    def queue(p):
        return {"at_s": (p["at_ns"] - origin) / NS, "callbacks": p["callbacks"], "waiting": p["waiting"],
                "ordinary_pending": p["pools"]["ordinary"]["pending"]}

    result = []
    for start, end, rows in clusters:
        first, last = bisect_left(times, start), bisect_left(times, end)
        overlap = [key for key, at in terminals.items() if at > start and at - round(durations[key] * 1e6) < end]
        peak = [durations[key] for key in overlap if key in peak_ids]
        result.append({
            "start_s": (start - origin) / NS, "end_s": (end - origin) / NS,
            "phases": [name for name, a, b in phases if start < b and a < end],
            "commits": [{"session": session, "stage": stage, "start_s": (a - origin) / NS,
                         "end_s": (b - origin) / NS, "duration_ms": (b - a) / 1e6} for a, b, session, stage in rows],
            "queue_before": queue(points[first - 1]) if first else None, "queue_inside": [queue(p) for p in points[first:last]],
            "queue_after": queue(points[last]) if last < len(points) else None,
            "overlapping_pairs": len(overlap), "overlapping_terminal_p99_ms": percentile(durations[k] for k in overlap),
            "overlapping_peak_pairs": len(peak), "overlapping_peak_terminal_p99_ms": percentile(peak),
        })
    return result
