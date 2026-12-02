"""从单轮原始 JDBC 与 MySQL 回执复核目标提交事件。"""

from collections import Counter
from decimal import Decimal
import json
from pathlib import Path
from runpy import run_path

PAIR = run_path(str(Path(__file__).resolve().parents[1] / "005-grant-latency/commit-review.py"))
SECOND = 1_000_000_000
WRITES = {"CLAIM_WRITE", "GRANT_WRITE"}


def read(path):
    return json.loads(path.read_bytes(), parse_float=Decimal)


def intersects(start, end, left, right):
    return start < right and end > left


def timed_sample(row):
    """保留候选与失败原因。仅对严格配对用同一个时钟偏移拆分前后两段。"""
    result = dict(row)
    if row["status"] != "paired":
        return result
    client, server = row["client"], row["server"]
    start, end = server["start_ps"], server["end_ps"]
    first, last = client["startNs"] * 1000, client["endNs"] * 1000
    lower, upper = row["clock_offset_bounds_ns"]
    lower = max(lower * 1000, first - start)
    upper = min(upper * 1000, last - end)
    # stage 可以包含 wait。按各自的原始计时保留，避免将父子耗时相加。
    nested = [{**item, "duration_ns": (item["end_ps"] - item["start_ps"]) / 1000}
              for item in row["nested"]]
    # 先在整数皮秒上确定共同偏移，最后将绝对时刻向外取整，保留纳秒级精度。
    result.update(
        server_fraction=row["server_ns"] / row["jdbc_ns"] if row["jdbc_ns"] else None, nested=nested,
        server_start_epoch_bounds_ns=[(start + lower) // 1000, -(-(start + upper) // 1000)],
        server_end_epoch_bounds_ns=[(end + lower) // 1000, -(-(end + upper) // 1000)],
        before_statement_bounds_ns=[(start + lower - first) / 1000, (start + upper - first) / 1000],
        after_statement_bounds_ns=[(last - end - upper) / 1000, (last - end - lower) / 1000],
    )
    return result


def completion_bucket(source, anchor, second):
    counts = source.get(str(second), {})
    return {
        "second": second, "start_ns": anchor + second * SECOND,
        **{key: counts.get(key, 0) for key in ("total", "slow", "slowRetained", "errors")},
        "slow_truncated": counts.get("slow", 0) - counts.get("slowRetained", 0),
    }


def completion_seconds(source, anchor, start, end):
    """返回与区间相交的完整完成秒计数，包含所有业务阶段以及两端秒的窗外部分。"""
    return [completion_bucket(source, anchor, second)
            for second in range((start - anchor) // SECOND, (end - 1 - anchor) // SECOND + 1)]


def window_counts(source, anchor, start, end):
    """按实际完成时刻统计三秒窗内所有慢提交。部分相交的截断秒只能给出上下界。"""
    lower = upper = retained = 0
    for bucket in completion_seconds(source, anchor, start, end):
        rows = source.get(str(bucket["second"]), {}).get("samples", [])
        observed = sum(row["slow"] and start <= row["endNs"] < end for row in rows)
        retained += observed
        if start <= bucket["start_ns"] and bucket["start_ns"] + SECOND <= end:
            lower += bucket["slow"]
            upper += bucket["slow"]
        else:
            lower += observed
            upper += observed + bucket["slow_truncated"]
    return {"all_stages_slow_bounds": [lower, upper], "all_stages_slow_retained": retained}


def coverage(review, clocks, start, end):
    """将历史覆盖缺口投回校准往返的保守区间，保留不同层级的缺口。"""
    by_kind = {kind: [] for kind in ("statements", "stages", "waits", "clock")}
    for gap in review["coverage_gaps"]:
        left, right = clocks[gap["from_ps"]]["sent_ns"], clocks[gap["to_ps"]]["received_ns"]
        if left <= end and right >= start:
            by_kind[gap["kind"]].append({**gap, "from_ns": left, "to_ns": right})
    first, last = clocks[min(clocks)], clocks[max(clocks)]
    return {
        "inside_capture": first["sent_ns"] <= start and end <= last["received_ns"],
        "gaps": by_kind,
    }


def collection_intervals(records, clocks, start, end):
    """按时间标记选出覆盖业务三秒窗的批次，附查询耗时与两次实际采集间隔。"""
    batches = []
    for row in records:
        if row["type"] != "batch":
            continue
        left = clocks[row["from_ps"]]["sent_ns"]
        right = clocks[row["to_ps"]]["sent_ns"]
        if left <= end and clocks[row["to_ps"]]["received_ns"] >= start:
            batches.append({
                "previous_marker_ns": left, "marker_ns": right, "interval_ns": right - left,
                "collection_start_ns": row["started_ns"], "collection_end_ns": row["finished_ns"],
                "collection_ns": row["finished_ns"] - row["started_ns"],
            })
    return batches


def callback_key(row):
    client = row["client"]
    return [client["session"], client["lease"], client["ordinal"]]


def end_group(rows, clock, width):
    """选择一毫秒内不同物理会话最多的返回组，并保留该组成员。"""
    ordered = sorted(rows, key=clock)
    best = []
    left = 0
    most_sessions = 0
    counts = Counter()
    for index, row in enumerate(ordered):
        counts[row["client"]["session"]] += 1
        while clock(row) - clock(ordered[left]) > width:
            session = ordered[left]["client"]["session"]
            counts[session] -= 1
            if counts[session] == 0:
                del counts[session]
            left += 1
        if len(counts) > most_sessions:
            most_sessions = len(counts)
            best = ordered[left:index + 1]
    return best


def end_times(rows):
    """在同一批严格配对样本上比较 JDBC 返回与数据库语句结束的离散程度。"""
    if not rows:
        return None

    def jdbc(row):
        return row["client"]["endNs"]

    def server(row):
        return row["server"]["end_ps"]

    def describe(cohort):
        return {
            "members_session_lease_ordinal": [callback_key(row) for row in cohort],
            "sessions": len({row["client"]["session"] for row in cohort}),
            "jdbc_end_span_ns": max(map(jdbc, cohort)) - min(map(jdbc, cohort)),
            "server_end_span_ns": (max(map(server, cohort)) - min(map(server, cohort))) / 1000,
        }

    return {
        "all": describe(sorted(rows, key=jdbc)),
        "densest_jdbc_1ms": describe(end_group(rows, jdbc, 1_000_000)),
        "densest_server_1ms": describe(end_group(rows, server, 1_000_000_000)),
    }


def compare_controls(review, controls):
    samples = [row for row in review["samples"] if not row["client"]["slow"] and row["client"]["stage"] in WRITES]
    result = {}
    for name, interval in controls.items():
        if interval is None:
            result[name] = None
            continue
        selected = [row for row in samples if interval["start_ns"] <= row["client"]["startNs"]
                    and row["client"]["endNs"] <= interval["end_ns"]]
        result[name] = {
            "start_ns": interval["start_ns"], "end_ns": interval["end_ns"],
            "retained_by_status": dict(Counter(row["status"] for row in selected)),
            "paired_normal_samples": [timed_sample(row) for row in selected if row["status"] == "paired"],
        }
    return result


def review_diagnosis(folder, window):
    """按本轮业务起点与采集标识读取原始证据，逐笔拆分代表事件。"""
    folder = Path(folder).resolve()
    run_id, name = folder.parent.parent.name, folder.name
    report = read(folder / "steady-summary.json")
    anchor = int(Decimal(report["start_at_epoch"]) * SECOND)
    if (window["run_id"], window["round"], window["steady_start_ns"]) != (run_id, name, anchor) or report["round"] != name:
        raise ValueError("诊断窗口与本轮运行标识、轮次或稳态起点不一致")
    result = {"run_id": run_id, "round": name, "steady_start_ns": anchor, "evidence_sufficient": False}
    lease = read(folder / "pool-leases.json")
    lease_anchor = lease["steadyStartNs"]
    if (lease_anchor != read(folder / "pool-lease-clock.json")["steadyStartNs"]
            or abs(lease_anchor - anchor) > PAIR["MAX_OFFSET_WIDTH_NS"]):
        raise ValueError("JDBC 连接探针的时钟回执与本轮稳态起点不一致")
    details = lease["commitDetails"]
    if details["slowThresholdNs"] != 80_000_000:
        raise ValueError("JDBC 慢提交明细的 80 ms 阈值不符")
    for second, bucket in details["seconds"].items():
        for client in bucket["samples"]:
            duration = client["endNs"] - client["startNs"]
            if ((client["endNs"] - lease_anchor) // SECOND != int(second) or duration < 0
                    or client["slow"] != (duration >= details["slowThresholdNs"])):
                raise ValueError(f"JDBC 样本的完成秒或慢提交分类不符，完成秒 {second}")

    with (folder / "mysql-commits.jsonl").open() as stream:
        records = [json.loads(line) for line in stream]
    if not records or any(records[0].get(key) != expected for key, expected in
                          (("type", "setup"), ("run", run_id), ("round", name), ("grant_sql", False))):
        raise ValueError("MySQL 提交采集缺少本轮运行、轮次或探针标识")
    review = PAIR["review"](lease, records)
    # 采集来源和完整性通过后，缺少目标事件才属于可在下一对重试的证据不足。
    target = window["target"]
    if target is None:
        return {**result, "reasons": ["target_not_reproduced"], "whole_round_jdbc_counts": review["jdbc_counts"]}
    setup = records[0]
    clocks = {row["end_ps"]: row for row in records if row["type"] == "calibration"}
    batches = collection_intervals(records, clocks, target["start_ns"], target["end_ns"])
    del records
    start, end = target["cluster_start_ns"], target["cluster_end_ns"]
    slow = [timed_sample(row) for row in review["samples"]
            if row["client"]["slow"] and row["client"]["stage"] in WRITES
            and intersects(row["client"]["startNs"], row["client"]["endNs"], start, end)]
    slow.sort(key=lambda row: row["client"]["startNs"])
    paired = [row for row in slow if row["status"] == "paired" and row["client"]["session"] > 0]
    # 簇可能由数个区间首尾交叠连成，验收要求其中两个会话确实同时在 JDBC 调用内。
    simultaneous = [row for row in paired if any(
        other["client"]["session"] != row["client"]["session"]
        and intersects(row["client"]["startNs"], row["client"]["endNs"],
                       other["client"]["startNs"], other["client"]["endNs"])
        for other in paired)]
    sessions = sorted({row["client"]["session"] for row in simultaneous})
    history = coverage(review, clocks, start, end)
    reasons = []
    if len(sessions) < 2:
        reasons.append("fewer_than_two_overlapping_paired_sessions")
    if not history["inside_capture"]:
        reasons.append("cluster_outside_capture")
    if history["gaps"]["statements"] or history["gaps"]["clock"]:
        reasons.append("cluster_statement_or_clock_gap")
    sample_seconds = sorted({(row["client"]["endNs"] - lease_anchor) // SECOND for row in slow})
    sample_buckets = [completion_bucket(details["seconds"], lease_anchor, second) for second in sample_seconds]
    return {
        **result, "evidence_sufficient": not reasons, "reasons": reasons,
        "cluster_start_ns": start, "cluster_end_ns": end, "window_start_s": target["window_start_s"],
        "slow_threshold_ns": details["slowThresholdNs"], "wait_detail_min_ps": setup["wait_detail_min_ps"],
        "mysql": review["mysql"], "coverage": history, "collection_intervals": batches,
        "instruments": [row for row in setup["rows"] if row.get("type") == "instrument"],
        "whole_round_jdbc_counts": review["jdbc_counts"],
        "business_window_completions": window_counts(details["seconds"], lease_anchor,
                                                     target["start_ns"], target["end_ns"]),
        "business_window_completion_seconds_all_stages": completion_seconds(
            details["seconds"], lease_anchor, target["start_ns"], target["end_ns"]),
        # 簇末是最后一笔已观察到的返回时刻，归入它自己的完成秒。业务起发窗仍为左闭右开。
        "cluster_completion_seconds_all_stages": completion_seconds(details["seconds"], lease_anchor, start, end + 1),
        "overlapping_samples_completion_seconds_all_stages": sample_buckets,
        "cluster_counts": {
            "sampled_tail_sessions_70ms": target["sessions"],
            "overlapping_retained_slow_writes_80ms": len(slow),
            "unique_candidates": sum(row["candidate_status"] == "unique" for row in slow),
            "by_status": dict(Counter(row["status"] for row in slow)),
            "paired": len(paired), "paired_sessions": len({row["client"]["session"] for row in paired}),
            "eligible_paired_sessions": sessions,
        },
        "samples": slow, "end_times": end_times(simultaneous),
        "controls": compare_controls(review, window["controls"]),
    }
