#!/usr/bin/env python3
"""按 MySQL 会话和校准时间区间复算 JDBC 与服务端的提交耗时。"""

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path


CLIENT_CLOCK_MARGIN_NS = 2_000_000
MAX_OFFSET_WIDTH_NS = 5_000_000


def fits(client, server, offsets, margin_ns=0):
    """检查是否存在一个偏移量，使服务端区间落在 JDBC 区间内。"""
    lower, upper = (offset * 1000 for offset in offsets)
    earliest = (client["startNs"] - margin_ns) * 1000 - server["start_ps"]
    latest = (client["endNs"] + margin_ns) * 1000 - server["end_ps"]
    return max(lower, earliest) <= min(upper, latest)


def align(previous, current):
    """用标记 SQL 被请求和回执包围的关系校准同一采集区间。"""
    lower = max(row["sent_ns"] - row["start_ps"] // 1000 for row in (previous, current))
    upper = min(row["received_ns"] - row["end_ps"] // 1000 for row in (previous, current))
    if 0 <= upper - lower <= MAX_OFFSET_WIDTH_NS:
        return lower, upper
    return None


def archive(records):
    """校验采集终态，展开事件，同时保留有覆盖风险的采集区间。"""
    if not records or records[-1]["type"] != "complete":
        raise ValueError("MySQL 提交采集未完成")
    capacities = records[0]["rows"][0]
    calibrations = {row["end_ps"]: row for row in records if row["type"] == "calibration"}
    batches = [row for row in records if row["type"] == "batch"]
    bounds = sorted(calibrations)
    if len(bounds) < 2 or [(row["from_ps"], row["to_ps"]) for row in batches] != list(zip(bounds, bounds[1:])):
        raise ValueError("提交采集的批次边界不连续")
    events, gaps = [], []
    for row in batches:
        lo, hi = row["from_ps"], row["to_ps"]
        offsets = align(calibrations[lo], calibrations[hi])
        if offsets is None:
            gaps.append({"from_ps": lo, "to_ps": hi, "kind": "clock"})
        if Counter(item["kind"] for item in row["rows"] if item["type"] == "coverage") != {
                "statements": 1, "stages": 1, "waits": 1}:
            raise ValueError("MySQL 历史表覆盖回执不完整")
        for item in row["rows"]:
            kind = item["kind"]
            if item["type"] == "coverage":
                if item["rows"] >= capacities[kind] and item["oldest_ps"] > lo:
                    gaps.append({"from_ps": lo, "to_ps": hi, "kind": kind,
                                 "oldest_ps": item["oldest_ps"]})
            else:
                events.append(item)
    if not any(row["kind"] == "statements" for row in events):
        raise ValueError("MySQL 服务端未记录到业务提交事件")
    return capacities, calibrations, bounds, events, gaps


def evidence(statements, events):
    """按事件父子关系找阶段和等待，并保留同窗后台同步候选。"""
    children = defaultdict(list)
    background = []
    sessions = {}
    for row in events:
        if row["session"] is not None:
            sessions[row["thread"]] = row["session"]
        if row["kind"] in ("stages", "waits"):
            children[(row["thread"], row["parent_type"], row["parent_event"])].append(row)
            if row["session"] is None and row["thread_name"] and row["operation"] == "sync":
                background.append(row)
    for row in statements:
        row["session"] = sessions.get(row["thread"])
    return children, sorted(background, key=lambda row: row["start_ps"])


def match(client, candidates, clocks, bounds, gaps):
    """用边界余量识别同会话的唯一候选，耗时拆分另查计时约束。"""
    if client["session"] < 0:
        return "missing_session", None
    if not client["succeeded"]:
        return "jdbc_error", None
    possible = []
    for row, offsets in candidates:
        if fits(client, row, offsets, CLIENT_CLOCK_MARGIN_NS):
            possible.append((row, offsets))
    if len(possible) > 1:
        return "ambiguous", None
    for gap in gaps:
        if gap["kind"] not in ("statements", "clock"):
            continue
        left, right = clocks[gap["from_ps"]], clocks[gap["to_ps"]]
        if left["sent_ns"] <= client["endNs"] and right["received_ns"] >= client["startNs"]:
            return "history_gap" if gap["kind"] == "statements" else "clock_gap", None
    if client["startNs"] < clocks[bounds[0]]["sent_ns"] or client["endNs"] > clocks[bounds[-1]]["received_ns"]:
        return "outside_capture", None
    if not possible:
        return "server_event_missing", None
    return "unique", possible[0]


def review(lease, records):
    """汇总关联率并输出每个样本、配对依据和对应等待。"""
    meta, clocks, bounds, events, gaps = archive(records)
    statements = [row for row in events if row["kind"] == "statements"]
    children, background = evidence(statements, events)
    background_starts = [row["start_ps"] for row in background]
    by_session = defaultdict(list)
    for row in statements:
        i = bisect_left(bounds, row["end_ps"])
        if 0 < i < len(bounds) and (offsets := align(clocks[bounds[i - 1]], clocks[bounds[i]])):
            by_session[row["session"]].append((row, offsets))

    source = lease["commitDetails"]
    seconds = source["seconds"]
    counts = Counter()
    results = []
    for second, data in sorted(seconds.items(), key=lambda item: int(item[0])):
        if not (data["slowRetained"] == sum(row["slow"] for row in data["samples"])
                <= data["slow"] <= data["total"] and len(data["samples"]) <= data["total"]):
            raise ValueError(f"JDBC 提交样本与计数不一致，完成秒 {second}")
        counts.update({key: data[key] for key in ("total", "slow", "slowRetained", "errors")})
        for client in sorted(data["samples"], key=lambda row: row["startNs"]):
            status, candidate = match(client, by_session[client["session"]], clocks, bounds, gaps)
            result = {"client": client, "status": status, "candidate_status": status,
                      "steady_start_offset_ns": client["startNs"] - lease["steadyStartNs"],
                      "jdbc_ns": client["endNs"] - client["startNs"]}
            if candidate:
                statement, (lower, upper) = candidate
                stages = children[(statement["thread"], "STATEMENT", statement["event"])]
                nested = stages + [event for stage in stages if stage["kind"] == "stages"
                                   for event in children[(stage["thread"], "STAGE", stage["event"])]]
                server_ps = statement["end_ps"] - statement["start_ps"]
                server_ns = server_ps / 1000
                # 后台同步仅是时间重叠，不能按语句的子事件解释。
                limit = bisect_left(background_starts, statement["end_ps"])
                result.update(server=statement, server_ns=server_ns,
                              clock_offset_bounds_ns=[lower, upper], nested=nested,
                              overlapping_background_sync=[event for event in background[:limit]
                                                           if event["end_ps"] > statement["start_ps"]])
                if fits(client, statement, (lower, upper)):
                    result.update(status="paired", outside_statement_ns=result["jdbc_ns"] - server_ns)
                else:
                    result.update(status="timing_insufficient", timing_reason=(
                        "server_longer_than_jdbc" if server_ps > result["jdbc_ns"] * 1000
                        else "server_interval_outside_jdbc"))
            results.append(result)
    uses = Counter((row["server"]["thread"], row["server"]["event"]) for row in results if "server" in row)
    for row in results:
        if "server" in row and uses[(row["server"]["thread"], row["server"]["event"])] > 1:
            row["status"] = "ambiguous"
            row["candidate_status"] = "ambiguous"
            for key in ("server", "server_ns", "outside_statement_ns", "timing_reason", "clock_offset_bounds_ns", "nested",
                        "overlapping_background_sync"):
                row.pop(key, None)
    counts["slow_truncated"] = counts["slow"] - counts["slowRetained"]
    counts["normal_retained"] = len(results) - counts["slowRetained"]
    by_status = {group: dict(Counter(row["status"] for row in results if row["client"]["slow"] == slow))
                 for group, slow in (("slow", True), ("normal", False))}
    paired_by_stage = dict(Counter(row["client"]["stage"] for row in results if row["status"] == "paired"))
    return {"mysql": meta, "calibration_count": len(bounds), "coverage_gaps": gaps,
            "jdbc_counts": dict(counts), "pair_counts": by_status, "paired_by_stage": paired_by_stage,
            "slow_threshold_ns": source["slowThresholdNs"], "samples": results}


def select_timeline(folder, timeline):
    """用归档运行标识和稳态报告的精确起点确认业务时间线来源。"""
    selected = [row for row in timeline["rounds"] if row["round"] == folder.name]
    if len(selected) != 1:
        raise ValueError(f"业务时间线未唯一指向轮次 {folder.name}")
    business = selected[0]
    report = json.loads((folder / "steady-summary.json").read_bytes())
    run_id = folder.parent.parent.name
    start_ns = int(Decimal(report["start_at_epoch"]) * 1_000_000_000)
    if "run_id" not in business or "steady_start_ns" not in business:
        raise ValueError("业务时间线缺少运行标识或稳态起始时间，请从本轮归档重新生成")
    if business["run_id"] != run_id:
        raise ValueError(f"业务时间线运行标识不一致，期望 {run_id}，实际 {business['run_id']}")
    if business["steady_start_ns"] != start_ns:
        raise ValueError(f"业务时间线稳态起始时间不一致，期望 {start_ns} ns，实际 {business['steady_start_ns']} ns")
    return business


def read(folder, timeline=None):
    """从单轮目录加载原始提交回执，并按稳态报告的起点关联业务秒。"""
    folder = folder.resolve()
    business = select_timeline(folder, timeline) if timeline is not None else None
    lease = json.loads((folder / "pool-leases.json").read_bytes())
    with (folder / "mysql-commits.jsonl").open() as stream:
        result = review(lease, [json.loads(line) for line in stream])
    if business is not None:
        start_ns = business["steady_start_ns"]
        seconds = {row["second"]: row for row in business.get("warmup_seconds", []) + business["seconds"]}
        for row in result["samples"]:
            second = (row["client"]["startNs"] - start_ns) // 1_000_000_000
            row["business_second"] = seconds.get(second)
        result["timeline"] = {"run_id": business["run_id"], "round": folder.name, "steady_start_ns": start_ns,
                              "full_rate_start_second": timeline.get("full_rate_start_second")}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("round", type=Path)
    parser.add_argument("--timeline", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    timeline = json.loads(args.timeline.read_bytes()) if args.timeline else None
    try:
        result = read(args.round, timeline)
    except ValueError as error:
        parser.error(str(error))
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
