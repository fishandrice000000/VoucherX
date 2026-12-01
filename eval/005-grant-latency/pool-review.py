#!/usr/bin/env python3
"""核对 005-2 的连接计数，并与业务慢窗和数据库会话对齐。"""

import argparse
from collections import Counter
from datetime import datetime
from decimal import Decimal
import json
from math import ceil
from pathlib import Path
import re


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def verify(lease, report):
    clock_delta = lease["steadyStartNs"] - int(Decimal(report["start_at_epoch"]) * 10**9)
    assert abs(clock_delta) <= 5_000_000, f"连接时间轴偏移 {clock_delta} ns"
    assert lease["borrowed"] == lease["returned"] + lease["active"], "借还数不守恒"
    ordinary, redemption = [], []
    returned, held, completed = 0, 0, 0
    for second, stages in lease["seconds"].items():
        ordinary.append(sum(row["heldNs"] for stage, row in stages.items() if stage != "REDEMPTION"))
        redemption.append(stages.get("REDEMPTION", {}).get("heldNs", 0))
        for stage, row in stages.items():
            assert sum(row["histogram"]) == row["returned"], (second, stage, "归还分布")
            assert row["commitNs"] + row["stockNs"] <= row["heldNs"], (second, stage, "JDBC 时长")
            returned += row["returned"]
            held += row["heldNs"]
            completed += row["completedHoldNs"]
    assert returned + lease["preAnchorReturns"] == lease["returned"], "逐秒归还数与整轮不同"
    assert held == completed if not lease["active"] else held >= completed, "分秒持有时长与归还合计不同"
    ordinary_capacity = report.get("ordinary_pool", 32)
    redemption_capacity = report.get("redemption_pool", 4)
    assert max(ordinary) <= ordinary_capacity * 1_000_000_000, "普通池连接占用超过池上限"
    assert max(redemption) <= redemption_capacity * 1_000_000_000, "核销池连接占用超过池上限"
    return {
        "clock_delta_ns": clock_delta,
        "ordinary_peak_connection_ms": max(ordinary) / 1e6,
        "redemption_peak_connection_ms": max(redemption) / 1e6,
        "borrowed": lease["borrowed"],
        "returned": lease["returned"],
        "active": lease["active"],
        "borrow_failures": lease["borrowFailures"],
    }


def score_probe(folder, report):
    """将连接探针计量结果写入同一轮稳态回执。"""
    try:
        report["pool_lease_validation"] = verify(read(folder / "pool-leases.json"), report)
    except (AssertionError, OSError, KeyError, TypeError, ValueError) as error:
        report["invalid"] = sorted(set(report["invalid"]) | {"pool_leases"})
        report["pool_lease_validation_error"] = str(error)


def distribution(histogram, bins, quantile):
    if not sum(histogram):
        return None
    threshold = sum(histogram) * quantile
    seen = 0
    for count, upper in zip(histogram, [*bins, "overflow"]):
        seen += count
        if seen >= threshold:
            return upper
    raise ValueError("持有分布没有覆盖归还记录")


def aggregate(lease, start, end):
    stages = {}
    for index in range(start, end):
        for stage, row in lease["seconds"].get(str(index), {}).items():
            entry = stages.setdefault(stage, (Counter(), [0] * len(row["histogram"])))
            entry[0].update({key: value for key, value in row.items() if key != "histogram"})
            for pos, count in enumerate(row["histogram"]):
                entry[1][pos] += count
    result = {}
    for stage, (stats, histogram) in sorted(stages.items()):
        result[stage] = {
            **{key: stats[key] for key in ("borrowed", "returned")},
            **{key[:-2] + "Ms": value / 1e6 for key, value in stats.items() if key.endswith("Ns")},
            "return_hold_p50_bin_ms": distribution(histogram, lease["holdBucketsMs"], .5),
            "return_hold_p95_bin_ms": distribution(histogram, lease["holdBucketsMs"], .95),
            "return_hold_p99_bin_ms": distribution(histogram, lease["holdBucketsMs"], .99),
            "average_occupied": stats["heldNs"] / 1e9 / (end - start),
        }
    ordinary = sum(value.get("heldMs", 0) for stage, value in result.items() if stage != "REDEMPTION")
    return {"start": start, "end": end, "ordinary_held_ms": ordinary,
            "unknown_pct": 100 * result.get("UNKNOWN", {}).get("heldMs", 0) / ordinary if ordinary else None,
            "stages": result}


def delta(reference, slow):
    return {stage: {key: slow["stages"].get(stage, {}).get(key, 0) - reference["stages"].get(stage, {}).get(key, 0)
                    for key in ("borrowed", "returned", "heldMs", "commitMs", "stockMs", "waitMs")}
            for stage in sorted(reference["stages"].keys() | slow["stages"].keys())}


def windows(seconds):
    active = [row["second"] for row in seconds if row["slow"] > 0]
    groups = []
    for second in active:
        if not groups or second - groups[-1][-1] > 1:
            groups.append([])
        groups[-1].append(second)
    primary = sorted(groups, key=lambda group: -sum(seconds[i]["slow"] for i in group))
    quiet = [row for row in seconds if not row["slow"] and
             row.get("pools", {}).get("ordinary", {}).get("pending_peak") == 0]
    if not quiet:
        return
    levels = sorted(row["pending_at_start"] for row in quiet)
    ceiling = levels[ceil(.75 * len(levels)) - 1]
    eligible = {row["second"] for row in quiet if row["pending_at_start"] <= ceiling}
    for group in primary[:3]:
        start, end = group[0], group[-1] + 1
        width = end - start
        candidates = [offset for offset in range(len(seconds) - width + 1) if
                      all(index in eligible for index in range(offset, offset + width))]
        if candidates:
            ref = min(candidates, key=lambda offset: (max(start - offset - width, offset - end), offset))
            yield start, end, ref, ref + width


def long_samples(lease, db, log, start, end):
    anchor = lease["steadyStartNs"]
    t0, t1 = anchor + start * 10**9, anchor + end * 10**9
    samples = sorted((row for group in lease["tails"].values() for row in group
                      if row["acquiredNs"] < t1 and row["returnedNs"] > t0),
                     key=lambda row: row["returnedNs"] - row["acquiredNs"], reverse=True)[:20]
    matched = {}
    if samples:
        numbers = {row["lease"] for row in samples}
        with log.open() as lines:
            for line_number, line in enumerate(lines, 1):
                if 'event="long_pool_lease"' not in line:
                    continue
                number = re.search(r'lease="(\d+)"', line)
                if number and int(number[1]) in numbers:
                    trace = re.search(r'trace_id=([0-9a-f]{32})', line)
                    matched[int(number[1])] = {"app_log_line": line_number, "trace_id": trace[1] if trace else None}
    for row in samples:
        row.update(matched.get(row["lease"], {}))
        row["mysql_lock_samples"] = [
            {"sample_start_ns": sample["started_ns"], "sample_end_ns": sample["observed_ns"], **edge}
            for sample in db if sample["started_ns"] < row["returnedNs"] and sample["observed_ns"] > row["acquiredNs"]
            for edge in sample.get("mysql_detail", []) if edge["type"] == "lock" and
            row["session"] in (edge["waiting_session"], edge["blocking_session"])
        ]
    return samples


def jvm_pauses(path, start_ns, end_ns):
    overlaps = []
    pattern = re.compile(r'^\[([^]]+)] .*Total:\s+(\d+) ns')
    for line in path.read_text().splitlines():
        match = pattern.search(line)
        if not match:
            continue
        end = round(datetime.fromisoformat(match[1]).timestamp() * 1e9)
        begin = end - int(match[2])
        if begin < end_ns and end > start_ns:
            overlaps.append({"start_ns": begin, "end_ns": end, "duration_ms": int(match[2]) / 1e6})
    return sorted(overlaps, key=lambda item: -item["duration_ms"])[:10]


def mysql_wait_delta(samples, start, end):
    previous = next((row for row in reversed(samples) if row["observed_ns"] <= start
                     and "mysql_detail" in row), None)
    last = next((row for row in reversed(samples) if row["observed_ns"] <= end
                 and "mysql_detail" in row), None)
    if previous is None or last is None or previous == last:
        return None
    left, right = ({x["event"]: x for x in row["mysql_detail"] if x["type"] == "wait_counter"}
                   for row in (previous, last))
    return {"start_sample_ns": previous["observed_ns"], "end_sample_ns": last["observed_ns"],
            "events": {key: {"count": value["count"] - left.get(key, {}).get("count", 0),
                             "time_ms": (value["time_ps"] - left.get(key, {}).get("time_ps", 0)) / 1e9}
                       for key, value in right.items()}}


def review(report, timeline, folder):
    lease = read(folder / "pool-leases.json")
    validation = verify(lease, report)
    seconds = timeline["seconds"]
    db = rows(folder / "mysql-waits.jsonl")
    windows_out = []
    for start, end, ref_start, ref_end in windows(seconds):
        reference = aggregate(lease, ref_start, ref_end)
        slow = aggregate(lease, start, end)
        t0 = lease["steadyStartNs"] + start * 10**9
        t1 = lease["steadyStartNs"] + end * 10**9
        windows_out.append({
            "slow": slow, "reference": reference, "delta": delta(reference, slow),
            "tail_claims": sum(seconds[index]["slow"] for index in range(start, end)),
            "preceding": aggregate(lease, start - min(3, end - start), start),
            "draining": aggregate(lease, end, end + min(3, end - start)),
            "samples": long_samples(lease, db, folder / "app.log", start, end),
            "jvm_pauses": jvm_pauses(folder / "jvm-pauses.log", t0 - 10**9, t1),
            "mysql_waits": mysql_wait_delta(db, t0, t1),
        })
    return {"round": report["round"], "validation": validation, "whole_steady": aggregate(lease, 0, report["duration"]),
            "windows": windows_out,
            "db_samples": {"count": len(db), "missing_details": sum("mysql_detail" not in row for row in db)}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--timeline", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    report = read(args.report / "steady-summary.json")["rounds"][0]
    folder = args.report / report["round"]
    if args.timeline:
        result = review(report, read(args.timeline)["rounds"][0], folder)
    else:
        result = verify(read(folder / "pool-leases.json"), report)
    output = json.dumps(result, ensure_ascii=False, indent=2)
    if args.out:
        args.out.write_text(output + "\n")
    else:
        print(output)


if __name__ == "__main__":
    main()
