#!/usr/bin/env python3
"""将全量业务确认、线程占用和已连接的 trace 对齐到稳态秒。"""

import argparse
from bisect import bisect_left
from collections import defaultdict
from decimal import Decimal
import json
from pathlib import Path
from statistics import mean, median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/eval"))
from evidence import accepted_ids, confirmation_pairs, epoch_seconds, events, percentile, write_json


def read(path):
    return json.loads(path.read_bytes())


def json_lines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def window(diagnostic, t0, duration, first=0):
    complete = []
    for row in diagnostic:
        data = row["data"] or {}
        if row["status"] == 200 and data.get("ready") and len(data["queues"]) == 8:
            complete.append(data)
    for left, right in zip(complete, complete[1:]):
        elapsed = right["localAtMs"] - left["localAtMs"]
        if elapsed <= 0:
            continue
        second = int((right["localAtMs"] - t0) // 1000)
        if first <= second < duration:
            full_ms = (right["activity"]["fullNanos"] - left["activity"]["fullNanos"]) / 1_000_000
            yield second, left, right, elapsed, full_ms


def join_resource_samples(folder, seconds, start_ms, first=0):
    def point(at_ms):
        index = (at_ms - start_ms) // 1000 - first
        return seconds[index] if 0 <= index < len(seconds) else None

    cpu = json_lines(folder / "cpu.jsonl")
    affinity = folder / "cpu-affinity.json"
    service_cores = ["cpu4", "cpu5", "cpu6", "cpu7"]
    if affinity.is_file():
        from experiment import parse_cpu_list
        service_cores = [f"cpu{index}" for index in sorted(parse_cpu_list(read(affinity)["service"], "service"))]
    for left, right in zip(cpu, cpu[1:]):
        if (row := point(right["wall_ns"] // 1_000_000)) is None:
            continue
        busy = []
        for core in service_cores:
            total, idle, io, steal = (b - a for a, b in zip(left["cores"][core], right["cores"][core]))
            if total > 0:
                busy.append((total - idle - io - steal) * 100 / total)
        if len(busy) == len(service_cores):
            row["service_cpu_pct"] = mean(busy)
    mysql = [r for r in json_lines(folder / "mysql-waits.jsonl") if "data" in r]
    for left, right in zip(mysql, mysql[1:]):
        if (row := point(right["observed_ns"] // 1_000_000)) is not None:
            status = right["data"]
            row["locks"] = {
                "stock_bucket_wait_edges": status["stock_bucket_wait_edges"],
                "current": status["innodb_row_lock_current_waits"],
                "waits_delta": status["innodb_row_lock_waits"] - left["data"]["innodb_row_lock_waits"],
                "time_delta_ms": status["innodb_row_lock_time"] - left["data"]["innodb_row_lock_time"],
            }


def trace_stats(rows):
    durations = [r["publish_to_process_ms"] for r in rows]
    return {
        "count": len(rows),
        "publish_to_process_median_ms": median(durations) if durations else None,
        "publish_to_process_p99_ms": percentile(durations),
        "publish_to_process_mean_ms": mean(durations) if durations else None,
        "mean_terminal_ms": mean(r["terminal_ms"] for r in rows) if rows else None,
        "publish_to_process_longest_count": sum(
            r["publish_to_process_ms"] >= max(r["to_publish_end_ms"], r["process_to_terminal_ms"]) for r in rows
        ),
    }


def analyze(report, row, warmup, all_traces, include_warmup=False):
    folder = report / row["round"]
    start = Decimal(row["start_at_epoch"])
    duration = row["duration"]
    start_ms = int(start * 1000)
    responses = read(folder / "responses.json")
    sent = {r["request_id"] for r in responses if r["kind"] == "claim" and r["sent"]
            and warmup <= r["start_s"] < warmup + duration}
    snapshot = read(folder / "database.json")
    cohort = accepted_ids(snapshot, sent)
    records = list(events(folder / "app.log"))
    pairs = confirmation_pairs(records, cohort)
    if pairs["p99_ms"] != row["terminal_p99_ms"]:
        raise ValueError(f"复算终态 P99 与稳态报告不一致 {row['round']}")
    accepted, terminal, ack = {}, {}, {}
    for event in records:
        key = event.get("claim_request_id")
        if event["event"] == "claim_acceptance_confirmed" and event.get("first_acceptance") == "true":
            accepted.setdefault(key, epoch_seconds(event["confirmed_at"]))
        elif event["event"] == "claim_terminal_confirmed" and event.get("first_completion") == "true":
            terminal.setdefault(key, epoch_seconds(event["confirmed_at"]))
        elif event["event"] == "claim_message_ack":
            ack.setdefault(key, epoch_seconds(event["line_time"]))
    tail_count = (len(cohort) + 99) // 100
    tail = set(sorted(pairs["paired_ms"], key=lambda key: (-pairs["paired_ms"][key], key))[:tail_count])
    starts, ends = sorted(accepted.values()), sorted(terminal.values())
    first = -warmup if include_warmup else 0
    seconds = [{"second": i, "accepted": bisect_left(starts, start + i + 1) - bisect_left(starts, start + i),
                "terminal": bisect_left(ends, start + i + 1) - bisect_left(ends, start + i),
                "pending_at_start": bisect_left(starts, start + i) - bisect_left(ends, start + i),
                "slow": 0, "interval_ms": 0, "full_ms": 0, "observed": 0, "local_cache_peak": 0,
                "active_peak": 0, "permits_peak": 0}
               for i in range(first, duration)]
    seconds_by_id = {key: int((accepted[key] - start) // 1) for key in pairs["paired_ms"]}
    for key in tail:
        index = seconds_by_id[key]
        if 0 <= index < duration:
            seconds[index - first]["slow"] += 1
    diagnostics = json_lines(folder / "grant-diagnostics.jsonl")
    for index, previous, data, elapsed, full_ms in window(diagnostics, start_ms, duration, first):
        point = seconds[index - first]
        point["interval_ms"] += elapsed
        point["full_ms"] += full_ms
        point["observed"] += 1
        cached = sum(q["cached"] for q in data["queues"])
        point["local_cache_peak"] = max(point["local_cache_peak"], cached)
        estimated_waiting = max(0, cached - sum(q["callbacks"] for q in data["queues"]))
        point["estimated_waiting_peak"] = max(point.get("estimated_waiting_peak", 0), estimated_waiting)
        point["active_peak"] = max(point["active_peak"], data["activity"]["callbacks"])
        point["permits_peak"] = max(point["permits_peak"], data["activity"]["permits"])
        if len(broker := data.get("brokerQueues", [])) == len(data["queues"]):
            point["broker_not_pulled"] = sum(max(0, q["maxOffset"] - q["brokerPullOffset"]) for q in broker)
        for name, pool in data["pools"].items():
            fields = point.setdefault("pools", {}).setdefault(name, defaultdict(int))
            for key in ("active", "pending"):
                fields[key + "_peak"] = max(fields[key + "_peak"], pool.get(key, 0))
            for key in ("acquireCount", "acquireNanos", "timeouts"):
                if key in pool and key in previous["pools"][name]:
                    fields[key] += pool[key] - previous["pools"][name][key]
    join_resource_samples(folder, seconds, start_ms, first)
    traces = [r for r in all_traces if r["run_id"] == report.parent.name and
              r["round"] == row["round"] and r["request_id"] in cohort]
    slow = [r for r in traces if r["request_id"] in tail]
    slow_seconds = {seconds_by_id[r["request_id"]] for r in slow}
    ordinary = [r for r in traces if r["request_id"] not in tail and seconds_by_id[r["request_id"]] in slow_seconds]
    ack_delay = [float((ack[key] - terminal[key]) * 1000) for key in tail & ack.keys() & terminal.keys()
                 if ack[key] >= terminal[key]]
    return {
        "run_id": report.parent.name, "steady_start_ns": int(start * 1_000_000_000),
        "round": row["round"], "terminal_p99_ms": pairs["p99_ms"], "pairs": len(pairs["paired_ms"]),
        "tail_count": len(tail), "pending_at_steady_start": seconds[-first]["pending_at_start"],
        "tail_terminal_to_ack_p99_ms": percentile(ack_delay),
        "all_traces": trace_stats(traces), "slow_traces": trace_stats(slow), "same_second_traces": trace_stats(ordinary),
        "slow_samples": sorted(slow, key=lambda r: r["terminal_ms"], reverse=True)[:5],
        "seconds": seconds[-first:],
        **({"warmup_seconds": seconds[:-first] if first < 0 else []} if include_warmup else {}),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--trace-pairs", type=Path)
    parser.add_argument("--include-warmup", action="store_true")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    folder = args.report.resolve()
    measurement = read(folder.parent / "measurement.json")
    warmup = measurement["warmup_seconds"]
    traces = read(args.trace_pairs) if args.trace_pairs else []
    report = read(folder / "steady-summary.json")
    rows = [analyze(folder, row, warmup, traces, args.include_warmup) for row in report["rounds"]]
    output = {"rounds": rows}
    if args.include_warmup:
        ramp = measurement.get("half_claim_rate_seconds", 0)
        output["full_rate_start_second"] = ramp - warmup
    write_json(args.out, output)


if __name__ == "__main__":
    main()
