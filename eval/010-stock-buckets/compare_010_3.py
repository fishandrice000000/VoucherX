"""离线复算 010 的五对历史试次和五轮独立 192 桶试次。"""

import argparse
from bisect import bisect_right
from pathlib import Path
from statistics import mean, median

from evidence_010 import archive, commit_clusters, read, trial_result
from evidence import KEY_VALUE, epoch_seconds, percentile

SECOND_NS = 1_000_000_000


def sources(raw):
    """配对只取完整回执，独立试次按计量有效性纳入，保留有效的业务失败。"""
    for batch in ("010-1", "010-2"):
        for path in sorted((raw / batch).glob("pair-*-attempt-*/execution.json")):
            receipt = read(path)
            if receipt["status"] == "completed":
                for count, row in zip(receipt["order"], receipt["trials"], strict=True):
                    if row["invalid"] or row["exit_status"] != 0:
                        raise ValueError(f"{path} 完整配对含无效试次")
                    yield count, receipt["pair"], path.parent / "report" / row["directory"] / "report" / row["template"]
    report = raw / "010-3/standalone/report"
    batch = read(report / "batch-summary.json")
    if batch["status"] != "completed" or batch["valid_count"] != 5:
        raise ValueError("010-3 缺少五轮计量有效的回执")
    for row in batch["attempts"]:
        if row["exit_status"] == 0 and not row["invalid"]:
            yield 192, row["attempt"], report / row["directory"] / "report" / row["template"]


def peak_receipts(work, ids):
    """按申请号读取两次业务确认的首条记录，以纳秒复核每一笔高峰耗时。"""
    accepted, terminal = {}, {}
    with (work / "app.log").open() as stream:
        for line in stream:
            if 'event="claim_acceptance_confirmed"' in line and 'first_acceptance="true"' in line:
                times = accepted
            elif 'event="claim_terminal_confirmed"' in line and 'first_completion="true"' in line:
                times = terminal
            else:
                continue
            event = dict(KEY_VALUE.findall(line))
            key = event["claim_request_id"]
            if key in ids and key not in times:
                times[key] = int(epoch_seconds(event["confirmed_at"]) * SECOND_NS)
    if ids != accepted.keys() or ids != terminal.keys():
        raise ValueError(f"{work} 高峰申请缺少首次确认")
    return {key: (terminal[key] - accepted[key]) / 1e6 for key in ids}, terminal


def slow_commits(leases, start_ns, end_ns, anchor_ns):
    return [
        {"start_ns": left, "start_s": (left - anchor_ns) / SECOND_NS, "end_s": (right - anchor_ns) / SECOND_NS,
         "sessions": sorted({row[2] for row in intervals}),
         "longest_ms": max((b - a) / 1e6 for a, b, *_ in intervals)}
        for left, right, intervals in commit_clusters(leases["tails"], start_ns, end_ns)
    ]


def tail_windows(peaks, durations, seconds, cutoff, leases, origin):
    """滑动检查峰内所有连续三秒。并列的最大窗口取最早一个，异常判定检查所有达标窗口。"""
    windows = []
    total = 0
    for peak in peaks:
        start, end = peak["start_seconds"], peak["end_seconds"]
        above = [sum(durations[key] > cutoff for key in seconds[sec]) for sec in range(start, end)]
        total += sum(above)
        for offset in range(len(above) - 2):
            windows.append({"peak": peak["name"], "offset_s": offset, "start_s": start + offset,
                            "above": sum(above[offset:offset + 3])})
    largest = max(windows, key=lambda window: window["above"])
    flagged = []
    for window in windows:
        enough = total > 0 and 10 * window["above"] >= 9 * total
        if window is largest or enough:
            start_ns = origin + window["start_s"] * SECOND_NS
            peak_ns = start_ns - window["offset_s"] * SECOND_NS
            window["commits"] = slow_commits(leases, start_ns, start_ns + 3 * SECOND_NS, peak_ns)
            if enough and window["commits"]:
                flagged.append(window)
    return {"above": total, "largest_window": largest, "qualifying_windows": flagged}


def latency_evidence(work, trial, summary):
    claims = [r for r in read(work / "responses.json") if r["sent"] and r["kind"] == "claim"]
    first = {}
    for row in claims:
        key = row["request_id"]
        first[key] = min(first.get(key, row["start_s"]), row["start_s"])
    seconds = {sec: [] for p in trial["peaks"] for sec in range(p["start_seconds"], p["end_seconds"])}
    pairs = read(work / "confirmation-pairs.json")["paired_ms"]
    for key, start in first.items():
        if int(start) in seconds and key in pairs:
            seconds[int(start)].append(key)
    ids = {key for bucket in seconds.values() for key in bucket}
    durations, terminals = peak_receipts(work, ids)
    last_ns = max(terminals.values())
    if (len(ids) != trial["peak_accepted"] or any(ms != pairs[key] for key, ms in durations.items())
            or percentile(durations.values()) != trial["peak_p99_ms"]):
        raise ValueError(f"{work} 首次业务确认与归档的高峰计量不符")
    leases = read(work / "pool-leases.json")
    origin = leases["steadyStartNs"] - summary["measurement"]["warmup_seconds"] * SECOND_NS
    tail = tail_windows(trial["peaks"], durations, seconds, trial["peak_p99_ms"], leases, origin)
    recovery = trial["recoveries"][-1]
    start_ns = origin + recovery["start_seconds"] * SECOND_NS
    end_ns = origin + recovery["end_seconds"] * SECOND_NS
    pauses = [c for c in slow_commits(leases, start_ns, end_ns, start_ns) if c["longest_ms"] >= 200]
    if pauses:
        sent_ns = sorted(int(epoch_seconds(row["sent_at"]) * SECOND_NS) for row in claims)
        for event in pauses:
            event["claims_sent"] = bisect_right(sent_ns, event["start_ns"])
            event["after_last_peak_terminal_s"] = (event["start_ns"] - last_ns) / SECOND_NS
            earlier = [durations[key] for key, at in terminals.items() if at < event["start_ns"]]
            event["peak_terminals_at_or_after_start"] = len(terminals) - len(earlier)
            event["above_p99_at_or_after_start"] = tail["above"] - sum(ms > trial["peak_p99_ms"] for ms in earlier)
            event["p99_before_event_ms"] = percentile(earlier)
    return {"p50_ms": percentile(durations.values(), 0.50), "p95_ms": percentile(durations.values(), 0.95),
            "tail": tail, "last_peak_terminal_ns": last_ns, "third_recovery_pauses": pauses}


def stock_digests(work):
    counters = read(work / "database-counters.json")
    before, after = counters["before"], counters["after"]
    decrement, = [k for k in after if k.startswith("UPDATE `stock_bucket`") and "`remaining_quantity` -" in k]
    calls, _, affected, timer_ps = [b - a for a, b in zip(before.get(decrement, [0] * 4), after[decrement], strict=True)]
    batch, = [v for k, v in before.items() if k.startswith("INSERT INTO `stock_bucket`") and "/* , ... */" in k]
    restore, = [v for k, v in before.items() if k.startswith("SELECT COUNT ( * ) AS BUCKETS")]
    candidates = sum(v[0] - before.get(k, [0])[0] for k, v in after.items()
                     if k.startswith("SELECT `bucket_no` FROM `stock_bucket`") and "`remaining_quantity` >" in k)
    return {"decrement_calls": calls, "decrement_affected": affected, "decrement_ms": timer_ps / 1e9,
            "fixture_inserts": batch[0], "fixture_insert_ms": batch[3] / 1e9, "restore_examined": restore[1],
            "positive_bucket_queries": candidates}


def compare(raw):
    groups = {count: [] for count in (64, 128, 192)}
    for count, number, work in sources(raw):
        trial = trial_result(work, count)
        summary = read(work / "steady-summary.json")
        trial.update(latency_evidence(work, trial, summary))
        trial.update(number=number, source=str(work.relative_to(raw)), stock_digest=stock_digests(work),
                     service_cpu_s_per_1000_grants=summary["service_cpu_s_per_1000_grants"])
        groups[count].append(trial)
    result = {}
    for count, trials in groups.items():
        if len(trials) != 5 or len({row["number"] for row in trials}) != 5:
            raise ValueError(f"{count} 桶未凑齐五个独立试次")
        donors = [t for t in trials if not t["tail"]["qualifying_windows"]]
        adjusted = mean(t["peak_p99_ms"] for t in donors) if donors else None
        for trial in trials:
            trial["adjusted_p99_ms"] = adjusted if trial["tail"]["qualifying_windows"] else trial["peak_p99_ms"]
        observed = [t["peak_p99_ms"] for t in trials]
        result[count] = {"observed_mean_ms": mean(observed), "observed_median_ms": median(observed),
                         "adjusted_mean_ms": adjusted, "donor_trials": [t["number"] for t in donors], "trials": trials}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path, help="含 010-1、010-2、010-3 的归档目录")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    archive["save"](args.out, compare(args.raw))
