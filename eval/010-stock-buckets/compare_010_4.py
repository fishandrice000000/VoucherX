"""复算 010-4 的 32 桶试次、当天 64 桶和 010-1 历史参照。"""

import argparse
from pathlib import Path
from statistics import mean, median

from compare_010_3 import latency_evidence, stock_digests
from evidence_010 import archive, read, trial_result


def evaluate_trial(raw, folder, row, count):
    work = folder / "report" / row["directory"] / "report" / row["template"]
    trial = trial_result(work, count)
    summary = read(work / "steady-summary.json")
    return trial | latency_evidence(work, trial, summary) | {
        "source": str(work.relative_to(raw)), "stock_digest": stock_digests(work),
        "service_cpu_s_per_1000_grants": summary["service_cpu_s_per_1000_grants"],
    }


def summarize(trials):
    """保留观察值，以同组计量有效且未标记的试次估算标记轮 P99。"""
    values = [t["peak_p99_ms"] for t in trials]
    donors = [t for t in trials if not t["tail"]["qualifying_windows"]]
    adjusted = mean(t["peak_p99_ms"] for t in donors) if donors else None
    return {
        "count": len(values), "observed_mean_ms": mean(values), "observed_median_ms": median(values),
        "observed_range_ms": [min(values), max(values)], "adjusted_mean_ms": adjusted,
        "donors": [t["source"] for t in donors],
        "adjusted_trials_ms": [t["peak_p99_ms"] if t in donors else adjusted for t in trials],
        "trials": trials,
    }


def compare(raw):
    history, extra = [], []
    for path in sorted((raw / "010-1").glob("pair-*-attempt-*/execution.json")):
        receipt = read(path)
        for row in receipt["trials"]:
            if row["template"] == "buckets-64" and not row["invalid"] and row["exit_status"] == 0:
                group = history if receipt["status"] == "completed" else extra
                group.append(evaluate_trial(raw, path.parent, row, 64))
    if len(history) != 3 or len(extra) != 1:
        raise ValueError("010-1 的 64 桶归档应包含三个配对轮和一个单边轮")
    batch = raw / "010-4"
    progress = read(batch / "progress.json")
    if (progress["stop_reason"] or not progress["passed_64"] or progress["valid_32"] != 5
            or int((batch / "exit.status").read_text()) != 0):
        raise ValueError("010-4 正式试次尚未完整")
    current = {32: [], 64: []}
    for attempt in progress["attempts"]:
        row, count = attempt["trial"], attempt["buckets"]
        if not row["invalid"]:
            measured = evaluate_trial(raw, batch / attempt["directory"], row, count)
            current[count].append(measured)
    experiment = summarize(current[32])
    references = {"010-1": summarize(history), "010-1-with-unpaired": summarize(history + extra)}
    for reference in references.values():
        for label in ("observed", "adjusted"):
            observed = experiment[f"{label}_mean_ms"]
            baseline = reference[f"{label}_mean_ms"]
            delta = observed - baseline if observed is not None and baseline is not None else None
            reference[f"{label}_difference_ms"] = delta
            reference[f"{label}_difference_pct"] = 100 * delta / baseline if delta is not None and baseline else None
    return {"buckets_32": experiment, "historical_references": references,
            "current_64": current[64], "progress": progress}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path, help="含 010-1 和 010-4 的原始归档")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    archive["save"](args.out, compare(args.raw))
