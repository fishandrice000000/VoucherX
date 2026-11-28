#!/usr/bin/env python3
"""用归档原始记录复算评测，保留旧报告和原始证据。"""

import argparse
from decimal import Decimal
import json
from pathlib import Path

from evidence import (accepted_ids, activity_rejections, confirmation_pairs, epoch_seconds, events, grant_window,
                      inspect_receipts, unresolved_claims)
from run import summarize_pairs


def read(path):
    return json.loads(path.read_text())


def recount_round(work):
    old = read(work / "summary.json")
    plan = read(work / "plan.json")
    replies = read(work / "responses.json")
    snapshot = read(work / "database.json")
    rechecks_path = work / "unknown-rechecks.json"
    rechecks = read(rechecks_path) if rechecks_path.is_file() else []
    records = list(events(work / "app.log"))
    ids = {row["request_id"] for row in plan["rows"] if row["kind"] == "claim"}
    pairs = confirmation_pairs(records, accepted_ids(snapshot, ids))
    end = epoch_seconds(old["window_end_at"])
    start_time = old.get("window_start_at")
    start = epoch_seconds(start_time) if start_time else end - Decimal(str(plan["seconds"]))
    grants = grant_window(snapshot, ids, records, start, end, unresolved_claims(replies))
    return {**old, "grant_window_start_epoch": str(start), "grant_window_end_epoch": str(end),
            "window_boundary_source": "explicit_plan_utc" if start_time else "archived_end_minus_duration",
            "historical_confirmed_new_vouchers": old["confirmed_new_vouchers"],
            "confirmed_new_vouchers": len(grants["confirmed_in_window"]),
            "actual_grants_per_second": grants["actual_grants_per_second"],
            "possible_grants_per_second": grants["possible_grants_per_second"],
            "grant_window": grants, "business_violations": inspect_receipts([*replies, *rechecks], snapshot),
            "activity_rejections": activity_rejections(replies, records), "confirmation_pairs": pairs,
            "terminal_p99_ms": pairs["p99_ms"], "paired_terminals": len(pairs["paired_ms"]),
            "missing_acceptance": len(pairs["missing_acceptance"]),
            "missing_terminal": len(pairs["missing_terminal"]), "missing_both": len(pairs["missing_both"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    original = read(args.archive / "summary.json")
    rounds = {work.name: recount_round(work) for work in sorted(args.archive.iterdir())
              if work.is_dir() and (work / "plan.json").is_file() and (work / "summary.json").is_file()}
    groups = {key: [(rounds[group["a"]], rounds[group["b"]]) for group in pairs]
              for key, pairs in original["comparisons"].items()}
    thresholds = original["thresholds"]
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("x") as output:
        json.dump({**summarize_pairs(groups, thresholds), "thresholds": thresholds,
                   "baseline": [rounds[x["label"]] for x in original["baseline"]], "rounds": rounds},
                  output, ensure_ascii=False, indent=2, allow_nan=False)
        output.write("\n")


if __name__ == "__main__":
    main()
