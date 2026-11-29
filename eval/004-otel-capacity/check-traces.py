#!/usr/bin/env python3
"""复核每轮 Collector 计数，并对业务原号抽样验证链路。"""

import argparse
from decimal import Decimal
import json
from pathlib import Path
from random import Random
import re
from runpy import run_path

otel = run_path(str(Path(__file__).resolve().parents[1] / "002-otel-impact/check-traces.py"))
CLAIM_ROUTE, REDEEM_ROUTE = (otel[key] for key in ("CLAIM_ROUTE", "REDEEM_ROUTE"))
contains_sql = otel["contains_sql"]
AGENT_QUEUE_DROP = re.compile(r"BatchSpanProcessor dropped (\d+) span\(s\).*because the queue is full", re.I)
COLLECTOR_CPU = re.compile(r"^otelcol_process_cpu_seconds_total(?:\{[^}]*\})? (\S+)", re.M)


def check_round(report, steady, warmup):
    name = steady["round"]
    work = report / name
    collector = report / "collector" / name
    claims, redemptions = set(), set()
    for row in json.loads((work / "responses.json").read_text()):
        if row["sent"] and warmup <= row["start_s"] < warmup + steady["duration"]:
            if row["kind"] == "claim" and row["status"] in (200, 202):
                claims.add(row["request_id"])
            if row["kind"] == "redeem" and row["status"] == 200:
                redemptions.add(row["request_no"])
    sample = set(Random(20261129).sample(sorted(claims), min(1024, len(claims))))
    acceptance, completion, redeemed, errors = otel["business_logs"](work / "app.log", sample, redemptions)
    trace_ids = {item["trace_id"] for group in (acceptance, completion, redeemed) for item in group.values()}
    start_ns, end_ns = (int(Decimal(steady[key]) * 10**9) for key in ("start_at_epoch", "end_at_epoch"))
    spans, kinds, scopes, http = otel["read_spans"](collector / "traces.jsonl.gz", trace_ids, start_ns, end_ns)
    full_claim, full_redemption, sampled_claim, sampled_redemption = 0, 0, 0, 0
    claim_example, redemption_example = None, None
    for key, first in sorted(acceptance.items()):
        ingress = spans[first["trace_id"]]
        if not any(s["name"] == CLAIM_ROUTE and s["span_id"] == first["span_id"] for s in ingress):
            continue
        sampled_claim += 1
        if key not in completion:
            continue
        last = completion[key]
        grant = spans[last["trace_id"]]
        if (contains_sql(ingress, "claim_request", "insert")
                and any(s["kind"] == 4 and s["name"].endswith(" publish") for s in ingress + grant)
                and any(s["kind"] == 5 and s["span_id"] == last["span_id"] for s in grant)
                and contains_sql(grant, "user_coupon", "insert")):
            full_claim += 1
            if claim_example is None:
                claim_example = {"request_id": key, "accepted": first, "confirmed": last,
                                 "spans_by_trace": {first["trace_id"]: ingress, last["trace_id"]: grant}}
    for key, event in sorted(redeemed.items()):
        trace = spans[event["trace_id"]]
        if not any(s["name"] == REDEEM_ROUTE and s["span_id"] == event["span_id"] for s in trace):
            continue
        sampled_redemption += 1
        if contains_sql(trace, "coupon_redemption", "insert"):
            full_redemption += 1
            if redemption_example is None:
                redemption_example = {"request_no": key, **event, "spans": trace}

    dropped = {}
    with (work / "app.log").open() as log:
        for line_number, line in enumerate(log, 1):
            if match := AGENT_QUEUE_DROP.search(line):
                dropped[line_number] = int(match[1])

    metrics = collector / "after.prom"
    collector_cpu = COLLECTOR_CPU.search(metrics.read_text())
    counts = otel["counters"](metrics)
    span_count = sum(kinds.values())
    exported = (counts["otelcol_receiver_accepted_spans"] == counts["otelcol_exporter_sent_spans"] == span_count
                and not counts["otelcol_receiver_refused_spans"] and not counts["otelcol_exporter_send_failed_spans"])
    return {
        "round": name, "otel": steady["otel"], "collector_counts": counts,
        "collector_cpu_seconds": float(collector_cpu[1]) if collector_cpu else None,
        "span_count": span_count, "span_kinds": kinds, "span_scopes": scopes, "steady_http_spans": http,
        "collector_counters_match_file": exported, "agent_export_error_log_lines": errors,
        "agent_queue_drop_log_count": len(dropped), "agent_queue_dropped_spans_reported": sum(dropped.values()),
        "agent_queue_first_drop_log_line": next(iter(dropped), None),
        "accepted_http_claims": len(claims), "claims_checked": len(sample),
        "checked_claims_with_http_span": sampled_claim, "checked_claims_with_full_trace": full_claim,
        "successful_http_redemptions": len(redemptions), "redemptions_with_http_span": sampled_redemption,
        "redemptions_with_full_trace": full_redemption,
        "claim_sample": claim_example, "redemption_sample": redemption_example,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    measurement = json.loads((args.report.parent / "measurement.json").read_text())
    rows = json.loads((args.report / "steady-summary.json").read_text())["rounds"]
    with args.out.open("x") as output:
        results = []
        for row in rows:
            results.append(check_round(args.report, row, measurement["warmup_seconds"]))
            print(f"{row['round']} trace 复核完成", flush=True)
        json.dump({"rounds": results}, output, ensure_ascii=False, indent=2, allow_nan=False)
        output.write("\n")


if __name__ == "__main__":
    main()
