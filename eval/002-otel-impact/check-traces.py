#!/usr/bin/env python3
"""按业务原号复核 002 的 OTLP 数据、确认日志和 Collector 计数。"""

import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/eval"))
from evidence import epoch_seconds, write_json

LOG_TRACE = re.compile(r"\btrace_id=([\da-f]{32}) span_id=([\da-f]{16})\b")
CLAIM = re.compile(r'\bclaim_request_id="([^"]+)"')
REDEEM = re.compile(r'\bredemption_request_no="([^"]+)"')
COLLECTOR_SPANS = re.compile(r"^(otelcol_(?:receiver|exporter)_\w+_spans)(?:_total)?(?:\{[^}]*\})? (\S+)")
AGENT_EXPORT_ERROR = re.compile(r"(Failed to export spans|Failed to export telemetry|Dropped \d+ spans)", re.I)
CLAIM_ROUTE = "POST /api/activities/{activityId}/claims"
REDEEM_ROUTE = "POST /api/merchant/redemptions"


def counters(path):
    result = Counter()
    for line in path.read_text().splitlines():
        if match := COLLECTOR_SPANS.match(line):
            result[match[1]] += int(float(match[2]))
    return result


def business_logs(log, claims, redemptions):
    acceptance, completion, redeemed, errors = {}, {}, {}, []
    with log.open() as stream:
        for n, line in enumerate(stream, 1):
            if AGENT_EXPORT_ERROR.search(line):
                errors.append(n)
            context = LOG_TRACE.search(line)
            if context is None:
                continue
            event = {"trace_id": context[1], "span_id": context[2], "app_log_line": n}
            if (match := CLAIM.search(line)) and match[1] in claims:
                if 'event="claim_acceptance_confirmed"' in line and 'first_acceptance="true"' in line:
                    acceptance[match[1]] = event
                if ('event="claim_terminal_confirmed"' in line and 'first_completion="true"' in line
                        and 'granted="true"' in line):
                    completion[match[1]] = event
            if (match := REDEEM.search(line)) and match[1] in redemptions and 'first_redemption="true"' in line:
                redeemed[match[1]] = event
    return acceptance, completion, redeemed, errors


def read_spans(path, selected_trace_ids, start_ns, end_ns):
    spans, kinds, scopes, http = defaultdict(list), Counter(), Counter(), Counter()
    if not path.is_file():
        return spans, kinds, scopes, http
    with gzip.open(path, "rt") as stream:
        for line in stream:
            for resource in json.loads(line)["resourceSpans"]:
                for scope in resource["scopeSpans"]:
                    scope_name = scope["scope"]["name"]
                    for span in scope["spans"]:
                        kind, name = span["kind"], span["name"]
                        kinds[kind] += 1
                        scopes[scope_name] += 1
                        start = int(span["startTimeUnixNano"])
                        if start_ns <= start < end_ns and name in {CLAIM_ROUTE, REDEEM_ROUTE} and kind == 2:
                            http[name] += 1
                        if span["traceId"] not in selected_trace_ids:
                            continue
                        attrs = {attr["key"]: attr["value"].get("stringValue") for attr in span.get("attributes", [])}
                        spans[span["traceId"]].append({
                            "name": name, "kind": kind, "span_id": span["spanId"],
                            "parent_span_id": span.get("parentSpanId"),
                            "links": [{k: link[k] for k in ("traceId", "spanId")} for link in span.get("links", [])],
                            "scope": scope_name, "start_ns": start, "end_ns": int(span["endTimeUnixNano"]),
                            "db_statement": attrs.get("db.statement") or attrs.get("db.query.text"),
                        })
    return spans, kinds, scopes, http


def contains_sql(spans, table, operation):
    return any((sql := s["db_statement"]) and table in sql.lower() and operation in sql.lower()
               for s in spans)


def check_round(root, steady):
    name = steady["round"]
    work = root / name
    collector = root / "collector" / name
    steady_start = int(epoch_seconds(json.loads((work / "summary.json").read_text())["window_start_at"]) * 10**9) + 30 * 10**9
    steady_end = steady_start + 60 * 10**9
    responses = json.loads((work / "responses.json").read_text())
    claims, redemptions = set(), set()
    for row in responses:
        if row["sent"] and 30 <= row["start_s"] < 90:
            if row["kind"] == "claim" and row["status"] in (200, 202):
                claims.add(row["request_id"])
            elif row["kind"] == "redeem" and row["status"] == 200:
                redemptions.add(row["request_no"])
    acceptance, completion, redeemed, exporter_errors = business_logs(work / "app.log", claims, redemptions)
    selected = {e["trace_id"] for group in (acceptance, completion, redeemed) for e in group.values()}
    spans, kinds, scopes, http = read_spans(collector / "traces.jsonl.gz", selected, steady_start, steady_end)
    claim_count, claim_sample, cross_trace_count = 0, None, 0
    for key in sorted(acceptance.keys() & completion.keys()):
        first, last = acceptance[key], completion[key]
        ingress, grant = spans[first["trace_id"]], spans[last["trace_id"]]
        cross_trace_count += first["trace_id"] != last["trace_id"]
        if (any(s["name"] == CLAIM_ROUTE and s["span_id"] == first["span_id"] for s in ingress)
                and contains_sql(ingress, "claim_request", "insert")
                and any(s["kind"] == 4 and s["name"].endswith(" publish") for s in ingress + grant)
                and any(s["kind"] == 5 and s["span_id"] == last["span_id"] for s in grant)
                and contains_sql(grant, "user_coupon", "insert")):
            claim_count += 1
            if claim_sample is None:
                related = {first["trace_id"]: ingress, last["trace_id"]: grant}
                claim_sample = {"request_id": key, "accepted": first, "confirmed": last, "spans_by_trace": related}
    redemption_count, redemption_sample = 0, None
    for key, event in sorted(redeemed.items()):
        trace = spans[event["trace_id"]]
        if (any(s["name"] == REDEEM_ROUTE and s["span_id"] == event["span_id"] for s in trace)
                and contains_sql(trace, "coupon_redemption", "insert")):
            redemption_count += 1
            if redemption_sample is None:
                redemption_sample = {"request_no": key, **event, "spans": trace}
    collector_counts = counters(collector / "after.prom")
    return {
        "round": name, "otel": steady["otel"], "collector_counts": collector_counts,
        "span_count": sum(kinds.values()), "span_kinds": kinds, "span_scopes": scopes, "steady_http_spans": http,
        "agent_export_error_log_lines": exporter_errors,
        "accepted_http_claims": len(claims), "claims_with_full_trace_evidence": claim_count,
        "claims_with_different_acceptance_and_completion_trace_ids": cross_trace_count,
        "successful_http_redemptions": len(redemptions), "redemptions_with_full_trace_evidence": redemption_count,
        "claim_sample": claim_sample, "redemption_sample": redemption_sample,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    summary = json.loads((args.report / "steady-summary.json").read_text())
    results = [check_round(args.report, row) for row in summary["rounds"]]
    write_json(args.out, {"rounds": results})


if __name__ == "__main__":
    main()
