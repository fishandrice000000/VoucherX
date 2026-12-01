#!/usr/bin/env python3
"""复算采样发券语句在 MySQL 内外的耗时与消费线程的就绪等待边界。"""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
OTEL = HERE.parent / "otel-analysis"
commit = run_path(str(HERE / "commit-review.py"))
PRECISION_NS = 1_000_000
JDBC = {"read_claim": "SELECT voucherx.claim_request", "read_activity": "SELECT voucherx.coupon_activity",
        "insert_coupon": "INSERT voucherx.user_coupon", "complete_claim": "UPDATE voucherx.claim_request"}


def attributes(span):
    return {item["key"]: next(iter(item["value"].values())) for item in span["attributes"]}


class ServerEvents:
    """按会话、操作与校准后的时刻缩小候选集合，再检查严格包含关系。"""

    def __init__(self, records):
        _, self.clocks, self.bounds, events, gaps = commit["archive"](records)
        self.gaps = [g for g in gaps if g["kind"] in ("clock", "statements")]
        by_key = defaultdict(list)
        for e in events:
            if e["kind"] != "grant_sql":
                continue
            i = bisect_left(self.bounds, e["end_ps"])
            off = commit["align"](self.clocks[self.bounds[i-1]], self.clocks[self.bounds[i]])
            if off is not None:
                by_key[e["session"], e["op"]].append((e["end_ps"] // 1000 + off[0], e, off))
        self.index = {}
        for key, values in by_key.items():
            values.sort(key=lambda v: (v[0], v[1]["event"]))
            self.index[key] = ([v[0] for v in values], values)

    def candidates(self, span, session, op):
        lo, hi = span["start_ns"], span["end_ns"]
        times, rows = self.index.get((session, op), ([], []))
        # 起点使用偏移下界，候选搜索须计入整段偏移宽度和原配对边界余量。
        margin = commit["CLIENT_CLOCK_MARGIN_NS"] + commit["MAX_OFFSET_WIDTH_NS"]
        return [(e, off) for _, e, off in rows[bisect_left(times, lo-margin):bisect_right(times, hi+margin)]]

    def match(self, span, session, op):
        lo, hi = span["start_ns"], span["end_ns"]
        client = {"session": session, "startNs": lo, "endNs": hi, "succeeded": True}
        nearby = self.candidates(span, session, op)
        strict = [(e, off) for e, off in nearby if commit["fits"](client, e, off)]
        state, candidate = commit["match"](client, strict or nearby, self.clocks, self.bounds, self.gaps)
        result = {"op": op, "span_id": span["span_id"], "start_ns": lo, "end_ns": hi, "status": state}
        if candidate:
            e, off = candidate
            precise = off[1]-off[0] <= PRECISION_NS and commit["fits"](client, e, off)
            result.update(status="paired" if precise else "timing_insufficient", server=e,
                          offset_bounds_ns=off, calibration_end_ps=self.bounds[bisect_left(self.bounds, e["end_ps"])],
                          server_ns=(e["end_ps"]-e["start_ps"])/1000)
        return result


def sample(rows, events, terminals, steady_ns):
    marker, = [s for s in rows if s["marker"] == s["span_id"]]
    attrs = attributes(marker)
    op, session = marker["name"], int(attrs["vx.session"])
    request = attrs["vx.request"]
    linked = (request, marker["trace_id"], marker["parent_span_id"]) in terminals
    result = dict(operation=op, request_id=request, session=session, lease=int(attrs["vx.lease"]),
                  trace_id=marker["trace_id"], marker=marker["span_id"], tid=attrs.get("vx.tid"),
                  start_ns=marker["start_ns"], steady_second=(marker["start_ns"]-steady_ns)//10**9,
                  confirmed_callback=linked, parts=[])
    jdbc = [s for s in rows if s["scope"] == "io.opentelemetry.jdbc" and s["name"] == JDBC[op]
            and s["parent_span_id"] == marker["span_id"]]
    if not attrs.get("vx.success") or len(jdbc) != 1:
        return dict(result, status="jdbc_error_or_missing")
    outer, = jdbc
    checks = [s for s in rows if s["scope"] == "MySQL Connector/J"]
    result["jdbc_ns"] = outer["end_ns"] - outer["start_ns"]
    result["parts"] = [events.match(outer, session, op)]
    for inner in checks:
        if (inner["jdbc_span"] != outer["span_id"]
                or not outer["start_ns"] <= inner["start_ns"] <= inner["end_ns"] <= outer["end_ns"]):
            return dict(result, status="timing_insufficient")
        result["parts"].append(events.match(inner, session, "read_only"))
    # 缺失驱动子 span 时，服务端看得到的附加检查仍必须计入覆盖判定。
    outer_clock = {"startNs": outer["start_ns"], "endNs": outer["end_ns"]}
    nested_candidates = {(e["thread"], e["event"]) for e, off in events.candidates(outer, session, "read_only")
                         if commit["fits"](outer_clock, e, off)}
    accounted = {(p["server"]["thread"], p["server"]["event"]) for p in result["parts"][1:] if "server" in p}
    if nested_candidates - accounted:
        return dict(result, status="unresolved_driver_query")
    result["read_only_client_ns"] = sum(c["end_ns"]-c["start_ns"] for c in checks)
    if "vx.runqueue_ns" in attrs and result["tid"]:
        delay, window = int(attrs["vx.runqueue_ns"]), int(attrs["vx.sched_window_ns"])
        if 0 <= delay <= window and window >= result["jdbc_ns"]:
            result["jdbc_runqueue_bounds_ns"] = [max(0, delay - (window-result["jdbc_ns"])),
                                                 min(result["jdbc_ns"], delay)]
    return dict(result, status="checked")


def finalize(samples):
    uses = Counter((p["server"]["thread"], p["server"]["event"]) for s in samples for p in s["parts"] if "server" in p)
    for s in samples:
        parts = s["parts"]
        for p in parts:
            if "server" in p and uses[p["server"]["thread"], p["server"]["event"]] > 1:
                p["status"] = "ambiguous"
        if s["status"] != "checked":
            continue
        failed = next((p["status"] for p in parts if p["status"] != "paired"), None)
        if failed:
            s["status"] = failed
            continue
        # 驱动附加的 SELECT 在同一物理会话先于真正的写入，均在外层 JDBC 内。
        ordered = sorted((p["server"] for p in parts), key=lambda e: e["start_ps"])
        server_ns = sum(p["server_ns"] for p in parts)
        offsets = {}
        for p in parts:
            left, right = p["offset_bounds_ns"]
            lower = max(left*1000, p["start_ns"]*1000-p["server"]["start_ps"])
            upper = min(right*1000, p["end_ns"]*1000-p["server"]["end_ps"])
            batch = p["calibration_end_ps"]
            prev_lo, prev_hi = offsets.get(batch, (lower, upper))
            offsets[batch] = max(prev_lo, lower), min(prev_hi, upper)
        if (any(lo > hi for lo, hi in offsets.values())
                or server_ns > s["jdbc_ns"] or ordered[-1] != parts[0]["server"]
                or any(a["end_ps"] > b["start_ps"] for a,b in zip(ordered, ordered[1:]))):
            s["status"] = "timing_insufficient"
            continue
        s.update(status="paired", business_server_ns=parts[0]["server_ns"],
                 extra_server_ns=server_ns-parts[0]["server_ns"], outside_matched_sql_ns=s["jdbc_ns"]-server_ns)
        if "jdbc_runqueue_bounds_ns" in s:
            lo, hi = s["jdbc_runqueue_bounds_ns"]
            s["outside_sql_runqueue_bounds_ns"] = [max(0, lo-server_ns), min(hi, s["outside_matched_sql_ns"])]


def summarize_window(samples, seconds, lo, hi):
    rows = [s for s in samples if lo <= s["steady_second"] < hi]
    business = [seconds[i] for i in range(lo, hi) if i in seconds]
    if len(business) != hi-lo:
        return {"status": "incomplete_timeline"}
    operations = {}
    for op in JDBC:
        selected = [s for s in rows if s["operation"] == op]
        paired = [s for s in selected if s["status"] == "paired" and s["confirmed_callback"]]
        fields = ("jdbc_ns", "business_server_ns", "extra_server_ns", "outside_matched_sql_ns")
        operations[op] = {"observed": len(selected), "confirmed_paired": len(paired),
                          "paired_mean_ms": {k: sum(s[k] for s in paired)/len(paired)/1e6 for k in fields}
                          if paired else {}}
    return {"from_steady_s": lo, "to_steady_s": hi, "accepted": sum(s["accepted"] for s in business),
            "terminal": sum(s["terminal"] for s in business), "pending_start": business[0]["pending_at_start"],
            "callback_full_ms": sum(s["full_ms"] for s in business), "operations": operations}


def review(folder, timeline=None):
    import duckdb
    analyze = run_path(str(OTEL / "analyze.py"))
    folder = folder.resolve()
    run, name = folder.parent.parent.name, folder.name
    records = [json.loads(line) for line in (folder / "mysql-commits.jsonl").open()]
    if not records or (records[0].get("run"), records[0].get("round"), records[0].get("grant_sql")) != (run, name, True):
        raise ValueError("SQL 归档缺少本轮采集标识")
    with TemporaryDirectory() as scratch:
        db_path = Path(scratch)/"traces.duckdb"
        manifest = analyze["prepare"](SimpleNamespace(report=folder.parent, db=db_path, run=run, round=name))["rounds"][0]
        with duckdb.connect(str(db_path), read_only=True) as db:
            spans = analyze["query"](db, SimpleNamespace(sql=OTEL/"queries/grant-sql.sql"))
    ss = json.loads((folder/"steady-summary.json").read_bytes(), parse_float=Decimal)
    anchor = int(Decimal(ss["start_at_epoch"]) * 10**9)
    if anchor != manifest["steady_start_ns"]:
        raise ValueError("稳态起点与 OTel 归档不一致")
    evidence = ServerEvents(records)
    terminals, groups = set(), defaultdict(list)
    for s in spans:
        if s["scope"] == "terminal":
            terminals.add((s["name"], s["trace_id"], s["span_id"]))
        else:
            groups[s["trace_id"], s["marker"]].append(s)
    samples = [sample(v, evidence, terminals, anchor) for v in groups.values()]
    samples.sort(key=lambda s: (s["start_ns"], s["marker"]))
    finalize(samples)
    windows = {}
    if timeline:
        data = json.loads(timeline.read_bytes())
        business = commit["select_timeline"](folder, data)
        seconds = {v["second"]: v for v in business.get("warmup_seconds", []) + business["seconds"]}
        switch = data.get("full_rate_start_second")
        if switch is not None:
            for lo, hi in ((2, 10), (10, 17)):
                windows[f"full_rate_{lo}_{hi}"] = summarize_window(samples, seconds, switch+lo, switch+hi)
        windows["steady_0_30"] = summarize_window(samples, seconds, 0, 30)
    coverage = {}
    for op in JDBC:
        rows = [s for s in samples if s["operation"] == op]
        paired = [s for s in rows if s["status"] == "paired" and s["confirmed_callback"]]
        coverage[op] = {"observed": len(rows), "confirmed_paired": len(paired),
                        "paired_with_driver_query": sum(len(s["parts"]) > 1 for s in paired),
                        "paired_with_runqueue_bounds": sum("jdbc_runqueue_bounds_ns" in s for s in paired), "status": dict(Counter(s["status"] for s in rows)),
                        "confirmed_callbacks_observed": len({s["request_id"] for s in rows if s["confirmed_callback"]})}
    usable = (not ss["invalid"] and bool(terminals) and manifest["collector_counters_match_file"] is True
              and manifest["agent_queue_dropped_spans_reported"] == 0 and manifest["agent_export_error_log_lines"] == []
              and all(c["confirmed_paired"] > 0 for c in coverage.values())
              and all(coverage[op]["paired_with_driver_query"] > 0 for op in ("insert_coupon", "complete_claim")))
    return dict(run=run, round=name, steady_start_ns=anchor, clock_budget_ns=PRECISION_NS, attribution_usable=usable,
                measurement_invalid=ss["invalid"], business_failures=ss["failures"], windows=windows,
                sampled_successful_callbacks=len(terminals), coverage=coverage, coverage_gaps=evidence.gaps,
                collector_matches=manifest["collector_counters_match_file"], agent_drops=manifest["agent_queue_dropped_spans_reported"],
                agent_errors=manifest["agent_export_error_log_lines"], samples=samples)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--timeline", type=Path)
    args = parser.parse_args()
    result = review(args.folder, args.timeline)
    args.out.write_text(json.dumps(result, ensure_ascii=False, separators=(",", ":"))+"\n")
    if not result["attribution_usable"]:
        raise SystemExit("SQL 诊断证据不足，请核对复算回执")


if __name__ == "__main__":
    main()
