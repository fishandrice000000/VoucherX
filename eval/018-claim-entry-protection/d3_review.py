"""用原始回执、实发时序、实际 SQL 和主库快照离线复算单点摸底。"""
from collections import Counter
from datetime import datetime
import gzip
import json
from pathlib import Path
import sys

import d1
from evidence import claim_receipt_error, inspect_receipts, percentile, reply_code


def read(path):
    return json.loads(path.read_text())


def channels(replies, seconds):
    counts = {}
    for kind in ("claim", "get", "redeem"):
        planned = [r for r in replies if r["kind"] == kind]
        sent = [r for r in planned if r["sent"]]
        successful = [r for r in sent if r["status"] == 200]
        def durations(rows):
            return [1000 * (r["done_s"] - r["start_s"]) for r in rows]
        counts[kind] = dict(planned=len(planned), sent=len(sent), omissions=len(planned)-len(sent),
                            in_window=sum(0 <= r["start_s"] < seconds for r in sent),
                            statuses=dict(Counter(f"{r['status']} {reply_code(r) or ''}".strip() for r in sent)),
                            success=len(successful), success_tps=len(successful) / seconds,
                            success_p99_ms=percentile(durations(successful)), p99_ms=percentile(durations(sent)),
                            lag_p99_ms=percentile([1000 * (r["start_s"]-r["offset"]) for r in sent]))
    return counts


def bounded_decision_matches(reply, events, max_inflight):
    denied = events["deny_rate"] + events["deny_parallel"] + events["deny_both"]
    grants = [int(k.removeprefix("inflight_")) for k in events.elements() if k.startswith("inflight_")]
    if events["activity_sql"]:
        return False
    if denied:
        return (denied == 1 and not grants and not events["request_sql"] and not events["coupon_sql"]
                and reply["status"] == 503 and reply_code(reply) == "TEMPORARILY_UNAVAILABLE")
    if len(grants) != 1 or not 1 <= grants[0] <= max_inflight or events["request_sql"] != 1:
        return False
    if reply["kind"] == "get":
        return events["coupon_sql"] == 1 and reply["status"] == 200
    return events["coupon_sql"] == 0 and reply["status"] == 503 and reply_code(reply) == "BUSY"


def traces(work, replies, window, bounded_concurrency=None):
    keys = {r["request_id"]: r for r in replies if r["sent"] and r["kind"] in ("claim", "get")}
    start = int(datetime.fromisoformat(window["window_start_at"]).timestamp() * 1000)
    seen = set()
    counts = {kind: Counter() for kind in ("claim", "get")}
    mismatches = []
    with (work / "entries.csv").open() as lines:
        for line in lines:
            key, *entries = line.rstrip().split(",")
            if key not in keys or int(entries[0].split("@")[1]) < start:
                continue
            reply = keys[key]
            kind = reply["kind"]
            events = Counter(e.partition("@")[0] for e in entries)
            counts[kind].update(events)
            branch = "fallback_get" if kind == "get" else "fallback_post"
            if bounded_concurrency is None:
                matched = events["request_sql"] == 1 and events["coupon_sql"] == int(kind == "get")
            else:
                matched = bounded_decision_matches(reply, events, bounded_concurrency)
            if (key in seen or events[branch] != 1 or not matched
                    or events["redis_failure"] + events["short_circuit"] != 1):
                mismatches.append(key)
            seen.add(key)
    return dict(events=counts, missing=len(keys.keys()-seen), missing_examples=sorted(keys.keys()-seen)[:20],
                mismatch=len(mismatches), mismatch_examples=mismatches[:20])


def review(out):
    cfg = read(out / "settings.json")
    work = out / "d3"
    def data(name):
        return read(work / (name + ".json"))
    with gzip.open(work / "responses.jsonl.gz", "rt") as stream:
        replies = [json.loads(line) for line in stream]
    before, after, final = (data(n + "-db") for n in ("before", "after", "final"))
    fault, window, probe = data("fault"), data("window"), data("recovery")
    counts = channels(replies, cfg["duration"])
    bounded = cfg.get("bounded", False)
    trace = traces(work, replies, window, cfg["app"]["voucherx.claim.lookup.concurrency"] if bounded else None)
    invalid, violations = [], {}
    for kind, rate in (("claim", "post"), ("get", "get"), ("redeem", "redeem")):
        c = counts[kind]
        if c["sent"] != c["planned"] or c["planned"] != cfg[rate] * cfg["duration"]:
            invalid.append(kind + "_incomplete_load")
        elif cfg.get("parallel") and c["in_window"] != c["planned"]:
            invalid.append(kind + "_outside_window")
    if (fault["paused"] != "true" or fault["before_ping"] != "+PONG" or fault["after_ping"] != "+PONG"
            or fault["paused_ping"] != "TimeoutError" or fault["end_ping"] != "TimeoutError"
            or fault["after_id"] != fault["before_id"] or not (
                datetime.fromisoformat(fault["paused_at"]) < datetime.fromisoformat(window["window_start_at"])
                < datetime.fromisoformat(window["window_end_at"]) < datetime.fromisoformat(fault["resumed_at"]))):
        invalid.append("redis_fault_window")
    if trace["missing"] or trace["mismatch"]:
        invalid.append("read_evidence_incomplete")
    if bounded and not read(out / "build.json").get("bounded"):
        invalid.append("bounded_artifact_unverified")
    successful = []
    for r in replies:
        if r["kind"] == "claim":
            if r["request_id"] in after["claims"] or (r.get("status") in (200, 202)):
                violations[r["request_id"]] = "新号出现受理或持久申请"
        elif r["kind"] == "get":
            key = r["request_id"]
            if r.get("status") == 200:
                why = claim_receipt_error(r, after["claims"].get(key))
                if why or (r.get("body") or {}).get("status") != before["claims"][key]["status"]:
                    violations[key] = why or "已终态原号回退"
            elif r.get("status") == 404:
                violations[key] = "本人已受理原号查无"
        elif r["sent"]:
            successful.append(r)
    violations.update(inspect_receipts(successful, after))
    if before["claims"] != after["claims"] or data("stock-before") != data("stock-after"):
        violations["formal_state"] = "正式窗口出现意外申请、用户券或库存变动"
    requests = {r["request_no"]: r for r in successful}
    if before["redemptions"] or any(k not in requests or r["coupon"] != requests[k]["coupon"]
                                     for k, r in after["redemptions"].items()):
        violations["redemptions"] = "存在无法归属于本场的核销"
    drain = data("drain")
    recovery = False
    if all(k in probe for k in ("claim", "submit", "polls", "redemption", "redeem", "readback")):
        claim, redeem = probe["claim"], probe["redemption"]
        polls = probe["polls"]
        rec = [dict(claim, **probe["submit"]), dict(claim, method="GET", **polls[-1]),
               dict(redeem, **probe["redeem"]), dict(redeem, method="GET", **probe["readback"])]
        violations.update(inspect_receipts(rec, final))
        recovery = (probe["submit"]["status"] == 202 and polls[-1]["status"] == 200
                    and polls[-1]["body"]["status"] == "SUCCEEDED" and probe["redeem"]["status"] == 200
                    and probe["readback"]["status"] == 200 and probe["redeem"]["body"] == probe["readback"]["body"]
                    and set(final["claims"])-set(after["claims"]) == {claim["request_id"]}
                    and set(final["redemptions"])-set(after["redemptions"]) == {redeem["request_no"]}
                    and sum(data("stock-after").values())-sum(data("stock-final").values()) == 1)
    samples = data("samples")
    before_metrics, after_metrics = (data("metrics-" + s)["pools"] for s in ("before", "after"))
    pools = {}
    for pool in ("voucherx-ordinary", "voucherx-redemption"):
        values = {}
        for metric in ("active", "pending"):
            points = [s[pool + "/" + metric] for s in samples if s[pool + "/" + metric] is not None]
            values[metric + "_samples"] = len(points)
            values[metric + "_max"] = max(points, default=None)
        for metric in ("timeout", "acquire"):
            def counter(metrics):
                return next((m["value"] for m in metrics[pool][metric] if m["statistic"] == "COUNT"), None)
            a, b = counter(before_metrics), counter(after_metrics)
            values[metric] = b-a if a is not None and b is not None else None
        pools[pool] = values
    cpus = {name: d1.run.elapsed_cpu(samples[0][name], samples[-1][name], samples[-1]["at_s"]-samples[0]["at_s"])
            for name in ("mysql_cpu_s", "app_cpu_s") if len(samples) >= 2}
    gets = counts["get"]
    query_slo = (gets["sent"] > 0 and gets["success"] >= .99 * gets["sent"]
                 and gets["success_p99_ms"] is not None and gets["success_p99_ms"] <= 150)
    new_rejected = counts["claim"]["statuses"] == {"503 BUSY": counts["claim"]["planned"]}
    if bounded:
        statuses = counts["claim"]["statuses"]
        new_rejected = (statuses.get("503 BUSY", 0) + statuses.get("503 TEMPORARILY_UNAVAILABLE", 0)
                        == counts["claim"]["planned"])
    redemptions_available = counts["redeem"]["success"] == counts["redeem"]["planned"]
    passed = (not invalid and not violations and query_slo and recovery and new_rejected and redemptions_available
              and drain["mysql"] and drain["mq"] and not drain["redis"])
    return dict(passed=passed, valid=not invalid, invalid=invalid, correct=not violations, violations=violations,
                channels=counts, trace=trace, pools=pools, cpu_percent_one_core=cpus, query_slo=query_slo,
                drain=drain, recovery=recovery, formal_redemption_rows=len(after["redemptions"]),
                stock_before=sum(data("stock-before").values()), stock_after=sum(data("stock-after").values()),
                stock_final=sum(data("stock-final").values()))


if __name__ == "__main__":
    print(json.dumps(review(Path(sys.argv[1])), ensure_ascii=False, indent=2))
