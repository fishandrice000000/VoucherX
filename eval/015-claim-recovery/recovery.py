"""从归档主库、两个 JVM 的日志及 Broker 队列位点复算本次中断。"""
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path
import random
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts/eval"))
from evidence import (accepted_ids, confirmation_times, database_work, epoch_seconds, events, inspect_receipts,
                      load_counts, percentile, reconcile_business, reply_code)

NAME = "healthy-131704-aimd"
BASE = HERE.parent / "013-admission-rate/013-18.toml"
FAULT_SEEDS = (15001, 15002, 15003)
TARGET_CUTS = {"spike-1": ("spike", 34), "busy-1": ("busy", 16),
               "spike-2": ("spike", 125), "busy-2": ("busy", 76),
               "spike-3": ("spike", 36), "busy-3": ("busy", 26)}


def target_segment(name, segments):
    band, second = TARGET_CUTS[name]
    segment, = [s for s in segments if s["band"] == band
                and s["start_seconds"] <= second < s["start_seconds"] + s["seconds"]]
    return {**segment, "name": name, "formal_offset_ms": second * 1000}


def read(path):
    return json.loads(path.read_bytes())


def offset_ms(seed):
    return random.Random(seed).randrange(180_000)


def history_ranges(history, policy):
    rows = [r for r in history["rounds"] if r["name"].endswith("-" + policy)]
    if {r["name"] for r in rows} != {f"healthy-{s}-{policy}" for s in (131703, 131704, 131705)} or len(rows) != 3:
        raise ValueError("013-18 健康历史场不全")
    values = {"terminal_p99_ms": [r["terminal_p99_ms"] for r in rows],
              "accepted_share": [r["accepted"] / r["sent"] for r in rows]}
    return {k: [min(v), max(v)] for k, v in values.items()}


def health_gate(formal, history):
    limits = history_ranges(history, "aimd")
    values = {"terminal_p99_ms": formal["terminal_p99_ms"], "accepted_share": formal["accepted_share"]}
    outside = [k for k, (low, high) in limits.items() if values[k] is None or not low <= values[k] <= high]
    return {"passed": not outside, "outside": outside, "observed": values, "aimd_ranges": limits,
            "fixed_reference": history_ranges(history, "fixed")}


def broker_evidence(path, expected_queues, pending, killed, confirmed_sends=None):
    """逐行验证八个队列的连续覆盖，只有完整到达 END 才允许推断原号未发送。"""
    cursors, ends = {}, {}
    messages = defaultdict(list)
    remaining = Counter(confirmed_sends or {})
    completed = False
    with path.open() as stream:
        for line in stream:
            kind, *fields = line.rstrip('\n').split('\t')
            if kind not in {"QUEUE", "MESSAGE", "END"}:
                continue  # RocketMQ 客户端本身也可能写 stdout。
            if completed:
                raise ValueError("END 后仍有队列数据")
            if kind == "END":
                completed = int(fields[0]) == expected_queues
                if not completed:
                    raise ValueError("结束回执队列数不符")
                continue
            q = int(fields[0])
            if kind == "QUEUE":
                start, end = map(int, fields[1:])
                if q in cursors or start != 0 or end < start:
                    raise ValueError("队列历史不完整或重复")
                cursors[q], ends[q] = start, end
                continue
            _, offset, stored, request, generation, origin = fields
            if cursors.get(q) != int(offset) or int(offset) >= ends[q]:
                raise ValueError("队列位点不连续")
            if generation not in ("old", "new") or origin not in ("first", "retry"):
                raise ValueError("Broker 消息缺少代次或来源")
            cursors[q] += 1
            if remaining[generation, request] > 0:
                remaining[generation, request] -= 1
            if request in pending:
                # Broker 采集的时间精确到毫秒，同一毫秒保留边界不确定性。
                when = int(stored) - int(killed * 1000)
                messages[request].append({"generation": generation, "origin": origin, "queue": q,
                                          "offset": int(offset), "stored_ms": int(stored),
                                          "relative_to_exit": "same_ms" if not when else "before" if when < 0 else "after"})
    if not completed or set(cursors) != set(range(expected_queues)) or cursors != ends:
        raise ValueError("Broker 位点证据不完整，漏投数量未知")
    if any(remaining.values()):
        raise ValueError("Broker 覆盖未包括已有发送确认，漏投数量未知")
    return ends, messages


def elapsed(start, end):
    return float((end - start) * 1000) if start is not None and end is not None else None


def delivery_counts(records):
    retries = defaultdict(list)
    consumed = Counter()
    for event in records:
        if event["event"] == "claim_retry_scheduled":
            retries[event["claim_request_id"]].append(epoch_seconds(event["line_time"]))
        elif event["event"] in ("claim_message_ack", "claim_message_retry"):
            consumed[event["claim_request_id"]] += 1
    return retries, consumed


def delivery_summary(ids, retries, consumed):
    # 每笔调度均须先提交针对 PENDING 状态的延期 UPDATE。
    rescheduled = sorted(i for i in ids if retries.get(i))
    return {"accepted": len(ids), "rescheduled_requests": rescheduled, "rescheduled_count": len(rescheduled),
            "schedules": sum(len(retries[i]) for i in rescheduled),
            "consumer_outcomes": sum(consumed[i] for i in ids),
            "extra_completed_callbacks": sum(max(0, consumed[i] - 1) for i in ids)}


def retry_sql_work(counters):
    """按 findDue 和 postponeIfDue 的实际摘要分别计数，保留空扫描。"""
    prefixes = {"scan": "select request_id from claim_request where status = ? and next_retry_at <=",
                "postpone": "update claim_request set next_retry_at ="}
    totals = {name: [0] * 4 for name in prefixes}
    before, after = counters["before"], counters["after"]
    for digest in before.keys() | after.keys():
        sql = digest.replace("`", "").lower()
        for name, prefix in prefixes.items():
            if sql.startswith(prefix):
                if digest not in after:
                    raise ValueError(f"补发 SQL 摘要丢失 {digest}")
                delta = [b - a for a, b in zip(before.get(digest, [0] * 4), after[digest], strict=True)]
                if len(delta) != 4 or min(delta) < 0:
                    raise ValueError(f"补发 SQL 计数回退 {digest}")
                totals[name] = [a + b for a, b in zip(totals[name], delta, strict=True)]
    return {name: {"calls": calls, "rows_examined": examined, "rows_affected": affected, "elapsed_ms": timer / 1e9}
            for name, (calls, examined, affected, timer) in totals.items()}


def windows(replies, db, accepted, finished, segments):
    def measure(start, end):
        rows = [r for r in replies if r["kind"] == "claim" and r["sent"] and start <= r["start_s"] < end]
        ids = accepted_ids(db, {r["request_id"] for r in rows})
        paired = [elapsed(accepted[i], finished[i]) for i in ids if i in accepted and i in finished]
        valid = len(paired) == len(ids) and all(ms >= 0 for ms in paired)
        # 用登记至首次终态确认作阈值暴露上界；完全提交后才会从到期索引中消失。
        ages = [elapsed(Decimal(db["claims"][i]["accepted_at"]), finished[i]) for i in ids if i in finished]
        return {"start_s": start, "end_s": end, "sent": len(rows), "accepted": len(ids),
                "accepted_share": len(ids) / len(rows) if rows else None, "paired": len(paired),
                "terminal_p99_ms": percentile(paired) if valid else None, "age_samples": len(ages),
                "age_at_least": {str(s): sum(ms >= 1000*s for ms in ages) for s in (1, 2, 3, 5)}}
    return {"formal": measure(90, 270),
            "segments": [{**s, **measure(90+s["start_seconds"], 90+s["start_seconds"]+s["seconds"])}
                         for s in segments], "whole": measure(0, 330)}


def score(work, segments, fault=False):
    db, plan, replies = (read(work / name) for name in ("database.json", "plan.json", "responses.json"))
    ids = accepted_ids(db, {r["request_id"] for r in replies if r["kind"] == "claim" and r["sent"]})
    old = list(events(work / "app.log"))
    new = list(events(work / "restored/app.log")) if fault else []
    confirmed, finished = confirmation_times(old + new, ids)
    result = windows(replies, db, confirmed, finished, segments)
    counts = load_counts(plan["rows"], replies)
    counters = read(work / "database-counters.json")
    result["database_work"] = database_work(counters["before"], counters["after"], sum(counts["sent"].values()))
    result["retry_sql_work"] = retry_sql_work(counters)
    retries, deliveries = delivery_counts(old + new)
    errors = []
    if result["retry_sql_work"]["scan"]["calls"] == 0:
        errors.append("retry_scan_digest_missing")
    activity, = {r["activity"] for r in plan["rows"] if r["kind"] == "claim"}
    hot = {k: v for k, v in read(work / "buckets-before.json").items() if k.startswith(f"{activity}/")}
    rechecks = read(work / "unknown-rechecks.json")
    try:
        reconcile_business(work, plan, activity, hot, replies, db, rechecks=rechecks)
    except ValueError as error:
        errors.append(str(error))
    stored = accepted_ids(db, {k for k,r in db["claims"].items() if r["activity"] == activity})
    if ids != stored or inspect_receipts(replies + rechecks, db):
        errors.append("request_or_coupon_mismatch")
    # 请求身份和起发约束两场共用，进程退出期间的传输失败仍计入实发。
    if len(replies) != len(plan["rows"]) or any(any(r.get(k) != v for k,v in planned.items())
                                                for r,planned in zip(replies, plan["rows"])):
        errors.append("dispatch_identity")
    lag = percentile([(r["start_s"] - r["offset"]) * 1000 for r in replies if r["sent"]])
    if any(counts["shed_by_generator"].values()) or lag is None or lag > 20:
        errors.append("dispatch")
    result.update(errors=errors, load=counts, dispatch_p99_ms=lag, accepted_total=len(ids),
                  missing_acceptance=sorted(ids-confirmed.keys()), missing_terminal=sorted(ids-finished.keys()),
                  pending_final=sorted(i for i in ids if db["claims"][i]["status"] == "PENDING"))
    for r in old + new:
        if r["event"] == "claim_terminal_confirmed" and r.get("first_completion") == "true":
            i = r["claim_request_id"]
            if i in ids and (r.get("granted") != "true" or r.get("coupon_id") != str(db["claims"][i]["coupon"])):
                errors.append(f"terminal_coupon_mismatch:{i}")
    if any(finished[i] < confirmed[i] for i in confirmed.keys() & finished.keys()):
        errors.append("reversed_confirmation_clock")
    if not fault:
        result["normal_delivery"] = delivery_summary(ids, retries, deliveries)
        whole = read(work / "summary.json")
        standard = read(work / "steady-summary.json")
        errors.extend(standard["invalid"])
        errors.extend(k for k in standard["failures"] if k.endswith("correctness") or k == "stock_buckets")
        if (not whole["drained"] or whole["business_violations"] or result["missing_acceptance"]
                or result["missing_terminal"] or any(r["sent"] and (r["status"] is None or
                (r["kind"] == "redeem" and r["status"] != 200) or
                (r["kind"] == "claim" and r["status"] != 202 and
                 (r["status"], reply_code(r)) != (503, "BUSY"))) for r in replies)):
            errors.append("healthy_correctness")
        result["health_gate"] = health_gate(result["formal"], read(HERE / "history.json"))
        result["health_gate"]["passed"] &= not errors
        return result
    with (work / "cpu.jsonl").open() as stream:
        offsets = [s["wall_ns"] - s["monotonic_ns"] for s in map(json.loads, stream)]
    if len(offsets) < 2 or max(abs(b-a) for a,b in zip(offsets, offsets[1:])) > 10_000_000:
        errors.append("clock_samples")
    event = read(work / "interruption.json")
    pending = event["boundary"]["pending"]
    result["outside_cut_pending"] = delivery_summary(ids - pending.keys(), retries, deliveries)
    if "target_cut" in event:
        target = target_segment(event["target_cut"], segments)
        window = read(work / "load-window.json")
        kill = epoch_seconds(event["kill_at"])
        formal_time = kill - epoch_seconds(window["window_start_at"]) - 90
        start = target["start_seconds"]
        hit = start <= formal_time < start + target["seconds"]
        if not hit or abs(formal_time * 1000 - target["formal_offset_ms"]) > 100:
            errors.append("target_segment")
        sent = [r for r in replies if r["sent"] and r["kind"] == "claim"
                and kill - 1 <= epoch_seconds(r["sent_at"]) < kill]
        registered = sum(kill - 1 <= Decimal(db["claims"][i]["accepted_at"]) < kill for i in stored)
        result["cut_load"] = {**target, "actual_formal_s": float(formal_time), "hit": hit,
                              "preceding_second_sent": len(sent), "preceding_second_db_registered": registered,
                              "preceding_second_sent_accepted": len(accepted_ids(db, {r["request_id"] for r in sent})),
                              "omitted_before_cut": sum(not r["sent"] and r["offset"] < float(formal_time) + 90
                                                        for r in replies)}
        expected_offset = target["formal_offset_ms"]
    else:
        expected_offset = offset_ms(event["seed"])
    if abs(event["kill_lag_ms"]) > 100 or event["formal_offset_ms"] != expected_offset:
        errors.append("interruption_timing")
    if not read(work / "fixture-preflight.json")["passed"]:
        errors.append("fixture_preflight")
    if not pending.keys() <= stored or event["old_exit_status"] != -9:
        errors.append("cut_snapshot_or_exit")
    killed = epoch_seconds(event["exited_at"])
    launched = epoch_seconds(event["launched_at"])
    scans = [epoch_seconds(r["line_time"]) for r in new if r["event"] == "claim_retry_scan"]
    if not scans:
        errors.append("missing_recovery_scan")
    restored_retries, _ = delivery_counts(new)
    rows = {}
    confirmed_sends = Counter((generation, r["claim_request_id"])
                              for generation, records in (("old", old), ("new", new)) for r in records
                              if r["event"] == "claim_message_sent" and r["send_result"] == "CONFIRMED")
    try:
        if int((work / "broker-reader.exit").read_text()) != 0:
            raise ValueError("Broker 读取器未正常退出")
        limits, messages = broker_evidence(work / "broker-messages.tsv", 8, pending, killed, confirmed_sends)
    except (OSError, ValueError, KeyError) as error:
        result.update(broker_complete=False, missing_first=None, needs_recovery=None)
        errors.append(str(error))
        return result
    for i, claim in pending.items():
        origins = {m["origin"] for m in messages[i] if m["generation"] == "old"}
        group = "first_received" if "first" in origins else "retry_received" if origins else "needs_recovery"
        first_retry = min(restored_retries[i], default=None)
        final = finished.get(i)
        if group == "needs_recovery" and (not first_retry or not any(
                m["generation"] == "new" and m["origin"] == "retry" for m in messages[i])):
            errors.append(f"missing_recovery_evidence:{i}")
        rows[i] = {"group": group, "messages": messages[i], "consumer_outcomes": deliveries[i],
                   "extra_completed_callbacks": max(0, deliveries[i]-1),
                   "accepted_at": claim["accepted_at"], "next_retry_at": claim["due"],
                   "accepted_confirmed_epoch": str(confirmed[i]) if i in confirmed else None,
                   "retry_epoch": str(first_retry) if first_retry is not None else None,
                   "terminal_epoch": str(final) if final is not None else None, "status": db["claims"].get(i, {}).get("status"),
                   "registered_to_terminal_upper_ms": elapsed(Decimal(claim["accepted_at"]), final),
                   "registered_to_retry_upper_ms": elapsed(Decimal(claim["accepted_at"]), first_retry),
                   "accepted_to_retry_ms": elapsed(confirmed.get(i), first_retry),
                   "accepted_to_terminal_ms": elapsed(confirmed.get(i), final),
                   "launch_to_retry_ms": elapsed(launched, first_retry), "retry_to_terminal_ms": elapsed(first_retry, final),
                   "exit_to_terminal_ms": elapsed(killed, final), "launch_to_terminal_ms": elapsed(launched, final)}
        if "target_cut" in event:
            rows[i]["due_to_first_scan_ms"] = elapsed(Decimal(claim["due"]), min(scans, default=None))
    groups = Counter(r["group"] for r in rows.values())
    recovery = [r["launch_to_terminal_ms"] for r in rows.values() if r["group"] == "needs_recovery"]
    if any(v is None for v in recovery):
        errors.append("missing_recovered_terminal")
    ended = epoch_seconds(read(work / "load-window.json")["window_end_at"])
    drained = read(work / "drain.json")["drained"]
    if not drained or result["pending_final"]:
        errors.append("pending_not_drained")
    drain = max(0., elapsed(ended, max(finished.values(), default=ended))) if drained and finished.keys() == ids else None
    uncertain = [r for r in replies if r["kind"] == "claim" and r["sent"]
                 and (r["status"] is None or reply_code(r) == "OUTCOME_UNKNOWN")]
    result["uncertain_http"] = {"count": len(uncertain),
                                "accepted_in_mysql": sorted(r["request_id"] for r in uncertain if r["request_id"] in ids)}
    result.update(broker_complete=True, queue_ends=limits, cut_accepted=event["boundary"]["accepted"],
                  cut_pending=len(rows), groups=dict(groups), missing_first=groups["needs_recovery"]+groups["retry_received"],
                  needs_recovery=groups["needs_recovery"], recovered=sum(v is not None for v in recovery),
                  all_recovered_after_launch_ms=max(recovery) if recovery and None not in recovery else None,
                  exit_to_launch_ms=elapsed(killed, launched), launch_to_scan_ms=elapsed(launched, min(scans, default=None)),
                  db_drained=drained, drain_ms=drain, drain_within_10s=None if drain is None else drain <= 10000,
                  consumer_extra_outcomes=sum(max(0, deliveries[i]-1) for i in ids), pending_requests=rows)
    return result
