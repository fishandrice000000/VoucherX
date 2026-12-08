"""从原始回执、真实超时代理记录、应用日志与主库快照复算 D2。"""
from collections import Counter
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/eval"))
from evidence import (ReconciliationError, epoch_seconds, events, inspect_receipts, percentile,
                      reconcile_business, reply_code)


def read(path):
    return json.loads(path.read_text())


def stamp(instant):
    return int(epoch_seconds(instant) * 10**9)


def window_summary(rows):
    return {"counts": dict(Counter(f"{r['kind']}:{r['status']}:{reply_code(r) or ''}" for r in rows)),
            **{kind + "_p99_ms": percentile(1000 * (r["done_s"] - r["start_s"])
                                          for r in rows if r["kind"] == kind)
               for kind in ("claim", "redeem")}}


def p99(rows, ids):
    return percentile(1000 * (rows[rid]["done_s"] - rows[rid]["start_s"]) for rid in ids)


def cohort_errors(wire, dispatch, routes, before, after):
    """按实际收到的命令数检查保留原号和故障代理不转发的契约。"""
    on_wire = Counter(r["request_id"] for r in wire)
    faults = {rid for rid, call in dispatch.items() if call["fault"] == "true"}
    fault_errors = {
        "missing_wire": sorted(faults - on_wire.keys()),
        "unmarked_wire": sorted(on_wire.keys() - faults),
        "duplicate_wire": sorted(rid for rid, count in on_wire.items() if count != 1),
        "forwarded": sorted(r["request_id"] for r in wire if r["forwarded"]),
        "not_unknown": sorted(q for q in faults if routes.get(q, {}).get("outcome") != "OUTCOME_UNKNOWN"),
    }
    if any(fault_errors.values()):
        return fault_errors, faults, set()
    blocked = {rid for rid, route in routes.items()
               if route["outcome"] == "BREAKER_OPEN" and before <= stamp(route["line_time"]) < after}
    return fault_errors, faults, blocked


def can_recover(probe, proof):
    return (probe["submit"]["status"] == 202 and probe["polls"][-1]["status"] == 200
            and probe["polls"][-1]["body"]["status"] == "SUCCEEDED"
            and probe.get("redeem", {}).get("status") == 200 and probe.get("readback", {}).get("status") == 200
            and probe["redeem"]["body"] == probe["readback"]["body"]
            and proof["claim"] is not None and proof["redemption"] is not None
            and sum(proof["buckets"].values()) == 0 and not any(proof["violations"].values()) and not proof["errors"])


def review_arm(out):
    inputs = read(out / "inputs.json")
    work = out / "d2"
    plan = read(work / "plan.json")
    snapshot = read(work / "database.json")
    fixtures = read(work / "fixtures.json")
    rechecks = read(work / "rechecks.json")
    replies = read(work / "responses.json")
    faults_active = read(work / "fault-end-redis.json")
    drained_active = read(work / "drain-redis.json")
    invalid, violations = [], []
    if plan["logical_sha256"] != inputs["logical_sha256"]:
        invalid.append("实际计划摘要不符")
    key = lambda r: (r["kind"], r.get("request_id", r.get("request_no")))
    if Counter(map(key, replies)) != Counter(map(key, plan["rows"])) or any(not r["sent"] for r in replies):
        invalid.append("发生器缺发或回执集合不完整")
    sent = [row for row in replies if row["sent"]]
    claims = {r["request_id"]: r for r in sent if r["kind"] == "claim"}
    utc_offset = read(out / "window.json")["epoch_offset_ns"]
    start, stop = (int(ms) * 10**6 for ms in (out / "window-ms.txt").read_text().splitlines())
    bounds = [("pre", start - inputs["case"]["offset"] * 10**9, start),
              ("fault", start, stop), ("recovery30", stop, stop + 30 * 10**9)]
    grouped = {name: [r for r in sent if lo <= stamp(r["sent_at"]) < hi] for name, lo, hi in bounds}
    phases = {name: window_summary(rows) for name, rows in grouped.items()}
    wire = [json.loads(line) for line in (out / "wire.jsonl").read_text().splitlines()]
    records = list(events(work / "app.log"))
    breaker, = [r["breaker_id"] for r in records if r["event"] == "d2_breaker"]
    transitions = [{"to": r["to"], "at_ms_from_fault": (int(r["mono_ns"]) + utc_offset - start) / 1e6,
                    "failures": int(r["failures"]), "samples": int(r["samples"])}
                   for r in records if r["event"] == "dependency_transition" and r["breaker_id"] == breaker]
    dispatch = {r["claim_request_id"]: r for r in records
                if r["event"] == "d2_reserve_dispatch" and r["claim_request_id"] in claims}
    routes = {r["claim_request_id"]: r for r in records
              if r["event"] == "claim_entry_outcome" and r["claim_request_id"] in claims}
    counts, fault_ids, blocked = cohort_errors(wire, dispatch, routes, start, stop)
    if any(counts.values()):
        invalid.append("故障窗的原号、发送或超时事件缺失")
    if not wire:
        invalid.append("故障窗口没有真正收到预占命令")
    if not start <= faults_active["at_ns"] <= stop or faults_active["server"] != drained_active["server"]:
        invalid.append("故障期间快照缺失或 Redis 实例变化")
    if any(r["cpu"] != [10, 11] for r in read(work / "admission.json")) or read(out / "sink-cpus.json") != [10, 11]:
        invalid.append("采集或故障代理没有绑定预期 CPU")

    rechecked = {r["request_id"]: r for r in rechecks if r["kind"] == "claim"}
    all_blocked = {rid for rid, r in routes.items() if r["outcome"] == "BREAKER_OPEN"}
    for rid, row in claims.items():
        status, code = row["status"], reply_code(row)
        if rid in fault_ids:
            if status != 503 or code != "OUTCOME_UNKNOWN" or rechecked.get(rid, {}).get("status") != 404:
                violations.append([rid, "实际超时未返回未知或原号查回异常"])
        elif rid in all_blocked:
            if status != 503 or code != "BUSY" or rid in dispatch:
                violations.append([rid, "本地拒绝仍有发送或回执异常"])
        elif status != 202:
            violations.append([rid, "正常预占未返回 202", status, code])
    rejected = fault_ids | all_blocked
    for name, observed in (("主库申请", snapshot["claims"]), ("故障窗 Redis 在途", faults_active["active"]),
                           ("排空后 Redis 在途", drained_active["active"])):
        if matched := rejected.intersection(observed):
            violations.append([name, sorted(matched)])
    if any(r["status"] != 200 for r in sent if r["kind"] == "redeem"):
        violations.append("核销出现非 HTTP 200")
    if errors := inspect_receipts(sent + rechecks, snapshot):
        violations.append(errors)
    try:
        accepted, _, redeemed = reconcile_business(work, plan, fixtures["activity"],
                         {k: q for k, q in fixtures["initial"].items() if k.startswith(f'{fixtures["activity"]}/')},
                         replies, snapshot, rechecks=rechecks)
        if accepted != {rid for rid, row in claims.items() if row["status"] == 202}:
            violations.append("主库受理集合与 HTTP 202 集合不同")
    except ReconciliationError as error:
        violations.append(str(error))
        accepted, redeemed = set(), None
    if (not read(work / "drain.json")["drained"] or not read(work / "broker-drain.json")["zero_lag"]
            or drained_active["active"]):
        violations.append("MySQL、MQ 或 Redis 在途未排空")
    if not can_recover(read(work / "probe.json"), read(work / "probe-db.json")):
        violations.append("停压后新用户领券、核销和回查未通过")
    first_open = next((t["at_ms_from_fault"] for t in transitions if t["to"] == "OPEN"), None)
    duration = (stop - start) / 1e6
    close_delay = next((t["at_ms_from_fault"] - duration for t in transitions
                        if t["to"] == "CLOSED" and t["at_ms_from_fault"] >= duration), None)
    if inputs["arm"] == "enabled" and (not blocked or first_open is None or not 0 <= first_open < duration
                                        or close_delay is None):
        invalid.append("缺少故障窗打开、实际拦截或解除故障后关闭的证据")
    if inputs["arm"] == "bypass" and (all_blocked or transitions):
        invalid.append("旁路组新预占熔断器发生了状态转换或拒绝")
    restored = {rid for rid, call in dispatch.items() if int(call["at_ms"]) * 10**6 >= stop and rid in accepted}
    grant = [stamp(r["confirmed_at"]) for r in records if r["event"] == "claim_terminal_confirmed"
             and r.get("first_completion") == "true" and r["claim_request_id"] in restored]
    if not grant:
        violations.append("解除故障后没有新的正式申请发券")
    wire_first = min((r["received_ns"] for r in wire), default=start)
    first_open_from_wire = first_open - (wire_first - start) / 1e6 if first_open is not None else None
    timeout_first = min((stamp(routes[rid]["line_time"]) for rid in fault_ids if rid in routes), default=None)
    first_open_from_timeout = (first_open - (timeout_first - start) / 1e6
                               if first_open is not None and timeout_first is not None else None)
    first_normal_reply = min((stamp(routes[rid]["line_time"]) for rid in restored
                              if routes.get(rid, {}).get("outcome") == "NEW_RESERVATION"), default=None)
    return dict(invalid=invalid, violations=violations, route_errors=counts, arm=inputs["arm"],
                planned=dict(Counter(r["kind"] for r in plan["rows"])),
                sent=dict(Counter(r["kind"] for r in sent)), phases=phases,
                planned_at_fault=inputs["case"]["claim_rate"] * inputs["case"]["duration"],
                requests_at_fault=sum(r["kind"] == "claim" for r in grouped["fault"]),
                wire_at_fault=len(wire), blocked_at_fault=len(blocked), blocked_total=len(all_blocked),
                half_open_fault=sum(dispatch[rid]["phase"] == "HALF_OPEN" for rid in fault_ids),
                timeout_p99_ms=p99(claims, fault_ids), blocked_p99_ms=p99(claims, blocked),
                first_open_ms=first_open, first_wire_to_open_ms=first_open_from_wire,
                first_timeout_to_open_ms=first_open_from_timeout,
                close_after_fault_ms=close_delay, first_grant_after_fault_ms=(min(grant)-stop)/1e6 if grant else None,
                first_reserve_after_fault_ms=(first_normal_reply-stop)/1e6 if first_normal_reply is not None else None,
                transitions=transitions, accepted=len(accepted), redeemed=redeemed)


def review_pair(out):
    order = read(out / "order.json")
    arms = {arm: review_arm(out / arm) for arm in order}
    inputs = [read(out / arm / "inputs.json") for arm in order]
    shared = ("case", "jar_sha256", "logical_sha256", "config", "source")
    same = {k: inputs[0][k] == inputs[1][k] for k in shared}
    attempts = {arm: arms[arm]["wire_at_fault"] for arm in order}
    valid = all(same.values()) and not any(v["invalid"] or v["violations"] for v in arms.values())
    return dict(valid_pair=valid, order=order, same=same, arms=arms,
                wire_reduction_percent=100 * (1 - attempts["enabled"] / attempts["bypass"]) if valid else None)
