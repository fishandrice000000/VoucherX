"""离线从请求计划、SQL 事件、回执及主库快照重新裁定 D1。"""
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/eval"))
from evidence import claim_receipt_error, inspect_receipts, percentile, reply_code

READY = "01800000-0000-4000-8000-000000000008"
FORMAL = 120000
READS = ("request_sql", "activity_sql")


def read(work, name):
    return json.loads((work / (name + ".json")).read_text())


def plan_hash(rows):
    logical = [dict(row, activity=1) for row in rows]
    return hashlib.sha256(json.dumps(logical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def read_entries(path):
    entries = defaultdict(list)
    with path.open() as stream:
        for line in stream:
            rid, *fields = line.rstrip().split(",")
            events = defaultdict(list)
            for field in fields:
                name, at = field.split("@")
                events[name].append(int(at))
            entries[rid].append(events)
    return entries


def check_probe(probe, db, remaining):
    claim = probe["claim"]
    reads = [claim | poll | {"method": "GET"} for poll in probe["polls"] if poll["status"] == 200]
    if (probe["submit"]["status"] != 202 or not reads or reads[-1]["body"]["status"] != "SUCCEEDED"
            or probe.get("redeem", {}).get("status") != 200 or probe.get("readback", {}).get("status") != 200
            or probe["redeem"]["body"] != probe["readback"]["body"] or sum(db["stock"].values()) != remaining - 1):
        return False
    redemption = probe["redemption"]
    if redemption["coupon"] != reads[-1]["body"]["coupon"]["id"]:
        return False
    receipts = [claim | probe["submit"], *reads, redemption | probe["redeem"],
                redemption | probe["readback"] | {"method": "GET"}]
    snapshot = dict(claims={claim["request_id"]: db["claim"]}, violations=db["violations"],
                    redemptions={redemption["request_no"]: db["redemption"]})
    return not inspect_receipts(receipts, snapshot)


def quantify(arm, planned, replies, entries, db, rechecks, origin_ms):
    invalid, violations = [], []
    totals, outcomes, routes = Counter(), Counter(), Counter()
    seconds = defaultdict(Counter)
    latency = defaultdict(list)
    received = granted = 0
    plan = {r["request_id"]: r for r in planned}
    for r in planned:
        seconds[int(round((r["offset"] - 90) * 1000)) // 1000]["planned"] += 1
    seen = set()
    for row in replies:
        rid = row["request_id"]
        wanted = plan.get(rid)
        if rid in seen or not wanted or any(row[k] != wanted[k] for k in ("activity", "user", "seq")):
            invalid.append([rid, "回执与唯一计划不符"])
            continue
        seen.add(rid)
        if not row["sent"]:
            invalid.append([rid, "发生器漏发"])
            continue
        lag = row["start_s"] - row["offset"]
        if abs(row["offset"] - (wanted["offset"] - 90)) > 1e-6 or abs(lag) > 0.100:
            invalid.append([rid, "实际发送偏离计划超过 100ms 或回执计划时间错误"])
        sec = int(row["start_s"])
        seconds[sec]["sent"] += 1
        stored = db["claims"].get(rid)
        if stored:
            granted += int(stored["status"] == "SUCCEEDED")
            if (stored["user"] != row["user"] or stored["activity"] != row["activity"]
                    or stored["status"] != "SUCCEEDED" or not stored["coupon"]
                    or stored["coupon_source"] != rid.replace("-", "").upper()
                    or stored["coupon_user"] != row["user"] or stored["coupon_activity"] != row["activity"]):
                violations.append([rid, "申请与原号、用户券或终态不符"])
        if row["status"] == 202:
            if error := claim_receipt_error(row, stored):
                violations.append([rid, error])
            label = "accepted"
        elif row["status"] == 503 and reply_code(row) == "BUSY":
            if stored:
                violations.append([rid, "明确拒绝仍有主库申请"])
            label = "busy"
        elif row["status"] is None or reply_code(row) == "OUTCOME_UNKNOWN":
            label = "unknown"
            checked = rechecks.get(rid, {})
            if stored:
                if (checked.get("status") != 200 or (checked.get("body") or {}).get("status") != "SUCCEEDED"
                        or claim_receipt_error(row | checked | {"method": "GET"}, stored)):
                    violations.append([rid, "未知结果与主库或原号查回不符"])
            elif checked.get("status") != 404:
                invalid.append([rid, "原号结果未核清"])
        else:
            label = "unexpected"
            invalid.append([rid, "计划外 HTTP 结果", row["status"], reply_code(row)])
        outcomes[label] += 1
        elapsed = 1000 * (row["done_s"] - row["start_s"])
        latency[label].append(elapsed)
        observed = entries.get(rid, [])
        if len(observed) != 1 or len(observed[0].get("enter", [])) != 1:
            invalid.append([rid, "入口证据缺失或重复"])
            continue
        received += 1
        trace = observed[0]
        for kind in ("enter", *READS):
            for at in trace.get(kind, []):
                seconds[(at - origin_ms) // 1000][kind] += 1
                totals[kind] += 1
        for kind in ("hot", "cold", "maybe", "negative"):
            routes[kind] += len(trace.get(kind, []))
        if arm == "current" and not (len(trace.get("maybe", [])) + len(trace.get("negative", [])) == 1
                                    and len(trace.get("hot", [])) + len(trace.get("cold", [])) == 1):
            invalid.append([rid, "健康新号缺少唯一的过滤器与路由证据"])
        if row["status"] == 503 and label == "busy" and not (trace.get("token") or trace.get("guard")):
            invalid.append([rid, "BUSY 缺少限流原因"])
        if trace.get("guard"):
            outcomes["guard"] += 1
        if trace.get("token"):
            outcomes["token"] += 1
            if label == "busy":
                latency["token"].append(elapsed)
            if label not in ("busy", "unknown"):
                violations.append([rid, "令牌耗尽与客户端结果不符"])
            if stored:
                violations.append([rid, "令牌耗尽却写入申请"])
            if arm == "old" and [len(trace.get(k, [])) for k in READS] != [1, 1]:
                invalid.append([rid, "旧版拒绝缺少两次前置读"])
            if arm == "current" and trace.get("hot") and trace.get("negative"):
                outcomes["hot_negative_token"] += 1
                if any(trace.get(k) for k in READS):
                    violations.append([rid, "新版热路由可信阴性拒绝仍执行前置读"])
    sent = sum(s["sent"] for s in seconds.values())
    if seen != plan.keys() or sent != len(planned):
        invalid.append(["formal", "计划与实发集合不一致"])
    return dict(planned=len(planned), sent=sent, received=received, granted=granted, outcomes=dict(outcomes),
                routes=dict(routes), sql={k: totals[k] for k in READS},
                sql_per_10000={k: totals[k] * 10000 / sent if sent else None for k in READS},
                latency_ms={k: {"n": len(v), "p95": percentile(v, .95), "p99": percentile(v)} for k, v in latency.items()},
                seconds={str(k): dict(v) for k, v in sorted(seconds.items())}, invalid=invalid, violations=violations)


def pool_metrics(work, key):
    data = read(work, "metrics-" + key)["pools"]["voucherx-ordinary"]
    return {name: {v["statistic"]: v["value"] for v in data[name]} for name in ("acquire", "timeout")}


def review(work, arm):
    plan = read(work, "plan")
    formal = [row for row in plan["rows"] if row["phase"] == "steady"]
    window = read(work, "window")
    origin = round(datetime.fromisoformat(window["window_start_at"]).timestamp() * 1000)
    db = read(work, "database")
    entries = read_entries(work / "entries.csv")
    result = quantify(arm, formal, read(work, "responses"), entries, db, read(work, "rechecks"), origin)
    invalid, violations = result["invalid"], result["violations"]
    result["plan_sha256"] = plan_hash(plan["rows"])
    if len(formal) != FORMAL or result["plan_sha256"] != plan["logical_sha256"]:
        invalid.append("物理计划无法复原冻结的 12 万笔发流计划")
    ready = entries.get(READY, [])
    if (len(ready) != 2 or len(ready[0].get("activity_sql", [])) != 1
            or len(ready[1].get("request_sql", [])) != 1):
        invalid.append("开场冷读和已受理原号的 SQL 阳性对照未命中")
    if not result["outcomes"].get("accepted") or not result["outcomes"].get("token"):
        invalid.append("缺少两类客户端样本")
    if arm == "current" and not result["outcomes"].get("hot_negative_token"):
        invalid.append("新版热路由、阴性、令牌耗尽窗口无样本")
    before_stock = sum(read(work, "stock-before").values())
    remaining = sum(read(work, "stock-after").values())
    if before_stock - remaining != result["granted"] or any(db["violations"].values()):
        violations.append("正式段扣库存与发券数或全库业务不变量不符")
    result["stock_debit"] = before_stock - remaining
    drain = read(work, "drain")
    if drain["active_requests"] or not all(drain.get(k) for k in ("drained", "zero_lag")):
        violations.append("待发或 MQ 积压未排空")
    if not check_probe(read(work, "probe"), read(work, "probe-db"), remaining):
        violations.append("独立用户领券、核销或查回失败")
    samples = read(work, "admission")
    steady = [s for s in samples if 0 <= s["at_s"] < 120]
    if (not steady or any(s.get("waiters") is None or s.get("paused") is None
                          or s.get("collector_cpus") != [10, 11] for s in steady)):
        invalid.append("缺少普通池或积压采样")
    result["sampled_rates"] = dict(Counter(str(s.get("rate")) for s in steady))
    if any(s.get("rate") != 210 for s in steady if s.get("paused") == 0):
        invalid.append("放行期间的实际令牌速率与固定 210/s 不符")
    result["paused_samples"] = sum(s.get("paused") == 1 for s in steady)
    before, after = pool_metrics(work, "before"), pool_metrics(work, "after")
    n = after["acquire"]["COUNT"] - before["acquire"]["COUNT"]
    elapsed = after["acquire"]["TOTAL_TIME"] - before["acquire"]["TOTAL_TIME"]
    result["pool"] = dict(borrows=n, mean_wait_ms=1000 * elapsed / n if n else None,
                          peak_sampled_waiters=max((s["waiters"] for s in steady if s["waiters"] is not None), default=None),
                          timeouts=after["timeout"]["COUNT"] - before["timeout"]["COUNT"])
    return result


def pair_report(out):
    arms = {arm: review(out / arm / "d1", arm) for arm in ("old", "current")}
    old, new = arms.values()
    configs = {arm: read(out / arm / "d1", "app-config") for arm in arms}
    a, b = (c["effective_app"] for c in configs.values())
    mismatch = sorted(k for k in a.keys() & b.keys() if a[k] != b[k])
    for k in ("load", "fixtures", "run_environment"):
        if configs["old"][k] != configs["current"][k]:
            mismatch.append(k)
    valid = (not mismatch and not any(r["invalid"] or r["violations"] for r in arms.values())
             and old["plan_sha256"] == new["plan_sha256"])
    return dict(valid_pair=valid, different_settings=mismatch, arms=arms, saved_sql_per_10000={
        k: old["sql_per_10000"][k] - new["sql_per_10000"][k] for k in READS} if valid else None)
