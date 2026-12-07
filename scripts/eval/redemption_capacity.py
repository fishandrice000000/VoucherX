"""016-1 健康发券下的首次核销摸底。各档复用 013-18 种子 131705 的抢券序列。"""

from bisect import bisect_left
from collections import Counter
from statistics import mean
import json

from arrival_replay import rows_digest
from evidence import inspect_receipts, percentile

RATES = (10, 60, 120, 240)
# 历史 180 秒内，各个 30 秒窗起发且在同窗证实提交的新券张数。
REFERENCE_GRANTS = (6255, 7217, 4775, 7742, 6538, 4522)
SOURCE_DIGEST = "860eaee6f8e6c2196eaea2b2da2105e7ab2a786a45f00b41830ee32a49692a6f"


def validate_steps(plans):
    """验证四档只替换正式段核销输入，池与账号预算和已批准的档位一致。"""
    base = plans[0]
    fixed = ("fixtures", "effective_app", "load", "measurement", "probes", "targets", "run_environment",
             "steady_thresholds", "observation", "fixture_plan")
    for rate, plan in zip(RATES, plans, strict=True):
        replay = plan.get("arrivals", {})
        if (replay.get("sha256") != SOURCE_DIGEST or replay.get("peak_redemption_rate") != rate
                or replay["claim_sha256"] != base["arrivals"]["claim_sha256"]
                or replay["planned_redemptions"] != 1500 + 180 * rate
                or any(plan[key] != base[key] for key in fixed)):
            raise ValueError(f"核销 {rate}/s 的冻结输入或档间控制变量不一致")
    app = base["effective_app"]
    expected = {"spring.datasource.hikari.minimum-idle": 32, "spring.datasource.hikari.maximum-pool-size": 40,
                "voucherx.redemption.database.minimum-idle": 0, "voucherx.redemption.database.maximum-pool-size": 4,
                "voucherx.redemption.database.shared": False, "voucherx.claim.delivery.consumer-concurrency": 18,
                "voucherx.claim.max-bucket-attempts": 16, "voucherx.claim.admission.adaptive": True,
                "voucherx.audit.enabled": False, "voucherx.claim.first-check-delay": "5s",
                "voucherx.claim.delivery.scan-delay": "1s", "voucherx.claim.delivery.retry-batch": 32,
                "voucherx.claim.delivery.retry-interval": "10s"}
    if (any(app.get(k, {}).get("value") != value for k, value in expected.items())
            or base["fixture_plan"]["accounts"] != 120700 or base["fixture_plan"]["redemption_coupons"] != 44700
            or base["fixtures"]["buckets"] != 128 or not base["observation"]["verify_trial_inputs"]
            or not all(base["probes"][k] for k in ("grant", "pool_leases", "jvm_pauses"))):
        raise ValueError("核销摸底的应用配置、预置数据或开场预检与基线不符")


def driver_window(rows, start, end):
    """分别统计计划、实际起发及槽位占用。实际起发与线程提交之间的时间仍计入起发迟到。"""
    duration = end - start
    result = {}
    for kind in ("claim", "redeem"):
        planned = [r for r in rows if r["kind"] == kind and start <= r["offset"] < end]
        sent = [r for r in rows if r["kind"] == kind and r["sent"] and start <= r["start_s"] < end]
        lag = percentile([(r["start_s"] - r["offset"]) * 1000 for r in sent])
        result[kind] = {"planned": len(planned), "sent": len(sent), "planned_per_s": len(planned) / duration,
                        "sent_per_s": len(sent) / duration, "start_lag_p99_ms": lag,
                        "sent_from_previous_window": sum(r["offset"] < start for r in sent),
                        "started_after_window": sum(r["sent"] and r["start_s"] >= end for r in planned),
                        "omissions": dict(Counter(r["omission_reason"] for r in planned if not r["sent"]))}
    events = []
    for row in rows:
        if row["sent"] and row["done_s"] >= start and row["submitted_s"] < end:
            events.extend(((row["submitted_s"], 1), (row["done_s"], -1)))
    used = peak = 0
    for at, increment in sorted(events):
        used += increment
        if start <= at < end:
            peak = max(peak, used)
    already_used = sum(r["sent"] and r["submitted_s"] < start <= r["done_s"] for r in rows)
    result["inflight_peak"] = max(peak, already_used)
    return result


def redemption_window(redeems, verified, start, end):
    """分窗按 HTTP 首次成功回执完成归属，按实际起发保留带出和期末在途。"""
    done = [r for r in redeems if r["request_no"] in verified and start <= r["done_s"] < end]
    started = [r for r in redeems if start <= r["start_s"] < end]
    return {"completed": len(done), "completed_tps": len(done) / (end - start),
            "carry_in": [r["request_no"] for r in done if r["start_s"] < start],
            "carry_out": [r["request_no"] for r in started if r["request_no"] in verified and r["done_s"] >= end],
            "inflight_at_end": sum(r["start_s"] < end <= r["done_s"] for r in redeems)}


def valley_recovery(evidence, stage):
    """按确认时间跟踪峰末遗留及谷内新增，采用现行手册的排空或持续消化口径。"""
    start = evidence.origin + stage["start_seconds"]
    end = start + stage["seconds"]
    pending = {k: evidence.terminals[k] for k, at in evidence.acceptances.items()
               if k in evidence.terminals and at < start <= evidence.terminals[k]}
    new_starts = sorted(a for a in evidence.acceptances.values() if start <= a < end)
    new_ends = sorted(evidence.terminals[k] for k, a in evidence.acceptances.items()
                      if start <= a < end and k in evidence.terminals)
    blocks = []
    previous = len(pending)
    for boundary in range(10, stage["seconds"] + 1, 10):
        at = start + boundary
        left = sum(t >= at for t in pending.values())
        # 用逐秒时点还原该段新增待发的均值，避免单个采样点决定恢复结论。
        levels = [bisect_left(new_starts, at - offset) - bisect_left(new_ends, at - offset)
                  for offset in range(10)]
        blocks.append({"end_s": boundary, "legacy_left": left, "legacy_completed": previous - left,
                       "new_pending": levels[0], "mean_new_pending": mean(levels)})
        previous = left
    tail = blocks[-4:]
    growing = all(a["new_pending"] < b["new_pending"] and a["mean_new_pending"] < b["mean_new_pending"]
                  for a, b in zip(tail, tail[1:]))
    progressing = all(b["legacy_completed"] > 0 for b in blocks[-3:])
    paired = len(evidence.pairs["paired_ms"]) == len(evidence.accepted)
    if not paired:
        reason = "missing_pairs"
    elif growing:
        reason = "new_pending_growing"
    elif not pending:
        reason = "no_legacy"
    elif previous == 0:
        reason = "cleared"
    else:
        reason = "progressing" if progressing else "stalled"
    return {"confirmed": None if not paired else not growing and (previous == 0 or progressing), "reason": reason,
            "peak_end_pending": len(pending), "segments": blocks,
            "cleared_after_s": float(max(pending.values()) - start) if pending and previous == 0 else None}


def logical_plan_matches(work, evidence, options):
    """同时核对归档发送计划和每一条发生器回执的输入字段，保留同刻抢券顺序。"""
    plan = json.loads((work / "plan.json").read_bytes())
    logical, expected = [], {}
    for row in plan["rows"]:
        item = dict(row)
        if item["kind"] == "claim":
            item["activity"] = item["logical_activity"]
        logical.append(item)
        expected[(row["kind"], row["seq"])] = row
    if not (len(expected) == len(logical) == len(evidence.responses)
            and rows_digest(logical) == plan["logical_sha256"] == options.workload.logical_sha256):
        return False
    for r in evidence.responses:
        original = expected.pop((r["kind"], r["seq"]), None)
        if original is None or any(r.get(k) != value for k, value in original.items()):
            return False
    return not expected


def score_capacity(work, evidence, options, failures, invalid):
    """计算准许升档的业务与计量结果，原指标分段、对账与排空仍由通用评测执行。"""
    rate = options.arrivals["peak_redemption_rate"]
    if not logical_plan_matches(work, evidence, options):
        invalid.add("redemption_plan_mismatch")
    preflight = json.loads((work / "fixture-preflight.json").read_bytes())
    if not preflight.get("passed") or not preflight["checks"].get("eligible_preissued_coupons"):
        invalid.add("redemption_fixture")
    sent = [r for r in evidence.sent if r["kind"] == "redeem"]
    errors = inspect_receipts(sent, evidence.snapshot)
    numbers = Counter(r["request_no"] for r in sent)
    coupons = Counter(r["coupon"] for r in sent)
    verified = {r["request_no"] for r in sent if r["status"] == 200 and r["request_no"] not in errors
                and numbers[r["request_no"]] == coupons[r["coupon"]] == 1}
    if len(numbers) != len(sent) or len(coupons) != len(sent) or errors:
        failures.add("correctness")
    formal = {"role": "burst", "name": "formal", "start_seconds": 90, "end_seconds": 270,
              "claim_rate": 38543 / 180, "redemption_rate": rate, "grant_rate_min": 200}
    warmup = evidence.window({**formal, "name": "warmup", "role": "warmup", "start_seconds": 0,
                              "end_seconds": 90, "redemption_rate": 10, "grant_rate_min": 0})
    failures.update(f"warmup:{k}" for k, ok in warmup["checks"].items() if ok is False)
    invalid.update(f"warmup:{k}" for k in warmup["invalid"])
    windows = []
    for index, (start, end) in enumerate([(90, 270), *((s, s + 30) for s in range(90, 270, 30))]):
        row = evidence.window(formal, start, end)
        red = redemption_window(sent, verified, start, end)
        driver = driver_window(evidence.responses, start, end)
        current = sum(activity["current_cohort_grants"] for activity in row["activity_metrics"].values())
        samples = [s for s in evidence.admission if start <= s["at_s"] < end]
        begin = evidence.origin + start
        stop = evidence.origin + end
        net = sum(begin <= at < stop for at in evidence.acceptances.values()) - sum(
            begin <= at < stop for at in evidence.terminals.values())
        floor = 36000 if index == 0 else (REFERENCE_GRANTS[index - 1] * 95 + 99) // 100
        if current < floor:
            failures.add(f"window:{start}-{end}:grant_count")
        if red["completed"] * 100 < rate * (end - start) * 99:
            failures.add(f"window:{start}-{end}:redemption_completions")
        invalid.update(f"window:{start}-{end}:{k}" for k in row["invalid"])
        for kind in ("claim", "redeem"):
            sent_lag = driver[kind]["start_lag_p99_ms"]
            if driver[kind]["omissions"] or sent_lag is None or sent_lag > 20:
                invalid.add(f"window:{start}-{end}:{kind}_driver")
        windows.append({"start_s": start, "end_s": end, "current_grants": current, "minimum_grants": floor,
                        "current_grant_tps": current / (end - start), "total_grant_tps": row["grant_tps"],
                        "carry_in_grants": row["carry_in_grants"], "uncertain_grants": row["uncertain_grants"],
                        "accepted": row["accepted_cohort"], "overload_rejections": row["overload_rejections"],
                        "entry_by_activity": row["activity_metrics"], "redemption": red, "driver": driver,
                        "redemption_success": row["redemption_success"], "redemption_p99_ms": row["redemption_p99_ms"],
                        "pending_mean": mean(s["pending"] for s in samples if s["pending"] is not None)
                        if any(s["pending"] is not None for s in samples) else None,
                        "oldest_pending_peak_s": row["oldest_pending_peak_s"], "accepted_minus_terminal": net})
    full, *blocks = windows
    tail = blocks[-3:]
    if (all(b["accepted_minus_terminal"] > 0 and b["pending_mean"] is not None for b in tail)
            and tail[0]["pending_mean"] < tail[1]["pending_mean"] < tail[2]["pending_mean"]):
        failures.add("sustained_pending_growth")
    rates = {"planned_redemption_per_s": rate, "sent_redemption_per_s": full["driver"]["redeem"]["sent_per_s"],
             "completed_redemption_tps": full["redemption"]["completed_tps"],
             "minimum_30s_redemption_tps": min(w["redemption"]["completed_tps"] for w in blocks),
             "current_grant_tps": full["current_grant_tps"],
             "minimum_30s_current_grant_tps": min(w["current_grant_tps"] for w in blocks)}
    try:
        diagnostics = diagnostic_seconds(work, evidence, verified)
    except (OSError, KeyError, ValueError, TypeError) as error:
        diagnostics = {"error": str(error)}
    return {"rates": rates, "warmup": warmup, "formal": full, "windows": blocks, "diagnostics": diagnostics}


def diagnostic_seconds(work, evidence, verified):
    """将正式 180 秒的业务计数、两池采样、租约和主库等待对到同一时间轴，缺样单列。"""
    seconds = [{"second": i, "pool_samples": {}, "pool_leases": {}, "claim_accepted": 0, "claim_terminal": 0,
                "redeem_sent": 0, "redeem_completed": 0, "driver_lag_ms": [], "omissions": Counter()}
               for i in range(180)]
    start_ns = int((evidence.origin + 90) * 10**9)

    def point(at_ns):
        index = (at_ns - start_ns) // 10**9
        return seconds[index] if 0 <= index < len(seconds) else None

    for key, times in (("claim_accepted", evidence.acceptances), ("claim_terminal", evidence.terminals)):
        for timestamp in times.values():
            if (row := point(int(timestamp * 10**9))) is not None:
                row[key] += 1
    for r in evidence.responses:
        if not r["sent"]:
            if 90 <= r["offset"] < 270:
                seconds[int(r["offset"]) - 90]["omissions"][r["omission_reason"]] += 1
            continue
        if 90 <= r["start_s"] < 270:
            row = seconds[int(r["start_s"]) - 90]
            row["driver_lag_ms"].append((r["start_s"] - r["offset"]) * 1000)
            row["redeem_sent"] += int(r["kind"] == "redeem")
        if r["kind"] == "redeem" and r["request_no"] in verified and 90 <= r["done_s"] < 270:
            seconds[int(r["done_s"]) - 90]["redeem_completed"] += 1
    for row in seconds:
        row["start_lag_p99_ms"] = percentile(row.pop("driver_lag_ms"))
    for sample in evidence.admission:
        if 90 <= sample["at_s"] < 270:
            seconds[int(sample["at_s"]) - 90]["admission"] = {k: sample.get(k) for k in (
                "rate", "paused", "pending", "oldest_pending_seconds", "sample.age.seconds")}
    for a, b in zip(evidence.cpu, evidence.cpu[1:]):
        row = point(b["wall_ns"])
        dt = (b["monotonic_ns"] - a["monotonic_ns"]) / 1e9
        if row is not None and dt > 0:
            for process in ("mysql", "driver"):
                first, last = a["cpu_seconds"].get(process), b["cpu_seconds"].get(process)
                if first is not None and last is not None:
                    row[process + "_cpu_pct_one_core"] = 100 * (last - first) / dt

    def lines(name):
        with (work / name).open() as stream:
            for line in stream:
                yield json.loads(line)

    previous = {}
    for sample in lines("grant-diagnostics.jsonl"):
        data = sample.get("data") or {}
        if sample["status"] != 200 or not data.get("ready"):
            continue
        row = point(data["localAtMs"] * 10**6)
        for name, pool in data["pools"].items():
            prior = previous.get(name)
            previous[name] = pool
            keys = ("active", "idle", "max", "pending", "acquireCount", "acquireNanos", "timeouts")
            if row is None or not prior or not all(k in pool and k in prior for k in keys):
                continue
            totals = row["pool_samples"].setdefault(name, Counter())
            totals["samples"] += 1
            totals["full_samples"] += int(pool["active"] == pool["max"])
            totals["waiting_samples"] += int(pool["pending"] > 0)
            totals["full_and_waiting"] += int(pool["active"] == pool["max"] and pool["pending"] > 0)
            totals["active_peak"] = max(totals["active_peak"], pool["active"])
            totals["waiters_peak"] = max(totals["waiters_peak"], pool["pending"])
            for k in ("acquireCount", "acquireNanos", "timeouts"):
                totals[k] += pool[k] - prior[k]

    lease = json.loads((work / "pool-leases.json").read_bytes())
    for row in seconds:
        stages = lease["seconds"].get(str(row["second"]), {})
        row["pool_leases"] = {stage: {k: counters[k] for k in ("borrowed", "returned", "waitNs", "heldNs", "commitNs")}
                              for stage, counters in stages.items()}
    previous = None
    for sample in lines("mysql-waits.jsonl"):
        values = sample.get("data")
        if not values:
            continue
        row = point(sample["observed_ns"])
        if previous and row is not None:
            row["mysql_locks"] = {"waiting": values["innodb_row_lock_current_waits"],
                                  "count_delta": values["innodb_row_lock_waits"] - previous["innodb_row_lock_waits"],
                                  "time_delta_ms": values["innodb_row_lock_time"] - previous["innodb_row_lock_time"]}
        previous = values
    missing = {k: [r["second"] for r in seconds if not r.get(k) and r.get(k) != 0]
               for k in ("mysql_cpu_pct_one_core", "driver_cpu_pct_one_core", "mysql_locks", "admission", "pool_leases")}
    for name in ("ordinary", "redemption"):
        missing[name + "_pool_samples"] = [r["second"] for r in seconds if name not in r["pool_samples"]]
    return {"seconds": seconds, "missing_seconds": {k: v for k, v in missing.items() if v}}
