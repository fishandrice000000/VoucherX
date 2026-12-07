"""从逐笔回执评估分阶段负载，保留跨阶段终态、拒绝归因和恢复证据。"""

from bisect import bisect_left
from collections import Counter, defaultdict
from decimal import Decimal
from fractions import Fraction
import json
import math
from statistics import mean

from grant_pacing import pacing_evidence
from redemption_capacity import score_capacity, valley_recovery
from evidence import (ReconciliationError, accepted_ids, activity_rejections, confirmation_times, epoch_seconds,
                      events, grant_window, inspect_receipts, pair_confirmation_times, percentile,
                      reconcile_business, reply_code, unresolved_claims)


# 变速场景使用各阶段的业务门槛；正确性、最终排空和所有原计量项继续保留。
WINDOW_FAILURES = {"throughput", "entry_p99", "terminal_p99", "pending_growth",
                   "oldest_pending", "hard_protection", "redemption"}


def read(path):
    """读取已有归档，评估过程不回写原始证据。"""
    return json.loads(path.read_text())


def coverage(samples, start, end, interval, *, observed=False):
    """验证短阶段具有足够、连续且覆盖边界的样本，不套用整轮至少 55 点。"""
    points = [row for row in samples if start <= row["at_s"] < end
              and (not observed or row["at_s"] <= row.get("observed_at_s", row["at_s"]) < end)]
    times = [row["at_s"] for row in points]
    valid = (len(points) >= max(2, math.ceil((end - start) / interval * .9))
             and times == sorted(times) and len(set(times)) == len(times)
             and times[0] - start <= interval * 2 and end - times[-1] <= interval * 2
             and max((b - a for a, b in zip(times, times[1:])), default=0) <= interval * 2)
    return points, {"valid": bool(valid), "sample_count": len(points),
                    "first_s": times[0] if times else None, "last_s": times[-1] if times else None,
                    "maximum_gap_s": max((b - a for a, b in zip(times, times[1:])), default=None)}


def cpu_window(rows, cores, start, end, interval):
    """按实际服务组 CPU 累计计数计算阶段均值和相邻采样峰值。"""
    points, sampled = coverage(rows, max(0, start), end, interval)
    invalid = not sampled["valid"]

    def busy(left, right):
        nonlocal invalid
        result = {}
        for core in cores:
            a, b = left.get("cores", {}).get(core), right.get("cores", {}).get(core)
            if a is None or b is None:
                invalid = True
                return None
            total, idle, io, steal = [y - x for x, y in zip(a, b)]
            if total <= 0 or min(idle, io, steal) < 0 or idle + io + steal > total:
                invalid = True
                return None
            result[core] = 100 * (total - idle - io - steal) / total
        return result

    averages = busy(points[0], points[-1]) if len(points) >= 2 else None
    intervals = []
    for left, right in zip(points, points[1:]):
        values = busy(left, right)
        if values:
            intervals.append({"start_s": left["at_s"], "end_s": right["at_s"],
                              "service_cpu_pct": mean(values.values()), "per_cpu_pct": values})
    peak = max(intervals, key=lambda row: row["service_cpu_pct"]) if intervals else None
    return {"average_pct": mean(averages.values()) if averages else None,
            "per_cpu_average_pct": averages, "group_peak_pct": peak["service_cpu_pct"] if peak else None,
            "group_p95_pct": percentile([row["service_cpu_pct"] for row in intervals], .95),
            "peak_interval": peak, "coverage": {**sampled, "valid": not invalid}}


class Evidence:
    """一次读取本轮证据，为阶段与候选恢复窗口复用逐笔原始数据。"""

    def __init__(self, work, whole, options, observe):
        self.options, self.observe = options, observe
        self.origin = epoch_seconds(whole["window_start_at"])
        self.responses = read(work / "responses.json")
        self.sent = [row for row in self.responses if row["sent"]]
        self.snapshot = read(work / "database.json")
        self.records = list(events(work / "app.log"))
        self.ids = {row["request_id"] for row in self.responses if row["kind"] == "claim"}
        self.accepted = accepted_ids(self.snapshot, self.ids)
        self.acceptances, self.terminals = confirmation_times(self.records, self.accepted)
        self.pairs = pair_confirmation_times(self.acceptances, self.terminals, self.accepted)
        self.unknown = unresolved_claims(self.responses)
        self.first_sent = {}
        for row in sorted(self.sent, key=lambda item: item["start_s"]):
            if row["kind"] == "claim":
                self.first_sent.setdefault(row["request_id"], row["start_s"])
        self.entries = defaultdict(list)
        for row in self.records:
            if row["event"] == "claim_entry_outcome" and row.get("verify_only") == "false":
                self.entries[row.get("claim_request_id")].append(row)
        self.admission = read(work / "admission.json")
        self.cpu = [json.loads(line) for line in (work / "cpu.jsonl").read_text().splitlines()]
        self.cores = observe.cpu_groups(work)["service"]
        self.interval = options.observation.get("sample_interval_ms", 1000) / 1000
        self.thresholds = options.steady_thresholds

    def overload_reply(self, row):
        """仅接纳有同次服务端 OVERLOADED 证据的 BUSY，依赖故障不冒充限流。"""
        if row.get("status") != 503 or reply_code(row) != "BUSY":
            return False
        start = epoch_seconds(row["sent_at"]) if row.get("sent_at") else self.origin + Decimal(str(row["start_s"]))
        end = epoch_seconds(row["reply_at"]) if row.get("reply_at") else self.origin + Decimal(str(row["done_s"]))
        outcomes = {event["outcome"] for event in self.entries[row["request_id"]]
                    if start <= epoch_seconds(event["arrived_at"]) <= end}
        return outcomes == {"OVERLOADED"}

    def window(self, stage, start=None, end=None, *, allow_protection=None):
        """按实际起发划分请求；终态配对追到排空，提交吞吐仍按当前时间窗。"""
        start = stage["start_seconds"] if start is None else start
        end = stage["end_seconds"] if end is None else end
        duration = end - start
        burst = stage["role"] == "burst"
        allow_protection = burst if allow_protection is None else allow_protection
        planned = [row for row in self.responses if start <= row["offset"] < end]
        sent = [row for row in self.sent if start <= row["start_s"] < end]
        claims = [row for row in sent if row["kind"] == "claim"]
        redeems = [row for row in sent if row["kind"] == "redeem"]
        cohort = {key for key in self.accepted if start <= self.first_sent.get(key, -1) < end}
        paired = [self.pairs["paired_ms"][key] for key in cohort if key in self.pairs["paired_ms"]]
        grants = grant_window(self.snapshot, self.ids, self.records,
                              self.origin + Decimal(str(start)), self.origin + Decimal(str(end)), self.unknown)
        current = [key for key in grants["confirmed_in_window"] if start <= self.first_sent.get(key, -1) < end]
        inherited = [key for key in grants["confirmed_in_window"] if self.first_sent.get(key, end) < start]
        overload = [row for row in claims if self.overload_reply(row)]
        unexpected = [row for row in claims if row.get("status") not in (200, 202)
                      and not (allow_protection and self.overload_reply(row))]
        timeouts = [row for row in sent if row.get("status") is None or reply_code(row) == "OUTCOME_UNKNOWN"]
        illegal_redeems = [row for row in redeems if row.get("status") != 200
                           and not (row.get("status") == 503 and reply_code(row) == "TEMPORARILY_UNAVAILABLE")]
        entry_p99 = percentile([(row["done_s"] - row["start_s"]) * 1000 for row in claims])
        accepted_entry_p99 = percentile([(row["done_s"] - row["start_s"]) * 1000 for row in claims
                                         if row.get("status") in (200, 202)])
        rejected_p99 = percentile([(row["done_s"] - row["start_s"]) * 1000 for row in overload])
        red_p99 = percentile([(row["done_s"] - row["start_s"]) * 1000 for row in redeems])
        terminal_p99 = percentile(paired)
        slow_terminals = sum(ms > 500 for ms in paired)
        success = mean(row.get("status") == 200 for row in redeems) if redeems else None
        samples, sample_coverage = coverage(self.admission, start, end, self.interval, observed=True)
        max_age = min(5, self.options.observation.get("admission_sample_validity_seconds", 5))
        sample_valid = sample_coverage["valid"] and all(
            all(type(row.get(key)) in (int, float) and math.isfinite(row[key]) and row[key] >= 0
                for key in ("pending", "paused", "oldest_pending_seconds", "sample.age.seconds"))
            and row["sample.age.seconds"] <= max_age for row in samples)
        pending = [row["pending"] for row in samples if type(row.get("pending")) in (int, float)]
        oldest = [row["oldest_pending_seconds"] for row in samples
                  if type(row.get("oldest_pending_seconds")) in (int, float)]
        cpu = cpu_window(self.cpu, self.cores, start, end, self.interval)
        configured_min = stage.get("grant_rate_min")
        if configured_min is not None:
            throughput_min = configured_min
        elif burst and stage["claim_rate"]:
            throughput_min = None
        else:
            throughput_min = stage["claim_rate"] * self.thresholds.get("throughput_ratio_min", .95)
        claim_applicable = stage["claim_rate"] > 0
        checks = {
            "throughput": (True if not claim_applicable else None if throughput_min is None
                           else len(current) / duration >= throughput_min),
            "entry_p99": not claim_applicable or entry_p99 is not None and entry_p99 <= self.thresholds.get("entry_p99_ms_max", 150),
            "accepted_entry_p99": accepted_entry_p99 is None or accepted_entry_p99 <= self.thresholds.get("entry_p99_ms_max", 150),
            "rejection_p99": rejected_p99 is None or rejected_p99 <= self.thresholds.get("entry_p99_ms_max", 150),
            "terminal_p99": not cohort or terminal_p99 is not None and terminal_p99 <= self.thresholds.get("terminal_p99_ms_max", 500),
            "client_timeout": not timeouts,
            "claim_results": not unexpected,
            "redemption_results": not illegal_redeems,
            "redemption": (not stage["redemption_rate"] or success is not None
                           and success >= self.thresholds.get("redemption_success_min", .99)
                           and red_p99 <= self.thresholds.get("redemption_p99_ms_max", 150)),
        }
        if not allow_protection:
            checks["hard_protection"] = not any(row.get("paused") for row in samples)
            checks["oldest_pending"] = bool(oldest) and max(oldest) <= self.thresholds.get("oldest_pending_seconds_max", 5)
        invalid = []
        if not sample_valid:
            invalid.append("pending_samples")
        if not cpu["coverage"]["valid"]:
            invalid.append("cpu_samples")
        if len(paired) != len(cohort):
            invalid.append("confirmation_pairs")
        dispatch_lag = percentile([(row["start_s"] - row["offset"]) * 1000 for row in sent])
        if any(not row["sent"] for row in planned) or sent and dispatch_lag > 20:
            invalid.append("driver")
        active_ids = {str(row["activity"]) for row in claims}
        by_activity = activity_rejections(claims, self.records) if claims else {}
        activity_metrics = {}
        for activity in sorted(active_ids):
            activity_claims = [row for row in claims if str(row["activity"]) == activity]
            activity_cohort = {key for key in cohort if str(self.snapshot["claims"][key]["activity"]) == activity}
            activity_metrics[activity] = {
                "sent": len(activity_claims), "entry_p99_ms": percentile([
                    (row["done_s"] - row["start_s"]) * 1000 for row in activity_claims]),
                "terminal_p99_ms": percentile([self.pairs["paired_ms"][key] for key in activity_cohort
                                               if key in self.pairs["paired_ms"]]),
                "current_cohort_grants": sum(key in activity_cohort for key in current),
                "entry_outcomes": by_activity.get(activity, {}),
            }
        return {
            "name": stage["name"], "role": stage["role"], "start_seconds": start, "end_seconds": end,
            "seconds": duration, "claim_rate": stage["claim_rate"], "redemption_rate": stage["redemption_rate"],
            "activity_rates": stage.get("activity_rates"), "grant_rate_min": throughput_min,
            "planned": dict(Counter(row["kind"] for row in planned)), "sent": dict(Counter(row["kind"] for row in sent)),
            "actual_start_crossed_stage_boundary": sum(row.get("phase") != stage["name"] for row in sent),
            "accepted_cohort": len(cohort), "paired_terminals": len(paired),
            "terminal_over_500_ms_count": slow_terminals,
            "terminal_over_500_ms_share": slow_terminals / len(cohort) if cohort and len(cohort) == len(paired) else None,
            "entry_p99_ms": entry_p99, "terminal_p99_ms": terminal_p99,
            "accepted_entry_p99_ms": accepted_entry_p99,
            "redemption_p99_ms": red_p99, "redemption_success": success,
            "confirmed_grants_in_window": len(grants["confirmed_in_window"]),
            "grant_tps": grants["actual_grants_per_second"], "current_cohort_grant_tps": len(current) / duration,
            "carry_in_grants": len(inherited), "carry_in_grant_tps": len(inherited) / duration,
            "cohort_confirmed_after_window": sum(self.terminals.get(key, self.origin) >= self.origin + Decimal(str(end))
                                                  for key in cohort),
            "uncertain_grants": dict(Counter(grants["uncertain"].values())),
            "overload_rejections": len(overload), "rejection_p99_ms": rejected_p99,
            "unexpected_claim_results": dict(Counter(f"{row.get('status')}:{reply_code(row)}" for row in unexpected)),
            "client_timeouts": len(timeouts), "activity_metrics": activity_metrics,
            "pending_peak": max(pending, default=None), "oldest_pending_peak_s": max(oldest, default=None),
            "hard_gate_paused": any(row.get("paused") for row in samples),
            "admission_coverage": {**sample_coverage, "valid": bool(sample_valid)},
            "cpu": cpu, "start_lag_p99_ms": dispatch_lag, "checks": checks, "invalid": sorted(set(invalid)),
        }

    def score_fixed_rate(self, stage, row):
        """按确认时刻统计长峰六窗净流入，允许正常令牌拒绝，同时检查硬保护和实际速率。"""
        start, end = stage["start_seconds"], stage["end_seconds"]
        accepts = sorted(self.acceptances.values())
        terminals = sorted(self.terminals.values())
        windows, means = [], []
        samples, _ = coverage(self.admission, start, end, self.interval, observed=True)
        observed_rates = sorted({p["rate"] for p in samples if type(p.get("rate")) in (float, int)
                                 and math.isfinite(p["rate"])})
        if not samples or any(p.get("rate") != self.options.rate for p in samples):
            row["invalid"].append("fixed_token_rate")
        for left in range(start, end, 30):
            # 样本已按完整高峰过滤，内部窗口按取样起点归属，每个有效样本恰好计一次。
            points, observed = coverage(samples, left, left + 30, self.interval)
            pending = [p["pending"] for p in points if type(p.get("pending")) in (int, float)
                       and math.isfinite(p["pending"]) and p["pending"] >= 0]
            if not observed["valid"] or len(pending) != len(points):
                row["invalid"].append(f"fixed_window_samples:{left - start}")
            average = mean(map(Fraction, pending)) if pending else None
            means.append(average)
            begin = self.origin + left
            accepted_count = bisect_left(accepts, begin + 30) - bisect_left(accepts, begin)
            terminal_count = bisect_left(terminals, begin + 30) - bisect_left(terminals, begin)
            windows.append({"start_after_burst_s": left - start, "samples": len(points),
                            "pending_mean": float(average) if average is not None else None,
                            "accepted": accepted_count, "terminal": terminal_count, "net": accepted_count - terminal_count})
        limit = Fraction(str(self.thresholds["pending_growth_max"]))
        growth = means[-1] - means[0] if None not in means else None
        if row["invalid"] or len(self.pairs["paired_ms"]) != len(self.accepted):
            trend = "unverified"
        elif growth <= limit:
            trend = "within_limit"
        elif means[3] < means[4] < means[5] and all(w["net"] > 0 for w in windows[3:]):
            trend = "sustained_growth"
        else:
            trend = "growth_over_limit"
        paused = [p for p in samples if p.get("paused")]
        last_net = sum(w["net"] for w in windows[3:])
        accepted = sum(w["accepted"] for w in windows)
        row["fixed_rate"] = {
            "configured_rate": self.options.rate, "observed_rates": observed_rates,
            "windows": windows, "pending_trend": trend,
            "pending_last_minus_first": float(growth) if growth is not None else None,
            "last_90s_net": last_net, "last_90s_net_per_second": last_net / 90,
            "pending_at_start": bisect_left(accepts, self.origin + start) - bisect_left(terminals, self.origin + start),
            "accepted_in_window": accepted, "accepted_per_second": accepted / stage["seconds"],
            "paused_samples": len(paused), "first_pause_after_burst_s": paused[0]["at_s"] - start if paused else None,
        }
        if paused:
            cutoff = paused[0]["at_s"]
            following = next((p for p in samples if p["at_s"] > cutoff and p["paused"] == 0), None)
            row["fixed_rate"]["first_resume_after_burst_s"] = following["at_s"] - start if following else None
            if cutoff > start:
                stop = self.origin + Decimal(str(cutoff))
                grants = grant_window(self.snapshot, self.ids, self.records, self.origin + start, stop, self.unknown)
                row["fixed_rate"]["before_first_pause"] = {
                    "seconds": cutoff - start,
                    "accepted_per_second": (bisect_left(accepts, stop) - bisect_left(accepts, self.origin + start))
                                           / (cutoff - start),
                    "grant_tps": grants["actual_grants_per_second"],
                }
        row["checks"].update(pending_growth=None if growth is None else growth <= limit,
                             hard_protection=not paused, oldest_pending=row["oldest_pending_peak_s"] is not None
                             and row["oldest_pending_peak_s"] <= self.thresholds["oldest_pending_seconds_max"])

    def recovery(self, stage, pending_max):
        """在降档后的时限内寻找开始点，验证一个完整连续窗口的全部恢复条件。"""
        if pending_max is None:
            return {"confirmed": None, "reason": "recovery_pending_reference_missing", "candidates": []}
        boundary = stage["start_seconds"]
        latest = stage.get("recovery_start_seconds", 10)
        stable = stage.get("recovery_stable_seconds", 30)
        candidates = []
        # 一秒网格固定候选边界，避免按观测结果挑选不同长度的统计窗。
        offsets = list(range(math.floor(latest) + 1))
        if latest not in offsets:
            offsets.append(latest)
        for offset in offsets:
            start, end = boundary + offset, boundary + offset + stable
            if end > stage["end_seconds"]:
                continue
            window = self.window(stage, start, end, allow_protection=False)
            samples, _ = coverage(self.admission, start, end, self.interval, observed=True)
            within_pending = bool(samples) and all(
                type(row.get("pending")) in (int, float) and row["pending"] <= pending_max for row in samples)
            window["checks"]["pending_reference"] = within_pending
            passed = not window["invalid"] and all(value is True for value in window["checks"].values())
            candidates.append({"start_after_drop_seconds": offset, "end_after_drop_seconds": offset + stable,
                               "passed": passed, "invalid": window["invalid"], "checks": window["checks"],
                               "entry_p99_ms": window["entry_p99_ms"], "terminal_p99_ms": window["terminal_p99_ms"],
                               "redemption_p99_ms": window["redemption_p99_ms"],
                               "current_cohort_grant_tps": window["current_cohort_grant_tps"],
                               "pending_peak": window["pending_peak"]})
            if passed:
                return {"confirmed": True, "pending_max": pending_max,
                        "started_after_drop_seconds": offset, "confirmed_after_drop_seconds": offset + stable,
                        "window": window, "candidates": candidates}
        return {"confirmed": False, "pending_max": pending_max,
                "reason": "no_complete_recovery_window", "candidates": candidates}


def finalize_qualification(result):
    """探针与离线复算完成后统一更新资格，单轮不替代批次五轮裁决。"""
    if "stage_results" not in result:
        return result
    scenario = result["scenario"]
    unconfirmed = any(any(value is None for value in row["checks"].values()) for row in result["stage_results"])
    if result["invalid"]:
        status = "invalid"
    elif result["failures"]:
        status = "business_failed"
    elif result["scenario_match"] is not True:
        status = "scenario_mismatch"
    elif result["recovery_confirmed"] is not True:
        status = "recovery_unconfirmed"
    elif unconfirmed:
        status = "threshold_unconfirmed"
    elif not scenario.get("frozen", False):
        status = "unfrozen"
    else:
        status = "eligible_trial"
    result.update(trial_eligible=status == "eligible_trial", qualification_status=status,
                  business_passed=not result["failures"] and not unconfirmed
                  and result["recovery_confirmed"] is True,
                  minimum_valid_trials=scenario.get("minimum_valid_trials", 5))
    return result


def evaluate_scenario(work, trial, whole, result, observe):
    """在不删改既有计量失败的前提下，添加逐阶段评分和场景资格。"""
    options = trial.options
    evidence = Evidence(work, whole, options, observe)
    scenario = options.scenario
    redemption_steps = "peak_redemption_rate" in getattr(options, "arrivals", {})
    failures = set(result["failures"]) - WINDOW_FAILURES
    invalid = set(result["invalid"])
    stages, witnesses, recoveries = [], [], []
    for stage in options.stages:
        row = evidence.window(stage, allow_protection=stage["role"] in {"burst", "recovery"})
        if "grant_pacing_rate" in stage:
            pacing = pacing_evidence(work, stage, whole["window_start_at"], options.observation["sample_interval_ms"])
            row["grant_pacing"] = pacing
            if pacing["valid"]:
                applied = pacing["receipt"]
                actual = grant_window(evidence.snapshot, evidence.ids, evidence.records,
                                      Decimal(applied["enabledMs"]) / 1000, Decimal(applied["releasedMs"]) / 1000,
                                      evidence.unknown)
                pacing.update(confirmed_grants=len(actual["confirmed_in_window"]),
                              actual_grant_tps=actual["actual_grants_per_second"],
                              uncertain_grants=dict(Counter(actual["uncertain"].values())))
            else:
                row["invalid"].append("grant_pacing")
        stage_plan = [item for item in evidence.responses
                      if stage["start_seconds"] <= item["offset"] < stage["end_seconds"]]
        expected_counts = {kind: stage[key] * stage["seconds"]
                           for kind, key in (("claim", "claim_rate"), ("redeem", "redemption_rate"))}
        if "planned_claims" in stage:
            expected_counts["claim"] = stage["planned_claims"]
        actual_planned = Counter(item["kind"] for item in stage_plan)
        actual_sent = Counter(item["kind"] for item in evidence.sent
                              if stage["start_seconds"] <= item["start_s"] < stage["end_seconds"])
        row["dispatch_counts"] = {
            kind: {"expected": count, "planned": actual_planned[kind], "sent": actual_sent[kind],
                   "difference": actual_sent[kind] - count, "tolerance_requests": max(1, count * .01)}
            for kind, count in expected_counts.items()}
        row["dispatch_matches_plan"] = (
            all(actual_planned[kind] == count for kind, count in expected_counts.items())
            and all(abs(actual_sent[kind] - count) <= max(1, count * .01) for kind, count in expected_counts.items())
            and all(item["sent"] and -.000001 <= item["start_s"] - item["offset"] <= .1 for item in stage_plan))
        if stage.get("activity_rates") is not None:
            activity_dispatch = {}
            for activity, rate in enumerate(stage["activity_rates"], 1):
                planned_activity = [item for item in stage_plan if item["kind"] == "claim"
                                    and item.get("logical_activity") == activity]
                sent_activity = [item for item in evidence.sent if item["kind"] == "claim"
                                 and item.get("logical_activity") == activity
                                 and stage["start_seconds"] <= item["start_s"] < stage["end_seconds"]]
                expected = rate * stage["seconds"]
                activity_dispatch[str(activity)] = {
                    "rate": rate, "expected": expected, "planned": len(planned_activity),
                    "sent": len(sent_activity), "difference": len(sent_activity) - expected,
                    "tolerance_requests": max(1, expected * .01),
                    "activity_ids": sorted({str(item["activity"]) for item in planned_activity}),
                    "matched": len(planned_activity) == expected
                    and abs(len(sent_activity) - expected) <= max(1, expected * .01),
                }
            row["activity_dispatch"] = activity_dispatch
            missing_identity = any(item["kind"] == "claim" and item.get("logical_activity")
                                   not in range(1, len(stage["activity_rates"]) + 1) for item in stage_plan)
            if missing_identity:
                row["invalid"].append("activity_identity")
            row["dispatch_matches_plan"] &= not missing_identity and all(value["matched"] for value in activity_dispatch.values())
        if stage["role"] == "steady":
            samples, _ = coverage(evidence.admission, stage["start_seconds"], stage["end_seconds"], evidence.interval, observed=True)
            pending_window = options.measurement["pending_window_seconds"]
            if 2 * pending_window > stage["seconds"]:
                row["invalid"].append("pending_window")
                growth, segments = None, []
            else:
                _, growth, segments = observe.pending_statistics(
                    samples, stage["start_seconds"], stage["end_seconds"], window=pending_window,
                    segment_seconds=options.measurement["segment_seconds"])
            row.update(pending_growth_window_seconds=pending_window,
                       pending_last_minus_first=float(growth) if isinstance(growth, Fraction) else growth,
                       pending_mean_by_segment=segments)
            row["checks"]["pending_growth"] = growth is not None and growth <= options.steady_thresholds.get("pending_growth_max", 2)
        elif stage["role"] == "burst":
            if stage.get("fixed_rate_calibration"):
                evidence.score_fixed_rate(stage, row)
            width = min(5, stage["seconds"] / 2)
            begin, end = stage["start_seconds"], stage["end_seconds"]
            head = [p["pending"] for p in evidence.admission if begin <= p["at_s"] < begin + width
                    and type(p.get("pending")) in (int, float)]
            tail = [p["pending"] for p in evidence.admission if end - width <= p["at_s"] < end
                    and type(p.get("pending")) in (int, float)]
            growth = mean(tail) - mean(head) if head and tail else None
            cpu_limit = scenario.get("overload_cpu_pct", 85)
            cpu_seen = row["cpu"]["average_pct"] is not None and row["cpu"]["average_pct"] >= cpu_limit
            pending_seen = growth is not None and growth > options.steady_thresholds.get("pending_growth_max", 2)
            witness = {"stage": stage["name"], "cpu_threshold_pct": cpu_limit, "cpu_observed": cpu_seen,
                       "cpu_average_pct": row["cpu"]["average_pct"],
                       "overload_rejections": row["overload_rejections"], "pending_growth": growth,
                       "pending_comparison_window_seconds": width,
                       "pending_growth_threshold": options.steady_thresholds.get("pending_growth_max", 2),
                       "pending_growth_observed": pending_seen,
                       "observed": cpu_seen or row["overload_rejections"] > 0}
            witnesses.append(witness)
            row["overload_witness"] = witness
        elif stage["role"] == "recovery":
            recovery = (valley_recovery(evidence, stage) if redemption_steps else
                        evidence.recovery(stage, scenario.get("recovery_pending_max")))
            row["recovery"] = recovery
            recoveries.append(recovery["confirmed"])
            # 降档后的允许恢复时间不作为普通稳态评分；仍保留全段超时和非法回执。
            row["diagnostic_checks_entire_stage"] = dict(row["checks"])
            if not redemption_steps:
                row["checks"] = {key: value for key, value in row["checks"].items()
                                 if key in {"client_timeout", "claim_results", "redemption_results", "redemption"}}
            row["checks"]["recovery"] = recovery["confirmed"]
        row["failures"] = sorted(key for key, passed in row["checks"].items() if passed is False)
        row["unconfirmed"] = sorted(key for key, passed in row["checks"].items() if passed is None)
        row["passed"] = not row["invalid"] and not row["failures"] and not row["unconfirmed"]
        failures.update(f"stage:{stage['name']}:{key}" for key in row["failures"])
        invalid.update(f"stage:{stage['name']}:{key}" for key in row["invalid"])
        stages.append(row)
    if redemption_steps:
        result["redemption_capacity"] = score_capacity(work, evidence, options, failures, invalid)
    if redemption_steps or any(stage.get("fixed_rate_calibration") for stage in options.stages):
        plan = read(work / "plan.json")
        activity, = {r["activity"] for r in plan["rows"] if r["kind"] == "claim"}
        hot = {k: v for k, v in read(work / "buckets-before.json").items() if k.startswith(f"{activity}/")}
        rechecks = read(work / "unknown-rechecks.json")
        try:
            errors = inspect_receipts([*evidence.responses, *rechecks], evidence.snapshot)
            if errors:
                raise ReconciliationError(f"客户端回执与主库不符 {list(errors.items())[:5]}")
            accepted, used, redeemed = reconcile_business(work, plan, activity, hot, evidence.responses,
                                                         evidence.snapshot, rechecks=rechecks)
            result["reconciliation"] = {"passed": True, "accepted": len(accepted), "stock_used": sum(used.values()),
                                        "redeemed": redeemed}
        except ReconciliationError as error:
            result["reconciliation"] = {"passed": False, "reason": str(error)}
            failures.add("correctness")
    # 整轮原有检查包含预热；追加完整确认配对和所有起发的延迟，不能用阶段切分掩盖缺证。
    if len(evidence.pairs["paired_ms"]) != len(evidence.accepted):
        invalid.add("scenario_confirmation_pairs")
    lag = percentile([(row["start_s"] - row["offset"]) * 1000 for row in evidence.sent])
    if any(not row["sent"] for row in evidence.responses) or lag is not None and lag > 20:
        invalid.add("scenario_driver")
    if any(row.get("status") is None or reply_code(row) == "OUTCOME_UNKNOWN" for row in evidence.sent):
        failures.add("client_timeout_entire_round")
    if (not evidence.accepted and whole["drained"] and not evidence.unknown
            and not whole["business_violations"]
            and all(row["kind"] != "claim" or evidence.overload_reply(row) for row in evidence.sent)):
        # 空接纳集合可以由明确拒绝证明已排空；不把合法全拒绝错归为缺少终态采样。
        inventory = result.get("bucket_inventory", {})
        unchanged = inventory and all(row["before"] == row["after"] and row["used"] == 0
                                      for row in inventory.values())
        invalid.discard("drained_with_evidence")
        failures.discard("drain_sla")
        if unchanged:
            failures.discard("stock_buckets")
        result["drain_confirmed_upper_s"] = 0.
        result["validity_adjustments"] = {"empty_accepted_set_fully_rejected": True,
                                           "inventory_unchanged": bool(unchanged)}
    warmup = options.measurement["warmup_seconds"]
    warmup_cpu = cpu_window(evidence.cpu, evidence.cores, 0, warmup, evidence.interval) if warmup else None
    if warmup_cpu is not None and not warmup_cpu["coverage"]["valid"]:
        invalid.add("warmup_cpu_samples")
    overload_match = not scenario.get("require_overload", False) or bool(witnesses) and all(row["observed"] for row in witnesses)
    dispatch_match = all(row["dispatch_matches_plan"] for row in stages)
    cpu_match = result.get("cpu_band_passed") is True if options.targets.get("cpu") else True
    matched = overload_match and dispatch_match and cpu_match
    recovered = (None if any(value is None for value in recoveries) else all(recoveries))
    result.update(stage_results=stages, stages=options.stages, scenario=scenario,
                  scenario_match=bool(matched), scenario_witness=witnesses, recovery_confirmed=recovered,
                  scenario_match_checks={"overload_witness": bool(overload_match),
                                         "dispatch_matches_plan": dispatch_match, "cpu_target": cpu_match},
                  stage_resources={"warmup": warmup_cpu, "stages": [{"name": row["name"], "cpu": row["cpu"]} for row in stages]},
                  invalid=sorted(invalid), failures=sorted(failures),
                  scenario_policy_version=1)
    return finalize_qualification(result)
