"""用已经完成的试次选择下一档高峰。此模块只安排试次，评分来自冻结的测量入口。"""

from collections import Counter
import json


RATE_RANGE = (200, 400)
CANDIDATE_LIMIT = 4
BUSINESS_STEPS = ((.10, 5), (.30, 10), (.75, 15), (float("inf"), 25))
CPU_STEPS = ((3, 5), (7, 10), (15, 15), (float("inf"), 25))


def measured_gap(metric, value, limit, *, minimum=False):
    if value is None or limit is None:
        return None
    gap = limit - value if minimum else value - limit
    if gap <= 0:
        return None
    return {"metric": metric, "value": value, "limit": limit, "minimum": minimum,
            "difference": gap, "fraction": gap / (abs(limit) or 1)}


def stage_gaps(stage, limits, pending_limit):
    """只比较实际未通过的指标。恢复失败使用最接近通过的完整窗口，保留其起点。"""
    def gaps(row, failed):
        values = []
        for check, field, gate, minimum in (
            ("entry_p99", "entry_p99_ms", "entry_p99_ms_max", False),
            ("accepted_entry_p99", "accepted_entry_p99_ms", "entry_p99_ms_max", False),
            ("rejection_p99", "rejection_p99_ms", "entry_p99_ms_max", False),
            ("terminal_p99", "terminal_p99_ms", "terminal_p99_ms_max", False),
            ("redemption", "redemption_success", "redemption_success_min", True),
            ("redemption", "redemption_p99_ms", "redemption_p99_ms_max", False),
            ("pending_growth", "pending_last_minus_first", "pending_growth_max", False),
            ("oldest_pending", "oldest_pending_peak_s", "oldest_pending_seconds_max", False),
        ):
            if check in failed:
                values.append(measured_gap(field, row.get(field), limits.get(gate), minimum=minimum))
        if "throughput" in failed:
            values.append(measured_gap("current_cohort_grant_tps", row.get("current_cohort_grant_tps"),
                                       stage.get("grant_rate_min"), minimum=True))
        if "pending_reference" in failed:
            values.append(measured_gap("pending_peak", row.get("pending_peak"), pending_limit))
        return [v for v in values if v is not None]

    failed = stage["failures"]
    result = gaps(stage, failed)
    if "recovery" in failed:
        windows = []
        for row in stage.get("recovery", {}).get("candidates", []):
            if row["invalid"]:
                continue
            missed = [key for key, passed in row["checks"].items() if passed is False]
            values = gaps(row, missed)
            if values:
                windows.append((max(v["fraction"] for v in values), row["start_after_drop_seconds"], values))
        if windows:
            _, start, values = min(windows, key=lambda w: (w[0], w[1]))
            result.extend(dict(v, recovery_start_seconds=start) for v in values)
    return result


def assess_trial(trial):
    checks = trial["scenario_match_checks"]
    if not checks["dispatch_matches_plan"] or not checks["cpu_target"]:
        return {"outcome": "other_mismatch", "severity": 0, "details": [checks]}
    if trial["business_passed"] and trial["scenario_match"]:
        return {"outcome": "fit", "severity": 0, "details": []}
    if trial["business_passed"]:
        misses = []
        for witness in trial["scenario_witness"]:
            if not witness["observed"]:
                gap = measured_gap("cpu_average_pct", witness["cpu_average_pct"], witness["cpu_threshold_pct"], minimum=True)
                if gap is None:
                    return {"outcome": "other_mismatch", "severity": 0, "details": [witness]}
                misses.append(dict(stage=witness["stage"], **gap))
        if not misses:
            return {"outcome": "other_mismatch", "severity": 0, "details": [checks]}
        return {"outcome": "under", "severity": max(v["difference"] for v in misses), "details": misses}

    stages = trial["stage_results"]
    all_counts = Counter(s["role"] for s in stages)
    failed_counts = Counter(s["role"] for s in stages if s["failures"])
    severity, details = 0, []
    for stage in stages:
        if not stage["failures"]:
            continue
        role = stage["role"]
        values = stage_gaps(stage, trial["steady_thresholds"], trial["scenario"].get("recovery_pending_max"))
        # 入口与已受理入口可能统计相同请求。一个阶段的相关超限只取最大偏差。
        worst = max((v["fraction"] for v in values), default=0)
        severity = max(severity, worst * failed_counts[role] / all_counts[role])
        details.append({"stage": stage["name"], "failures": stage["failures"], "metrics": values,
                        "affected_phases": failed_counts[role], "total_phases": all_counts[role]})
    if "drain_sla" in trial["failures"]:
        drain = measured_gap("drain_confirmed_upper_s", trial.get("drain_confirmed_upper_s"),
                             trial["steady_thresholds"].get("drain_seconds_max"))
        if drain:
            details.append(drain)
            severity = max(severity, drain["fraction"])
    return {"outcome": "over", "severity": severity, "details": details, "failures": trial["failures"]}


def assess_group(root, group):
    """正式组保留全部有效试次，按最严重的业务失败或最弱的高峰决定调档方向。"""
    assessments = []
    for row in group["attempts"]:
        if row["invalid"]:
            continue
        trial, = json.loads((root / row["result_file"]).read_text())["rounds"]
        rate = next(s["claim_rate"] for s in trial["stage_results"] if s["role"] == "burst")
        assessments.append(dict(assess_trial(trial), rate=rate, result_file=row["result_file"]))
    priority = {"fit": 0, "under": 1, "over": 2, "other_mismatch": 3}
    worst = max(assessments, key=lambda a: (priority[a["outcome"]], a["severity"]))
    if worst["outcome"] == "fit" and not group["verdict"]["qualified"]:
        return dict(worst, outcome="other_mismatch")
    affected = sum(a["outcome"] == worst["outcome"] for a in assessments)
    return dict(worst, worst_trial_severity=worst["severity"], valid_trials=len(assessments),
                affected_trials=affected, severity=worst["severity"] * affected / len(assessments))


def next_action(observations, initial, previous_rate=None):
    """从最近完成的档位小步调整。只有接手没有调档顺序的旧组时才从偏差较小的一侧起步。"""
    if not observations:
        return {"phase": "exploration", "rate": initial, "reason": "initial"}
    for obs in observations.values():
        if obs["outcome"] == "fit":
            return {"phase": "done" if obs["formal"] else "confirmation", "rate": obs["rate"],
                    "reason": "qualified" if obs["formal"] else "candidate_fit"}
    if any(o["outcome"] == "other_mismatch" for o in observations.values()):
        return {"phase": "stop", "reason": "non_load_mismatch"}
    # 每个已跑满且需要调档的正式组允许再试一个邻档，原组的有效结果完整保留。
    limit = CANDIDATE_LIMIT + sum(o["formal"] and o["outcome"] in ("under", "over") for o in observations.values())
    if len(observations) >= limit:
        return {"phase": "stop", "reason": "candidate_budget", "limit": limit}
    lower, upper = RATE_RANGE
    under = [o for o in observations.values() if o["outcome"] == "under"]
    over = [o for o in observations.values() if o["outcome"] == "over"]
    if under and over:
        lo, hi = max(under, key=lambda o: o["rate"]), min(over, key=lambda o: o["rate"])
        if lo["rate"] >= hi["rate"]:
            return {"phase": "stop", "reason": "inconsistent_bounds", "bounds": [lo["rate"], hi["rate"]]}
        lower, upper = lo["rate"] + 1, hi["rate"] - 1
        previous = observations.get(previous_rate)
        if previous:
            anchor = min((lo, hi), key=lambda bound: abs(bound["rate"] - previous_rate))
        else:
            cpu_fraction = max(v["fraction"] for v in lo["details"])
            anchor = lo if cpu_fraction < hi["severity"] else hi
    else:
        anchor = max(under, key=lambda o: o["rate"]) if under else min(over, key=lambda o: o["rate"])
    increase = anchor["outcome"] == "under"
    steps = CPU_STEPS if increase else BUSINESS_STEPS
    step = next(size for bound, size in steps if anchor["severity"] <= bound)
    candidate = anchor["rate"] + (step if increase else -step)
    if lower > upper:
        return {"phase": "stop", "reason": "no_untested_rate_between_bounds"}
    if under and over and not lower <= candidate <= upper:
        candidate = (lower + upper) // 2
    candidate = max(lower, min(upper, candidate))
    if candidate in observations:
        return {"phase": "stop", "reason": "range_exhausted", "rate": candidate}
    return {"phase": "exploration", "rate": candidate, "anchor_rate": anchor["rate"],
            "delta_rate": candidate - anchor["rate"], "unclipped_step": step, "bounds": [lower, upper],
            "reason": "missing_overload" if increase else "business_limit", "basis": anchor}


def run_peak_trials(controller, case, low, pending, initial, make_document):
    state = controller.state["scenes"][case]
    groups = state["groups"]
    while True:
        observations = {}
        history = state.setdefault("history", [])
        recorded_rates = {row["rate"] for row in history}
        for identity, group in groups.items():
            phase = identity.split("/")[0]
            if phase not in ("exploration", "confirmation") or not group.get("verdict", {}).get("valid_count"):
                continue
            if group["verdict"]["valid_count"] != group["expected"]:
                continue
            assessed = dict(assess_group(controller.root, group), formal=phase == "confirmation", group=identity)
            if phase == "exploration" and assessed["rate"] not in recorded_rates:
                valid = [row for row in group["attempts"] if not row["invalid"]]
                history.append({"rate": assessed["rate"], "business_passed": all(row.get("business_passed") is True for row in valid),
                                "overload": all(row.get("overload") is True for row in valid),
                                "fit": group["verdict"]["qualified"], "measured_outcome": assessed["outcome"]})
                recorded_rates.add(assessed["rate"])
            previous = observations.get(assessed["rate"])
            if previous is None or assessed["formal"]:
                observations[assessed["rate"]] = assessed
        action = state.get("pending_peak_action")
        if action is None:
            previous = next((a["rate"] for a in reversed(state.get("peak_adjustments", []))
                             if a["phase"] in ("exploration", "confirmation") and not a.get("superseded_before_start")), None)
            action = next_action(observations, initial, previous)
            state.setdefault("peak_adjustments", []).append(action)
            state["pending_peak_action"] = action
            controller.persist()
        phase = action["phase"]
        if phase in ("done", "stop"):
            if phase == "done":
                state.update(status="qualified", selected_rate=action["rate"],
                             selected_confirmation_group=observations[action["rate"]]["group"])
            else:
                has_formal = any(o["formal"] for o in observations.values())
                state["status"] = "formal_group_failed" if has_formal else "no_matching_candidate"
            state.pop("pending_peak_action")
            controller.persist()
            return
        high = action["rate"]
        formal = phase == "confirmation"
        key = f"h{high}"
        if formal:
            first = state.setdefault("first_confirmation_rate", high)
            if first == high and f"confirmation/{key}" not in groups:
                key = "frozen"
            state.update(selected_rate=high, selected_confirmation_group=f"{phase}/{key}")
            controller.persist()
        count = 5 if formal else 1
        document = make_document(controller.template, case, low, high, pending, frozen=formal, repeat=count)
        controller.group(case, phase, key, document, count, formal=formal)
        state.pop("pending_peak_action")
        controller.persist()
