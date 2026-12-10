"""从已归档的有效判定选择 BeThere 容量基线的下一场。"""

from bt_plan import CAPACITY_MAX_RATE, CAPACITY_MIN_RATE, CAPACITY_RATES, capacity_trial, working_rate


def next_trial(history, first_number=1, *, reviewed_reference=False):
    """按顺序重放检查点，保留无效轮、边界抖动与长稳态失败。"""
    stage, rate = ("calibration", 300) if reviewed_reference else ("reference", 150)
    candidate = None
    lower = upper = None
    stable_passes = 0
    status = "ready"
    normal = overload = None
    for i, row in enumerate(history, first_number):
        if status != "ready" or row["trial"] != capacity_trial(stage, rate, i, candidate):
            raise ValueError(f"基线检查点顺序不符 {i}")
        verdict = row["verdict"]
        if verdict == "invalid":
            continue
        if verdict == "safety-fail":
            status = "safety-stop"
            continue
        known = ("pass", "performance-fail", "payment-overload") if reviewed_reference else ("pass", "performance-fail")
        if verdict not in known:
            raise ValueError(f"未知试次判定 {verdict}")
        passed = verdict == "pass"
        if stage == "reference":
            if passed:
                stage, rate = "calibration", 300
            elif not row.get("retryReference"):
                status = "reference-stop"
        elif stage == "calibration":
            stage, rate = "coarse", CAPACITY_RATES[0]
        elif stage == "coarse":
            if passed and rate in CAPACITY_RATES[:-1]:
                lower = rate
                rate = CAPACITY_RATES[CAPACITY_RATES.index(rate) + 1]
                continue
            if passed:
                lower = rate
                if rate == CAPACITY_MAX_RATE:
                    stage = "stable"
                    continue
            elif rate == CAPACITY_MIN_RATE:
                status = "no-passing-floor"
                continue
            else:
                upper = rate
                if lower is None:
                    rate = CAPACITY_MIN_RATE
                    continue
            stage, rate = "fine", lower + 10
        elif stage == "fine":
            if passed:
                lower = rate
                if rate + 10 < upper:
                    rate += 10
                    continue
            else:
                upper = rate
            stage, rate = "boundary", upper
        elif stage == "boundary":
            # 边界复测记录同档抖动。已有有效失败的档位保留为边界证据。
            stage, rate = "stable", lower
        elif stage == "stable":
            if passed:
                stable_passes += 1
                if stable_passes == 3:
                    candidate = rate
                    stage, rate = "normal", working_rate(candidate)
            else:
                stable_passes = 0
                if rate == CAPACITY_MIN_RATE:
                    status = "no-stable-floor"
                else:
                    rate -= 10
        elif stage == "normal":
            normal = verdict
            stage, rate = "overload", candidate * 3 // 2
        elif stage == "overload":
            overload = verdict
            status = "complete"
    next_config = capacity_trial(stage, rate, first_number + len(history), candidate) if status == "ready" else None
    return dict(status=status, trial=next_config, shortPassRate=lower, shortFailRate=upper,
                stablePasses=stable_passes, capacity=candidate, capacityIsLowerBound=candidate == CAPACITY_MAX_RATE,
                normalRate=working_rate(candidate) if candidate is not None else None,
                normal=normal, overload=overload)
