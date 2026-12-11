"""从已归档的有效判定选择 BeThere 容量基线的下一场。"""

from bt_plan import (CAPACITY_MAX_RATE, CAPACITY_MIN_RATE, CAPACITY_RATES, EXPERIMENT_B_LONG, EXPERIMENT_B_LONG_ORDER,
                     capacity_trial, experiment_b_trial, working_rate)


def next_experiment_b(history, first_number, *, admission_profile=None):
    """按冻结档位选择健康场序列，确认实发后只接受每侧一次。"""
    if admission_profile == EXPERIMENT_B_LONG:
        order = EXPERIMENT_B_LONG_ORDER
    else:
        order = tuple((arm, 131701) for arm in (("fixed", "aimd") if admission_profile is None else ("aimd",)))

    def planned(index, number):
        arm, seed = order[index]
        return experiment_b_trial(arm, number, admission_profile=admission_profile, seed=seed)

    index = 0
    status = "ready"
    for number, row in enumerate(history, first_number):
        if status != "ready" or row["trial"] != planned(index, number):
            raise ValueError(f"健康实验 B 的检查点顺序不符 {number}")
        verdict = row["verdict"]
        if verdict == "invalid":
            if row.get("released") is not False:
                status = "measurement-stop"
        elif verdict == "safety-fail":
            status = "safety-stop"
        elif verdict in ("pass", "performance-fail", "payment-overload"):
            index += 1
            if index == len(order):
                status = "complete"
        else:
            raise ValueError(f"未知试次判定 {verdict}")
    trial = planned(index, first_number + len(history)) if status == "ready" else None
    return dict(status=status, trial=trial)


def next_trial(history, first_number=1, *, reviewed_reference=False, start_coarse=False, async_confirmation=True,
               run_profile=None):
    """按顺序重放检查点，保留无效轮、边界抖动与长稳态失败。"""
    if start_coarse and (reviewed_reference or not async_confirmation):
        raise ValueError("直接摸底只使用新付款预算，且不能继承复核参照")
    if start_coarse:
        stage, rate = "coarse", CAPACITY_RATES[0]
    elif reviewed_reference:
        stage, rate = "calibration", 300
    else:
        stage, rate = "reference", 150
    known = {"pass", "performance-fail"}
    if reviewed_reference or start_coarse:
        known.add("payment-overload")
    candidate = None
    lower = upper = None
    stable_passes = 0
    status = "ready"
    normal = overload = None
    for i, row in enumerate(history, first_number):
        if status != "ready" or row["trial"] != capacity_trial(
            stage, rate, i, candidate, async_confirmation=async_confirmation, run_profile=run_profile
        ):
            raise ValueError(f"基线检查点顺序不符 {i}")
        verdict = row["verdict"]
        if verdict == "invalid":
            continue
        if verdict == "safety-fail":
            status = "safety-stop"
            continue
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
    next_config = None
    if status == "ready":
        next_config = capacity_trial(stage, rate, first_number + len(history), candidate,
                                     async_confirmation=async_confirmation, run_profile=run_profile)
    return dict(status=status, trial=next_config, shortPassRate=lower, shortFailRate=upper,
                stablePasses=stable_passes, capacity=candidate, capacityIsLowerBound=candidate == CAPACITY_MAX_RATE,
                normalRate=working_rate(candidate) if candidate is not None else None,
                normal=normal, overload=overload)
