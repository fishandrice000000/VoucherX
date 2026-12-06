"""校验多阶段容量场景，保留候选状态与逐阶段验收参数。"""

from copy import deepcopy
import re

from experiment import fields, finite_number, positive_integer


SCENARIO = {
    "description": "", "frozen": False, "require_overload": False,
    "recovery_pending_max": None, "overload_cpu_pct": 85, "minimum_valid_trials": 5,
}
STAGE_FIELDS = {
    "name", "role", "seconds", "claim_rate", "redemption_rate", "activity_rates",
    "grant_rate_min", "grant_pacing_rate", "recovery_start_seconds", "recovery_stable_seconds", "fixed_rate_calibration",
}
STAGE_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}")


def scenario_settings(value, stages, source):
    """只解释显式元数据；未冻结或未定恢复阈值不会被补成已验收。"""
    result = {**SCENARIO, **fields(value, set(SCENARIO) | {"recovery_pending_limit"}, source + ".scenario")}
    if not isinstance(result["description"], str):
        raise ValueError(f"{source}.scenario.description 须为字符串")
    for key in ("frozen", "require_overload"):
        if type(result[key]) is not bool:
            raise ValueError(f"{source}.scenario.{key} 须为布尔值")
    pending = result["recovery_pending_max"]
    if pending is not None and not finite_number(pending, inclusive=True):
        raise ValueError(f"{source}.scenario.recovery_pending_max 须为非负有限数")
    if "recovery_pending_limit" in result:
        limit = result["recovery_pending_limit"]
        if pending is None or type(limit) is not int or limit < 0:
            raise ValueError(f"{source}.scenario.recovery_pending_limit 需要恢复参考和非负整数上限")
    if not finite_number(result["overload_cpu_pct"]) or result["overload_cpu_pct"] > 100:
        raise ValueError(f"{source}.scenario.overload_cpu_pct 须在 (0, 100] 内")
    if not positive_integer(result["minimum_valid_trials"]):
        raise ValueError(f"{source}.scenario.minimum_valid_trials 须为正整数")
    if result["require_overload"] and not any(stage["role"] == "burst" for stage in stages):
        raise ValueError(f"{source}.scenario.require_overload 需要至少一个 burst 阶段")
    if result["frozen"]:
        for stage in stages:
            if stage["role"] == "burst" and ("grant_rate_min" not in stage or
                                             (stage["claim_rate"] > 0 and stage["grant_rate_min"] == 0)):
                raise ValueError(f"{source} 的 frozen 场景须为 burst 显式设置正的 grant_rate_min")
        if pending is None and any(stage["role"] == "recovery" for stage in stages):
            raise ValueError(f"{source} 的 frozen 场景须设置 recovery_pending_max")
    return result


def stage_settings(value, fixtures, kind, source, claim_offsets=None):
    """校验正式阶段及活动绝对速率，时间边界暂相对正式测量起点。"""
    if not isinstance(value, list) or not value:
        raise ValueError(f"{source}.stages 须为非空的 [[rounds.stages]] 数组")
    result, names, offset = [], set(), 0
    for index, raw in enumerate(value):
        label = f"{source}.stages[{index}]"
        stage = deepcopy(fields(raw, STAGE_FIELDS, label))
        name = stage.get("name")
        if not isinstance(name, str) or not STAGE_NAME.fullmatch(name) or name == "warmup":
            raise ValueError(f"{label}.name 须为 1–48 个字母、数字、下划线或连字符，且不能为 warmup")
        if name in names:
            raise ValueError(f"{source}.stages 含重复阶段名 {name}")
        names.add(name)
        if stage.get("role") not in ("steady", "burst", "recovery"):
            raise ValueError(f"{label}.role 须为 steady、burst 或 recovery")
        if not positive_integer(stage.get("seconds")):
            raise ValueError(f"{label}.seconds 须为正整数")
        if "fixed_rate_calibration" in stage:
            if type(stage["fixed_rate_calibration"]) is not bool:
                raise ValueError(f"{label}.fixed_rate_calibration 须为布尔值")
            if stage["fixed_rate_calibration"] and (stage["role"] != "burst" or stage["seconds"] != 180):
                raise ValueError(f"{label} 的固定速率标定需要 180 秒 burst")
            if stage["fixed_rate_calibration"] and fixtures["activity_count"] != 1:
                raise ValueError(f"{label} 的固定速率标定使用单个抢券活动对账")
        rate_keys = ("claim_rate", "redemption_rate")
        if claim_offsets is not None:
            if "activity_rates" in stage or "claim_rate" in stage:
                raise ValueError(f"{label} 的抢券速率由逐笔计划决定")
            stage["planned_claims"] = len(claim_offsets[name])
            stage["claim_rate"] = stage["planned_claims"] / stage["seconds"]
            rate_keys = ("redemption_rate",)
        for key in rate_keys:
            rate = stage.get(key)
            if type(rate) is not int or not 0 <= rate <= 2**31 - 1:
                raise ValueError(f"{label}.{key} 须为非负整数")
        if kind == "claim" and stage["redemption_rate"]:
            raise ValueError(f"{label} 的纯抢券轮须将 redemption_rate 设为 0")
        if kind == "redeem" and stage["claim_rate"]:
            raise ValueError(f"{label} 的纯核销轮须将 claim_rate 设为 0")
        if "activity_rates" in stage:
            rates = stage["activity_rates"]
            if (not isinstance(rates, list) or len(rates) != fixtures["activity_count"]
                    or any(type(rate) is not int or rate < 0 for rate in rates)
                    or sum(rates) != stage["claim_rate"]):
                raise ValueError(f"{label}.activity_rates 须为非负整数数组，长度等于活动数且合计等于 claim_rate")
        if "grant_pacing_rate" in stage:
            pace = stage["grant_pacing_rate"]
            if not positive_integer(pace) or not stage["claim_rate"]:
                raise ValueError(f"{label}.grant_pacing_rate 需要正整数速率和抢券负载")
            if any("grant_pacing_rate" in prior for prior in result):
                raise ValueError(f"{source} 每轮只支持一个 grant_pacing_rate 窗口")
        if "grant_rate_min" in stage and (not finite_number(stage["grant_rate_min"], inclusive=True)
                                          or stage["grant_rate_min"] > stage["claim_rate"]):
            raise ValueError(f"{label}.grant_rate_min 须为不超过 claim_rate 的非负有限数")
        recovery_keys = {"recovery_start_seconds", "recovery_stable_seconds"}
        if stage["role"] != "recovery" and recovery_keys & stage.keys():
            raise ValueError(f"{label} 的恢复判定字段仅适用于 recovery 阶段")
        if stage["role"] == "recovery":
            stage.setdefault("recovery_start_seconds", 10)
            stage.setdefault("recovery_stable_seconds", 30)
            if not finite_number(stage["recovery_start_seconds"], inclusive=True):
                raise ValueError(f"{label}.recovery_start_seconds 须为非负有限数")
            if not finite_number(stage["recovery_stable_seconds"]):
                raise ValueError(f"{label}.recovery_stable_seconds 须为正有限数")
            if stage["recovery_start_seconds"] + stage["recovery_stable_seconds"] > stage["seconds"]:
                raise ValueError(f"{label} 的恢复起点上限与连续稳定窗口之和不能超过阶段时长")
        stage.update(start_seconds=offset, end_seconds=offset + stage["seconds"])
        offset = stage["end_seconds"]
        result.append(stage)
    return result


def stage_measurement(common, local, stages, source):
    """将阶段总长交给公共测量解析，显式时长必须与阶段相符。"""
    duration = sum(stage["seconds"] for stage in stages)
    if not isinstance(common, dict) or not isinstance(local, dict):
        raise ValueError(f"{source}.measurement 必须为 TOML 表")
    effective = {**common, **local}
    if "steady_seconds" in effective and not positive_integer(effective["steady_seconds"]):
        raise ValueError(f"{source}.measurement.steady_seconds 须为正整数")
    if "steady_seconds" in effective and effective["steady_seconds"] != duration:
        raise ValueError(f"{source}.measurement.steady_seconds 须等于 stages 总时长 {duration}")
    return {**local, "steady_seconds": duration}


def offset_stages(stages, warmup):
    """将正式阶段边界转成发生器启动后的绝对相对秒数。"""
    return [{**stage, "start_seconds": stage["start_seconds"] + warmup,
             "end_seconds": stage["end_seconds"] + warmup} for stage in stages]


def validate_stage_limits(stages, load, token_rate, source, kind="mixed"):
    """仅显式 burst 可超出业务令牌速率；不会修改应用限流配置。"""
    if kind != "redeem" and load["claim_rate"] > token_rate:
        raise ValueError(f"{source} 的预热 load.claim_rate 超过入口令牌速率")
    for stage in stages:
        if stage["role"] != "burst" and stage["claim_rate"] > token_rate:
            raise ValueError(f"{source}.{stage['name']} 的抢券速率超过入口令牌速率，仅 burst 允许过载输入")
