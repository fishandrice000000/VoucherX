"""解析稳态容量实验的窗口、探针、资源目标和有限批次计划。"""

from copy import deepcopy
from decimal import Decimal

from experiment import fields, finite_number, positive_integer


MEASUREMENT = {
    "warmup_seconds": 0, "steady_seconds": 180, "warmup_low_rate_seconds": 0,
    "warmup_claim_rate_ratio": 0.5, "pending_window_seconds": None, "segment_seconds": 30,
}
PROBES = {"grant": False, "pool_leases": False, "commit_details": False,
          "sql_details": False, "jvm_pauses": False, "claim_entry_details": False}
STEADY_THRESHOLDS = {
    "throughput_ratio_min": .95, "entry_p99_ms_max": 150, "terminal_p99_ms_max": 500,
    "redemption_success_min": .99, "redemption_p99_ms_max": 150,
    "pending_growth_max": 2, "oldest_pending_seconds_max": 5, "drain_seconds_max": 10,
}
BATCH = {
    "strategy": "sequence", "repeat": 1, "cooldown_seconds": 0,
    "retry_invalid_per_round": 0, "retry_invalid_total": 0, "stop_after_consecutive_invalid": 2,
}
SEARCH = {
    "screen_round", "confirm_round", "smoke_round", "initial_rates", "min_rate", "max_rate",
    "max_screen_rounds", "confirm_repetitions",
}


def apply_cli(document, cli):
    """将明确给出的便捷参数覆盖到公共层和每个轮次，保持 CLI 优先。"""
    result = deepcopy(document)
    definitions = result.get("rounds", [])
    if not isinstance(definitions, list) or any(not isinstance(row, dict) for row in definitions):
        raise ValueError("rounds 须使用 [[rounds]] 声明轮次")
    if any("stages" in row or "arrivals" in row for row in definitions):
        conflicts = {"claim_rate", "redemption_rate", "burst_rate", "seconds", "steady"} & cli.keys()
        if conflicts:
            flags = ", ".join("--" + flag.replace("_", "-") for flag in sorted(conflicts))
            raise ValueError(f"阶段负载不能用 {flags} 覆盖；请修改对应 rounds.stages")
    measured = "measurement" in result
    mapping = {"warmup": "warmup_seconds", "steady": "steady_seconds",
               "ramp_seconds": "warmup_low_rate_seconds", "warmup_ratio": "warmup_claim_rate_ratio"}
    if any(key in cli for key in mapping) and not measured:
        raise ValueError("稳态窗口 CLI 需要在 TOML 中声明 measurement")
    if measured and result.get("batch", {}).get("strategy") == "cpu_band" and "claim_rate" in cli:
        raise ValueError("cpu_band 按 initial_rates 探索多个档位，不能同时传 --claim-rate")
    for layer in [result, *definitions]:
        for flag, key in mapping.items():
            if flag in cli:
                layer.setdefault("measurement", {})[key] = cli[flag]
        for flag, key in (("consumer", "voucherx.claim.delivery.consumer-concurrency"),
                          ("ordinary_pool", "spring.datasource.hikari.maximum-pool-size"),
                          ("redemption_pool", "voucherx.redemption.database.maximum-pool-size")):
            if flag in cli:
                layer.setdefault("app", {})[key] = cli[flag]
        if "otel_sampling" in cli:
            otel = layer.setdefault("environment", {}).setdefault("otel", {})
            otel.update(sampler="parentbased_traceidratio", sampler_arg=cli["otel_sampling"], enabled=True)
    for key in ("service_cpus", "driver_cpus", "collector_cpus"):
        if key in cli:
            result.setdefault("environment", {}).setdefault("cpu", {})[key] = cli[key]
    if measured and "repeat" in cli:
        batch = result.setdefault("batch", {})
        if batch.get("strategy") == "cpu_band":
            raise ValueError("cpu_band 使用 confirm_repetitions，不能同时传 --repeat")
        batch["repeat"] = cli["repeat"]
    return result


def measurement_settings(common, local, source):
    """合并窗口并校验预热、低速段和积压统计窗的包含关系。"""
    settings = {**MEASUREMENT, **fields(common, MEASUREMENT, "measurement"),
                **fields(local, MEASUREMENT, source + ".measurement")}
    for key in ("warmup_seconds", "warmup_low_rate_seconds"):
        if type(settings[key]) is not int or settings[key] < 0:
            raise ValueError(f"{source}.measurement.{key} 须为非负整数")
    if not positive_integer(settings["steady_seconds"]):
        raise ValueError(f"{source}.measurement.steady_seconds 须为正整数")
    if settings["warmup_low_rate_seconds"] > settings["warmup_seconds"]:
        raise ValueError(f"{source} 的低速预热段不能超过预热总时长")
    ratio = settings["warmup_claim_rate_ratio"]
    if not finite_number(ratio) or ratio > 1:
        raise ValueError(f"{source}.measurement.warmup_claim_rate_ratio 须在 (0, 1] 内")
    if settings["pending_window_seconds"] is None:
        settings["pending_window_seconds"] = 30 if settings["steady_seconds"] >= 180 else 10
    for key in ("pending_window_seconds", "segment_seconds"):
        if not positive_integer(settings[key]):
            raise ValueError(f"{source}.measurement.{key} 须为正整数")
    if 2 * settings["pending_window_seconds"] > settings["steady_seconds"]:
        raise ValueError(f"{source} 的积压首尾窗口不能重叠")
    if settings["segment_seconds"] > settings["steady_seconds"]:
        raise ValueError(f"{source} 的分段时长不能超过稳态窗口")
    return settings


def probe_settings(common, local, environment, source):
    """探针依赖显式验证，禁止隐式开启未声明的昂贵采集。"""
    probes = {**PROBES, **fields(common, PROBES, "observation.probes"),
              **fields(local, PROBES, source + ".observation.probes")}
    if any(type(value) is not bool for value in probes.values()):
        raise ValueError(f"{source}.observation.probes 中的开关须为布尔值")
    dependencies = {"pool_leases": ("grant",), "commit_details": ("pool_leases",),
                    "sql_details": ("commit_details",), "claim_entry_details": ("commit_details",)}
    for name, required in dependencies.items():
        if probes[name] and any(not probes[key] for key in required):
            raise ValueError(f"{source} 的 {name} 探针要求同时启用 {', '.join(required)}")
    if probes["commit_details"]:
        otel = environment["otel"]
        if not otel["enabled"] or otel["traces_exporter"] != "otlp":
            raise ValueError(f"{source} 的提交诊断需要启用 OTel OTLP 追踪")
        if otel["sampler"].endswith("traceidratio") and not otel["sampler_arg"]:
            raise ValueError(f"{source} 的提交诊断要求采样率大于零")
    return probes


def target_settings(common, local, cpu, source):
    """CPU 资源目标与业务判定独立；未声明时只输出资源观测。"""
    common = fields(common, {"cpu"}, "targets")
    local = fields(local, {"cpu"}, source + ".targets")
    if "cpu" not in common and "cpu" not in local:
        return {}
    settings = {**fields(common.get("cpu", {}), {"min_pct", "max_pct"}, "targets.cpu"),
                **fields(local.get("cpu", {}), {"min_pct", "max_pct"}, source + ".targets.cpu")}
    if set(settings) != {"min_pct", "max_pct"}:
        raise ValueError(f"{source}.targets.cpu 须同时声明 min_pct 和 max_pct")
    if any(not finite_number(value, inclusive=True) or value > 100 for value in settings.values()):
        raise ValueError(f"{source}.targets.cpu 的范围须为 0 至 100 的有限数")
    if settings["min_pct"] > settings["max_pct"]:
        raise ValueError(f"{source}.targets.cpu 的 min_pct 不得大于 max_pct")
    if cpu is None:
        raise ValueError(f"{source} 的 CPU 目标需要显式 environment.cpu 分组")
    return {"cpu": settings}


def steady_threshold_settings(values):
    """保留现行默认门槛，并接收公共或逐轮声明的同名覆盖。"""
    result = {**STEADY_THRESHOLDS, **{key: value for key, value in values.items() if key in STEADY_THRESHOLDS}}
    if "grant_rate_min" in values:
        result["grant_rate_min"] = values["grant_rate_min"]
    return result


def effective_performance_limits(gates, stages, scenario, targets):
    """按已验证的声明生成实际比较边界。阶段、场景和目标是本轮独立解析的副本。"""
    limits = steady_threshold_settings(gates)
    tolerance = Decimal(str(gates.get("relative_tolerance", 0)))
    if not tolerance:
        if scenario and "recovery_pending_limit" in scenario:
            scenario["recovery_pending_max"] = scenario["recovery_pending_limit"]
        return limits

    def boundary(value, *, lower):
        factor = 1 - tolerance if lower else 1 + tolerance
        return float(Decimal(str(value)) * factor)

    for key, value in limits.items():
        limits[key] = boundary(value, lower=key.endswith("_min"))
    for stage in stages or []:
        if "grant_rate_min" in stage:
            stage["grant_rate_min"] = boundary(stage["grant_rate_min"], lower=True)
        if stage["role"] == "recovery":
            stage["recovery_start_seconds"] = boundary(stage["recovery_start_seconds"], lower=False)
    if scenario:
        scenario["overload_cpu_pct"] = boundary(scenario["overload_cpu_pct"], lower=True)
        if scenario.get("recovery_pending_max") is not None:
            scenario["recovery_pending_max"] = scenario.get(
                "recovery_pending_limit", boundary(scenario["recovery_pending_max"], lower=False))
    if "cpu" in targets:
        cpu = targets["cpu"]
        cpu["min_pct"] = boundary(cpu["min_pct"], lower=True)
        cpu["max_pct"] = min(100, boundary(cpu["max_pct"], lower=False))
    limits["relative_tolerance"] = float(tolerance)
    return limits


def batch_settings(value, rounds):
    """展开声明式顺序的边界，CPU 搜索只校验固定模板与有限预算。"""
    raw = fields(value, set(BATCH) | SEARCH | {"sequence", "retry_invalid_per_step"}, "batch")
    batch = {**BATCH, **raw}
    if batch["strategy"] not in ("sequence", "cpu_band", "fixed_rate_steps", "redemption_steps"):
        raise ValueError("batch.strategy 须为 sequence、fixed_rate_steps、redemption_steps 或 cpu_band")
    if batch["strategy"] == "fixed_rate_steps":
        budget = batch.setdefault("retry_invalid_per_step", 1)
        if type(budget) is not int or budget < 0:
            raise ValueError("batch.retry_invalid_per_step 须为非负整数")
    elif "retry_invalid_per_step" in raw:
        raise ValueError("batch.retry_invalid_per_step 仅适用于 fixed_rate_steps")
    for key in ("repeat", "stop_after_consecutive_invalid"):
        if not positive_integer(batch[key]):
            raise ValueError(f"batch.{key} 须为正整数")
    for key in ("retry_invalid_per_round", "retry_invalid_total"):
        if type(batch[key]) is not int or batch[key] < 0:
            raise ValueError(f"batch.{key} 须为非负整数")
    if not finite_number(batch["cooldown_seconds"], inclusive=True):
        raise ValueError("batch.cooldown_seconds 须为非负有限数")
    if batch["strategy"] != "cpu_band":
        if SEARCH & raw.keys():
            raise ValueError("sequence 批次不能声明 CPU 搜索字段")
        sequence = batch.setdefault("sequence", list(rounds))
        if not isinstance(sequence, list) or not sequence or any(type(name) is not str or name not in rounds for name in sequence):
            raise ValueError("batch.sequence 须为非空的已声明轮名数组")
        if batch["strategy"] == "redemption_steps" and (
                batch["repeat"] != 1 or batch["retry_invalid_per_round"] or batch["retry_invalid_total"]
                or len(sequence) != 4 or len(set(sequence)) != 4 or set(sequence) != set(rounds)):
            raise ValueError("核销摸底需要四个独立档位，每档一次，重试预算为零")
    else:
        if any(getattr(trial.options, "stages", None) for trial in rounds.values()):
            raise ValueError("cpu_band 不支持 stages；阶段场景须用 sequence 批次")
        if "sequence" in raw or batch["repeat"] != 1:
            raise ValueError("cpu_band 不能声明 sequence 或使用 repeat 重复整批")
        for key in ("screen_round", "confirm_round"):
            if not isinstance(batch.get(key), str) or batch[key] not in rounds:
                raise ValueError(f"batch.{key} 须引用已声明的轮次")
        if "smoke_round" in batch and (not isinstance(batch["smoke_round"], str) or batch["smoke_round"] not in rounds):
            raise ValueError("batch.smoke_round 须引用已声明的轮次")
        for key, default in (("min_rate", 100), ("max_rate", 225), ("max_screen_rounds", 4), ("confirm_repetitions", 3)):
            batch.setdefault(key, default)
            if not positive_integer(batch[key]):
                raise ValueError(f"batch.{key} 须为正整数")
        rates = batch.setdefault("initial_rates", [150, 175])
        if not isinstance(rates, list) or not rates or any(not positive_integer(rate) for rate in rates):
            raise ValueError("batch.initial_rates 须为非空正整数数组")
        if len(set(rates)) != len(rates) or len(rates) > min(2, batch["max_screen_rounds"]):
            raise ValueError("batch.initial_rates 不得重复，最多两个且不超过 max_screen_rounds")
        if batch["min_rate"] > batch["max_rate"] or any(not batch["min_rate"] <= rate <= batch["max_rate"] for rate in rates):
            raise ValueError("batch.initial_rates 须位于 min_rate 至 max_rate 范围")
        for key in ("screen_round", "confirm_round"):
            if not rounds[batch[key]].options.targets.get("cpu"):
                raise ValueError(f"batch.{key} 的轮次必须声明 CPU 目标")
        screen, confirm = (rounds[batch[key]].options for key in ("screen_round", "confirm_round"))
        if screen.targets != confirm.targets:
            raise ValueError("CPU 筛查与确认轮次必须使用相同的 CPU 目标")
    return batch
