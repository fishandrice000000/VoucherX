"""解析压测环境、观察预算与门槛，生成供运行和复算使用的口径。"""

from dataclasses import dataclass
import math
import os
from pathlib import Path
import re
import shutil
import sys
from urllib.parse import unquote, urlsplit

JVM = {"heap_initial_mib": 256, "heap_max_mib": 512, "active_processors": 4}
REDIS = {"appendonly": False, "appendfsync": "everysec", "rdb_save": []}
ROCKETMQ = {"read_queues": 8, "write_queues": 8}
OTEL = {
    "service_name": "voucherx-spec06", "sampler": "always_on", "sampler_arg": None,
    "traces_exporter": "logging", "logs_exporter": "none", "metrics_exporter": "none",
    "bsp_schedule_delay_ms": 200, "endpoint": None, "protocol": "http/protobuf", "headers_env": None,
}
THRESHOLDS = {
    "relative_tolerance",
    "grant_rate_min", "redemption_success_min", "redemption_p99_ms_max",
    "audit_grant_drop_pct_max", "audit_redemption_p99_increase_pct_max", "audit_detection_seconds_max",
    "throughput_ratio_min", "entry_p99_ms_max", "terminal_p99_ms_max", "pending_growth_max",
    "oldest_pending_seconds_max", "drain_seconds_max",
}
OBSERVATION = {"sample_interval_ms": 250, "recovery_stable_seconds": 0.5, "recovery_timeout_seconds": None}
MYSQL_HISTORY = {"events_statements_history_long_size": 30000, "events_waits_history_long_size": 50000}
CPU_ITEM = re.compile(r"([0-9]+)(?:-([0-9]+))?")


@dataclass(frozen=True)
class CpuAffinity:
    requested: dict[str, str]
    service: frozenset[int]
    driver: frozenset[int]
    caller: frozenset[int]
    taskset: str
    collector: frozenset[int] | None = None


def parse_cpu_list(value, label, available=None):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} 须为非空 CPU 列表，如 4-7 或 4,6-7")
    cpus = set()
    for item in value.split(","):
        match = CPU_ITEM.fullmatch(item.strip())
        if not match:
            raise ValueError(f"{label} 含非法 CPU 编号或区间：{item!r}")
        first = int(match[1])
        last = int(match[2]) if match[2] is not None else first
        if first > last:
            raise ValueError(f"{label} 含反向 CPU 区间：{item!r}")
        if available is not None and (last > max(available) or
                                      any(cpu not in available for cpu in range(first, last + 1))):
            raise ValueError(f"{label} 的 {item!r} 超出调用者有效 CPU 掩码 {cpu_list(available)}")
        cpus.update(range(first, last + 1))
    return frozenset(cpus)


def cpu_list(cpus):
    ranges = []
    for cpu in sorted(cpus):
        if ranges and ranges[-1][1] + 1 == cpu:
            ranges[-1][1] = cpu
        else:
            ranges.append([cpu, cpu])
    return ",".join(str(first) if first == last else f"{first}-{last}" for first, last in ranges)


def configured_cpu(value):
    label = "environment.cpu"
    settings = fields(value, {"service_cpus", "driver_cpus", "collector_cpus"}, label)
    if not sys.platform.startswith("linux") or not all(
        hasattr(os, method) for method in ("sched_getaffinity", "sched_setaffinity")
    ):
        raise ValueError(f"{label} 需要支持 CPU 亲和性的 Linux")
    caller = frozenset(os.sched_getaffinity(0))
    service = parse_cpu_list(settings.get("service_cpus"), f"{label}.service_cpus", caller)
    driver = parse_cpu_list(settings.get("driver_cpus"), f"{label}.driver_cpus", caller)
    if overlap := service & driver:
        raise ValueError(f"{label} 的两组 CPU 须互斥，重叠掩码为 {cpu_list(overlap)}")
    collector = parse_cpu_list(settings["collector_cpus"], f"{label}.collector_cpus", caller) if "collector_cpus" in settings else None
    if collector is not None and (overlap := collector & (service | driver)):
        raise ValueError(f"{label} 的 Collector CPU 须与服务及发生器互斥，重叠掩码为 {cpu_list(overlap)}")
    taskset = shutil.which("taskset")
    if taskset is None:
        raise ValueError(f"{label} 需要可执行的 taskset")
    return CpuAffinity(dict(settings), service, driver, caller, taskset, collector)


def require_cpu_mask(effective, expected, label):
    if effective != expected:
        raise RuntimeError(f"{label} 的实际 CPU 掩码 {cpu_list(effective)} 与预期 {cpu_list(expected)} 不符")


def fields(value, allowed, label):
    if not isinstance(value, dict):
        raise ValueError(f"{label} 必须为 TOML 表")
    unknown = set(value) - set(allowed)
    if unknown:
        raise ValueError(f"{label} 含未知字段 {', '.join(sorted(unknown))}")
    return value


def finite_number(value, limit=0, inclusive=False):
    return (type(value) in (int, float) and math.isfinite(value)
            and (value >= limit if inclusive else value > limit))


def positive_integer(value, upper=2**31 - 1):
    return type(value) is int and 0 < value <= upper


def preflight_environment(document, cli, config):
    """解析只在实验级生效的路径、Redis 设置和 CPU 分组。"""
    env = fields(document.get("environment", {}), {"jvm", "redis", "rocketmq", "otel", "cpu", "mysql"}, "environment")
    otel = fields(env.get("otel", {}), set(OTEL) | {"enabled", "agent"}, "environment.otel")
    directory = config.resolve().parent if config else Path.cwd()

    def file(key, from_file):
        if key in cli:
            return cli[key].resolve()
        if from_file is None:
            return None
        if not isinstance(from_file, str) or not from_file.strip():
            raise ValueError(f"{key} 路径须为非空字符串")
        return (directory / from_file).resolve()

    raw_redis = fields(env.get("redis", {}), REDIS, "environment.redis")
    redis = {**REDIS, **raw_redis}
    if type(redis["appendonly"]) is not bool or redis["appendfsync"] not in ("always", "everysec", "no"):
        raise ValueError("environment.redis 需要布尔 appendonly 和合法 appendfsync")
    save = redis["rdb_save"]
    if not isinstance(save, list) or any(
        not isinstance(pair, list) or len(pair) != 2 or not all(positive_integer(value) for value in pair)
        for pair in save
    ):
        raise ValueError("environment.redis.rdb_save 须为 [[秒数, 写入次数], ...]，空数组关闭 RDB")
    cpu = configured_cpu(env["cpu"]) if "cpu" in env else None
    return env, redis, file("jar", document.get("jar")), file("agent", otel.get("agent")), cpu


def mysql_settings(common, measured):
    """MySQL 历史表容量按整个实验固定，旧实验未声明时保持原容器默认。"""
    values = fields(common.get("mysql", {}), MYSQL_HISTORY, "environment.mysql")
    result = {**(MYSQL_HISTORY if measured else {}), **values}
    if any(not positive_integer(value) for value in result.values()):
        raise ValueError("environment.mysql 的历史表容量须为正整数")
    return result


def round_environment(common, local, agent, mode, tracing, source):
    """计算每轮 JVM、主题队列与 Agent 配置，环境凭据只读取变量名。"""
    local = fields(local, {"jvm", "rocketmq", "otel"}, source + ".environment")
    groups = {}
    for name, default in (("jvm", JVM), ("rocketmq", ROCKETMQ), ("otel", OTEL)):
        common_keys = set(default)
        local_keys = set(default)
        if name == "otel":
            common_keys.update(("enabled", "agent"))
            local_keys.add("enabled")
        previous = fields(common.get(name, {}), common_keys, "environment." + name)
        current = fields(local.get(name, {}), local_keys, f"{source}.environment.{name}")
        groups[name] = {**default, **{key: value for key, value in (previous | current).items() if key != "agent"}}
    jvm, mq, otel = (groups[key] for key in ("jvm", "rocketmq", "otel"))
    if (not all(positive_integer(value) for value in jvm.values())
            or jvm["heap_initial_mib"] > jvm["heap_max_mib"]):
        raise ValueError(f"{source}.environment.jvm 须使用正整数且初始堆不大于最大堆")
    if not all(positive_integer(value) for value in mq.values()):
        raise ValueError(f"{source}.environment.rocketmq 队列数须为正整数")
    if mq["write_queues"] > mq["read_queues"]:
        raise ValueError(f"{source}.environment.rocketmq 写队列须有对应的读队列，write_queues 不得大于 read_queues")
    if mode == "spec06" and "enabled" in otel:
        raise ValueError(f"{source} 的 spec06 场景选择是否启用 Agent")
    enabled = otel.pop("enabled", tracing if mode == "spec06" else agent is not None)
    if type(enabled) is not bool or (enabled and agent is None):
        raise ValueError(f"{source} 启用 Agent 需要布尔 enabled 和有效 agent 路径")
    validate_otel(otel, source)
    return {"jvm": jvm, "rocketmq": mq, "otel": {**otel, "enabled": enabled}}


def validate_otel(otel, source):
    name = f"{source}.environment.otel"
    if not isinstance(otel["service_name"], str) or not re.fullmatch(r"[a-zA-Z0-9_.-]+", otel["service_name"]):
        raise ValueError(f"{name}.service_name 应为非空的字母、数字、点、下划线或连字符")
    samplers = ("always_on", "always_off", "traceidratio",
                "parentbased_always_on", "parentbased_always_off", "parentbased_traceidratio")
    if otel["sampler"] not in samplers:
        raise ValueError(f"{name}.sampler 无效")
    ratio = otel["sampler_arg"]
    if otel["sampler"].endswith("traceidratio"):
        if not finite_number(ratio, inclusive=True) or ratio > 1:
            raise ValueError(f"{name}.sampler_arg 须在 [0, 1] 内")
    elif ratio is not None:
        raise ValueError(f"{name}.sampler_arg 仅用于 traceidratio 采样器")
    if any(otel[f"{signal}_exporter"] not in ("none", "logging", "otlp") for signal in ("traces", "logs", "metrics")):
        raise ValueError(f"{name} 的导出器须为 none、logging 或 otlp")
    if not positive_integer(otel["bsp_schedule_delay_ms"]) or otel["protocol"] not in ("grpc", "http/protobuf"):
        raise ValueError(f"{name} 的 BSP 间隔须为正整数，协议须为 grpc 或 http/protobuf")
    endpoint = otel["endpoint"]
    if endpoint is not None:
        try:
            link = urlsplit(endpoint) if isinstance(endpoint, str) else None
            valid = (link and link.scheme in ("http", "https") and link.hostname
                     and link.port != 0 and link.username is None and link.password is None
                     and not link.query and not link.fragment)
        except ValueError:
            valid = False
        if not valid:
            raise ValueError(f"{name}.endpoint 须为不含凭据、查询串或片段的 HTTP(S) 地址")
    key = otel["headers_env"]
    if key is not None and (not isinstance(key, str) or not re.fullmatch(r"[A-Z_][A-Z_0-9]*", key)
                            or not os.environ.get(key)):
        raise ValueError(f"{name}.headers_env 须引用非空环境变量")


def observe_settings(common, per_round, load, source):
    """保存记录采样和重启恢复的时间上限，单位与配置名一致。"""
    allowed = set(OBSERVATION) | {"probes", "driver_gc_disabled", "application_interval_ms",
                                  "lock_interval_ms", "broker_interval_ms", "commit_pairing_scope", "group_commit_chain",
                                  "group_commit_window_start_s", "redo_lsn", "verify_trial_inputs", "isolated_mysql", "wait_causes"}
    common = fields(common, allowed, "observation")
    per_round = fields(per_round, allowed, source + ".observation")
    result = {**OBSERVATION, **{key: value for key, value in common.items() if key != "probes"},
              **{key: value for key, value in per_round.items() if key != "probes"}}
    if "driver_gc_disabled" in result and type(result["driver_gc_disabled"]) is not bool:
        raise ValueError(f"{source}.observation.driver_gc_disabled 须为布尔值")
    if "verify_trial_inputs" in result and type(result["verify_trial_inputs"]) is not bool:
        raise ValueError(f"{source}.observation.verify_trial_inputs 须为布尔值")
    if "wait_causes" in result and type(result["wait_causes"]) is not bool:
        raise ValueError(f"{source}.observation.wait_causes 须为布尔值")
    if result.get("wait_causes") and not result.get("isolated_mysql"):
        raise ValueError(f"{source}.observation.wait_causes 需要独立采集器")
    if "isolated_mysql" in result and type(result["isolated_mysql"]) is not bool:
        raise ValueError(f"{source}.observation.isolated_mysql 须为布尔值")
    if "group_commit_chain" in result and type(result["group_commit_chain"]) is not bool:
        raise ValueError(f"{source}.observation.group_commit_chain 须为布尔值")
    if "redo_lsn" in result and type(result["redo_lsn"]) is not bool:
        raise ValueError(f"{source}.observation.redo_lsn 须为布尔值")
    start = result.get("group_commit_window_start_s", 115)
    if type(start) is not int or start < 0:
        raise ValueError(f"{source}.observation.group_commit_window_start_s 须为非负整数")
    if result.get("commit_pairing_scope", "whole_round") not in ("whole_round", "target_window"):
        raise ValueError(f"{source}.observation.commit_pairing_scope 须为 whole_round 或 target_window")
    for key in ("application_interval_ms", "lock_interval_ms", "broker_interval_ms"):
        if key in result and not positive_integer(result[key]):
            raise ValueError(f"{source}.observation.{key} 须为正整数")
    if not positive_integer(result["sample_interval_ms"]):
        raise ValueError(f"{source}.observation.sample_interval_ms 须为正整数")
    if result["recovery_timeout_seconds"] is None:
        result["recovery_timeout_seconds"] = load["drain_timeout_seconds"]
    for key in ("recovery_stable_seconds", "recovery_timeout_seconds"):
        if not finite_number(result[key]):
            raise ValueError(f"{source}.observation.{key} 须为正数")
    if result["recovery_stable_seconds"] > result["recovery_timeout_seconds"]:
        raise ValueError(f"{source} 的稳定观测时长超过恢复预算")
    return result


def configured_thresholds(common, local, source):
    result = {**fields(common, THRESHOLDS, "thresholds"), **fields(local, THRESHOLDS, source + ".thresholds")}
    for key, value in result.items():
        if not finite_number(value, inclusive=True):
            raise ValueError(f"{source}.thresholds.{key} 须为非负数")
        if key == "relative_tolerance" and value >= 1:
            raise ValueError(f"{source}.thresholds.relative_tolerance 须在 [0, 1) 内")
        if key in {"redemption_success_min", "throughput_ratio_min"} and value > 1:
            raise ValueError(f"{source}.thresholds.{key} 须在 [0, 1] 内")
    return result


def jvm_flags(settings):
    return [f"-Xms{settings['heap_initial_mib']}m", f"-Xmx{settings['heap_max_mib']}m",
            f"-XX:ActiveProcessorCount={settings['active_processors']}"]


def agent_environment(settings):
    """传给 Agent 的环境只在进程内包含导出头，归档使用配置字段。"""
    values = {
        "OTEL_SERVICE_NAME": settings["service_name"],
        "OTEL_TRACES_SAMPLER": settings["sampler"],
        "OTEL_BSP_SCHEDULE_DELAY": str(settings["bsp_schedule_delay_ms"]),
        "OTEL_EXPORTER_OTLP_PROTOCOL": settings["protocol"],
    }
    for signal in ("traces", "logs", "metrics"):
        values[f"OTEL_{signal.upper()}_EXPORTER"] = settings[f"{signal}_exporter"]
    if settings["sampler_arg"] is not None:
        values["OTEL_TRACES_SAMPLER_ARG"] = str(settings["sampler_arg"])
    if settings["endpoint"]:
        values["OTEL_EXPORTER_OTLP_ENDPOINT"] = settings["endpoint"]
    if settings["headers_env"]:
        values["OTEL_EXPORTER_OTLP_HEADERS"] = os.environ[settings["headers_env"]]
    return values


def archive_output(stream, path, secrets):
    """逐行过滤已知凭据和导出头，供运行中读取业务日志及事后复算。"""
    header_values = secrets[-1].split(",") if secrets[-1] else []
    protected = {value for value in secrets if value}
    for header in header_values:
        name, separator, value = header.partition("=")
        if separator and value and name:
            protected.update((value, unquote(value)))
    protected = sorted(protected, key=len, reverse=True)
    with stream, path.open("w", encoding="utf-8", buffering=1) as log:
        for line in stream:
            for value in protected:
                line = line.replace(value, "[redacted]")
            log.write(line)


def capacity_performance(row, kind, thresholds):
    """依证据和适用业务判断门槛，空值保留为未知。"""
    status = {}
    checks = (
        ("actual_grant_rate", "grant_rate_min", "actual_grants_per_second", kind != "redeem", True),
        ("redemption_success", "redemption_success_min", "redemption_success_rate", kind != "claim", True),
        ("redemption_p99", "redemption_p99_ms_max", "redemption_p99_ms", kind != "claim", False),
    )
    for name, key, metric, applicable, lower_bound in checks:
        value = row.get(metric)
        if not applicable:
            status[name] = "not_applicable"
        elif key not in thresholds:
            status[name] = "ungraded"
        elif value is None:
            status[name] = None
        elif name == "actual_grant_rate" and value < thresholds[key] <= row.get("possible_grants_per_second", value):
            status[name] = None
        else:
            status[name] = value >= thresholds[key] if lower_bound else value <= thresholds[key]
    return status
