"""在创建评测资源前解析 TOML、CLI 和各场景的应用启动配置。"""

from argparse import Namespace
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import json
import math
from pathlib import Path
import re
import tomllib
from zipfile import ZipFile

from experiment import configured_thresholds, mysql_settings, observe_settings, preflight_environment, round_environment
from capacity_config import (apply_cli, batch_settings, measurement_settings, probe_settings,
                             effective_performance_limits, target_settings)
from scenario_config import (offset_stages, scenario_settings, stage_measurement, stage_settings,
                             validate_stage_limits)
from arrival_replay import read_arrivals, redemption_overlay, regular_offsets
from workload import capacity_workload

RATE = "voucherx.claim.redis.tokens-per-second"
CAPACITY = "voucherx.claim.redis.token-capacity"
ADMISSION = "voucherx.claim.admission."
SAMPLE_VALIDITY = ADMISSION + "sample-validity"
DELIVERY = "voucherx.claim.delivery."
REDEMPTION = "voucherx.redemption.database."
POOL = "spring.datasource.hikari."
SHARED = REDEMPTION + "shared"
ORDINARY_MAX = POOL + "maximum-pool-size"
SUITES = ("admission", "audit", "isolation", "buckets", "restart", "otel")
LOAD_DEFAULTS = {
    "seconds": 3, "claim_rate": 24, "burst_rate": 75, "redemption_rate": 12,
    "concurrency": 64, "seed": 20261128, "request_timeout_seconds": 4, "drain_timeout_seconds": 20,
    "replay_share": 0.0,
}
LOAD_CLI = {key: key for key in LOAD_DEFAULTS if key != "replay_share"}
LOAD_CLI.update(request_timeout_seconds="request_timeout", drain_timeout_seconds="drain_timeout")
FIXTURE_DEFAULTS = {"activity_count": 2, "buckets": 4, "quantity_per_activity": None, "max_users": 1000,
                    "hot_activity_share": None, "user_distribution": "unique", "claim_users": None}
SPEC_APP = {
    ORDINARY_MAX: 8,
    POOL + "connection-timeout": 1000,
    "spring.flyway.connect-retries": 2,
    "voucherx.claim.lock-wait-seconds": 2,
    "mybatis-plus.configuration.default-statement-timeout": 4,
    "voucherx.database.ordinary.connect-timeout-millis": 4000,
    "voucherx.database.ordinary.socket-timeout-millis": 4000,
    REDEMPTION + "maximum-pool-size": 4,
    SHARED: False,
    RATE: 30,
    CAPACITY: 12,
    ADMISSION + "adaptive": False,
    ADMISSION + "sample-delay": "250ms",
    ADMISSION + "sample-validity": "2s",
    ADMISSION + "protection-limit": 60,
    ADMISSION + "warning-limit": 20,
    ADMISSION + "resume-limit": 10,
    ADMISSION + "minimum-rate": 1,
    ADMISSION + "increase-step": 5,
    DELIVERY + "consumer-concurrency": 4,
    DELIVERY + "connect-delay": "250ms",
    DELIVERY + "scan-delay": "250ms",
    DELIVERY + "retry-interval": "1s",
    "voucherx.claim.first-check-delay": "1s",
    "voucherx.claim.entry-scan-delay": "300ms",
    "voucherx.audit.enabled": False,
    "voucherx.audit.scan-delay": "400ms",
    "logging.level.com.voucherx.audit": "DEBUG",
    "logging.level.com.voucherx.admission": "DEBUG",
}
EVIDENCE_APP = {
    POOL + "pool-name": "voucherx-ordinary",
    "logging.level.com.voucherx.claim.DefaultClaimSubmissionService": "DEBUG",
    "spring.output.ansi.enabled": "never",
}
MANAGED = {
    "server.address", "server.port", "management.server.address", "management.server.port",
    "management.endpoints.web.exposure.include", "spring.profiles.active",
    "spring.datasource.url", "spring.datasource.username", "spring.datasource.password",
    "voucherx.claim.redis.uri", DELIVERY + "nameserver", DELIVERY + "topic", DELIVERY + "consumer-group",
    "voucherx.dev-auth.credentials", POOL + "connection-init-sql",
}
EXTRA_APP = {
    ORDINARY_MAX: 10,
    POOL + "minimum-idle": 0,
    POOL + "pool-name": "voucherx-ordinary",
    POOL + "idle-timeout": 600000,
    POOL + "keepalive-time": 120000,
    POOL + "max-lifetime": 1800000,
    "spring.flyway.connect-retries": 0,
    "spring.output.ansi.enabled": "never",
    "logging.level.root": "INFO",
    "logging.level.com.voucherx.audit": "INFO",
    "logging.level.com.voucherx.admission": "INFO",
    "logging.level.com.voucherx.claim.DefaultClaimSubmissionService": "INFO",
    "server.tomcat.threads.max": 200,
    "server.tomcat.threads.min-spare": 10,
    "server.tomcat.threads.max-queue-capacity": 2147483647,
    "server.tomcat.accept-count": 100,
    "server.tomcat.max-connections": 8192,
    "server.tomcat.max-keep-alive-requests": 100,
    "server.tomcat.connection-timeout": "60s",
    "server.tomcat.keep-alive-timeout": "60s",
    "spring.threads.virtual.enabled": False,
}
FIXED_JAR_KEYS = {"mybatis-plus.type-handlers-package"}
DURATION = re.compile(r"([0-9]+)(ns|us|ms|s|m|h|d)")
DURATION_SCALE = {"ns": 1e-9, "us": 1e-6, "ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400}
ROUND_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}")
LOG_LEVELS = {"TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL", "OFF"}


@dataclass(frozen=True)
class Round:
    name: str
    options: Namespace
    kind: str = "mixed"
    suite: str = "ordinary"
    tracing: bool = False


def require(condition, message):
    if not condition:
        raise ValueError(message)


def table(value, fields, source):
    require(isinstance(value, dict), f"{source} 必须是 TOML 表")
    unknown = value.keys() - fields
    require(not unknown, f"{source} 含未知字段 {', '.join(sorted(unknown))}")
    return value


def parse_document(path):
    if path is None:
        return {}, None
    raw = path.read_bytes()
    doc = table(tomllib.loads(raw.decode()), {
        "version", "mode", "jar", "load", "fixtures", "app", "spec06", "rounds",
        "environment", "observation", "thresholds", "measurement", "targets", "batch",
    }, str(path))
    require(type(doc.get("version")) is int and doc["version"] == 1, "version 必须为整数 1")
    require(doc.get("mode") in ("spec06", "capacity"), "mode 必须为 spec06 或 capacity")
    return doc, hashlib.sha256(raw).hexdigest()


def jar_properties(path):
    with ZipFile(path) as jar:
        properties = jar.read("BOOT-INF/classes/application.properties").decode()
    return dict(line.split("=", 1) for raw in properties.splitlines()
                if (line := raw.strip()) and not line.startswith("#"))


def scalar_default(value):
    if value in ("true", "false"):
        return value == "true"
    if re.fullmatch(r"-?\d+", value):
        return int(value)
    if re.fullmatch(r"-?\d+\.\d+", value):
        return float(value)
    return value


def duration_seconds(value):
    match = DURATION.fullmatch(value) if isinstance(value, str) else None
    require(match is not None and len(match[1]) <= 12, "时长须带单位，如 250ms、2s 或 10m")
    return int(match[1]) * DURATION_SCALE[match[2]]


def sensitive(key):
    return any(word in key.casefold().split(".") for word in ("password", "credentials", "token", "headers"))


def app_values(value, defaults, source):
    require(isinstance(value, dict), f"{source} 必须是 TOML 表，Spring 键名需要加引号")
    for key, setting in value.items():
        name = f'{source}."{key}"'
        require(key not in MANAGED and not sensitive(key), f"{name} 由评测脚本管理")
        require(key in defaults and key not in FIXED_JAR_KEYS, f"{name} 不是支持的应用参数")
        default = defaults[key]
        if type(default) is bool:
            require(type(setting) is bool, f"{name} 必须为布尔值")
        elif type(default) is int:
            minimum = -1 if key.endswith(("initialization-fail-timeout", "max-keep-alive-requests")) else 1
            if key.endswith(("minimum-idle", "idle-timeout", "keepalive-time", "max-lifetime",
                             "connect-retries", "resume-limit")):
                minimum = 0
            is_long = key.startswith(POOL) or key in {ADMISSION + suffix for suffix in
                                                       ("resume-limit", "warning-limit", "protection-limit")}
            ceiling = 2**63 - 1 if is_long else 2**31 - 1
            require(type(setting) is int and minimum <= setting <= ceiling, f"{name} 须为 {minimum} 至 {ceiling} 的整数")
        elif type(default) is float:
            require(type(setting) in (int, float) and 0 < setting < 1, f"{name} 须在 0 与 1 之间")
        elif DURATION.fullmatch(default):
            try:
                seconds = duration_seconds(setting)
                require(seconds > 0, "时长须大于零")
                if key == "voucherx.claim.filter-rebuild.lease-duration":
                    require(seconds >= 0.001, "Redis 重建租约须至少为 1ms")
            except ValueError as error:
                raise ValueError(f"{name} {error}") from error
        else:
            require(isinstance(setting, str) and setting.strip(), f"{name} 必须为非空字符串")
            if key.startswith("logging.level."):
                require(setting.upper() in LOG_LEVELS, f"{name} 日志级别无效")
            if key == "spring.output.ansi.enabled":
                require(setting in ("detect", "always", "never"), f"{name} 须为 detect、always 或 never")
    return dict(value)


def unique_app(layer, data, defaults, source):
    app = app_values(data.get("app", {}), defaults, source + ".app")
    load = table(data.get("load", {}), set(LOAD_DEFAULTS) | {"kind", "rate", "capacity"}, source + ".load")
    for alias, key in (("rate", RATE), ("capacity", CAPACITY)):
        if alias in load:
            value = app_values({key: load[alias]}, defaults, f"{source}.load.{alias}")[key]
            require(key not in app or app[key] == value,
                    f'{source}.load.{alias} 与 {source}.app."{key}" 冲突')
            app[key] = value
    layer.update(app)
    return load


def round_tables(doc):
    values = doc.get("rounds", [])
    require(isinstance(values, list), "rounds 须使用 [[rounds]]")
    rounds = {}
    for entry in values:
        table(entry, {"name", "load", "fixtures", "app", "environment", "observation", "thresholds",
                      "measurement", "targets", "scenario", "stages", "arrivals"}, "rounds")
        name = entry.get("name")
        require(isinstance(name, str) and ROUND_NAME.fullmatch(name), "轮名须为 1–48 个字母、数字、下划线或连字符")
        collision = name.replace("-", "_").lower()
        require(all(seen.replace("-", "_").lower() != collision for seen in rounds), f"重复轮名或 MQ 名称冲突 {name}")
        require(name not in {"broker", "mysql", "redis", "images", "summary", "comparison", "environment",
                             "thresholds", "plan"}, f"轮名 {name} 与归档保留名冲突")
        rounds[name] = entry
    return rounds


def resolve_load(mode, layers, cli, kind, source):
    load = dict(LOAD_DEFAULTS)
    for entry in layers:
        load.update({key: value for key, value in entry.items() if key in LOAD_DEFAULTS})
        if "kind" in entry:
            require(mode == "capacity", f"{source} 的 spec06 场景决定 load.kind")
            kind = entry["kind"]
    load.update({key: cli[arg] for key, arg in LOAD_CLI.items() if arg in cli})
    for key, value in load.items():
        if key == "replay_share":
            require(type(value) in (int, float) and 0 <= value < 1, f"{source}.load.replay_share 须在 [0, 1) 内")
            require(mode == "capacity" or not value, f"{source} 的 spec06 保留原有请求画像")
        elif key in {"request_timeout_seconds", "drain_timeout_seconds"}:
            require(type(value) in (int, float) and math.isfinite(value) and value > 0,
                    f"{source}.load.{key} 须为正数，单位秒")
        elif key == "seed":
            require(type(value) is int, f"{source}.load.seed 须为整数")
        else:
            require(type(value) is int and value > 0, f"{source}.load.{key} 须为正整数")
    require(kind in ("claim", "redeem", "mixed"), f"{source}.load.kind 须为 claim、redeem 或 mixed")
    return load, kind


def resolve_fixtures(mode, common, local, cli, forced, source):
    fixtures = dict(FIXTURE_DEFAULTS)
    for entry in (common, local):
        table(entry, set(FIXTURE_DEFAULTS) | {"preissued_redemptions"}, source + ".fixtures")
        if mode == "spec06":
            require(set(entry) <= {"buckets"}, f"{source} 的 spec06 保留原有夹具，仅开放 fixtures.buckets")
        fixtures.update(entry)
    if "buckets" in cli:
        fixtures["buckets"] = cli["buckets"]
    if forced is not None:
        if "buckets" in local:
            requested = local["buckets"]
            require(type(requested) is int and requested == forced,
                    f"{source}.fixtures.buckets = {requested!r} 与场景固定桶数 {forced} 冲突")
        fixtures["buckets"] = forced
    for key in ("activity_count", "buckets", "quantity_per_activity", "max_users", "claim_users"):
        value = fixtures[key]
        if key in {"quantity_per_activity", "claim_users"} and value is None:
            continue
        require(type(value) is int and value > 0, f"{source}.fixtures.{key} 须为正整数")
    require(fixtures["buckets"] <= 256, f"{source}.fixtures.buckets 不得超过 256")
    qty = fixtures["quantity_per_activity"]
    require(qty is None or fixtures["buckets"] <= qty <= 2**63 - 1,
            f"{source}.fixtures.quantity_per_activity 须不小于桶数，且在 Java long 范围内")
    hot_share = fixtures["hot_activity_share"]
    require(hot_share is None or (type(hot_share) in (int, float) and 0 <= hot_share <= 1),
            f"{source}.fixtures.hot_activity_share 须在 [0, 1] 内")
    require(fixtures["activity_count"] > 1 or hot_share in (None, 1),
            f"{source} 的单活动夹具要求 hot_activity_share = 1")
    distribution = fixtures["user_distribution"]
    require(distribution in ("unique", "round-robin", "uniform"),
            f"{source}.fixtures.user_distribution 须为 unique、round-robin 或 uniform")
    require((distribution == "unique") == (fixtures["claim_users"] is None),
            f"{source}.fixtures.claim_users 仅用于 round-robin 或 uniform，且这两类需明确账号池大小")
    return fixtures


def validate_app(settings, source):
    s = settings
    def need(condition, explanation):
        require(condition, f"{source}.app {explanation}")

    for key in (POOL + "connection-timeout", POOL + "validation-timeout"):
        need(s[key] >= 250, f"{key} 须至少为 250ms")
    need(s.get(POOL + "minimum-idle", 0) <= s[ORDINARY_MAX], "普通池 minimum-idle 超过 maximum-pool-size")
    need(duration_seconds(s[REDEMPTION + "connection-timeout"]) >= 0.25, "核销池 connection-timeout 须至少为 250ms")
    need(s.get(REDEMPTION + "minimum-idle", 0) <= s[REDEMPTION + "maximum-pool-size"],
         "核销池 minimum-idle 超过 maximum-pool-size")
    for key in ("voucherx.claim.lock-wait-seconds", REDEMPTION + "lock-wait-seconds"):
        need(s[key] <= 1073741824, f"{key} 超过 MySQL 行锁等待上限")
    need(s[REDEMPTION + "lock-wait-seconds"] < s[REDEMPTION + "database-timeout-seconds"] <= (2**31 - 1) // 1000,
         "核销数据库时限须大于行锁等待且能换算为毫秒")
    need(s[ADMISSION + "resume-limit"] < s[ADMISSION + "warning-limit"] < s[ADMISSION + "protection-limit"],
         "须满足 resume-limit < warning-limit < protection-limit")
    delay = duration_seconds(s[ADMISSION + "sample-delay"])
    need(0.001 <= delay < duration_seconds(s[ADMISSION + "sample-validity"]), "采样间隔须至少 1ms 且小于样本有效期")
    minimum, maximum = s[ADMISSION + "minimum-rate"], s[ADMISSION + "maximum-rate"]
    need(minimum <= s[ADMISSION + "resume-rate"] <= maximum and s[ADMISSION + "increase-step"] <= maximum,
         "AIMD 恢复速率须在上下限内，增加步长不得超过最大速率")
    need(not s[ADMISSION + "adaptive"] or minimum <= s[RATE] <= maximum, "AIMD 初始令牌速率须在上下限内")
    need(0.001 <= duration_seconds(s["voucherx.claim.redis.inspection-delay"]) <= 86400,
         "Redis 预占巡检延迟须在 1ms 至 1 天之间")
    for prefix in ("voucherx.claim.redis.", DELIVERY):
        need(s[prefix + "breaker-failure-percent"] <= 100, f"{prefix}breaker-failure-percent 须在 1–100")
    for key in ("voucherx.claim.redis.timeout", DELIVERY + "send-timeout"):
        need(duration_seconds(s[key]) >= 0.001, f"{key} 须至少为 1ms")
    need(duration_seconds(s["voucherx.claim.zero-quota-sustained"])
         < duration_seconds(s["voucherx.claim.zero-quota-quiet-period"]), "零配额持续期须小于静默期")


def specs(suites, repeat, agent):
    rounds = [("baseline-redemption", {"kind": "redeem"}), ("baseline-grant", {"kind": "claim"})]
    variants = {
        "admission": (("fixed", {"adaptive": False}), ("aimd", {"adaptive": True})),
        "audit": (("off", {"auditing": False}), ("on", {"auditing": True})),
        "otel": (("off", {}), ("on", {"tracing": True})),
        "isolation": (("shared", {"shared": True}), ("dedicated", {"shared": False})),
        "buckets": (("one", {"forced_buckets": 1}), ("multi", {})),
    }
    pairs = {}
    for suite in suites:
        if suite not in variants:
            continue
        pairs[suite] = []
        for index in range(1, repeat + 1):
            group = [(f"{suite}-{role}-{index}", {"suite": suite, **flags}) for role, flags in variants[suite]]
            pairs[suite].append(tuple(name for name, _ in group))
            rounds.extend(group if index % 2 else reversed(group))
    if "audit" in suites:
        rounds.append(("audit-differences", {"auditing": True, "forced_buckets": 1}))
    if "restart" in suites:
        rounds.append(("restart-off", {"forced_buckets": 2}))
        if agent:
            rounds.append(("restart-on", {"tracing": True, "forced_buckets": 2}))
        rounds.append(("restart-mixed", {"forced_buckets": 2, "mixed_restart": True}))
    return rounds, pairs


def configure(cli, root, document_override=None):
    if document_override is None:
        doc, digest = parse_document(cli.get("config"))
    else:
        doc = deepcopy(document_override)
        table(doc, {"version", "mode", "jar", "load", "fixtures", "app", "spec06", "rounds",
                    "environment", "observation", "thresholds", "measurement", "targets", "batch"}, "派生实验")
        require(type(doc.get("version")) is int and doc["version"] == 1, "version 必须为整数 1")
        require(doc.get("mode") in ("spec06", "capacity"), "mode 必须为 spec06 或 capacity")
        digest = hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    doc = apply_cli(doc, cli)
    mode = doc.get("mode", "spec06")
    measured = "measurement" in doc
    require(not measured or mode == "capacity", "measurement 仅适用于 capacity")
    require(measured or not ({"targets", "batch"} & doc.keys()), "targets 和 batch 需要公共 measurement")
    raw_environment, redis, jar, agent, cpu = preflight_environment(doc, cli, cli.get("config"))
    mysql = mysql_settings(raw_environment, measured)
    jar = jar or root / "target/voucherx-0.1.0-SNAPSHOT.jar"
    thresholds = configured_thresholds(doc.get("thresholds", {}), {}, "实验")
    require(jar.is_file() and (agent is None or agent.is_file()), "先构建应用并检查传入的 Agent 文件")
    bundled = {key: scalar_default(value) for key, value in jar_properties(jar).items()}
    defaults = {**EXTRA_APP, **bundled}
    common_app = {}
    common_load = unique_app(common_app, doc, defaults, "公共配置")
    common_fixtures = doc.get("fixtures", {})
    definitions = round_tables(doc)
    special = table(doc.get("spec06", {}), {"suite", "repeat"}, "spec06")
    repeat = cli.get("repeat", special.get("repeat", 3))
    suites = cli.get("suite", special.get("suite", list(SUITES if agent else SUITES[:-1])))
    if mode == "capacity":
        forbidden_cli = {"suite"} if measured else {"suite", "repeat"}
        require(not special and not (forbidden_cli & cli.keys()), "capacity 使用 rounds 声明实验轮次")
        require(definitions, "capacity 至少需要一个 [[rounds]]")
        schedule, pairs = [(name, {}) for name in definitions], {}
        suites = []
    else:
        require(isinstance(suites, list) and suites and all(item in SUITES for item in suites)
                and len(set(suites)) == len(suites), "spec06.suite 须为有效且不重复的场景数组")
        require(type(repeat) is int and repeat > 0, "spec06.repeat 须为正整数")
        require("otel" not in suites or agent, "运行 OTel 对照需要 --agent")
        schedule, pairs = specs(suites, repeat, agent)
        require(definitions.keys() <= {name for name, _ in schedule}, "rounds 包含本次未启用的 SPEC 06 轮次")
    cli_app = app_values({key: cli[arg] for arg, key in (("rate", RATE), ("capacity", CAPACITY)) if arg in cli},
                         defaults, "显式 CLI")

    rounds = {}
    for name, flags in schedule:
        definition = definitions.get(name, {})
        local_app = {}
        local_load = unique_app(local_app, definition, defaults, name)
        load, kind = resolve_load(mode, (common_load, local_load), cli, flags.get("kind", "mixed"), name)
        require(measured or not ({"measurement", "targets", "scenario", "stages", "arrivals"} & definition.keys()),
                f"{name} 的稳态覆盖需要公共 measurement")
        fixtures = resolve_fixtures(mode, common_fixtures, definition.get("fixtures", {}), cli,
                                    flags.get("forced_buckets"), name)
        arrivals = None
        raw_stages = definition.get("stages")
        claim_offsets = None
        if "arrivals" in definition:
            require("stages" not in definition and kind == "mixed",
                    f"{name} 的 arrivals 需要 mixed 轮且自带阶段")
            arrivals = read_arrivals(definition["arrivals"], cli.get("config"), load["seed"])
            raw_stages = arrivals["stages"]
            claim_offsets = arrivals["claim_offsets_us"]
        stages = (stage_settings(raw_stages, fixtures, kind, name, claim_offsets)
                  if raw_stages is not None else None)
        scenario = (scenario_settings(definition.get("scenario", {}), stages or [], name)
                    if stages or "scenario" in definition else None)
        local_measurement = definition.get("measurement", {})
        if stages:
            local_measurement = stage_measurement(doc["measurement"], local_measurement, stages, name)
        measurement = measurement_settings(doc["measurement"], local_measurement, name) if measured else None
        if measured:
            seconds = measurement["warmup_seconds"] + measurement["steady_seconds"]
            if "seconds" in cli or "seconds" in common_load or "seconds" in local_load:
                require(load["seconds"] == seconds, f"{name}.load.seconds 须等于预热与稳态总时长 {seconds}")
            load["seconds"] = seconds
        if stages:
            stages = offset_stages(stages, measurement["warmup_seconds"])
        app = dict(EVIDENCE_APP)
        if mode == "spec06":
            app.update(SPEC_APP)
        if flags.get("shared"):
            app[ORDINARY_MAX] = 12
        app.update(common_app)
        app.update(local_app)
        app.update(cli_app)
        for flag, key in (("shared", SHARED), ("adaptive", ADMISSION + "adaptive"), ("auditing", "voucherx.audit.enabled")):
            if flag in flags:
                for layer in (common_app, local_app):
                    require(key not in layer or layer[key] == flags[flag], f'{name}.app."{key}" 与场景约束冲突')
                app[key] = flags[flag]
        if mode == "spec06":
            app.setdefault(ADMISSION + "maximum-rate", max(60, app[RATE]))
            app.setdefault(ADMISSION + "resume-rate", min(12, app[RATE]))
        effective = {**defaults, **app}
        if POOL + "minimum-idle" not in app and POOL + "minimum-idle" not in bundled:
            effective[POOL + "minimum-idle"] = effective[ORDINARY_MAX]
        for key in EXTRA_APP:
            if key.startswith("logging.level.") and key not in app and key not in bundled:
                effective[key] = effective["logging.level.root"]
        validate_app(effective, name)
        if mode == "spec06":
            require(load["seconds"] * (load["claim_rate"] + load["burst_rate"]) * 2 <= 1000,
                    f"{name} 的 SPEC 06 单机夹具最多 1000 个新用户")
        if flags.get("mixed_restart"):
            load.update(seconds=8, claim_rate=min(load["claim_rate"], 24), redemption_rate=min(load["redemption_rate"], 12))
        environment = round_environment(raw_environment, definition.get("environment", {}), agent, mode,
                                        flags.get("tracing", False), name)
        if mysql:
            environment["mysql"] = mysql
        observation = observe_settings(doc.get("observation", {}), definition.get("observation", {}), load, name)
        observation["admission_sample_validity_seconds"] = duration_seconds(effective[SAMPLE_VALIDITY])
        gates = configured_thresholds(thresholds, definition.get("thresholds", {}), name)
        common_probes = doc.get("observation", {}).get("probes", {})
        local_probes = definition.get("observation", {}).get("probes", {})
        require(measured or not (common_probes or local_probes), f"{name} 的探针配置需要公共 measurement")
        probes = probe_settings(common_probes, local_probes, environment, name) if measured else {}
        if observation.get("isolated_mysql"):
            require(cpu and set(cpu.service) == {4, 5, 6, 7} and set(cpu.driver) == {8, 9}
                    and set(cpu.collector or ()) == {10, 11}, f"{name} 012 需要服务、发生器、采集的冻结 CPU 分组")
            require(probes.get("pool_leases") and probes["commit_details"] == probes["claim_entry_details"]
                    and not probes["sql_details"] and not observation.get("group_commit_chain"),
                    f"{name} 012 需要连接探针和同开同关的入口、提交探针")
            peaks = [(s["name"], s["seconds"]) for s in stages or [] if s["role"] == "burst"]
            require(peaks == [(f"burst-{i}", 20) for i in (1, 2, 3)] and measurement["warmup_seconds"] >= 12,
                    f"{name} 012 需要三个 20 秒高峰和采集准备时间")
        if "group_commit_window_start_s" in observation:
            require(observation.get("group_commit_chain"), f"{name}.group_commit_window_start_s 需要 group_commit_chain")
        if observation.get("redo_lsn"):
            require(observation.get("group_commit_chain"), f"{name}.redo_lsn 需要 group_commit_chain")
        if observation.get("group_commit_chain"):
            require(probes.get("commit_details"), f"{name}.group_commit_chain 需要 commit_details")
            end = observation.get("group_commit_window_start_s", 115) + 30
            require(measurement["steady_seconds"] >= end, f"{name}.group_commit_chain 需要稳态覆盖第 {end} 秒")
        targets = target_settings(doc.get("targets", {}), definition.get("targets", {}), cpu, name) if measured else {}
        require(measured or "relative_tolerance" not in gates, f"{name} 的门槛容差需要公共 measurement")
        steady_limits = effective_performance_limits(gates, stages, scenario, targets) if measured else {}
        declared_gates = gates
        if gates.get("relative_tolerance"):
            gates = {key: steady_limits.get(key, value) for key, value in gates.items()}
        if measured:
            require(measurement["steady_seconds"] * 1000 // observation["sample_interval_ms"] >= 55,
                    f"{name} 的稳态窗口与 sample_interval_ms 无法提供至少 55 个 CPU/积压样本")
            for stage in stages or []:
                require(stage["seconds"] * 1000 / observation["sample_interval_ms"] >= 2,
                        f"{name}.{stage['name']} 的阶段窗口与 sample_interval_ms 无法提供至少 2 个 CPU 样本")
                if stage.get("fixed_rate_calibration"):
                    require(not effective[ADMISSION + "adaptive"] and stage["claim_rate"] > effective[RATE]
                            and stage.get("grant_rate_min", 0) > 0,
                            f"{name} 标定须关闭 AIMD、以超出令牌速率的输入施压并声明吞吐门槛")
                if stage["role"] == "steady":
                    require(2 * measurement["pending_window_seconds"] <= stage["seconds"],
                            f"{name}.{stage['name']} 的稳态阶段积压首尾窗口不能重叠")
            observation.setdefault("driver_gc_disabled", True)
            for key, value in (("application_interval_ms", 250), ("lock_interval_ms", 1000), ("broker_interval_ms", 1000)):
                observation.setdefault(key, value)
            if environment["otel"]["enabled"] and environment["otel"]["traces_exporter"] == "otlp":
                require(cpu is not None and cpu.collector is not None,
                        f"{name} 的 OTLP 稳态测量需要显式 environment.cpu.collector_cpus")
                require(environment["otel"]["protocol"] == "http/protobuf" and
                        environment["otel"]["endpoint"] in ("http://127.0.0.1:14318", "http://localhost:14318"),
                        f"{name} 的受控 Collector 使用 http/protobuf 与本机 14318 端口")
            if stages:
                validate_stage_limits(stages, load, effective[RATE], name, kind)
            else:
                require(kind == "redeem" or load["claim_rate"] <= effective[RATE],
                        f"{name} 的抢券速率超过入口令牌速率，请显式对齐限流配置")
        workload = None
        if mode == "capacity":
            workload = capacity_workload(load, fixtures, kind, name, measurement, stages, claim_offsets)
        if arrivals:
            require(workload.logical_sha256 == arrivals["logical_sha256"]
                    and regular_offsets(workload) == arrivals["regular_offsets_us"],
                    f"{name} 的整轮逐笔请求与冻结计划不符")
        arrival_spec = definition.get("arrivals", {})
        peak_rate = arrival_spec.get("peak_redemption_rate")
        receipt = {}
        if peak_rate is not None:
            budget = fixtures.get("preissued_redemptions")
            require(type(budget) is int and 0 < budget <= fixtures["max_users"] - workload.claim_users,
                    f"{name} 的预发券及独立持券账号超过预算或未配置")
            require(not any("grant_pacing_rate" in stage for stage in stages),
                    f"{name} 的核销摸底需要全程健康发券")
            workload, receipt = redemption_overlay(workload, stages, measurement["warmup_seconds"],
                                                   load["redemption_rate"], peak_rate, budget)
            stages = [{**stage, "redemption_rate": peak_rate} if stage["role"] == "burst" else stage
                      for stage in stages]
        elif "preissued_redemptions" in fixtures:
            raise ValueError(f"{name} 的固定预发券预算需要 peak_redemption_rate")
        options = Namespace(**{arg: load[key] for key, arg in LOAD_CLI.items()},
                            jar=jar, agent=agent, mode=mode, app=app, effective_app=effective,
                            bundled=bundled, load=load, fixtures=fixtures, buckets=fixtures["buckets"],
                            workload=workload,
                            environment={**environment, "redis": redis}, observation=observation, thresholds=gates, declared_thresholds=declared_gates,
                            measurement=measurement, probes=probes, targets=targets, stages=stages, scenario=scenario,
                            steady_thresholds=steady_limits,
                            rate=effective[RATE], capacity=effective[CAPACITY])
        if arrivals:
            options.arrivals = {**arrival_spec, **receipt, "segments": arrivals["segments"]}
        rounds[name] = Round(name, options, kind, flags.get("suite", "ordinary"),
                             environment["otel"]["enabled"])

    for left_name, right_name in pairs.get("isolation", []):
        left, right = (rounds[name].options.effective_app for name in (left_name, right_name))
        require(left[ORDINARY_MAX] == right[ORDINARY_MAX] + right[REDEMPTION + "maximum-pool-size"],
                f"{left_name} / {right_name} 两组的数据库连接总预算须相等，检查 {ORDINARY_MAX}")
    batch = batch_settings(doc.get("batch", {}), rounds) if measured else None
    out = cli["out"].resolve()
    require(not out.exists(), f"输出目录已经存在 {out}")
    return Namespace(out=out, jar=jar, agent=agent, mode=mode, rounds=rounds, pairs=pairs,
                     suite=suites, repeat=repeat, config=cli.get("config"), config_sha256=digest,
                     redis=redis, cpu=cpu, mysql=mysql, thresholds=thresholds,
                     measurement_enabled=measured, batch=batch, document=deepcopy(doc),
                     cli={key: str(value) if isinstance(value, Path) else value for key, value in cli.items()})


def round_archive(trial):
    options = trial.options
    effective = {}
    for key, value in options.effective_app.items():
        if key in MANAGED or sensitive(key):
            continue
        if key in options.app:
            source = "process_override"
        elif key in options.bundled:
            source = "jar"
        else:
            source = "dependency_default"
        effective[key] = {"value": value, "source": source}
    result = {"mode": options.mode, "kind": trial.kind, "suite": trial.suite, "load": options.load,
              "fixtures": options.fixtures, "app_overrides": options.app, "effective_app": effective,
              "run_environment": options.environment, "observation": options.observation,
              "declared_thresholds": getattr(options, "declared_thresholds", options.thresholds)}
    if getattr(options, "measurement", None) is not None:
        result.update(measurement=options.measurement, probes=options.probes, targets=options.targets,
                      steady_thresholds=options.steady_thresholds)
    if getattr(options, "arrivals", None):
        result["arrivals"] = options.arrivals
    if getattr(options, "stages", None):
        result["stages"] = options.stages
    if getattr(options, "scenario", None) is not None:
        result["scenario"] = options.scenario
    if workload := options.workload:
        result["logical_sha256"] = workload.logical_sha256
        result["fixture_plan"] = {
            "claim_users": workload.claim_users, "redemption_coupons": workload.redemption_coupons,
            "accounts": max(1, workload.claim_users + workload.redemption_coupons),
            "quantity_per_activity": workload.quantity_per_activity,
            "total_quantity": workload.quantity_per_activity * options.fixtures["activity_count"]
            + workload.redemption_coupons,
        }
    return result
