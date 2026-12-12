#!/usr/bin/env python3
"""在持有源码锁的 WSL 作业中部署、运行、回收一场或整批票务实验。"""

import argparse
import base64
import contextlib
import gzip
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
EVAL = ROOT / "scripts/eval"
sys.path.insert(0, str(EVAL))
from bethere_ledger import OUTCOME_SETTING, OUTCOME_STORE, last_settings
from bt_plan import (BATCHES, COUNTS, EXPERIMENT_B, EXPERIMENT_B_LONG, FAST_RUN_PROFILE,
                     LEGACY_ADMISSION_DEFAULTS, MATRIX, NORMAL_RUN_KINDS, PAYMENT_HTTP_TIMEOUT_MS,
                     PAYMENT_BREAKER_DEFAULTS_VERSION, PAYMENT_TIMEOUT_KEY, accounts, active_run_profile,
                     credential_identity, experiment_b_admission, http_timeouts,
                     outbox_trial, rest_after_deploy_seconds, trial_config)
from bt_observe import api
import bt_consumer_resources as consumers
import bt_mock

JAR = ROOT / "target/bethere-0.1.0-SNAPSHOT.jar"
MOCK = ROOT / "mock-channel/target/bethere-mock-channel-0.1.0-SNAPSHOT.jar"
COMPOSE = HERE / "bt-compose.yaml"
TOPIC = "BeThere_TicketWork"
DEFAULT_REDO_CAPACITY_BYTES = 256 * 1024**2
PAYMENT = {
    "bethere.payment.merge-prepare": True,
    "bethere.payment.executor.enabled": True,
    "bethere.payment.executor.concurrency": 128,
    "bethere.payment.executor.queue-capacity": 64,
    "bethere.payment.executor.queue-timeout": "PT0.25S",
    "bethere.payment.executor.response-timeout": "PT5S",
    "bethere.payment.confirmation-waiter-capacity": 512,
    "bethere.payment.executor.shutdown-timeout": "PT10S",
}
PURCHASE_HANDOFF = "bethere.purchase.handoff"
RECEIPT_SECRET = "BT_PURCHASE_RECEIPT_SECRET"
MASKS = {
    "mock-channel": "20-21",
    "collector": "10-11",
}
REPLAY_SETTINGS = (
    "paymentTransport", "paymentChannelUrl", "callbackUrl", "paymentHttpListeners", "platformCpuCount",
    "platformMysqlMaxConnections", "consumerProfile", "proxyForwardWorkers", "rowLockIntervalMs",
    "requestedMockPayDelay", "jvm", "requestedApp", "clientHttpTimeoutsMs", "credentialRoster", "otelRatio",
    "parentMask", "outcomeStore", "brokerFlushDiskType", "actualOtel", "procStatClockTicks", "topology", "queues",
)
REPLAY_IMAGES = ("mysql", "redis", "rocketmq-namesrv", "collector")


def run(*args, **kwargs):
    return subprocess.run(list(map(str, args)), check=True, **kwargs)


def output(*args, **kwargs):
    return run(*args, stdout=subprocess.PIPE, text=True, **kwargs).stdout.strip()


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def mask(pid):
    rows = Path(f"/proc/{pid}/status").read_text().splitlines()
    return next(s.split()[1] for s in rows if s.startswith("Cpus_allowed_list:"))


def until(fn, child=None, timeout=90):
    end = time.monotonic() + timeout
    err = None
    while time.monotonic() < end:
        if child and child.poll() is not None:
            raise RuntimeError(f"子进程提前退出 {child.returncode}")
        try:
            result = fn()
            if result:
                return result
        except (OSError, ValueError) as exc:
            err = exc
        time.sleep(0.15)
    raise TimeoutError(f"等待接线就绪超时 {err}")


def admission_probe_ready(path):
    """只读核实隔离平台已开始写逐轮控制证据。"""
    with path.open(encoding="utf-8") as log:
        return any('"event":"admission_control"' in line for line in log)


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=35)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def start(stack, log, *args, env=None):
    stream = stack.enter_context(log.open("x"))
    proc = subprocess.Popen(list(map(str, args)), stdout=stream, stderr=subprocess.STDOUT, env=env)
    stack.callback(stop, proc)
    return proc


def inspect_services(compose, platform_mask):
    expected = {**dict.fromkeys(consumers.PLATFORM_CPU_ROLES, platform_mask), **MASKS}
    ids = output(*compose, "ps", "-q").split()
    info = json.loads(output("docker", "inspect", *ids))
    result = {}
    for row in info:
        service = row["Config"]["Labels"]["com.docker.compose.service"]
        pid = row["State"]["Pid"]
        result[service] = dict(
            pid=pid, mask=mask(pid), image=row["Image"], configured=row["HostConfig"]["CpusetCpus"],
            containerId=row["Id"], restarts=row["RestartCount"], startedAt=row["State"]["StartedAt"],
            health=row["State"].get("Health", {}).get("Status"), running=row["State"]["Running"],
        )
        if service == "mock-channel":
            result[service]["networkMode"] = row["HostConfig"]["NetworkMode"]
            result[service]["callbackUrl"] = next(v.split("=", 1)[1] for v in row["Config"]["Env"]
                                                  if v.startswith("BETHERE_MOCK_CALLBACKURL="))
        if result[service]["mask"] != expected[service] or result[service]["configured"] != expected[service]:
            raise RuntimeError(f"CPU 掩码错误 {service} {result[service]}")
    return result


def drain_queues(raw, platform, settings, compose):
    """等待异步回调退出并观察所有有效队列，包括快照时 SDK 尚未持久提交位点的尾部。"""
    deadline = time.monotonic() + 10
    while True:
        sample = api("lockdiagnostics?broker=true")
        write(raw / "final-queues.json", sample)
        if consumers.ready(sample, settings) and all(
            not list(consumers.pending(g)) for g in consumers.groups(sample).values()
        ):
            gauges = {row["name"]: row["value"] for row in api("evalsample")
                      if row["name"].startswith("bethere.payment.outbox.") and row["statistic"] == "VALUE"}
            query = """SELECT
              (SELECT COUNT(*) FROM ticket_payment_outbox WHERE published_at IS NULL),
              (SELECT COUNT(*) FROM ticket_order WHERE status='PAID_PENDING_ISSUE'),
              (SELECT COUNT(*) FROM ticket_payment_notice WHERE status IN ('VERIFY','PENDING','RECEIVED'))"""
            counts = output(*compose, "exec", "-T", "mysql", "sh", "-ec",
                            'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u"$MYSQL_USER" -BN "$MYSQL_DATABASE"',
                            input=query)
            pending_events, pending_issues, pending_notices = map(int, counts.split())
            write(raw / "payment-drain.json", dict(pendingEvents=pending_events, pendingIssues=pending_issues,
                                                  pendingNotices=pending_notices, gauges=gauges))
            if not (pending_events or pending_issues or pending_notices or any(gauges.values())):
                return
        if platform.poll() is not None or time.monotonic() >= deadline:
            return
        time.sleep(0.25)


def collector_counters(path):
    with urllib.request.urlopen("http://127.0.0.1:18888/metrics", timeout=3) as reply:
        path.write_bytes(reply.read())


def archive_broker(raw, classes, *, synchronous=False):
    with (raw / "broker.tsv").open("x") as out, (raw / "broker-reader.log").open("x") as log:
        run(
            "taskset",
            "-c",
            "10-11",
            "java",
            "-cp",
            f"{classes}:{classes}/*",
            "BtTopicEvidence",
            "127.0.0.1:29876",
            TOPIC,
            "8",
            str(synchronous).lower(),
            stdout=out,
            stderr=log,
            timeout=300,
        )
    queues = {}
    completed = False
    with (raw / "broker.jsonl").open("x") as data, (raw / "broker.tsv").open() as lines:
        for line in lines:
            row = line.rstrip().split("\t")
            if row[0] == "QUEUE":
                q, begin, end = map(int, row[1:])
                queues[q] = dict(q=q, begin=begin, end=end, read=0)
            elif row[0] == "MESSAGE":
                _, q, offset, store, key, kind, origin, *flags = row
                details = {}
                if synchronous:
                    signed, waiting, *payload = flags
                    if signed not in ("application", "reference") or waiting not in ("true", "false", "missing"):
                        raise ValueError("Broker 原件出现未知的消息属性标记")
                    details = dict(signedApplication=signed == "application",
                                   waitStoreMsgOK={"true": True, "false": False, "missing": None}[waiting])
                    if kind == consumers.EVENT_TAG:
                        details["payload"] = json.loads(base64.b64decode(payload[0], validate=True), parse_float=str)
                elif flags:
                    raise ValueError("Broker 原件出现未知的消息属性标记")
                queues[int(q)]["read"] += 1
                data.write(
                    json.dumps(
                        dict(
                            queue=int(q),
                            offset=int(offset),
                            storeMs=int(store),
                            id=key,
                            kind=kind,
                            origin=origin,
                            **details,
                        )
                    )
                    + "\n"
                )
            elif row == ["END", "8"]:
                completed = True
    if not completed or set(queues) != set(range(8)) or any(v["end"] != v["read"] for v in queues.values()):
        raise ValueError("八条 Broker 队列的冻结位点不完整")
    write(raw / "broker-queues.json", list(queues.values()))


def freeze_build(classes, build_timestamp=None, platform_jar=None):
    stamp = "-Dproject.build.outputTimestamp=" + str(build_timestamp or output("git", "show", "-s", "--format=%ct", "HEAD"))
    if platform_jar is None:
        run("mvn", "-B", "-ntp", stamp, "-DskipTests", "clean", "package")
        platform_jar = JAR
    run("mvn", "-B", "-ntp", stamp, "-f", "mock-channel/pom.xml", "-DskipTests", "clean", "package")
    with ZipFile(platform_jar) as bundle:
        for item in bundle.namelist():
            if item.startswith("BOOT-INF/lib/") and item.endswith(".jar"):
                (classes / Path(item).name).write_bytes(bundle.read(item))
    run("javac", "-cp", str(classes) + "/*", "-d", classes, HERE / "BtTopicEvidence.java")
    return platform_jar


def wait_topic(compose, raw):
    # Broker 的容器内回环端口是 NameServer 路由公布的地址，WSL 客户端同端口经转发器。
    admin = [*compose, "exec", "-T", "rocketmq-broker", "sh", "mqadmin"]
    deadline = time.monotonic() + 180
    create = [
        "updateTopic",
        "-b",
        "127.0.0.1:32911",
        "-n",
        "rocketmq-namesrv:9876",
        "-t",
        TOPIC,
        "-r",
        "8",
        "-w",
        "8",
    ]
    inspect = ["topicRoute", "-n", "rocketmq-namesrv:9876", "-t", TOPIC]
    configured = False
    with (raw / "topic-admin.log").open("x", buffering=1) as log:
        while time.monotonic() < deadline:
            command = inspect if configured else create
            print(time.time_ns(), *command, file=log)
            try:
                res = subprocess.run(
                    [*admin, *command],
                    stdout=subprocess.PIPE,
                    stderr=log,
                    text=True,
                    timeout=max(1, min(25, deadline - time.monotonic())),
                )
            except subprocess.TimeoutExpired:
                print("本次命令超时", file=log)
            else:
                print(res.stdout, file=log)
                if res.returncode == 0 and not configured:
                    configured = True
                    continue
                if res.returncode == 0 and '"queueDatas"' in res.stdout:
                    # RocketMQ 在其他字段使用非标准 Set 字面量，只解码队列数组。
                    suffix = res.stdout.split('"queueDatas"', 1)[1].split(":", 1)[1].lstrip()
                    route, _ = json.JSONDecoder().raw_decode(suffix)
                    if len(route) == 1 and (route[0]["readQueueNums"], route[0]["writeQueueNums"]) == (
                        8,
                        8,
                    ):
                        return route
            time.sleep(1)
    raise RuntimeError("Broker 在 180 秒内未确认业务主题的 8 读/8 写队列，详见 topic-admin.log")


def direct_payment(t):
    """健康吞吐场和对应的冒烟直连渠道；故障和定向夹具沿用代理。"""
    return t["batch"] in ("bt-002", "bt-003") and t["kind"] != "directed" and t["fault"]["kind"] == "none"


def broker_configuration(base):
    lines = (line for line in base.splitlines() if line.partition("=")[0].strip() != "flushDiskType")
    return ("\n".join(lines).replace("listenPort=11911", "listenPort=32911").rstrip()
            + "\nflushDiskType=SYNC_FLUSH\n")


def check_synchronous_broker(compose, raw, port=32911):
    """从运行中的单 Broker 回读刷盘类型，只保存这项无敏感字段的管理回执。"""
    config = output(*compose, "exec", "-T", "rocketmq-broker", "sh", "mqadmin", "getBrokerConfig",
                    "-b", f"127.0.0.1:{port}", timeout=25)
    values = re.findall(r"^\s*flushDiskType[ \t]*=[ \t]*(\w+)[ \t]*$", config, re.MULTILINE)
    write(raw / "broker-config.json", {"flushDiskType": values[0] if len(values) == 1 else None})
    if values != ["SYNC_FLUSH"]:
        raise RuntimeError("Broker 实际刷盘配置无法确认是 SYNC_FLUSH")
    return values[0]


def check_platform_outcome_store(log):
    with log.open() as source:
        settings = last_settings(source).get("settings", {})
    if settings.get(PURCHASE_HANDOFF) != "broker" or settings.get(OUTCOME_SETTING) != OUTCOME_STORE:
        raise RuntimeError("平台制品未报告同步 Broker 受理及 ticket_order 裁决")
    return settings[OUTCOME_SETTING]


def current_trial(t):
    return outbox_trial(t)


def replay_environment(runtime):
    """提取发压前可回读且应与来源场一致的设置和基础镜像。"""
    return dict(settings={key: runtime[key] for key in REPLAY_SETTINGS},
                images={key: runtime["containers"][key]["image"] for key in REPLAY_IMAGES})


def experiment_b_environment(runtime, *, multiple_seeds=False):
    """保留系列共用的资源、拓扑和镜像。多种子时由逐场评分独立核对账号摘要。"""
    observed = replay_environment(runtime)
    observed["settings"]["requestedApp"] = {
        key: value for key, value in runtime["requestedApp"].items() if key != "bethere.admission.mode"
    }
    if multiple_seeds:
        observed["settings"]["credentialRoster"] = {
            "audienceAccounts": runtime["credentialRoster"]["audienceAccounts"]
        }
    observed["images"] = {key: item["image"] for key, item in runtime["containers"].items()}
    observed["masks"] = {key: runtime["masks"][key] for key in (*observed["images"], "platform", "proxy")}
    return observed


def mysql_redo_evidence(raw, compose, project, capacity, *, source_image=None):
    """在发压前核对隔离 MySQL 的镜像默认值、实际容量和持久性设置。"""
    cid = output(*compose, "ps", "-q", "mysql")
    info = json.loads(output("docker", "inspect", cid))[0]
    image = info["Image"]
    volume, = (item for item in info["Mounts"] if item["Destination"] == "/var/lib/mysql")
    if ((source_image is not None and image != source_image)
            or volume["Type"] != "volume" or volume["Name"] != project + "_platform-data"):
        raise RuntimeError("MySQL 镜像或评测隔离数据卷与试次要求不符")
    defaults = output("docker", "run", "--rm", "--network", "none", "--entrypoint", "mysqld", image,
                      "--verbose", "--help", timeout=20)
    keys = ("innodb-redo-log-capacity", "innodb-flush-log-at-trx-commit", "sync-binlog")
    default = {name.replace("-", "_"): int(re.search(rf"^{name}\s+(\d+)\s*$", defaults, re.MULTILINE)[1])
               for name in keys}
    sql = ("SELECT VERSION(), @@GLOBAL.innodb_redo_log_capacity, @@GLOBAL.innodb_flush_log_at_trx_commit, "
           "@@GLOBAL.sync_binlog; SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_capacity_resized'; "
           "SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_resize_status'")
    data = output(*compose, "exec", "-T", "mysql", "sh", "-ec",
                  'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u"$MYSQL_USER" -BN -e "$1"', "mysql", sql, timeout=10)
    variables, *status_rows = (row.split("\t") for row in data.splitlines())
    version, declared, flush_commit, sync_binlog = variables
    status = dict(status_rows)
    result = dict(image=image, version=version, volume=volume["Name"], command=info["Config"]["Cmd"],
                  imageDefaults=default, innodb_redo_log_capacity=int(declared),
                  innodb_redo_log_capacity_resized=int(status["Innodb_redo_log_capacity_resized"]),
                  innodb_redo_log_resize_status=status.get("Innodb_redo_log_resize_status"),
                  innodb_flush_log_at_trx_commit=int(flush_commit), sync_binlog=int(sync_binlog))
    write(raw / "mysql-redo.json", result)
    if not mysql_redo_matches(result, image, project, capacity):
        raise RuntimeError(f"MySQL 实际 redo 容量或持久性设置与试次要求不符，预期容量 {capacity} 字节")


def mysql_redo_matches(evidence, source_image, project, capacity):
    defaults = evidence.get("imageDefaults", {})
    return (bool(source_image) and bool(project) and evidence.get("image") == source_image
            and evidence.get("volume") == project + "_platform-data"
            and bool(evidence.get("version")) and type(defaults.get("innodb_redo_log_capacity")) is int
            and f"--innodb-redo-log-capacity={capacity}" in evidence.get("command", ())
            and evidence.get("innodb_redo_log_capacity") == evidence.get("innodb_redo_log_capacity_resized") == capacity
            and all(evidence.get(key) == defaults.get(key) == 1
                    for key in ("innodb_flush_log_at_trx_commit", "sync_binlog")))


def trial(raw, state, env, t, classes, consumer_profile, *, platform_cpus=4, foreground_maxima=None,
          issue_resources=None, lock_resources=None, platform_jar=JAR,
          fixed_admission_rate=None, platform_mysql_max=None, mock_pay_delay=(0, 0),
          redo_capacity_bytes=None, replay=None, build_phases=None, mock_jar=MOCK, prebuilt_mock=None,
          expected_artifacts=None, pair_environment=None, prebuilt_broker=None):
    setup_start = time.time_ns()
    fast = active_run_profile(t) == FAST_RUN_PROFILE
    rest_seconds = rest_after_deploy_seconds(t)
    phases = dict(build_phases or {}) if fast else {}
    errors = []
    if fast and not all(type(phases.get(name)) is int for name in ("buildStart", "buildEnd")):
        raise ValueError("快速试次缺少实际制品构建或复用的阶段时间")

    def phase(name, *, monotonic=False):
        if monotonic:
            phases[name + "MonoNs"] = time.monotonic_ns()
        phases[name] = time.time_ns()
        write(raw / "deployment-phases.json", phases)
        print(name, raw.name, flush=True)

    def fast_phase(name):
        if fast:
            phase(name)

    def attempt(name, action):
        try:
            action()
        except Exception as exc:
            errors.append([name, str(exc)])
            print("采集或执行失败", name, str(exc), flush=True)

    settings = consumers.profile_settings(consumer_profile, foreground_maxima, None, issue_resources,
                                         lock_resources=lock_resources)
    settings = {k: v for k, v in settings.items() if not k.startswith(consumers.BASE + "payment-notice.")}
    if t["load"].get(PAYMENT_TIMEOUT_KEY) != PAYMENT_HTTP_TIMEOUT_MS:
        raise ValueError("现行制品要求新付款计划，历史原件由其冻结参数离线复算")
    requested_app = {**settings, **PAYMENT, **t["app"], consumers.PAYMENT_CONTRACT: consumers.OUTBOX}
    if fixed_admission_rate is not None:
        requested_app["bethere.admission.fixed-rate"] = fixed_admission_rate
    platform_mysql_limit = 151
    if requested_app[consumers.SPLIT + "split"]:
        platform_mysql_limit = sum(consumers.pool_budgets(requested_app).values()) + 36
    if platform_mysql_max is not None:
        if platform_mysql_max < sum(consumers.pool_budgets(requested_app).values()):
            raise ValueError("显式 MySQL 上限低于平台物理池预算")
        platform_mysql_limit = platform_mysql_max
    platform_mask = consumers.PLATFORM_CPU_MASKS[platform_cpus]
    state.mkdir(mode=0o700, parents=True, exist_ok=False)
    project = "bteval" + secrets.token_hex(8)
    direct = direct_payment(t)
    compose_files = [COMPOSE]
    if direct:
        compose_files.append(HERE / "bt-compose-direct.yaml")
    if replay is not None:
        redo_capacity_bytes = replay["redoCapacityBytes"]
    if redo_capacity_bytes is not None:
        override = state / "mysql-redo.yaml"
        command = [f"--max-connections={platform_mysql_limit}",
                   f"--innodb-redo-log-capacity={redo_capacity_bytes}"]
        if t.get("final", {}).get("group") == 5:
            # 两臂均保留独立的 MySQL 语句历史，按物理连接所属池核对入口点查。
            command.extend(("--performance-schema-events-statements-history-long-size=500000",
                            "--performance-schema-consumer-events-statements-history-long=ON"))
        # JSON 是 YAML 的子集，按独立项目完整替换 mysql 的 command。
        write(override, {"services": {"mysql": {"command": command}}})
        compose_files.append(override)
    if prebuilt_mock is not None:
        override = state / "mock-image.yaml"
        image = json.dumps(prebuilt_mock["tag"])
        override.write_text(f"services:\n  mock-channel:\n    build: !reset null\n"
                            f"    image: {image}\n    pull_policy: never\n")
        compose_files.append(override)
    if prebuilt_broker is not None:
        override = state / "broker-image.yaml"
        image = json.dumps(prebuilt_broker["tag"])
        override.write_text(f"services:\n  rocketmq-broker:\n    build: !reset null\n"
                            f"    image: {image}\n    pull_policy: never\n")
        compose_files.append(override)
    compose = ["docker", "compose", "-p", project, "--env-file", str(state / ".env")]
    for path in compose_files:
        compose.extend(["-f", str(path)])
    env = dict(
        env,
        BT_PROJECT=project,
        BT_COMPOSE_FILE=os.pathsep.join(map(str, compose_files)),
        BT_ENV_FILE=str(state / ".env"),
        BT_STATE_DIR=str(state),
        BT_BASE_URL="http://127.0.0.1:28089",
        BT_AUTH_SECRET=secrets.token_hex(32),
        BT_MOCK_RUN_ID=project,
        BETHERE_MOCK_OBSERVATION_URL="http://127.0.0.1:28090",
        BETHERE_MOCK_OBSERVATION_TOKEN=secrets.token_hex(32),
    )
    env.pop(RECEIPT_SECRET, None)
    env.pop("BT_MOCK_BOOT_ID", None)
    raw.mkdir()
    write(raw / "trial.json", t)
    if fast:
        phases["setupStart"] = setup_start
        write(raw / "deployment-phases.json", phases)
    gateway = output(
        "docker", "network", "inspect", "bridge", "--format", "{{(index .IPAM.Config 0).Gateway}}"
    )
    (state / "broker.conf").write_text(broker_configuration((ROOT / "docker/rocketmq/broker.conf").read_text()))
    (state / "broker.conf").chmod(0o644)
    mock_settings = {
        "BETHERE_MOCK_OBSERVATIONRUNID": project,
        "BETHERE_MOCK_OBSERVATIONTOKEN": env["BETHERE_MOCK_OBSERVATION_TOKEN"],
        "BETHERE_MOCK_PAYDELAYMINMILLIS": mock_pay_delay[0],
        "BETHERE_MOCK_PAYDELAYMAXMILLIS": mock_pay_delay[1],
    }
    (state / "mock.env").write_text("".join(f"{key}={value}\n" for key, value in mock_settings.items()))
    otel = raw / "otel"
    otel.mkdir()
    config = dict(
        BT_PLATFORM_CPU_MASK=platform_mask,
        BT_PLATFORM_MYSQL_MAX_CONNECTIONS=platform_mysql_limit,
        BT_SOURCE_DIR=ROOT,
        BT_MOCK_TAG=digest(mock_jar)[:24],
        BT_UID=os.getuid(),
        BT_GID=os.getgid(),
        BT_CALLBACK_GATEWAY=gateway,
        BT_BROKER_CONF=state / "broker.conf",
        BT_OTEL_DIR=otel,
        BT_MOCK_SETTINGS=state / "mock.env",
    )
    for key in (
        "BETHERE_DB_PASSWORD",
        "BETHERE_DB_ROOT_PASSWORD",
    ):
        config[key] = secrets.token_hex(24)
    (state / ".env").write_text("".join(f"{k}={v}\n" for k, v in config.items()))
    credentials = state / "auth.tsv"
    # 鉴权与发生器使用同一份冻结试次，包括显式选择的分阶段抽样。
    fast_phase("credentialsStart")
    run(sys.executable, "-B", EVAL / "bt_plan.py", "credentials", "--trial-config", raw / "trial.json",
        "--output", credentials, env=env)
    with credentials.open() as roster:
        actual_accounts = [int(account) for _, role, account in (line.strip().split("\t") for line in roster)
                           if role == "USER"]
    credential_roster = credential_identity(actual_accounts)
    if credential_roster != credential_identity(accounts(t)):
        raise RuntimeError("已写入的观众凭据与冻结计划账号不符，停止部署")
    fast_phase("credentialsEnd")

    use_otel = bool(t["otelRatio"])
    profile = ["--profile", "otel"] if use_otel else []
    experiment_b = t.get("capacity", {}).get("stage") == EXPERIMENT_B
    admission_profile = t.get("capacity", {}).get("admissionProfile")
    if "final" in t:
        from bt_final_plan import LEGACY_PAYMENT_BREAKER_OVERRIDES

        deployment_overrides = LEGACY_PAYMENT_BREAKER_OVERRIDES if t["final"]["version"] == 1 else {}
    elif experiment_b:
        admission = experiment_b_admission(admission_profile)
        # 历史短窗沿用其冻结值，长窗直接验证制品默认值。
        deployment_overrides = {} if admission_profile == EXPERIMENT_B_LONG else admission
    else:
        deployment_overrides = LEGACY_ADMISSION_DEFAULTS
    props = {**deployment_overrides, **requested_app}
    props.update(
        {
            "bethere.eval.credentials-file": str(state / "auth.tsv"),
            "bethere.eval.delivery-generation": "trial",
            "bethere.eval.lock-pacing": "true",
            "bethere.observation.lock-diagnostics": "true",
            "management.endpoints.web.exposure.include": "health,lockpacing,lockdiagnostics,evalsample",
            "spring.datasource.url": "jdbc:mysql://127.0.0.1:23316/bethere",
            "spring.datasource.username": "bethere",
            "spring.datasource.password": config["BETHERE_DB_PASSWORD"],
            "bethere.redis.uri": "redis://127.0.0.1:" + ("26391" if t["batch"] == "bt-010" else "26389"),
            "bethere.mq.nameserver": "127.0.0.1:29876",
            "bethere.payment.channel-base-url": "http://127.0.0.1:28090" if direct else "http://127.0.0.1:28091",
            "server.port": "28089",
            "server.address": "127.0.0.1",
        }
    )
    if t["batch"] == "bt-007":
        props["bethere.eval.reserve-uri"] = "redis://127.0.0.1:26390"
    java_env = dict(env, SPRING_APPLICATION_JSON=json.dumps(props))
    # 密钥跟随本场私有状态保存，重启时复用。只交给平台进程的环境。
    secret = state / "purchase-receipt.secret"
    with secret.open("x") as stream:
        stream.write(secrets.token_hex(32))
    java_env[RECEIPT_SECRET] = secret.read_text()
    jvm = ["-Xms256m", "-Xmx768m", f"-XX:ActiveProcessorCount={platform_cpus}"]
    if use_otel:
        agent = Path.home() / "voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar"
        if not agent.exists():
            run(
                "mvn",
                "-B",
                "-ntp",
                "dependency:copy",
                "-Dartifact=io.opentelemetry.javaagent:opentelemetry-javaagent:2.28.1",
                "-DoutputDirectory=" + str(state),
            )
            downloaded = state / agent.name
            if digest(downloaded) != "faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589":
                raise ValueError("下载的 OTel Java Agent 摘要不符")
            os.replace(downloaded, agent)
        if digest(agent) != "faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589":
            raise ValueError("OTel Java Agent 2.28.1 摘要不符")
        jvm.append("-javaagent:" + str(agent))
        java_env.update(
            OTEL_TRACES_SAMPLER="parentbased_traceidratio",
            OTEL_TRACES_SAMPLER_ARG="0.05",
            OTEL_SERVICE_NAME="bethere",
            OTEL_TRACES_EXPORTER="otlp",
            OTEL_LOGS_EXPORTER="none",
            OTEL_METRICS_EXPORTER="none",
            OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf",
            OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:14318",
        )
    phase("deployStart")
    # 项目名来自本轮随机生成，不接受外部传入的既有项目名。Compose 的 down 只作用于本项目。
    try:
        with contextlib.ExitStack() as stack:
            run(*compose, *profile, "up", "--build", "-d", "--wait", "--wait-timeout", "180")
            fast_phase("composeUpEnd")
            mysql_limit = int(output(*compose, "exec", "-T", "mysql", "sh", "-ec",
                                    'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u"$MYSQL_USER" -BN -e "SELECT @@GLOBAL.max_connections"'))
            if mysql_limit != config["BT_PLATFORM_MYSQL_MAX_CONNECTIONS"]:
                raise RuntimeError(f"平台 MySQL 实际连接上限与配置不符：{mysql_limit}")
            if redo_capacity_bytes is not None:
                source_image = replay["environment"]["images"]["mysql"] if replay is not None else None
                mysql_redo_evidence(raw, compose, project, redo_capacity_bytes, source_image=source_image)
            proxy = start(
                stack,
                raw / "proxy.log",
                "taskset",
                "-c",
                "10-11",
                sys.executable,
                "-B",
                HERE / "bt_proxy.py",
                "--out",
                raw,
                "--callback-bind",
                gateway,
                *(["--no-payment-proxy"] if direct else []),
                *(["--fixture"] if t["kind"] == "directed" else []),
                *(["--final-payment"] if t.get("final", {}).get("group") == 6 else []),
            )
            until(lambda: (raw / "proxy.ready").exists(), proxy)
            fast_phase("proxyReady")
            queues = wait_topic(compose, raw)
            flush_disk = check_synchronous_broker(compose, raw)
            fast_phase("brokerReady")
            if use_otel:
                collector_counters(otel / "before.prom")
            platform = start(
                stack,
                raw / "platform.log",
                "taskset",
                "-c",
                platform_mask,
                "java",
                *jvm,
                "-jar",
                platform_jar,
                "--spring.profiles.active=test",
                env=java_env,
            )
            until(lambda: api("health").get("status") == "UP", platform)
            outcome_store = until(lambda: check_platform_outcome_store(raw / "platform.log"), platform)
            until(lambda: consumers.ready(api("lockdiagnostics?broker=false"), requested_app, broker=False), platform)
            fast_phase("platformReady")
            containers = inspect_services(compose, platform_mask)
            if prebuilt_mock is not None and containers["mock-channel"]["image"] != prebuilt_mock["id"]:
                raise RuntimeError("实际部署的 Mock 镜像与冻结制品不同")
            if prebuilt_broker is not None and containers["rocketmq-broker"]["image"] != prebuilt_broker["id"]:
                raise RuntimeError("实际部署的 Broker 镜像与冻结制品不同")
            initial = until(lambda: bt_mock.request("status", {"runId": project}, env=env))
            if initial["payments"] or initial["attempts"] or containers["mock-channel"]["restarts"]:
                raise RuntimeError("本场 Mock 首次读取须来自空账且未重启的进程")
            try:
                with urllib.request.urlopen(env["BETHERE_MOCK_OBSERVATION_URL"] + "/internal/mock-ledger/snapshot",
                                            timeout=3):
                    raise RuntimeError("Mock 快照可未经认证读取")
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
            env["BT_MOCK_BOOT_ID"] = initial["bootId"]
            mock_clock_start = bt_mock.sample_clock(env)
            channel_settings = last_settings(output(*compose, "logs", "--no-color", "--no-log-prefix",
                                                   "mock-channel").splitlines())
            with (raw / "platform.log").open() as log:
                platform_settings = last_settings(log)
            for key, expected in bt_mock.expected_settings(mock_pay_delay).items():
                if channel_settings["settings"].get(key) != expected:
                    raise RuntimeError(f"Mock 实际配置与本场请求不符 {key}")
            if channel_settings.get("bootId") != initial["bootId"] or channel_settings.get("runId") != project:
                raise RuntimeError("Mock 启动回执与控制面的身份不符")
            for key in (*PAYMENT, consumers.PAYMENT_CONTRACT):
                if str(platform_settings["settings"].get(key)).lower() != str(requested_app[key]).lower():
                    raise RuntimeError(f"平台付款实际配置与本场请求不符 {key}")
            if mask(platform.pid) != platform_mask:
                raise RuntimeError(f"平台进程 CPU 掩码与请求不符，实际 {mask(platform.pid)}，预期 {platform_mask}")
            proxy_ready = json.loads((raw / "proxy.ready").read_text())
            payment_url = props["bethere.payment.channel-base-url"]
            callback_url = containers["mock-channel"]["callbackUrl"]
            if "final" in t and not direct:
                observed_timeout = platform_settings["settings"].get("bethere.payment.http.call-timeout")
                if observed_timeout != t["app"]["bethere.payment.http.call-timeout"]:
                    raise RuntimeError("Final channel timeout is not the frozen setting")
                expected = "bethere.breaker.payment-channel.enabled"
                if t["final"]["group"] == 6 and platform_settings["settings"].get(expected) != t["app"][expected]:
                    raise RuntimeError("Final payment breaker differs from the intended arm")
                if (payment_url != "http://127.0.0.1:28091"
                        or not callback_url.endswith(":28092/api/payment-notifications")
                        or proxy_ready["paymentHttpListeners"] != [28091, 28092]):
                    raise RuntimeError("Final payment proxy is missing one direction")
            if direct:
                if (containers["mock-channel"]["networkMode"] != "host"
                        or callback_url != "http://127.0.0.1:28089/api/payment-notifications"
                        or proxy_ready["paymentHttpListeners"]):
                    raise RuntimeError("健康吞吐场双向直连接线与部署不符")
            runtime = dict(
                paymentTransport="direct" if direct else "proxy",
                paymentChannelUrl=payment_url,
                callbackUrl=callback_url,
                paymentHttpListeners=proxy_ready["paymentHttpListeners"],
                platformCpuCount=platform_cpus,
                platformMysqlMaxConnections=mysql_limit,
                consumerProfile=consumer_profile,
                proxyForwardWorkers=proxy_ready["forwardWorkers"],
                rowLockIntervalMs=250,
                mockLedgerFormat=bt_mock.FORMAT,
                mockBootId=initial["bootId"],
                mockStartupStatus=initial,
                mockClockStart=mock_clock_start,
                requestedMockPayDelay=list(mock_pay_delay),
                matrixSize=MATRIX,
                project=project,
                revision=output("git", "rev-parse", "HEAD"),
                queues=queues,
                jvm=jvm,
                requestedApp=requested_app,
                paymentBreakerDefaultsVersion=PAYMENT_BREAKER_DEFAULTS_VERSION,
                clientHttpTimeoutsMs=http_timeouts(t),
                credentialRoster=credential_roster,
                artifacts={p.name: digest(p) for p in (platform_jar, mock_jar)},
                containers=containers,
                otelRatio=t["otelRatio"],
                parentMask=mask(os.getpid()),
                masks={k: v["mask"] for k, v in containers.items()},
                pids={k: v["pid"] for k, v in containers.items()},
                outcomeStore=outcome_store,
                brokerFlushDiskType=flush_disk,
            )
            if expected_artifacts is not None and runtime["artifacts"] != expected_artifacts:
                raise RuntimeError("平台或 Mock JAR 的实际摘要与本场冻结制品不符")
            if "final" in t:
                runtime["breakerSettings"] = {key: value for key, value in platform_settings["settings"].items()
                                              if key.startswith("bethere.breaker.")}
            if fast:
                runtime.update(runProfile=t["runProfile"], restAfterDeploySeconds=rest_seconds)
            if redo_capacity_bytes is not None:
                runtime["mysqlRedoCapacityBytes"] = redo_capacity_bytes
            for k, pid in [("platform", platform.pid), ("proxy", proxy.pid)]:
                runtime["masks"][k] = mask(pid)
                runtime["pids"][k] = pid
            if "capacity" in t:
                runtime["procStatClockTicks"] = os.sysconf("SC_CLK_TCK")
                expected_admission = (
                    {key: value for key, value in t["app"].items() if key.startswith("bethere.admission.")}
                    if "final" in t else dict(admission) if experiment_b else {
                    "bethere.admission." + name: requested_app["bethere.admission." + name]
                    for name in ("fixed-rate", "token-capacity", "protection-limit")
                })
                expected_admission["bethere.admission.mode"] = requested_app["bethere.admission.mode"]
                for key, value in expected_admission.items():
                    if str(platform_settings["settings"].get(key)) != str(value):
                        raise RuntimeError(f"平台准入实际配置与基线冻结值不符 {key}")
                if admission_profile == EXPERIMENT_B_LONG:
                    until(lambda: admission_probe_ready(raw / "platform.log"), platform, timeout=5)
                deployed_mock = output(*compose, "exec", "-T", "mock-channel", "sha256sum",
                                       "/srv/channel.jar", timeout=10).split()[0]
                if deployed_mock != runtime["artifacts"][mock_jar.name]:
                    raise RuntimeError("实际部署的 Mock JAR 摘要与基线制品不同")
                runtime["deployedMockJarSha256"] = deployed_mock
            otel_environ = {}
            for entry in Path(f"/proc/{platform.pid}/environ").read_bytes().split(b"\0"):
                key, _, value = entry.partition(b"=")
                if key in (
                    b"OTEL_TRACES_SAMPLER",
                    b"OTEL_TRACES_SAMPLER_ARG",
                    b"OTEL_EXPORTER_OTLP_ENDPOINT",
                ):
                    otel_environ[key.decode()] = value.decode()
            runtime["actualOtel"] = otel_environ
            runtime["jvmActual"] = output("jcmd", str(platform.pid), "VM.flags")
            runtime["topology"] = output("lscpu", "-e=CPU,CORE,SOCKET,ONLINE")
            write(raw / "runtime.json", runtime)
            if experiment_b:
                observed = experiment_b_environment(runtime, multiple_seeds=admission_profile == EXPERIMENT_B_LONG)
                if pair_environment.is_file():
                    if json.loads(pair_environment.read_text()) != observed:
                        raise RuntimeError("健康实验 B 的资源、拓扑或镜像与固定侧不同，尚未发流")
                else:
                    if t["arm"] != "fixed" and admission_profile is None:
                        raise RuntimeError("健康实验 B 缺少固定侧的运行环境回执，尚未发流")
                    frozen_environment = pair_environment.with_suffix(".tmp")
                    write(frozen_environment, observed)
                    frozen_environment.replace(pair_environment)
                write(raw / "pair-environment.json", observed)
            if "final" in t:
                from bt_final_run import verify_environment

                verify_environment(raw, pair_environment, runtime, t)
            if replay is not None:
                observed = replay_environment(runtime)
                if observed != replay["environment"]:
                    diff = [key for group, entries in observed.items() for key, value in entries.items()
                            if value != replay["environment"][group].get(key)]
                    raise RuntimeError(f"评测环境与已复核来源场不符：{diff}")
            observer = start(
                stack,
                raw / "observer.log",
                "taskset",
                "-c",
                "10-11",
                sys.executable,
                "-B",
                HERE / "bt_observe.py",
                raw,
                env=env,
            )
            until(lambda: (raw / "observer.ready").exists(), observer)
            fast_phase("observerReady")
            runtime["masks"]["collector-process"] = mask(observer.pid)
            phase("deployEnd")
            # 等待从全部启动检查通过之后实测，记录同一等待区间的两种时钟。
            if fast:
                phase("restStart", monotonic=True)
            if rest_seconds:
                time.sleep(rest_seconds)
            phase("restEnd", monotonic=fast)
            driver_mask = "8,12,14,16,18" if t["batch"] == "bt-010" else "8-9"
            fast_phase("driverStart")
            driver = start(
                stack,
                raw / "driver.log",
                "taskset",
                "-c",
                driver_mask,
                sys.executable,
                "-B",
                EVAL / "bt_drive.py",
                "--out",
                raw,
                *(["--purchase-inflight", "512", "--payment-inflight", "256"]
                  if "capacity" not in t and consumer_profile in ("isolated32", "split32") else []),
                env=env,
            )
            until(lambda: mask(driver.pid) == driver_mask, driver, 5)
            runtime["masks"]["driver"] = mask(driver.pid)
            write(raw / "runtime.json", runtime)
            exit_code = driver.wait()
            (raw / "driver.exit").write_text(str(exit_code) + "\n")
            if exit_code:
                errors.append(["driver", exit_code])
            phase("driverEnd")
            fast_phase("checksStart")
            if not experiment_b:
                attempt("pacing", lambda: write(raw / "pacing.json", api("lockpacing")))
            attempt("queues", lambda: drain_queues(raw, platform, requested_app, compose))

            def callbacks_drained():
                return bt_mock.request("status", env=env)["outstanding"] == 0

            if "final" in t:
                # 已达到本场冻结观察终点。留存未完成回调，作为业务结果参与核账。
                attempt("mockDrainEvidence", lambda: write(raw / "mock-drain.json", bt_mock.request("status", env=env)))
            else:
                attempt("mockDrain", lambda: until(callbacks_drained, timeout=20))
            stop(observer)
            fast_phase("checksEnd")
            fast_phase("snapshotStart")
            compose_from_env = redo_capacity_bytes is not None or prebuilt_mock is not None
            attempt(
                "snapshot",
                lambda: run(
                    sys.executable,
                    "-B",
                    EVAL / "bethere_ledger.py",
                    "snapshot",
                    "--compose-env",
                    state / ".env",
                    *([] if compose_from_env else ["--compose-file", COMPOSE]),
                    *(["--compose-override", compose_files[1]] if direct and not compose_from_env else []),
                    "--project",
                    project,
                    "--platform-pid",
                    platform.pid,
                    "--payment-outbox",
                    "--platform-log",
                    raw / "platform.log",
                    "--output",
                    raw / "snapshot",
                    env=dict(env, COMPOSE_FILE=env["BT_COMPOSE_FILE"]) if compose_from_env else env,
                ),
            )
            fast_phase("snapshotEnd")

            def record_final_mock():
                observed = inspect_services(compose, platform_mask)["mock-channel"]
                write(raw / "mock-final-container.json", observed)
                if observed != containers["mock-channel"]:
                    raise RuntimeError("Mock 进程或容器身份在试次期间变化")

            fast_phase("finalProofStart")
            attempt("mockContainer", record_final_mock)
            stop(platform)
            if use_otel:
                attempt("collector", lambda: collector_counters(otel / "after.prom"))
            fast_phase("brokerArchiveStart")
            attempt("broker", lambda: archive_broker(raw, classes, synchronous=True))
            fast_phase("brokerArchiveEnd")
            if proxy.poll() is not None or any(
                json.loads(s)["event"] == "error" for s in (raw / "proxy.jsonl").open()
            ):
                errors.append(["proxy", "代理退出或出现协议错误"])
            fast_phase("finalProofEnd")
            phase("cleanupStart")
    finally:
        with (raw / "services.log").open("x") as log:
            attempt("serviceLogs", lambda: run(*compose, *profile, "logs", "--no-color", stdout=log))
        attempt("cleanup", lambda: run(*compose, *profile, "down", "--volumes", "--timeout", "15"))
        phase("cleanupEnd")
        write(raw / "execution-errors.json", errors)
    fast_phase("exportStart")
    if (otel / "traces.jsonl").exists():
        with (otel / "traces.jsonl").open("rb") as src, gzip.open(otel / "traces.jsonl.gz", "xb") as dst:
            shutil.copyfileobj(src, dst)
        (otel / "traces.jsonl").unlink()
    if use_otel and not (otel / "traces.jsonl.gz").is_file():
        errors.append(["otel", "缺少诊断导出"])
    fast_phase("exportEnd")
    if fast or "capacity" in t:
        write(raw / "execution-errors.json", errors)
    report = raw / "report.json"
    fast_phase("scoreStart")
    if "final" in t:
        attempt("score", lambda: run(sys.executable, "-B", EVAL / "bt_final_score.py", raw, report))
    else:
        attempt(
            "score", lambda: run(sys.executable, "-B", EVAL / "bt_score.py", "round", raw, "--output", report,
                                 *(["--capacity-summary", raw / "capacity-summary.json"] if "capacity" in t else []))
        )
    # scoreEnd 是评分完成后的诊断证据，评分只读取此点之前的阶段。
    fast_phase("scoreEnd")
    write(raw / "execution-errors.json", errors)
    if errors:
        raise RuntimeError(f"本场存在 {len(errors)} 项执行或采集错误，见 {raw.name}/execution-errors.json")


def record_round(raw, state, env, t, classes, consumer_profile, **settings):
    """运行一场并保存逐场退出码和文件摘要，调用方另记实际作业退出。"""
    error = None
    try:
        trial(raw, state, env, t, classes, consumer_profile, **settings)
    except Exception as exc:
        import traceback

        traceback.print_exc()
        error = str(exc)
    raw.mkdir(exist_ok=True)
    (raw / "exit.status").write_text(str(int(error is not None)) + "\n")
    with (raw / "sha256.json").open("x") as checks:
        json.dump({str(p.relative_to(raw)): digest(p) for p in sorted(raw.rglob("*"))
                   if p.is_file() and p.name != "sha256.json"}, checks, indent=2)
    return error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", required=True, choices=BATCHES)
    parser.add_argument("--trial", default="all")
    parser.add_argument(
        "--kind", choices=["smoke", "directed", "prerun", "formal", "rerun"], default="formal"
    )
    parser.add_argument("--case")
    parser.add_argument("--consumer-profile", choices=consumers.PROFILES)
    parser.add_argument("--platform-cpus", type=int, choices=consumers.PLATFORM_CPU_MASKS, default=4)
    parser.add_argument("--fixed-admission-rate", type=int, metavar="TPS",
                        help="bt-002 正式第 1 场的平台固定令牌补充速率，不改变发生器到达计划")
    parser.add_argument("--foreground-pool-max", nargs=3, type=int, metavar=("PURCHASE", "PAYMENT", "CALLBACK"),
                        help="split32 档的购票、付款恢复、通知收悉池上限，最小空闲沿用 6/12/4")
    parser.add_argument("--lock-order-resources", nargs=2, type=int, metavar=("THREADS", "CONNECTIONS"),
                        help="split32 档 MQ 锁票回调线程数与专池上限")
    parser.add_argument("--purchase-load-percent", type=int, choices=(75,),
                        help="试验专用，逐阶段取 VX 全量购票的 75%")
    parser.add_argument("--platform-mysql-max-connections", type=int,
                        help="专项显式固定平台 MySQL 的连接上限")
    parser.add_argument("--issue-ticket-resources", nargs=2, type=int, metavar=("THREADS", "CONNECTIONS"),
                        help="split32 档 MQ 出票回调线程数与专池上限")
    parser.add_argument("--mock-pay-delay", nargs=2, type=int, default=(0, 0), metavar=("MIN_MS", "MAX_MS"),
                        help="Mock 付款独立模拟耗时的均匀毫秒范围，默认关闭")
    parser.add_argument("--platform-jar", type=Path, help="使用已冻结的平台 JAR，适合跨默认配置提交的同制品对照")
    parser.add_argument("--build-timestamp", type=int, help="使用基准制品的 Unix 构建时间戳以复现 JAR 哈希")
    args = parser.parse_args()
    if any(v is not None for v in (args.foreground_pool_max, args.lock_order_resources,
                                   args.issue_ticket_resources)):
        try:
            consumers.profile_settings(args.consumer_profile or "shared18", args.foreground_pool_max,
                                       None, args.issue_ticket_resources,
                                       lock_resources=args.lock_order_resources)
        except ValueError as error:
            parser.error(str(error))
    if not 0 <= args.mock_pay_delay[0] <= args.mock_pay_delay[1] <= 2**31 - 1:
        parser.error("Mock 付款延时范围必须为非负且递增的 32 位整数")
    if args.fixed_admission_rate is not None and not 1 <= args.fixed_admission_rate <= 2**31 - 1:
        parser.error("固定入口速率必须是正的 32 位整数")
    if (args.consumer_profile or args.platform_cpus != 4 or args.fixed_admission_rate is not None
            or args.platform_mysql_max_connections is not None or args.purchase_load_percent is not None) and (
            args.batch, args.trial, args.kind) != ("bt-002", "1", "formal"):
        parser.error("专项消费、CPU 和固定入口速率配置用于 bt-002 正式第 1 场")
    try:
        trials = range(1, COUNTS[BATCHES.index(args.batch)] + 1) if args.trial == "all" else [int(args.trial)]
        series = [current_trial(trial_config(args.batch, n, args.kind, args.case,
                                             three_quarter_purchase=args.purchase_load_percent == 75)) for n in trials]
    except ValueError as error:
        parser.error(str(error))
    out = Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve(strict=True)
    runner = Path.home() / "voucherx-runner"
    if out.parent != runner / "results" or ROOT != runner / "src":
        raise RuntimeError("需要从 WSL 独立源码副本和 start-job.sh 任务目录启动")
    # 旧协调器的冻结矩阵仍按其原时限执行，直接启动的正式类场次采用新版。
    fast = args.kind in NORMAL_RUN_KINDS and not (out / "campaign-start.json").is_file()
    if fast:
        for t in series:
            t["runProfile"] = FAST_RUN_PROFILE
    os.umask(0o077)

    def interrupted(*_):
        raise KeyboardInterrupt()

    signal.signal(signal.SIGTERM, interrupted)
    if args.consumer_profile:
        selection = {"profile": args.consumer_profile}
        if args.foreground_pool_max is not None:
            selection["foregroundPoolMax"] = args.foreground_pool_max
        if args.lock_order_resources is not None:
            selection["lockOrderResources"] = args.lock_order_resources
        if args.issue_ticket_resources is not None:
            selection["issueTicketResources"] = args.issue_ticket_resources
        write(out / "consumer-profile.json", selection)
    write(out / "selection.json", series)
    work = runner / "state" / "bt-experiments" / out.name
    work.mkdir(parents=True)
    with TemporaryDirectory(dir=work) as temp:
        classes = Path(temp)
        build_start = time.time_ns()
        platform_jar = freeze_build(classes, args.build_timestamp,
                                    args.platform_jar.resolve(strict=True) if args.platform_jar else None)
        build_phases = {"buildStart": build_start, "buildEnd": time.time_ns()} if fast else None
        failures = []
        redo_capacity = None if args.kind == "smoke" else DEFAULT_REDO_CAPACITY_BYTES
        for t in series:
            key = f"{args.batch}-{args.kind}-{t['trial']:02}" + ("-" + args.case if args.case else "")
            error = record_round(out / key, work / key, os.environ, t, classes, args.consumer_profile or "shared18",
                                 platform_cpus=args.platform_cpus, foreground_maxima=args.foreground_pool_max,
                                 lock_resources=args.lock_order_resources, issue_resources=args.issue_ticket_resources,
                                 platform_jar=platform_jar, fixed_admission_rate=args.fixed_admission_rate,
                                 platform_mysql_max=args.platform_mysql_max_connections,
                                 mock_pay_delay=args.mock_pay_delay, redo_capacity_bytes=redo_capacity,
                                 build_phases=build_phases)
            if error is not None:
                failures.append([key, error])
                break
    write(out / "failures.json", failures)
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
