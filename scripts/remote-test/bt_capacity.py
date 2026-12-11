#!/usr/bin/env python3
"""持久化、一场一启的 BeThere 容量基线入口，独立于历史批次协调器。"""

import argparse
from contextlib import ExitStack, contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
EVAL = ROOT / "scripts/eval"
RUNNER = Path.home() / "voucherx-runner"
STATE = Path.home() / ".local/state/bethere-capacity"
sys.path.insert(0, str(EVAL))
from bt_archive import (RECEIPT, FileHashes, measure, persist_transfer_metrics, raw_files, regular_file, remote,
                        transfer_files, transfer_manifest, verify_transfer)
from bt_capacity_artifacts import prepare, prepare_broker, require_source_lock
from bt_capacity_review import payment_overload
from bt_capacity_sequence import next_experiment_b, next_trial
import bt_job
from bt_plan import (CAPACITY_ARCHIVE, CAPACITY_VERSION, EXPERIMENT_B, EXPERIMENT_B_AIMD_240, EXPERIMENT_B_LONG,
                     EXPERIMENT_B_ARCHIVE, FAST_RUN_PROFILE,
                     PAYMENT_TIMEOUT_KEY, arrivals, experiment_b_long, validate_capacity_trial)

ROUND = "round"
RAW = ROOT / "eval" / CAPACITY_ARCHIVE / "raw"
EXPERIMENT_B_RAW = ROOT / "eval" / EXPERIMENT_B_ARCHIVE / "raw"
ORIGIN = "capacity-origin.json"
PLATFORM = bt_job.JAR.name
MOCK = bt_job.MOCK.name
ARRIVAL_FIELDS = ("actionId", "action", "phase", "offsetUs", "accountId", "requestId", "attemptId", "checkInNo", "target")
WAIT_SLICE_SECONDS = 45
WAIT_POLL_SECONDS = 0.25
WAIT_DEFAULT_SECONDS = 1800


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, value):
    """在同目录写入并原子公布检查点，推断结果只引用完整归档。"""
    tmp = path.with_suffix(f".tmp-{secrets.token_hex(4)}")
    with tmp.open("x", encoding="utf-8") as f:
        json.dump(value, f, indent=2, ensure_ascii=False, sort_keys=True)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def lock(path):
    with path.open("a+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError(f"基线已有操作持锁 {path}") from None
        yield


def revision(clean=False):
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if clean:
        sources = ["src", "mock-channel", "scripts", "docker", "pom.xml", "compose.yaml",
                   "eval/013-admission-rate/scenario-6", "eval/otel-analysis"]
        changes = subprocess.check_output(["git", "status", "--porcelain", "--", *sources], cwd=ROOT, text=True)
        if changes.strip():
            raise ValueError("基线待运行的源码含未提交改动")
    return head


def serialized(descriptor):
    return json.dumps(descriptor, sort_keys=True, separators=(",", ":"))


def arrival_fingerprint(rows):
    """包含发流顺序和逻辑身份，夹具现场生成的数据库 ID 和时间不参与。"""
    digest = sha256()
    for row in rows:
        digest.update((serialized([row[key] for key in ARRIVAL_FIELDS]) + "\n").encode())
    return digest.hexdigest()


def archived_arrival_fingerprint(raw):
    with (raw / "client/plan.jsonl").open(encoding="utf-8") as stream:
        return arrival_fingerprint(map(json.loads, stream))


def valid_redo_capacity(capacity):
    return type(capacity) is int and 8 * 1024**2 <= capacity <= 128 * 1024**3


def identity(descriptor):
    validate_capacity_trial(descriptor["trial"])
    series = descriptor["series"]
    if (descriptor["version"] != CAPACITY_VERSION or not re.fullmatch(r"[a-f0-9]{12}", series)
            or not re.fullmatch(r"[a-f0-9]{40}", descriptor["revision"])):
        raise ValueError("基线来源格式无效")
    number = descriptor["trial"]["capacity"]["number"]
    if "startCoarse" in descriptor and (
        descriptor["startCoarse"] is not True or "reviewedReference" in descriptor
        or descriptor["trial"]["capacity"]["stage"] in ("reference", "calibration")
        or PAYMENT_TIMEOUT_KEY not in descriptor["trial"]["load"]
    ):
        raise ValueError("直接摸底的冻结输入与起点或付款预算不符")
    replay = descriptor.get("reviewedReplay")
    review = descriptor.get("reviewedReference", replay)
    experiment_b = descriptor["trial"]["capacity"]["stage"] == EXPERIMENT_B
    if experiment_b and (review is not None or "startCoarse" in descriptor
                         or descriptor.get("mysqlRedoCapacityBytes") != bt_job.DEFAULT_REDO_CAPACITY_BYTES
                         or not re.fullmatch(r"[a-f0-9]{64}", descriptor.get("arrivalFingerprint", ""))):
        raise ValueError("健康实验 B 需要独立制品、输入摘要和 256 MiB redo 容量")
    if "mysqlRedoCapacityBytes" in descriptor and (
        replay is not None or not valid_redo_capacity(descriptor["mysqlRedoCapacityBytes"])
    ):
        raise ValueError("基线冻结计划的 MySQL redo 容量无效")
    if review is not None:
        if (type(review["buildTimestamp"]) is not int or review["buildTimestamp"] <= 0
                or type(review["number"]) is not int
                or set(review["artifacts"]) != {PLATFORM, MOCK}
                or any(not re.fullmatch(r"[a-f0-9]{64}", v) for v in review["artifacts"].values())):
            raise ValueError("复核参照的制品、时间或归档编号无效")
        if replay is None and (not 1 <= review["number"] < number
                               or descriptor["trial"]["capacity"]["stage"] == "reference"):
            raise ValueError("复核参照的场型或归档编号无效")
    digest = sha256(serialized(descriptor).encode()).hexdigest()[:16]
    if replay is not None:
        record = replay["archiveNumber"]
        capacity = replay["redoCapacityBytes"]
        if ("reviewedReference" in descriptor or not descriptor.get("startCoarse")
                or descriptor["trial"]["capacity"]["stage"] != "stable"
                or type(record) is not int or not 1 <= number == replay["number"] < record <= 9999
                or not valid_redo_capacity(capacity)
                or any(not re.fullmatch(r"[a-f0-9]{64}", replay[key])
                       for key in ("arrivalFingerprint", "sourceReceiptSha256", "sourceReportSha256", "scoreInputHash"))):
            raise ValueError("复测的归档编号、冻结输入或 MySQL redo 容量无效")
        return f"btc-replay-{record:04}-{digest}"
    if experiment_b:
        return f"btb-{number:04}-{digest}"
    return f"btc-{series}-{number:04}-{digest}"


def archive_for(descriptor):
    replay = descriptor.get("reviewedReplay")
    number = descriptor["trial"]["capacity"]["number"] if replay is None else replay["archiveNumber"]
    if descriptor["trial"]["capacity"]["stage"] == EXPERIMENT_B:
        return EXPERIMENT_B_RAW / f"bt-002-{number}"
    return RAW / f"bt-000-{number:03}"


def real_exit(folder):
    path = folder / "exit.status"
    try:
        regular_file(path.lstat(), path)
    except FileNotFoundError:
        return None
    code = int(path.read_text())
    if not 0 <= code <= 255:
        raise ValueError("作业的实际退出码无效")
    return code


def tmux_running(folder):
    return subprocess.run(["tmux", "has-session", "-t", "=" + folder.name], capture_output=True).returncode == 0


def wait_for_worker(folder, result, seconds):
    """在远端短间隔读取原退出回执，单次监听在限定时间内结束。"""
    if type(seconds) not in (float, int) or not 0 < seconds <= WAIT_SLICE_SECONDS:
        raise ValueError("远端监听时间超出上限")
    deadline = time.monotonic() + seconds
    next_tmux_check = 0.0
    while True:
        code = real_exit(folder)
        if code is not None:
            return dict(result, status="ended", exit=code)
        now = time.monotonic()
        if now >= next_tmux_check:
            running = tmux_running(folder)
            if not running:
                code = real_exit(folder)
                if code is not None:
                    return dict(result, status="ended", exit=code)
                if time.time() - folder.stat().st_mtime >= 15:
                    return dict(result, status="orphaned")
            next_tmux_check = now + 2.0
        if now >= deadline:
            return dict(result, status="running")
        time.sleep(min(WAIT_POLL_SECONDS, deadline - now))


def worker(operation, descriptor, wait_seconds=None):
    """WSL 一次性确保启动或读取状态，使用独立状态目录和已有源码锁。"""
    if ROOT != (RUNNER / "src").resolve() or not (RUNNER / ".source-replica").is_file():
        raise ValueError("基线 worker 只允许从 WSL 源码副本调用")
    token = identity(descriptor)
    results = RUNNER / "results"
    private = RUNNER / "state" / CAPACITY_ARCHIVE
    replay = descriptor.get("reviewedReplay")
    job_scope = token
    if replay is not None:
        private = RUNNER / "state" / (CAPACITY_ARCHIVE + "-replay")
        job_scope = f"btc-replay-{replay['archiveNumber']:04}"
    experiment_b = descriptor["trial"]["capacity"]["stage"] == EXPERIMENT_B
    if experiment_b:
        private = RUNNER / "state" / (EXPERIMENT_B_ARCHIVE + "-experiment-b")
        job_scope = f"btb-{descriptor['trial']['capacity']['number']:04}"
    os.umask(0o077)

    def existing():
        folders = list(results.glob(job_scope + "-*"))
        if len(folders) > 1 or (folders and (not folders[0].name.startswith(token + "-")
                                            or folders[0].is_symlink() or not folders[0].is_dir())):
            raise ValueError("已找到冻结身份不同或重复的 WSL 任务")
        return folders[0] if folders else None

    def ensure_origin(folder):
        marker = folder / ORIGIN
        expected = dict(token=token, job=folder.name, descriptor=descriptor)
        if marker.exists() or marker.is_symlink():
            regular_file(marker.lstat(), marker)
            if read(marker) != expected:
                raise ValueError("WSL 作业来源与冻结计划不符")
        else:
            write(marker, expected)

    if operation == "execute":
        out = Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve(strict=True)
        if out.parent != results or not out.name.startswith(token + "-") or existing() != out:
            raise ValueError("基线作业上下文与冻结试次不符")
        fast = descriptor["trial"].get("runProfile") == FAST_RUN_PROFILE
        if fast:
            require_source_lock(RUNNER / ".source.lock")
        if revision(clean=True) != descriptor["revision"]:
            raise ValueError("取得源码锁后的 WSL 源码版本与冻结计划不符")
        write(out / "selection.json", [descriptor["trial"]])
        work = private / "work" / out.name
        work.mkdir(parents=True, exist_ok=False)
        series = private / descriptor["series"]
        series.mkdir(exist_ok=True)
        if series != series.resolve():
            raise ValueError("基线系列制品目录含链接")
        if replay is not None:
            fingerprint = arrival_fingerprint(arrivals(descriptor["trial"]))
            if fingerprint != replay["arrivalFingerprint"]:
                raise ValueError("当前 WSL 生成的原号、账号或到达偏移与来源场不符，尚未部署")
            write(out / "replay-input.json", dict(arrivalFingerprint=fingerprint,
                                                  sourceNumber=replay["number"], archiveNumber=replay["archiveNumber"]))
        if experiment_b:
            fingerprint = arrival_fingerprint(arrivals(descriptor["trial"]))
            if fingerprint != descriptor["arrivalFingerprint"]:
                raise ValueError("健康实验 B 在 WSL 展开的输入与配对原号、账号或时刻不符，尚未部署")
            write(out / "pair-input.json", dict(arrivalFingerprint=fingerprint))
        with ExitStack() as cleanup:
            review = descriptor.get("reviewedReference", replay)
            phases = {"buildStart": time.time_ns()}
            prepared = {}
            if fast:
                timings = {}
                try:
                    jar, mock, classes, proof, mode = prepare(series, descriptor, review, write, timings)
                    if experiment_b:
                        with measure(timings, "brokerImage"):
                            broker_image = prepare_broker(series, descriptor, write)
                except Exception as error:
                    write(out / "build.json", dict(revision=descriptor["revision"], buildMode="failed",
                                                   buildTimings=timings, buildStart=phases["buildStart"],
                                                   buildEnd=time.time_ns(), buildError=str(error)))
                    raise
                artifacts = proof["artifacts"]
                prepared = dict(prebuilt_mock=proof["mockImage"], mock_jar=mock, expected_artifacts=artifacts)
                if experiment_b:
                    prepared["prebuilt_broker"] = broker_image
                for name, interval in timings.items():
                    phases[name + "Start"] = interval["startedAtNs"]
                    phases[name + "End"] = interval["endedAtNs"]
            else:
                classes = Path(cleanup.enter_context(TemporaryDirectory(dir=work)))
                jar = bt_job.freeze_build(classes, build_timestamp=review["buildTimestamp"] if review else None)
                artifacts = {p.name: bt_job.digest(p) for p in (jar, bt_job.MOCK)}
            build = dict(revision=descriptor["revision"], artifacts=artifacts)
            if review:
                build["buildTimestamp"] = review["buildTimestamp"]
                build["artifactSourceRevision"] = review["revision"]
            if fast:
                phases["buildEnd"] = time.time_ns()
                build.update(buildTimestamp=proof["key"]["buildTimestamp"],
                             artifactSourceRevision=proof["key"]["artifactSourceRevision"],
                             preparedArtifacts=proof, buildMode=mode, buildTimings=timings)
                if experiment_b:
                    build["brokerImage"] = broker_image
            write(out / "build.json", build)
            if review and artifacts != review["artifacts"]:
                raise ValueError("重建的平台或 Mock JAR 摘要与复核参照不同，尚未部署")
            if not fast:
                pin = series / "artifacts.json"
                if not pin.exists():
                    write(pin, build)
                if read(pin) != build:
                    raise ValueError("平台或 Mock 的 JAR 与本基线首场构建摘要不一致")
            if fast:
                prepared["build_phases"] = phases
            error = bt_job.record_round(
                out / ROUND, work / ROUND, os.environ, descriptor["trial"], classes, "split32",
                platform_cpus=8, foreground_maxima=(48, 96, 32), issue_resources=(32, 32),
                lock_resources=(32, 32), platform_jar=jar, platform_mysql_max=312, mock_pay_delay=(100, 120),
                redo_capacity_bytes=descriptor.get("mysqlRedoCapacityBytes"),
                **({"replay": replay} if replay is not None else {}),
                **({"pair_environment": series / "pair-environment.json"} if experiment_b else {}),
                **prepared,
            )
        write(out / "failures.json", [] if error is None else [error])
        return int(error is not None)

    if operation == "ensure":
        private.mkdir(parents=True, exist_ok=True)
        with lock(private / ".launch.lock"):
            folder = existing()
            if folder is None:
                if revision(clean=True) != descriptor["revision"]:
                    raise ValueError("WSL 源码版本与冻结计划不符，尚未启动")
                cmd = [str(HERE / "start-job.sh"), token, "scripts/remote-test/with-clock-sync-paused.sh",
                       sys.executable, "-B", "scripts/remote-test/bt_capacity.py", "worker", "execute",
                       serialized(descriptor)]
                job = subprocess.check_output(cmd, cwd=ROOT, text=True).strip()
                folder = existing()
                if folder is None or folder.name != job:
                    raise ValueError("WSL 启动回执与冻结试次不符")
            ensure_origin(folder)

    folder = existing()
    if folder is None:
        return dict(status="missing", token=token)
    result = dict(job=folder.name, token=token)
    marker = folder / ORIGIN
    if marker.exists() or marker.is_symlink():
        regular_file(marker.lstat(), marker)
        if read(marker) != dict(result, descriptor=descriptor):
            raise ValueError("WSL 作业来源与冻结计划不符")
    if operation == "wait":
        if not marker.is_file():
            raise ValueError("当前试次缺少启动回执")
        return wait_for_worker(folder, result, wait_seconds)
    code = real_exit(folder)
    if code is not None:
        return dict(result, status="ended", exit=code)
    running = tmux_running(folder)
    if operation == "stop" and running:
        if not marker.is_file():
            raise ValueError("缺少本轮启动回执，请先通过 launch 重新连接")
        pid = int(subprocess.check_output(
            ["tmux", "display-message", "-p", "-t", "=" + folder.name, "#{pane_pid}"], text=True,
        ).strip())
        try:
            args = (Path("/proc") / str(pid) / "cmdline").read_bytes().split(b"\0")
            if b"voucherx-job" not in args or os.fsencode(folder) not in args:
                raise ValueError("tmux pane 进程与本轮任务路径不符")
            os.kill(pid, signal.SIGTERM)
        except (FileNotFoundError, ProcessLookupError):
            pass
        return dict(result, status="stop-requested")
    if running or time.time() - folder.stat().st_mtime < 15:
        return dict(result, status="running")
    result["status"] = "orphaned"
    if operation == "manifest":
        if not marker.is_file():
            raise ValueError("部分原件缺少来源，请通过 launch 恢复此作业的启动回执")
        result["sha256"] = orphan_manifest(folder, source=True)
    return result


def rpc(operation, descriptor, *, wait_seconds=None, timeout=None):
    args = ["python3", "-B", "scripts/remote-test/bt_capacity.py", "worker", operation, serialized(descriptor)]
    if wait_seconds is not None:
        args.extend(("--wait-seconds", str(wait_seconds)))
    return json.loads(remote("cd ~/voucherx-runner/src && " + shlex.join(args), timeout=timeout))


def wait_for_exit(descriptor, seconds):
    """重连同一冻结任务的只读监听，跨 SSH 中断仍以实际退出回执为准。"""
    if type(seconds) is not int or not 1 <= seconds <= 24 * 3600:
        raise ValueError("等待秒数须在 1–86400 之间")
    token = identity(descriptor)
    deadline = time.monotonic() + seconds
    last = None
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            window = min(WAIT_SLICE_SECONDS, max(0.01, remaining - 1))
            status = rpc("wait", descriptor, wait_seconds=window, timeout=min(window + 16, remaining))
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            if isinstance(error, subprocess.CalledProcessError) and error.returncode != 255:
                raise
            time.sleep(max(0, min(1, deadline - time.monotonic())))
            continue
        if status.get("token") != token:
            raise ValueError("WSL 监听返回了不同的冻结身份")
        if status["status"] == "missing":
            raise ValueError("该冻结试次尚无已启动的 WSL 作业")
        job = status.get("job")
        if ((job is not None and not re.fullmatch(re.escape(token) + r"-[A-Za-z0-9-]+", job))
                or (last is not None and job != last.get("job"))):
            raise ValueError("WSL 监听返回了不同的作业")
        if status["status"] != "running":
            return status
        last = status
    return dict(last or dict(status="unreachable", token=token), waitTimedOut=True)


def orphan_manifest(folder, *, source=False):
    files = raw_files(folder.absolute())
    if files.pop(RECEIPT, None) is not None and source:
        raise ValueError("源作业含本机回收保留文件名")
    if ORIGIN not in files or "exit.status" in files:
        raise ValueError("部分原件缺少来源或已有退出码")
    hashes = FileHashes()
    return {name: hashes.digest(path) for name, path in sorted(files.items())}


def check_receipt(folder, receipt, *, hashes=None, allow_receipt=True):
    job, manifest = receipt["job"], receipt["sha256"]
    actual = verify_transfer(folder, manifest, job, hashes=hashes, exit_required=receipt["exit"] is not None,
                             allow_receipt=allow_receipt)
    if actual != receipt:
        raise ValueError("归档回执与原件不一致")
    origin = read(folder / ORIGIN)
    descriptor = origin["descriptor"]
    if (origin != {"job": job, "token": identity(descriptor), "descriptor": descriptor}
            or not job.startswith(origin["token"] + "-")):
        raise ValueError("归档来源与冻结试次不符")
    return descriptor


def archive_receipt(folder):
    path = folder / RECEIPT
    regular_file(path.lstat(), path)
    return read(path)


def collect_files(descriptor, *, hashes=None, metrics=None):
    dest = archive_for(descriptor)
    metrics = metrics if metrics is not None else {}
    if dest != dest.resolve():
        raise ValueError("归档路径含链接")
    if dest.is_dir():
        metrics["archiveReused"] = True
        with measure(metrics, "verifyArchive"):
            receipt = archive_receipt(dest)
            if check_receipt(dest, receipt, hashes=hashes) != descriptor:
                raise ValueError("该子批编号已由其他试次占用")
        persist_transfer_metrics(dest, metrics)
        return dest
    with measure(metrics, "sourceManifest"):
        state = rpc("manifest", descriptor)
        job = state.get("job")
        if state["status"] not in ("ended", "orphaned"):
            raise ValueError(f"WSL 作业尚不能回收 {state['status']}")
        if not re.fullmatch(re.escape(identity(descriptor)) + r"-[A-Za-z0-9-]+", job or ""):
            raise ValueError("WSL 作业名与冻结试次不符")
        manifest = transfer_manifest(job) if state["status"] == "ended" else state["sha256"]
    receipt = dict(job=job, exit=state.get("exit"), files=len(manifest), sha256=manifest)
    metrics["archiveReused"] = False
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent) as tmp:
        stage = Path(tmp) / "job"
        transfer_files(job, stage, metrics)
        with measure(metrics, "verifyArchive"):
            if check_receipt(stage, receipt, hashes=hashes, allow_receipt=False) != descriptor:
                raise ValueError("已回收原件与冻结计划不符")
        write(stage / RECEIPT, receipt)
        stage.rename(dest)
    persist_transfer_metrics(dest, metrics)
    return dest


def prepared_artifacts_match(build, runtime, descriptor):
    proof = build.get("preparedArtifacts", {})
    key = proof.get("key", {})
    mock = proof.get("mockImage", {})
    classes = proof.get("classes", {})
    return (build.get("buildMode") in ("built", "reused")
            and key == dict(series=descriptor["series"], revision=descriptor["revision"],
                            buildTimestamp=build.get("buildTimestamp"),
                            artifactSourceRevision=build.get("artifactSourceRevision"))
            and type(key["buildTimestamp"]) is int and key["buildTimestamp"] > 0
            and re.fullmatch(r"[a-f0-9]{40}", key["artifactSourceRevision"] or "")
            and proof.get("artifacts") == build.get("artifacts")
            and "BtTopicEvidence.class" in classes and any(name.endswith(".jar") for name in classes)
            and all(re.fullmatch(r"[a-f0-9]{64}", value) for value in classes.values())
            and mock.get("tag") == f"bethere-eval-mock:capacity-{descriptor['series']}-{descriptor['revision']}"
            and re.fullmatch(r"sha256:[a-f0-9]{64}", mock.get("id", ""))
            and runtime.get("containers", {}).get("mock-channel", {}).get("image") == mock["id"]
            and runtime.get("deployedMockJarSha256") == build.get("artifacts", {}).get(MOCK))


def dependencies_match(folder, descriptor, receipt):
    """验证冻结输入、实际退出码、运行制品及关键证据的绑定。"""
    raw = folder / ROUND
    problems = []
    if receipt["exit"] != 0:
        problems.append("wslexit-missing" if receipt["exit"] is None else "wslexit-nonzero")
    def available(dir, file, default):
        return read(dir / file) if (dir / file).is_file() else default
    if (available(folder, "selection.json", None) != [descriptor["trial"]]
            or available(raw, "trial.json", None) != descriptor["trial"]):
        problems.append("frozen-trial-mismatch")
    build = available(folder, "build.json", {})
    runtime = available(raw, "runtime.json", {})
    artifacts = build.get("artifacts", {})
    if (set(artifacts) != {PLATFORM, MOCK} or any(not re.fullmatch(r"[a-f0-9]{64}", v) for v in artifacts.values())
            or build.get("revision") != descriptor["revision"] or runtime.get("revision") != descriptor["revision"]
            or runtime.get("artifacts") != artifacts):
        problems.append("build-artifacts-unverified")
    if (descriptor["trial"].get("runProfile") == FAST_RUN_PROFILE
            and not prepared_artifacts_match(build, runtime, descriptor)):
        problems.append("prepared-artifacts-unverified")
    replay = descriptor.get("reviewedReplay")
    review = descriptor.get("reviewedReference", replay)
    if review and (artifacts != review["artifacts"] or build.get("buildTimestamp") != review["buildTimestamp"]
                   or build.get("artifactSourceRevision") != review["revision"]):
        problems.append("reviewed-reference-build-mismatch")
    if replay is not None:
        launch_input = available(folder, "replay-input.json", {})
        if (launch_input.get("arrivalFingerprint") != replay["arrivalFingerprint"]
                or not (raw / "client/plan.jsonl").is_file()
                or archived_arrival_fingerprint(raw) != replay["arrivalFingerprint"]):
            problems.append("reviewed-replay-input-mismatch")
        if (not runtime or replay_environment_or_empty(runtime) != replay["environment"]
                or not bt_job.mysql_redo_matches(available(raw, "mysql-redo.json", {}),
                                                replay["environment"]["images"]["mysql"], runtime.get("project", ""),
                                                replay["redoCapacityBytes"])):
            problems.append("reviewed-replay-environment-mismatch")
    if descriptor["trial"]["capacity"]["stage"] == EXPERIMENT_B:
        fingerprint = descriptor["arrivalFingerprint"]
        if (available(folder, "pair-input.json", {}).get("arrivalFingerprint") != fingerprint
                or not (raw / "client/plan.jsonl").is_file()
                or archived_arrival_fingerprint(raw) != fingerprint):
            problems.append("experiment-b-input-mismatch")
        environment = available(raw, "pair-environment.json", None)
        if not environment or environment != bt_job.experiment_b_environment(
            runtime, multiple_seeds=experiment_b_long(descriptor["trial"]),
        ):
            problems.append("experiment-b-environment-mismatch")
        if "brokerImage" in build:
            broker = build["brokerImage"]
            prefix = f"bethere-eval-broker:experiment-b-{descriptor['series']}-{descriptor['revision']}"
            if (broker.get("tag") != prefix or not re.fullmatch(r"sha256:[a-f0-9]{64}", broker.get("id", ""))
                    or runtime.get("containers", {}).get("rocketmq-broker", {}).get("image") != broker["id"]):
                problems.append("experiment-b-broker-image-mismatch")
    if "mysqlRedoCapacityBytes" in descriptor:
        capacity = descriptor["mysqlRedoCapacityBytes"]
        mysql = runtime.get("containers", {}).get("mysql", {})
        if (runtime.get("mysqlRedoCapacityBytes") != capacity
                or not bt_job.mysql_redo_matches(available(raw, "mysql-redo.json", {}), mysql.get("image"),
                                                runtime.get("project"), capacity)):
            problems.append("mysql-redo-capacity-mismatch")
    for name in ("exit.status", "driver.exit"):
        path = raw / name
        if not path.is_file() or path.read_text().strip() != "0":
            problems.append(name + "-nonzero-or-missing")
    if not (folder / "boot.id").is_file() or not (raw / "sha256.json").is_file():
        problems.append("missing-boot-or-round-manifest")
    else:
        tracked = {f.relative_to(raw).as_posix() for f in raw.rglob("*")
                   if f.is_file() and f.name != "sha256.json"}
        try:
            manifest = read(raw / "sha256.json")
        except (UnicodeError, json.JSONDecodeError):
            manifest = None
        if not isinstance(manifest, dict) or set(manifest) != tracked:
            problems.append("incomplete-round-sha256-manifest")
    return problems, artifacts


def replay_environment_or_empty(runtime):
    try:
        return bt_job.replay_environment(runtime)
    except KeyError:
        return {}


def verdict(summary, issues):
    if summary.get("provenSafetyIssues"):
        return "safety-fail"
    if issues or summary.get("measurement") is not True:
        return "invalid"
    if summary.get("business") is not True:
        return "safety-fail"
    if summary["trial"]["capacity"]["stage"] == "calibration":
        return "pass"
    return "pass" if summary["performance"]["verdict"] == "pass" else "performance-fail"


def recount(folder, output, *, hashes=None, metrics=None):
    folder = folder.absolute()
    if folder != folder.resolve():
        raise ValueError("原件目录含链接")
    if output.resolve().is_relative_to(folder):
        raise ValueError("复算目录须与原件分开")
    hashes = hashes if hashes is not None else FileHashes()
    with measure(metrics, "reverifyArchive"):
        receipt = archive_receipt(folder)
        descriptor = check_receipt(folder, receipt, hashes=hashes)
    with measure(metrics, "recount"):
        result = score_archive(folder, output, receipt, descriptor, hashes)
    with measure(metrics, "verifyAfterRecount"):
        if archive_receipt(folder) != receipt or check_receipt(folder, receipt, hashes=hashes) != descriptor:
            raise ValueError("复算期间归档回执已变化")
    write(output / "decision.json", result)
    return result


def score_archive(folder, output, receipt, descriptor, hashes):
    raw = folder / ROUND
    issues, artifacts = dependencies_match(folder, descriptor, receipt)
    score, summary_path = output / "report.json", output / "capacity-summary.json"
    summary = {}
    output.mkdir(parents=True, exist_ok=False)
    # 启动失败或突然断电也能回收，缺失计时原件时保存无效判定。
    minimum = (raw / "client/run.json", raw / "trial.json")
    if all(p.is_file() for p in minimum):
        command = [sys.executable, "-B", EVAL / "bt_score.py", "round", raw, "--output", score,
                   "--capacity-summary", summary_path]
        rebuilt = subprocess.run(list(map(str, command)), check=False)
        if rebuilt.returncode:
            issues.append("offline-score-failed")
        else:
            summary = read(summary_path)
            replay = descriptor.get("reviewedReplay")
            if replay is not None and summary.get("inputHash") != replay["scoreInputHash"]:
                issues.append("reviewed-replay-score-input-mismatch")
    else:
        issues.append("missing-trial-clock")
    for path in (score, summary_path):
        original = raw / path.name
        if not path.is_file() or not original.is_file() or hashes.digest(path) != hashes.digest(original):
            issues.append(path.name + "-not-reproduced")
    result = dict(trial=descriptor["trial"], source=str(folder), job=receipt["job"], exit=receipt["exit"],
                  artifacts=artifacts, evidenceIssues=issues, summary=summary, verdict=verdict(summary, issues))
    if descriptor["trial"].get("runProfile") == FAST_RUN_PROFILE:
        build = folder / "build.json"
        result["preparedArtifacts"] = read(build).get("preparedArtifacts") if build.is_file() else None
    experiment_b = descriptor["trial"]["capacity"]["stage"] == EXPERIMENT_B
    if experiment_b:
        # 驱动先写 run.json，再向任一 worker 发布发流起点。无退出码时仍需人工复核。
        result["released"] = (raw / "client/run.json").is_file() if receipt["exit"] is not None else None
    if ((descriptor.get("reviewedReference") or descriptor.get("startCoarse") or experiment_b)
            and result["verdict"] == "safety-fail" and not issues
            and summary["measurement"] is True and not summary["provenSafetyIssues"]):
        proof = payment_overload(raw, descriptor["trial"])
        if proof:
            result.update(verdict="payment-overload", paymentOverload=proof)
    return result


def review_reference(folder):
    """对独立编号的历史参照重验回执和当场评分，冻结失败事实与原制品。"""
    folder = folder.absolute()
    if folder.parent != RAW.resolve() or not re.fullmatch(r"bt-000-[0-9]+", folder.name):
        raise ValueError("必须选择独立基线原件目录")
    with TemporaryDirectory() as temp:
        result = recount(folder, Path(temp) / "recount")
    origin = read(folder / ORIGIN)["descriptor"]
    summary = result["summary"]
    if (result["evidenceIssues"] or result["trial"]["capacity"]["stage"] != "reference"
            or folder != archive_for(origin) or result["verdict"] != "safety-fail"
            or summary["measurement"] is not True or summary["business"] is not False
            or summary["performance"]["verdict"] != "fail" or summary["provenSafetyIssues"]):
        raise ValueError("参照归档的场型、计量或旧判定不符合独立起点")
    proof = payment_overload(folder / ROUND, origin["trial"])
    if not proof:
        raise ValueError("参照无法证明业务失败仅由执行前付款拒绝造成")
    # 在本机已核实的 Git 对象上读取历史构建时间，WSL 仅使用冻结的数值和摘要。
    commit, timestamp = subprocess.check_output(
        ["git", "show", "-s", "--format=%H %ct", origin["revision"]], cwd=ROOT, text=True,
    ).split()
    if commit != origin["revision"]:
        raise ValueError("参照制品的构建版本不存在")
    return dict(number=origin["trial"]["capacity"]["number"], source=str(folder),
                sourceReceiptSha256=bt_job.digest(folder / RECEIPT),
                sourceReportSha256=bt_job.digest(folder / ROUND / "report.json"), job=result["job"],
                revision=commit, buildTimestamp=int(timestamp), artifacts=result["artifacts"],
                sourceVerdict=result["verdict"], measurement=True, business=False, performance="fail",
                paymentOverload=proof)


def freeze_replay(folder, number, redo_mib):
    """复核原件并以原试次冻结输入，归档号只用于新作业身份。"""
    folder = folder.absolute()
    if folder.parent != RAW.resolve() or not re.fullmatch(r"bt-000-[0-9]+", folder.name):
        raise ValueError("必须选择独立基线原件目录")
    if folder != folder.resolve(strict=True):
        raise ValueError("原件目录含链接")
    regular_file((folder / ORIGIN).lstat(), folder / ORIGIN)
    origin = read(folder / ORIGIN)["descriptor"]
    trial = origin["trial"]
    source_number = trial["capacity"]["number"]
    if (trial["capacity"]["stage"] != "stable" or "reviewedReplay" in origin
            or folder != archive_for(origin) or not 1 <= source_number < number <= 9999
            or (RAW / f"bt-000-{number:03}").exists() or not 8 <= redo_mib <= 128 * 1024):
        raise ValueError("需要原始长稳态场、较大且未占用的归档号及有效的 redo 容量")
    head = revision(clean=True)
    with TemporaryDirectory() as temp:
        reviewed = recount(folder, Path(temp) / "recount")
    summary = reviewed["summary"]
    if reviewed["evidenceIssues"] or summary["measurement"] is not True or summary["business"] is not True:
        raise ValueError("来源场的完整性、计量或账实复核未通过")
    raw = folder / ROUND
    build = read(folder / "build.json")
    artifact_revision = build.get("artifactSourceRevision", build["revision"])
    commit, timestamp = subprocess.check_output(
        ["git", "show", "-s", "--format=%H %ct", artifact_revision], cwd=ROOT, text=True,
    ).split()
    if commit != artifact_revision or build.get("buildTimestamp", int(timestamp)) != int(timestamp):
        raise ValueError("来源制品的 Git 对象或构建时间与归档不符")
    fingerprint = archived_arrival_fingerprint(raw)
    if fingerprint != arrival_fingerprint(arrivals(trial)):
        raise ValueError("当前生成的逻辑计划与来源原件不一致")
    replay = dict(number=source_number, archiveNumber=number, redoCapacityBytes=redo_mib * 1024**2,
                  revision=commit, buildTimestamp=int(timestamp), artifacts=reviewed["artifacts"],
                  job=reviewed["job"], sourceVerdict=reviewed["verdict"], scoreInputHash=summary["inputHash"],
                  sourceReceiptSha256=bt_job.digest(folder / RECEIPT),
                  sourceReportSha256=bt_job.digest(raw / "report.json"), arrivalFingerprint=fingerprint,
                  environment=bt_job.replay_environment(read(raw / "runtime.json")))
    return dict(version=CAPACITY_VERSION, revision=head, series=secrets.token_hex(6), trial=trial,
                startCoarse=True, reviewedReplay=replay)


def index_result(folder, decision):
    if decision["trial"]["capacity"]["stage"] == EXPERIMENT_B:
        return  # 配对完成后连同当场结论一次登记。
    path = folder.parent.parent / "README.md"
    txt = path.read_text(encoding="utf-8")
    label = f"[{folder.name}](raw/{folder.name}/{RECEIPT})"
    c = decision["trial"]["capacity"]
    replay = read(folder / ORIGIN)["descriptor"].get("reviewedReplay")
    experiment = f"{c['stage']} {c['rate']}/s"
    if replay is not None:
        experiment += f" · 复现 {replay['number']:03} · redo {replay['redoCapacityBytes'] // 1024**2} MiB"
    if label not in txt:
        with path.open("a", encoding="utf-8") as f:
            f.write(f"\n- {label}　{experiment} · {decision['verdict']} · `{decision['job']}`\n")


def local_replay(args):
    if args.state.resolve() == STATE.resolve() or (args.state / "series.json").exists():
        raise ValueError("单场复测必须使用独立于基线系列的 --state 目录")
    checkpoint = args.state / "redo-replay.json"
    args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with lock(args.state / ".lock"):
        if args.command == "replay-freeze":
            if checkpoint.exists():
                raise ValueError("该状态目录已冻结单场复测")
            descriptor = freeze_replay(args.directory, args.archive_number, args.redo_capacity_mib)
            identity(descriptor)
            write(checkpoint, descriptor)
            return descriptor
        descriptor = read(checkpoint)
        if "reviewedReplay" not in descriptor:
            raise ValueError("检查点缺少单场复测的冻结身份")
        if args.command == "replay-launch":
            if archive_for(descriptor).exists():
                raise ValueError("该试次已归档")
            return rpc("ensure", descriptor)
        if args.command == "replay-status":
            return rpc("status", descriptor)
        metrics, hashes = {}, FileHashes()
        folder = collect_files(descriptor, hashes=hashes, metrics=metrics)
        dest = args.state / "recount"
        with TemporaryDirectory(dir=args.state) as temp:
            stage = Path(temp) / "recount"
            decision = recount(folder, stage, hashes=hashes, metrics=metrics)
            write(stage / "collection-metrics.json", metrics)
            if not dest.exists():
                stage.rename(dest)
            elif read(dest / "decision.json") != decision:
                raise ValueError("此前回收的判定与本次复算不符")
        index_result(folder, decision)
        return dict(decision=str(dest / "decision.json"), verdict=decision["verdict"])


def local(args):
    if args.command == "wait":
        current = local(argparse.Namespace(state=args.state, command="next"))
        descriptor = current["pending"]
        if descriptor is None or descriptor["trial"] != current["trial"]:
            raise ValueError("请先冻结并启动当前试次")
        return wait_for_exit(descriptor, args.timeout)
    state = args.state / "series.json"
    args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with lock(args.state / ".lock"):
        if (args.state / "redo-replay.json").exists():
            raise ValueError("单场复测的状态目录不能用于基线系列")
        if args.command == "init":
            if state.exists() or not 1 <= args.first_number <= 9999:
                raise ValueError("已有基线检查点或首个编号无效")
            info = dict(version=CAPACITY_VERSION, revision=revision(clean=True), series=secrets.token_hex(6),
                        firstNumber=args.first_number, history=[], pending=None, artifacts=None,
                        mysqlRedoCapacityBytes=bt_job.DEFAULT_REDO_CAPACITY_BYTES, runProfile=FAST_RUN_PROFILE)
            followup = getattr(args, "experiment_b_aimd_240", False)
            long_run = getattr(args, "experiment_b_long", False)
            if getattr(args, "experiment_b", False) or followup or long_run:
                first_allowed, count = (42, 4) if long_run else (41, 1) if followup else (37, 2)
                reserved = range(args.first_number, args.first_number + count)
                if (args.state.resolve() == STATE.resolve() or not first_allowed <= args.first_number <= 10000 - count
                        or any((EXPERIMENT_B_RAW / f"bt-002-{n}").exists() for n in reserved)):
                    raise ValueError(f"健康实验 B 需要独立 --state 目录及 {count} 个可用的连续归档号")
                info["experimentB"] = True
                if long_run:
                    info["experimentBAdmissionProfile"] = EXPERIMENT_B_LONG
                elif followup:
                    info["experimentBAdmissionProfile"] = EXPERIMENT_B_AIMD_240
            if args.start_coarse:
                if args.state.resolve() == STATE.resolve() or (RAW / f"bt-000-{args.first_number:03}").exists():
                    raise ValueError("直接摸底必须指定独立 --state 目录及未占用的首号")
                info["startCoarse"] = True
            if args.reviewed_reference:
                if args.state.resolve() == STATE.resolve():
                    raise ValueError("复核参照必须使用显式的独立 --state 目录")
                review = review_reference(args.reviewed_reference)
                if (args.first_number <= review["number"]
                        or (RAW / f"bt-000-{args.first_number:03}").exists()):
                    raise ValueError("新系列首号必须大于参照原件号且尚未归档")
                info.update(reviewedReference=review, artifacts=review["artifacts"])
            write(state, info)
            return info
        info = read(state)
        if info["version"] != CAPACITY_VERSION:
            raise ValueError("基线检查点版本错误")
        review = info.get("reviewedReference")
        start_coarse = info.get("startCoarse", False)
        redo = {"mysqlRedoCapacityBytes": info["mysqlRedoCapacityBytes"]} if "mysqlRedoCapacityBytes" in info else {}
        pending = info["pending"]
        # 已冻结或已执行的旧系列沿用当时的客户端和部署预算。
        prior = info["history"][0] if info["history"] else pending
        options = dict(reviewed_reference=bool(review), start_coarse=start_coarse,
                       async_confirmation=prior is None or PAYMENT_TIMEOUT_KEY in prior["trial"]["load"],
                       run_profile=info.get("runProfile"))
        experiment_b = info.get("experimentB", False)

        def select():
            if experiment_b:
                return next_experiment_b(info["history"], info["firstNumber"],
                                         admission_profile=info.get("experimentBAdmissionProfile"))
            return next_trial(info["history"], info["firstNumber"], **options)

        proposed = select()
        if args.command == "next":
            result = dict(proposed, pending=pending, revision=info["revision"], artifacts=info["artifacts"], **redo)
            if review:
                result["reviewedReference"] = review
            if start_coarse:
                result["startCoarse"] = True
            return result
        if args.command == "retry-reference":
            if proposed["status"] != "reference-stop" or pending is not None:
                raise ValueError("当前没有可手动重测的有效 reference 性能失败")
            info["history"][-1]["retryReference"] = True
            write(state, info)
            return next_trial(info["history"], info["firstNumber"], **options)
        if args.command == "freeze":
            if pending is None:
                t = proposed["trial"]
                if t is None:
                    raise ValueError(f"当前没有可冻结的试次 {proposed['status']}")
                pending = dict(trial=t, series=info["series"], revision=info["revision"], version=CAPACITY_VERSION,
                               **redo)
                if review:
                    pending["reviewedReference"] = review
                if start_coarse:
                    pending["startCoarse"] = True
                if experiment_b:
                    fingerprint = arrival_fingerprint(arrivals(t))
                    if info.get("experimentBAdmissionProfile") == EXPERIMENT_B_LONG:
                        fingerprints = info.setdefault("pairArrivalFingerprints", {})
                        expected = fingerprints.setdefault(str(t["seed"]), fingerprint)
                    else:
                        expected = info.setdefault("arrivalFingerprint", fingerprint)
                    if expected != fingerprint:
                        raise ValueError("健康实验 B 的配对输入不一致")
                    pending["arrivalFingerprint"] = fingerprint
                if archive_for(pending).exists():
                    raise ValueError("子批次编号已归档，先核对基线检查点")
                write(args.state / (identity(pending) + ".json"), pending)
                info["pending"] = pending
                write(state, info)
            return pending
        if args.command == "collect" and pending is None and info["history"]:
            completed = info["history"][-1]
            path = args.state / "reports" / Path(completed["source"]).name / "decision.json"
            return dict(decision=str(path), verdict=completed["verdict"], next=proposed, alreadyArchived=True)
        if (pending is None or pending["trial"] != proposed["trial"]
                or pending.get("reviewedReference") != review or pending.get("startCoarse", False) != start_coarse
                or pending.get("mysqlRedoCapacityBytes") != redo.get("mysqlRedoCapacityBytes")):
            raise ValueError("请先冻结当前试次")
        if args.command == "launch":
            if archive_for(pending).exists():
                raise ValueError("该试次已归档，请继续 collect")
            return rpc("ensure", pending)
        if args.command in ("status", "stop"):
            return rpc(args.command, pending)
        metrics, hashes = {}, FileHashes()
        folder = collect_files(pending, hashes=hashes, metrics=metrics)
        output = args.state / "reports"
        output.mkdir(exist_ok=True)
        dest = output / folder.name
        with TemporaryDirectory(dir=output) as temp:
            stage = Path(temp) / "recount"
            decision = recount(folder, stage, hashes=hashes, metrics=metrics)
            if ((info["artifacts"] and decision["artifacts"] != info["artifacts"])
                    or (info.get("preparedArtifacts")
                        and decision.get("preparedArtifacts") != info["preparedArtifacts"])):
                decision["evidenceIssues"].append("cross-round-artifact-mismatch")
                decision["verdict"] = verdict(decision["summary"], decision["evidenceIssues"])
                write(stage / "decision.json", decision)
            elif not decision["evidenceIssues"]:
                if info["artifacts"] is None:
                    info["artifacts"] = decision["artifacts"]
                if decision.get("preparedArtifacts"):
                    info["preparedArtifacts"] = decision["preparedArtifacts"]
            if experiment_b and not decision["evidenceIssues"]:
                environment = read(folder / ROUND / "pair-environment.json")
                if info.get("pairEnvironment", environment) != environment:
                    decision["evidenceIssues"].append("experiment-b-cross-round-environment-mismatch")
                    decision["verdict"] = verdict(decision["summary"], decision["evidenceIssues"])
                    write(stage / "decision.json", decision)
                else:
                    info["pairEnvironment"] = environment
            write(stage / "collection-metrics.json", metrics)
            if not dest.exists():
                stage.rename(dest)
            elif read(dest / "decision.json") != decision:
                raise ValueError("此前回收的判定与本次复算不符")
        index_result(folder, decision)
        fields = ("trial", "source", "job", "exit", "verdict") + (("released",) if experiment_b else ())
        info["history"].append({k: decision[k] for k in fields})
        info["pending"] = None
        write(state, info)
        return dict(decision=str(dest / "decision.json"), verdict=decision["verdict"],
                    next=select())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=STATE)
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    init.add_argument("--first-number", type=int, default=1)
    origin = init.add_mutually_exclusive_group()
    origin.add_argument("--reviewed-reference", type=Path)
    origin.add_argument("--start-coarse", action="store_true", help="从 150/s 恒定新购票独立启动")
    origin.add_argument("--experiment-b", action="store_true", help="仅运行一对健康固定与 AIMD 对照")
    origin.add_argument("--experiment-b-aimd-240", action="store_true", help="仅运行一场健康 AIMD 240/s 上限复测")
    origin.add_argument("--experiment-b-long", action="store_true", help="按两种子正反序运行四场健康长窗")
    review = commands.add_parser("review-reference", help="只读复核已归档的参照失败")
    review.add_argument("directory", type=Path)
    for name in ("next", "freeze", "launch", "status", "stop", "collect", "retry-reference"):
        commands.add_parser(name)
    wait = commands.add_parser("wait", help="只读等待当前已启动的冻结作业退出")
    wait.add_argument("--timeout", default=WAIT_DEFAULT_SECONDS, type=int)
    replay = commands.add_parser("replay-freeze", help="冻结一场历史长稳态的 MySQL redo 容量对照")
    replay.add_argument("directory", type=Path)
    replay.add_argument("--archive-number", type=int, required=True)
    replay.add_argument("--redo-capacity-mib", type=int, required=True)
    for name in ("replay-launch", "replay-status", "replay-collect"):
        commands.add_parser(name)
    check = commands.add_parser("recount")
    check.add_argument("directory", type=Path)
    check.add_argument("--output", type=Path, required=True)
    shell = commands.add_parser("worker", help=argparse.SUPPRESS)
    shell.add_argument("operation", choices=("ensure", "status", "stop", "manifest", "execute", "wait"))
    shell.add_argument("descriptor", type=json.loads)
    shell.add_argument("--wait-seconds", type=float)
    args = parser.parse_args()
    if args.command == "worker" and args.operation == "execute":
        def interrupted(*_):
            raise KeyboardInterrupt()

        signal.signal(signal.SIGTERM, interrupted)
        return worker(args.operation, args.descriptor)
    if args.command == "worker":
        result = worker(args.operation, args.descriptor, args.wait_seconds)
    elif args.command == "recount":
        metrics = {}
        result = recount(args.directory, args.output, metrics=metrics)
        write(args.output / "recount-metrics.json", metrics)
    elif args.command == "review-reference":
        result = review_reference(args.directory)
    elif args.command.startswith("replay-"):
        result = local_replay(args)
    else:
        result = local(args)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
