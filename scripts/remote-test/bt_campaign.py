#!/usr/bin/env python3
"""在 thinkpad-server 串行编排十批实验。只有显式 launch 才能启动新的 WSL 作业。"""

import argparse
import collections
import contextlib
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts/eval"))
from bt_plan import BATCHES, DIRECTED, LEGACY_MATRIX, MATRIX, MATRIX_COUNTS, NAMES, PURCHASE_STRIDE, trial_config
from bt_archive import collect
from bt_job import digest

DEFAULT_STATE = Path.home() / ".local/state/bethere-campaign" / f"bt-{MATRIX}"
RUNNER = Path.home() / "voucherx-runner"
RETRY_SECONDS = 20


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def write(path, data):
    """同目录写全并原子发布，进程中断后继续使用完整的上一个或下一个检查点。"""
    tmp = path.with_suffix(".tmp-" + secrets.token_hex(4))
    with tmp.open("x") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read(path):
    return json.loads(path.read_text())


@contextlib.contextmanager
def locked(path, blocking=False):
    with path.open("a+") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            raise RuntimeError("同一协调器已持锁，请用 status 查询") from None
        yield


def plan(matrix=MATRIX):
    rows = []
    for index, (batch, count) in enumerate(zip(BATCHES, MATRIX_COUNTS[matrix]), 1):

        def append(kind, trial, case=None):
            rows.append(
                dict(
                    batch=batch,
                    trial=trial,
                    kind=kind,
                    case=case,
                    key=f"{batch}-{kind}-{trial:02d}" + ("-" + case if case else ""),
                )
            )

        append("prerun", 1)
        if batch == "bt-008":
            # 两种输入都以熔断启用、无故障的配置预跑。
            random_enabled = next(
                i for i in range(1, count + 1)
                if (t := trial_config(batch, i, matrix=matrix))["random"] and t["arm"] == "enabled"
            )
            append("prerun", random_enabled)
        for case in DIRECTED.get(index, ()):
            append("directed", 1, case)
        for trial in range(1, count + 1):
            append("formal", trial)
    return rows


def result_key(row):
    return f"{row['batch']}-{row['actualKind']}-{row['trial']:02d}" + (
        "-" + row["case"] if row.get("case") else ""
    )


class RemoteUnavailable(Exception):
    pass


def rpc(*args):
    commands = shlex.join(["python3", "-B", "scripts/remote-test/bt_campaign.py", "worker", *map(str, args)])
    cmd = [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "ConnectTimeout=6",
        "-o",
        "ServerAliveInterval=10",
        "-o",
        "ServerAliveCountMax=2",
        os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner"),
        "cd ~/voucherx-runner/src && " + commands,
    ]
    result = subprocess.run(
        cmd, text=True, capture_output=True, timeout=None if args[0] == "orphan-manifest" else 55
    )
    if result.returncode == 255:
        raise RemoteUnavailable(result.stderr.strip())
    if result.returncode:
        raise RuntimeError(result.stderr.strip()[-1000:] or "远端协调失败")
    return json.loads(result.stdout)


def revision(root):
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()


def clean_sources(root):
    # 编号结果索引会随回收增长，只校验启动本轮实验所用的源文件。
    exact = [
        "src",
        "mock-channel",
        "scripts",
        "docker",
        "pom.xml",
        "compose.yaml",
        "eval/013-admission-rate/scenario-6",
        "eval/otel-analysis",
    ]
    changes = subprocess.check_output(["git", "status", "--porcelain", "--", *exact], cwd=root, text=True)
    return not changes.strip()


def worker(args):
    if ROOT.resolve() != (RUNNER / "src").resolve() or not (RUNNER / ".source-replica").is_file():
        raise ValueError("worker 只在 WSL 源码副本内部运行")
    if args.operation == "revision":
        return dict(revision=revision(ROOT), clean=clean_sources(ROOT))
    if args.operation == "execute":
        # start-job 已经取得真实源码锁，这里重验版本，封住启动和同步之间的竞态。
        out = Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve()
        if out.parent != (RUNNER / "results").resolve() or not out.name.startswith(args.token + "-"):
            raise ValueError("作业上下文与幂等号不符")
        if revision(ROOT) != args.revision or not clean_sources(ROOT):
            raise ValueError("作业取锁后的源码与验收版本不符")
        write(
            out / "campaign-start.json",
            dict(token=args.token, started=now(), revision=args.revision, job=out.name),
        )
        cmd = [
            sys.executable,
            "-B",
            HERE / "bt_job.py",
            "--batch",
            args.batch,
            "--trial",
            str(args.trial),
            "--kind",
            args.kind,
        ]
        if args.case:
            cmd.extend(["--case", args.case])
        os.execv(sys.executable, cmd)
    if not re.fullmatch(r"btm-[0-9a-f]{12}-[0-9]{3}-a[0-9]+", args.token or ""):
        raise ValueError("无效作业幂等号")
    results = RUNNER / "results"
    meta = dict(token=args.token)

    def existing():
        choices = list(results.glob(args.token + "-*"))
        if len(choices) > 1:
            raise RuntimeError("一个幂等号对应多个远端作业，须核对原件")
        return choices[0] if choices else None

    if args.operation == "ensure":
        if not re.fullmatch(r"[0-9a-f]{40}", args.revision or "") or args.batch not in BATCHES:
            raise ValueError("缺少合法的已验收版本或批次")
        if args.case and args.case not in DIRECTED.get(BATCHES.index(args.batch) + 1, ()):
            raise ValueError("定向名称与批次不符")
        lock = RUNNER / "state/.bt-campaign-launch.lock"
        with locked(lock, True):
            folder = existing()
            if not folder:
                if revision(ROOT) != args.revision or not clean_sources(ROOT):
                    raise ValueError("WSL 源未处于验收版本，尚未启动")
                cmd = [
                    str(HERE / "start-job.sh"),
                    args.token,
                    "scripts/remote-test/with-clock-sync-paused.sh",
                    "python3",
                    "-B",
                    "scripts/remote-test/bt_campaign.py",
                    "worker",
                    "execute",
                    "--token",
                    args.token,
                    "--revision",
                    args.revision,
                    "--batch",
                    args.batch,
                    "--trial",
                    str(args.trial),
                    "--kind",
                    args.kind,
                ]
                if args.case:
                    cmd.extend(["--case", args.case])
                job = subprocess.check_output(cmd, cwd=ROOT, text=True).strip()
                folder = existing()
                if not folder or folder.name != job:
                    raise RuntimeError("启动结果与幂等号不符")
            marker = folder / "campaign-origin.json"
            desired = dict(
                meta,
                job=folder.name,
                batch=args.batch,
                trial=args.trial,
                kind=args.kind,
                case=args.case,
                revision=args.revision,
            )
            if not marker.exists():
                write(marker, desired)
            if read(marker) != desired:
                raise ValueError("已启动作业的版本或配置不同")
    folder = existing()
    if not folder:
        return dict(meta, status="missing")
    job = folder.name
    started = folder / "campaign-start.json"
    if started.is_file() and (folder / "boot.id").is_file() and (folder / "selection.json").is_file():
        meta["startedAt"] = read(started)["started"]
    for runtime in folder.glob("*/runtime.json"):
        try:
            meta["project"] = read(runtime).get("project")
        except (OSError, ValueError):
            pass
    ended = folder / "exit.status"
    if ended.is_file():
        return dict(meta, status="ended", exit=int(ended.read_text()), job=job)
    if subprocess.run(["tmux", "has-session", "-t", "=" + job], capture_output=True).returncode == 0:
        return dict(meta, status="running", job=job)
    if time.time() - folder.stat().st_mtime < 15:
        return dict(meta, status="starting", job=job)
    if args.operation == "orphan-manifest":
        return dict(meta, status="orphaned", job=job, sha256=orphan_manifest(folder))
    return dict(meta, status="orphaned", job=job)


def read_state(path):
    if (path / "campaign.json").exists():
        return read(path / "campaign.json")
    return dict(
        schema=1,
        matrixSize=MATRIX,
        purchaseStride=PURCHASE_STRIDE,
        campaign=secrets.token_hex(6),
        created=now(),
        cursor=0,
        attempts=[],
        blocked=None,
        completed=None,
    )


def archive_path(row):
    batch = row["batch"]
    return (
        ROOT
        / "eval"
        / (batch + "-" + NAMES[BATCHES.index(batch)])
        / "raw"
        / f"{batch}-{row['archiveNumber']}"
    )


def next_archive(row):
    path = archive_path(dict(row, archiveNumber=1)).parent
    used = [
        int(p.name.rsplit("-", 1)[1])
        for p in path.glob(row["batch"] + "-[0-9]*")
        if re.fullmatch(row["batch"] + r"-[0-9]+", p.name)
    ]
    return max(used, default=0) + 1


def register_failure(root, row, detail):
    root["blocked"] = dict(time=now(), key=row["key"], job=row.get("job"), reason=detail)
    row["status"] = "blocked"


def decision(dest, row):
    code = int((dest / "exit.status").read_text().strip())
    single = dest / result_key(row)
    if code or not (single / "report.json").is_file():
        return dict(execution=code, reason="执行或采集失败，检查 task.log 与 execution-errors.json")
    report = read(single / "report.json")
    assessment = {}
    for goal in ("measurement", "business"):
        verdict = report[goal]
        assessment[goal] = dict(passed=verdict["pass"], issues=verdict["issues"][:12])
    assessment["performance"] = report["performance"]["verdict"]
    return assessment


def ensure_index(dest, row):
    """在回收与更新目录索引之间中断，也能恢复已存在的原件。"""
    series = dest.parents[1]
    index = series / "README.md"
    title = series.name
    if not index.is_file():
        index.write_text(f"# {title} 票务实验记录\n\n逐场编号、实际退出状态及原始证据保存在 raw 下。\n")
    if row["job"] not in index.read_text():
        item = "selection.json" if (dest / "selection.json").is_file() else "campaign-origin.json"
        with index.open("a") as stream:
            stream.write(
                f"\n- [{dest.name}](raw/{dest.name}/{item})　{row['actualKind']}，WSL 作业 `{row['job']}`。\n"
            )
    root_index = ROOT / "eval/README.md"
    if f"({title}/README.md)" not in root_index.read_text():
        with root_index.open("a") as stream:
            stream.write(f"\n- [{title}]({title}/README.md) 票务试次与原始证据。\n")


def collect_once(row):
    dest = collect(row["job"], row["archiveNumber"])
    if dest != archive_path(row) or read(dest / "campaign-origin.json")["token"] != row["token"]:
        raise ValueError("回收原件与计划的子批次或任务号不符")
    return dest


def orphan_manifest(folder, local=False):
    files = {}
    for path in sorted(folder.rglob("*")):
        if path.is_symlink():
            raise ValueError("部分原件包含符号链接")
        if path.is_file() and not (local and path == folder / "partial-receipt.json"):
            files[str(path.relative_to(folder))] = digest(path)
    if "campaign-origin.json" not in files or "exit.status" in files:
        raise ValueError("部分原件缺少来源或作业已经退出")
    return files


def archive_orphan(row):
    """WSL 重启打断 tmux 时保留已有字节，不补造缺失的 exit.status。"""
    dest = archive_path(row)
    dest.parent.mkdir(parents=True, exist_ok=True)
    remote_receipt = rpc("orphan-manifest", "--token", row["token"])
    if remote_receipt.get("status") != "orphaned" or remote_receipt.get("job") != row["job"]:
        raise ValueError("远端作业状态已变化")
    expected = remote_receipt["sha256"]
    if not dest.exists():
        with TemporaryDirectory(dir=dest.parent) as tmp:
            stage = Path(tmp) / "job"
            stage.mkdir()
            remote = os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner")
            subprocess.run(
                [
                    "rsync",
                    "-a",
                    "--safe-links",
                    "-e",
                    "ssh -o BatchMode=yes -o StrictHostKeyChecking=yes",
                    remote + ":voucherx-runner/results/" + row["job"] + "/",
                    str(stage) + "/",
                ],
                check=True,
            )
            if read(stage / "campaign-origin.json")["token"] != row["token"]:
                raise ValueError("部分原件与任务不符")
            if orphan_manifest(stage) != expected:
                raise ValueError("部分原件与源端 SHA-256 清单不同")
            write(stage / "partial-receipt.json", remote_receipt)
            stage.rename(dest)
    if orphan_manifest(dest, local=True) != expected or read(dest / "partial-receipt.json") != remote_receipt:
        raise ValueError("已回收的部分原件与源端不同")
    if read(dest / "campaign-origin.json")["token"] != row["token"]:
        raise ValueError("归档编号占用")
    ensure_index(dest, row)
    return str(dest)


def count_status(s):
    matrix = s.get("matrixSize", LEGACY_MATRIX)
    return dict(
        campaign=s["campaign"],
        created=s["created"],
        completed=s["completed"],
        blocked=s["blocked"],
        cursor=s["cursor"],
        matrixSize=matrix,
        counts=dict(collections.Counter(r["kind"] for r in plan(matrix)[: s["cursor"]])),
        current=s["attempts"][-1] if s["attempts"] else None,
    )


def plan_document(steps):
    return dict(counts=dict(collections.Counter(r["kind"] for r in steps)), steps=steps)


def require_current(state):
    if state.get("matrixSize", LEGACY_MATRIX) != MATRIX:
        raise ValueError("此检查点属于旧矩阵；先在暂停处执行 replan，或使用新的状态目录")
    if state.get("purchaseStride", 1) != PURCHASE_STRIDE and state["attempts"]:
        raise ValueError("检查点购票负载与当前计划不同，请使用新的状态目录")


def replan(path):
    """缩编已暂停的旧检查点，仅继承新计划中参数相同、连续完成的前缀。"""
    old = read(path / "campaign.json")
    if old.get("matrixSize") == MATRIX:
        return count_status(old)
    if old.get("matrixSize", LEGACY_MATRIX) != LEGACY_MATRIX or not old["blocked"] or old["completed"]:
        raise ValueError("replan 需要尚未完成且已暂停的旧矩阵")
    steps = plan()
    by_key = {r["key"]: i for i, r in enumerate(steps)}
    last = old["attempts"][-1]
    if last["key"] not in by_key or not (last.get("archive") or last.get("partialArchive")):
        raise ValueError("当前阻塞场须保留在新计划中并先完成原件回收")
    attempts = []
    for row in old["attempts"]:
        if row["key"] not in by_key:
            continue
        args = row["batch"], row["trial"], row["actualKind"], row["case"]
        expected = trial_config(*args)
        if trial_config(*args, matrix=LEGACY_MATRIX) != expected:
            raise ValueError("旧检查点已执行不同负载的同号场，请使用新的状态目录")
        if row["status"] == "archived" and read(Path(row["archive"]) / "selection.json") != [expected]:
            raise ValueError(f"归档选择与新计划不符 {row['key']}，请使用新的状态目录")
        attempts.append(dict(row, index=by_key[row["key"]]))
    cursor = by_key[last["key"]]
    if sorted(r["index"] for r in attempts if r["status"] == "archived") != list(range(cursor)):
        raise ValueError("可继承的归档不构成完整前缀，请使用新的状态目录")
    backup = path / "campaign-80.json"
    if backup.exists() and read(backup) != old:
        raise ValueError("旧矩阵检查点备份已被占用")
    if not backup.exists():
        write(backup, old)
    state = dict(old, matrixSize=MATRIX, purchaseStride=PURCHASE_STRIDE, cursor=cursor, attempts=attempts,
                 previousCheckpoint=backup.name, tokenNamespace=secrets.token_hex(6))
    write(path / "plan.json", plan_document(steps))
    write(path / "campaign.json", state)
    return count_status(state)


def rewind_comparison(steps, state, new_revision):
    """修复导致版本变化时，当前正式对／三档从首侧重新取证，保留旧编号。"""
    last = state["attempts"][-1]
    if last["kind"] != "formal":
        return
    batch = last["batch"]
    group = trial_config(batch, last["trial"])["group"]
    first = next(
        i
        for i, step in enumerate(steps)
        if step["batch"] == batch
        and step["kind"] == "formal"
        and trial_config(batch, step["trial"])["group"] == group
    )
    for index in range(first, state["cursor"]):
        accepted = next(
            (r for r in reversed(state["attempts"]) if r["index"] == index and r["status"] == "archived"),
            None,
        )
        if accepted is not None and accepted["revision"] != new_revision:
            for prior in state["attempts"]:
                if first <= prior["index"] < state["cursor"] and prior["status"] == "archived":
                    prior["status"] = "superseded"
                    prior["superseded"] = dict(
                        time=now(), revision=new_revision, reason="新版本须复测相同比较组"
                    )
            state["cursor"] = first
            return


def launch(args):
    path = args.state
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    due = dt.datetime.fromisoformat(args.not_before) if args.not_before else dt.datetime.now(dt.timezone.utc)
    if due.tzinfo is None:
        raise ValueError("--not-before 需要显式时区")
    with locked(path / "coordinator.lock"):
        s = read_state(path)
        require_current(s)
        s["purchaseStride"] = PURCHASE_STRIDE
        checkpoint = lambda: write(path / "campaign.json", s)
        if "notBefore" not in s:
            s["notBefore"] = due.isoformat()
        due = dt.datetime.fromisoformat(s["notBefore"])
        checkpoint()
        steps = plan()
        while s["cursor"] < len(steps):
            if s["blocked"]:
                print(json.dumps(s["blocked"], ensure_ascii=False), flush=True)
                return 2
            ready_file = path / "facility-ready.json"
            if not ready_file.is_file() or dt.datetime.now(dt.timezone.utc) < due:
                time.sleep(
                    min(RETRY_SECONDS, max(1, (due - dt.datetime.now(dt.timezone.utc)).total_seconds()))
                    if ready_file.is_file()
                    else RETRY_SECONDS
                )
                continue
            ready = read(ready_file)
            if ready.get("matrixSize") != MATRIX:
                raise ValueError("请用 ready 登记新矩阵的已验收版本")
            if (
                s["attempts"]
                and s["attempts"][-1]["index"] == s["cursor"]
                and s["attempts"][-1]["status"] != "retry-approved"
            ):
                row = s["attempts"][-1]
            else:
                index = s["cursor"]
                step = steps[index]
                attempt = 1 + sum(a["index"] == index for a in s["attempts"])
                row = dict(
                    step,
                    index=index,
                    attempt=attempt,
                    token=f"btm-{s.get('tokenNamespace', s['campaign'])}-{index:03d}-a{attempt}",
                    actualKind="rerun" if attempt > 1 and step["kind"] == "formal" else step["kind"],
                    status="planned",
                    revision=ready["revision"],
                    created=now(),
                )
                s["attempts"].append(row)
                checkpoint()
            try:
                opts = [
                    "--token",
                    row["token"],
                    "--batch",
                    row["batch"],
                    "--trial",
                    row["trial"],
                    "--kind",
                    row["actualKind"],
                    "--revision",
                    row["revision"],
                ]
                if row["case"]:
                    opts.extend(["--case", row["case"]])
                resp = rpc("status", "--token", row["token"]) if row.get("job") else rpc("ensure", *opts)
                if resp["status"] in ("running", "ended", "starting", "orphaned"):
                    if row.get("job", resp["job"]) != resp["job"]:
                        raise ValueError("远端任务号改变")
                    row["job"] = resp["job"]
                if resp["status"] in ("running", "ended"):
                    if not row.get("started"):
                        row.update(started=now(), status="running")
                        checkpoint()
                        print("started", row["key"], row["job"], flush=True)
                    if resp.get("project"):
                        row["project"] = resp["project"]
                    if (
                        resp.get("startedAt")
                        and resp.get("exit") != 75
                        and not (path / "first-start.json").exists()
                    ):
                        write(
                            path / "first-start.json",
                            dict(time=resp["startedAt"], job=row["job"], token=row["token"], key=row["key"]),
                        )
                if resp["status"] == "ended":
                    if not row.get("archiveNumber"):
                        row["archiveNumber"] = next_archive(row)
                        checkpoint()
                    dest = collect_once(row)
                    result = decision(dest, row)
                    row.update(archive=str(dest), result=result, ended=now())
                    if result.get("reason") or not all(
                        result[g]["passed"] for g in ("measurement", "business")
                    ):
                        register_failure(s, row, result)
                    else:
                        row["status"] = "archived"
                        s["cursor"] += 1
                    checkpoint()
                    print("archived", row["job"], row["status"], flush=True)
                    continue
                if resp["status"] in ("missing", "orphaned"):
                    if resp["status"] == "orphaned":
                        if not row.get("archiveNumber"):
                            row["archiveNumber"] = next_archive(row)
                            checkpoint()
                        row["partialArchive"] = archive_orphan(row)
                    raise RuntimeError("WSL 作业已中断或结果目录不见")
                checkpoint()
                time.sleep(RETRY_SECONDS)
            except (RemoteUnavailable, subprocess.TimeoutExpired, ConnectionError) as error:
                print("等待 WSL 重连", error, flush=True)
                time.sleep(RETRY_SECONDS)
            except subprocess.CalledProcessError as error:
                if error.returncode in (10, 12, 30, 35, 255):
                    print("等待原件回收连接恢复", error, flush=True)
                    time.sleep(RETRY_SECONDS)
                    continue
                register_failure(s, row, str(error))
                checkpoint()
            except Exception as error:
                register_failure(s, row, str(error))
                checkpoint()
        s["completed"] = s["completed"] or now()
        checkpoint()
        write(
            path / "all-collected.json",
            dict(time=s["completed"], counts=count_status(s)["counts"], attempts=len(s["attempts"])),
        )
        return 0


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "action", nargs="?", default="plan", choices=["plan", "status", "ready", "launch", "retry", "replan", "worker"]
    )
    p.add_argument(
        "operation", nargs="?", choices=("revision", "execute", "ensure", "status", "orphan-manifest")
    )
    p.add_argument("--state", type=Path, default=DEFAULT_STATE)
    p.add_argument("--not-before")
    p.add_argument("--reason")
    p.add_argument("--revision")
    p.add_argument("--token")
    p.add_argument("--batch", choices=BATCHES)
    p.add_argument("--trial", type=int)
    p.add_argument("--kind", choices=("formal", "rerun", "directed", "prerun", "smoke"))
    p.add_argument("--case")
    args = p.parse_args()
    if args.action == "worker":
        print(json.dumps(worker(args), ensure_ascii=False))
    elif args.action == "plan":
        rows = plan()
        print(json.dumps(plan_document(rows), indent=2))
    elif args.action == "status":
        print(
            json.dumps(
                count_status(read_state(args.state))
                if (args.state / "campaign.json").exists()
                else {"status": "not-started"},
                ensure_ascii=False,
                indent=2,
            )
        )
    elif args.action == "replan":
        with locked(args.state / "coordinator.lock"):
            print(json.dumps(replan(args.state), ensure_ascii=False, indent=2))
    elif args.action == "launch":
        return launch(args)
    else:
        args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
        if args.action == "ready":
            require_current(read_state(args.state))
            head = revision(ROOT)
            if not clean_sources(ROOT) or rpc("revision") != {"revision": head, "clean": True}:
                raise ValueError("本机与 WSL 设施源码未同时处在已提交的同一版本")
            if not args.reason:
                p.error("ready --reason 须说明设施验收依据")
            ready_path = args.state / "facility-ready.json"
            if ready_path.exists() and read(ready_path)["revision"] != head:
                # 初始 ready 可唤醒到点等待的协调器。正在执行时不在配对中途替换版本。
                with locked(args.state / "coordinator.lock"):
                    state = read_state(args.state)
                    if state["attempts"] and not state["blocked"]:
                        raise ValueError("仅在已暂停的诊断检查点更换设施版本")
                    write(ready_path, dict(time=now(), revision=head, matrixSize=MATRIX, reason=args.reason))
            else:
                write(ready_path, dict(time=now(), revision=head, matrixSize=MATRIX, reason=args.reason))
            return
        if not args.reason:
            p.error("retry --reason 须说明诊断和补跑依据")
        with locked(args.state / "coordinator.lock"):
            s = read_state(args.state)
            require_current(s)
            if not s["blocked"]:
                raise ValueError("当前没有待诊断的失败或无效场")
            last = s["attempts"][-1]
            if last.get("job") and not (last.get("archive") or last.get("partialArchive")):
                # 原任务可能仍活着或只是回收失败，恢复原编号直到收齐证据。
                last["status"] = "planned"
            else:
                last["status"] = "retry-approved"
                ready = read(args.state / "facility-ready.json")
                if ready.get("matrixSize") != MATRIX:
                    raise ValueError("请用 ready 登记新矩阵的已验收版本")
                new_head = ready["revision"]
                rewind_comparison(plan(), s, new_head)
            last.setdefault("diagnosis", []).append(
                dict(reason=args.reason, time=now(), previous=s["blocked"])
            )
            s["blocked"] = None
            write(args.state / "campaign.json", s)


if __name__ == "__main__":
    sys.exit(main())
