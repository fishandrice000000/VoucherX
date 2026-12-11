#!/usr/bin/env python3
"""按任务选择收回完整原件，检查 SHA-256 后重建每场与配对报告。"""

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts/eval"))
from bt_plan import BATCHES, NAMES
from bt_job import digest

RECEIPT = "archive-receipt.json"
SSH_OPTIONS = ("-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes")


def job_name(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]+", value):
        raise ValueError("无效作业名")
    return value


def remote(*cmd, timeout=None):
    keepalive = ["-o", "ConnectTimeout=5", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3"]
    return subprocess.check_output(
        ["ssh", *SSH_OPTIONS, *keepalive, "--", os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner"), *cmd],
        text=True, timeout=timeout,
    )


@contextmanager
def measure(metrics, key):
    """记录本机实际起止时刻及独立的单调耗时。"""
    if metrics is None:
        yield
        return
    started = time.time_ns()
    clock = time.monotonic_ns()
    try:
        yield
    finally:
        metrics[key] = dict(startedAtNs=started, endedAtNs=time.time_ns(), durationNs=time.monotonic_ns() - clock)


def regular_file(info, path):
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError(f"原件含链接或特殊文件 {path}")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


class FileHashes:
    """仅在一次回收或复算内，复用同一个未变化的已读 inode 的摘要。"""

    def __init__(self):
        self.digests = {}

    def digest(self, path):
        signature = regular_file(path.lstat(), path)
        if signature not in self.digests:
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
                if regular_file(os.fstat(stream.fileno()), path) != signature:
                    raise ValueError(f"校验前文件已变化 {path}")
                value = hashlib.file_digest(stream, "sha256").hexdigest()
                if (regular_file(os.fstat(stream.fileno()), path) != signature
                        or regular_file(path.lstat(), path) != signature):
                    raise ValueError(f"校验期间文件已变化 {path}")
            self.digests[signature] = value
        return self.digests[signature]


def raw_files(folder):
    """按原件相对路径索引普通文件，拒绝穿越目录或文件链接。"""
    if folder != folder.resolve() or not stat.S_ISDIR(folder.lstat().st_mode):
        raise ValueError(f"无效或存在链接的原件目录 {folder}")

    def inaccessible(error):
        raise error

    files = {}
    for root, directories, names in os.walk(folder, onerror=inaccessible):
        for name in directories + names:
            path = Path(root) / name
            info = path.lstat()
            if not stat.S_ISDIR(info.st_mode):
                regular_file(info, path)
                files[path.relative_to(folder).as_posix()] = path
    return files


def verify_hashes(files, manifest, hashes):
    if not isinstance(manifest, dict):
        raise ValueError("原件 SHA-256 清单格式错误")
    for name, expected in manifest.items():
        path = files.get(name)
        if path is None or hashes.digest(path) != expected:
            raise ValueError(f"回收文件摘要不符 {name}")


def verify_files(folder, *, hashes=None, files=None, allow_unsealed=False):
    files = raw_files(folder.absolute()) if files is None else files
    try:
        manifest = json.loads(files["sha256.json"].read_text())
    except (UnicodeError, json.JSONDecodeError):
        if not allow_unsealed:
            raise
        return 0
    if allow_unsealed and not isinstance(manifest, dict):
        return 0
    verify_hashes(files, manifest, hashes if hashes is not None else FileHashes())
    return len(manifest)


def transfer_manifest(job):
    """在已退出的 WSL 作业目录生成文件清单，通过 SSH 的标准输出交给本机。"""
    script = r"""
import hashlib, json, os, stat, sys
from pathlib import Path
d = Path.home() / "voucherx-runner/results" / sys.argv[1]
if d.resolve() != d or not d.is_dir() or not (d / "exit.status").is_file():
    sys.exit("作业还没有实际退出码")
def signature(info):
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        sys.exit("实验原件包含链接或特殊文件")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
files = {}
for p in sorted(d.rglob("*")):
    info = p.lstat()
    if stat.S_ISDIR(info.st_mode):
        continue
    name = p.relative_to(d).as_posix()
    if name == "archive-receipt.json":
        sys.exit("源作业含本机回收保留文件名")
    initial = signature(info)
    with os.fdopen(os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        if signature(os.fstat(f.fileno())) != initial:
            sys.exit("生成清单前原件已变化")
        files[name] = hashlib.file_digest(f, "sha256").hexdigest()
        if signature(os.fstat(f.fileno())) != initial or signature(p.lstat()) != initial:
            sys.exit("生成清单时原件已变化")
print(json.dumps(files))
"""
    return json.loads(remote(shlex.join(["python3", "-c", script, job_name(job)])))


def verify_transfer(folder, manifest, job, *, hashes=None, exit_required=True, allow_receipt=True):
    """核对作业日志、退出码、逐场原件及目录完整性，返回小型传输回执。"""
    if not isinstance(manifest, dict):
        raise ValueError("源作业的 SHA-256 清单格式错误")
    files = raw_files(folder.absolute())
    if files.pop(RECEIPT, None) is not None and not allow_receipt:
        raise ValueError("源作业含本机回收保留文件名")
    ended = "exit.status" in files
    if (set(files) != set(manifest) or ended != exit_required
            or (exit_required and "task.log" not in files)):
        raise ValueError("回收文件清单与源作业不一致")
    hashes = hashes if hashes is not None else FileHashes()
    verify_hashes(files, manifest, hashes)
    for name in sorted(files):
        if name.count("/") == 1 and name.endswith("/sha256.json"):
            prefix = name.rsplit("/", 1)[0] + "/"
            round_files = {path[len(prefix):]: file for path, file in files.items() if path.startswith(prefix)}
            verify_files(files[name].parent, hashes=hashes, files=round_files, allow_unsealed=not exit_required)
    exit_status = int(files["exit.status"].read_text()) if ended else None
    if ended and not 0 <= exit_status <= 255:
        raise ValueError("作业的实际退出码无效")
    return {
        "job": job,
        "exit": exit_status,
        "files": len(manifest),
        "sha256": manifest,
    }


def transfer_files(job, stage, metrics):
    """用协商的无损压缩在 SSH 上传输，记录 rsync 进程的字节计数。"""
    path = f"voucherx-runner/results/{job_name(job)}"
    host = os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner")
    env = dict(os.environ, LC_ALL="C", RSYNC_COMPRESS_LIST="zstd lz4 zlibx zlib")
    with measure(metrics, "transfer"):
        proc = subprocess.run(
            ["rsync", "-az", "--safe-links", "--stats", "--debug=NSTR", "-e", shlex.join(("ssh", *SSH_OPTIONS)),
             "--", f"{host}:{path}/", str(stage)],
            check=True, stdout=subprocess.PIPE, text=True, env=env,
        )
    stats = {}
    labels = {"Total file size": "sourceBytes", "Total transferred file size": "payloadBytes",
              "Total bytes received": "receivedBytes", "Total bytes sent": "sentBytes"}
    for line in proc.stdout.splitlines():
        label, _, value = line.partition(": ")
        if label in labels:
            count = re.fullmatch(r"([0-9,]+)(?: bytes)?", value)
            if count:
                stats[labels[label]] = int(count[1].replace(",", ""))
        elif label in ("Client compress", "Client negotiated compress"):
            stats["compression"] = value
    metrics["transfer"].update(stats)


def persist_transfer_metrics(dest, metrics):
    """保留首次回收计量，持久化路径位于作业原件目录之外。"""
    if "transfer" not in metrics:
        return
    directory = dest.parent / ".collection-metrics"
    if directory.is_symlink():
        raise ValueError("回收计量目录含链接")
    directory.mkdir(exist_ok=True)
    path = directory / (dest.name + ".json")
    if not path.exists():
        with tempfile.TemporaryDirectory(dir=directory) as tmp:
            staged = Path(tmp) / "metrics.json"
            staged.write_text(json.dumps(metrics, indent=2) + "\n")
            staged.rename(path)


def collect(job, number):
    job = job_name(job)
    path = f"voucherx-runner/results/{job}"
    metrics = {}
    with measure(metrics, "sourceManifest"):
        manifest = transfer_manifest(job)
    selection_file = "selection.json" if "selection.json" in manifest else "campaign-origin.json"
    if selection_file not in manifest:
        raise ValueError("作业缺少批次与来源回执")
    origin = json.loads(remote("cat", path + "/" + selection_file))
    selection = origin if selection_file == "selection.json" else [origin]
    groups = {(t["batch"], t["kind"]) for t in selection}
    if len(groups) != 1:
        raise ValueError("作业缺少唯一批次和类型")
    batch, kind = groups.pop()
    prefix = batch + "-" + NAMES[BATCHES.index(batch)]
    numbered = kind != "smoke" and number is not None
    if numbered and number < 1:
        raise ValueError("子批次号必须为正")
    parent = ROOT / "eval" / prefix / "raw" if numbered else ROOT / "tmp/bt-receipts"
    dest = parent / (batch + "-" + str(number) if numbered else job)
    parent.mkdir(exist_ok=True, parents=True)
    if dest != dest.resolve():
        raise ValueError(f"归档路径含链接 {dest}")

    def verified(folder, allow_receipt):
        with measure(metrics, "verifyArchive"):
            receipt = verify_transfer(folder, manifest, job, allow_receipt=allow_receipt)
            if json.loads((folder / selection_file).read_text()) != origin:
                raise ValueError("已回收批次与任务来源不符")
            return receipt

    if dest.exists():
        metrics["archiveReused"] = True
        receipt = verified(dest, allow_receipt=True)
    else:
        metrics["archiveReused"] = False
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            stage = Path(tmp) / "job"
            transfer_files(job, stage, metrics)
            receipt = verified(stage, allow_receipt=False)
            (stage / RECEIPT).write_text(json.dumps(receipt, indent=2) + "\n")
            stage.rename(dest)
    if not (dest / RECEIPT).exists():
        (dest / RECEIPT).write_text(json.dumps(receipt, indent=2) + "\n")
    elif json.loads((dest / RECEIPT).read_text()) != receipt:
        raise ValueError(f"本机回执与源作业不一致 {dest}")
    persist_transfer_metrics(dest, metrics)
    if numbered:
        series = ROOT / "eval" / prefix
        readme = series / "README.md"
        if not readme.exists():
            readme.write_text(
                f"# {prefix} 票务实验记录\n\n运行配置、版本及原始证据按子批次保存。"
                "按[票务实验说明](../../scripts/eval/bethere-experiments.md)离线复算。\n"
            )
        if job not in readme.read_text():
            with readme.open("a") as f:
                f.write(
                    f"\n- [{dest.name}](raw/{dest.name}/archive-receipt.json)　{kind}，WSL 作业 `{job}`。\n"
                )
        index = ROOT / "eval/README.md"
        if f"({prefix}/README.md)" not in index.read_text():
            with index.open("a") as f:
                f.write(f"\n- [{prefix}]({prefix}/README.md) 票务试次与原始证据。\n")
    print(f"{receipt['files']} files", dest)
    return dest


def rebuild(folder, out):
    folder = folder.absolute()
    if out.resolve().is_relative_to(folder):
        raise ValueError("复算目录须与原件分开")
    hashes = FileHashes()
    metrics = {}
    # 包括构建、获取锁或首次部署失败，尚未产生 trial.json 的已结束作业。
    files = raw_files(folder)
    rounds = {p.parent for p in files.values() if p.name == "trial.json" and (p.parent / "exit.status").is_file()}
    receipts = {}
    with measure(metrics, "verifyArchive"):
        for receipt_path in (p for p in files.values() if p.name == RECEIPT):
            job = receipt_path.parent
            receipt = json.loads(receipt_path.read_text())
            if verify_transfer(job, receipt["sha256"], receipt["job"], hashes=hashes) != receipt:
                raise ValueError(f"本机回执与原件不一致 {job}")
            receipts[receipt_path] = receipt
            if not any(r.parent == job for r in rounds):
                rounds.add(job)
        standalone = {raw for raw in rounds if (raw / "sha256.json").exists() and raw.parent / RECEIPT not in receipts}
        for raw in standalone:
            verify_files(raw, hashes=hashes)
    if not rounds:
        raise ValueError("未找到已回收的试次或已结束的作业")
    out.mkdir(parents=True, exist_ok=False)
    cmd = [sys.executable, "-B", str(ROOT / "scripts/eval/bt_score.py")]
    results = []
    with measure(metrics, "recount"):
        for i, raw in enumerate(sorted(rounds), 1):
            report = out / f"{i:03}-{raw.name}.json"
            if not (raw / "client/run.json").is_file():
                report.write_text(
                    json.dumps(
                        {
                            "source": str(raw),
                            "measurement": {"pass": False, "issues": [{"issue": "missing-trial-clock"}]},
                            "business": {"pass": None, "issues": []},
                            "performance": {"verdict": "not-applicable", "checks": {}},
                            "exit": int((raw / "exit.status").read_text()),
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )
                continue
            subprocess.run([*cmd, "round", str(raw), "--output", str(report)], check=True)
            results.append(report)
        if results:
            subprocess.run([*cmd, "compare", *results, "--output", out / "comparison.json"], check=True)
    with measure(metrics, "verifyAfterRecount"):
        for path, receipt in receipts.items():
            actual = verify_transfer(path.parent, receipt["sha256"], receipt["job"], hashes=hashes)
            if actual != receipt or json.loads(path.read_text()) != receipt:
                raise ValueError(f"复算期间归档回执已变化 {path}")
        for raw in standalone:
            verify_files(raw, hashes=hashes)
    (out / "recount-metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    print(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    c = modes.add_parser("collect")
    c.add_argument("job", type=job_name)
    c.add_argument("--sub-batch", type=int)
    s = modes.add_parser("status")
    s.add_argument("job", type=job_name)
    r = modes.add_parser("rebuild")
    r.add_argument("folder", type=Path)
    r.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "collect":
        collect(args.job, args.sub_batch)
    elif args.action == "rebuild":
        rebuild(args.folder, args.output)
    else:
        base = f"voucherx-runner/results/{args.job}"
        print(
            remote(
                "bash",
                "-c",
                f"'set -e; cd {base}; tail -15 task.log; if test -f exit.status; then cat exit.status; else tmux has-session -t ={args.job} && echo running; fi'",
            ),
            end="",
        )


if __name__ == "__main__":
    main()
