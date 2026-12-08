#!/usr/bin/env python3
"""按任务选择收回完整原件，检查 SHA-256 后重建每场与配对报告。"""

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts/eval"))
from bt_plan import BATCHES, NAMES
from bt_job import digest


def job_name(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]+", value):
        raise ValueError("无效作业名")
    return value


def remote(*cmd):
    return subprocess.check_output(
        [
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=yes",
            os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner"),
            *cmd,
        ],
        text=True,
    )


def verify_files(folder):
    raw = folder.resolve()
    manifest = json.loads((raw / "sha256.json").read_text())
    for name, expected in manifest.items():
        path = raw / name
        if path.is_symlink() or not path.resolve().is_relative_to(raw) or digest(path) != expected:
            raise ValueError(f"回收文件摘要不符 {name}")
    return len(manifest)


def transfer_manifest(job):
    """在已退出的 WSL 作业目录生成文件清单，通过 SSH 的标准输出交给本机。"""
    script = r"""
import hashlib, json, sys
from pathlib import Path
d = Path.home() / "voucherx-runner/results" / sys.argv[1]
if not (d / "exit.status").is_file():
    sys.exit("作业还没有实际退出码")
def digest(p):
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()
files = {}
for p in sorted(d.rglob("*")):
    if p.is_symlink():
        sys.exit("实验原件包含符号链接")
    if p.is_file():
        files[str(p.relative_to(d))] = digest(p)
print(json.dumps(files))
"""
    return json.loads(remote(shlex.join(["python3", "-c", script, job])))


def verify_transfer(folder, manifest, job):
    """核对作业日志、退出码、逐场原件及目录完整性，返回小型传输回执。"""
    received = {str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file()}
    received.discard("archive-receipt.json")
    if not {"exit.status", "task.log"} <= received or received != set(manifest):
        raise ValueError("回收文件清单与源作业不一致")
    for name, expected in manifest.items():
        p = folder / name
        if p.is_symlink() or not p.resolve().is_relative_to(folder.resolve()) or digest(p) != expected:
            raise ValueError(f"回收文件摘要不符 {name}")
    for m in sorted(folder.glob("*/sha256.json")):
        verify_files(m.parent)
    return {
        "job": job,
        "exit": int((folder / "exit.status").read_text()),
        "files": len(manifest),
        "sha256": manifest,
    }


def collect(job, number):
    job = job_name(job)
    path = f"voucherx-runner/results/{job}"
    manifest = transfer_manifest(job)
    if "selection.json" in manifest:
        selection = json.loads(remote("cat", path + "/selection.json"))
    elif "campaign-origin.json" in manifest:
        selection = [json.loads(remote("cat", path + "/campaign-origin.json"))]
    else:
        raise ValueError("作业缺少批次与来源回执")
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
    if dest.exists():
        receipt = verify_transfer(dest, manifest, job)
    else:
        # collect.sh 的同一 rsync 传输方式，先在同一文件系统验证全部字节再原子公布。
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            stage = Path(tmp) / "job"
            subprocess.run(
                [
                    "rsync",
                    "-a",
                    "--safe-links",
                    "-e",
                    "ssh -o BatchMode=yes -o StrictHostKeyChecking=yes",
                    os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner") + ":" + path + "/",
                    str(stage),
                ],
                check=True,
            )
            receipt = verify_transfer(stage, manifest, job)
            (stage / "archive-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
            stage.rename(dest)
    if not (dest / "archive-receipt.json").exists():
        (dest / "archive-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    elif json.loads((dest / "archive-receipt.json").read_text()) != receipt:
        raise ValueError(f"本机回执与源作业不一致 {dest}")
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
    folder = folder.resolve(strict=True)
    # 包括构建、获取锁或首次部署失败，尚未产生 trial.json 的已结束作业。
    rounds = {p.parent for p in folder.rglob("trial.json") if (p.parent / "exit.status").is_file()}
    for receipt_path in folder.rglob("archive-receipt.json"):
        job = receipt_path.parent
        receipt = json.loads(receipt_path.read_text())
        verify_transfer(job, receipt["sha256"], receipt["job"])
        if not any(r.parent == job for r in rounds):
            rounds.add(job)
    if not rounds:
        raise ValueError("未找到已回收的试次或已结束的作业")
    out.mkdir(parents=True, exist_ok=False)
    results = []
    for i, raw in enumerate(sorted(rounds), 1):
        if (raw / "sha256.json").exists():
            verify_files(raw)
        name = f"{i:03}-{raw.name}"
        report = out / (name + ".json")
        cmd = [sys.executable, "-B", str(ROOT / "scripts/eval/bt_score.py")]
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
