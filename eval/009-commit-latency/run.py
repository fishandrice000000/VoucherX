"""生成 009 慢提交实验的冻结输入，在 WSL 逐对核实证据，每个子批次最多三对。"""

import argparse
from copy import deepcopy
from functools import partial
import json
import os
from pathlib import Path
from runpy import run_path
import shutil
import signal
import subprocess
import sys
import time
import tomllib


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BASELINE = HERE.parent / "008-consumer-concurrency/008-3-steady.toml"
ENTRY = ROOT / "scripts/eval/run.py"
CONCURRENCY = "voucherx.claim.delivery.consumer-concurrency"
ORDERS = (("reference", "diagnosis"), ("diagnosis", "reference"), ("reference", "diagnosis"))
# 复用评测归档的 TOML 序列化、摘要和原子 JSON 回执。
ARCHIVE = run_path(str(HERE.parent / "007-scenario-baselines/execute.py"))
save = ARCHIVE["save"]
digest = ARCHIVE["digest"]


def prepare(out, experiment="009-1"):
    """从同一份 008-3 输入派生三对可用配置，冻结轮序、消费并发和诊断组探针。"""
    source = tomllib.loads(BASELINE.read_text())
    source["app"][CONCURRENCY] = 18
    source["observation"]["commit_pairing_scope"] = "target_window"
    template, = source["rounds"]
    if experiment not in ("009-1", "009-2"):
        raise ValueError(f"未知实验 {experiment}")
    source["rounds"] = []
    for name in ORDERS[0]:
        probe = {"commit_details": experiment == "009-2" or name == "diagnosis"}
        observation = {"probes": probe}
        if experiment == "009-2" and name == "diagnosis":
            observation["group_commit_chain"] = True
        source["rounds"].append(dict(deepcopy(template), name=name, observation=observation))
    out.mkdir(parents=True, exist_ok=True)
    pairs = []
    # 任务或预览使用新目录，已有回执和配置保留供复核。
    for entry in ("schedule.json", "pairs.json", "pair-01", "pair-02", "pair-03"):
        if (out / entry).exists():
            raise FileExistsError(out / entry)
    for number, order in enumerate(ORDERS, 1):
        folder = out / f"pair-{number:02d}"
        folder.mkdir()
        source["batch"]["sequence"] = list(order)
        path = folder / "input.toml"
        path.write_text(ARCHIVE["toml_text"](source))
        pairs.append({"pair": number, "directory": folder.name, "order": list(order),
                      "config_sha256": digest(path)})
    schedule = {"experiment": experiment, "max_pairs": len(pairs), "baseline": str(BASELINE.relative_to(ROOT)),
                "baseline_sha256": digest(BASELINE), "cooldown_seconds": source["batch"]["cooldown_seconds"],
                "pairs": pairs}
    save(out / "schedule.json", schedule)
    return schedule


def run_batch(folder):
    """等待通用批次清理两个试次的资源，记录其实际退出码。"""
    command = [sys.executable, "-B", str(ENTRY), "--config", str(folder / "input.toml"),
               "--out", str(folder / "report")]
    child = subprocess.Popen(command, cwd=ROOT, start_new_session=True)
    try:
        child.wait()
    except BaseException:
        # 通用批次捕获 TERM 后清理自己启动的 worker 和中间件。
        child.terminate()
        try:
            child.wait(timeout=120)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        raise
    finally:
        if child.returncode is not None:
            code = child.returncode if child.returncode >= 0 else 128 - child.returncode
            (folder / "exit.status").write_text(f"{code}\n")
    return code


def job_receipt(path):
    """从共用结果根读取任务标识，兼容其他批次的数组格式。"""
    try:
        value = json.loads(path.read_bytes())
    except (FileNotFoundError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def check_prior_runs(results, experiment="009-1", lineage=()):
    """在 WSL 源码锁下，只有经过复核的父链可以占用之前的配对额度。"""
    for folder in sorted(results.iterdir()):
        if not folder.is_dir():
            continue
        receipt = folder / "pairs.json"
        prior = job_receipt(receipt)
        scheduled = job_receipt(folder / "schedule.json")
        if prior.get("experiment") != experiment and scheduled.get("experiment") != experiment:
            continue
        raw_started = any((pair / name).exists() for pair in folder.glob("pair-*")
                          for name in ("report", "exit.status", "review.json"))
        if (receipt.exists() or raw_started) and prior.get("experiment") != experiment:
            raise ValueError(f"{experiment} 原任务回执无法核对，请查看 {receipt}")
        inherited = prior.get("resume_from", {}).get("after_pair", 0)
        local_started = any("started_at" in pair for pair in prior.get("pairs", []))
        if folder.name not in lineage and (prior.get("started_pairs", 0) > inherited or local_started or raw_started):
            raise ValueError(f"{experiment} 已启动过正式试次，请接回原任务 {folder.name} 并查看 {receipt}")


def verify_resume(out, job, repair_note):
    """核对父链中的每份原始任务回执、未使用的全批额度和已实施的修复说明。"""
    from report import parent_directory, parent_receipt, receipt_digest, replay
    parent = parent_directory(out.parent, job)
    if parent == out or not (parent / "exit.status").is_file():
        raise ValueError(f"父任务尚未退出或与新任务相同 {job}")
    state = job_receipt(parent / "pairs.json")
    if (state.get("experiment"), state.get("stop_reason")) != ("009-2", "instrumentation_blind_spot"):
        raise ValueError(f"父任务 {job} 未因 009-2 的采集盲区停止")
    if not 0 < state.get("started_pairs", 0) < len(ORDERS):
        raise ValueError(f"父任务 {job} 没有可用的后续额度")
    prior = replay(parent)
    receipt = parent_receipt(parent, repair_note, prior)
    lineage = {job}
    snapshot = parent
    for previous in reversed(prior["summary"].get("resumptions", [])):
        name = previous["job"]
        snapshot = parent_directory(snapshot / "parents", name)
        original = parent_directory(out.parent, name)
        if name in lineage or receipt_digest(original) != receipt_digest(snapshot):
            raise ValueError(f"原任务 {name} 与父链快照不一致")
        lineage.add(name)
    check_prior_runs(out.parent, "009-2", lineage)
    return {"parent": parent, "resume_from": receipt, "prior": prior}


def execute(out, review_pair, summarize, experiment="009-1", resume=None):
    """逐对保留原始回执、核对制品和逻辑计划，再根据目标窗口证据决定下一对。"""
    schedule = prepare(out, experiment)
    state = {"experiment": experiment, "max_pairs": schedule["max_pairs"], "status": "running", "started_at": time.time(),
             "started_pairs": 0, "pairs": []}
    receipt = out / "pairs.json"
    reviews = []
    resumed_after = []
    last_exit = None
    current = None
    plan = None
    if resume:
        historical = resume["resume_from"]
        reviews.extend(resume["prior"]["pairs"])
        resumed_after = [r["after_pair"] for r in resume["prior"]["summary"].get("resumptions", [])]
        resumed_after.append(historical["after_pair"])
        plan = reviews[-1]["trials"]["diagnosis"]["settings"]["logical_sha256"]
        state.update(resume_from=historical, started_pairs=historical["after_pair"])
    save(receipt, state)
    try:
        config = tomllib.loads((out / "pair-01/input.toml").read_text())
        inputs = {path: digest(path) for path in (config["jar"], config["environment"]["otel"]["agent"])}
        save(out / "artifacts.json", inputs)
        if resume:
            parent = resume["parent"]
            if schedule != job_receipt(parent / "schedule.json") or inputs != job_receipt(parent / "artifacts.json"):
                raise ValueError("续测与父任务的冻结输入或制品不一致")
            # 已退出的任务只读，快照内的文件永不重新作为新一轮输出。
            shutil.copytree(parent, out / "parents" / parent.name, copy_function=os.link, symlinks=True)
            # 跨工作进程使用实际墙钟间隔，并限制最少静置时长。
            elapsed = time.time() - job_receipt(parent / "pairs.json")["finished_at"]
            last_exit = time.monotonic() - max(0, elapsed)
        for pair in schedule["pairs"][state["started_pairs"]:]:
            folder = out / pair["directory"]
            current = dict(pair, status="waiting", cooldown_seconds=None)
            state["pairs"].append(current)
            save(receipt, state)
            if last_exit is not None:
                time.sleep(max(0, schedule["cooldown_seconds"] - (time.monotonic() - last_exit)))
                current["cooldown_seconds"] = time.monotonic() - last_exit
            for path, expected in {**inputs, folder / "input.toml": pair["config_sha256"]}.items():
                if digest(path) != expected:
                    raise ValueError(f"冻结文件发生变化 {path}")
            current.update(status="running", started_at=time.time())
            state["started_pairs"] += 1
            save(receipt, state)
            print(f"开始第 {pair['pair']} 对，顺序 {' → '.join(pair['order'])}", flush=True)
            code = run_batch(folder)
            last_exit = time.monotonic()
            current.update(exit_status=code, finished_at=time.time(), status="reviewing")
            save(receipt, state)
            batch = json.loads((folder / "report/batch-summary.json").read_text())
            attempts = batch["attempts"]
            current.update(batch_status=batch["status"], batch_stop_reason=batch["stop_reason"],
                           trials=attempts)
            save(receipt, state)
            order = [row["template"] for row in attempts]
            if order != pair["order"]:
                raise ValueError(f"第 {pair['pair']} 对提前结束或顺序不符，实际 {order}，原因 {batch['stop_reason']}")
            review = review_pair(folder, pair["pair"])
            save(folder / "review.json", review)
            reviews.append(review)
            state["summary"] = summarize(reviews, resumed_after=resumed_after) if resume else summarize(reviews)
            current.update(review=f"{folder.name}/review.json", classification=review["classification"],
                           reason=review["reason"])
            if code or batch["status"] != "completed" or batch["stop_reason"] or any(
                    row["invalid"] or row["exit_status"] != 0 for row in attempts):
                raise ValueError(f"第 {pair['pair']} 对通用批次未通过计量或退出核验，见 batch-summary.json")
            hashes = [row["logical_sha256"] for row in attempts]
            if not hashes[0] or hashes[0] != hashes[1] or (plan is not None and plan != hashes[0]):
                raise ValueError("试次逻辑请求计划摘要不一致")
            plan = hashes[0]
            current["logical_sha256"] = plan
            decision = state["summary"]["decision"]
            if decision == "blind_spot":
                current["status"] = "reviewed"
                state.update(status="stopped", stop_reason="instrumentation_blind_spot", finished_at=time.time())
                save(receipt, state)
                print(f"第 {pair['pair']} 对观测存在固定盲区，{review['reason']}", flush=True)
                return 1
            if decision not in ("sufficient", "insufficient"):
                reason = ", ".join(state["summary"].get("reasons", [])) or review["reason"]
                raise ValueError(f"第 {pair['pair']} 对停止，{reason}")
            current["status"] = "reviewed"
            save(receipt, state)
            print(f"第 {pair['pair']} 对完成，{review['reason']}", flush=True)
            if decision == "sufficient":
                state.update(status="completed", stop_reason="evidence_sufficient", finished_at=time.time())
                save(receipt, state)
                return 0
        state.update(status="exhausted", stop_reason="pair_limit_reached", finished_at=time.time())
        save(receipt, state)
        print("三对均已复核，证据仍不足，详见逐对回执。", flush=True)
        return 1
    except BaseException as error:
        reason = f"{type(error).__name__}: {error}"
        if current is not None:
            current.update(status="stopped", reason=reason)
            exit_path = out / current["directory"] / "exit.status"
            if exit_path.is_file():
                current["exit_status"] = int(exit_path.read_text())
        state.update(status="stopped", stop_reason=reason, finished_at=time.time())
        save(receipt, state)
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment", choices=("009-1", "009-2"), default="009-1")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--prepare", type=Path, metavar="DIR", help="仅生成最多三对的配置和调度表")
    action.add_argument("--run", action="store_true", help="在 WSL start-job.sh 分配的结果目录执行")
    parser.add_argument("--resume-from", metavar="JOB", help="从已归因于采集盲区的终结任务接续 009-2 剩余额度")
    parser.add_argument("--repair-note", help="针对上一次盲区已经实施的设施修复")
    args = parser.parse_args(argv)
    if (args.resume_from is not None or args.repair_note is not None) and not (
            args.run and args.experiment == "009-2" and args.resume_from and (args.repair_note or "").strip()):
        parser.error("恢复须同时提供 --experiment 009-2 --run --resume-from JOB 和 --repair-note 修复说明")
    if args.prepare:
        prepare(args.prepare, args.experiment)
        return
    if not os.environ.get("VOUCHERX_RESULT_DIR"):
        parser.error("--run 需要 start-job.sh 提供 VOUCHERX_RESULT_DIR")
    out = Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve()
    resume = None
    if args.resume_from:
        resume = verify_resume(out, args.resume_from, args.repair_note)
    else:
        check_prior_runs(out.parent, args.experiment)
    from report import review_pair, summarize
    return execute(out, partial(review_pair, experiment=args.experiment), summarize, args.experiment, resume)


def interrupted(signum, _frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGHUP, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    raise SystemExit(main())
