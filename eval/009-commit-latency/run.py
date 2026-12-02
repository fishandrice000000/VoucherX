"""生成 009-1 冻结输入，在 WSL 内按参照、诊断的交叉顺序执行两对试次。"""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
from runpy import run_path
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
ORDERS = (("reference", "diagnosis"), ("diagnosis", "reference"))
# 复用评测归档的 TOML 序列化、摘要和原子 JSON 回执。
ARCHIVE = run_path(str(HERE.parent / "007-scenario-baselines/execute.py"))
save = ARCHIVE["save"]
digest = ARCHIVE["digest"]


def prepare(out):
    """从同一份 008-3 输入派生两对，只改变轮序、消费并发和诊断组探针。"""
    source = tomllib.loads(BASELINE.read_text())
    source["app"][CONCURRENCY] = 18
    template, = source["rounds"]
    source["rounds"] = [
        dict(deepcopy(template), name=name, observation={"probes": {"commit_details": name == "diagnosis"}})
        for name in ORDERS[0]
    ]
    out.mkdir(parents=True, exist_ok=True)
    pairs = []
    # 任务或预览使用新目录，已有回执和配置保留供复核。
    for entry in ("schedule.json", "pairs.json", "pair-01", "pair-02"):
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
    schedule = {"experiment": "009-1", "baseline": str(BASELINE.relative_to(ROOT)),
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


def execute(out, review_pair, summarize):
    """逐对保留原始回执、核对制品和逻辑计划，再根据目标窗口证据决定下一对。"""
    schedule = prepare(out)
    state = {"experiment": "009-1", "status": "running", "started_at": time.time(), "pairs": []}
    receipt = out / "pairs.json"
    save(receipt, state)
    reviews = []
    last_exit = None
    current = None
    plan = None
    try:
        config = tomllib.loads((out / "pair-01/input.toml").read_text())
        inputs = {path: digest(path) for path in (config["jar"], config["environment"]["otel"]["agent"])}
        save(out / "artifacts.json", inputs)
        for pair in schedule["pairs"]:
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
            state["summary"] = summarize(reviews)
            current["review"] = f"{folder.name}/review.json"
            if code or batch["status"] != "completed" or batch["stop_reason"] or any(
                    row["invalid"] or row["exit_status"] != 0 for row in attempts):
                raise ValueError(f"第 {pair['pair']} 对通用批次未通过计量或退出核验，见 batch-summary.json")
            hashes = [row["logical_sha256"] for row in attempts]
            if not hashes[0] or hashes[0] != hashes[1] or (plan is not None and plan != hashes[0]):
                raise ValueError("试次逻辑请求计划摘要不一致")
            plan = hashes[0]
            current["logical_sha256"] = plan
            if review["can_continue"] is not True:
                raise ValueError(f"第 {pair['pair']} 对停止，{review['reason']}")
            current["status"] = "reviewed"
            save(receipt, state)
            print(f"第 {pair['pair']} 对完成，{review['reason']}", flush=True)
        if state["summary"]["evidence_replicated"] is not True:
            raise ValueError("两个独立诊断试次的慢窗证据未通过复核")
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
    state.update(status="completed", finished_at=time.time())
    save(receipt, state)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--prepare", type=Path, metavar="DIR", help="仅生成两对配置和调度表")
    action.add_argument("--run", action="store_true", help="在 WSL start-job.sh 分配的结果目录执行")
    args = parser.parse_args(argv)
    if args.prepare:
        prepare(args.prepare)
        return
    if not os.environ.get("VOUCHERX_RESULT_DIR"):
        parser.error("--run 需要 start-job.sh 提供 VOUCHERX_RESULT_DIR")
    from report import review_pair, summarize
    execute(Path(os.environ["VOUCHERX_RESULT_DIR"]).resolve(), review_pair, summarize)


def interrupted(signum, _frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGHUP, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    main()
