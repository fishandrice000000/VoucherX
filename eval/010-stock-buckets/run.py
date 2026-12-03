"""执行 010 库存桶数配对试次，保存每次尝试和原始回执。"""

import argparse
from copy import deepcopy
import os
from pathlib import Path
import re
from runpy import run_path
import shutil
import time
import tomllib

from evidence_010 import check_trial_input, read


HERE = Path(__file__).resolve().parent
BASELINE = HERE.parent / "007-scenario-baselines/configs/007-3-confirmation-h245-pending8.toml"
ORDERS = ((64, 128), (128, 64), (64, 128))
ADDITIONAL_ORDERS = ((128, 64), (64, 128))
COOLDOWN = 60
MAX_REPLACEMENTS = 2
CONCURRENCY = "voucherx.claim.delivery.consumer-concurrency"
INPUT_FAILURES = {
    "artifact_mismatch", "configuration_mismatch", "frozen_input_changed",
    "logical_plan_mismatch", "missing_environment", "missing_steady_report", "worker_exit",
}

archive = run_path(str(HERE.parent / "007-scenario-baselines/execute.py"))
save, digest, toml_text = (archive[key] for key in ("save", "digest", "toml_text"))
run_batch = run_path(str(HERE.parent / "009-commit-latency/run.py"))["run_batch"]
verify_artifacts = run_path(str(HERE.parent / "008-consumer-concurrency/run.py"))["verify_inputs"]


def configuration(source, order):
    """继承冻结场景，为选中的桶数显式设置发券消费并发。"""
    config = deepcopy(source)
    template, = config["rounds"]
    config["app"][CONCURRENCY] = 18
    config["rounds"] = [
        dict(deepcopy(template), name=f"buckets-{count}", fixtures={"buckets": count})
        for count in sorted(order)
    ]
    config["batch"].update(sequence=[f"buckets-{count}" for count in order], repeat=1,
                           cooldown_seconds=COOLDOWN, retry_invalid_per_round=0, retry_invalid_total=0)
    return config


def standalone_configuration(source):
    """用同一模板串行运行五个 192 桶试次。"""
    config = configuration(source, (192,))
    config["batch"]["repeat"] = 5
    return config


def run_32_comparison(out, source, artifacts):
    """先取得本次 64 桶的首个通过轮，再收齐五个有效的 32 桶试次。"""
    inputs = {count: toml_text(configuration(source, (count,))) for count in (64, 32)}
    save(out / "schedule.json", {"experiment": "010-4", "order": [64, 32], "valid_32_required": 5,
                                 "cooldown_seconds": COOLDOWN, "baseline_sha256": digest(BASELINE)})
    progress = {"attempts": [], "passed_64": None, "valid_32": 0, "stop_reason": None}
    save(out / "progress.json", progress)
    try:
        save(out / "clock-preflight.json", {"max_step_ms": clock_preflight()})
        while progress["valid_32"] < 5:
            if progress["attempts"]:
                time.sleep(COOLDOWN)
            count = 64 if progress["passed_64"] is None else 32
            ordinal = len(progress["attempts"]) + 1
            verify_artifacts(artifacts)
            folder = out / f"trial-{ordinal:02d}-buckets-{count}"
            folder.mkdir()
            config = folder / "input.toml"
            config.write_text(inputs[count])
            print(f"开始第 {ordinal} 次试次，{count} 桶", flush=True)
            code = run_batch(folder)
            report = folder / "report"
            batch = read(report / "batch-summary.json")
            row, = batch["attempts"]
            receipt = {"directory": folder.name, "buckets": count, "configuration_sha256": digest(config),
                       "batch_exit_status": code, "stop_reason": batch["stop_reason"], "trial": row}
            progress["attempts"].append(receipt)
            save(out / "progress.json", progress)
            if batch["stop_reason"] == "business_correctness":
                raise RuntimeError("business_correctness")
            if (row["template"] != f"buckets-{count}" or row["frozen_input_error"]
                    or INPUT_FAILURES.intersection(row["invalid"])):
                raise ValueError(f"{folder} 启动或冻结输入核验失败 {row['invalid']}")
            if row["invalid"]:
                print(f"第 {ordinal} 次计量无效，补同一档 {row['invalid']}", flush=True)
                if "wall_clock" in row["invalid"]:
                    save(folder / "retry-clock-preflight.json", {"max_step_ms": clock_preflight()})
                continue
            if code or row["exit_status"] or batch["status"] != "completed":
                raise RuntimeError(f"{folder} 未正常完成，exit={code}")
            check_trial_input(report / row["directory"] / "report" / row["template"], count)
            if count == 32:
                progress["valid_32"] += 1
            elif row["business_passed"] and row["scenario_match"]:
                progress["passed_64"] = ordinal
            save(out / "progress.json", progress)
            print(f"完成第 {ordinal} 次试次，业务通过={row['business_passed']}，"
                  f"64 桶通过轮={progress['passed_64']}，32 桶有效轮={progress['valid_32']}/5", flush=True)
    except (Exception, KeyboardInterrupt) as error:
        progress["stop_reason"] = str(error) or type(error).__name__
        save(out / "progress.json", progress)
        raise


def clock_preflight():
    """用单调时钟核对 WSL 墙钟，覆盖完整校时周期后再启动。"""
    def offset_ns():
        return time.time_ns() - time.monotonic_ns()

    deadline = time.monotonic() + 75
    previous = offset_ns()
    maximum = 0
    while time.monotonic() < deadline:
        time.sleep(0.1)
        current = offset_ns()
        maximum = max(maximum, abs(current - previous))
        if maximum > 10_000_000:
            raise RuntimeError(f"墙钟预检跳差 {maximum / 1e6:.3f} ms 超过 10 ms")
        previous = current
    print(f"75 秒墙钟预检通过，最大跳差 {maximum / 1e6:.3f} ms", flush=True)
    return maximum / 1e6


def resume(out, job, artifacts, schedule):
    """回收已完成的前两对，保留 Collector 启动失败的第三对原始尝试。"""
    if not re.fullmatch(r"vx010-1-[\w-]+", job):
        raise ValueError(f"无效的父任务名 {job}")
    parent = out.parent / job
    prior = read(parent / "pairs.json")
    if (parent == out or read(parent / "exit.status") != 1 or read(parent / "artifacts.json") != artifacts
            or read(parent / "schedule.json") != schedule
            or (prior["completed_pairs"], prior["replacements"]) != (2, 0)):
        raise ValueError(f"{parent} 父任务、制品或补跑额度未通过核验")
    folders = [parent / f"pair-{index:02d}-attempt-1" for index in range(1, 4)]
    for index, folder in enumerate(folders):
        receipt = read(folder / "execution.json")
        if (receipt["pair"] != index + 1 or receipt["order"] != schedule["orders"][index]
                or receipt["config_sha256"] != digest(folder / "input.toml")):
            raise ValueError(f"{folder} 父任务试次回执不一致")
        if index < 2:
            if receipt["status"] != "completed" or any(row["invalid"] for row in receipt["trials"]):
                raise ValueError(f"{folder} 已完成配对无效")
        else:
            row = receipt["trials"][-1]
            trial = folder / "report" / row["directory"]
            collector = trial / "report" / "collector" / row["template"] / "collector.log"
            if (receipt["status"] != "invalid_retry_budget" or row["template"] != "buckets-128"
                    or "missing_steady_report" not in row["invalid"]
                    or "127.0.0.1:14318: bind: address already in use" not in collector.read_text()
                    or (trial / "report" / row["template"] / "plan.json").exists()):
                raise ValueError(f"{folder} 未核实为发流前 Collector 绑定失败")
    previous = out / "previous-job"
    previous.mkdir()
    for name in ("task.log", "exit.status", "pairs.json", "boot.id"):
        shutil.copy2(parent / name, previous / name)
    for folder in folders:
        shutil.copytree(folder, out / folder.name, copy_function=os.link)
    return {"completed_pairs": 2, "replacements": 1, "stop_reason": None, "resumed_from": job}


def execute(out, source, parent_job=None, *, additional=False, standalone=False, compare_32=False):
    """计量无效时原序补跑整对，保留有效业务失败。"""
    if (out / "schedule.json").exists():
        raise FileExistsError(out / "schedule.json")
    artifacts = {
        source["jar"]: "decf969fb781f09759f3acace6ddb029ada7f8a342c742f4a3bac69ab1068718",
        source["environment"]["otel"]["agent"]:
            "faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589",
    }
    verify_artifacts(artifacts)
    save(out / "artifacts.json", artifacts)
    if compare_32:
        run_32_comparison(out, source, artifacts)
        return
    if standalone:
        folder = out / "standalone"
        folder.mkdir()
        config = folder / "input.toml"
        config.write_text(toml_text(standalone_configuration(source)))
        save(out / "schedule.json", {"experiment": "010-3", "buckets": 192, "trials": 5,
                                     "cooldown_seconds": COOLDOWN, "config_sha256": digest(config),
                                     "baseline_sha256": digest(BASELINE)})
        save(out / "clock-preflight.json", {"max_step_ms": clock_preflight()})
        code = run_batch(folder)
        batch = read(folder / "report/batch-summary.json")
        if (code or batch["status"] != "completed" or batch["valid_count"] != 5
                or [r["template"] for r in batch["attempts"]] != ["buckets-192"] * 5):
            raise RuntimeError(f"010-3 实测中止，exit={code}，有效轮数={batch['valid_count']}，"
                               f"原因={batch['stop_reason']}")
        for row in batch["attempts"]:
            check_trial_input(folder / "report" / row["directory"] / "report" / row["template"], 192)
        return
    orders = ADDITIONAL_ORDERS if additional else ORDERS
    first_pair = len(ORDERS) + 1 if additional else 1
    max_replacements = 0 if additional else MAX_REPLACEMENTS
    schedule = {"orders": [list(order) for order in orders], "cooldown_seconds": COOLDOWN,
                "max_replacements": max_replacements, "baseline_sha256": digest(BASELINE)}
    if additional:
        schedule["first_pair"] = first_pair
    save(out / "schedule.json", schedule)
    progress = resume(out, parent_job, artifacts, schedule) if parent_job else {
        "completed_pairs": 0, "replacements": 0, "stop_reason": None}
    save(out / "pairs.json", progress)
    last_finished = None
    try:
        print("开始 75 秒墙钟预检", flush=True)
        progress["clock_preflight_max_step_ms"] = clock_preflight()
        completed = progress["completed_pairs"]
        for index, order in enumerate(orders[completed:], completed + first_pair):
            attempt = 1 if parent_job else 0
            while True:
                if last_finished is not None:
                    time.sleep(max(0, last_finished + COOLDOWN - time.monotonic()))
                verify_artifacts(artifacts)
                attempt += 1
                folder = out / f"pair-{index:02d}-attempt-{attempt}"
                folder.mkdir()
                config = folder / "input.toml"
                config.write_text(toml_text(configuration(source, order)))
                receipt = {"pair": index, "attempt": attempt, "order": order, "status": "running",
                           "started_at": time.time(), "config_sha256": digest(config)}
                save(folder / "execution.json", receipt)
                print(f"开始第 {index} 对第 {attempt} 次尝试，桶数顺序 {order}", flush=True)
                code = run_batch(folder)
                last_finished = time.monotonic()
                report = folder / "report"
                batch = read(report / "batch-summary.json")
                status = batch["stop_reason"] or batch["status"]
                rows = batch["attempts"]
                receipt.update(status=status, exit_status=code, finished_at=time.time(), trials=rows)
                save(folder / "execution.json", receipt)
                if [row["template"] for row in rows] != [f"buckets-{count}" for count in order[:len(rows)]]:
                    raise ValueError(f"{folder} 实际顺序与预定顺序不符")
                if any(row["frozen_input_error"] or INPUT_FAILURES.intersection(row["invalid"]) for row in rows):
                    details = [(row["template"], row["invalid"], row["frozen_input_error"]) for row in rows]
                    raise ValueError(f"{folder} 启动或冻结输入核验失败 {details}")
                if status == "business_correctness":
                    raise RuntimeError("business_correctness")
                for count, row in zip(order, rows):
                    if not row["invalid"]:
                        check_trial_input(report / row["directory"] / "report" / row["template"], count)
                if status == "completed" and code == 0 and len(rows) == 2 and not any(r["invalid"] for r in rows):
                    progress["completed_pairs"] += 1
                    save(out / "pairs.json", progress)
                    print(f"第 {index} 对已完成，两轮计量有效", flush=True)
                    break
                if status not in {"invalid_retry_budget", "consecutive_invalid"}:
                    raise RuntimeError(f"{folder.name} {status}, exit={code}")
                if progress["replacements"] >= max_replacements:
                    raise RuntimeError("整对补跑预算已用尽")
                progress["replacements"] += 1
                save(out / "pairs.json", progress)
                print(f"第 {index} 对计量无效，已安排第 {progress['replacements']} 次整对补跑", flush=True)
    except (Exception, KeyboardInterrupt) as error:
        progress["stop_reason"] = str(error) or type(error).__name__
        save(out / "pairs.json", progress)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--resume-from", help="从第三对 Collector 启动失败的原任务继续")
    mode.add_argument("--additional", action="store_true", help="追加第 4、5 对，最多四个试次")
    mode.add_argument("--standalone-192", action="store_true", help="执行 010-3 的五轮 192 桶试次")
    mode.add_argument("--compare-32", action="store_true", help="执行 010-4 的 64 桶环境校验和五轮 32 桶")
    parser.add_argument("--prepare", type=Path, help="仅生成输入到新目录")
    args = parser.parse_args()
    if args.prepare and args.resume_from:
        parser.error("--prepare 和 --resume-from 不能同时使用")
    source = tomllib.loads(BASELINE.read_text())
    if args.prepare:
        args.prepare.mkdir(parents=True, exist_ok=False)
        if args.compare_32:
            for count in (64, 32):
                (args.prepare / f"buckets-{count}.toml").write_text(toml_text(configuration(source, (count,))))
            return
        if args.standalone_192:
            (args.prepare / "standalone-192.toml").write_text(toml_text(standalone_configuration(source)))
            return
        orders = ADDITIONAL_ORDERS if args.additional else ORDERS
        first_pair = len(ORDERS) + 1 if args.additional else 1
        for index, order in enumerate(orders, first_pair):
            (args.prepare / f"pair-{index:02d}.toml").write_text(toml_text(configuration(source, order)))
        return
    execute(Path(os.environ["VOUCHERX_RESULT_DIR"]), source, args.resume_from, additional=args.additional,
            standalone=args.standalone_192, compare_32=args.compare_32)


if __name__ == "__main__":
    main()
