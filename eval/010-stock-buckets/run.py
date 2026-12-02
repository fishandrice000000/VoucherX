"""执行 010-1 的三对库存桶数试次，保存每次尝试和原始回执。"""

import argparse
from copy import deepcopy
import os
from pathlib import Path
from runpy import run_path
import time
import tomllib

from evidence_010 import check_trial_input, read


HERE = Path(__file__).resolve().parent
BASELINE = HERE.parent / "007-scenario-baselines/configs/007-3-confirmation-h245-pending8.toml"
ORDERS = ((64, 128), (128, 64), (64, 128))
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
    """继承冻结场景，在两轮显式设置桶数与共同消费并发。"""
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


def execute(out, source):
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
    save(out / "schedule.json", {"orders": ORDERS, "cooldown_seconds": COOLDOWN,
                                 "max_replacements": MAX_REPLACEMENTS, "baseline_sha256": digest(BASELINE)})
    progress = {"completed_pairs": 0, "replacements": 0, "stop_reason": None}
    save(out / "pairs.json", progress)
    last_finished = None
    try:
        print("开始 75 秒墙钟预检", flush=True)
        progress["clock_preflight_max_step_ms"] = clock_preflight()
        for index, order in enumerate(ORDERS, 1):
            attempt = 0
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
                    raise ValueError(f"{folder} 冻结输入与试次回执不符")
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
                if progress["replacements"] >= MAX_REPLACEMENTS:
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
    parser.add_argument("--prepare", type=Path, help="仅生成输入到新目录")
    args = parser.parse_args()
    source = tomllib.loads(BASELINE.read_text())
    if args.prepare:
        args.prepare.mkdir(parents=True, exist_ok=False)
        for index, order in enumerate(ORDERS, 1):
            (args.prepare / f"pair-{index:02d}.toml").write_text(toml_text(configuration(source, order)))
        return
    execute(Path(os.environ["VOUCHERX_RESULT_DIR"]), source)


if __name__ == "__main__":
    main()
