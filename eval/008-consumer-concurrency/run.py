"""008-1 按配对执行冻结的 007-3 场景，记录试次回执。"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import tomllib

EVAL = Path(__file__).resolve().parents[1]
ROOT = EVAL.parent
BASELINE = EVAL / "007-scenario-baselines/configs/007-3-confirmation-h245-pending8.toml"
ENTRY = ROOT / "scripts/eval/run.py"
ORDERS = [(16, 18), (18, 16), (16, 18), (18, 16), (16, 18)]
COOLDOWN = 60
MAX_REPLACEMENTS = 2
CONCURRENCY = "voucherx.claim.delivery.consumer-concurrency"


def configure_pair(source, order, dest):
    """复用冻结负载，通过每个轮次的应用覆盖设置并发。"""
    common, rounds = source.split('[["rounds"]]', 1)
    common, _ = common.split('["batch"]', 1)
    sequence = json.dumps([f"concurrency-{value}" for value in order])
    batch = (
        f'[batch]\nstrategy = "sequence"\nsequence = {sequence}\nrepeat = 1\n'
        f'cooldown_seconds = {COOLDOWN}\nretry_invalid_per_round = 0\nretry_invalid_total = 0\n\n'
    )
    sections = []
    for value in (16, 18):
        body = rounds.replace('"name" = "repeated-burst"', f'"name" = "concurrency-{value}"', 1)
        sections.append(f'[["rounds"]]{body}\n[rounds.app]\n"{CONCURRENCY}" = {value}\n')
    result = common + batch + "\n".join(sections)
    config = tomllib.loads(result)
    reference = tomllib.loads(source)
    assert {k: v for k, v in config.items() if k not in ("batch", "rounds")} == {
        k: v for k, v in reference.items() if k not in ("batch", "rounds")
    }
    for value, trial in zip((16, 18), config["rounds"], strict=True):
        normalized = dict(trial, name=reference["rounds"][0]["name"])
        assert normalized.pop("app") == {CONCURRENCY: value}
        assert normalized == reference["rounds"][0]
    dest.write_text(result)


def write_receipt(path, content):
    """原子更新运行回执，便于监测和回收。"""
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(content, indent=2, ensure_ascii=False) + "\n")
    temporary.replace(path)


def run_pairs(out, source, inputs):
    """仅为计量无效重跑整对，正确性失败立即结束。"""
    replacements = 0
    completed = 0
    last_finished = None
    dir_receipt = out / "pairs.json"
    for index, order in enumerate(ORDERS, 1):
        attempt = 0
        while True:
            pause = None
            if last_finished is not None:
                time.sleep(max(0, last_finished + COOLDOWN - time.monotonic()))
                pause = time.monotonic() - last_finished
            verify_inputs(inputs)
            folder = out / f"pair-{index:02d}-attempt-{attempt + 1}"
            folder.mkdir()
            config = folder / "input.toml"
            configure_pair(source, order, config)
            receipt = {"pair": index, "order": order, "attempt": attempt + 1, "cooldown_seconds": pause,
                       "directory": folder.name, "status": "running", "started_at": time.time()}
            write_receipt(folder / "execution.json", receipt)
            print(f"启动第 {index} 对第 {attempt + 1} 次：{order}", flush=True)
            code = subprocess.run([sys.executable, "-B", str(ENTRY), "--config", str(config),
                                   "--out", str(folder / "report")], cwd=ROOT, check=False).returncode
            last_finished = time.monotonic()
            summary_path = folder / "report/batch-summary.json"
            if not summary_path.is_file():
                receipt.update(status="missing_batch_receipt", exit_status=code, finished_at=time.time())
                write_receipt(folder / "execution.json", receipt)
                raise RuntimeError(f"{folder.name} 缺少批次结束回执")
            batch = json.loads(summary_path.read_text())
            status = batch["stop_reason"] or batch["status"]
            rows = [{"template": row["template"], "directory": row["directory"],
                     "exit_status": row["exit_status"], "invalid": row["invalid"]}
                    for row in batch["attempts"]]
            receipt.update(status=status, exit_status=code, trials=rows, finished_at=time.time())
            write_receipt(folder / "execution.json", receipt)
            print(f"第 {index} 对第 {attempt + 1} 次退出：{status}，进程退出码 {code}", flush=True)
            if code == 0 and status == "completed" and len(rows) == 2 and not any(row["invalid"] for row in rows):
                completed += 1
                write_receipt(dir_receipt, {"completed_pairs": completed, "replacements": replacements})
                break
            if status not in {"invalid_retry_budget", "consecutive_invalid"} or replacements >= MAX_REPLACEMENTS:
                write_receipt(dir_receipt, {"completed_pairs": completed, "replacements": replacements,
                                           "stop_reason": status})
                raise RuntimeError(f"{folder.name} 停止：{status}")
            replacements += 1
            attempt += 1


def verify_inputs(inputs):
    """确认各配对之间沿用同一应用和观测制品。"""
    for path, expected in inputs.items():
        with Path(path).open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != expected:
            raise RuntimeError(f"制品摘要变化：{path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare", type=Path, help="仅生成指定目录中的两种方向配置")
    args = parser.parse_args()
    source = BASELINE.read_text()
    if args.prepare:
        args.prepare.mkdir(parents=True, exist_ok=True)
        for order in dict.fromkeys(ORDERS):
            configure_pair(source, order, args.prepare / f"{order[0]}-{order[1]}.toml")
        return
    out = Path(os.environ["VOUCHERX_RESULT_DIR"])
    inputs = {
        tomllib.loads(source)["jar"]: "decf969fb781f09759f3acace6ddb029ada7f8a342c742f4a3bac69ab1068718",
        tomllib.loads(source)["environment"]["otel"]["agent"]:
            "faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589",
    }
    (out / "baseline.toml").write_text(source)
    write_receipt(out / "artifacts.json", inputs)
    write_receipt(out / "schedule.json", ORDERS)
    write_receipt(out / "pairs.json", {"completed_pairs": 0, "replacements": 0})
    run_pairs(out, source, inputs)


if __name__ == "__main__":
    main()
