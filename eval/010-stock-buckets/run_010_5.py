"""在一号场景校准 64 桶，再运行三个有效的 128 桶试次。"""

import argparse
import os
from pathlib import Path
from runpy import run_path
import time
import tomllib

from evidence_010 import check_trial_input, read


HERE = Path(__file__).resolve().parent
runner = run_path(str(HERE / "run.py"))
COOLDOWN, archive, clock_preflight, configuration, digest, run_batch, save, toml_text, verify_artifacts = (
    runner[key] for key in ("COOLDOWN", "archive", "clock_preflight", "configuration", "digest",
                            "run_batch", "save", "toml_text", "verify_artifacts"))
BASELINE = HERE.parent / "008-consumer-concurrency/008-3-steady.toml"
ORDER = (64, 128, 128, 128)
CALIBRATION_P99_MS = (77.2, 88.2)
PLAN_DIGESTS = {
    64: "ab1047110ab17d1573523f7548d15e61593042543622d00db9cb43653d2c6677",
    128: "f56a85895ad6ddea2914947b3abfaa7ce3870a448b224d385f996fa2af1f6284",
}
COMMON_DIGEST = "cf30bc106a80f970f8c204b4497390f0591a9a76b5ec02070f2c46a8d230d92a"
JAR_SHA256 = "decf969fb781f09759f3acace6ddb029ada7f8a342c742f4a3bac69ab1068718"
AGENT_SHA256 = "faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589"


def check_inputs(work, count):
    return check_trial_input(work, count, plan_digests=PLAN_DIGESTS, common_digest=COMMON_DIGEST,
                             claims_planned=43313, redemptions_planned=2700)


def trial_paths(folder, row):
    report = folder / "report" / row["directory"] / "report"
    return report, report / row["template"]


def require_calibration(folder, inputs, artifacts):
    """复用同一配置及制品下通过的 64 桶单轮回执。"""
    progress = read(folder / "progress.json")
    attempt, = progress["attempts"]
    row, = attempt["trials"]
    p99 = attempt.get("terminal_p99_ms")
    source = folder / attempt["directory"]
    if (int((folder / "exit.status").read_text()) != 0 or progress["stop_reason"]
            or progress["valid_64"] != 1 or attempt["buckets"] != 64 or row["invalid"]
            or not attempt.get("business_passed") or p99 is None
            or not CALIBRATION_P99_MS[0] <= p99 <= CALIBRATION_P99_MS[1]
            or read(folder / "artifacts.json") != artifacts
            or (source / "input.toml").read_text() != inputs[64]):
        raise RuntimeError(f"{folder} 未提供通过且配置一致的 64 桶校准")
    _, work = trial_paths(source, row)
    check_inputs(work, 64)
    return {"job": folder.name, "terminal_p99_ms": p99}


def require_128_trials(folder, inputs, artifacts):
    """按归档有效轮的顺序锁定三轮 128 桶参照。"""
    progress = read(folder / "progress.json")
    valid = [a for a in progress["attempts"] if "terminal_p99_ms" in a]
    if (int((folder / "exit.status").read_text()) != 0 or progress["stop_reason"]
            or progress["valid_128"] != 3 or len(valid) != 3
            or read(folder / "artifacts.json") != artifacts):
        raise RuntimeError(f"{folder} 缺少同一制品下的三轮有效 128 桶试次")
    for attempt in valid:
        row, = attempt["trials"]
        source = folder / attempt["directory"]
        if attempt["buckets"] != 128 or row["invalid"] or (source / "input.toml").read_text() != inputs[128]:
            raise RuntimeError(f"{source} 的 128 桶参照配置不匹配")
        _, work = trial_paths(source, row)
        check_inputs(work, 128)
    return {"job": folder.name, "trials": [a["directory"] for a in valid]}


def execute(out, inputs, artifacts, *, calibration_only=False, calibrated_from=None, backfill_from=None):
    if backfill_from:
        order = (64, 64, 64)
    elif calibration_only:
        order = (64,)
    else:
        order = ORDER[1:] if calibrated_from else ORDER
    replacements_max = 0 if calibration_only else 1
    progress = {"attempts": [], "valid_64": 0, "valid_128": 0, "replacements": 0, "stop_reason": None}
    save(out / "progress.json", progress)
    save(out / "schedule.json", {"experiment": "010-5", "order": order, "replacements_max": replacements_max,
                                 "cooldown_seconds": COOLDOWN, "calibration_p99_ms": CALIBRATION_P99_MS,
                                 "baseline_sha256": digest(BASELINE), "raw_plan_sha256": PLAN_DIGESTS,
                                 "common_plan_sha256": COMMON_DIGEST})
    try:
        verify_artifacts(artifacts)
        save(out / "artifacts.json", artifacts)
        if calibrated_from:
            progress["calibration"] = require_calibration(calibrated_from, inputs, artifacts)
            save(out / "progress.json", progress)
        if backfill_from:
            progress["reference_128"] = require_128_trials(backfill_from, inputs, artifacts)
            save(out / "progress.json", progress)
        save(out / "clock-preflight.json", {"max_step_ms": clock_preflight()})
        for count in order:
            while True:
                if progress["attempts"]:
                    time.sleep(COOLDOWN)
                verify_artifacts(artifacts)
                ordinal = len(progress["attempts"]) + 1
                folder = out / f"trial-{ordinal:02d}-buckets-{count}"
                folder.mkdir()
                config = folder / "input.toml"
                config.write_text(inputs[count])
                print(f"开始第 {ordinal} 次尝试，{count} 桶", flush=True)
                code = run_batch(folder)
                batch = read(folder / "report/batch-summary.json")
                rows = batch["attempts"]
                receipt = {"directory": folder.name, "buckets": count, "status": batch["status"],
                           "configuration_sha256": digest(config), "batch_exit_status": code,
                           "stop_reason": batch["stop_reason"], "trials": rows}
                progress["attempts"].append(receipt)
                save(out / "progress.json", progress)
                if batch["stop_reason"] == "business_correctness":
                    raise RuntimeError("业务正确性或库存对账失败")
                row, = rows
                if row["template"] != f"buckets-{count}" or row["frozen_input_error"]:
                    raise RuntimeError(f"{folder.name} 冻结输入验证失败")
                if row["invalid"]:
                    if (not archive["retryable_measurement"](rows)
                            or progress["replacements"] >= replacements_max):
                        raise RuntimeError(f"{folder.name} 计量无效，无法继续补跑 {row['invalid']}")
                    progress["replacements"] += 1
                    save(out / "progress.json", progress)
                    print(f"第 {ordinal} 次计量无效，将补跑 {count} 桶 {row['invalid']}", flush=True)
                    if "wall_clock" in row["invalid"]:
                        save(folder / "retry-clock-preflight.json", {"max_step_ms": clock_preflight()})
                    continue
                if code or row["exit_status"] or batch["status"] != "completed":
                    raise RuntimeError(f"{folder.name} 子批次异常退出 {code}")
                _, work = trial_paths(folder, row)
                check_inputs(work, count)
                summary = read(work / "steady-summary.json")
                p99 = summary["terminal_p99_ms"]
                p99_text = f"{p99:.2f} ms" if p99 is not None else "无样本"
                progress[f"valid_{count}"] += 1
                receipt.update(terminal_p99_ms=p99, business_passed=row["business_passed"])
                save(out / "progress.json", progress)
                print(f"第 {ordinal} 次计量有效，业务通过={row['business_passed']}，"
                      f"终态 P99={p99_text}，{count} 桶有效轮={progress[f'valid_{count}']}/{order.count(count)}",
                      flush=True)
                if count == 64 and not backfill_from and (
                                    not row["business_passed"] or summary["db_accepted_of_sent"] != 31500
                                    or summary["sent"].get("redeem") != 1800
                                    or summary["redemption_success"] != 1
                                    or p99 is None or not CALIBRATION_P99_MS[0] <= p99 <= CALIBRATION_P99_MS[1]):
                    raise RuntimeError(f"64 桶校准未通过，终态 P99={p99_text}")
                break
    except (Exception, KeyboardInterrupt) as error:
        progress["stop_reason"] = str(error) or type(error).__name__
        save(out / "progress.json", progress)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare", type=Path, help="仅在新目录生成选定档位的配置")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--calibration-only", action="store_true", help="只尝试一次 64 桶校准")
    mode.add_argument("--calibrated-from", type=Path, help="使用已通过的校准任务目录，继续三轮 128 桶")
    mode.add_argument("--backfill-from", type=Path, help="针对已完成的三轮 128 桶，补测三轮 64 桶")
    args = parser.parse_args()
    source = tomllib.loads(BASELINE.read_text())
    buckets = (64,) if args.calibration_only else (64, 128)
    inputs = {count: toml_text(configuration(source, (count,))) for count in buckets}
    artifacts = {source["jar"]: JAR_SHA256, source["environment"]["otel"]["agent"]: AGENT_SHA256}
    if args.prepare:
        args.prepare.mkdir(parents=True, exist_ok=False)
        for count, config in inputs.items():
            if (count == 64 and args.calibrated_from) or (count == 128 and args.backfill_from):
                continue
            (args.prepare / f"buckets-{count}.toml").write_text(config)
    else:
        execute(Path(os.environ["VOUCHERX_RESULT_DIR"]), inputs, artifacts,
                calibration_only=args.calibration_only, calibrated_from=args.calibrated_from,
                backfill_from=args.backfill_from)


if __name__ == "__main__":
    main()
