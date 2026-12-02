"""从 009-1 原始轮次复核生效配置、两组开销与两个独立诊断窗。"""

import argparse
import hashlib
import json
from pathlib import Path
from statistics import median

from diagnosis import review_diagnosis
from windows import analyze_window


def read(path):
    return json.loads(path.read_bytes())


def config_digest(config):
    return hashlib.sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def effective_settings(work, summary, attempt):
    """把进程、容器实测值与批次冻结配置对齐，返回组间可比较的配置摘要。"""
    report = work.parent
    env = read(report / "environment.json")
    config = env["rounds"][work.name]
    app = read(work / "app-config.json")
    observed = read(work / "observed-config.json")
    services = read(report / "observed-services.json")["cpu"]["containers"]
    masks = {name.rsplit("-", 1)[-1]: value["effective_cpus"] for name, value in services.items()}
    masks.update(app=app["cpu"]["effective_cpus"], driver=env["cpu"]["driver"]["effective_cpus"],
                 collector=read(report / "collector" / work.name / "runtime.json")["effective_cpus"])
    expected_masks = dict.fromkeys(("app", "redis", "mysql", "namesrv", "broker"), "4-7")
    expected_masks.update(driver="8-9", collector="10-11")
    diagnosis = work.name == "diagnosis"
    probes = {"grant": True, "pool_leases": True, "sql_details": False, "jvm_pauses": True,
              "commit_details": diagnosis}
    # 环境与应用均保存解析后的轮次配置。应用另有随机生成的地址和端口。
    invalid = []
    if any(app.get(key) != value for key, value in config.items()):
        invalid.append("application_configuration_mismatch")
    if read(report.parent / "input-plan.json") != config:
        invalid.append("input_plan_mismatch")
    if (summary["probes"] != probes or config["probes"] != probes
            or app["app"].get("voucherx.observation.pool-commit-details", False) is not diagnosis):
        invalid.append("probe_mismatch")
    consumer = observed["grant_consumer_concurrency"]
    if consumer != 18 or summary["consumer"] != 18:
        invalid.append("observed_consumer_mismatch")
    if masks != expected_masks:
        invalid.append("effective_cpu_mask_mismatch")
    load = config["load"]
    measure = config["measurement"]
    if ((load["claim_rate"], load["redemption_rate"], measure["warmup_seconds"], measure["steady_seconds"],
         measure["warmup_low_rate_seconds"], measure["warmup_claim_rate_ratio"]) != (175, 10, 90, 180, 45, .5)):
        invalid.append("load_or_measurement_mismatch")
    digest = attempt["logical_sha256"]
    if not digest or not (config["logical_sha256"] == summary["logical_sha256"] == digest):
        invalid.append("logical_plan_mismatch")
    if not (attempt["configuration_sha256"] == attempt["observed_configuration_sha256"] == config_digest(config)):
        invalid.append("configuration_digest_mismatch")
    comparable = {**config, "probes": {key: value for key, value in probes.items() if key != "commit_details"}}
    return {"consumer": consumer, "probes": summary["probes"], "effective_cpu_masks": masks,
            "logical_sha256": digest, "common_configuration_sha256": config_digest(comparable),
            "jar_sha256": env["jar_sha256"], "agent_sha256": env["agent_sha256"], "invalid": invalid}


def review_trial(base, attempt):
    """即使采集缺文件，也保留已有计量、业务和诊断回执。"""
    name = attempt["template"]
    if name not in ("reference", "diagnosis"):
        raise ValueError(f"未识别的组名 {name}")
    work = base / attempt["directory"] / "report" / name
    result = {"directory": str(work.relative_to(base)), "template": name, "exit_status": attempt["exit_status"],
              "invalid": list(attempt["invalid"]), "failures": list(attempt["failures"]),
              "business_passed": attempt["business_passed"], "review_errors": []}
    errors = result["review_errors"]
    try:
        if int((work.parent.parent / "exit.status").read_text()) != attempt["exit_status"]:
            errors.append("worker_exit_mismatch")
        summary = read(work / "steady-summary.json")
        if summary["round"] != name:
            raise ValueError("稳态评分轮名与批次不符")
        result["invalid"] = sorted(set(result["invalid"]) | set(summary["invalid"]))
        result["failures"] = sorted(set(result["failures"]) | set(summary["failures"]))
        result["business_passed"] = not result["invalid"] and not result["failures"]
        if result["business_passed"] != attempt["business_passed"]:
            errors.append("business_receipt_mismatch")
        result["settings"] = effective_settings(work, summary, attempt)
        result["business"] = {key: summary[key] for key in (
            "planned", "sent", "generator_omissions", "grant_tps", "confirmed_grants", "redemption_success",
            "entry_p99_ms", "redemption_p99_ms", "terminal_p99_ms", "drain_confirmed_upper_s",
            "application_violations", "pending_last_minus_first", "service_cpu_s_per_1000_grants")}
        result["business"]["service_cpu_pct"] = summary["cpu"]["service"]["average_pct"]
        result["window"] = analyze_window(work)
        if name == "diagnosis":
            result["diagnosis"] = review_diagnosis(work, result["window"])
    except (OSError, KeyError, ValueError, TypeError, RuntimeError) as error:
        errors.append(f"{type(error).__name__}: {error}")
    return result


def window_metrics(trial):
    """两臂用同一组指标比较慢窗复现、位置和尖峰；详细归因只取诊断臂的严格配对。"""
    window = trial.get("window", {})
    target = window.get("target")
    if not target:
        return {"reproduced": False if window else None}
    result = {key: target[key] for key in ("window_start_s", "cumulative_sent", "sessions", "longest_commit_ms")}
    result.update(reproduced=True, cluster_start_s=(target["cluster_start_ns"] - window["steady_start_ns"]) / 1e9,
                  return_sessions_within_1ms=len(target["returns_within_1ms"]["sessions"]))
    diagnosis = trial.get("diagnosis", {})
    paired = [row for row in diagnosis.get("samples", []) if row["status"] == "paired"]
    if paired:
        result.update(paired_commits=len(paired),
                      median_server_fraction=median(row["server_fraction"] for row in paired),
                      median_outside_statement_ms=median(row["outside_statement_ns"] / 1e6 for row in paired),
                      end_times=diagnosis["end_times"], coverage=diagnosis["coverage"])
    return result


def review_pair(pair_dir, pair_number):
    """按实际执行顺序读取一对；计量、业务性能和目标事件的证据分别保存。"""
    if pair_number not in (1, 2):
        raise ValueError("009-1 包含第 1、2 对")
    base = pair_dir / "report"
    batch = read(base / "batch-summary.json")
    expected = ["reference", "diagnosis"] if pair_number == 1 else ["diagnosis", "reference"]
    order = [row["template"] for row in batch["attempts"]]
    reasons = []
    trials = {}
    delta = {}
    exit_path = pair_dir / "exit.status"
    code = int(exit_path.read_text()) if exit_path.is_file() else None
    if code != 0:
        reasons.append("missing_batch_exit" if code is None else "batch_exit_nonzero")
    if batch["status"] != "completed" or batch["stop_reason"]:
        reasons.append("batch_incomplete")
    if order != expected:
        reasons.append("pair_order_or_count")
    for row in batch["attempts"]:
        result = review_trial(base, row)
        name = row["template"]
        trials[name] = result
        if result["exit_status"] or result["invalid"]:
            reasons.append(f"{name}:invalid_trial")
        if {"correctness", "stock_buckets"} & set(result["failures"]):
            reasons.append(f"{name}:business_correctness")
        if result["review_errors"]:
            reasons.append(f"{name}:review_error")
        reasons.extend(f"{name}:{issue}" for issue in result.get("settings", {}).get("invalid", []))
    reference, diagnosis = trials.get("reference", {}), trials.get("diagnosis", {})
    if "settings" in reference and "settings" in diagnosis:
        for key in ("logical_sha256", "common_configuration_sha256", "jar_sha256", "agent_sha256"):
            if reference["settings"][key] != diagnosis["settings"][key]:
                reasons.append(f"pair_mismatch:{key}")
    if "business" in reference and "business" in diagnosis:
        for key in ("service_cpu_pct", "service_cpu_s_per_1000_grants", "terminal_p99_ms", "grant_tps"):
            a, b = reference["business"][key], diagnosis["business"][key]
            if a is not None and b is not None:
                delta[key] = b - a
    if diagnosis.get("diagnosis", {}).get("evidence_sufficient") is not True:
        reasons.append("diagnosis:target_evidence_insufficient")
    return {"pair": pair_number, "order": order, "exit_status": code, "can_continue": not reasons, "reasons": reasons,
            "reason": ", ".join(reasons) or "目标慢窗提交可逐笔拆分",
            "diagnosis_minus_reference": delta, "windows_by_arm": {name: window_metrics(trial)
                                                                  for name, trial in trials.items()}, "trials": trials}


def summarize(reviews):
    """同一个试次被重复提交时，只计入一个诊断窗。"""
    valid = [row for row in reviews if row["can_continue"]]
    origins = {row["trials"]["diagnosis"]["window"]["steady_start_ns"] for row in valid}
    settings = [row["trials"]["diagnosis"]["settings"] for row in valid]
    comparable = all(len({arm[key] for arm in settings}) == 1 for key in
                     ("logical_sha256", "common_configuration_sha256", "jar_sha256", "agent_sha256"))
    return {"reviewed_pairs": len(reviews), "quality_pairs": len(valid), "distinct_diagnostic_trials": len(origins),
            "evidence_replicated": len(origins) == 2 and [row["pair"] for row in valid] == [1, 2] and comparable,
            "reproduced_windows_by_arm": {arm: sum(row["windows_by_arm"].get(arm, {}).get("reproduced") is True
                                                   for row in reviews) for arm in ("reference", "diagnosis")},
            "business_passed_trials": sum(trial["business_passed"] is True for row in reviews
                                          for trial in row["trials"].values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="009-1 回收的任务目录")
    parser.add_argument("--out", type=Path, required=True, help="写出重算的完整回执")
    args = parser.parse_args()
    reviews = []
    errors = []
    for number in (1, 2):
        pair = args.archive / f"pair-{number:02d}"
        if (pair / "report/batch-summary.json").is_file():
            try:
                reviews.append(review_pair(pair, number))
            except (OSError, KeyError, ValueError, TypeError, RuntimeError) as error:
                errors.append(f"pair-{number:02d}: {error}")
    summary = summarize(reviews)
    status = args.archive / "exit.status"
    job = args.archive / "pairs.json"
    job_status = read(job)["status"] if job.is_file() else None
    job_exit = int(status.read_text()) if status.is_file() else None
    summary.update(job_status=job_status, job_exit_status=job_exit, review_errors=errors)
    args.out.write_text(json.dumps({"summary": summary, "pairs": reviews}, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(summary, ensure_ascii=False))
    return 0 if summary["evidence_replicated"] and job_status == "completed" and job_exit == 0 and not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
