"""把通用容量轮接入既有稳态采集、诊断和逐笔业务判定。"""

import argparse
from contextlib import nullcontext
from functools import partial
import gzip
import hashlib
import importlib
import json
import math
import os
from pathlib import Path
import re
from runpy import run_path
from statistics import median
import sys
from types import SimpleNamespace

from grant_pacing import pacing_stage, run_with_pacing
from scenario_analysis import evaluate_scenario, finalize_qualification


ROOT = Path(__file__).resolve().parents[2]
EVAL = ROOT / "eval"
AGENT_DROP = re.compile(r"BatchSpanProcessor dropped (\d+) span\(s\)|Dropped (\d+) spans", re.I)
AGENT_ERROR = re.compile(r"Failed to export (?:spans|telemetry)", re.I)


def components(runner=None):
    """加载历史采集实现，并使其引用当前入口使用的同一个运行器。"""
    if runner is not None:
        sys.modules["run"] = runner
    for folder in (EVAL / "005-grant-latency", EVAL / "003-hardware-baseline", EVAL / "002-otel-impact"):
        if str(folder) not in sys.path:
            sys.path.insert(0, str(folder))
    capacity = importlib.import_module("capacity")
    diagnostic = run_path(str(EVAL / "005-grant-latency/run.py"))
    tracing = run_path(str(EVAL / "002-otel-impact/check-traces.py"))
    return capacity, diagnostic, tracing


def validate_tracing(report, name, tracing):
    """流式核对 Agent 错误、Collector 收发计数和最终落盘 span 数。"""
    work = report / name
    folder = report / "collector" / name
    drops, errors = {}, []
    with (work / "app.log").open() as stream:
        for number, line in enumerate(stream, 1):
            if match := AGENT_DROP.search(line):
                drops[number] = int(match[1] or match[2])
            if AGENT_ERROR.search(line):
                errors.append(number)
    before = tracing["counters"](folder / "before.prom")
    after = tracing["counters"](folder / "after.prom")
    counts = {key: after[key] - before[key] for key in (
        "otelcol_receiver_accepted_spans", "otelcol_receiver_refused_spans",
        "otelcol_exporter_sent_spans", "otelcol_exporter_send_failed_spans",
    )}
    span_count = 0
    with gzip.open(folder / "traces.jsonl.gz", "rt") as stream:
        for line in stream:
            payload = json.loads(line)
            for resource in payload["resourceSpans"]:
                for scope in resource["scopeSpans"]:
                    span_count += len(scope["spans"])
    matched = (counts["otelcol_receiver_accepted_spans"] == counts["otelcol_exporter_sent_spans"] == span_count
               and not counts["otelcol_receiver_refused_spans"]
               and not counts["otelcol_exporter_send_failed_spans"])
    return {
        "collector_counts": counts, "span_count": span_count,
        "collector_counters_match_file": matched,
        "agent_queue_drop_log_count": len(drops), "agent_queue_dropped_spans_reported": sum(drops.values()),
        "agent_export_error_log_lines": errors,
        "valid": matched and not drops and not errors,
    }


def cpu_target(result, target):
    """按服务组平均 CPU 判断区间命中，计量无效和业务失败仍分别保留。"""
    if not target:
        return None
    value = result.get("cpu", {}).get("service", {}).get("average_pct")
    if type(value) not in (int, float) or not math.isfinite(value):
        return None
    return target.get("min_pct", 0) <= value <= target.get("max_pct", 100)


def report_results(rounds, observe):
    """旧轮次沿用历史汇总；场景按实际计划分组，以明确业务资格计算通过数。"""
    if not any("stage_results" in row for row in rounds):
        return observe.steady_report(rounds)
    legacy = [row for row in rounds if "stage_results" not in row]
    groups = observe.steady_report(legacy)["groups"] if legacy else []
    scenarios = {}
    for row in rounds:
        if "stage_results" not in row:
            continue
        configuration = {key: row.get(key) for key in (
            "round", "logical_sha256", "stages", "scenario", "measurement", "steady_thresholds",
            "buckets", "consumer", "ordinary_pool", "redemption_pool", "otel", "probes", "cpu_target")}
        digest = hashlib.sha256(json.dumps(configuration, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        scenarios.setdefault(digest, []).append(row)
    for digest, members in scenarios.items():
        valid = [row for row in members if not row["invalid"]]
        p99s = [row["terminal_p99_ms"] for row in valid if row.get("terminal_p99_ms") is not None]
        groups.append({
            "group": {"scenario": members[0]["round"], "configuration_sha256": digest,
                      "logical_sha256": members[0].get("logical_sha256")},
            "attempts": len(members), "valid_rounds": len(valid),
            "business_passed_rounds": sum(row.get("business_passed") is True for row in valid),
            "eligible_trials": sum(row.get("trial_eligible") is True for row in valid),
            "scenario_matched_rounds": sum(row.get("scenario_match") is True for row in valid),
            "recovery_confirmed_rounds": sum(row.get("recovery_confirmed") is True for row in valid),
            "whole_window_terminal_p99_median_ms": median(p99s) if p99s else None,
            "whole_window_terminal_p99_range_ms": [min(p99s), max(p99s)] if p99s else None,
            "rounds": [{key: row.get(key) for key in (
                "round", "invalid", "failures", "business_passed", "scenario_match", "recovery_confirmed",
                "trial_eligible", "qualification_status")} for row in members],
        })
    return {"rounds": rounds, "groups": groups}


def score_sql_review(work, result):
    """用归档的 SQL 子进程退出记录和诊断回执，统一运行与离线判定。"""
    reasons = []
    execution, review = {}, {}
    for name, target in (("sql-review-execution.json", execution), ("sql-review.json", review)):
        path = work / name
        if not path.is_file():
            reasons.append(f"missing:{name}")
            continue
        try:
            loaded = json.loads(path.read_text())
            if not isinstance(loaded, dict):
                raise ValueError("回执须为 JSON 对象")
            target.update(loaded)
        except (OSError, ValueError) as error:
            reasons.append(f"unreadable:{name}:{type(error).__name__}")
    status = execution.get("exit_status")
    if type(status) is not int or status != 0:
        reasons.append(f"exit_status:{status}")
    if review.get("attribution_usable") is not True:
        reasons.append("attribution_unusable")
    result["sql_diagnostics"] = {
        "exit_status": status, "attribution_usable": review.get("attribution_usable"),
        "valid": not reasons, "reasons": reasons,
        "stderr": execution.get("stderr", ""), "execution_error": execution.get("error"),
    }
    if reasons:
        result["invalid"] = sorted(set(result["invalid"]) | {"sql_details"})
        result["sql_review_error"] = "; ".join(reasons)
    finalize_qualification(result)


def evaluate_trial(report, trial, whole, loaded=None, *, include_sql=True):
    """从原始单轮证据复算指标和已启用探针，不写入输入归档。"""
    capacity, diagnostic, tracing = loaded or components()
    options = trial.options
    work = report / trial.name
    result = capacity.measure(work, trial, whole, options.measurement["warmup_seconds"])
    result.update(
        otel=trial.tracing, pool_probe=options.probes["pool_leases"], probes=options.probes,
        logical_sha256=getattr(options.workload, "logical_sha256", None),
        redemption_pool=options.effective_app["voucherx.redemption.database.maximum-pool-size"],
        cpu_target=options.targets.get("cpu"),
    )
    if any(value is None for value in result["service_cpu_segments_pct"]):
        result["invalid"].append("cpu_samples")
    result["cpu_band_passed"] = cpu_target(result, options.targets.get("cpu"))
    if getattr(options, "stages", None):
        evaluate_scenario(work, trial, whole, result, capacity.observe)
    if options.probes["pool_leases"]:
        diagnostic["score_probe"](work, result)
    if trial.tracing and options.environment["otel"]["traces_exporter"] == "otlp":
        try:
            result["otel_validation"] = validate_tracing(report, trial.name, tracing)
            if not result["otel_validation"]["valid"]:
                result["invalid"].append("otel")
        except (OSError, ValueError, KeyError, TypeError) as error:
            result["otel_validation"] = {"valid": False, "error": str(error)}
            result["invalid"].append("otel")
    if options.probes["commit_details"]:
        try:
            review = diagnostic["review_commits"](work)
            expected = {"CLAIM_WRITE", "GRANT_WRITE"} if trial.kind != "redeem" else set()
            if trial.kind != "claim":
                expected.add("REDEMPTION")
            missing = sorted(expected - review["paired_by_stage"].keys())
            result["commit_diagnostics"] = {
                "paired_by_stage": review["paired_by_stage"], "pair_counts": review["pair_counts"],
                "coverage_gaps": len(review["coverage_gaps"]), "missing_write_stages": missing,
            }
            # 目标窗实验在采集完整后逐窗核查并发写会话，整轮缺哪类样本仍记入回执。
            if missing and options.observation.get("commit_pairing_scope", "whole_round") == "whole_round":
                result["invalid"].append("commit_details")
        except (OSError, ValueError, KeyError, TypeError) as error:
            result["commit_diagnostics"] = {"error": str(error)}
            result["invalid"].append("commit_details")
    if include_sql and options.probes["sql_details"]:
        score_sql_review(work, result)
    result["invalid"] = sorted(set(result["invalid"]))
    return finalize_qualification(result)


def configure_runtime(options, runner):
    """为一个已解析的稳态试次安装采集实现，资源仍由原运行器统一创建和清理。"""
    if len(options.rounds) != 1:
        raise ValueError("稳态工作进程每次只执行一个试次")
    loaded = components(runner)
    capacity, diagnostic, _ = loaded
    base_services = runner.Services
    base_application = diagnostic["DiagnosticApplication"]
    selected = next(iter(options.rounds.values())).options
    full_chain = selected.observation.get("group_commit_chain")
    entry_details = selected.probes.get("claim_entry_details", False)
    isolated = selected.observation.get("isolated_mysql", False)
    if isolated:
        sys.path.insert(0, str(EVAL / "012-claim-entry-latency"))
        from entry_capture import Collector
    clocks = run_path(str(EVAL / "009-commit-latency/chain_mysql.py")) if full_chain or entry_details else None
    chain = clocks if full_chain or (isolated and entry_details) else None

    class MeasuredServices(base_services):
        """为本试次设置显式 MySQL 观测容量。"""

        def container(self, role, *args, environment=None):
            if role == "mysql":
                args += tuple(f"--performance-schema-{key.replace('_', '-')}={value}"
                              for key, value in options.mysql.items())
                if chain:
                    args += chain["startup_args"]()
                elif entry_details:
                    args += (f"--performance-schema-instrument={clocks['WAIT_CLOCK']}=ON",)
            return super().container(role, *args, environment=environment)

    class MeasuredApplication(base_application):
        """按该轮有效配置启停探针和日志。"""

        def __init__(self, services, work, trial, *args, **kwargs):
            settings = trial.options
            probes = settings.probes
            self.grant_probe = probes["grant"]
            self.pool_probe = probes["pool_leases"]
            self.commit_probe = probes["commit_details"]
            self.claim_entry_details = entry_details
            self.wait_causes = settings.observation.get("wait_causes", False) and entry_details
            self.commit_wait_clock = clocks["WAIT_CLOCK"] if clocks else None
            self.group_commit_chain = None if isolated else chain
            self.group_commit_window_start_s = settings.observation.get("group_commit_window_start_s", 115)
            self.sql_probe = probes["sql_details"]
            self.lease_experiment = self.pool_probe
            self.jvm_pauses = probes["jvm_pauses"]
            self.warmup = settings.measurement["warmup_seconds"]
            if settings.observation.get("redo_lsn"):
                observer = run_path(str(EVAL / "009-commit-latency/redo_lsn.py"))["RedoLsnObserver"]
                self.redo_lsn = observer(work, self.warmup, self.group_commit_window_start_s)
            self.driver_gc_disabled = settings.observation.get("driver_gc_disabled", True)
            self.application_interval_seconds = settings.observation.get("application_interval_ms", 250) / 1000
            self.lock_interval_seconds = settings.observation.get("lock_interval_ms", 1000) / 1000
            self.broker_interval_seconds = settings.observation.get("broker_interval_ms", 1000) / 1000
            super().__init__(services, work, trial, *args, **kwargs)
            if pacing_stage(settings.stages):
                self.settings["management.endpoints.web.exposure.include"] += ",grantpacing"
                self.settings["voucherx.eval.grant-pacing"] = True
                self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings, separators=(",", ":"))
            self.mysql_sidecar = Collector(self, settings.stages, options.cpu) if isolated else None

    def schedule(db, selected):
        trial = next(iter(selected.rounds.values()))
        setting = trial.options
        collector = (diagnostic["collector"](db, trial.name)
                     if trial.tracing and setting.environment["otel"]["traces_exporter"] == "otlp"
                     else nullcontext())
        with collector:
            whole = runner.run_round(db, trial)
        runner.write_json(db.out / "summary.json", {
            "mode": "capacity", "rounds": [whole], "baseline": [], "comparisons": {},
            "thresholds": setting.steady_thresholds,
        })
        # SQL 复算读取本轮稳态回执；先保存基础评分，再把子进程证据纳入最终评分。
        result = evaluate_trial(db.out, trial, whole, loaded, include_sql=False)
        runner.write_json(db.out / trial.name / "steady-summary.json", result)
        runner.write_json(db.out / "steady-summary.json", report_results([result], capacity.observe))
        timeline = run_path(str(EVAL / "005-grant-latency/timeline.py"))
        if setting.probes["grant"]:
            row = timeline["analyze"](db.out, result, setting.measurement["warmup_seconds"], [], True)
            runner.write_json(db.out.parent / "timeline.json", {
                "rounds": [row], "full_rate_start_second": setting.measurement["warmup_low_rate_seconds"]
                - setting.measurement["warmup_seconds"],
            })
        if setting.probes["commit_details"]:
            try:
                runner.write_json(db.out / trial.name / "commit-review.json",
                                  diagnostic["review_commits"](db.out / trial.name))
            except (OSError, ValueError, KeyError, TypeError):
                pass  # 逐轮稳态回执已保留同一次复算的失败原因。
        if setting.probes["sql_details"]:
            python = os.environ.get("VOUCHERX_OTEL_PYTHON", str(Path.home() / ".venvs/voucherx-otel-analysis/bin/python"))
            command = [python, "-B", str(EVAL / "005-grant-latency/sql-review.py"), str(db.out / trial.name),
                       "--out", str(db.out / trial.name / "sql-review.json")]
            if setting.probes["grant"]:
                command.extend(("--timeline", str(db.out.parent / "timeline.json")))
            try:
                completed = runner.command(*command, check=False)
                execution = {"exit_status": completed.returncode, "stderr": completed.stderr[-4000:]}
            except OSError as error:
                execution = {"exit_status": None, "error": str(error)}
            runner.write_json(db.out / trial.name / "sql-review-execution.json", execution)
            score_sql_review(db.out / trial.name, result)
            runner.write_json(db.out / trial.name / "steady-summary.json", result)
            runner.write_json(db.out / "steady-summary.json", report_results([result], capacity.observe))
        print(f"{trial.name} CPU={result['cpu']['service']['average_pct']:.2f}% "
              f"TPS={result['grant_tps']:.2f} 终态P99={result['terminal_p99_ms']} "
              f"invalid={result['invalid']} failures={result['failures']} "
              f"cpu_band_passed={result['cpu_band_passed']}", flush=True)
        if result["invalid"] or set(result["failures"]) & capacity.observe.CORRECTNESS_CHECKS:
            raise RuntimeError("试次计量无效或正确性检查失败，详见稳态回执")

    runner.Services = MeasuredServices
    runner.Services.snapshot = capacity.observe.observed_snapshot
    runner.Application = MeasuredApplication
    runner.run_load = partial(run_with_pacing, diagnostic["observed_load"])
    runner.sample_admission = capacity.observe.observe
    runner.run_capacity = schedule
    runner.write_json(options.out.parent / "measurement.json", {
        **selected.measurement, "half_claim_rate_seconds": selected.measurement["warmup_low_rate_seconds"],
        "steady_policy_version": capacity.observe.STEADY_POLICY_VERSION,
        "probes": selected.probes, "targets": selected.targets,
        "driver_cycle_gc_disabled": selected.observation.get("driver_gc_disabled", True),
        **({"stages": selected.stages, "scenario": selected.scenario} if getattr(selected, "stages", None) else {}),
    })


def recount(report):
    """读取新入口归档的有效配置，复算各轮稳态、CPU 和采集完整性。"""
    loaded = components()
    results = []
    for whole in json.loads((report / "summary.json").read_text())["rounds"]:
        name = whole["label"]
        config = json.loads((report / name / "app-config.json").read_text())
        effective = {key: value["value"] for key, value in config["effective_app"].items()}
        options = SimpleNamespace(
            seconds=config["load"]["seconds"], claim_rate=config["load"]["claim_rate"],
            rate=effective["voucherx.claim.redis.tokens-per-second"], buckets=config["fixtures"]["buckets"],
            effective_app=effective, environment=config["run_environment"], observation=config["observation"],
            measurement=config["measurement"], probes=config["probes"], targets=config["targets"],
            steady_thresholds=config["steady_thresholds"],
            stages=config.get("stages", []), scenario=config.get("scenario", {}), arrivals=config.get("arrivals", {}),
            workload=SimpleNamespace(logical_sha256=config["logical_sha256"]),
        )
        trial = SimpleNamespace(name=name, kind=config["kind"], options=options,
                                tracing=config["run_environment"]["otel"]["enabled"])
        results.append(evaluate_trial(report, trial, whole, loaded))
    return report_results(results, loaded[0].observe)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="从通用容量归档独立复算稳态回执")
    parser.add_argument("report", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    result = recount(args.report.resolve())
    with args.out.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
