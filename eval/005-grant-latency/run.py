#!/usr/bin/env python3
"""采集 005 发券消费时间线，执行稳态判定和分组汇总。"""

import argparse
import json
import os
from pathlib import Path
from runpy import run_path
import signal
import subprocess
import sys
import threading
import time

import mysql_commit

EVAL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(EVAL / "003-hardware-baseline"))
import capacity
from capacity import observe, run, write_json

configuration_004 = run_path(str(EVAL / "004-otel-capacity/compare.py"))["configuration"]
collector = run_path(str(EVAL / "002-otel-impact/compare.py"))["collector"]
review_commits = run_path(str(Path(__file__).with_name("commit-review.py")))["read"]
score_probe = run_path(str(EVAL / "005-grant-latency/pool-review.py"))["score_probe"]
LOCK_QUERY = """
SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status
WHERE VARIABLE_NAME IN ('Innodb_row_lock_current_waits','Innodb_row_lock_waits','Innodb_row_lock_time')
UNION ALL
SELECT 'stock_bucket_wait_edges', COUNT(*) FROM performance_schema.data_lock_waits w
JOIN performance_schema.data_locks l ON l.ENGINE=w.ENGINE
  AND l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
WHERE l.OBJECT_SCHEMA='voucherx' AND l.OBJECT_NAME='stock_bucket';
"""
LEASE_DB_QUERY = """
SELECT JSON_OBJECT('type','lock','waiting_session',wt.PROCESSLIST_ID,'blocking_session',bt.PROCESSLIST_ID,
    'table',l.OBJECT_NAME,'index',l.INDEX_NAME,'waiting_key',l.LOCK_DATA,'blocking_key',b.LOCK_DATA)
FROM performance_schema.data_lock_waits w
JOIN performance_schema.data_locks l ON l.ENGINE=w.ENGINE AND l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
JOIN performance_schema.data_locks b ON b.ENGINE=w.ENGINE AND b.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID
LEFT JOIN performance_schema.threads wt ON wt.THREAD_ID=w.REQUESTING_THREAD_ID
LEFT JOIN performance_schema.threads bt ON bt.THREAD_ID=w.BLOCKING_THREAD_ID
WHERE l.OBJECT_SCHEMA='voucherx'
UNION ALL
SELECT JSON_OBJECT('type','wait_counter','event',EVENT_NAME,'count',COUNT_STAR,'time_ps',SUM_TIMER_WAIT)
FROM performance_schema.events_waits_summary_global_by_event_name
WHERE COUNT_STAR > 0 AND (EVENT_NAME LIKE 'wait/io/file/innodb/%'
    OR EVENT_NAME LIKE 'wait/io/file/sql/binlog%' OR EVENT_NAME LIKE '%commit%');
"""


def configuration(rate, concurrency, warmup, steady, ramp):
    old = configuration_004(rate, 70_000, .05, 1, "on", 128)
    tracing = old.split("[environment.otel]", 1)[1].split("[[rounds]]", 1)[0]
    tracing = tracing.replace("voucherx-004", "voucherx-005")
    base = capacity.configuration([rate], warmup + steady, 70_000, 64, 16, 32, 400, 1, False,
                                  ramp_seconds=ramp).split("[[rounds]]", 1)[0]
    rounds = []
    for i, threads in enumerate(concurrency, 1):
        rounds.append(f'''
[[rounds]]
name = "mix-{rate}-r{i}-c{threads}"
[rounds.load]
claim_rate = {rate}
[rounds.app]
"voucherx.claim.delivery.consumer-concurrency" = {threads}
[rounds.environment.otel]
enabled = true
''')
    return base + "\n[environment.otel]" + tracing + "".join(rounds)


def sample_app(app, broker):
    before = time.time_ns()
    status, result = app.request(f"/actuator/grantdiagnostics?broker={str(broker).lower()}", management=True)
    return {"started_ns": before, "observed_ns": time.time_ns(), "status": status, "data": result}


def collect_app(app, stop):
    with (app.work / "grant-diagnostics.jsonl").open("w", buffering=1) as output:
        index = 0
        while not stop.is_set():
            started = time.monotonic()
            broker_steps = max(1, round(getattr(app, "broker_interval_seconds", 1)
                                       / getattr(app, "application_interval_seconds", .25)))
            output.write(json.dumps(sample_app(app, broker=index % broker_steps == 0)) + "\n")
            index += 1
            stop.wait(max(0, getattr(app, "application_interval_seconds", .25) - (time.monotonic() - started)))


def collect_locks(app, stop):
    args, environment = app.services.mysql_command()
    with (app.work / "mysql-waits.jsonl").open("w", buffering=1) as output:
        while not stop.is_set():
            before = time.time_ns()
            started = time.monotonic()
            row = {"started_ns": before}
            try:
                result = run.command(*args, env=environment, check=False, input=LOCK_QUERY, timeout=2)
                if result.returncode == 0:
                    row["data"] = {key.lower(): int(value) for key, value in
                                   (line.split("\t") for line in result.stdout.splitlines())}
                else:
                    row["error"] = result.returncode
            except subprocess.TimeoutExpired:
                row["error"] = "timeout"
            if app.lease_experiment:
                try:
                    detail = run.command(*args, env=environment, check=False, input=LEASE_DB_QUERY, timeout=2)
                    if detail.returncode == 0:
                        row["mysql_detail"] = [json.loads(line) for line in detail.stdout.splitlines()]
                    else:
                        row["detail_error"] = detail.returncode
                except subprocess.TimeoutExpired:
                    row["detail_error"] = "timeout"
            output.write(json.dumps({**row, "observed_ns": time.time_ns()}) + "\n")
            stop.wait(max(0, getattr(app, "lock_interval_seconds", 1) - (time.monotonic() - started)))


class CommitServices(run.Services):
    """为 005-3 两组预分配相同的 MySQL 历史表容量。"""

    def container(self, role, *args, environment=None):
        if role == "mysql":
            args += ("--performance-schema-events-statements-history-long-size=30000",
                     "--performance-schema-events-waits-history-long-size=50000")
        return super().container(role, *args, environment=environment)


class DiagnosticApplication(run.Application):
    grant_probe = True
    lease_experiment = False
    pool_probe = False
    commit_probe = False
    claim_entry_details = False
    group_commit_chain = None
    mysql_sidecar = None
    sql_probe = False
    warmup = 90
    jvm_pauses = None
    driver_gc_disabled = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.commit_collector = None
        if self.grant_probe:
            self.settings.update({"management.endpoints.web.exposure.include": "health,metrics,grantdiagnostics",
                                  "voucherx.observation.grant-diagnostics": True})
        pauses_enabled = self.lease_experiment if self.jvm_pauses is None else self.jvm_pauses
        if pauses_enabled:
            self.flags.append(f"-Xlog:gc,safepoint:file={self.work / 'jvm-pauses.log'}:time,uptime,level,tags")
            self.metadata["jvm"] = self.flags
        if self.pool_probe:
            self.settings["management.endpoints.web.exposure.include"] += ",poolleases"
            self.settings["voucherx.observation.pool-leases"] = True
        if self.commit_probe:
            self.settings["voucherx.observation.pool-commit-details"] = True
        if self.claim_entry_details:
            self.settings["voucherx.observation.claim-entry-details"] = True
        if self.sql_probe:
            self.settings["voucherx.observation.grant-sql-details"] = True
        self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings, separators=(",", ":"))

    def start_commit_collection(self):
        """在预热前启动采集，结束时由应用上下文在排空后停止。"""
        ready = threading.Event()
        self.commit_stop = threading.Event()
        self.commit_collector = threading.Thread(target=mysql_commit.collect,
                                                  args=(self, self.commit_stop, ready), daemon=True)
        self.commit_collector.start()
        if not ready.wait(15) or not (self.work / "mysql-commits.jsonl").exists():
            raise RuntimeError("MySQL 提交采集未就绪")
        with (self.work / "mysql-commits.jsonl").open() as stream:
            if any(json.loads(line)["type"] == "error" for line in stream):
                raise RuntimeError("MySQL 提交采集初始化失败，请检查轮次原始回执")

    def __exit__(self, *args):
        try:
            sidecar_error = None
            if self.mysql_sidecar is not None:
                try:
                    self.mysql_sidecar.close()
                except (OSError, RuntimeError) as error:
                    sidecar_error = error
            if self.commit_collector is not None:
                self.commit_stop.set()
                self.commit_collector.join(17)
                if self.commit_collector.is_alive() and args[0] is None:
                    raise RuntimeError("MySQL 提交采集未退出")
            if args[0] is None:
                if self.grant_probe:
                    write_json(self.work / "grant-diagnostics-after.json", sample_app(self, broker=True))
                if self.pool_probe:
                    status, report = self.request("/actuator/poolleases", management=True)
                    if status != 200 or not isinstance(report, dict):
                        raise RuntimeError(f"连接借还回执读取失败 HTTP {status}")
                    write_json(self.work / "pool-leases.json", report)
                if sidecar_error is not None:
                    raise sidecar_error
        finally:
            super().__exit__(*args)


def observed_load(options, app, rows, seconds, during=None):
    def ready():
        sample = sample_app(app, broker=False)
        data = sample["data"] or {}
        expected = options.environment["rocketmq"]["read_queues"]
        return sample if sample["status"] == 200 and len(data.get("queues", ())) == expected else None

    if app.grant_probe:
        write_json(app.work / "grant-diagnostics-before.json", run.eventually(ready, 15))
    if app.mysql_sidecar is not None:
        app.mysql_sidecar.start()
    elif app.commit_probe:
        app.start_commit_collection()
    original_during = during

    def prepare_leases(starting):
        steady_start = time.time_ns() + round((starting + app.warmup - time.monotonic()) * 1e9)
        status, result = app.request("/actuator/poolleases", management=True, body={"steadyStartNs": steady_start})
        if status not in (200, 204) or not isinstance(result, dict):
            raise RuntimeError(f"连接探针对时失败 HTTP {status}")
        write_json(app.work / "pool-lease-clock.json", result)
        if original_during:
            original_during(starting)

    if app.pool_probe:
        during = prepare_leases
    stop = threading.Event()
    selected = ([collect_app] if app.grant_probe else [])
    if app.group_commit_chain:
        def collect_current(instance, stop_event):
            app.group_commit_chain["collect_current"](instance, stop_event, mysql_commit.MysqlClient)

        selected.extend([collect_current, run_path(str(EVAL / "009-commit-latency/chain_os.py"))["collect"]])
    if (app.grant_probe or app.lease_experiment) and app.mysql_sidecar is None:
        selected.append(collect_locks)
    collectors = [threading.Thread(target=collect, args=(app, stop), daemon=True) for collect in selected]
    try:
        for worker in collectors:
            worker.start()
        load = capacity.observe_without_driver_gc if app.driver_gc_disabled else observe.observe_load
        return load(options, app, rows, seconds, during)
    finally:
        stop.set()
        if app.mysql_sidecar is not None:
            app.mysql_sidecar.end_load()
        for worker in collectors:
            worker.join(5)


def schedule(db, options, warmup, phase):
    whole, steady, pairs = [], [], []
    digest = None
    for trial in options.rounds.values():
        digest = digest or trial.options.workload.logical_sha256
        if digest != trial.options.workload.logical_sha256:
            raise RuntimeError("本批各轮使用了不同的逻辑请求计划")
        with collector(db, trial.name):
            summary = run.run_round(db, trial)
        whole.append(summary)
        write_json(db.out / "summary.json", {"mode": "capacity", "rounds": whole, "baseline": [],
                                            "comparisons": {}, "thresholds": {}})
        result = capacity.measure(db.out / trial.name, trial, summary, warmup)
        if DiagnosticApplication.commit_probe:
            folder = db.out / trial.name
            try:
                commits = review_commits(folder)
                write_json(folder / "commit-review.json", commits)
                coverage = commits["paired_by_stage"]
                missing = sorted({"CLAIM_WRITE", "GRANT_WRITE", "REDEMPTION"} - coverage.keys())
                result["commit_diagnostics"] = {
                    "paired_by_stage": coverage, "pair_counts": commits["pair_counts"],
                    "coverage_gaps": len(commits["coverage_gaps"]), "missing_write_stages": missing,
                }
            except (OSError, KeyError, ValueError, TypeError) as error:
                result["commit_diagnostics"] = {"error": str(error)}
        result.update(otel=True, logical_sha256=digest, pool_probe=DiagnosticApplication.pool_probe)
        if result["pool_probe"]:
            score_probe(db.out / trial.name, result)
        write_json(db.out / trial.name / "steady-summary.json", result)
        steady.append(result)
        write_json(db.out / "steady-summary.json", observe.steady_report(steady))
        if phase == "compare" and len(steady) % 2 == 0:
            reference, experiment = sorted(steady[-2:], key=lambda row: row["consumer"])
            reference_valid, experiment_valid = not reference["invalid"], not experiment["invalid"]
            reference_p99, experiment_p99 = (row["terminal_p99_ms"] for row in (reference, experiment))
            pairs.append({
                "reference": reference["round"], "experiment": experiment["round"],
                "reference_valid": reference_valid, "experiment_valid": experiment_valid,
                "terminal_p99_delta_ms": (experiment_p99 - reference_p99
                                          if reference_valid and experiment_valid
                                          and reference_p99 is not None and experiment_p99 is not None else None),
            })
            write_json(db.out / "pairs.json", pairs)
        print(f"{trial.name} 发券 {result['grant_tps']:.2f}/s，终态 P99 {result['terminal_p99_ms']} ms，"
              f"判定 {result['invalid'] + result['failures'] or '通过'}", flush=True)
        if set(result["failures"]) & observe.CORRECTNESS_CHECKS or set(result["invalid"]) & {"wall_clock", "driver"}:
            raise RuntimeError("正确性、时钟或发生器证据不满足要求，终止后续轮次")
    if any(row["invalid"] for row in steady):
        raise RuntimeError("有轮次计量无效，详见稳态报告")
    if DiagnosticApplication.commit_probe and any(
            row["commit_diagnostics"].get("error") or row["commit_diagnostics"].get("missing_write_stages")
            for row in steady):
        raise RuntimeError("提交诊断未覆盖受理、发券及核销三类写事务，详见稳态报告")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--agent", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--phase", required=True, choices=("smoke", "diagnosis", "compare", "capacity",
                                                          "lease-smoke", "lease-off", "lease-on",
                                                          "commit-smoke", "commit-reference", "commit-diagnosis",
                                                          "sql-smoke", "sql-diagnosis"))
    args = parser.parse_args()
    rate, threads, warmup, steady, ramp = {
        "smoke": (100, [16], 15, 60, 0),
        "diagnosis": (260, [16], 90, 180, 45),
        "compare": (260, [16, 20, 20, 16, 16, 20], 90, 180, 45),
        "capacity": (270, [20, 20, 20], 90, 180, 45),
        "lease-smoke": (100, [16], 15, 60, 0),
        "lease-off": (260, [16], 90, 180, 45),
        "lease-on": (260, [16], 90, 180, 45),
        "sql-smoke": (100, [16], 15, 60, 0),
        "sql-diagnosis": (260, [16], 90, 180, 45),
        "commit-smoke": (100, [16], 15, 60, 0),
        "commit-reference": (260, [16], 90, 180, 45),
        "commit-diagnosis": (260, [16], 90, 180, 45),
    }[args.phase]
    config = args.out.parent / "effective.toml"
    with config.open("x") as target:
        target.write(configuration(rate, threads, warmup, steady, ramp))
    write_json(args.out.parent / "measurement.json", {"warmup_seconds": warmup, "steady_seconds": steady,
               "steady_policy_version": observe.STEADY_POLICY_VERSION,
               "half_claim_rate_seconds": ramp, "sample_rate": .05, "driver_cycle_gc_disabled": True,
               "phase": args.phase, "application_interval_ms": 250, "lock_and_broker_interval_ms": 1000})
    parse = run.arguments

    def arguments():
        options = parse(["--config", str(config), "--jar", str(args.jar),
                         "--agent", str(args.agent), "--out", str(args.out)])
        capacity.prepare_users(options, ramp)
        return options

    for signum in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, run.interrupted)
    run.arguments = arguments
    DiagnosticApplication.sql_probe = args.phase.startswith("sql-")
    DiagnosticApplication.lease_experiment = args.phase.startswith(("lease-", "commit-", "sql-"))
    DiagnosticApplication.pool_probe = DiagnosticApplication.lease_experiment and args.phase != "lease-off"
    DiagnosticApplication.commit_probe = DiagnosticApplication.sql_probe or args.phase in ("commit-smoke", "commit-diagnosis")
    DiagnosticApplication.warmup = warmup
    run.Application = DiagnosticApplication
    run.run_load = observed_load
    run.sample_admission = observe.observe
    if args.phase.startswith(("commit-", "sql-")):
        run.Services = CommitServices
    run.Services.snapshot = observe.observed_snapshot
    run.run_capacity = lambda db, options: schedule(db, options, warmup, args.phase)
    run.main()


if __name__ == "__main__":
    main()
