#!/usr/bin/env python3
"""采集 005 发券消费时间线，并沿用历史的稳态判定。"""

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


EVAL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(EVAL / "003-hardware-baseline"))
import capacity
from capacity import observe, run, write_json

configuration_004 = run_path(str(EVAL / "004-otel-capacity/compare.py"))["configuration"]
collector = run_path(str(EVAL / "002-otel-impact/compare.py"))["collector"]
LOCK_QUERY = """
SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status
WHERE VARIABLE_NAME IN ('Innodb_row_lock_current_waits','Innodb_row_lock_waits','Innodb_row_lock_time')
UNION ALL
SELECT 'stock_bucket_wait_edges', COUNT(*) FROM performance_schema.data_lock_waits w
JOIN performance_schema.data_locks l ON l.ENGINE=w.ENGINE
  AND l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
WHERE l.OBJECT_SCHEMA='voucherx' AND l.OBJECT_NAME='stock_bucket';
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
            output.write(json.dumps(sample_app(app, broker=index % 4 == 0)) + "\n")
            index += 1
            stop.wait(max(0, .25 - (time.monotonic() - started)))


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
            output.write(json.dumps({**row, "observed_ns": time.time_ns()}) + "\n")
            stop.wait(max(0, 1 - (time.monotonic() - started)))


class DiagnosticApplication(run.Application):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.settings.update({"management.endpoints.web.exposure.include": "health,metrics,grantdiagnostics",
                              "voucherx.observation.grant-diagnostics": True})
        self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings, separators=(",", ":"))

    def __exit__(self, *args):
        try:
            if args[0] is None:
                write_json(self.work / "grant-diagnostics-after.json", sample_app(self, broker=True))
        finally:
            super().__exit__(*args)


def observed_load(options, app, rows, seconds, during=None):
    def ready():
        sample = sample_app(app, broker=False)
        data = sample["data"] or {}
        return sample if sample["status"] == 200 and len(data.get("queues", ())) == 8 else None

    write_json(app.work / "grant-diagnostics-before.json", run.eventually(ready, 15))
    stop = threading.Event()
    collectors = [threading.Thread(target=collect, args=(app, stop), daemon=True)
                  for collect in (collect_app, collect_locks)]
    try:
        for worker in collectors:
            worker.start()
        return capacity.observe_without_driver_gc(options, app, rows, seconds, during)
    finally:
        stop.set()
        for worker in collectors:
            worker.join(5)


def schedule(db, options, warmup):
    whole, steady = [], []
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
        result.update(otel=True, logical_sha256=digest)
        result["service_cpu_s_per_1000_grants"] = (
            result["cpu"]["service"]["average_pct"] * .04 * result["duration"] * 1000 / result["confirmed_grants"]
            if result["confirmed_grants"] else None
        )
        write_json(db.out / trial.name / "steady-summary.json", result)
        steady.append(result)
        write_json(db.out / "steady-summary.json", {"rounds": steady})
        print(f"{trial.name} 发券 {result['grant_tps']:.2f}/s，终态 P99 {result['terminal_p99_ms']} ms，"
              f"判定 {result['invalid'] or result['failures'] or '通过'}", flush=True)
        if set(result["invalid"]) & {"correctness", "stock_buckets", "wall_clock", "driver"}:
            raise RuntimeError("正确性、时钟或发生器证据无效，终止后续轮次")
    if any(row["invalid"] for row in steady):
        raise RuntimeError("有轮次计量无效，详见稳态报告")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--agent", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--phase", required=True, choices=("smoke", "diagnosis", "compare", "capacity"))
    args = parser.parse_args()
    rate, threads, warmup, steady, ramp = {
        "smoke": (100, [16], 15, 60, 0),
        "diagnosis": (260, [16], 90, 180, 45),
        "compare": (260, [16, 20, 20, 16, 16, 20], 90, 180, 45),
        "capacity": (270, [20, 20, 20], 90, 180, 45),
    }[args.phase]
    config = args.out.parent / "effective.toml"
    with config.open("x") as target:
        target.write(configuration(rate, threads, warmup, steady, ramp))
    write_json(args.out.parent / "measurement.json", {"warmup_seconds": warmup, "steady_seconds": steady,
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
    run.Application = DiagnosticApplication
    run.run_load = observed_load
    run.sample_admission = observe.observe
    run.Services.snapshot = observe.observed_snapshot
    run.run_capacity = lambda db, options: schedule(db, options, warmup)
    run.main()


if __name__ == "__main__":
    main()
