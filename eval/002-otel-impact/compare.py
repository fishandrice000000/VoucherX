#!/usr/bin/env python3
"""在 001 的混合负载上配对测量 OTel 的开销。"""

from contextlib import contextmanager
from pathlib import Path
import os
import re
import signal
from urllib.error import URLError
from urllib.request import urlopen

import observe
from observe import run, write_json

COLLECTOR_IMAGE = (
    "otel/opentelemetry-collector-contrib"
    "@sha256:1ab0baba0ee3695d823c46653d8a6e8894896e668ce8bd7ebe002e948d827bc7"
)
COLLECTOR_CPUS = "10-11"
METRICS_URL = "http://127.0.0.1:18888/metrics"
PURE_REFERENCE = {75: 4498 / 60, 100: (5996 + 5996 + 5998) / 180}
METRICS = (
    "grant_tps", "entry_p99_ms", "terminal_p99_ms", "redemption_p99_ms",
    "pending_peak", "oldest_pending_peak_s", "drain_confirmed_upper_s",
)


def collector_metrics():
    try:
        with urlopen(METRICS_URL, timeout=2) as response:
            body = response.read().decode()
            return body if "otelcol_process_uptime" in body else None
    except (OSError, URLError):
        return None


@contextmanager
def collector(db, name):
    work = db.out / "collector" / name
    work.mkdir(parents=True)
    cfg = (Path(__file__).resolve().parent / "collector.yaml").resolve()
    container = db.name("collector")
    selected = getattr(getattr(db, "cpu", None), "collector", None)
    collector_cpus = run.cpu_list(selected) if selected else COLLECTOR_CPUS
    if collector_metrics():
        raise RuntimeError(f"Collector 的指标地址已被占用 {METRICS_URL}")
    db.docker("run", "-d", "--pull=never", "--name", container, "--network", "host",
              "--cpuset-cpus", collector_cpus, "--user", f"{os.getuid()}:{os.getgid()}",
              "-v", f"{cfg}:/etc/otelcol-contrib/config.yaml:ro", "-v", f"{work}:/data",
              COLLECTOR_IMAGE)
    try:
        (work / "before.prom").write_text(run.eventually(collector_metrics, 12))
        pid = int(db.docker("inspect", "-f", "{{.State.Pid}}", container).stdout)
        mask = run.cpu_list(os.sched_getaffinity(pid))
        if mask != collector_cpus:
            raise RuntimeError(f"Collector 实际 CPU 掩码为 {mask}")
        write_json(work / "runtime.json", {"image": COLLECTOR_IMAGE, "effective_cpus": mask, "pid": pid})
        yield work
        (work / "after.prom").write_text(run.eventually(collector_metrics, 3))
    finally:
        db.docker("stop", "-t", "10", container, check=False, timeout=15)
        logs = db.docker("logs", container, check=False)
        (work / "collector.log").write_text(logs.stdout + logs.stderr)
        db.docker("rm", "-f", container, check=False)
        traces = work / "traces.jsonl"
        if traces.is_file():
            run.command("gzip", "-1", str(traces), timeout=120)


def pair_result(off, on):
    delta = {metric: on[metric] - off[metric] for metric in METRICS
             if off[metric] is not None and on[metric] is not None}
    for group in ("service", "driver"):
        delta[f"{group}_cpu_pct_points"] = (
            on["cpu"][group]["average_pct"] - off["cpu"][group]["average_pct"]
        )
    delta["java_cpu_single_core_pct_points"] = (
        on["cpu"]["process_single_core_pct"]["java"] - off["cpu"]["process_single_core_pct"]["java"]
    )
    return {"off": off["round"], "on": on["round"], "delta_on_minus_off": delta,
            "throughput_retained": on["grant_tps"] / off["grant_tps"] if off["grant_tps"] else None}


def schedule(db, options):
    completed, pairs, plan_hashes, by_name = [], [], {}, {}
    for trial in options.rounds.values():
        rate = trial.options.claim_rate
        digest = trial.options.workload.logical_sha256
        if plan_hashes.setdefault(rate, digest) != digest:
            raise RuntimeError(f"{rate}/s 的逻辑请求计划不一致")
        name = trial.name
        match = re.fullmatch(r"mix-(75|100)-p([1-3])-(on|off)", name)
        if not match or int(match[1]) != rate or trial.tracing != (match[3] == "on"):
            raise ValueError(f"轮次负载或 Agent 设置与名字不一致 {name}")
        with collector(db, name):
            summary = run.run_round(db, trial)
        result = observe.evaluate(db.out / name, trial, summary, PURE_REFERENCE[rate])
        result["otel"] = trial.tracing
        completed.append(result)
        by_name[name] = result
        write_json(db.out / "summary.json", {"mode": "capacity", "rounds": completed,
                                            "baseline": [], "comparisons": {}, "thresholds": {}})
        write_json(db.out / "steady-summary.json", observe.steady_report(completed))
        print(f"稳态 {name} 发券 {result['grant_tps']:.2f}/s 终态 P99 {result['terminal_p99_ms']} ms "
              f"判定 {result['invalid'] + result['failures'] or '通过'}", flush=True)
        if result["invalid"] or set(result["failures"]) & observe.CORRECTNESS_CHECKS:
            raise RuntimeError(f"{name} 业务正确性或计量证据不满足要求")
        pair = f"mix-{rate}-p{match[2]}"
        if pair + "-off" in by_name and pair + "-on" in by_name:
            pairs.append(pair_result(by_name[pair + "-off"], by_name[pair + "-on"]))
            write_json(db.out / "pairs.json", pairs)


if __name__ == "__main__":
    for signum in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, run.interrupted)
    run.run_load = observe.observe_load
    run.sample_admission = observe.observe
    run.Services.snapshot = observe.observed_snapshot
    run.run_capacity = schedule
    run.main()
