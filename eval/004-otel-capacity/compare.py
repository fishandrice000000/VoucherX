#!/usr/bin/env python3
"""在 003 的稳态混合负载上配对测量追踪开销。"""

import argparse
from pathlib import Path
from runpy import run_path
import signal
import sys

EXPERIMENTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(EXPERIMENTS / name) for name in ("003-hardware-baseline", "002-otel-impact")]
import capacity
from capacity import observe, run, write_json

otel = run_path(str(EXPERIMENTS / "002-otel-impact/compare.py"))
WARMUP, STEADY, RAMP = 90, 180, 45


def configuration(rate, accounts, sampling, repetitions, group, concurrency):
    base = capacity.configuration([rate], WARMUP + STEADY, accounts, 64, 16, 32, 400, 1, False,
                                  ramp_seconds=RAMP).split("[[rounds]]", 1)[0]
    base = base.replace("concurrency = 128", f"concurrency = {concurrency}")
    common = '''
[environment.otel]
enabled = false
service_name = "voucherx-004"
sampler = "always_on"
traces_exporter = "otlp"
metrics_exporter = "none"
logs_exporter = "none"
protocol = "http/protobuf"
endpoint = "http://127.0.0.1:14318"
bsp_schedule_delay_ms = 200
'''
    if 0 < sampling < 1:
        common = common.replace('sampler = "always_on"', f'sampler = "parentbased_traceidratio"\nsampler_arg = {sampling}')
    rounds = []
    for pair in range(1, repetitions + 1):
        if group == "paired":
            order = (False, True) if pair % 2 else (True, False)
        else:
            order = (group == "on",)
        for enabled in order:
            suffix = "on" if enabled else "off"
            rounds.append(f'''
[[rounds]]
name = "mix-{rate}-p{pair}-{suffix}"
[rounds.load]
claim_rate = {rate}
[rounds.environment.otel]
enabled = {str(enabled).lower()}
''')
    return base + common + "".join(rounds)


def schedule(db, options, stop_on_failure=False):
    whole, steady, pairs = [], [], []
    by_name = {}
    expected_hash = None
    for trial in options.rounds.values():
        digest = trial.options.workload.logical_sha256
        expected_hash = expected_hash or digest
        if digest != expected_hash:
            raise RuntimeError(f"配对的逻辑计划不一致 {trial.name}")
        with otel["collector"](db, trial.name):
            summary = run.run_round(db, trial)
        whole.append(summary)
        write_json(db.out / "summary.json", {"mode": "capacity", "rounds": whole, "baseline": [],
                                            "comparisons": {}, "thresholds": {}})
        result = capacity.measure(db.out / trial.name, trial, summary, WARMUP)
        result["otel"] = trial.tracing
        result["logical_sha256"] = digest
        write_json(db.out / trial.name / "steady-summary.json", result)
        steady.append(result)
        by_name[trial.name] = result
        write_json(db.out / "steady-summary.json", observe.steady_report(steady))
        name = trial.name.rsplit("-", 1)[0]
        off, on = (by_name.get(f"{name}-{mode}") for mode in ("off", "on"))
        if off and on:
            off_valid, on_valid = not off["invalid"], not on["invalid"]
            pair = otel["pair_result"](off, on) if off_valid and on_valid else {
                "off": off["round"], "on": on["round"], "delta_on_minus_off": {}, "throughput_retained": None,
            }
            pair.update(off_valid=off_valid, on_valid=on_valid)
            pairs.append(pair)
            write_json(db.out / "pairs.json", pairs)
        print(f"稳态 {trial.name} 发券 {result['grant_tps']:.2f}/s 服务组 CPU "
              f"{result['cpu']['service']['average_pct']:.2f}% 终态 P99 {result['terminal_p99_ms']} ms "
              f"判定 {result['invalid'] + result['failures'] or '通过'}", flush=True)
        if set(result["failures"]) & observe.CORRECTNESS_CHECKS or "wall_clock" in result["invalid"]:
            raise RuntimeError(f"{trial.name} 的业务正确性或墙钟证据不满足要求")
        if stop_on_failure and (result["invalid"] or result["failures"]):
            break
    if any(row["invalid"] for row in steady):
        raise RuntimeError("存在计量无效的轮次，详见稳态报告")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--agent", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--rate", type=int, default=240)
    parser.add_argument("--accounts", type=int, default=60_000)
    parser.add_argument("--concurrency", type=int, default=128)
    parser.add_argument("--sampling", type=float, default=1)
    parser.add_argument("--group", choices=("paired", "off", "on"), default="paired")
    parser.add_argument("--repeat", type=int, default=3, choices=(1, 3))
    parser.add_argument("--stop-on-failure", action="store_true")
    args = parser.parse_args()
    if not 0 < args.sampling <= 1:
        parser.error("--sampling 须在 (0, 1] 内")
    if args.stop_on_failure and args.group == "paired":
        parser.error("配对组须跑完，--stop-on-failure 仅用于单组探测")
    config = args.out.parent / "effective.toml"
    document = configuration(args.rate, args.accounts, args.sampling, args.repeat, args.group, args.concurrency)
    with config.open("x") as stream:
        stream.write(document)
    write_json(args.out.parent / "measurement.json", {"warmup_seconds": WARMUP, "half_claim_rate_seconds": RAMP,
                                                      "steady_seconds": STEADY, "driver_cycle_gc_disabled": True,
                                                      "steady_policy_version": observe.STEADY_POLICY_VERSION,
                                                      "sample_rate": args.sampling})
    parse_arguments = run.arguments

    def arguments():
        options = parse_arguments(["--config", str(config), "--jar", str(args.jar),
                                   "--agent", str(args.agent), "--out", str(args.out)])
        capacity.prepare_users(options, RAMP)
        return options

    for signum in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, run.interrupted)
    run.arguments = arguments
    run.run_load = capacity.observe_without_driver_gc
    run.sample_admission = observe.observe
    run.Services.snapshot = observe.observed_snapshot
    run.run_capacity = lambda db, options: schedule(db, options, args.stop_on_failure)
    run.main()


if __name__ == "__main__":
    main()
