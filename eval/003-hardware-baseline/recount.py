#!/usr/bin/env python3
"""按归档或当前判定口径复算稳态结果，并保留原报告。"""

import argparse
import json
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace

from capacity import measure, observe

POOL_REVIEW = Path(__file__).resolve().parents[1] / "005-grant-latency/pool-review.py"


def read(path):
    return json.loads(path.read_text())


def recount(archive, *, current_policy=False):
    measurement = archive.parent / "measurement.json"
    settings = read(measurement) if measurement.is_file() else {}
    warmup = settings.get("warmup_seconds", observe.WARMUP)
    steady = archive / "steady-summary.json"
    archived = {row["round"]: row for row in read(steady)["rounds"]} if steady.is_file() else {}
    results = []
    for original in read(archive / "summary.json")["rounds"]:
        # 002 在批次级 summary 中保存稳态行，逐轮 summary 仍是整轮回执。
        capacity_round = "label" in original
        name = original["label"] if capacity_round else original["round"]
        work = archive / name
        old = archived.get(name, original)
        version = old.get("steady_policy_version", settings.get("steady_policy_version", 1))
        if not current_policy and version not in (1, observe.STEADY_POLICY_VERSION):
            raise ValueError(f"{name} 的稳态判定口径版本 {version} 不受支持")
        legacy = version == 1 and not current_policy
        summary = original if capacity_round else read(work / "summary.json")
        config = read(work / "app-config.json")
        load = config["load"]
        options = SimpleNamespace(seconds=load["seconds"], claim_rate=load["claim_rate"],
                                  rate=config["effective_app"]["voucherx.claim.redis.tokens-per-second"]["value"],
                                  buckets=config["fixtures"]["buckets"],
                                  effective_app={key: item["value"] for key, item in config["effective_app"].items()})
        trial = SimpleNamespace(name=work.name, kind=config["kind"], options=options)
        if capacity_round:
            result = measure(work, trial, summary, warmup, legacy=legacy,
                             explore_cpu_boundary=legacy or settings.get("explore_cpu_boundary", False))
        else:
            result = observe.evaluate(work, trial, summary, old.get("mixed_throughput_reference_tps"),
                                      warmup=warmup, save=False, legacy=legacy)
        if not legacy:
            result.update({field: old[field] for field in ("otel", "logical_sha256", "pool_probe") if field in old})
            phase = settings.get("phase")
            if phase is not None:
                result["pool_probe"] = phase in ("lease-smoke", "lease-on")
            if result.get("pool_probe"):
                run_path(str(POOL_REVIEW))["score_probe"](work, result)
        elif not capacity_round and "otel" in old:
            result["otel"] = old["otel"]
        results.append(result)
    if any(row.get("steady_policy_version") for row in results):
        return observe.steady_report(results)
    return {"rounds": results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--current-policy", action="store_true", help="按当前容量压测手册复算到独立文件")
    args = parser.parse_args()
    result = recount(args.archive, current_policy=args.current_policy)
    with args.out.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
