#!/usr/bin/env python3
"""用 003 的逐轮原始证据复算稳态结果，并保留原报告。"""

import argparse
import json
from pathlib import Path
from types import SimpleNamespace

from capacity import measure


def read(path):
    return json.loads(path.read_text())


def recount(archive):
    measurement = archive.parent / "measurement.json"
    warmup = read(measurement)["warmup_seconds"] if measurement.is_file() else 30
    results = []
    for summary in read(archive / "summary.json")["rounds"]:
        work = archive / summary["label"]
        config = read(work / "app-config.json")
        load = config["load"]
        options = SimpleNamespace(seconds=load["seconds"], claim_rate=load["claim_rate"],
                                  rate=config["effective_app"]["voucherx.claim.redis.tokens-per-second"]["value"],
                                  buckets=config["fixtures"]["buckets"],
                                  effective_app={key: item["value"] for key, item in config["effective_app"].items()})
        trial = SimpleNamespace(name=work.name, kind=config["kind"], options=options)
        results.append(measure(work, trial, summary, warmup))
    return {"rounds": results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    result = recount(args.archive)
    with args.out.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
