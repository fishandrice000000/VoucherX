"""离线生成六号场景的逐笔计划。只写新目录，不启动服务或发生器。"""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import random
import tomllib

from arrival_replay import regular_offsets
from scenario_config import offset_stages, stage_settings
from workload import staged_workload


ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "eval/013-admission-rate/013-17.toml"
SEEDS = (131701, 131702, 131703)
BANDS = (("low", 60, 20, 40, 120, 180), ("near", 60, 20, 40, 200, 240),
         ("busy", 50, 15, 35, 260, 300), ("spike", 10, 3, 7, 330, 350))


def traffic(seed):
    profile = random.Random(seed)
    segments = []
    for band, total, lo, hi, rate_lo, rate_hi in BANDS:
        length = profile.randint(lo, hi)
        for seconds in (length, total - length):
            segments.append({"band": band, "seconds": seconds, "rate": profile.randint(rate_lo, rate_hi)})
    while True:
        profile.shuffle(segments)
        if all(a["band"] != b["band"] for a, b in zip(segments, segments[1:])):
            break

    arrivals = random.Random(f"arrival/{seed}")
    offsets, start = [], 0
    for segment in segments:
        segment["start_seconds"] = start
        width = segment["seconds"] * 1_000_000
        times = sorted(arrivals.randrange(width) for _ in range(segment["rate"] * segment["seconds"]))
        offsets.extend(start * 1_000_000 + us for us in times)
        start += segment["seconds"]
    return segments, offsets


def freeze(seed, config):
    segments, times = traffic(seed)
    pacing = random.Random(f"pacing/{seed}")
    begin = pacing.randint(35, 75)
    end = begin + pacing.randint(45, 65)
    stages, offsets = [], {}
    for name, left, right in (("before", 0, begin), ("event", begin, end), ("after", end, 180)):
        offsets[name] = [t - left * 1_000_000 for t in times if left * 1_000_000 <= t < right * 1_000_000]
        stages.append({"name": name, "seconds": right - left, "role": "burst", "grant_rate_min": 0,
                       "redemption_rate": 10})
    stages.append({"name": "valley", "seconds": 60, "role": "recovery", "redemption_rate": 10})
    offsets["valley"] = list(range(0, 60_000_000, 10_000))

    load = {**config["load"], "seed": seed}
    fixtures = {"hot_activity_share": None, **config["fixtures"]}
    measurement = config["measurement"]
    scored = offset_stages(stage_settings(stages, fixtures, "mixed", "六号场景", offsets),
                           measurement["warmup_seconds"])
    workload = staged_workload(load, fixtures, "mixed", "六号场景", measurement, scored, offsets)
    return {"version": 1, "seed": seed, "segments": segments, "stages": stages,
            "claim_offsets_us": offsets, "regular_offsets_us": regular_offsets(workload),
            "logical_sha256": workload.logical_sha256}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="写入冻结计划的新目录")
    parser.add_argument("--seed", type=int, nargs="+", default=SEEDS,
                        help="指定一个或多个种子，默认复建 013-17 的三个种子")
    args = parser.parse_args()
    config = tomllib.loads(CONFIG.read_text())
    args.output.mkdir(parents=True, exist_ok=False)
    for seed in args.seed:
        plan = freeze(seed, config)
        raw = json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()
        path = args.output / f"{seed}.json.gz"
        with path.open("xb") as out, gzip.GzipFile(filename="", fileobj=out, mode="wb", mtime=0) as zipped:
            zipped.write(raw)
        print(seed, hashlib.sha256(raw).hexdigest(), plan["logical_sha256"])


if __name__ == "__main__":
    main()
