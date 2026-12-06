"""读取冻结的逐笔起发时刻。请求号、账号及同刻顺序由整轮逻辑摘要共同核验。"""

import gzip
import hashlib
import json
from pathlib import Path

from experiment import fields, positive_integer


def read_arrivals(spec, config_path, seed):
    fields(spec, {"file", "sha256", "pacing_stage", "pacing_rate"}, "rounds.arrivals")
    if not config_path or not isinstance(spec.get("file"), str):
        raise ValueError("arrivals.file 需要配置文件旁的请求计划")
    path = Path(config_path).parent / spec["file"]
    raw = gzip.decompress(path.read_bytes())
    if hashlib.sha256(raw).hexdigest() != spec.get("sha256"):
        raise ValueError(f"{path.name} 的请求计划摘要不符")
    plan = json.loads(raw)
    if plan["version"] != 1 or plan["seed"] != seed:
        raise ValueError(f"{path.name} 的请求计划版本或种子不符")
    stages = plan["stages"]
    offsets = plan["claim_offsets_us"]
    if set(offsets) != {stage["name"] for stage in stages}:
        raise ValueError("逐笔抢券计划的阶段不完整")
    for stage in stages:
        times = offsets[stage["name"]]
        if (not isinstance(times, list) or not positive_integer(stage["seconds"])
                or any(type(t) is not int or not 0 <= t < stage["seconds"] * 1_000_000 for t in times)
                or any(a > b for a, b in zip(times, times[1:]))):
            raise ValueError(f"{stage['name']} 的起发时刻越界或无序")
    if "pacing_stage" in spec or "pacing_rate" in spec:
        chosen = [s for s in stages if s["name"] == spec.get("pacing_stage")]
        if len(chosen) != 1 or not positive_integer(spec.get("pacing_rate")):
            raise ValueError("发券降级需要有效的 pacing_stage 和 pacing_rate")
        chosen[0]["grant_pacing_rate"] = spec["pacing_rate"]
    return plan


def regular_offsets(workload):
    """取计划原点起算的预热抢券和全程核销时刻，单位微秒。"""
    warmup, redemptions = [], []
    for row in workload.rows:
        if row["kind"] == "redeem":
            redemptions.append(round(row["offset"] * 1_000_000))
        elif row["phase"] == "warmup":
            warmup.append(round(row["offset"] * 1_000_000))
    return {"warmup_claim": warmup, "redeem": redemptions}
