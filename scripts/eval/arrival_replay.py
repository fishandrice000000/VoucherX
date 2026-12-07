"""读取冻结的逐笔起发时刻。请求号、账号及同刻顺序由整轮逻辑摘要共同核验。"""

import gzip
import hashlib
import json
from dataclasses import replace
from pathlib import Path

from experiment import fields, positive_integer


def read_arrivals(spec, config_path, seed):
    fields(spec, {"file", "sha256", "pacing_stage", "pacing_rate", "peak_redemption_rate"}, "rounds.arrivals")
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


def rows_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def redemption_overlay(reference, stages, warmup, warmup_rate, peak_rate, coupon_budget):
    """从已经通过整轮摘要校验的历史序列取出抢券，原样保留同刻抢券顺序。"""
    if not positive_integer(peak_rate) or not positive_integer(coupon_budget):
        raise ValueError("核销升档需要正整数峰值速率和预发券预算")
    phases = [("warmup", "warmup", 0, warmup, warmup_rate)]
    for stage in stages:
        rate = peak_rate if stage["role"] == "burst" else stage["redemption_rate"]
        phases.append((stage["name"], stage["role"], stage["start_seconds"], stage["seconds"], rate))
    count = sum(seconds * rate for _, _, _, seconds, rate in phases)
    if count > coupon_budget:
        raise ValueError(f"计划首次核销 {count} 笔，预发券只有 {coupon_budget} 张")
    claims = [row for row in reference.rows if row["kind"] == "claim"]
    redeems = []
    for phase, role, start, seconds, rate in phases:
        for index in range(seconds * rate):
            number = len(redeems) + 1
            redeems.append({"kind": "redeem", "phase": phase, "stage_role": role, "offset": start + index / rate,
                            "seq": number, "request_no": f"redeem-{number}", "coupon": number})
    # 所有档位使用同一合并规则，同刻先抢券。原历史计划的抢券相对顺序由稳定排序保留。
    rows = sorted([*claims, *redeems], key=lambda row: row["offset"])
    workload = replace(reference, rows=tuple(rows), redemption_coupons=coupon_budget, logical_sha256=rows_digest(rows))
    return workload, {"claim_sha256": rows_digest(claims), "redeem_sha256": rows_digest(redeems),
                      "planned_redemptions": count}
