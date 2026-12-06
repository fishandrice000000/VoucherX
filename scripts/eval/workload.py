"""按最终负载和夹具配置生成可复用的容量轮次逻辑请求。"""

from dataclasses import dataclass
from fractions import Fraction
import hashlib
import json
import random
import uuid


@dataclass(frozen=True)
class Workload:
    rows: tuple
    claim_users: int
    redemption_coupons: int
    quantity_per_activity: int
    logical_sha256: str


def capacity_workload(load, fixtures, kind, name, measurement=None, stages=None, claim_offsets=None):
    """以本轮固定种子安排行为，并在生成请求前核对所需账号预算。"""
    if stages is not None:
        return staged_workload(load, fixtures, kind, name, measurement, stages, claim_offsets)
    seconds = load["seconds"]
    claim_slots = range(seconds * load["claim_rate"]) if kind != "redeem" else range(0)
    if measurement is not None:
        ratio = Fraction(str(measurement["warmup_claim_rate_ratio"]))
        low_slots = measurement["warmup_low_rate_seconds"] * load["claim_rate"]
        # 在全速时刻网格中均匀保留低速段请求；半速与历史保留奇数原序号一致。
        claim_slots = tuple(index for index in claim_slots if index >= low_slots or
                            index * ratio.numerator // ratio.denominator !=
                            (index - 1) * ratio.numerator // ratio.denominator)
    claims = len(claim_slots)
    redemptions = seconds * load["redemption_rate"] if kind != "claim" else 0
    replay_count = int(claims * load["replay_share"])
    fresh_count = claims - replay_count
    distribution = fixtures["user_distribution"]
    claim_users = fresh_count if distribution == "unique" else (fixtures["claim_users"] if claims else 0)
    accounts = max(1, claim_users + redemptions)
    if accounts > fixtures["max_users"]:
        raise ValueError(f"{name} 需要 {accounts} 个账号，超过 fixtures.max_users")
    count = fixtures["activity_count"]
    buckets = fixtures["buckets"]
    quantity = fixtures["quantity_per_activity"] or max(2 * (fresh_count + redemptions), buckets)
    if quantity > 2**63 - 1:
        raise ValueError(f"{name} 计算得到的发行量超过 Java long 范围")
    hot_share = fixtures["hot_activity_share"]
    if kind == "redeem" and load["replay_share"]:
        raise ValueError(f"{name} 纯核销轮没有抢券请求可同号重放")

    rng = random.Random(load["seed"])
    user_order = None
    if measurement is not None and claim_users:
        user_order = list(range(1, claim_users + 1))
        random.Random(load["seed"]).shuffle(user_order)
    originals, rows = [], []
    hot_count = int(fresh_count * hot_share) if hot_share is not None else 0
    chosen_replays = 0
    used_accounts = set()
    activity_claims = {}
    for index, slot in enumerate(claim_slots):
        desired_replays = (index + 1) * replay_count // claims
        replay = desired_replays > chosen_replays
        if replay:
            identity = rng.choice(originals)
            chosen_replays += 1
        else:
            order = len(originals)
            if hot_share is None or count == 1:
                activity = 1 + order % count
            else:
                hot_so_far = (order + 1) * hot_count // fresh_count
                hot_before = order * hot_count // fresh_count
                activity = 1 if hot_so_far != hot_before else 2 + (order - hot_before) % (count - 1)
            if distribution == "unique":
                user = order + 1
            elif distribution == "round-robin":
                user = order % claim_users + 1
            else:
                user = rng.randint(1, claim_users)
            if user_order is not None:
                user = user_order[user - 1]
                if (activity, user) in used_accounts:
                    raise ValueError(f"{name} 的新申请在同一活动重复使用账号，稳态容量轮需要充足的不重复领券账号")
                used_accounts.add((activity, user))
                activity_claims[activity] = activity_claims.get(activity, 0) + 1
            identity = {"request_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)), "user": user,
                        "activity": activity, "logical_request": order + 1}
            originals.append(identity)
        offset = slot / load["claim_rate"]
        phase = "warmup" if measurement is not None and offset < measurement["warmup_seconds"] else "steady"
        rows.append({"kind": "claim", "phase": phase, "offset": offset,
                     "seq": index + 1, "buckets": buckets, "planned_replay": replay, **identity})

    for index in range(redemptions):
        number = index + 1
        offset = index / load["redemption_rate"]
        phase = "warmup" if measurement is not None and offset < measurement["warmup_seconds"] else "steady"
        rows.append({"kind": "redeem", "phase": phase, "offset": offset,
                     "seq": number, "request_no": f"redeem-{number}", "coupon": number})
    if measurement is not None and max([redemptions, *activity_claims.values()], default=0) > quantity:
        raise ValueError(f"{name} 的实际请求计划超过单活动库存，稳态容量轮需要充足库存")
    rng.shuffle(rows)
    rows.sort(key=lambda row: row["offset"])
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return Workload(tuple(rows), claim_users, redemptions, quantity, digest)


def staged_workload(load, fixtures, kind, name, measurement, stages, claim_offsets=None):
    """按各活动绝对速率生成阶段请求，整轮共享账号和券的实际预算。"""
    if measurement is None:
        raise ValueError(f"{name} 的阶段请求需要 measurement")
    if load["replay_share"]:
        raise ValueError(f"{name} 的阶段计划暂不支持同号重放，请将 load.replay_share 设为 0")
    claim_slots, redemption_slots = [], []
    warmup = measurement["warmup_seconds"]
    ratio = Fraction(str(measurement["warmup_claim_rate_ratio"]))
    low_slots = measurement["warmup_low_rate_seconds"] * load["claim_rate"]
    if kind != "redeem":
        for index in range(warmup * load["claim_rate"]):
            if (index < low_slots and index * ratio.numerator // ratio.denominator ==
                    (index - 1) * ratio.numerator // ratio.denominator):
                continue
            claim_slots.append((index / load["claim_rate"], "warmup", "warmup", None))
    if kind != "claim":
        redemption_slots.extend((index / load["redemption_rate"], "warmup", "warmup")
                                for index in range(warmup * load["redemption_rate"]))
    for stage in stages:
        start, duration = stage["start_seconds"], stage["seconds"]
        rates = stage.get("activity_rates")
        if claim_offsets is not None:
            claim_slots.extend((start + us / 1_000_000, stage["name"], stage["role"], None)
                               for us in claim_offsets[stage["name"]])
        elif rates is None:
            rate = stage["claim_rate"]
            claim_slots.extend((start + index / rate, stage["name"], stage["role"], None)
                               for index in range(duration * rate))
        else:
            for activity, rate in enumerate(rates, 1):
                claim_slots.extend((start + index / rate, stage["name"], stage["role"], activity)
                                   for index in range(duration * rate))
        rate = stage["redemption_rate"]
        redemption_slots.extend((start + index / rate, stage["name"], stage["role"])
                                for index in range(duration * rate))
    # 稳定排序保留同一时刻的活动顺序；最后的随机同刻次序仍由整轮固定种子决定。
    claim_slots.sort(key=lambda item: item[0])
    claims, redemptions = len(claim_slots), len(redemption_slots)
    fresh_count = claims
    distribution = fixtures["user_distribution"]
    claim_users = fresh_count if distribution == "unique" else (fixtures["claim_users"] if claims else 0)
    accounts = max(1, claim_users + redemptions)
    if accounts > fixtures["max_users"]:
        raise ValueError(f"{name} 需要 {accounts} 个账号，超过 fixtures.max_users")
    count, buckets = fixtures["activity_count"], fixtures["buckets"]
    quantity = fixtures["quantity_per_activity"] or max(2 * (fresh_count + redemptions), buckets)
    if quantity > 2**63 - 1:
        raise ValueError(f"{name} 计算得到的发行量超过 Java long 范围")
    rng = random.Random(load["seed"])
    user_order = list(range(1, claim_users + 1))
    random.Random(load["seed"]).shuffle(user_order)
    rows, used_accounts, activity_claims = [], set(), {}
    hot_share = fixtures["hot_activity_share"]
    # 未指定活动速率的阶段按公共活动画像分配，不受其他阶段的显式活动数量影响。
    implicit_count = sum(slot[3] is None for slot in claim_slots)
    hot_count = int(implicit_count * hot_share) if hot_share is not None else 0
    implicit_order = 0
    for index, (offset, phase, role, assigned_activity) in enumerate(claim_slots):
        activity = assigned_activity
        if activity is None:
            if hot_share is None or count == 1:
                activity = 1 + implicit_order % count
            else:
                hot_so_far = (implicit_order + 1) * hot_count // implicit_count
                hot_before = implicit_order * hot_count // implicit_count
                activity = 1 if hot_so_far != hot_before else 2 + (implicit_order - hot_before) % (count - 1)
            implicit_order += 1
        if distribution == "unique":
            user = index + 1
        elif distribution == "round-robin":
            user = index % claim_users + 1
        else:
            user = rng.randint(1, claim_users)
        user = user_order[user - 1]
        if (activity, user) in used_accounts:
            raise ValueError(f"{name} 的新申请在同一活动重复使用账号，阶段容量轮需要充足的不重复领券账号")
        used_accounts.add((activity, user))
        activity_claims[activity] = activity_claims.get(activity, 0) + 1
        identity = {"request_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)), "user": user,
                    "activity": activity, "logical_request": index + 1}
        rows.append({"kind": "claim", "phase": phase, "stage_role": role, "offset": offset,
                     "seq": index + 1, "buckets": buckets, "planned_replay": False,
                     "logical_activity": activity, **identity})
    for index, (offset, phase, role) in enumerate(redemption_slots, 1):
        rows.append({"kind": "redeem", "phase": phase, "stage_role": role, "offset": offset,
                     "seq": index, "request_no": f"redeem-{index}", "coupon": index})
    if max([redemptions, *activity_claims.values()], default=0) > quantity:
        raise ValueError(f"{name} 的实际请求计划超过单活动库存，阶段容量轮需要充足库存")
    rng.shuffle(rows)
    rows.sort(key=lambda row: row["offset"])
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return Workload(tuple(rows), claim_users, redemptions, quantity, digest)
