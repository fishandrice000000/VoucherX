"""按最终负载和夹具配置生成可复用的容量轮次逻辑请求。"""

from dataclasses import dataclass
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


def capacity_workload(load, fixtures, kind, name):
    """以本轮固定种子安排行为，并在生成请求前核对所需账号预算。"""
    seconds = load["seconds"]
    claims = seconds * load["claim_rate"] if kind != "redeem" else 0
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
    originals, rows = [], []
    hot_count = int(fresh_count * hot_share) if hot_share is not None else 0
    chosen_replays = 0
    for index in range(claims):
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
            identity = {"request_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)), "user": user,
                        "activity": activity, "logical_request": order + 1}
            originals.append(identity)
        rows.append({"kind": "claim", "phase": "steady", "offset": index / load["claim_rate"],
                     "seq": index + 1, "buckets": buckets, "planned_replay": replay, **identity})

    for index in range(redemptions):
        number = index + 1
        rows.append({"kind": "redeem", "phase": "steady", "offset": index / load["redemption_rate"],
                     "seq": number, "request_no": f"redeem-{number}", "coupon": number})
    rng.shuffle(rows)
    rows.sort(key=lambda row: row["offset"])
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return Workload(tuple(rows), claim_users, redemptions, quantity, digest)
