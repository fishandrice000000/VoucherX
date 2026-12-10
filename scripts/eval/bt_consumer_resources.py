"""按试次配置核对 SDK 订阅、八队列和物理连接池，兼容早期共享组原件。"""

PLATFORM_CPU_MASKS = {4: "4-7", 8: "4-7,12-15"}
PLATFORM_CPU_ROLES = ("platform", "mysql", "redis", "rocketmq-broker", "rocketmq-namesrv")
TAGS = ("LOCK_ORDER", "PAYMENT_NOTICE", "ISSUE_TICKET")
PAYMENT_CONTRACT = "bethere.payment.confirmation-contract"
OUTBOX = "outbox-v1"
EVENT_TAG = "PAYMENT_CONFIRMED"
BASE = "bethere.background."
ORDINARY = "spring.datasource.hikari."
SPLIT = "bethere.database.ordinary."
ISOLATED_THREADS = {"isolated": (16, 8, 8), "isolated32": (32, 16, 16), "split32": (32, 16, 16)}
ORDINARY_MAX = {"shared18": 40, "shared32": 56, "isolated": 48, "isolated32": 64, "split32": 24}
PROFILES = tuple(ORDINARY_MAX)


def profile_settings(profile, foreground_maxima=None, notice_resources=None, issue_resources=None, *, lock_resources=None):
    isolated = profile in ISOLATED_THREADS
    if profile not in PROFILES:
        raise ValueError("未知消费配置 " + profile)
    if foreground_maxima is not None and profile != "split32":
        raise ValueError("前台连接池上限覆盖需要 split32 档")
    result = {
        BASE + "mode": "isolated" if isolated else "shared",
        BASE + "concurrency": 32 if profile == "shared32" else 18,
        ORDINARY + "maximum-pool-size": ORDINARY_MAX[profile],
        ORDINARY + "minimum-idle": 12 if isolated else 32,
    }
    result[SPLIT + "split"] = profile == "split32"
    if profile == "split32":
        limits = (24, 96, 32) if foreground_maxima is None else foreground_maxima
        for prefix, minimum, maximum in zip((ORDINARY, SPLIT + "payment.", SPLIT + "callback."),
                                             (6, 12, 4), limits, strict=True):
            if maximum < minimum:
                raise ValueError(f"{prefix}maximum-pool-size 不能低于最小空闲 {minimum}")
            result[prefix + "minimum-idle"] = minimum
            result[prefix + "maximum-pool-size"] = maximum
    if isolated:
        for tag, threads, minimum in zip(TAGS, ISOLATED_THREADS[profile], (10, 5, 5)):
            prefix = BASE + tag.lower().replace("_", "-") + "."
            result.update({prefix + "concurrency": threads, prefix + "minimum-idle": minimum,
                           prefix + "maximum-pool-size": threads})
    for tag, resources in (("lock-order", lock_resources), ("payment-notice", notice_resources),
                           ("issue-ticket", issue_resources)):
        if resources is None:
            continue
        if profile != "split32":
            raise ValueError(f"{tag} 专项需要 split32 档")
        threads, maximum = resources
        prefix = BASE + tag + "."
        if threads < 1 or maximum < result[prefix + "minimum-idle"]:
            raise ValueError(f"{tag} 并发须为正，连接上限须不小于当前最小空闲")
        result[prefix + "concurrency"] = threads
        result[prefix + "maximum-pool-size"] = maximum
    return result


def lane_tag(name, settings):
    return EVENT_TAG if name == "issue-ticket" and settings.get(PAYMENT_CONTRACT) == OUTBOX else name.upper().replace("-", "_")


def resource_lanes(settings):
    return ("lock-order", "issue-ticket") if settings.get(PAYMENT_CONTRACT) == OUTBOX else (
        "lock-order", "payment-notice", "issue-ticket"
    )


def subscriptions(settings):
    base = settings.get("bethere.purchase.delivery.consumer-group", "bethere-lock-consumer")
    if settings.get(BASE + "mode") == "isolated":
        return {
            base + "-" + name: (lane_tag(name, settings), settings[BASE + name + ".concurrency"])
            for name in resource_lanes(settings)
        }
    tag = "LOCK_ORDER || " + EVENT_TAG if settings.get(PAYMENT_CONTRACT) == OUTBOX else "*"
    return {base: (tag, settings.get(BASE + "concurrency", 18))}



def groups(sample):
    if "groups" in sample:
        return sample["groups"]
    return {"shared": sample}  # 旧版本顶层直接保存唯一客户端的状态。


def queue_ids(rows):
    return sorted(row.get("queue", -1) for row in rows) == list(range(8))


def ready(sample, settings, broker=True):
    expected = subscriptions(settings)
    current = groups(sample)
    if "groups" in sample:
        if set(current) != set(expected):
            return False
        for name, (tag, threads) in expected.items():
            group = current[name]
            if (group.get("tag"), group.get("threadsMin"), group.get("threadsMax")) != (tag, threads, threads):
                return False
    elif BASE + "mode" in settings:
        return False
    return all(queue_ids(g.get("queues", [])) and (not broker or queue_ids(g.get("brokerQueues", [])))
               for g in current.values())


def pending(group):
    local = {r["queue"]: r for r in group["queues"]}
    for row in group["brokerQueues"]:
        q = local[row["queue"]]
        if q.get("cached") or q.get("callbacks") or (
            row["maxOffset"] and q.get("localConsumedOffset") != row["maxOffset"]
        ):
            yield row, q


def pool_budgets(settings):
    expected = {"ordinary": settings[ORDINARY + "maximum-pool-size"], "checkin": 4}
    if settings.get(SPLIT + "split"):
        for name in ("payment", "callback"):
            expected[name] = settings[SPLIT + name + ".maximum-pool-size"]
    if settings[BASE + "mode"] == "isolated":
        for name in resource_lanes(settings):
            expected[name] = settings[BASE + name + ".maximum-pool-size"]
    return expected


def pools_ready(sample, settings):
    pools = sample.get("pools", {})
    if BASE + "mode" not in settings:
        return bool(pools)
    required = {"active", "pending", "acquireCount", "acquireNanos", "timeouts"}
    return all(required <= pools.get(k, {}).keys() and pools[k].get("max") == n
               for k, n in pool_budgets(settings).items())


def pool_summary(samples):
    first, last = samples[0], samples[-1]
    count = last["acquireCount"] - first["acquireCount"]
    return {
        "fullSamples": sum(v["active"] == v["max"] for v in samples),
        "fullWithWaitersSamples": sum(v["active"] == v["max"] and v["pending"] > 0 for v in samples),
        "samples": len(samples), "maximum": last["max"], "activePeak": max(v["active"] for v in samples),
        "pendingPeak": max(v["pending"] for v in samples), "acquisitions": count,
        "meanAcquireMs": (last["acquireNanos"] - first["acquireNanos"]) / count / 1e6 if count else None,
        "timeouts": last["timeouts"] - first["timeouts"],
    }
