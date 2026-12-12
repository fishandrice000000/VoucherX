#!/usr/bin/env python3
"""展开 BeThere 十批试次及每条独立到达，逻辑身份在同一配对内固定。"""

import argparse
import collections
import functools
import gzip
import heapq
import hashlib
import hmac
import json
import os
import random
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NAMES = (
    "idempotency",
    "admission-rate",
    "stock-buckets",
    "entry-read-protection",
    "reservation-recovery",
    "message-recovery",
    "redis-breaker",
    "mq-breaker",
    "payment-breaker",
    "redis-fallback",
)
BATCHES = [f"bt-{n:03}" for n in range(1, 11)]
COUNTS = (2, 6, 6, 4, 2, 4, 4, 4, 4, 4)
MATRIX = sum(COUNTS)
PURCHASE_STRIDE = 2
LEGACY_MATRIX = 80
MATRIX_COUNTS = {MATRIX: COUNTS, LEGACY_MATRIX: (4, 12, 12, 8, 4, 8, 8, 8, 8, 8)}
BUCKETS = [(1, 64, 128), (128, 64, 1), (64, 1, 128), (128, 1, 64)]
WINDOWS = [(55, 111), (61, 122), (43, 94), (73, 127)]
HASHES = (
    "f75c5746001c3ce184476fb7597e2e2d111ec4986ef7710e2f33df492e122e71",
    "cc96dadd112d1582176775b866c2d07f0b9fc2b909e87588b003ee51d9123127",
    "7b88e28ecf8e0e4396c27e7ee6158a2f2c2a0c540bca0cea8e73d5104a851119",
    "687c17c77576730c9d04dfd52f9f34149c39d42db7199cc51e7375841f3fc1ed",
)
DIRECTED = {
    1: ("last-device", "dual-accepted", "checkin-race", "issue-replay"),
    4: ("read-calibration",),
    5: ("last-return",),
    6: ("notice-recovery", "issue-recovery"),
    9: ("payment-recovery", "mock-outage"),
}
# 各路使用不相交的账号区间。各场使用独立数据库，匹配的两侧保留同一身份。
BASES = {
    "purchase": 1000,
    "gate": 300000,
    "pending-get": 400000,
    "issued-get": 500000,
    "payment": 600000,
    "directed": 700000,
}
ORGANIZER = 900001
CAPACITY_VERSION = 1
CAPACITY_ARCHIVE = "bt-000-capacity-baseline"
CAPACITY_RATES = (150, 180, 210, 240, 270, 300)
CAPACITY_MIN_RATE = 120
CAPACITY_MAX_RATE = 300
HTTP_TIMEOUT_MS = 4000
PAYMENT_HTTP_TIMEOUT_MS = 5000
PAYMENT_TIMEOUT_KEY = "paymentHttpTimeoutMs"
DEPENDENCY_BREAKER_DEFAULTS = {
    "enabled": True,
    "window": "PT10S",
    "minimum-calls": 8,
    "failure-percent": 50,
    "cooldown": "PT3S",
    "half-open-probes": 2,
}
PAYMENT_BREAKER_DEFAULTS_VERSION = 2
PAYMENT_BREAKER_DEFAULTS = {
    **DEPENDENCY_BREAKER_DEFAULTS,
    "window": "PT2.5S",
    "cooldown": "PT1S",
    "half-open-probes": 3,
}
FAST_RUN_PROFILE = "fast-v1"
NORMAL_RUN_KINDS = ("formal", "rerun", "prerun")
GATE_FIXTURE_QUANTITY = 10_000
CAPACITY_STAGES = ("reference", "calibration", "coarse", "fine", "boundary", "stable", "normal", "overload")
EXPERIMENT_B = "experiment-b"
EXPERIMENT_B_ARCHIVE = "bt-002-admission-rate"
EXPERIMENT_B_AIMD_240 = "aimd-240"
EXPERIMENT_B_LONG = "long-v1"
EXPERIMENT_B_LONG_ORDER = (("fixed", 131701), ("aimd", 131701), ("aimd", 131702), ("fixed", 131702))
EXPERIMENT_B_LONG_STAGES = ((2, (100, 120, 140, 160, 180, 200)),
                            (4, (120, 150, 160, 200, 210, 240)),
                            (4, (160, 180, 200, 220, 240, 260)))
EXPERIMENT_B_SEGMENTS = (
    (-90, 45, 90, 1, "warmup"), (-45, 45, 135, 1, "warmup"),
    (0, 30, 130, 1, "formal"), (30, 90, 250, 1, "formal"), (120, 60, 220, 1, "formal"),
    (180, 60, 70, 1, "valley"),
)
LEGACY_ADMISSION_DEFAULTS = {
    "bethere.admission.initial-rate": 200, "bethere.admission.fixed-rate": 210,
    "bethere.admission.maximum-rate": 300, "bethere.admission.warning-limit": 90,
    "bethere.admission.increase-step": 20, "bethere.admission.decrease-factor": 0.7,
    "bethere.admission.token-capacity": 100, "bethere.admission.sample-delay": "PT0.5S",
}
EXPERIMENT_B_ADMISSION = {
    "bethere.admission.initial-rate": 180, "bethere.admission.fixed-rate": 180,
    "bethere.admission.minimum-rate": 10, "bethere.admission.maximum-rate": 200,
    "bethere.admission.warning-limit": 150, "bethere.admission.resume-limit": 60,
    "bethere.admission.protection-limit": 500, "bethere.admission.resume-rate": 50,
    "bethere.admission.increase-step": 10, "bethere.admission.decrease-factor": 0.75,
    "bethere.admission.token-capacity": 100, "bethere.admission.resume-samples": 2,
    "bethere.admission.growth-samples": 2, "bethere.admission.sample-delay": "PT0.5S",
    "bethere.admission.sample-validity": "PT5S",
}


@functools.lru_cache(maxsize=4)
def frozen(seed):
    raw = gzip.decompress((ROOT / f"eval/013-admission-rate/scenario-6/{seed}.json.gz").read_bytes())
    if hashlib.sha256(raw).hexdigest() != HASHES[seed - 131701]:
        raise ValueError(f"冻结输入摘要不符 {seed}")
    return json.loads(raw)


def active_run_profile(t):
    """仅接受冻结的快速版标记。没有字段的试次使用历史时限。"""
    if "runProfile" not in t:
        return None
    if t["runProfile"] != FAST_RUN_PROFILE or t["kind"] not in NORMAL_RUN_KINDS:
        raise ValueError("未知运行配置或运行类型不支持该配置")
    return FAST_RUN_PROFILE


def rest_after_deploy_seconds(t):
    """正式类试次按冻结版本静置，冒烟不等待。"""
    if active_run_profile(t) == FAST_RUN_PROFILE:
        return 30
    return 0 if t["kind"] == "smoke" else 60


def issue_observation_seconds(t):
    """普通出流停发后的出票观察时限，不用于故障和关单。"""
    return 30 if active_run_profile(t) == FAST_RUN_PROFILE else 60


def fast_gate_fixtures(t):
    """新版健康吞吐场在独立背景场次准备冻结计划所需的验票票券。"""
    return (active_run_profile(t) == FAST_RUN_PROFILE and t["fault"]["kind"] == "none"
            and ("capacity" in t or t["batch"] == "bt-003"
                 or (t["batch"] == "bt-002" and t["condition"] == "healthy")))


def trial_config(batch, trial, kind="formal", case=None, *, matrix=MATRIX, three_quarter_purchase=False,
                 run_profile=None):
    n = BATCHES.index(batch) + 1
    if not 1 <= trial <= MATRIX_COUNTS[matrix][n - 1]:
        raise ValueError("场次越界")
    i = trial - 1
    group, pos = divmod(i, 2)
    pos ^= group % 2
    arm = "single"
    condition = "fixed"
    seed = (1701, 131701, 131701, 1808, 1701, 1701, 1904, 19001, 19009, 1809)[n - 1]
    buckets = 128
    fault_kind, start, duration = "none", 0, 0
    app = {"bethere.eval.probes": "true"}
    if n in (4, 7):
        app["bethere.admission.mode"] = "fixed"
    if n == 2:
        group, pos = divmod(i, 2)
        s, degraded = divmod(group, 2)
        condition = "degraded" if degraded else "healthy"
        arm = ["fixed", "aimd"][pos ^ ((s + degraded) % 2)]
        seed += s
        start, end = WINDOWS[s]
        duration = end - start
        fault_kind = "lock-pacing" if degraded else "none"
        app["bethere.admission.mode"] = arm
        app["bethere.eval.lock-pacing"] = "true"
    if n == 3:
        group, pos = divmod(i, 3)
        seed += group
        buckets = BUCKETS[group][pos]
        arm = str(buckets)
        condition = "random"
        app.update({"bethere.admission.mode": "fixed", "bethere.admission.fixed-rate": "500"})
    if n in (1, 5):
        group = i
        fault_kind = "pause-lock" if n == 1 else "lose-reservation"
    if n == 4:
        arm = ["front", "protected"][pos]
        app["bethere.eval.front-reads"] = str(arm == "front").lower()
    if n == 6:
        arm = ["normal", "skip"][pos]
        fault_kind = "skip-lock" if arm == "skip" else "none"
    random_mq = n == 8 and i >= MATRIX_COUNTS[matrix][n - 1] // 2
    if n >= 7:
        arm = ["enabled", "bypass"][pos]
        fault_kind = ["redis-reserve", "mq-lock", "mock-pay", "redis-all"][n - 7]
        start, duration = (0, 60) if n == 10 else (30, 30)
        if random_mq:
            seed, start, condition = 131702, 20, "random"
        if n != 10:
            key = ["redis", "rocketmq", "payment-channel"][n - 7]
            app["bethere.breaker." + key + ".enabled"] = str(arm == "enabled").lower()
        else:
            app["bethere.eval.fallback-bypass"] = str(arm == "bypass").lower()
    if n in (5, 8):
        app.update(
            {"bethere.recovery.lock-order.batch-size": "32", "bethere.recovery.lock-order.scan-delay": "1s"}
        )
    if kind not in ("formal", "rerun", "prerun", "smoke", "directed"):
        raise ValueError("未识别运行类型")
    if kind == "directed" and case not in DIRECTED.get(n, ()) and (n, case) != (6, "outbox-recovery"):
        raise ValueError("此批不含该定向场")
    if kind != "directed" and case:
        raise ValueError("仅定向场可指定 case")
    if kind == "directed" and case in ("notice-recovery", "issue-recovery"):
        # 这两项以真实通知入库为注入前提，不能让同步确认抢先交接出票。
        app["bethere.payment.direct-confirm"] = "false"
        app["bethere.payment.callback.fast-ack"] = "false"
    if kind == "directed" and n == 9:
        app["bethere.breaker.payment-channel.enabled"] = "true"
    if kind == "prerun":
        fault_kind = "none"
    random = n in (2, 3) or random_mq
    warmup, formal, valley = 90, (180 if random else 60 if n == 10 else 120), (60 if random else 0)
    if kind in ("smoke", "directed"):
        warmup, formal, valley = 0, 1, 0
        if case in ("mock-outage", "payment-recovery"):
            formal = 30 if case == "mock-outage" else 3
            fault_kind = "mock-all" if case == "mock-outage" else "mock-pay"
            start, duration = 0, formal
        if kind == "smoke" and n not in (1, 5):
            fault_kind = "none"
    config = dict(
        batch=batch,
        name=NAMES[n - 1],
        trial=trial,
        kind=kind,
        case=case,
        group=group + 1,
        arm=arm,
        condition=condition,
        seed=seed,
        random=random,
        app=app,
        fault=dict(kind=fault_kind, start=start, duration=duration),
        load=dict(
            warmupSeconds=warmup,
            formalSeconds=formal,
            valleySeconds=valley,
            purchasePerSecond=3000 if n == 10 else 1000 if n == 4 else 175,
            gatePerSecond=60 if n == 10 else 0 if n in (4, 9) else 10,
            pollMs=250,
            pollAfterPayment=n not in (2, 3),
            httpTimeoutMs=HTTP_TIMEOUT_MS,
            maxInflight=256,
            paymentInflight=128,
        ),
        fixtures=dict(
            quantity=27751 if n == 5 else 100000,
            buckets=buckets,
            omitBuckets=n == 3 and buckets == 128,
            prelockedOrders=6000 if n == 9 else 0,
        ),
        otelRatio=0.05 if n in (2, 3) else 0,
    )
    if kind not in ("smoke", "directed") and n != 9:
        load = config["load"]
        load["purchaseStride"] = PURCHASE_STRIDE
        load["purchasePerSecond"] = None if random else load["purchasePerSecond"] / PURCHASE_STRIDE
        if n == 3 or (n == 2 and condition == "healthy"):
            config["score"] = dict(visibleLockP99Ms=5000, firstPaymentToIssueP99Ms=10000, firstCheckInP99Ms=500)
    if three_quarter_purchase:
        if (batch, trial, kind, condition, arm) != ("bt-002", 1, "formal", "healthy", "fixed"):
            raise ValueError("购票负载 75% 只用于 bt-002 健康固定侧正式第 1 场")
        config["load"].pop("purchaseStride")
        config["load"]["purchaseSampling"] = "three-of-four-by-phase"
    if run_profile is not None:
        config["runProfile"] = run_profile
        active_run_profile(config)
    return config


def outbox_trial(t, *, async_confirmation=True):
    """应用现行契约标记，冻结计划的场次及到达参数仍由 trial_config 负责。"""
    unsupported = ("last-device", "dual-accepted", "notice-recovery")
    if t["fault"]["kind"] == "skip-lock" or t["case"] in unsupported:
        raise ValueError("该历史试次依赖已退役的持久记录或补投协议，使用其原制品与脚本")
    obsolete = ("bethere.recovery.lock-order.", "bethere.payment.direct-confirm", "bethere.payment.callback.fast-ack")
    load = dict(t["load"])
    if async_confirmation:
        load[PAYMENT_TIMEOUT_KEY] = PAYMENT_HTTP_TIMEOUT_MS
    return dict(t, load=load, paymentContract="outbox-v1", app={key: value for key, value in t["app"].items()
                                                              if not key.startswith(obsolete)})


def http_timeouts(trial):
    """从同一冻结计划提取各 HTTP 来路预算，旧原件沿用当时的 4 秒。"""
    load = trial["load"]
    return {"default": load["httpTimeoutMs"], "payment": load.get(PAYMENT_TIMEOUT_KEY, load["httpTimeoutMs"])}


def payment_post(method, path):
    """识别用户付款请求，保留查单、取消、购票和验票的原有时限。"""
    return method == "POST" and path.startswith("/api/orders/") and path.endswith("/payments")


def working_rate(candidate):
    return 5 * (4 * candidate // 25)


def capacity_trial(stage, rate, number, candidate=None, *, async_confirmation=True, run_profile=None):
    """冻结一个可独立核验的基线试次，令牌速率与需求速率分别记录。"""
    if stage not in CAPACITY_STAGES or type(number) is not int or not 1 <= number <= 9999:
        raise ValueError("基线阶段或原件编号无效")
    if type(rate) is not int:
        raise ValueError("基线到达速率须为整数")
    if stage in ("normal", "overload"):
        if type(candidate) is not int or not CAPACITY_MIN_RATE <= candidate <= CAPACITY_MAX_RATE or candidate % 10:
            raise ValueError("正常及过载场需要已确认的长稳态容量")
        limit = working_rate(candidate)
        expected = limit if stage == "normal" else 3 * candidate // 2
        if rate != expected:
            raise ValueError("正常或过载场需求速率与长稳态容量不符")
    else:
        if candidate is not None:
            raise ValueError("只有正常及过载场冻结长稳态容量")
        choices = {
            "reference": (150,), "calibration": (300,), "coarse": (CAPACITY_MIN_RATE, *CAPACITY_RATES),
        }.get(stage, range(CAPACITY_MIN_RATE, CAPACITY_MAX_RATE + 1, 10))
        if rate not in choices:
            raise ValueError("基线到达速率与阶段不符")
        limit = 150 if stage == "reference" else 500
    t = outbox_trial(trial_config("bt-002", 1, three_quarter_purchase=stage == "reference", run_profile=run_profile),
                     async_confirmation=async_confirmation)
    if stage != "reference":
        t["random"] = False
        t["load"].pop("purchaseStride")
        warm, formal, valley = (20, 30, 10) if stage == "calibration" else (
            90, 300 if stage in ("stable", "normal") else 180, 60
        )
        t["load"].update(
            warmupSeconds=warm, formalSeconds=formal, valleySeconds=valley, purchasePerSecond=rate,
        )
        # 正常场仍用 500/s，过载场由固定预算限制可能扣减的库存。
        hot_demand = formal * rate + 2 * valley * rate // 5
        if stage == "overload":
            hot_demand = min(formal * rate, formal * limit + 100) + 2 * valley * rate // 5
        if hot_demand >= t["fixtures"]["quantity"]:
            raise ValueError("热门场次库存不足以区分容量与售罄")
    t["app"].update({
        "bethere.admission.fixed-rate": str(limit if stage != "normal" else 500),
        "bethere.admission.token-capacity": "100",
        "bethere.admission.protection-limit": "500",
    })
    t["capacity"] = dict(
        version=CAPACITY_VERSION, number=number, stage=stage, rate=rate,
        limit=500 if stage == "normal" else limit, candidate=candidate,
    )
    return t


def experiment_b_admission(admission_profile=None):
    """按冻结档位读取准入值，历史配对沿用原配置。"""
    if admission_profile is None:
        return dict(EXPERIMENT_B_ADMISSION)
    if admission_profile == EXPERIMENT_B_LONG:
        return {
            **EXPERIMENT_B_ADMISSION,
            "bethere.admission.increase-step": 20,
            "bethere.admission.decrease-factor": 0.80,
            "bethere.admission.token-capacity": 50,
            "bethere.admission.sample-delay": "PT0.25S",
            "bethere.admission.warning-limit": 120,
        }
    if admission_profile != EXPERIMENT_B_AIMD_240:
        raise ValueError("未知的健康实验 B 准入档位")
    return {
        **EXPERIMENT_B_ADMISSION,
        "bethere.admission.maximum-rate": 240,
        "bethere.admission.increase-step": 20,
        "bethere.admission.decrease-factor": 0.70,
    }


def experiment_b_long_segments(seed):
    """冻结两段均匀预热、十组独立洗牌的正式窗和均匀低谷。"""
    mix = random.Random(f"long-v1/{seed}/blocks")
    segments = [(-90, 45, 120, 1, "warmup"), (-45, 45, 160, 1, "warmup")]
    start = 0
    for cycles, original in EXPERIMENT_B_LONG_STAGES:
        for _ in range(cycles):
            rates = list(original)
            mix.shuffle(rates)
            segments.extend((start + 5 * i, 5, rate, 1, "formal") for i, rate in enumerate(rates))
            start += 30
    return (*segments, (start, 60, 80, 1, "valley"))


def experiment_b_long(t):
    return t.get("capacity", {}).get("admissionProfile") == EXPERIMENT_B_LONG


def experiment_b_trial(arm, number, *, admission_profile=None, seed=131701):
    """冻结健康 B 的独立试次，策略与归档编号不参与输入身份。"""
    if arm not in ("fixed", "aimd") or type(number) is not int or not 37 <= number <= 9999:
        raise ValueError("健康实验 B 的策略或归档编号无效")
    admission = experiment_b_admission(admission_profile)
    if admission_profile == EXPERIMENT_B_LONG:
        if number < 42 or (arm, seed) not in EXPERIMENT_B_LONG_ORDER:
            raise ValueError("健康长窗仅支持两个冻结种子及 42 号起的试次")
    elif seed != 131701 or (admission_profile is not None and (arm != "aimd" or number < 41)):
        raise ValueError("旧健康 B 只使用首个冻结种子，240/s 档为 41 号起的单场 AIMD")
    t = capacity_trial("coarse", 180, number, run_profile=FAST_RUN_PROFILE)
    t.update(trial=number, arm=arm, seed=seed, fault=dict(kind="none", start=0, duration=0))
    t["app"] = {"bethere.eval.probes": "true", "bethere.eval.lock-pacing": "false", "bethere.admission.mode": arm}
    limit = admission["bethere.admission.fixed-rate" if arm == "fixed" else "bethere.admission.maximum-rate"]
    long_run = admission_profile == EXPERIMENT_B_LONG
    segments = experiment_b_long_segments(seed) if long_run else EXPERIMENT_B_SEGMENTS
    rate = 186 if long_run else 220
    t["capacity"].update(stage=EXPERIMENT_B, rate=rate, limit=limit,
                         purchaseSegments=[list(segment) for segment in segments])
    if admission_profile is not None:
        t["capacity"]["admissionProfile"] = admission_profile
    t["load"]["purchasePerSecond"] = rate  # 正式窗的平均需求，逐窗输入见 purchaseSegments。
    if long_run:
        t["load"]["formalSeconds"] = 300
        t["app"]["bethere.eval.admission-decisions"] = "true"
    return t


def validate_capacity_trial(t):
    """验证现行或历史冻结配置，禁止以新的预算改写旧试次。"""
    if "final" in t:
        from bt_final_plan import validate

        return validate(t)
    try:
        params = t["capacity"]
        if params["stage"] == EXPERIMENT_B:
            expected = experiment_b_trial(t["arm"], params["number"], admission_profile=params.get("admissionProfile"),
                                          seed=t["seed"])
        else:
            expected = capacity_trial(params["stage"], params["rate"], params["number"], params["candidate"],
                                      async_confirmation=PAYMENT_TIMEOUT_KEY in t["load"],
                                      run_profile=active_run_profile(t))
    except (KeyError, TypeError) as exc:
        raise ValueError("缺少基线冻结参数") from exc
    if json.dumps(t, sort_keys=True, allow_nan=False) != json.dumps(expected, sort_keys=True, allow_nan=False):
        raise ValueError("基线冻结参数或部署配置与当前版本不符")


def capacity_account_offset(t):
    if "final" in t:
        return (100 + t["final"]["group"]) * 1_000_000
    c = t["capacity"]
    if experiment_b_long(t):
        return (42 + t["seed"] - 131701) * 1_000_000
    if c["stage"] == EXPERIMENT_B:
        return 37_000_000
    return 0 if c["stage"] == "reference" else c["number"] * 1_000_000


def identifier(seed, account, kind):
    # 逻辑标识不依赖 Python 的随机实现或进程 hash seed。
    digest = hashlib.sha256(f"BeThere/{seed}/{account}/{kind}".encode()).digest()
    return str(uuid.UUID(bytes=digest[:16], version=4))


def actor_token(account):
    return hmac.new(os.environ["BT_AUTH_SECRET"].encode(), str(account).encode(), "sha256").hexdigest()


def make_row(t, action, index, offset, phase, target=False):
    source = "payment" if action == "recovery" else action
    account = BASES[source] + index
    if "capacity" in t:
        account += capacity_account_offset(t)
    seed = t["seed"]
    return dict(
        actionId=f"{action}-{index:06}",
        action=action,
        phase=phase,
        offsetUs=offset,
        accountId=account,
        requestId=identifier(seed, account, "purchase"),
        attemptId=identifier(seed, account, "pay"),
        checkInNo=identifier(seed, account, "gate"),
        target=target,
    )


def regular(seconds, rate, start=0):
    return ((start * 1000000 + i * 1000000 // rate) for i in range(seconds * rate))


def capacity_segments(t):
    if t["capacity"]["stage"] == EXPERIMENT_B:
        return t["capacity"]["purchaseSegments"]
    load = t["load"]
    warm, formal, valley, rate = (load[k] for k in ("warmupSeconds", "formalSeconds", "valleySeconds",
                                                    "purchasePerSecond"))
    return (
        (-warm, warm // 2, rate, 2, "warmup"),
        (-warm // 2, warm // 2, 3 * rate, 4, "warmup"),
        (0, formal, rate, 1, "formal"),
        (formal, valley, 2 * rate, 5, "valley"),
    )


def rational_count(seconds, numerator, denominator):
    return (seconds * numerator + denominator - 1) // denominator


def capacity_arrivals(t):
    def purchase():
        index = 0
        micro = random.Random(f"long-v1/{t['seed']}/arrivals") if experiment_b_long(t) else None
        for start, seconds, numerator, denominator, phase in capacity_segments(t):
            count = rational_count(seconds, numerator, denominator)
            offsets = (sorted(micro.randrange(5_000_000) for _ in range(count))
                       if micro is not None and phase == "formal"
                       else (i * denominator * 1_000_000 // numerator for i in range(count)))
            for offset in offsets:
                yield make_row(t, "purchase", index, start * 1_000_000 + offset, phase)
                index += 1

    def gate():
        warm, formal, valley = (t["load"][k] for k in ("warmupSeconds", "formalSeconds", "valleySeconds"))
        for i, offset in enumerate(regular(warm + formal + valley, t["load"]["gatePerSecond"], -warm)):
            phase = "warmup" if offset < 0 else "formal" if offset < formal * 1_000_000 else "valley"
            yield make_row(t, "gate", i, offset, phase)

    yield from heapq.merge(purchase(), gate(), key=lambda r: r["offsetUs"])


def arrivals(t):
    if "final" in t:
        from bt_final_plan import arrivals as final_arrivals, validate

        validate(t)
        yield from final_arrivals(t)
        return
    if "capacity" in t:
        validate_capacity_trial(t)
        if t["capacity"]["stage"] != "reference":
            yield from capacity_arrivals(t)
            return
    n = BATCHES.index(t["batch"]) + 1
    warm, formal, valley = (t["load"][k] for k in ("warmupSeconds", "formalSeconds", "valleySeconds"))
    if t["kind"] in ("smoke", "directed"):
        if t["kind"] == "smoke":
            yield make_row(t, "purchase", 0, 0, "formal", target=n in (1, 5))
        return
    # 历史 trial.json 未指定步长，必须按原始全量流复算。
    stride = t["load"].get("purchaseStride", 1)
    three_quarters = t["load"].get("purchaseSampling") == "three-of-four-by-phase"
    if t["load"].get("purchaseSampling") not in (None, "three-of-four-by-phase") or (three_quarters and stride != 1):
        raise ValueError("未知的购票抽样或与历史抽样步长叠用")
    if stride not in (1, 2):
        raise ValueError("购票抽样步长只能是 1 或 2")
    streams = collections.defaultdict(list)
    if t["random"]:
        plan = frozen(t["seed"])
        streams["purchase"] += [v - warm * 1000000 for v in plan["regular_offsets_us"]["warmup_claim"]]
        start = 0
        for s in plan["stages"]:
            streams["purchase"] += [start + v for v in plan["claim_offsets_us"][s["name"]]]
            start += 1000000 * s["seconds"]
        streams["gate"] += [v - warm * 1000000 for v in plan["regular_offsets_us"]["redeem"]]
    elif n == 9:
        streams["payment"].extend(regular(warm, 50, -warm))
        streams["payment"].extend(regular(formal, 50))
        # 恢复检查与故障窗首次付款使用同一个原单和原尝试。
    else:
        streams["purchase"].extend(regular(45, 50, -90))
        streams["purchase"].extend(regular(45, 100, -45))
        source_rate = int(t["load"]["purchasePerSecond"] * stride)
        streams["purchase"].extend(regular(formal, source_rate))
        if n == 10:
            for act in ("pending-get", "issued-get"):
                streams[act].extend(regular(formal, 75))
            streams["gate"].extend(regular(formal, 60))
        elif t["load"]["gatePerSecond"]:
            streams["gate"].extend(regular(warm + formal + valley, t["load"]["gatePerSecond"], -warm))
    if n in (7, 8):
        # 各组另备旧单，在线端超时期间也有健康的原号查询、付款与出票。
        fault_start = t["fault"]["start"]
        for seconds in (-5, 5, 15, 25, 35):
            streams["payment"].append((fault_start + seconds) * 1000000)
            streams["pending-get"].append((fault_start + seconds) * 1000000 + 250000)
    def stream(action, offsets):
        def is_target(index):
            return (action == "purchase" and n in (1, 5, 6)
                    and offsets[index] >= 0 and (index - 6750) % 35 == 17)

        if three_quarters and action == "purchase":
            positions = collections.Counter()
            for i, offset in enumerate(offsets):
                phase = "warmup" if offset < 0 else "valley" if offset >= formal * 1000000 else "formal"
                if positions[phase] % 4 < 3:
                    yield make_row(t, action, i, offset, phase, is_target(i))
                positions[phase] += 1
            return
        step = stride if action == "purchase" else 1
        for i in range(0, len(offsets), step):
            # 每两笔取一笔。故障名册优先，保留源序号、原始微秒和原账号。
            if step == 2 and i + 1 < len(offsets) and is_target(i + 1):
                i += 1
            offset = offsets[i]
            phase = "warmup" if offset < 0 else "valley" if offset >= formal * 1000000 else "formal"
            yield make_row(t, action, i, offset, phase, is_target(i))

    sequence = [stream(action, offsets) for action, offsets in streams.items()]
    if n == 9:
        sequence.append(
            (
                make_row(t, "recovery", (warm + 30) * 50 + i, 60000000 + i * 20000, "formal")
                for i in range(1500)
            )
        )
    yield from heapq.merge(*sequence, key=lambda r: r["offsetUs"])


def write_json(path, value):
    with path.open("x") as f:
        json.dump(value, f, indent=2)
        f.write("\n")


def accounts(t):
    if "final" in t:
        return sorted({r["accountId"] for r in arrivals(t)})
    if "capacity" in t:
        validate_capacity_trial(t)
        if t["capacity"]["stage"] != "reference":
            purchases = sum(rational_count(seconds, num, den) for _, seconds, num, den, _ in capacity_segments(t))
            load = t["load"]
            gates = sum(load[k] for k in ("warmupSeconds", "formalSeconds", "valleySeconds")) * load["gatePerSecond"]
            base = capacity_account_offset(t)
            return [account for lane, count in (("purchase", purchases), ("gate", gates), ("directed", 80))
                    for account in range(base + BASES[lane], base + BASES[lane] + count)]
    ids = {r["accountId"] for r in arrivals(t)}
    # 最多 1700 笔 Mock 整体失联用例；预热/校准与恢复样本独立。
    ids.update(
        range(
            BASES["directed"],
            BASES["directed"] + (2200 if t["case"] in ("mock-outage", "payment-recovery") else 80),
        )
    )
    return sorted(ids)


def credential_identity(user_ids):
    """对已配置的实验账号写入不含令牌的数量和身份摘要。"""
    ordered = sorted(user_ids)
    digest = hashlib.sha256("".join(f"{account}\n" for account in ordered).encode()).hexdigest()
    return {"audienceAccounts": len(ordered), "accountIdsSha256": digest}


def validate(trials):
    """实际展开各组冻结输入并校核身份、顺序、正式分母及组内摘要。"""
    cache = {}
    reports = []
    pairs = {}
    for t in trials:
        load = t["load"]
        key = (t["batch"], t["seed"], t["random"], tuple(load.items()))
        if key not in cache:
            counts = collections.Counter()
            ids = set()
            request_owners = {}
            targets = collections.Counter()
            digest = hashlib.sha256()
            last = -(10**20)
            for r in arrivals(t):
                aid = r["actionId"]
                if aid in ids or r["offsetUs"] < last:
                    raise ValueError(("计划重复或时序逆序", t["batch"], aid))
                ids.add(aid)
                rid = r["requestId"]
                if request_owners.setdefault(rid, r["accountId"]) != r["accountId"]:
                    raise ValueError(("申请号映射到多个账号", rid))
                last = r["offsetUs"]
                if r["phase"] == "formal":
                    counts[r["action"]] += 1
                if r["target"]:
                    targets[r["offsetUs"] // 1000000] += 1
                digest.update((json.dumps(r, separators=(",", ":")) + "\n").encode())
            b = t["batch"]
            if b in ("bt-001", "bt-005", "bt-006") and targets != collections.Counter(
                {i: 5 for i in range(120)}
            ):
                raise ValueError(("故障名册不是每秒五号", b))
            if b == "bt-009":
                expected = {"payment": 6000, "recovery": 1500}
            else:
                if t["random"]:
                    full = (39022, 37955, 39745, 38366)[t["seed"] - 131701]
                    stride = load.get("purchaseStride", 1)
                    purchase = (full + stride - 1) // stride
                else:
                    purchase = int(load["purchasePerSecond"] * load["formalSeconds"])
                expected = {"purchase": purchase}
                if b == "bt-010":
                    expected.update({"pending-get": 4500, "issued-get": 4500})
                if load["gatePerSecond"]:
                    expected["gate"] = load["gatePerSecond"] * load["formalSeconds"]
                if b in ("bt-007", "bt-008"):
                    expected.update({"payment": 5, "pending-get": 5})
            if counts != expected:
                raise ValueError((b, counts, expected))
            cache[key] = {
                "count": len(ids),
                "formal": dict(counts),
                "targetCount": sum(targets.values()),
                "sha256": digest.hexdigest(),
            }
        summary = cache[key]
        if pairs.setdefault((t["batch"], t["group"]), summary["sha256"]) != summary["sha256"]:
            raise ValueError(("匹配组输入不同", t["batch"], t["group"]))
        reports.append(
            dict(
                batch=t["batch"],
                trial=t["trial"],
                arm=t["arm"],
                condition=t["condition"],
                seed=t["seed"],
                **summary,
            )
        )
    return {
        "trials": len(trials),
        "batches": dict(collections.Counter(t["batch"] for t in trials)),
        "directed": DIRECTED,
        "inputs": reports,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("list", "validate", "show", "expand", "credentials"))
    parser.add_argument("--batch", choices=BATCHES)
    parser.add_argument("--trial", type=int, default=1)
    parser.add_argument(
        "--kind", default="formal", choices=("formal", "smoke", "prerun", "rerun", "directed")
    )
    parser.add_argument("--case")
    parser.add_argument("--run-profile", choices=(FAST_RUN_PROFILE,))
    parser.add_argument("--trial-config", type=Path,
                        help="credentials 使用部署写出的完整冻结试次，覆盖按批次重建的默认负载")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.trial_config is not None and args.command != "credentials":
        parser.error("--trial-config 仅用于 credentials")
    if args.trial_config is not None and args.run_profile is not None:
        parser.error("冻结试次文件已包含其运行配置")
    if args.run_profile is not None and args.kind not in NORMAL_RUN_KINDS:
        parser.error("该运行配置仅适用于正式类试次")
    if args.command in ("list", "validate"):
        trials = [
            trial_config(b, i, run_profile=args.run_profile)
            for b, c in zip(BATCHES, COUNTS)
            for i in range(1, c + 1)
            if not args.batch or args.batch == b
        ]
        if args.command == "validate":
            report = validate(trials)
            if args.output:
                write_json(args.output, report)
            else:
                print(json.dumps(report, ensure_ascii=False))
        else:
            print(json.dumps(trials, indent=2))
        return
    if args.trial_config is not None:
        if args.batch is not None or args.case is not None:
            parser.error("credentials 只能选冻结试次文件或批次参数之一")
        t = json.loads(args.trial_config.read_text())
    else:
        if not args.batch:
            parser.error("--batch 或 --trial-config 必填")
        t = trial_config(args.batch, args.trial, args.kind, args.case, run_profile=args.run_profile)
        if t["fault"]["kind"] != "skip-lock" and t["case"] not in ("last-device", "dual-accepted", "notice-recovery"):
            t = outbox_trial(t)
    if args.command == "show":
        if args.output:
            write_json(args.output, t)
        else:
            print(json.dumps(t, indent=2))
    elif not args.output:
        parser.error("--output 必填")
    elif args.command == "expand":
        with args.output.open("x") as f:
            for r in arrivals(t):
                f.write(json.dumps(r, separators=(",", ":")) + "\n")
    else:
        with os.fdopen(os.open(args.output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
            f.write(f"{actor_token(ORGANIZER)}\tORGANIZER\t{ORGANIZER}\n")
            for i in accounts(t):
                f.write(f"{actor_token(i)}\tUSER\t{i}\n")


if __name__ == "__main__":
    main()
