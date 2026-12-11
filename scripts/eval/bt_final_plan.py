"""Deterministic, newly generated inputs for the final résumé experiments."""

import hashlib
import heapq
import json

from bt_plan import (EXPERIMENT_B_ADMISSION, FAST_RUN_PROFILE, capacity_trial, experiment_b_long_segments,
                     make_row, regular)

GROUPS = {
    1: "business-consistency", 2: "mq-recovery", 3: "aimd", 4: "stock-buckets",
    5: "entry-reads", 6: "payment-breaker", 7: "payment-isolation",
}
SEEDS = (131701, 131702)
DIRECTED = {
    1: ("dual-lock", "payment-race"),
    2: ("mq-confirmation", "mq-redelivery", "mq-dead-letter"),
    7: ("pool-isolation",),
}
VARIABLE = {
    3: "bethere.admission.mode",
    4: "fixture.buckets",
    5: "bethere.eval.front-reads",
    6: "bethere.breaker.payment-channel.enabled",
}
ORDER = ((131701, "A"), (131701, "B"), (131702, "B"), (131702, "A"))
APP = {
    **EXPERIMENT_B_ADMISSION,
    "bethere.admission.token-capacity": 50,
    "bethere.admission.warning-limit": 120,
    "bethere.admission.increase-step": 20,
    "bethere.admission.decrease-factor": .80,
    "bethere.admission.sample-delay": "PT0.25S",
    "bethere.eval.probes": True,
    "bethere.eval.admission-decisions": True,
    "bethere.payment.http.call-timeout": "PT1S",
}


def identity(group):
    return f"bt-final-{group:03d}-{GROUPS[group]}"


def config(group, seed, arm, sample=False, calibration=False):
    if group not in VARIABLE or seed not in SEEDS or arm not in ("A", "B"):
        raise ValueError("Invalid final group, seed or arm")
    if calibration and not sample:
        raise ValueError("Calibration requires a rehearsal")
    mixed = group in (3, 4)
    warm, formal, valley = (90, 300, 60) if mixed else (15, 60 if group == 5 else 30, 0 if group == 5 else 30)
    if sample:
        warm, formal, valley = (12, 18, 4) if mixed else (5, 15, 0 if group == 5 else 10)
        if group == 4:
            formal = 60
    t = capacity_trial("coarse", 180, 1, run_profile=FAST_RUN_PROFILE)
    t.update(
        batch={3: "bt-002", 4: "bt-003", 5: "bt-004", 6: "bt-009"}[group], seed=seed, arm=arm,
        kind="prerun" if sample else "formal",
        final=dict(version=1, group=group, sample=sample, calibration=calibration, variable=VARIABLE[group],
                   dispatchP99Ms=20, paymentSettleSeconds=120 if group == 6 else 30),
        app={**APP, "bethere.admission.mode": "aimd" if group == 3 and arm == "B" else "fixed"},
        otelRatio=.05 if mixed else 0,
        fault=dict(kind="mock-final-pay" if group == 6 else "none", start=0, duration=formal if group == 6 else 0),
    )
    t["capacity"].update(stage="final", rate=(186 if mixed else 540 if group == 5 else 60))
    t["load"].update(warmupSeconds=warm, formalSeconds=formal, valleySeconds=valley,
                     purchasePerSecond=t["capacity"]["rate"], gatePerSecond=10 if mixed else 0,
                     pollAfterPayment=False)
    t["fixtures"].update(quantity=100000, buckets=1 if group == 4 and arm == "A" else 128,
                         omitBuckets=group == 4 and arm == "B")
    if group in (4, 5, 6):
        t["final"]["socketMode"] = "kernel-source"
    if group == 5:
        t["app"]["bethere.eval.front-reads"] = arm == "A"
        t["app"]["bethere.eval.mysql-entry-tag"] = True
    if group == 6:
        t["app"]["bethere.breaker.payment-channel.enabled"] = arm == "B"
        t["app"]["logging.level.com.bethere.admission.DependencyCircuitBreaker"] = "DEBUG"
    return t


def arrivals(t):
    group = t["final"]["group"]
    warm, formal, valley = (t["load"][k] for k in ("warmupSeconds", "formalSeconds", "valleySeconds"))

    def action_rows(action, segments):
        for i, (offset, phase) in enumerate(pair for start, seconds, rate, phase in segments
                                            for pair in ((v, phase) for v in regular(seconds, rate, start))):
            yield make_row(t, action, i, offset, phase)

    stages = ((-warm, warm, "warmup"), (0, formal, "formal"), (formal, valley, "valley"))
    if group in (3, 4):
        from random import Random
        rng = Random(f"bt-final-v1/{t['seed']}/arrivals")
        if t["final"]["sample"]:
            purchases = action_rows("purchase", [(start, seconds, rate, phase)
                                                   for (start, seconds, phase), rate in zip(stages, (120, 210, 80))])
        else:
            def mixed():
                index = 0
                for start, seconds, rate, _, phase in experiment_b_long_segments(t["seed"]):
                    if phase == "formal":
                        offsets = (start * 1_000_000 + d for d in sorted(
                            rng.randrange(seconds * 1_000_000) for _ in range(seconds * rate)))
                    else:
                        offsets = regular(seconds, rate, start)
                    for offset in offsets:
                        yield make_row(t, "purchase", index, offset, phase)
                        index += 1

            purchases = mixed()
        gates = action_rows("gate", [(start, seconds, 10, phase) for start, seconds, phase in stages])
        yield from heapq.merge(purchases, gates, key=lambda row: row["offsetUs"])
    else:
        action, rate = ("purchase", 540) if group == 5 else ("payment", 60)
        yield from action_rows(action, [(start, seconds, rate, phase) for start, seconds, phase in stages])


def validate(t):
    f = t["final"]
    if t != config(f["group"], t["seed"], t["arm"], f["sample"], f["calibration"]):
        raise ValueError("Final trial differs from the current frozen contract")


def digest_values(values):
    digest = hashlib.sha256()
    for value in values:
        digest.update(json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def fingerprint(t):
    validate(t)
    return digest_values(arrivals(t))
