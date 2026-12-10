"""在冻结输入、组别、轮次完整时计算匹配差异，单场与重跑的原报告都保留。"""

from collections import defaultdict
from itertools import combinations
from statistics import median

from bt_plan import BATCHES, LEGACY_MATRIX, MATRIX, MATRIX_COUNTS, trial_config


def value(obj, *path):
    for key in path:
        if not isinstance(obj, dict):
            return None
        obj = obj.get(key)
    return obj


def difference(reference, comparison):
    if reference is None or comparison is None:
        return {"reference": reference, "comparison": comparison, "difference": None, "changePercent": None}
    delta = comparison - reference
    return {
        "reference": reference,
        "comparison": comparison,
        "difference": delta,
        "changePercent": None if reference == 0 else 100 * delta / reference,
    }


METRICS = {
    "entryAcceptedP99": ("latencyMs", "entry", "accepted", "p99"),
    "entryBusyP99": ("latencyMs", "entry", "busy", "p99"),
    "firstPaymentToIssueP99": ("paymentFulfillment", "formal", "firstPaymentToIssueMs", "p99"),
    "paidToIssueP99": ("paymentFulfillment", "formal", "paidToIssueMs", "p99"),
    "paidToVisibleP99": ("latencyMs", "paidToFirstVisible", "p99"),
    "formalTps": ("windows", "formal", "tps"),
    "formalCommitCount": ("windows", "formal", "commitCount"),
    "lockTxnP99": ("windows", "formal", "lockTxnMs", "p99"),
    "restrictedSuccessP99": ("windows", "restricted", "visibleLockMs", "success", "p99"),
    "restrictedFailureP99": ("windows", "restricted", "visibleLockMs", "failure", "p99"),
    "targetAcceptToLockP99": ("targets", "durationMs", "acceptedToLockMs", "p99"),
    "wireCalls": ("wire", "blockedCalls"),
    "recoveryFirstWireMs": ("breaker", "firstWireAfterReleaseMs"),
    "recoveryFirstLockMs": ("breaker", "lockCommitNsFirstNewMs"),
    "recoveryFirstPaidMs": ("breaker", "paidNsFirstNewMs"),
    "recoveryLastOldLockMs": ("breaker", "lockCommitNsLastOldMs"),
    "recovery30sNewLocks": ("breaker", "recovery30sNewLocks"),
}


def compare(reports):
    groups = defaultdict(list)
    for r in reports:
        t = r["trial"]
        environment = r["metrics"].get("environment") or {}
        matrix = r.get("matrixSize", environment.get("matrixSize", LEGACY_MATRIX))
        groups[matrix, t["batch"], t["group"], t["condition"]].append(r)
    out = []
    summaries = defaultdict(lambda: defaultdict(list))
    healthy_count = defaultdict(list)
    for (matrix, batch, group, condition), rs in sorted(groups.items()):
        expected = [
            t
            for i in range(1, MATRIX_COUNTS[matrix][BATCHES.index(batch)] + 1)
            if (t := trial_config(batch, i, matrix=matrix))["group"] == group and t["condition"] == condition
        ]
        formal = [r for r in rs if r["trial"]["kind"] in ("formal", "rerun")]
        by_arm = defaultdict(list)
        for r in formal:
            by_arm[r["trial"]["arm"]].append(r)
        pair = {
            "matrixSize": matrix,
            "batch": batch,
            "group": group,
            "condition": condition,
            "expectedOrder": [t["arm"] for t in expected],
            "observations": [
                {
                    "kind": r["trial"]["kind"],
                    "trial": r["trial"]["trial"],
                    "arm": r["trial"]["arm"],
                    "measurement": r["measurement"]["pass"],
                    "business": r["business"]["pass"],
                    "performance": r["performance"]["verdict"],
                    "inputHash": r["inputHash"],
                }
                for r in rs
            ],
            "comparisons": [],
        }
        out.append(pair)
        if (
            not expected
            or len(expected) != len(formal)
            or sorted(t["trial"] for t in expected) != sorted(r["trial"]["trial"] for r in formal)
            or any(len(by_arm[t["arm"]]) != 1 for t in expected)
        ):
            pair["status"] = "incomplete-or-ambiguous"
            continue
        if len({r["inputHash"] for r in formal}) != 1:
            pair["status"] = "different-input"
            continue
        if len({r["trial"]["load"].get("pollAfterPayment", True) for r in formal}) != 1:
            pair["status"] = "different-ticket-polling"
            continue
        environments = [r["metrics"].get("environment") for r in formal]
        if any(environments):
            fields = ("artifacts", "masks", "otelRatio", "revision", "purchaseHandoff", "outcomeStore")
            if any(
                env is None
                or environments[0] is None
                or any(env.get(k) != environments[0].get(k) for k in fields)
                for env in environments
            ):
                pair["status"] = "different-environment"
                continue
        eligible = all(r["measurement"]["pass"] for r in formal)
        pair["status"] = "comparable" if eligible else "invalid-measurement"
        priority = {
            "fixed": 0,
            "aimd": 1,
            "front": 0,
            "protected": 1,
            "normal": 0,
            "skip": 1,
            "bypass": 0,
            "enabled": 1,
        }
        arms = sorted(by_arm, key=lambda a: int(a) if a.isdecimal() else priority.get(a, 0))
        for ref, comp in combinations(arms, 2):
            a, b = by_arm[ref][0], by_arm[comp][0]
            metrics = {}
            paths = dict(METRICS)
            for k in ("session", "request", "account"):
                paths[k + "ReadsPer10000"] = ("sqlReads", k, "per10000")
            for k in ("pending-get", "issued-get"):
                paths[k + "Rate"] = ("fallback", k, "correctRate")
                paths[k + "P99"] = ("fallback", k, "correctMs", "p99")
            for name, path in paths.items():
                x, y = (value(r["metrics"], *path) for r in (a, b))
                if x is None and y is None:
                    continue
                diff = difference(x, y)
                # 送达口径不同时保留原值，不作同实际输入下的差异结论。
                if not eligible:
                    diff.update(difference=None, changePercent=None)
                metrics[name] = diff
                if diff["difference"] is not None:
                    key = (matrix, batch, condition, ref, comp)
                    summaries[key][name].append(diff["difference"])
            calls = metrics.get("wireCalls", {})
            if calls.get("changePercent") is not None:
                metrics["wireReductionPercent"] = -calls["changePercent"]
            if eligible and batch == "bt-002" and condition == "healthy":
                m = metrics.get("formalCommitCount")
                if m and m["difference"] is not None:
                    healthy_count[matrix].append((m["reference"], m["comparison"]))
            pair["comparisons"].append({"referenceArm": ref, "comparisonArm": comp, "metrics": metrics})
    aggregate = [
        {
            "matrixSize": key[0],
            "batch": key[1],
            "condition": key[2],
            "referenceArm": key[3],
            "comparisonArm": key[4],
            "metrics": {
                k: {"pairs": len(v), "differences": v, "medianDifference": median(v)}
                for k, v in items.items()
            },
        }
        for key, items in sorted(summaries.items())
    ]

    def healthy_total(matrix):
        expected = sum(
            trial_config("bt-002", i, matrix=matrix)["condition"] == "healthy"
            for i in range(1, MATRIX_COUNTS[matrix][1] + 1)
        ) // 2
        pairs = healthy_count[matrix]
        if len(pairs) == expected:
            return difference(sum(x for x, _ in pairs), sum(y for _, y in pairs))
        return None

    return {
        "groups": out, "summary": aggregate,
        "healthyAimdTotalLocks": healthy_total(MATRIX),
        "healthyAimdThreePairTotalLocks": healthy_total(LEGACY_MATRIX),
    }
