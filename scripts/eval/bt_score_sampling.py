"""对照 250 ms 与 1 s 采集计划核对每条原始序列在正式窗口的覆盖范围。"""

from bt_score import MS, NS
import bt_consumer_resources as consumers


def coverage(rows, start, end, interval, usable):
    valid = []
    errors = []
    for row in rows:
        ns = row["ns"]
        if ns < start - interval or ns > end + interval:
            continue
        if "error" not in row and usable(row):
            valid.append(ns)
        elif start <= ns < end:
            errors.append({"ns": ns, "error": row.get("error", "incomplete-sample")})
    valid.sort()
    inside = [t for t in valid if start <= t < end]
    boundaries = [start, *inside, end]
    gaps = [(a, b) for a, b in zip(boundaries, boundaries[1:]) if b - a >= 2 * interval]
    # 一个采样周期内的边界抖动不补点；多个周期完全缺失如实记录。
    return {
        "intervalMs": interval / MS,
        "validSamples": len(inside),
        "firstNs": valid[0] if valid else None,
        "lastNs": valid[-1] if valid else None,
        "unobservedIntervals": gaps,
        "errors": errors,
        "covered": bool(
            inside
            and valid[0] <= start + interval
            and valid[-1] >= end - interval
            and not gaps
            and not errors
        ),
    }


def audit(s, runtime):
    settings = runtime.get("requestedApp", {})
    roles = {
        "mysql",
        "redis",
        "rocketmq-broker",
        "rocketmq-namesrv",
        "mock-channel",
        "platform",
        "proxy",
    }

    if not getattr(s, "mock_memory", False):
        roles.add("channel-mysql")

    def queues(row):
        d = row.get("diagnostics", {})
        return consumers.ready(d, settings) and consumers.pools_ready(d, settings)

    def host(row):
        return roles <= set(row.get("processes", {})) and bool(row.get("cpu"))

    checks = {
        "app-samples": (250 * MS, lambda row: bool(row.get("meters"))),
        "clock": (250 * MS, lambda row: "monoNs" in row),
        "queue-progress": (NS, queues),
        "host": (NS, host),
        "bucket-waits": (
            runtime.get("rowLockIntervalMs", 1000) * MS,
            lambda row: isinstance(row.get("waits"), list) and row.get("connections") is not None,
        ),
        "channel-connections": (NS, lambda row: row.get("connections") is not None),
    }
    def mock_pool(row):
        return {"active", "pending", "acquireCount", "acquireNanos", "timeouts", "max"} <= row.get("pool", {}).keys()

    if getattr(s, "mock_memory", False):
        del checks["channel-connections"]
        checks["mock-ledger"] = (NS, lambda row: (
            row.get("bootId") == runtime.get("mockBootId") and row.get("runId") == runtime.get("project")
            and row.get("format") == runtime.get("mockLedgerFormat")
            and {"heapUsedBytes", "payments", "attempts", "scheduled", "sends", "outstanding", "callbacks", "lastPaidAt"}
            <= row.keys()
        ))
    elif runtime.get("mockPoolSource") == "process":
        checks["mock-pool"] = (NS, mock_pool)
    elif consumers.BASE + "mode" in settings:
        checks["channel-connections"] = (NS, lambda row: row.get("connections") is not None and mock_pool(row))
    reports = {}
    for name, (period, check) in checks.items():
        report = coverage(s.rows(name + ".jsonl"), s.begin, s.stop, period, check)
        reports[name] = report
        if not report["covered"]:
            s.problem("resource-window-not-covered", name)
    s.extra["sampleCoverage"] = reports
