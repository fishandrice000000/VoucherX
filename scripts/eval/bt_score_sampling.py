"""对照 250 ms 与 1 s 采集计划核对每条原始序列在正式窗口的覆盖范围。"""

from bt_score import MS, NS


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


def audit(s):
    roles = {
        "mysql",
        "redis",
        "rocketmq-broker",
        "rocketmq-namesrv",
        "mock-channel",
        "channel-mysql",
        "platform",
        "proxy",
    }

    def queues(row):
        d = row.get("diagnostics", {})
        return len(d.get("brokerQueues", [])) == len(d.get("queues", [])) == 8 and bool(d.get("pools"))

    def host(row):
        return roles <= set(row.get("processes", {})) and bool(row.get("cpu"))

    checks = {
        "app-samples": (250 * MS, lambda row: bool(row.get("meters"))),
        "clock": (250 * MS, lambda row: "monoNs" in row),
        "queue-progress": (NS, queues),
        "host": (NS, host),
        "bucket-waits": (
            NS,
            lambda row: isinstance(row.get("waits"), list) and row.get("connections") is not None,
        ),
        "channel-connections": (NS, lambda row: row.get("connections") is not None),
    }
    reports = {}
    for name, (period, check) in checks.items():
        report = coverage(s.rows(name + ".jsonl"), s.begin, s.stop, period, check)
        reports[name] = report
        if not report["covered"]:
            s.problem("resource-window-not-covered", name)
    s.extra["sampleCoverage"] = reports
