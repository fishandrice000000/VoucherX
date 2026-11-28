"""复用 001 的采样和稳态判定口径。"""
from collections import Counter
import json
from pathlib import Path
import subprocess
from statistics import mean
import sys
import time

sys.path.insert(0, str(Path.cwd() / "scripts/eval"))
import run
from evidence import accepted_ids, activity_rejections, confirmation_pairs, epoch_seconds, events, grant_window, percentile, unresolved_claims, write_json

WARMUP = 30
sample_admission = run.sample_admission
run_load = run.run_load


def bucket_snapshot(db):
    return {f"{activity}/{bucket}": int(balance) for activity, bucket, balance in db.sql(
        "SELECT activity_id,bucket_no,remaining_quantity FROM stock_bucket ORDER BY activity_id,bucket_no;")}


def observe_load(options, app, rows, seconds, during=None):
    state = subprocess.check_output(
        ["systemctl", "show", "--property=ActiveState", "--value", "systemd-timesyncd.service"], text=True
    ).strip()
    if state != "inactive":
        raise RuntimeError(f"压测前校时状态为 {state}")
    write_json(app.log.parent / "clock-sync.json", {"before_load": state})
    db = app.services
    write_json(app.log.parent / "buckets-before.json", bucket_snapshot(db))
    paths = {}
    for role in ("mysql", "redis", "broker", "namesrv"):
        pid = int(db.docker("inspect", "-f", "{{.State.Pid}}", db.name(role)).stdout)
        cgroup = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]
        paths[role] = Path("/sys/fs/cgroup" + cgroup) / "cpu.stat"
    app.benchmark_cgroups = paths
    return run_load(options, app, rows, seconds, during)


def observe(app, starting):
    monotonic_ns = time.monotonic_ns()
    wall_ns = time.time_ns()
    at = monotonic_ns / 1_000_000_000 - starting
    cores = {}
    for line in Path("/proc/stat").read_text().splitlines():
        cpu, *values = line.split()
        if cpu != "cpu" and not (cpu.startswith("cpu") and cpu[3:].isdigit()):
            break
        ticks = list(map(int, values[:8]))
        cores[cpu] = [sum(ticks), ticks[3], ticks[4], ticks[7]]
    processes = {"java": run.cpu_seconds(app.process.pid), "driver": time.process_time()}
    for role, path in app.benchmark_cgroups.items():
        try:
            stat = dict(line.split() for line in path.read_text().splitlines())
            processes[role] = int(stat["usage_usec"]) / 1e6
        except (OSError, KeyError, ValueError):
            processes[role] = None
    with (app.log.parent / "cpu.jsonl").open("a") as stream:
        stream.write(json.dumps({"at_s": at, "wall_ns": wall_ns, "monotonic_ns": monotonic_ns, "cores": cores, "cpu_seconds": processes}) + "\n")
    oldest = app.gauge("voucherx.claim.pending.oldest.seconds")
    sample = sample_admission(app, starting)
    return {**sample, "oldest_pending_seconds": oldest}


snapshot = run.Services.snapshot


def observed_snapshot(db):
    result = snapshot(db)
    result["stock_buckets"] = bucket_snapshot(db)
    return result


def cpu_summary(work, end, warmup=WARMUP):
    rows = [json.loads(line) for line in (work / "cpu.jsonl").read_text().splitlines()]
    clock_steps = [abs((b["wall_ns"] - a["wall_ns"]) - (b["monotonic_ns"] - a["monotonic_ns"])) / 1e6
                   for a, b in zip(rows, rows[1:])]
    rows = [row for row in rows if warmup <= row["at_s"] < end]
    if len(rows) < 55:
        raise RuntimeError(f"稳态 CPU 样本不足 {len(rows)}")
    first, last = rows[0], rows[-1]
    elapsed = last["at_s"] - first["at_s"]

    def busy(a, b, key):
        total, idle, iowait, steal = [y - x for x, y in zip(a["cores"][key], b["cores"][key])]
        return 100 * (total - idle - iowait - steal) / total if total else 0

    report = {"wall_step_max_ms": max(clock_steps, default=None)}
    cores = {"service": [f"cpu{x}" for x in range(4, 8)],
             "driver": [f"cpu{x}" for x in range(8, 10)], "wsl": ["cpu"]}
    for group, labels in cores.items():
        core_means = {label: busy(first, last, label) for label in labels}
        points = [mean(busy(a, b, label) for label in labels) for a, b in zip(rows, rows[1:])]
        report[group] = {"average_pct": mean(core_means.values()), "per_cpu_average_pct": core_means,
                         "group_p95_pct": percentile(points, .95), "group_peak_pct": max(points)}
    report["process_single_core_pct"] = {
        role: run.elapsed_cpu(value, last["cpu_seconds"][role], elapsed)
        for role, value in first["cpu_seconds"].items()
    }
    return report


def evaluate(work, trial, summary, ref=None, *, warmup=WARMUP, save=True):
    def read(name):
        return json.loads((work / name).read_text())

    responses = read("responses.json")
    db = read("database.json")
    records = list(events(work / "app.log"))
    end_offset = trial.options.seconds
    end = epoch_seconds(summary["window_end_at"])
    start = epoch_seconds(summary["window_start_at"]) + warmup
    duration = end_offset - warmup
    kinds = {"claim", "redeem"}
    planned = Counter(r["kind"] for r in responses if warmup <= r["offset"] < end_offset)
    sent = [r for r in responses if r["sent"] and warmup <= r["start_s"] < end_offset]
    sent_counts = Counter(r["kind"] for r in sent)
    claims = [r for r in sent if r["kind"] == "claim"]
    redeems = [r for r in sent if r["kind"] == "redeem"]
    ids = {r["request_id"] for r in responses if r["kind"] == "claim"}
    accepted = accepted_ids(db, ids)
    cohort = accepted & {r["request_id"] for r in claims}
    pairs = confirmation_pairs(records, cohort)
    unknown = unresolved_claims(responses)
    grants = grant_window(db, ids, records, start, end, unknown)
    counts = Counter()
    for vals in activity_rejections(claims, records).values():
        counts.update({key: value for key, value in vals.items() if key != "overload_rate"})
    terminal = {r["claim_request_id"]: epoch_seconds(r["confirmed_at"]) for r in records
                if r["event"] == "claim_terminal_confirmed" and r.get("first_completion") == "true"
                and r["claim_request_id"] in accepted}
    drain = max(0., float(max(terminal.values()) - end)) if (
        terminal and accepted == terminal.keys() and summary["drained"] and not (unknown - accepted)) else None
    accepted_in_window = sum(start <= epoch_seconds(r["confirmed_at"]) < end for r in records
                             if r["event"] == "claim_acceptance_confirmed" and r.get("first_acceptance") == "true"
                             and r["claim_request_id"] in accepted)
    samples = [s for s in read("admission.json") if warmup <= s["at_s"] <= s["observed_at_s"] < end_offset]
    pending = [s["pending"] for s in samples if s["pending"] is not None]
    oldest = [s["oldest_pending_seconds"] for s in samples if s["oldest_pending_seconds"] is not None]
    head = [s["pending"] for s in samples if s["at_s"] < warmup + 10 and s["pending"] is not None]
    tail = [s["pending"] for s in samples if s["at_s"] >= end_offset - 10 and s["pending"] is not None]
    growth = mean(tail) - mean(head) if head and tail else None
    active = {str(r["activity"]) for r in claims}
    before = read("buckets-before.json")
    after = db["stock_buckets"]
    buckets = {k: {"before": v, "after": after.get(k), "used": v - after[k] if k in after else None}
               for k, v in before.items() if k.split("/")[0] in active}
    final_grants = sum(db["claims"][key]["status"] == "SUCCEEDED" for key in accepted)
    all_buckets = len(buckets) == trial.options.buckets and all(v["used"] is not None and v["used"] > 0 for v in buckets.values())
    valid_stock = all_buckets and sum(v["used"] for v in buckets.values()) == final_grants
    lag = percentile([(r["start_s"] - r["offset"]) * 1000 for r in sent])
    entry_p99 = percentile([(r["done_s"] - r["start_s"]) * 1000 for r in claims])
    redemption_p99 = percentile([(r["done_s"] - r["start_s"]) * 1000 for r in redeems])
    redemption_success = mean(r["status"] == 200 for r in redeems) if redeems else None
    tps = grants["actual_grants_per_second"]
    target = trial.options.claim_rate
    paused = any(s["paused"] for s in samples)
    incomplete_samples = len(samples) < 55 or len(pending) != len(samples) or len(oldest) != len(samples) or any(
        s["paused"] is None or s["sample.age.seconds"] is None or s["sample.age.seconds"] > 5 for s in samples)
    cpu = cpu_summary(work, end_offset, warmup)
    invalid = {}
    failures = {}
    for check, passed in {
        "correctness": not summary["business_violations"] and final_grants == len(accepted),
        "stock_buckets": valid_stock,
        "driver": summary["shed"] == 0 and lag is not None and lag <= 20,
        "wall_clock": (cpu["wall_step_max_ms"] is not None and cpu["wall_step_max_ms"] <= 10
                       and "Clock moved backwards" not in (work / "app.log").read_text(errors="replace")),
        "pending_samples": not incomplete_samples,
        "confirmation_pairs": len(pairs["paired_ms"]) == len(cohort),
        "drained_with_evidence": drain is not None,
    }.items():
        if not passed:
            invalid[check] = True
    for check, passed in {
        "throughput": tps >= (.95 * (ref if ref is not None else target)),
        "entry_p99": entry_p99 is not None and entry_p99 <= 150,
        "terminal_p99": pairs["p99_ms"] is not None and pairs["p99_ms"] <= 500,
        "pending_growth": growth is not None and growth <= 2,
        "oldest_pending": bool(oldest) and max(oldest) <= 5,
        "drain_sla": drain is not None and drain <= 10,
        "hard_protection": not paused,
        "redemption": not planned["redeem"] or (redemption_success is not None
                                               and redemption_success >= .99 and redemption_p99 <= 150),
    }.items():
        if not passed:
            failures[check] = True
    report = {
        "round": trial.name, "kind": trial.kind, "claim_rate": target, "rate_limit": trial.options.rate,
        "duration": duration, "start_at_epoch": str(start), "end_at_epoch": str(end),
        "planned": {k: planned[k] for k in sorted(kinds)}, "sent": dict(sent_counts),
        "generator_omissions": summary["load"]["shed_by_generator"], "start_lag_p99_ms": lag,
        "new_reservations_of_sent": counts["new_reservation"], "db_accepted_of_sent": len(cohort),
        "first_acceptances_confirmed_in_window": accepted_in_window,
        "entry_outcomes": dict(counts), "client_unknown": dict(Counter(r["kind"] for r in sent if r["status"] is None)),
        "confirmed_grants": len(grants["confirmed_in_window"]), "grant_tps": tps,
        "uncertain_grants": dict(Counter(grants["uncertain"].values())),
        "entry_p99_ms": entry_p99, "terminal_p99_ms": pairs["p99_ms"],
        "redemption_period_requests": len(redeems), "redemption_success": redemption_success,
        "redemption_p99_ms": redemption_p99, "mixed_throughput_reference_tps": ref,
        "pending_peak": max(pending, default=None), "pending_last_minus_first": growth,
        "oldest_pending_peak_s": max(oldest, default=None), "hard_gate_paused": paused,
        "drain_confirmed_upper_s": drain, "bucket_inventory": buckets,
        "database_work_entire_round": summary["database_work"],
        "application_violations": summary["business_violations"],
        "cpu": cpu, "invalid": sorted(invalid), "failures": sorted(failures),
    }
    if save:
        write_json(work / "steady-summary.json", report)
    return report
