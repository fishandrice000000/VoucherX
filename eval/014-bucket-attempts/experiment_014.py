"""在 WSL 隔离环境回放相同尾券负载，或离线预览、复算。"""

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import signal
import sys
import threading
import time
import tomllib

from tail_window import (ACCOUNTS, ATTEMPTS, BUCKETS, QUANTITY, RANDOM_ACCOUNTS, SEED, TAIL, digest,
                         make_plan, read, score, tail_balances)
import run
from config import configure
from evidence import ReconciliationError, fixture_preflight, inspect_receipts, percentile, reconcile_business, write_json
from workload import Workload

HERE = Path(__file__).resolve().parent
BASE = HERE.parent / "013-admission-rate/013-18.toml"
sys.path.insert(0, str(HERE.parent / "002-otel-impact"))
from observe import bucket_snapshot

TRIO = (24, 16, 8)
SLA_FAILURES = {"drain_sla", "grant_sla", "entry_sla"}


def configure_pair(out, jar, rows, random_accounts, budgets=(16, 2)):
    base = tomllib.loads(BASE.read_text())
    environment = {k: base["environment"][k] for k in ("jvm", "redis", "rocketmq", "cpu")}
    accounts = RANDOM_ACCOUNTS if random_accounts else ACCOUNTS
    document = {"version": 1, "mode": "capacity", "environment": environment, "app": base["app"],
                "load": {"kind": "claim", "seconds": 16, "claim_rate": 128, "concurrency": 64,
                         "drain_timeout_seconds": 30, "seed": SEED},
                "fixtures": {"activity_count": 1, "buckets": BUCKETS, "quantity_per_activity": QUANTITY,
                             "max_users": accounts, "user_distribution": "uniform" if random_accounts else "round-robin",
                             "claim_users": accounts},
                "rounds": [{"name": f"budget-{n}", "app": {ATTEMPTS: n}} for n in budgets]}
    args = configure({"out": out, "jar": jar}, run.ROOT, document_override=document)
    for trial in args.rounds.values():
        trial.options.workload = Workload(tuple(rows), accounts, 0, QUANTITY, digest(rows))
    return args


def event_counters(app):
    counts = {}
    for meter, tags in (("voucherx.operation.events", ("grant_contention", "grant_lock_failure", "message_retry",
                                                       "message_redelivered")),
                        ("voucherx.claim.entry", ("new_reservation", "first_acceptance", "no_quota",
                                                  "overload_rejection", "breaker_rejection"))):
        for tag in tags:
            status, body = app.request(f"/actuator/metrics/{meter}?tag=event:{tag}", management=True)
            if status == 404:
                counts[tag] = 0  # Micrometer 在事件首次发生时注册该标签。
            elif status == 200:
                count = run.count_measurement(body["measurements"])
                if count is None:
                    raise ValueError(f"事件计数缺少 COUNT {tag}")
                counts[tag] = count
            else:
                raise RuntimeError(f"事件计数读取失败 {tag} HTTP {status}")
    return counts


def entry_state(app, activity, run_id):
    db = app.services

    def redis(*args):
        return db.docker("exec", db.name("redis"), "redis-cli", "--raw", *args).stdout.splitlines()

    state, quota, holds = redis("HMGET", f"voucherx:activity:{activity}:1", "state", "quota", "count")
    rate, credit, last = map(int, redis("HMGET", f"voucherx:reservation-ledger:{run_id}", "rate", "credit", "last"))
    seconds, micros = map(int, redis("TIME"))
    now = seconds * 1000 + micros // 1000
    capacity = app.options.capacity * 1000
    return {"state": state, "quota": int(quota), "holds": int(holds), "rate": rate,
            "raw_credit": credit, "last_ms": last, "redis_ms": now,
            "available_credit": min(capacity, credit + max(0, now - last) * rate),
            "paused": app.gauge("voucherx.admission.paused"), "observed_rate": app.gauge("voucherx.admission.rate")}


def ready_entry(app, activity, run_id):
    state = entry_state(app, activity, run_id)
    if (state["state"] == "ENABLED" and state["quota"] == TAIL and state["holds"] == 0
            and state["rate"] == state["observed_rate"] == app.options.rate and state["paused"] == 0
            and state["available_credit"] == app.options.capacity * 1000):
        return state
    return None


@contextmanager
def clock_samples(work):
    samples = []
    stop = threading.Event()

    def observe():
        while not stop.is_set():
            samples.append(time.time_ns() - time.monotonic_ns())
            stop.wait(.1)

    thread = threading.Thread(target=observe)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        samples.append(time.time_ns() - time.monotonic_ns())
        write_json(work / "clock.json", samples)


def snapshot(db):
    return {**db.snapshot(), "stock_buckets": bucket_snapshot(db)}


def replay(app, phase, rows, duration):
    selected = [r for r in rows if r["phase"] == phase]
    replies, admission, window, _ = run.run_load(app.options, app, selected, duration)
    write_json(app.work / f"{phase}-responses.json", replies)
    write_json(app.work / f"{phase}-admission.json", admission)
    return replies, window


def run_trial(db, trial, rows, random_accounts):
    opts, work = trial.options, db.out
    accounts = opts.workload.claim_users
    route = run.round_route("bucket_tail")
    db.initialize_broker(*route, opts.environment["rocketmq"])
    with run.Application(db, work, trial, accounts, "app", route=route) as app:
        activity, = run.seed_fixtures(db, app, rows, BUCKETS, "bucket-tail")
        run_id = app.await_entry([activity])
        rows = [{**r, "activity": activity} for r in rows]
        plan = {"activity": activity, "random_accounts": random_accounts,
                "logical_sha256": opts.workload.logical_sha256, "rows": rows}
        write_json(work / "plan.json", plan)
        expected_consumer = opts.effective_app[run.DELIVERY + "consumer-concurrency"]
        run.eventually(lambda: app.gauge("voucherx.claim.delivery.consumer.concurrency") == expected_consumer, 20)
        consumer = app.gauge("voucherx.claim.delivery.consumer.concurrency")
        status, _ = app.request("/api/claims/00000000-0000-4000-8000-000000000000", accounts)
        observed = {"pools": run.metric_snapshot(app)["pools"], "grant_consumer_concurrency": consumer,
                    "fixture_accounts": int(db.sql("SELECT COUNT(*) FROM `user`")[0][0]),
                    "last_claim_account_checked": accounts if status == 404 else None,
                    "rocketmq_queues": db.topic_queues(route[0])}
        initial = bucket_snapshot(db)
        preflight = fixture_preflight(opts, observed, initial, [activity])
        write_json(work / "fixture.json", {"observed": observed, "published": initial, **preflight})
        if not preflight["passed"]:
            raise ValueError(f"发布夹具未通过核验 {preflight['checks']}")

        prepare, _ = replay(app, "prepare", rows, (QUANTITY - TAIL) / 128)
        drained = run.drained(db, [activity], opts.drain_timeout)
        before = snapshot(db)
        write_json(work / "database-before.json", before)
        accepted, _, _ = reconcile_business(work, plan, activity, initial, prepare, before)
        if (not drained or len(accepted) != QUANTITY - TAIL or inspect_receipts(prepare, before)
                or any(r.get("status") not in (200, 202) for r in prepare) or set(before["claims"]) != accepted
                or before["stock_buckets"] != tail_balances(activity, rows)):
            raise ReconciliationError("准备段申请或逐桶余额不符")
        try:
            entry = run.eventually(lambda: ready_entry(app, activity, run_id), 15)
        except RuntimeError:
            write_json(work / "entry-before.json", entry_state(app, activity, run_id))
            raise
        write_json(work / "entry-before.json", entry)
        meters = event_counters(app)
        counters = db.database_counters()
        with clock_samples(work):
            replies, window = replay(app, "tail", rows, 1.6)
            rechecks = run.verify_uncertain(app, replies)
            write_json(work / "unknown-rechecks.json", rechecks)
            window["drained"] = run.drained(db, [activity], opts.drain_timeout)
            write_json(work / "window.json", window)
            write_json(work / "database-counters.json", {"before": counters, "after": db.database_counters()})
            write_json(work / "event-counters.json", {"before": meters, "after": event_counters(app)})
            write_json(work / "database-after.json", snapshot(db))
    result = score(work, opts.effective_app[ATTEMPTS])
    write_json(work / "summary.json", result)
    return result


def pair_report(results, order=(16, 2)):
    metrics = ("accepted", "granted", "remaining", "empty_first_success", "grant_p99_ms", "last_coupon_ms",
               "last_32_ms", "drain_ms", "updates_per_grant", "queries_per_grant")
    rows = {}
    for budget, result in results.items():
        rows[budget] = {**{k: result[k] for k in metrics}, "contention": result["event_counts"]["grant_contention"],
                        "invalid": result["invalid"], "failures": result["failures"],
                        "short_of_target": result["short_of_target"]}
    if tuple(order) == TRIO:
        for budget, result in results.items():
            waits = result["confirmation_pairs"]["paired_ms"].values()
            rows[budget].update(confirmation_p50_ms=percentile(waits, .5),
                                waited_at_least_5s=sum(ms >= 5000 for ms in waits))
        metrics += ("confirmation_p50_ms", "waited_at_least_5s")
    comparable = (set(rows) == set(order) and all(not row["invalid"] and not row["short_of_target"]
                  and all(f in SLA_FAILURES for f in row["failures"])
                  for row in rows.values()))
    report = {"order": list(results), "full_tail_comparable": comparable, "rounds": rows}
    for budget in order:
        if budget == 16:
            continue
        delta = {}
        if 16 in rows and budget in rows:
            for key in (*metrics, "contention"):
                left, right = rows[16][key], rows[budget][key]
                delta[key] = right - left if left is not None and right is not None else None
        report[f"delta_{budget}_minus_16"] = delta
    return report


def execute(args, order, rows, random_accounts):
    cpus = run.bind_driver(args.cpu)
    run.require_cpu_mask(cpus, args.cpu.driver, "Python")
    args.out.mkdir(parents=True, exist_ok=False)
    with args.jar.open("rb") as jar:
        jar_hash = hashlib.file_digest(jar, "sha256").hexdigest()
    write_json(args.out / "environment.json", {"commit": run.command("git", "rev-parse", "HEAD").stdout.strip(),
               "worktree_dirty": bool(run.command("git", "status", "--porcelain").stdout), "order": order,
               "jar_sha256": jar_hash, "cpu": args.cpu.requested, "effective_driver": run.cpu_list(cpus),
               "baseline_sha256": hashlib.sha256(BASE.read_bytes()).hexdigest(), "logical_sha256": digest(rows),
               "random_accounts": random_accounts})
    results = {}
    for index, budget in enumerate(order):
        if index:
            time.sleep(60)
        trial = args.rounds[f"budget-{budget}"]
        work = args.out / trial.name
        work.mkdir()
        print(f"开始 {trial.name}", flush=True)
        with run.Services(work, args.redis, args.cpu) as db:
            masks = db.observe_cpus()
            write_json(work / "services.json", {"cpus": masks, "redis": db.redis_config()})
            for name, mask in masks.items():
                for value in mask.values():
                    run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
            results[budget] = run_trial(db, trial, rows, random_accounts)
        report = pair_report(results, order)
        write_json(args.out / "pair.json", report)
        invalid = results[budget]["invalid"]
        if tuple(order) == TRIO:
            # SQL 摘要单独失配仍保留原标记，完成其余独立场后统一反馈。
            invalid = [f for f in invalid if f != "stock_sql_coverage" and not f.startswith("stock_sql_counters:")]
        if invalid or set(results[budget]["failures"]) - SLA_FAILURES:
            raise RuntimeError(f"{trial.name} 计量、正确性或排空证据异常，详见 {work}")
    if any(r["invalid"] for r in results.values()):
        raise RuntimeError(f"本批次已结束，库存 SQL 计数未通过校验，详见 {args.out}")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "pilot", "reverse", "review"))
    parser.add_argument("--random-accounts", action="store_true", help="从满库存起用同一组均匀抽样的不重复账号回放两场")
    parser.add_argument("--random-trio", action="store_true", help="按 24、16、8 各运行一场随机账号负载")
    parser.add_argument("--out", type=Path, help="执行的全新目录；复算时指定已有配对目录")
    parser.add_argument("--jar", type=Path, default=run.ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar")
    cli = parser.parse_args()
    if cli.random_trio and cli.action not in ("plan", "pilot"):
        parser.error("--random-trio 用于 plan 或 pilot；review 自动读取归档顺序")
    if cli.action == "review":
        if not cli.out:
            parser.error("review 需要 --out 指定回收目录")
        order = read(cli.out / "environment.json")["order"]
        results = {n: score(cli.out / f"budget-{n}", n) for n in order
                   if (cli.out / f"budget-{n}/database-after.json").is_file()}
        report = {**pair_report(results, order), "missing_rounds": [n for n in order if n not in results]}
    else:
        random_accounts = cli.random_accounts or cli.random_trio
        budgets = TRIO if cli.random_trio else (16, 2)
        order = budgets[::-1] if cli.action == "reverse" else budgets
        rows = make_plan(random_accounts)
        out = cli.out
        if out is None and "VOUCHERX_RESULT_DIR" in os.environ:
            out = Path(os.environ["VOUCHERX_RESULT_DIR"]) / "report"
        if out is None and cli.action != "plan":
            parser.error("执行需要 --out 或远程任务的 VOUCHERX_RESULT_DIR")
        args = configure_pair(out or Path(f"/tmp/voucherx-014-preview-{os.getpid()}"), cli.jar, rows, random_accounts, budgets)
        if cli.action == "plan":
            balances = tail_balances(1, rows)
            report = {"pilot": budgets, "logical_sha256": digest(rows), "prepare": QUANTITY - TAIL,
                      "tail": TAIL, "empty_first": sum(balances[f"1/{r['first_bucket']}"] == 0
                                                       for r in rows if r["phase"] == "tail"),
                      "tail_batches": 16, "batch_size": 16, "spacing_ms": 100, "cpu": args.cpu.requested,
                      "effective_app": {k: t.options.app for k, t in args.rounds.items()}}
            if not cli.random_trio:
                report["reverse"] = [2, 16]
        else:
            report = execute(args, order, rows, random_accounts)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    signal.signal(signal.SIGHUP, run.interrupted)
    signal.signal(signal.SIGTERM, run.interrupted)
    main()
