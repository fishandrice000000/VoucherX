"""A2 无人重试的预占巡检。一场、同一活动，plan/review 均离线。"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
import gc
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import threading
import time
import tomllib

from experiment_a1 import (HERE, balances, call, configure, digest, fixture_preflight, instrument,
                           observe_original, poll_claim, redis, run, with_warmup, write_json)
from a1_review import key, problem, read, state, target_rows
from a2_review import (LIMIT_SECONDS, QUIET_SECONDS, checkpoint_ok, coupon_receipt,
                       extra_rows, group, inspect_original, lines, partial_counts, settled_grant, review)
from evidence import inspect_receipts

CONFIG = HERE / "a2.toml"


def prepare(out, jar):
    args = configure({"config": CONFIG, "out": out, "jar": jar}, run.ROOT)
    trial = args.rounds["a2"]
    opts = trial.options
    load, duration = with_warmup(opts)
    extras = extra_rows(1, max(r["user"] for r in load.rows if r["kind"] == "claim"))
    if extras[-1]["user"] + load.redemption_coupons > opts.fixtures["max_users"]:
        raise ValueError("末张夹具账号超过配置预算")
    opts.workload = replace(load, claim_users=extras[-1]["user"])
    opts.seconds += duration
    return args, trial


def checkpoint(app, activity, server, name):
    db = app.services
    meta = f"voucherx:activity:{activity}:1"
    values = redis(db, "EVAL", """
        return {redis.call('HGET',KEYS[1],'quota'), redis.call('HLEN',KEYS[1]..':holders'),
                redis.call('ZCARD',KEYS[1]..':due'), redis.call('HLEN',KEYS[2]),
                redis.call('HGET',KEYS[3],'count'), redis.call('HGET',KEYS[1],'state'),
                redis.call('GET',KEYS[4])}
        """, 4, meta, "voucherx:active-claims:" + server, "voucherx:reservation-ledger:" + server,
                   f"voucherx:activity:{activity}:current")
    quota, holders, due, bindings, count = map(int, values[:5])
    statuses = db.sql(f"SELECT status,COUNT(*) FROM claim_request WHERE activity_id={int(activity)} GROUP BY status")
    return dict(name=name, at=run.iso(timespec="microseconds"), mono=time.monotonic(), quota=quota,
                holders=holders, due=due, bindings=bindings, ledger_count=count, state=values[5], version=values[6],
                buckets=balances(db, activity), statuses={k: int(v) for k, v in statuses})


class Journal:
    """落盘后才发布停止信号。线程只追加原始观测，最终结论统一由 review 复算。"""

    def __init__(self, work, stack):
        self.files = {name: stack.enter_context((work / (name + ".jsonl")).open("x", buffering=1))
                      for name in ("first", "checks", "windows", "points", "drain", "issues")}
        self.lock = threading.Lock()
        self.stop = threading.Event()

    def add(self, name, row):
        with self.lock:
            self.files[name].write(json.dumps(row, ensure_ascii=False) + "\n")
        return row

    def issue(self, category, reason, identity=None):
        self.add("issues", dict(category=category, reason=reason, id=identity, at=run.iso(timespec="microseconds")))
        self.stop.set()

    def receipt(self, app, row, step, method, path, role, body=None):
        return self.add("checks", {**row, "step": step, "sent": True, "method": method,
                                   **call(app, path, role, body)})


class InspectionWatch:
    """独立消费只读 Redis 事件，不占用 HTTP 发流线程或修改巡检索引。"""

    def __init__(self, app, journal, originals):
        self.app, self.journal, self.originals = app, journal, originals
        self.finished = threading.Event()
        self.new, self.recovered = {}, {}
        self.thread = threading.Thread(target=self.watch, name="a2-inspection")

    def watch(self):
        cursor = 0
        try:
            while True:
                scan_started_us = time.time_ns() // 1000
                for raw in redis(self.app.services, "LRANGE", "eval:a2:events", cursor, -1):
                    e = json.loads(raw)
                    cursor += 1
                    rid = e["request"]
                    if rid not in self.originals:
                        continue
                    if e["op"] == "reserve" and e["dropped"]:
                        self.new[rid] = int(e["at_us"])
                    if e["op"] == "settle" and e["result"] == "SETTLED":
                        if not settled_grant(e) or rid in self.recovered:
                            self.journal.issue("failure", "incorrect_settlement", rid)
                        row = self.originals[rid]
                        reply = self.journal.receipt(self.app, row, "recovered", "GET", "/api/claims/" + rid, row["user"])
                        if not coupon_receipt(row, reply):
                            self.journal.issue("failure", "coupon_lookup", rid)
                        self.recovered[rid] = int(e["at_us"])
                if not self.journal.stop.is_set():
                    for rid, at in self.new.items():
                        if self.recovered.get(rid, scan_started_us) - at > LIMIT_SECONDS * 1_000_000:
                            self.journal.issue("failure", "settlement_timeout", rid)
                            break
                if self.finished.wait(.35):
                    return
        except Exception as exc:
            self.journal.issue("invalid", f"inspection_observer: {exc!r}")

    def wait_recovered(self, ids):
        deadline = time.monotonic() + LIMIT_SECONDS + 1
        while not self.journal.stop.is_set():
            if all(rid in self.recovered for rid in ids):
                return True
            if time.monotonic() >= deadline:
                self.journal.issue("invalid", "missing_settlement_evidence",
                                   [rid for rid in ids if rid not in self.recovered])
                break
            self.journal.stop.wait(.15)
        return False


def observe_window(app, journal, row, server):
    trace = {"request_id": key(row)}
    try:
        observe_original(app, row, server, trace)
    except Exception as exc:
        trace["error"] = repr(exc)
    journal.add("windows", trace)
    if (trace.get("error") or trace["holder"] != key(row) or trace["claim_rows"] or trace["coupon_rows"]
            or not problem(trace["lookup"], 404, "CLAIM_NOT_FOUND")):
        journal.issue("invalid", "missing_window", key(row))


def initial_load(app, rows, targets, journal, server):
    opts = app.options
    start = time.monotonic() + .5

    def active_rows():
        for row in rows:
            if journal.stop.is_set():
                break
            yield row
    with ThreadPoolExecutor(20) as observers, ThreadPoolExecutor(opts.concurrency) as pool:
        def send(application, row, budget, starting):
            if journal.stop.is_set():
                budget.release()
                return journal.add("first", {**row, "sent": False, "omission_reason": "stopped"})
            reply = journal.add("first", run.perform(application, row, budget, starting))
            if key(row) in targets:
                observers.submit(observe_window, app, journal, row, server)
                if not problem(reply, 503, "OUTCOME_UNKNOWN"):
                    journal.issue("invalid", "target_first_reply", key(row))
            elif reply["status"] != (202 if row["kind"] == "claim" else 200):
                journal.issue("failure", "ordinary_first_reply", key(row))
            return reply
        futures, omitted = run.dispatch_rows(pool, opts, app, active_rows(), start, worker=send)
        for item in omitted:
            journal.add("first", item)
        for future in futures:
            future.result()
        if omitted:
            journal.issue("invalid", "generator_omissions", [key(r) for r in omitted])


def grant(app, journal, row):
    rid, user = key(row), row["user"]
    post = journal.receipt(app, row, "grant", "POST", run.CLAIM_PATH.format(row["activity"]), user, {"requestId": rid})
    if post["status"] != 202 or state(post) != "PENDING":
        journal.issue("failure", "grant_post", rid)
        return None
    polls = []
    final = poll_claim(app, row, polls)
    for p in polls:
        journal.add("checks", {**row, **p, "method": "GET", "sent": True, "step": "query"})
    body = final.get("body")
    coupon = body.get("coupon") if isinstance(body, dict) else None
    if (final["status"] != 200 or state(final) != "SUCCEEDED" or not isinstance(coupon, dict)
            or coupon.get("userId") != user or coupon.get("activityId") != row["activity"]
            or coupon.get("claimRequestId") != rid or not coupon.get("id")):
        journal.issue("failure", "grant_coupon", rid)
        return None
    return coupon["id"]


def last_coupon(app, journal, watch, extras, point, server):
    abandoned, challenger, probe = extras

    def submit(row, step):
        return journal.receipt(app, row, step, "POST", run.CLAIM_PATH.format(row["activity"]),
                               row["user"], {"requestId": key(row)})
    if not problem(submit(abandoned, "abandon"), 503, "OUTCOME_UNKNOWN"):
        journal.issue("invalid", "last_injection", key(abandoned))
        return
    observe_window(app, journal, abandoned, server)
    if not point("held", 1, 0, held=1):
        return
    if not problem(submit(challenger, "deny"), 409, "NO_QUOTA_AVAILABLE"):
        journal.issue("failure", "last_denial", key(challenger))
        return
    if not watch.wait_recovered([key(abandoned)]) or not point("granted", 0, 0):
        return
    probe_activity = app.publish("a2-recovery", 1, 1)
    app.await_entry([probe_activity])
    coupon = grant(app, journal, {**probe, "activity": probe_activity})
    if not coupon or journal.stop.is_set():
        return
    no = "a2-recovery-redemption"
    redeem = dict(kind="redeem", request_no=no, coupon=coupon)
    for method in ("POST", "GET"):
        path = run.REDEEM_PATH if method == "POST" else run.REDEEM_PATH + "?requestNo=" + no
        body = {"requestNo": no, "couponId": coupon} if method == "POST" else None
        p = journal.receipt(app, redeem, "redeem", method, path, "merchant", body)
        if p["status"] != 200 or not isinstance(p["body"], dict) or p["body"].get("couponId") != coupon:
            journal.issue("failure", "recovery_redemption", no)
            return
    if not point("quiet_start", 0, 0):
        return
    if not journal.stop.wait(QUIET_SECONDS):
        point("quiet_end", 0, 0)


def measure(app, rows, activities, seconds):
    work, db, opts = app.work, app.services, app.options
    activity, = activities
    targets = target_rows(rows)
    extras = extra_rows(activity, max(r["user"] for r in rows if r["kind"] == "claim"))
    abandoned, challenger, _ = extras
    originals = {**targets, key(abandoned): abandoned}
    server = app.await_entry(activities)
    all_buckets = {f"{a}/{b}": int(q) for a, b, q in db.sql("SELECT activity_id,bucket_no,remaining_quantity FROM stock_bucket")}
    fixture = fixture_preflight(opts, read(work / "observed-config.json"), all_buckets, activities)
    fixture["redemption_inputs"] = run.redemption_fixture_counts(db, opts, activities)
    write_json(work / "preflight.json", fixture)
    write_json(work / "targets.json", list(originals))
    with ExitStack() as stack:
        journal = Journal(work, stack)
        watch = InspectionWatch(app, journal, originals)

        def point(name, stock, quota, held=0):
            if journal.stop.is_set():
                return False
            p = checkpoint(app, activity, server, name)
            deadline = time.monotonic() + opts.drain_timeout
            while (name in ("bulk", "quiet_start") and
                   (p["holders"] or p["bindings"] or p["ledger_count"] or p["statuses"].get("PENDING")) and time.monotonic() < deadline):
                journal.add("drain", p)
                if journal.stop.wait(.2):
                    return False
                p = checkpoint(app, activity, server, name)
            journal.add("points", p)
            if not checkpoint_ok(p, stock, quota, held=held, initial=opts.workload.quantity_per_activity, buckets=opts.buckets):
                journal.issue("failure", "checkpoint_" + name)
                return False
            return True
        try:
            preissued = opts.workload.redemption_coupons
            if (not fixture["passed"] or fixture["redemption_inputs"] !=
                    {"issued": preissued, "activities": 1, "eligible": preissued, "already_redeemed": 0}):
                journal.issue("invalid", "preflight")
                return
            manifest = [v for rid in originals for v in (rid, "abandon")]
            if redis(db, "HSET", "eval:a2:targets", *manifest, key(challenger), "observe") != [str(len(originals) + 1)]:
                journal.issue("invalid", "dirty_target_manifest")
                return
            if not point("start", opts.workload.quantity_per_activity, opts.workload.quantity_per_activity):
                return
            gc.collect()
            watch.thread.start()
            # 与稳态发生器一致，在定时发流窗口避开 Python 循环回收的长暂停。
            gc_enabled = gc.isenabled()
            gc.disable()
            try:
                initial_load(app, rows, targets, journal, server)
            finally:
                if gc_enabled:
                    gc.enable()
            if not watch.wait_recovered(targets) or not point("bulk", 1, 1):
                return
            # 先逐笔复核正式段，余下的一张专供末张归属验证。
            bulk_db = db.snapshot()
            write_json(work / "bulk-database.json", bulk_db)
            validate_bulk(work, db, targets, bulk_db, journal)
            if not journal.stop.is_set():
                last_coupon(app, journal, watch, extras, point, server)
        except Exception as exc:
            journal.issue("invalid", f"execution: {exc!r}")
        finally:
            watch.finished.set()
            if watch.thread.ident is not None:
                watch.thread.join()
            if journal.stop.is_set():
                try:
                    journal.add("points", checkpoint(app, activity, server, "incident"))
                except Exception as exc:
                    journal.issue("invalid", f"incident_checkpoint: {exc!r}")
            # 一个依赖取证失败时继续回收其余来源，保留部分可重建的反例。
            for name, collect in (("redis-events", lambda: read_events(db)),
                                  ("dropped", lambda: redis(db, "SMEMBERS", "eval:a2:dropped")),
                                  ("database", db.snapshot)):
                try:
                    write_json(work / (name + ".json"), collect())
                except Exception as exc:
                    journal.issue("invalid", f"collect_{name}: {exc!r}")


def read_events(db):
    return [json.loads(line) for line in redis(db, "LRANGE", "eval:a2:events", 0, -1)]


def validate_bulk(work, db, targets, snapshot, journal):
    first = lines(work / "first.jsonl")
    received = {key(r): r for r in first}
    checks = lines(work / "checks.jsonl")
    errors = inspect_receipts(first + checks, snapshot)
    bad = [key(r) for r in first if r["kind"] == "claim" and key(r) not in targets
           and snapshot["claims"].get(key(r), {}).get("status") != "SUCCEEDED"]
    if errors or bad:
        journal.issue("failure", "bulk_mysql", [errors, bad])
        return
    windows = group(lines(work / "windows.jsonl"), "request_id")
    finals = group(checks, "request_id")
    events = group(read_events(db), "request")
    for rid, row in targets.items():
        evidence = inspect_original(row, [received[rid]], windows[rid], events[rid], finals[rid],
                                    snapshot["claims"].get(rid))
        for reason in ("failures", "invalid"):
            if evidence[reason]:
                journal.issue("failure" if reason == "failures" else "invalid", evidence[reason], rid)
                return


def execute(out, jar):
    with tempfile.TemporaryDirectory(prefix="vx-a2-") as scratch:
        derived = Path(scratch) / "a2.jar"
        instrument(jar, derived, HERE / "observe-inspection.lua")
        args, trial = prepare(out, derived)
        out.mkdir(parents=True, exist_ok=False)
        cpu = run.bind_driver(args.cpu)
        run.require_cpu_mask(cpu, args.cpu.driver, "发生器")
        write_json(out / "environment.json", dict(commit=run.command("git", "rev-parse", "HEAD").stdout.strip(),
                   dirty=bool(run.command("git", "status", "--porcelain").stdout), source_jar=digest(jar),
                   experiment_jar=digest(derived), config_sha256=digest(CONFIG),
                   logical_sha256=trial.options.workload.logical_sha256, driver_cpus=sorted(cpu)))
        with run.Services(out, args.redis, args.cpu) as db:
            masks = db.observe_cpus()
            write_json(out / "services.json", {"cpus": masks, "redis": db.redis_config()})
            for name, mask in masks.items():
                for value in mask.values():
                    run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
            run.run_round(db, trial, measure=measure)
    return report(out, save=True)


def report(out, *, save=False):
    try:
        result = review(out / "a2")
        environment = read(out / "environment.json")
        app = read(out / "a2/app-config.json")
        config = tomllib.loads(CONFIG.read_text())
        result["config_verified"] = (environment["config_sha256"] == digest(CONFIG)
                                     and environment["driver_cpus"] == [8, 9] and app["cpu"]["effective_cpus"] == "4-7"
                                     and app["otel"] is None
                                     and all(app["app"].get(k) == v for k, v in config["app"].items()))
        if not result["config_verified"]:
            result["invalid"].append({"reason": "effective_configuration"})
            result["passed"] = False
        if environment["logical_sha256"] != read(out / "a2/plan.json")["logical_sha256"]:
            result["invalid"].append({"reason": "environment_plan_mismatch"})
            result["passed"] = False
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError) as exc:
        issues_path = out / "a2/issues.jsonl"
        try:
            issues = lines(issues_path) if issues_path.exists() else []
        except (OSError, ValueError):
            issues = []
        result = {**partial_counts(out / "a2"), "passed": False, "invalid": [{"reason": f"incomplete_archive: {exc}"}],
                  "failures": [i for i in issues if i.get("category") == "failure"]}
    if save:
        write_json(out / "review.json", result)
    print(json.dumps({k: v for k, v in result.items() if k != "targets"}, ensure_ascii=False, indent=2))
    return result["passed"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "review", "run"))
    parser.add_argument("--out", type=Path)
    parser.add_argument("--jar", type=Path, default=run.ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar")
    cli = parser.parse_args()
    if cli.action == "plan":
        with tempfile.TemporaryDirectory() as scratch:
            _, trial = prepare(Path(scratch) / "plan", cli.jar)
            load = trial.options.workload
            print(json.dumps(dict(stock=load.quantity_per_activity, accounts=load.claim_users + load.redemption_coupons,
                                  warmup_claims=6750, formal_claims=21000, formal_redemptions=1200,
                                  targets=len(target_rows(load.rows)), last_original=1, challengers=1, recovery_users=1,
                                  logical_sha256=load.logical_sha256), indent=2))
        return 0
    out = cli.out or (Path(os.environ["VOUCHERX_RESULT_DIR"]) / "report" if os.getenv("VOUCHERX_RESULT_DIR") else None)
    if out is None:
        parser.error("需要 --out 或 VOUCHERX_RESULT_DIR")
    passed = report(out) if cli.action == "review" else execute(out.resolve(), cli.jar.resolve())
    return 0 if passed else 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, run.interrupted)
    signal.signal(signal.SIGHUP, run.interrupted)
    sys.exit(main())
