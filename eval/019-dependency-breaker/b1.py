"""B1 固定和六号随机负载。每个试次在单独进程和临时容器中运行。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import gc
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(ROOT / "scripts/eval"), str(HERE.parent / "017-idempotency"),
                str(HERE.parent / "015-claim-recovery")]
import run
from config import configure
from evidence import fixture_preflight, inspect_receipts, reply_code, write_json
from experiment_a1 import balances, call, digest, poll_claim, recovery_probe, with_warmup
from experiment_015 import boundary, broker_archive

FIXED = HERE.parent / "017-idempotency/a2.toml"
RANDOM = HERE.parent / "013-admission-rate"
JAR = ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar"
TOPIC, GROUP = run.round_route("b1")
RANDOM_GROUPS = [(131702, 20, "ABC"), (131703, 106, "CBA"), (131705, 42, "BCA"),
                 (131701, 2, "ACB"), (131704, 24, "CAB")]


def cases(suite="b1"):
    if suite == "retry":
        return [dict(name=f"F1-{batch}-{delay}", seed=19001, arm="A", warmup=90,
                     offset=30, duration=30, cooldown="1s",
                     retry={"retry-batch": batch, "scan-delay": delay})
                for batch, delay in ((32, "1s"), (64, "500ms"))]
    if suite == "cooldown":
        return [dict(name=f"F1-{seconds}s", seed=19001, arm="A", warmup=90,
                     offset=30, duration=30, cooldown=f"{seconds}s") for seconds in (3, 1)]
    items = []
    for kind, groups in [("F", [(19001, 30, "AB"), (19002, 30, "BA"), (19003, 30, "AB")]),
                         ("R", RANDOM_GROUPS)]:
        for i, (seed, offset, arms) in enumerate(groups, 1):
            for arm in arms:
                items.append(dict(name=f"{kind}{i}-{arm}", seed=seed, arm=arm,
                                  warmup=90, offset=offset, duration=30))
    return items


SMOKE = dict(name="smoke", seed=19000, arm="A", warmup=0, offset=8, duration=30)


def read(path):
    return json.loads(path.read_text())


def settings(case, out, jar):
    fixed = tomllib.loads(FIXED.read_text())
    if case["name"].startswith("R"):
        path = RANDOM / ("013-17.toml" if case["seed"] <= 131702 else "013-18.toml")
        doc = tomllib.loads(path.read_text())
        original = next(r for r in doc["rounds"] if r["name"] == f"healthy-{case['seed']}-aimd")
        doc["rounds"] = [dict(original, name="b1")]
        doc.pop("batch")
        doc["environment"]["otel"] = {"enabled": False}
        doc["app"].update(fixed["app"])
    else:
        doc, path = fixed, FIXED
        doc["rounds"] = [{"name": "b1"}]
        doc["load"]["seed"] = case["seed"]
        doc["fixtures"].update(quantity_per_activity=100000, max_users=80000)
        if case["name"] == "smoke":
            doc["load"].update(seconds=65, claim_rate=35, redemption_rate=2)
    app = doc["app"]
    app["logging.level.com.voucherx.admission"] = "DEBUG"
    if case["arm"] == "B":
        app["voucherx.claim.delivery.breaker-minimum"] = 1000000
    if case["arm"] == "C":
        app["voucherx.claim.admission.adaptive"] = False
        app["voucherx.claim.redis.tokens-per-second"] = 210
    if "cooldown" in case:
        app["voucherx.claim.delivery.breaker-cooldown"] = case["cooldown"]
    for key, value in case.get("retry", {}).items():
        app[f"voucherx.claim.delivery.{key}"] = value
    args = configure({"config": path, "out": out, "jar": jar}, ROOT, document_override=doc)
    trial = args.rounds["b1"]
    opts = trial.options
    if case["name"].startswith("F"):
        opts.workload, extra = with_warmup(opts)
        opts.seconds += extra
    opts.workload = replace(opts.workload, claim_users=opts.workload.claim_users + 2)
    return args, trial


class Services(run.Services):
    def container(self, role, *args, environment=None):
        if role == "broker":
            args = list(args)
            args[args.index("-p") + 1] = f"127.0.0.1::{self.broker_port}"
        return super().container(role, *args, environment=environment)


@contextmanager
def transport(db, topic=TOPIC):
    with (db.out / "link.log").open("x") as log:
        proc = subprocess.Popen([sys.executable, "-B", str(HERE / "broker_link.py"), str(db.out),
                                 str(db.broker_port), str(db.mapped_port("broker", db.broker_port)),
                                 topic, *map(str, sorted(db.cpu.collector))], stdout=log, stderr=log)
        try:
            def ready():
                if proc.poll() is not None:
                    raise RuntimeError("Broker 实验链路提前退出，详见 link.log")
                return (db.out / "link-ready").exists()
            run.eventually(ready, 8)
            yield
            ready()
        finally:
            proc.terminate()
            proc.wait(timeout=8)


base_sample = run.sample_admission


def sample(app, origin):
    mono = time.monotonic_ns()
    wall = time.time_ns()
    row = base_sample(app, origin)
    row.update(mono_ns=mono, wall_ns=wall,
               oldest_pending_seconds=app.gauge("voucherx.claim.pending.oldest.seconds"))
    return row


class Application(run.Application):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.settings.update({"voucherx.eval.delivery-generation": "old",
                              "logging.level.com.voucherx.coupon.grant.RocketMqGrantProducer": "DEBUG",
                              "logging.level.com.voucherx.coupon.grant.MySqlPendingClaimRetryJob": "DEBUG"})
        self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings)
        self.metadata["app"] = self.settings


def broker_lag(db, topic=TOPIC, group=GROUP):
    last = ""
    for attempt in range(6):
        result = db.docker("exec", db.name("broker"), "sh", "mqadmin", "consumerProgress",
                           "-n", "namesrv:9876", "-g", group, check=False, timeout=25)
        last = result.stdout + result.stderr
        rows = [line.split() for line in last.splitlines() if line.split()[:1] == [topic]]
        # mqadmin prints Topic, Broker, QID, BrokerOffset, ConsumerOffset, ClientIP, Diff, LastTime.
        if len(rows) == 8 and {int(r[2]) for r in rows} == set(range(8)) and all(r[3] == r[4] for r in rows):
            return True, last
        time.sleep(2)
    return False, last


def monotonic_window(out, case, origin):
    start = round((origin + case["warmup"] + case["offset"]) * 1e9)
    end = start + case["duration"] * 10**9
    offset = time.time_ns() - time.monotonic_ns()
    value = dict(start_ns=start, end_ns=end, epoch_offset_ns=offset, origin_ns=round(origin * 1e9))
    temp = out / "window.tmp"
    write_json(temp, value)
    temp.rename(out / "window.json")
    return value


def preflight(app, activities):
    db, work = app.services, app.work
    activity, = activities
    initial = {f"{a}/{b}": int(v) for a,b,v in db.sql("SELECT activity_id,bucket_no,remaining_quantity FROM stock_bucket")}
    fixture = fixture_preflight(app.options, read(work / "observed-config.json"), initial, activities)
    fixture["redeem"] = run.redemption_fixture_counts(db, app.options, activities)
    write_json(work / "fixtures.json", {"checks": fixture, "initial": initial, "activity": activity})
    if not fixture["passed"] or fixture["redeem"]["eligible"] != app.options.workload.redemption_coupons:
        raise RuntimeError("开场配置或有效券不足")
    # 在当前实际路由完成一次 SEND、消费和查券，提前发现 Broker、代理或客户端配置问题。
    rid = "01900000-0000-4000-8000-000000000001"
    probe_activity = app.publish("b1-start", 1, 1)
    app.await_entry([probe_activity])
    user = app.options.workload.claim_users - 1
    status = call(app, run.CLAIM_PATH.format(probe_activity), user, {"requestId": rid})
    polls = []
    final = poll_claim(app, {"request_id": rid, "user": user}, polls)
    write_json(work / "ready.json", dict(submit=status, polls=polls))
    if (status["status"] != 202 or final["body"].get("status") != "SUCCEEDED"
            or not any(json.loads(line)[2:5] == [rid, "first", False]
                       for line in (db.out / "wire.jsonl").read_text().splitlines())):
        raise RuntimeError("Broker 按原号收发验收失败，停止本批")

    write_json(db.out / "phase.json", {"phase":"ready","at":run.iso()})
    return activity


def measure(case, app, rows, activities, seconds):
    activity = preflight(app, activities)
    db, work = app.services, app.work

    def checkpoint(window):
        for name, key in (("start", "start_ns"), ("end", "end_ns")):
            time.sleep(max(0, (window[key]-time.monotonic_ns()) / 1e9))
            write_json(work / f"pending-{name}.json", boundary(db, activity))

    with ThreadPoolExecutor(1) as pool:
        tasks = []
        def begin(origin):
            window = monotonic_window(db.out, case, origin)
            write_json(db.out / "phase.json", {"phase":"load","at":run.iso()})
            tasks.append(pool.submit(checkpoint, window))
        enabled = gc.isenabled()
        gc.collect()
        gc.disable()
        try:
            replies, samples, load, _ = run.run_load(app.options, app, rows, seconds, begin)
        finally:
            if enabled:
                gc.enable()
        tasks[0].result()
    finish_measurement(app, activity, replies, samples, load)


def finish_measurement(app, activity, replies, samples, load, *, topic=TOPIC, group=GROUP):
    """保存只读查回、主库排空和独立新用户领券核销证据。"""
    db, work = app.services, app.work
    write_json(db.out / "phase.json", {"phase":"recovery","at":run.iso()})
    write_json(work / "responses.json", replies)
    write_json(work / "admission.json", samples)
    write_json(work / "load.json", load)
    checks = []
    for row in replies:
        if row["sent"] and (row["status"] is None or reply_code(row) == "OUTCOME_UNKNOWN"):
            claim = row["kind"] == "claim"
            path = "/api/claims/" + row["request_id"] if claim else run.REDEEM_PATH + "?requestNo=" + row["request_no"]
            checks.append({**row, **call(app, path, row["user"] if claim else "merchant"), "method": "GET"})
    write_json(work / "rechecks.json", checks)
    drained = run.drained(db, activities, 120)
    snapshot = db.snapshot()
    snapshot["stock_buckets"] = balances(db, activity)
    write_json(work / "database.json", snapshot)
    write_json(work / "drain.json", {"drained": drained, "at": run.iso()})
    target = app.publish("b1-recovery", 1, 1)
    app.await_entry([target])
    probe = recovery_probe(app, target, app.options.workload.claim_users)
    write_json(work / "probe.json", probe)
    final = db.snapshot()
    key = probe["claim"]["request_id"]
    coupon = final["claims"].get(key)
    redemption = final["redemptions"].get("a1-recovery-redemption")
    proof = [probe["claim"] | probe["submit"]]
    proof.extend(probe["claim"] | r | {"method":"GET"} for r in probe["polls"] if r["status"] == 200)
    if "redeem" in probe:
        proof += [probe["redemption"] | probe[k] | {"method": method} for k,method in (("redeem","POST"),("readback","GET"))]
    write_json(work / "probe-db.json", dict(claim=coupon, redemption=redemption, buckets=balances(db,target),
                                            errors=inspect_receipts(proof, final), violations=final["violations"]))
    lag, detail = broker_lag(db, topic, group)
    (work / "consumer-progress.txt").write_text(detail)
    write_json(work / "broker-drain.json", {"zero_lag":lag})


def worker(case, out, jar, *, preparation_only=False):
    args, trial = settings(case, out, jar)
    out.mkdir(parents=True, exist_ok=False)
    opts = trial.options
    write_json(out / "phase.json", {"phase":"preparation","at":run.iso()})
    write_json(out / "inputs.json", dict(case=case, jar_sha256=digest(jar), logical_sha256=opts.workload.logical_sha256,
                                        commit=run.command("git","rev-parse","HEAD").stdout.strip(),
                                        config=opts.effective_app, seconds=opts.seconds))
    run.require_cpu_mask(run.bind_driver(args.cpu), args.cpu.driver, "driver")
    run.Application = Application
    run.sample_admission = sample
    with Services(out, args.redis, args.cpu) as db, transport(db):
        masks = db.observe_cpus()
        write_json(out / "cpus.json", masks)
        for name, observed in masks.items():
            for value in observed.values():
                run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
        if preparation_only:
            run.run_round(db, trial, measure=lambda app, rows, activities, seconds: preflight(app,activities))
            return 0
        run.run_round(db, trial, measure=lambda *vals: measure(case, *vals))
        write_json(out / "phase.json", {"phase":"broker_evidence","at":run.iso()})
        broker_archive(db, jar, out / "b1", topic=TOPIC)
    from review import review
    result = review(out)
    write_json(out / "result.json", result)
    write_json(out / "phase.json", {"phase":"complete","at":run.iso()})
    return 2 if result["violations"] else int(bool(result["invalid"]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("plan","worker","preflight-random","batch","review"))
    parser.add_argument("--suite", choices=("b1", "cooldown", "retry"), default="b1")
    all_cases = [SMOKE, *cases(), *cases("cooldown"), *cases("retry")]
    parser.add_argument("--case", choices=[r["name"] for r in all_cases])
    parser.add_argument("--out", type=Path)
    parser.add_argument("--jar", type=Path, default=JAR)
    args = parser.parse_args()
    planned = cases(args.suite)
    if args.action == "plan":
        print(json.dumps(planned, indent=2))
        return 0
    out = args.out.resolve()
    if args.action == "review":
        from review import review
        print(json.dumps(review(out), ensure_ascii=False, indent=2))
        return 0
    if args.action == "preflight-random":
        return worker(next(c for c in cases() if c["name"] == "R5-C"), out, args.jar, preparation_only=True)
    if args.action == "worker":
        case = next(r for r in all_cases if r["name"] == args.case)
        return worker(case, out, args.jar)
    from review import comparisons
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "plan.json", planned)
    results = []
    preparation_failed = False
    for case in planned:
        name = case["name"]
        for attempt in range(1, 3):
            directory = name if attempt == 1 else name + "-repeat"
            if results:
                time.sleep(60)
            print(run.iso(), "开始", directory, flush=True)
            with (out / (directory + ".log")).open("x") as log:
                code = subprocess.run([sys.executable, "-B", __file__, "worker", "--case", name,
                                       "--out", str(out/directory), "--jar", str(args.jar)],
                                      stdout=log, stderr=log).returncode
            result_file = out / directory / "result.json"
            result = read(result_file) if result_file.is_file() else {}
            phase = out / directory / "phase.json"
            results.append(dict(name=name, directory=directory, code=code, recorded=bool(result),
                                phase=read(phase)["phase"] if phase.exists() else "configuration",
                                invalid=result.get("invalid"), violations=result.get("violations")))
            write_json(out / "attempts.json", results)
            if not result:
                # 宿主刚恢复时，独立容器或路由可能尚未就绪；完成清理后只重建一次。
                if results[-1]["phase"] == "preparation" and attempt == 1:
                    continue
                preparation_failed = True
                break
            if result["violations"] or not result["invalid"] or set(result["invalid"])-{"clock","dispatch","dispatch_p99","sample"}:
                break
        if preparation_failed:
            break
    compared = comparisons(out, planned)
    write_json(out / "comparisons.json", compared)
    chosen = {row["name"]:row["code"] for row in results}
    return int(len(chosen) != len(planned) or any(chosen.values())
               or (args.suite != "b1" and not compared["pairs"][0]["eligible"]))


if __name__ == "__main__":
    sys.exit(main())
