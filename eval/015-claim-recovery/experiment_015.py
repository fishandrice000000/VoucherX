"""在 WSL 执行六号场景的健康基线门槛及三次独立中断，或离线预览、复算。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import gzip
import hashlib
from http.client import HTTPException
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
from zipfile import ZipFile

from recovery import BASE, FAULT_SEEDS, HERE, NAME, TARGET_CUTS, history_ranges, offset_ms, read, score, target_segment
import run
from evidence import reply_code, write_json
from steady_runtime import components, configure_runtime, evaluate_trial

JAR = run.ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar"
ARRIVALS = BASE.parent / "scenario-6/131704.json.gz"
HEALTHY_JAR_SHA256 = "84ccd4d4c32ca82d95d58c2ff9254f665550c6053a68bdfa1cffceec81054537"


def segments():
    with gzip.open(ARRIVALS, "rt") as stream:
        return json.load(stream)["segments"]


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def plan(targeted=False):
    history = read(HERE / "history.json")
    if targeted:
        profile = segments()
        return {"template": NAME, "baseline": "015-1/healthy-1", "baseline_jar_sha256": HEALTHY_JAR_SHA256,
                "interruptions": [target_segment(name, profile) for name in TARGET_CUTS],
                "arrivals_sha256": sha(ARRIVALS), "config_sha256": sha(BASE)}
    return {"template": NAME, "healthy_attempt_limit": 3, "interruptions": [
        {"seed": seed, "formal_offset_ms": offset_ms(seed)} for seed in FAULT_SEEDS],
        "gate": history_ranges(history, "aimd"), "fixed_reference": history_ranges(history, "fixed"),
        "history": history, "arrivals_sha256": sha(ARRIVALS), "config_sha256": sha(BASE)}


def boundary(db, activity):
    rows = db.sql(f"""SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
        START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY;
        SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) * 0.000001, COUNT(*) FROM claim_request
          WHERE activity_id={int(activity)} AND accepted_at IS NOT NULL;
        SELECT BIN_TO_UUID(request_id), accepted_at, next_retry_at FROM claim_request
          WHERE activity_id={int(activity)} AND status='PENDING';
        COMMIT;""")
    (at, accepted), *pending = rows
    return {"db_epoch": at, "accepted": int(accepted),
            "pending": {i: {"accepted_at": a, "due": due} for i, a, due in pending}}


def broker_archive(db, jar, work, *, topic=None):
    # 只读器使用本场 JAR 中的 RocketMQ 版本；在业务进程全部退出后从零位点取证。
    with tempfile.TemporaryDirectory() as temp:
        tmp = Path(temp)
        with ZipFile(jar) as bundle:
            for item in bundle.namelist():
                if item.startswith("BOOT-INF/lib/") and item.endswith(".jar"):
                    (tmp / Path(item).name).write_bytes(bundle.read(item))
        classpath = f"{tmp}:{tmp}/*"
        run.command("javac", "-cp", classpath, "-d", str(tmp), str(HERE / "TopicEvidence.java"))
        with (work / "broker-messages.tsv").open("x") as out, (work / "broker-reader.log").open("x") as err:
            result = subprocess.run(["java", "-cp", classpath, "TopicEvidence",
                                     f"127.0.0.1:{db.namesrv_port}", topic or run.round_route(NAME)[0], "8"],
                                    stdout=out, stderr=err, timeout=180)
        (work / "broker-reader.exit").write_text(f"{result.returncode}\n")


def tagged_applications(measured):
    class GenerationApplication(measured):
        def __init__(self, *args, generation="old", **kwargs):
            super().__init__(*args, **kwargs)
            self.settings.update({"voucherx.eval.delivery-generation": generation,
                                  "logging.level.com.voucherx.coupon.grant.MySqlPendingClaimRetryJob": "DEBUG",
                                  "logging.level.com.voucherx.coupon.grant.RocketMqGrantConsumer": "DEBUG"})
            self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings, separators=(",", ":"))

        def __exit__(self, *args):
            if self.process.returncode == -signal.SIGKILL:
                self.stop()  # 旧 JVM 的探针已随进程退出，新 JVM 的探针单独归档。
            else:
                super().__exit__(*args)

        def request(self, *args, **kwargs):
            try:
                return super().request(*args, **kwargs)
            except (HTTPException, OSError) as error:
                # 强停可能截断正在读取的响应体，这次原始请求仍属于实发。
                return None, {"transport_error": str(error)}
    return GenerationApplication


def interrupted_round(db, trial, resources, seed, cut=None):
    def measure(old, rows, activities, seconds):
        before = db.database_counters()
        work = old.work
        restored_work = work / "restored"
        restored_work.mkdir()
        restored = run.Application(db, restored_work, trial, old.users, "app", generation="new",
                                   ports=(old.http_port, old.management_port), route=run.round_route(trial.name))
        if cut is None:
            event = {"seed": seed, "formal_offset_ms": offset_ms(seed)}
        else:
            event = {"target_cut": cut, "formal_offset_ms": target_segment(cut, segments())["formal_offset_ms"]}
        event["old_pid"] = old.process.pid

        def interrupt(origin, cancel):
            target = origin + 90 + event["formal_offset_ms"] / 1000
            if cancel.wait(max(0, target-time.monotonic())):
                return
            event.update(kill_at=run.iso(timespec="microseconds"), kill_lag_ms=(time.monotonic()-target)*1000)
            try:
                old.process.kill()
                event["old_exit_status"] = old.process.wait(timeout=12)
                event["exited_at"] = run.iso(timespec="microseconds")
                # 先等旧连接退出，防止在途 COMMIT 跨越快照；新 JVM 尚无任何写入。
                run.eventually(lambda: db.sql("SELECT COUNT(*) FROM information_schema.processlist "
                                              "WHERE USER='voucherx'") == [["0"]], 12)
                event["boundary"] = boundary(db, activities[0])
                resources.enter_context(restored)
                event["launched_at"] = restored.launched_at
                event["health_ready_at"] = run.iso(timespec="microseconds")
                event["new_pid"] = restored.process.pid
                restored.await_entry(activities)
                run.eventually(lambda: restored.gauge("voucherx.claim.delivery.consumer.concurrency") == 18, 20)
                event["entry_consumer_ready_at"] = run.iso(timespec="microseconds")
            finally:
                write_json(work / "interruption.json", event)

        with ThreadPoolExecutor(1) as executor:
            cancel = threading.Event()
            futures = []
            try:
                replies, samples, window, _ = run.run_load(trial.options, old, rows, seconds,
                    lambda origin: futures.append(executor.submit(interrupt, origin, cancel)))
            finally:
                cancel.set()
            futures[0].result()
        write_json(work / "responses.json", replies)
        write_json(work / "admission.json", samples)
        write_json(work / "load-window.json", window)
        write_json(work / "database-counters.json", {"before": before, "after": db.database_counters()})
        # 停机期未获 HTTP 确认的请求仅查主库和 GET，不通过重提改变漏投队列。
        checks = []
        for row in replies:
            if row["sent"] and (row["status"] is None or reply_code(row) == "OUTCOME_UNKNOWN"):
                if row["kind"] == "claim":
                    status, body = restored.request(f"/api/claims/{row['request_id']}", row["user"])
                else:
                    status, body = restored.request(f"{run.REDEEM_PATH}?requestNo={row['request_no']}", "merchant")
                checks.append({**row, "method": "GET", "status": status, "body": body})
        write_json(work / "unknown-rechecks.json", checks)
        drained = run.drained(db, activities, trial.options.drain_timeout)
        write_json(work / "drain.json", {"drained": drained, "observed_at": run.iso(timespec="microseconds")})
        write_json(work / "database.json", db.snapshot())
        return drained

    return run.run_round(db, trial, measure=measure)


def observe_markers(load):
    def observe(options, app, rows, seconds, during=None):
        activity = next(row["activity"] for row in rows if row["kind"] == "claim")
        offsets = sorted(offset_ms(seed) for seed in FAULT_SEEDS)
        cancelled = threading.Event()

        def capture(origin):
            marks = []
            for ms in offsets:
                target = origin + 90 + ms / 1000
                if cancelled.wait(max(0, target-time.monotonic())):
                    return
                marks.append({"formal_offset_ms": ms, "lag_ms": (time.monotonic()-target)*1000,
                              "boundary": boundary(app.services, activity)})
                write_json(app.work / "healthy-markers.json", marks)

        with ThreadPoolExecutor(1) as pool:
            tasks = []
            def start(origin):
                tasks.append(pool.submit(capture, origin))
                if during:
                    during(origin)
            try:
                result = load(options, app, rows, seconds, start)
                tasks[0].result()
                return result
            finally:
                cancelled.set()
    return observe


def worker(out, jar, seed, cut=None):
    fault = seed is not None or cut is not None
    report = out / "report"
    options = run.arguments(["--config", str(BASE), "--worker-round", NAME, "--jar", str(jar),
                             "--out", str(report)])
    trial = options.rounds[NAME]
    reference, = [row for row in read(HERE / "history.json")["rounds"] if row["name"] == NAME]
    if trial.options.workload.logical_sha256 != reference["logical_sha256"]:
        raise ValueError("账号、原请求号或发送计划偏离 013-18 同种子健康场")
    expected = {"voucherx.claim.first-check-delay": "5s", "voucherx.claim.delivery.retry-batch": 32,
                "voucherx.claim.delivery.scan-delay": "1s", "voucherx.claim.delivery.retry-interval": "10s",
                "voucherx.claim.max-bucket-attempts": 16}
    if any(trial.options.effective_app[k] != v for k,v in expected.items()):
        raise ValueError("JAR 补发或换桶配置与冻结基线不符")
    loaded = components(run)
    configure_runtime(options, run)
    run.Application = tagged_applications(run.Application)
    if not fault:
        run.run_load = observe_markers(run.run_load)
    run.require_cpu_mask(run.bind_driver(options.cpu), options.cpu.driver, "Python")
    report.mkdir()
    work = report / NAME
    write_json(out / "environment.json", {"jar_sha256": sha(jar), "commit": run.command("git","rev-parse","HEAD").stdout.strip(),
               "cpu": options.cpu.requested, "logical_sha256": trial.options.workload.logical_sha256})
    with run.Services(report, options.redis, options.cpu) as db:
        masks = db.observe_cpus()
        write_json(report / "services.json", masks)
        for resource, mask in masks.items():
            for value in mask.values():
                run.require_cpu_mask(run.parse_cpu_list(value, resource), options.cpu.service, resource)
        with loaded[1]["collector"](db, NAME), ExitStack() as resources:
            if not fault:
                whole = run.run_round(db, trial)
            else:
                interrupted_round(db, trial, resources, seed, cut)
        if fault:
            broker_archive(db, jar, work)
    if not fault:
        standard = evaluate_trial(report, trial, whole, loaded)
        write_json(work / "steady-summary.json", standard)
    summary = score(work, segments(), fault)
    write_json(out / "result.json", summary)
    return 1 if summary["errors"] else 0


def sequence(attempt):
    healthy = None
    for n in range(1, 4):
        result = attempt(f"healthy-{n}", None)
        if result is not None and not result["errors"] and result["health_gate"]["passed"]:
            healthy = n
            break
    if healthy is None:
        return {"qualified_health": None, "faults": [], "passed": False}
    faults = []
    for n, seed in enumerate(FAULT_SEEDS, 1):
        result = attempt(f"interrupt-{n}", seed)
        faults.append({"seed": seed, "valid": result is not None and not result["errors"],
                       "missing_first": result.get("missing_first") if result else None,
                       "needs_recovery": result.get("needs_recovery") if result else None,
                       "all_recovered_after_launch_ms": result.get("all_recovered_after_launch_ms") if result else None})
    return {"qualified_health": healthy, "faults": faults, "passed": all(f["valid"] for f in faults)}


def batch(out, jar, targeted=False):
    out.mkdir(parents=True, exist_ok=False)
    frozen = plan(targeted) | {"jar_sha256": sha(jar)}
    if targeted and frozen["jar_sha256"] != HEALTHY_JAR_SHA256:
        raise ValueError("015-2 制品与 015-1 健康场不符")
    write_json(out/"plan.json", frozen)
    attempts = []
    def attempt(name, seed=None):
        if attempts:
            time.sleep(60)
        if sha(jar) != frozen["jar_sha256"]:
            raise ValueError("批内应用制品发生变化")
        dest = out/name
        dest.mkdir()
        cmd = [sys.executable, "-B", str(Path(__file__).resolve()), "worker", "--out", str(dest), "--jar", str(jar)]
        if targeted:
            cmd.extend(["--cut", name])
        elif seed is not None:
            cmd.extend(["--seed", str(seed)])
        print(f"开始 {name}", flush=True)
        with (dest/"task.log").open("x") as log:
            status = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
        (dest/"exit.status").write_text(f"{status}\n")
        result = read(dest/"result.json") if (dest/"result.json").is_file() else None
        attempts.append({"name": name, "status": status, "gate": result.get("health_gate") if result else None,
                         "errors": result["errors"] if result else ["worker_failed"]})
        write_json(out/"attempts.json", attempts)
        if targeted:
            return {**attempts[-1], "valid": status == 0 and result is not None and not result["errors"],
                    **{k: result.get(k) if result else None for k in (
                        "cut_load", "broker_complete", "cut_accepted", "cut_pending", "missing_first",
                        "needs_recovery", "recovered", "launch_to_scan_ms", "all_recovered_after_launch_ms",
                        "db_drained", "drain_ms", "retry_sql_work")}}
        return result if status == 0 else None
    if targeted:
        faults = [attempt(name) for name in TARGET_CUTS]
        result = {"normal_baseline": frozen["baseline"], "faults": faults, "passed": all(r["valid"] for r in faults)}
    else:
        result = sequence(attempt)
    if not targeted and result["qualified_health"]:
        accepted = read(out/f"healthy-{result['qualified_health']}"/"result.json")
        history = frozen["history"]["rounds"]
        result["normal_baseline"] = {
            "current": accepted["formal"], "segments": accepted["segments"],
            "same_policy_aimd": [row for row in history if row["name"].endswith("-aimd")],
            "fixed_reference": [row for row in history if row["name"].endswith("-fixed")],
        }
    write_json(out/"batch.json", result)
    return 0 if result["passed"] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("plan").add_argument("--targeted", action="store_true")
    for name in ("run", "worker"):
        command = sub.add_parser(name)
        command.add_argument("--jar", type=Path, default=JAR)
        command.add_argument("--out", type=Path, required=True)
        if name == "worker":
            target = command.add_mutually_exclusive_group()
            target.add_argument("--seed", choices=FAULT_SEEDS, type=int)
            target.add_argument("--cut", choices=TARGET_CUTS)
        else:
            command.add_argument("--targeted", action="store_true")
    rec = sub.add_parser("recount")
    rec.add_argument("attempt", type=Path)
    args = parser.parse_args()
    if args.action == "plan":
        print(json.dumps(plan(args.targeted), ensure_ascii=False, indent=2))
    elif args.action == "recount":
        work = args.attempt/"report"/NAME
        fault = (work/"interruption.json").exists()
        result = score(work, segments(), fault)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(bool(result["errors"]))
    elif args.action == "worker":
        return worker(args.out.resolve(), args.jar.resolve(), args.seed, args.cut)
    else:
        return batch(args.out.resolve(), args.jar.resolve(), args.targeted)
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, run.interrupted)
    sys.exit(main())
