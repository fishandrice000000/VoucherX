"""在线漏首投配对。只有 run 创建中间件并发流，plan 和 review 离线运行。"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import gc
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(ROOT / "scripts/eval"), str(HERE.parent / "019-dependency-breaker"),
                str(HERE.parent / "017-idempotency")]
import b1
import run
from a1_review import target_rows
from config import configure
from evidence import events, write_json
from experiment_015 import broker_archive
from experiment_a1 import call, digest, with_warmup

JAR = ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar"
TEMPLATE = HERE.parent / "017-idempotency/a1.toml"
PACKAGE = "com/voucherx/coupon/grant/"
TOPIC, GROUP = run.round_route("b2")
ARMS = ("control", "fault")
DEFAULTS = {"voucherx.claim.first-check-delay": "5s", "voucherx.claim.delivery.scan-delay": "500ms",
            "voucherx.claim.delivery.retry-batch": 64, "voucherx.claim.delivery.retry-interval": "10s",
            "voucherx.claim.delivery.breaker-cooldown": "3s"}


def settings(out, jar, name="b2", *, extra_users=0):
    doc = tomllib.loads(TEMPLATE.read_text())
    doc["rounds"] = [{"name": name}]
    doc["fixtures"]["max_users"] += 1 + extra_users  # 开场、收尾和额外场景的独立账号。
    for key in DEFAULTS:
        doc["app"].pop(key, None)
    doc["app"]["logging.level.com.voucherx.admission"] = "DEBUG"
    args = configure({"config": TEMPLATE, "out": out, "jar": jar}, ROOT, document_override=doc)
    trial = args.rounds[name]
    opts = trial.options
    if any(opts.effective_app.get(k) != v for k, v in DEFAULTS.items()):
        raise ValueError("JAR 中的补发或熔断默认值与 B2 计划不符")
    workload, warmup = with_warmup(opts)
    opts.workload = replace(workload, claim_users=workload.claim_users + 1 + extra_users)
    opts.seconds += warmup
    return args, trial


def plan(trial):
    rows = trial.options.workload.rows
    targets = target_rows(rows)
    return dict(arms=ARMS, warmup_seconds=90, formal_seconds=120, targets=len(targets),
                formal_claims=sum(r["phase"] == "steady" and r["kind"] == "claim" for r in rows),
                formal_redemptions=sum(r["phase"] == "steady" and r["kind"] == "redeem" for r in rows),
                defaults=DEFAULTS, logical_sha256=trial.options.workload.logical_sha256)


def compile_probe(jar, build, source=HERE / "B2FirstSendProbe.java", *, package=PACKAGE, dependencies=()):
    """直接从将要运行的 JAR 取接口和编译依赖，探针不进入应用构建。"""
    class_roots = tuple("BOOT-INF/classes/" + name for name in (package, *dependencies))
    with ZipFile(jar) as bundle:
        for entry in bundle.namelist():
            if entry.startswith("BOOT-INF/lib/") and entry.endswith(".jar"):
                (build / Path(entry).name).write_bytes(bundle.read(entry))
            elif entry.startswith(class_roots) and entry.endswith(".class"):
                dest = build / entry.removeprefix("BOOT-INF/classes/")
                dest.parent.mkdir(exist_ok=True, parents=True)
                dest.write_bytes(bundle.read(entry))
    subprocess.run(["javac", "-proc:none", "-cp", f"{build}:{build}/*", "-d", str(build),
                    str(source)], check=True)
    return build / package / (source.stem + ".class")


def instrument(jar, destination, build):
    compiled = compile_probe(jar, build)
    shutil.copyfile(jar, destination)
    with ZipFile(destination, "a") as bundle:
        name = "BOOT-INF/classes/" + PACKAGE + compiled.name
        if name in bundle.namelist():
            raise ValueError("输入制品已包含 B2 探针")
        bundle.write(compiled, name)


class Application(b1.Application):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.settings.update({"voucherx.eval.b2-arm": self.services.out.name,
                              "voucherx.eval.b2-manifest": str(self.services.out / "targets.txt")})
        self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings)


def sample_targets(app, targets, origin):
    """每秒单独用一个只读语句观察此前一秒的五个目标。MySQL 的时间与行来自同一语句。"""
    os.sched_setaffinity(0, app.services.cpu.collector)
    run.require_cpu_mask(os.sched_getaffinity(0), app.services.cpu.collector, "B2 主库采样线程")
    batches = defaultdict(list)
    for key, row in targets.items():
        batches[int(row["offset"])].append(UUID(key).hex)
    with (app.work / "windows.jsonl").open("x", buffering=1) as stream:
        for second, keys in sorted(batches.items()):
            time.sleep(max(0, origin + second + 2 - time.monotonic()))
            literals = ",".join(f"UNHEX('{key}')" for key in keys)
            rows = app.services.sql(f"""SELECT BIN_TO_UUID(c.request_id), c.user_id, c.activity_id,
                c.status, c.accepted_at, IFNULL(c.next_retry_at,''), COUNT(u.id),
                TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6))*0.000001
                FROM claim_request c LEFT JOIN user_coupon u ON u.claim_request_id=c.request_id
                WHERE c.request_id IN ({literals}) GROUP BY c.request_id""")
            for key, user, activity, status, accepted, due, coupons, at in rows:
                stream.write(json.dumps(dict(id=key, user=int(user), activity=int(activity), status=status,
                                             accepted=accepted, due=due, coupons=int(coupons), at=at)) + "\n")


def measure(app, rows, activities, seconds):
    activity = b1.preflight(app, activities)
    targets = target_rows(rows)
    ready = [event for event in events(app.log) if event["event"] == "b2_probe_ready"]
    if (len(ready) != 1 or ready[0]["arm"] != app.services.out.name
            or int(ready[0]["targets"]) != len(targets) or int(ready[0]["pid"]) != app.process.pid):
        raise RuntimeError("实验 JVM 未确认本场分组和目标名单，停止发流")
    with ThreadPoolExecutor(1) as pool:
        workers = []
        def start(origin):
            workers.append(pool.submit(sample_targets, app, targets, origin))
        enabled = gc.isenabled()
        gc.collect()
        gc.disable()
        try:
            replies, samples, load, _ = run.run_load(app.options, app, rows, seconds, start)
        finally:
            if enabled:
                gc.enable()
        try:
            workers[0].result()
        except Exception as exc:
            # 采样失败仍回收客户端和 Broker 原件，复核会将缺失窗口列为无效。
            write_json(app.work / "window-error.json", {"error": f"{type(exc).__name__}: {exc}"})
    b1.finish_measurement(app, activity, replies, samples, load, topic=TOPIC, group=GROUP)
    with (app.work / "target-get.jsonl").open("x", buffering=1) as stream:
        for key, row in targets.items():
            reply = call(app, "/api/claims/" + key, row["user"])
            stream.write(json.dumps({**row, **reply, "method": "GET"}) + "\n")


def execute(out, jar):
    from b2_review import pair
    with tempfile.TemporaryDirectory() as tmp:
        build = Path(tmp)
        artifact = build / "b2.jar"
        instrument(jar, artifact, build)
        args, trial = settings(out, artifact)
        out.mkdir(parents=True, exist_ok=False)
        targets = target_rows(trial.options.workload.rows)
        write_json(out / "plan.json", {**plan(trial), "commit": run.command("git", "rev-parse", "HEAD").stdout.strip(),
                                       "source_jar": digest(jar), "jar": digest(artifact)})
        run.require_cpu_mask(run.bind_driver(args.cpu), args.cpu.driver, "发生器")
        for arm in ARMS:
            base = out / arm
            base.mkdir()
            (base / "targets.txt").write_text("".join(key + "\n" for key in targets))
            write_json(base / "input.json", dict(arm=arm, jar=digest(artifact), manifest=digest(base/"targets.txt"),
                                                 logical_sha256=trial.options.workload.logical_sha256))
            with b1.Services(base, args.redis, args.cpu) as db, b1.transport(db, TOPIC):
                masks = db.observe_cpus()
                write_json(base / "cpus.json", masks)
                for role, mask in masks.items():
                    for value in mask.values():
                        run.require_cpu_mask(run.parse_cpu_list(value, role), args.cpu.service, role)
                with patch.object(run, "Application", Application), patch.object(run, "sample_admission", b1.sample):
                    run.run_round(db, trial, measure=measure)
                broker_archive(db, jar, base / "b2", topic=TOPIC)
            report = pair(out, save=True)
            if not report["arms"][arm]["passed"]:
                return False
            if arm == "control":
                time.sleep(60)
        return report["passed"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run", "review"))
    parser.add_argument("--jar", type=Path, default=JAR)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.action == "plan":
        with tempfile.TemporaryDirectory() as tmp:
            _, trial = settings(Path(tmp) / "plan", args.jar)
            print(json.dumps(plan(trial), indent=2))
        return 0
    out = args.out
    if out is None and "VOUCHERX_RESULT_DIR" in os.environ:
        out = Path(os.environ["VOUCHERX_RESULT_DIR"]) / "report"
    if out is None:
        parser.error("需要 --out 或远程任务的 VOUCHERX_RESULT_DIR")
    if args.action == "review":
        from b2_review import pair
        result = pair(out)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(not result["passed"])
    return int(not execute(out.resolve(), args.jar.resolve()))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, run.interrupted)
    signal.signal(signal.SIGHUP, run.interrupted)
    sys.exit(main())
