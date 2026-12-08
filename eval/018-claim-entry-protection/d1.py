"""D1 入口前置读配对实验。仅 pair 子命令创建服务与发流。"""
import argparse
from dataclasses import replace
import gc
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import shutil
import sys
import threading
from tempfile import TemporaryDirectory
import tomllib
from unittest.mock import patch

from d1_build import VERSIONS, build, check_build

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(ROOT / "scripts/eval"), str(HERE.parent / "017-idempotency"),
                str(HERE.parent / "019-dependency-breaker")]
import run
from b1 import broker_lag
from config import configure
from evidence import fixture_preflight, reply_code, write_json
from experiment_a1 import balances, call, poll_claim, recovery_probe, redis, with_warmup
from d1_review import FORMAL, READY, pair_report, review

TEMPLATE = HERE.parent / "017-idempotency/a1.toml"
NAME = "d1"


def settings(out, jar):
    doc = tomllib.loads(TEMPLATE.read_text())
    doc["rounds"] = [{"name": NAME}]
    doc["load"].update(kind="claim", claim_rate=1000, seed=1808, drain_timeout_seconds=120)
    doc["fixtures"]["max_users"] = FORMAL + 6750 + 2
    doc["app"].update({"voucherx.claim.admission.adaptive": False, "voucherx.claim.redis.tokens-per-second": 210,
                       "voucherx.claim.delivery.scan-delay": "500ms", "voucherx.claim.delivery.retry-batch": 64})
    args = configure({"config": TEMPLATE, "out": out, "jar": jar}, ROOT, document_override=doc)
    trial = args.rounds[NAME]
    opts = trial.options
    opts.redemption_rate = 0  # 预热助手支持零核销，正式计划已由 kind=claim 生成。
    workload, extra = with_warmup(opts)
    opts.workload = replace(workload, claim_users=workload.claim_users + 1)
    opts.seconds += extra
    opts.load["redemption_rate"] = 0  # 归档实际用途；纯抢券容量模板忽略此字段。
    return args, trial


class Application(run.Application):
    def __init__(self, db, work, trial, users, label):
        super().__init__(db, work, trial, 1, label)
        self.flags.extend([f"-Dd1.users={users}", f"-Dd1.entries={work / 'entries.csv'}"])
        self.metadata["jvm"] = list(self.flags)
        self.connections = threading.local()

    def request(self, path, role=None, body=None, management=False):
        if (threading.current_thread() is threading.main_thread()
                or not (body and path.startswith("/api/activities/") and path.endswith("/claims"))):
            return super().request(path, role, body, management)
        # 发流工作线程复用自己的连接。开场和停压后的探针各开新连接。
        conn = getattr(self.connections, "conn", None)
        if conn is None:
            conn = HTTPConnection("127.0.0.1", self.http_port, timeout=self.options.request_timeout)
            self.connections.conn = conn
        try:
            conn.request("POST", path, json.dumps(body), {"Content-Type": "application/json",
                         "Authorization": f"Bearer {self.services.token}-{role}"})
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        except (HTTPException, OSError, ValueError) as error:
            conn.close()
            return None, {"transport_error": str(error)}


def prepare_hot(app, activity):
    db, work = app.services, app.work
    pools = json.loads((work / "observed-config.json").read_text())
    fixture = fixture_preflight(app.options, pools, balances(db, activity), [activity])
    write_json(work / "fixtures.json", fixture)
    if not fixture["passed"] or pools["initial_token_rate"] != 210:
        raise ValueError("连接池、库存、账号、队列或放行配置不符")
    user = app.options.workload.claim_users - 1
    row = {"request_id": READY, "user": user}
    path = run.CLAIM_PATH.format(activity)
    first = call(app, path, user, {"requestId": READY})
    polls = []
    final = poll_claim(app, row, polls)
    replay = call(app, path, user, {"requestId": READY})
    write_json(work / "ready.json", dict(first=first, polls=polls, replay=replay))
    if (first["status"] != 202 or final["status"] != 200 or (final["body"] or {}).get("status") != "SUCCEEDED"
            or not (final["body"] or {}).get("coupon") or replay["status"] != 200 or replay["body"] != final["body"]):
        raise ValueError("开场发券和原号查回未通过")


def heat_state(db, activity):
    server = next(line.split(":", 1)[1].strip() for line in redis(db, "INFO", "server") if line.startswith("run_id:"))
    base = f"voucherx:activity:{activity}"
    version, = redis(db, "GET", base + ":current")
    return {"server": server, "ready": redis(db, "GET", "voucherx:claim-filter:ready"),
            "bytes": redis(db, "STRLEN", "voucherx:claim-filter:bits"),
            "route": redis(db, "HMGET", base + ":" + version, "route-server", "state")}


def sample_pool(app, origin):
    os.sched_setaffinity(0, app.services.cpu.collector)
    row = BASE_SAMPLE(app, origin)
    tag = "pool:" + app.settings["spring.datasource.hikari.pool-name"]
    row["waiters"] = next((m["value"] for m in app.metric("hikaricp.connections.pending", tag)
                           if m["statistic"] == "VALUE"), None)
    row["collector_cpus"] = sorted(os.sched_getaffinity(0))
    return row


BASE_SAMPLE = run.sample_admission


def measure(arm, app, rows, activities, seconds):
    activity, = activities
    db, work = app.services, app.work
    prepare_hot(app, activity)
    warm = [r for r in rows if r["phase"] == "warmup"]
    formal = [dict(r, offset=r["offset"] - 90) for r in rows if r["phase"] == "steady"]
    warm_replies, _, _, _ = run.run_load(app.options, app, warm, 90)
    write_json(work / "warmup.json", warm_replies)
    if (not all(r["sent"] and r.get("status") == 202 for r in warm_replies)
            or not run.drained(db, activities, 120)):
        raise ValueError("预热未完整发券或排空")
    if arm == "current":
        hot = heat_state(db, activity)
        write_json(work / "hot.json", hot)
        if hot["ready"] != [hot["server"]] or hot["route"] != [hot["server"], "ENABLED"] or hot["bytes"] != ["2097152"]:
            raise ValueError("正式段前过滤器或活动路由尚未就绪")
    before = balances(db, activity)
    write_json(work / "stock-before.json", before)
    write_json(work / "metrics-before.json", run.metric_snapshot(app))
    enabled = gc.isenabled()
    gc.collect()
    gc.disable()
    try:
        replies, samples, window, _ = run.run_load(app.options, app, formal, seconds - 90)
    finally:
        if enabled:
            gc.enable()
    write_json(work / "metrics-after.json", run.metric_snapshot(app))
    write_json(work / "responses.json", replies)
    write_json(work / "admission.json", samples)
    write_json(work / "window.json", window)
    drained = run.drained(db, activities, 120)
    lag, detail = broker_lag(db, *run.round_route(NAME))
    (work / "consumer-progress.txt").write_text(detail)
    server = next(line.split(":", 1)[1].strip() for line in redis(db, "INFO", "server") if line.startswith("run_id:"))
    holds = redis(db, "HKEYS", "voucherx:active-claims:" + server)
    write_json(work / "drain.json", dict(drained=drained, zero_lag=lag, active_requests=[r for r in holds if r]))
    write_json(work / "stock-after.json", balances(db, activity))
    write_json(work / "database.json", db.snapshot())
    unknown = [r for r in replies if r["sent"] and (r["status"] is None or reply_code(r) == "OUTCOME_UNKNOWN")]
    write_json(work / "rechecks.json", {r["request_id"]: call(app, "/api/claims/" + r["request_id"], r["user"])
                                       for r in unknown})
    probe = recovery_probe(app, activity, app.options.workload.claim_users)
    write_json(work / "probe.json", probe)
    snapshot = db.snapshot()
    rid = probe["claim"]["request_id"]
    write_json(work / "probe-db.json", {"claim": snapshot["claims"].get(rid),
               "redemption": snapshot["redemptions"].get("a1-recovery-redemption"),
               "violations": snapshot["violations"], "stock": balances(db, activity)})


def run_arm(arm_dir, arm, args, trial):
    arm_dir.mkdir()
    caller_cpus = os.sched_getaffinity(0)
    try:
        run.require_cpu_mask(run.bind_driver(args.cpu), args.cpu.driver, "driver")
        with patch.object(run, "Application", Application), patch.object(run, "sample_admission", sample_pool):
            with run.Services(arm_dir, args.redis, args.cpu) as db:
                masks = db.observe_cpus()
                write_json(arm_dir / "cpus.json", masks)
                for name, observed in masks.items():
                    for value in observed.values():
                        run.require_cpu_mask(run.parse_cpu_list(value, name), args.cpu.service, name)
                run.run_round(db, trial, measure=lambda *params: measure(arm, *params))
    finally:
        os.sched_setaffinity(0, caller_cpus)


def run_pair(out, builds, previous=None, *, first="old"):
    manifest = check_build(builds)
    if previous and (first != "old" or json.loads((previous / "build.json").read_text()) != manifest
                     or (previous / "current").exists()):
        raise ValueError("只支持从相同制品且新版尚未开始的试次接跑")
    order = (first, "old" if first == "current" else "current")
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "build.json", manifest)
    write_json(out / "order.json", order)
    hashes = []
    for arm in order:
        arm_dir = out / arm
        args, trial = settings(arm_dir, builds / (arm + ".jar"))
        hashes.append(trial.options.workload.logical_sha256)
        if len(set(hashes)) != 1:
            raise ValueError("两场发流计划摘要不一致")
        if previous and arm == "old":
            saved = review(previous / arm / NAME, arm)
            if (saved["invalid"] or saved["violations"] or saved["plan_sha256"] != hashes[-1]
                    or saved != json.loads((previous / arm / "result.json").read_text())):
                raise ValueError("旧版结果或逻辑计划未通过复算，无法接跑")
            shutil.copytree(previous / arm, arm_dir)
            write_json(out / "resume.json", {"old_source": str(previous), "plan_sha256": hashes[-1]})
        else:
            run_arm(arm_dir, arm, args, trial)
        result = review(arm_dir / NAME, arm)
        write_json(arm_dir / "result.json", result)
        if result["violations"] or result["invalid"]:
            return 2 if result["violations"] else 1
    result = pair_report(out)
    write_json(out / "result.json", result)
    return int(not result["valid_pair"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    cmd = sub.add_parser("build")
    cmd.add_argument("sources", type=Path)
    cmd.add_argument("out", type=Path)
    for action in ("plan", "pair"):
        cmd = sub.add_parser(action)
        cmd.add_argument("builds", type=Path)
        if action == "pair":
            cmd.add_argument("out", type=Path)
            cmd.add_argument("--first", choices=tuple(VERSIONS), default="old", help="选择先测的版本")
            cmd.add_argument("--resume", type=Path, help="接跑已通过旧版且尚未启动新版的报告目录")
    sub.add_parser("review").add_argument("out", type=Path)
    args = parser.parse_args()
    if args.action == "build":
        build(args.sources, args.out)
    elif args.action == "pair":
        previous = args.resume.resolve() if args.resume else None
        return run_pair(args.out.resolve(), args.builds.resolve(), previous, first=args.first)
    elif args.action == "review":
        result = pair_report(args.out)
        print(json.dumps(result, indent=2))
        return int(not result["valid_pair"])
    else:
        print(json.dumps(check_build(args.builds), indent=2))
        hashes = []
        for arm in VERSIONS:
            with TemporaryDirectory() as temp:
                _, trial = settings(Path(temp) / "plan", args.builds.resolve() / (arm + ".jar"))
            workload = trial.options.workload
            formal = [r for r in workload.rows if r["phase"] == "steady"]
            if (len(formal) != FORMAL or len({r["user"] for r in workload.rows}) != FORMAL + 6750
                    or len({r["request_id"] for r in workload.rows}) != len(workload.rows)
                    or workload.redemption_coupons or workload.claim_users != FORMAL + 6752):
                raise ValueError("夹具规模或唯一性不符合 D1")
            hashes.append(workload.logical_sha256)
            print(arm, len(formal), len(workload.rows) - len(formal), hashes[-1])
        if hashes[0] != hashes[1]:
            raise ValueError("两个制品的计划不一致")


if __name__ == "__main__":
    sys.exit(main())
