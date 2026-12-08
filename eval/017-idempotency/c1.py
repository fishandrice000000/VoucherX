"""在压测客户端收到响应之前截断目标原号的首次 202。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import gc
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import threading
from unittest.mock import patch
from uuid import UUID
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "015-claim-recovery"))
import b2
import b1
import run
from a1_review import state, target_rows
from evidence import events, write_json
from experiment_015 import broker_archive
from experiment_a1 import call, digest

NAME = "c1"
TOPIC, GROUP = run.round_route(NAME)


class Application(b1.Application):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.settings.update({"voucherx.eval.c1-manifest": str(self.services.out / "targets.txt"),
                              "voucherx.eval.c1-releases": str(self.services.out / "releases")})
        self.environment["SPRING_APPLICATION_JSON"] = json.dumps(self.settings)


class ReceiptProxy(ThreadingHTTPServer):
    """仅接收已知目标号的首次提交，每条连接只处理一个请求。"""

    def __init__(self, app, targets):
        super().__init__(("127.0.0.1", 0), ReceiptHandler)
        self.app = app
        self.targets = targets
        self.receipts = {}
        self.lock = threading.Lock()

    def request(self, path, role, body):
        try:
            return submit(self.server_port, path, role, self.app.services.token, json.dumps(body).encode(),
                          self.app.options.request_timeout)
        except (ValueError, HTTPException, OSError) as exc:
            return None, {"transport_error": type(exc).__name__, "detail": str(exc)}


def submit(port, path, role, token, payload, timeout):
    """显式进行一次 POST，保留对端在发送任何字节前断连的异常。"""
    conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("POST", path, payload, {"Content-Type": "application/json",
                    "Authorization": f"Bearer {token}-{role}", "Connection": "close"})
        with conn.getresponse() as reply:
            return reply.status, json.loads(reply.read())
    finally:
        conn.close()


class ReceiptHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.close_connection = True
        data = self.rfile.read(int(self.headers["Content-Length"]))
        rid = json.loads(data)["requestId"]
        app = self.server.app
        row = self.server.targets.get(rid)
        if (not row or self.path != run.CLAIM_PATH.format(row["activity"])
                or self.headers.get("Authorization") != f"Bearer {app.services.token}-{row['user']}"):
            self.send_error(400)
            return
        with self.server.lock:
            if rid in self.server.receipts:
                self.send_error(409)
                return
            self.server.receipts[rid] = {}
        try:
            status, body = submit(app.http_port, self.path, row["user"], app.services.token, data,
                                  app.options.request_timeout)
        except (ValueError, HTTPException, OSError) as exc:
            self.server.receipts[rid] = {"upstream_error": type(exc).__name__}
            self.send_error(502)
            return
        cut = (status == 202 and state({"body": body}) == "PENDING"
               and body.get("requestId") == rid and body.get("activityId") == row["activity"])
        payload = json.dumps(body).encode()
        self.server.receipts[rid] = dict(status=status, body=body, cut=cut, downstream_bytes=0 if cut else None,
                                         received_at=run.iso(timespec="microseconds"))
        if cut:
            return  # Handler 返回后关闭 socket。未发送 HTTP 响应头或正文字节。
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_):
        pass


@contextmanager
def proxy_for(app, targets):
    with ReceiptProxy(app, targets) as proxy:
        worker = threading.Thread(target=proxy.serve_forever)
        worker.start()
        try:
            yield proxy
        finally:
            proxy.shutdown()
            worker.join()


def pending_before_retry(db, rid):
    key = f"UNHEX('{UUID(rid).hex}')"
    rows = db.sql(f"""SELECT c.user_id, c.activity_id, c.status, IFNULL(c.accepted_at,''),
        IFNULL(c.next_retry_at,''), (SELECT COUNT(*) FROM user_coupon u WHERE u.claim_request_id=c.request_id)
        FROM claim_request c WHERE c.request_id={key}""")
    if not rows:
        return None
    (user, activity, status, accepted, due, coupons), = rows
    return dict(user=int(user), activity=int(activity), status=status, accepted_at=accepted, due_at=due,
                coupons=int(coupons))


def follow(app, first, releases):
    rid, user, activity = first["request_id"], first["user"], first["activity"]
    trace = {"request_id": rid}
    try:
        trace["before_retry"] = pending_before_retry(app.services, rid)
        trace["lookup"] = call(app, "/api/claims/" + rid, user)
        trace["retry"] = call(app, run.CLAIM_PATH.format(activity), user, {"requestId": rid})
    except Exception as exc:
        trace["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        (releases / rid).touch(exist_ok=False)
    return trace


def measure(app, rows, activities, seconds):
    activity = b1.preflight(app, activities)
    work, base = app.work, app.services.out
    targets = target_rows(rows)
    ready = [item for item in events(app.log) if item["event"] == "c1_probe_ready"]
    if (len(ready) != 1 or int(ready[0]["targets"]) != len(targets) or int(ready[0]["pid"]) != app.process.pid):
        raise RuntimeError("C1 实验 JVM 未确认本场目标名单")
    print(f"C1 就绪，开始 {seconds} 秒负载，目标 {len(targets)} 个原号", flush=True)
    with proxy_for(app, targets) as proxy, ThreadPoolExecutor(16) as checks:
        futures = []
        lock = threading.Lock()

        def send(application, row, budget, start):
            if row.get("request_id") not in targets:
                return run.perform(application, row, budget, start)
            first = run.perform(proxy, row, budget, start)
            with lock:
                futures.append(checks.submit(follow, app, first, base / "releases"))
            return first

        enabled = gc.isenabled()
        gc.collect()
        gc.disable()
        try:
            replies, samples, load, _ = run.run_load(app.options, app, rows, seconds, worker=send)
        finally:
            if enabled:
                gc.enable()
            write_json(work / "proxy.json", proxy.receipts)
            write_json(work / "followups.json", [task.result() for task in futures])
    finish(app, activity, targets, replies, samples, load, TOPIC, GROUP)


def finish(app, activity, targets, replies, samples, load, topic, group):
    b1.finish_measurement(app, activity, replies, samples, load, topic=topic, group=group)
    with ThreadPoolExecutor(8) as readers:
        finished = list(readers.map(lambda row: row | call(app, "/api/claims/" + row["request_id"], row["user"]),
                                    targets.values()))
    write_json(app.work / "target-final.json", finished)


def instrument(jar, artifact, build, *additional_classes):
    grant = b2.compile_probe(jar, build, HERE / "C1GrantProbe.java")
    shutil.copyfile(jar, artifact)
    with ZipFile(artifact, "a") as bundle:
        for compiled in (grant, *additional_classes):
            for path in sorted(compiled.parent.glob(f"{compiled.stem}*.class")):
                bundle.write(path, "BOOT-INF/classes/" + path.relative_to(build).as_posix())


def run_trial(out, jar, artifact, name, measure, *, target_ids=None, extra_users=0, **plan_fields):
    topic, _ = run.round_route(name)
    args, trial = b2.settings(out, artifact, name, extra_users=extra_users)
    out.mkdir(parents=True, exist_ok=False)
    targets = target_rows(trial.options.workload.rows) if target_ids is None else target_ids
    (out / "targets.txt").write_text("".join(rid + "\n" for rid in targets))
    (out / "releases").mkdir()
    plan = b2.plan(trial)
    del plan["arms"]
    plan["targets"] = len(targets)
    write_json(out / "expanded-plan.json", plan | {"commit": run.command("git", "rev-parse", "HEAD").stdout.strip(),
               "jar": digest(artifact), "source_jar": digest(jar), "target_hold_ms": 2500} | plan_fields)
    run.require_cpu_mask(run.bind_driver(args.cpu), args.cpu.driver, "发生器")
    with b1.Services(out, args.redis, args.cpu) as db, b1.transport(db, topic):
        masks = db.observe_cpus()
        write_json(out / "cpus.json", masks)
        for role, mask in masks.items():
            for value in mask.values():
                run.require_cpu_mask(run.parse_cpu_list(value, role), args.cpu.service, role)
        with patch.object(run, "Application", Application), patch.object(run, "sample_admission", b1.sample):
            run.run_round(db, trial, measure=measure)
        broker_archive(db, jar, out / name, topic=topic)


def execute(out, jar):
    from c1_review import review
    with tempfile.TemporaryDirectory(prefix="vx-c1-") as scratch:
        build = Path(scratch)
        artifact = build / "c1.jar"
        instrument(jar, artifact, build)
        run_trial(out, jar, artifact, NAME, measure)
    return review(out, save=True)["passed"]


def main():
    from c1_review import review
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run", "review"))
    parser.add_argument("--jar", type=Path, default=b2.JAR)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.action == "plan":
        with tempfile.TemporaryDirectory() as tmp:
            _, trial = b2.settings(Path(tmp) / "plan", args.jar, NAME)
            plan = b2.plan(trial)
            del plan["arms"]
            print(json.dumps(plan, indent=2))
        return 0
    out = args.out
    if out is None and "VOUCHERX_RESULT_DIR" in os.environ:
        out = Path(os.environ["VOUCHERX_RESULT_DIR"]) / "report"
    if out is None:
        parser.error("需要 --out 或远程任务的 VOUCHERX_RESULT_DIR")
    if args.action == "review":
        result = review(out)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(not result["passed"])
    return int(not execute(out.resolve(), args.jar.resolve()))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, run.interrupted)
    signal.signal(signal.SIGHUP, run.interrupted)
    sys.exit(main())
