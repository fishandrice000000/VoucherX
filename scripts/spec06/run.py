#!/usr/bin/env python3
"""在独立 Docker 环境回放 VoucherX 的首轮稳定性场景。"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import copy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import secrets
import selectors
import socket
import statistics
import subprocess
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
import uuid

from evidence import (accepted_ids, activity_rejections, confirmation_pairs, database_work, epoch_seconds,
                      events, grant_window, inspect_receipts, load_counts, percentile, reply_code, stable_recovery,
                      successful_http, unresolved_claims, write_json)

ROOT = Path(__file__).resolve().parents[2]
MYSQL, REDIS, MQ = "mysql:8.0", "redis:7.4-alpine", "apache/rocketmq:5.3.4"
CLAIM_PATH = "/api/activities/{}/claims"
REDEEM_PATH = "/api/merchant/redemptions"


def command(*args, env=None, timeout=90, check=True, input=None):
    return subprocess.run(args, cwd=ROOT, env=env, timeout=timeout, check=check, input=input,
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def iso(value=None, timespec="milliseconds"):
    return (value or datetime.now(timezone.utc)).isoformat(timespec=timespec)


def eventually(operation, limit=30):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        result = operation()
        if result:
            return result
        time.sleep(0.15)
    raise RuntimeError(f"等待条件超时 ({limit}s)")


def cpu_seconds(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1].split()
        return (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None


def elapsed_cpu(before, after, seconds):
    return round(100 * (after - before) / seconds, 3) if before is not None and after is not None else None


class Services:
    """为一次评测持有自己的网络、服务和临时数据。"""

    def __init__(self, out):
        self.out = out
        self.prefix = "vx06-" + secrets.token_hex(5)
        self.containers = []
        self.root_password = secrets.token_hex(16)
        self.app_password = secrets.token_hex(16)
        self.token = secrets.token_hex(12)
        self.broker_port = port()

    def docker(self, *args, **kwargs):
        return command("docker", *args, **kwargs)

    def container(self, role, *args, environment=None):
        name = f"{self.prefix}-{role}"
        result = self.docker("run", "-d", "--name", name, "--network", self.prefix, "--network-alias", role,
                             *args, env=environment)
        self.containers.append(name)
        return result.stdout.strip()

    def name(self, role):
        return f"{self.prefix}-{role}"

    def mapped_port(self, role, inner):
        return int(self.docker("port", self.name(role), f"{inner}/tcp").stdout.strip().rsplit(":", 1)[-1])

    def __enter__(self):
        self.docker("network", "create", self.prefix)
        try:
            environment = dict(os.environ, MYSQL_ROOT_PASSWORD=self.root_password,
                               MYSQL_PASSWORD=self.app_password, MYSQL_USER="voucherx", MYSQL_DATABASE="voucherx")
            self.container("mysql", "-p", "127.0.0.1::3306", "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_PASSWORD",
                           "-e", "MYSQL_USER", "-e", "MYSQL_DATABASE", MYSQL, environment=environment)
            self.container("redis", "-p", "127.0.0.1::6379", REDIS, "redis-server", "--save", "", "--appendonly", "no")
            self.container("namesrv", "-p", "127.0.0.1::9876",
                           "-e", "HEAP_OPTS=-Xms96m -Xmx128m -Xmn32m", MQ, "sh", "mqnamesrv")
            conf = self.out / "broker.conf"
            conf.write_text(f"brokerIP1=127.0.0.1\nlistenPort={self.broker_port}\n"
                            "brokerClusterName=VoucherXTrial\nbrokerName=voucherx-trial\n")
            self.container("broker", "-p", f"127.0.0.1:{self.broker_port}:{self.broker_port}",
                           "-v", f"{conf}:/home/rocketmq/trial.conf:ro", "-e", "NAMESRV_ADDR=namesrv:9876",
                           "-e", "HEAP_OPTS=-Xms256m -Xmx256m -Xmn64m", MQ,
                           "sh", "mqbroker", "-c", "/home/rocketmq/trial.conf")
            self.mysql_port = self.mapped_port("mysql", 3306)
            self.redis_port = self.mapped_port("redis", 6379)
            self.namesrv_port = self.mapped_port("namesrv", 9876)
            eventually(lambda: self.sql("SELECT 1", check=False) == [["1"]], 60)
            self.mysql_pid = int(self.docker("inspect", "-f", "{{.State.Pid}}", self.name("mysql")).stdout)
            eventually(lambda: self.docker("exec", self.name("broker"), "bash", "-c",
                                          f"echo >/dev/tcp/127.0.0.1/{self.broker_port}",
                                          check=False).returncode == 0, 40)
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, *args):
        self.close()

    def close(self):
        for name in reversed(self.containers):
            for role in ("broker", "mysql"):
                if name == self.name(role):
                    (self.out / f"{role}.log").write_text(self.docker("logs", name, check=False).stderr)
            self.docker("rm", "-f", "-v", name, check=False)
        self.docker("network", "rm", self.prefix, check=False)

    def sql(self, sql, check=True):
        args, environment = self.mysql_command()
        result = command(*args, env=environment, check=False, input=sql)
        if result.returncode:
            if check:
                raise RuntimeError(result.stderr.strip())
            return None
        return [line.split("\t") for line in result.stdout.splitlines()]

    def mysql_command(self):
        environment = dict(os.environ, MYSQL_PWD=self.root_password)
        return ["docker", "exec", "-i", "-e", "MYSQL_PWD", self.name("mysql"), "mysql", "-uroot",
                "--batch", "--raw", "--skip-column-names", "--unbuffered", "voucherx"], environment

    @contextmanager
    def stock_lock(self, activities, seconds):
        """确认真实数据库已经加锁，等待本轮指定时间后主动释放。"""
        args, environment = self.mysql_command()
        values = ",".join(map(str, activities))
        process = subprocess.Popen(args, env=environment, text=True, stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            process.stdin.write("START TRANSACTION; SELECT activity_id FROM stock_bucket "
                                f"WHERE activity_id IN ({values}) FOR UPDATE; SELECT 'LOCKED';\n")
            process.stdin.flush()
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                if not selector.select(8):
                    raise RuntimeError("没有拿到库存桶锁同步点")
            lines = []
            for _ in range(len(activities) * 256 + 1):
                line = process.stdout.readline().strip()
                if line == "LOCKED":
                    break
                if not line:
                    raise RuntimeError("库存锁客户端在到达同步点前退出")
                lines.append(line)
            else:
                raise RuntimeError("库存锁同步点无效")
            entered = datetime.now(timezone.utc)
            yield {"at": iso(entered), "bucket_rows": lines, "planned_duration_s": seconds}
        finally:
            try:
                process.communicate(input="ROLLBACK;\n", timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
                raise

    def initialize_broker(self, topic, consumer):
        for action, flag, name in (("updateTopic", "-t", topic), ("updateSubGroup", "-g", consumer)):
            result = self.docker("exec", self.name("broker"), "sh", "mqadmin", action, "-n", "namesrv:9876",
                                 "-b", f"127.0.0.1:{self.broker_port}", flag, name, check=False)
            if result.returncode or "Exception" in result.stderr:
                raise RuntimeError(result.stdout + result.stderr)

    def reset_data(self):
        self.sql("DELETE FROM coupon_redemption; DELETE FROM user_coupon; DELETE FROM claim_request;"
                 "DELETE FROM stock_bucket; DELETE FROM coupon_activity; DELETE FROM merchant;"
                 "DELETE FROM `user`;")
        self.docker("exec", self.name("redis"), "redis-cli", "FLUSHDB")

    def snapshot(self):
        violations = {
            "duplicate_user_coupon": "SELECT COUNT(*) FROM (SELECT activity_id,user_id FROM user_coupon "
                                     "GROUP BY activity_id,user_id HAVING COUNT(*)>1) d",
            "missing_or_wrong_coupon": "SELECT COUNT(*) FROM claim_request c LEFT JOIN user_coupon u "
                                       "ON u.claim_request_id=c.request_id WHERE c.status='SUCCEEDED' AND "
                                       "(u.id IS NULL OR u.activity_id<>c.activity_id OR u.user_id<>c.user_id)",
            "extra_or_wrong_coupon": "SELECT COUNT(*) FROM user_coupon u LEFT JOIN claim_request c "
                                     "ON c.request_id=u.claim_request_id WHERE c.request_id IS NULL OR "
                                     "c.status<>'SUCCEEDED' OR c.activity_id<>u.activity_id OR c.user_id<>u.user_id",
            "stock": "SELECT COUNT(*) FROM coupon_activity a WHERE a.total_quantity <> "
                     "(SELECT COALESCE(SUM(remaining_quantity),0) FROM stock_bucket WHERE activity_id=a.id) + "
                     "(SELECT COUNT(*) FROM user_coupon WHERE activity_id=a.id)",
            "negative_stock": "SELECT COUNT(*) FROM stock_bucket WHERE remaining_quantity < 0",
            "redemption": "SELECT COUNT(*) FROM coupon_redemption r LEFT JOIN user_coupon u ON u.id=r.coupon_id "
                          "LEFT JOIN coupon_activity a ON a.id=u.activity_id WHERE a.id IS NULL OR r.merchant_id<>a.merchant_id",
            "duplicate_redemption": "SELECT COUNT(*) FROM (SELECT coupon_id FROM coupon_redemption "
                                    "GROUP BY coupon_id HAVING COUNT(*)>1) d",
        }
        queries = [f"SELECT '{name}', ({sql})" for name, sql in violations.items()]
        queries += [
            "SELECT 'claim', INSERT(INSERT(INSERT(INSERT(LOWER(HEX(c.request_id)),9,0,'-'),14,0,'-'),19,0,'-'),24,0,'-'),"
            "c.activity_id,c.user_id,c.status,IFNULL(u.id,0),IFNULL(c.completed_at,0),"
            "IFNULL(c.accepted_at,''),IFNULL(c.failure_reason,''),IFNULL(HEX(u.claim_request_id),''),"
            "IFNULL(u.activity_id,0),IFNULL(u.user_id,0) "
            "FROM claim_request c LEFT JOIN user_coupon u ON c.request_id=u.claim_request_id",
            "SELECT 'redeem',CONVERT(request_no USING utf8mb4),coupon_id,redeemed_at FROM coupon_redemption",
        ]
        rows = self.sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; "
                        "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY; "
                        + "; ".join(queries) + "; COMMIT;")
        result = {"violations": {}, "claims": {}, "redemptions": {}}
        for tag, key, *values in rows:
            if tag == "claim":
                result["claims"][key] = {"activity": int(values[0]), "user": int(values[1]), "status": values[2],
                                         "coupon": int(values[3]), "completed_at": values[4],
                                         "accepted_at": values[5] or None, "failure_reason": values[6] or None,
                                         "coupon_source": values[7] or None, "coupon_activity": int(values[8]),
                                         "coupon_user": int(values[9])}
            elif tag == "redeem":
                result["redemptions"][key] = {"coupon": int(values[0]), "redeemed_at": values[1]}
            else:
                result["violations"][tag] = int(key)
        return result

    def database_counters(self):
        rows = self.sql("""
            SELECT COALESCE(DIGEST_TEXT,''),COUNT_STAR,SUM_ROWS_EXAMINED,SUM_ROWS_AFFECTED,SUM_TIMER_WAIT
            FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='voucherx';
            SHOW GLOBAL STATUS WHERE Variable_name IN
              ('Innodb_row_lock_waits', 'Innodb_row_lock_time', 'Innodb_rows_read');
            """)
        return {row[0]: [int(value) for value in row[1:]] for row in rows}


class Application:
    """使用已打包应用和指定的可选 Agent 执行一轮。"""

    def __init__(self, services, work, options, users, label, *, adaptive=False, auditing=False, shared=False,
                 tracing=False, deliver=True):
        self.services, self.work, self.options, self.users = services, work, options, users
        self.http_port = port()
        self.management_port = port()
        self.log = work / f"{label}.log"
        self.settings = {
            "server.address": "127.0.0.1",
            "server.port": self.http_port,
            "management.server.address": "127.0.0.1",
            "management.server.port": self.management_port,
            "management.endpoints.web.exposure.include": "health,metrics",
            "spring.profiles.active": "test",
            "spring.datasource.url": f"jdbc:mysql://127.0.0.1:{services.mysql_port}/voucherx",
            "spring.datasource.username": "voucherx",
            "spring.datasource.hikari.maximum-pool-size": 12 if shared else 8,
            "spring.datasource.hikari.pool-name": "voucherx-ordinary",
            "spring.datasource.hikari.connection-timeout": 1000,
            "spring.flyway.connect-retries": 2,
            "voucherx.claim.lock-wait-seconds": 2,
            "mybatis-plus.configuration.default-statement-timeout": 4,
            "voucherx.database.ordinary.connect-timeout-millis": 4000,
            "voucherx.database.ordinary.socket-timeout-millis": 4000,
            "voucherx.redemption.database.maximum-pool-size": 4,
            "voucherx.redemption.database.shared": shared,
            "voucherx.claim.redis.uri": f"redis://127.0.0.1:{services.redis_port}",
            "voucherx.claim.redis.tokens-per-second": options.rate,
            "voucherx.claim.redis.token-capacity": options.capacity,
            "voucherx.claim.admission.adaptive": adaptive,
            "voucherx.claim.admission.sample-delay": "250ms",
            "voucherx.claim.admission.sample-validity": "2s",
            "voucherx.claim.admission.protection-limit": 60,
            "voucherx.claim.admission.warning-limit": 20,
            "voucherx.claim.admission.resume-limit": 10,
            "voucherx.claim.admission.minimum-rate": 1,
            "voucherx.claim.admission.maximum-rate": max(60, options.rate),
            "voucherx.claim.admission.resume-rate": min(12, options.rate),
            "voucherx.claim.admission.increase-step": 5,
            "voucherx.claim.delivery.consumer-concurrency": 4,
            "voucherx.claim.delivery.connect-delay": "250ms",
            "voucherx.claim.delivery.nameserver": f"127.0.0.1:{services.namesrv_port}" if deliver else "",
            "voucherx.claim.delivery.topic": options.topic,
            "voucherx.claim.delivery.consumer-group": options.consumer,
            "voucherx.claim.delivery.scan-delay": "250ms",
            "voucherx.claim.delivery.retry-interval": "1s",
            "voucherx.claim.first-check-delay": "1s",
            "voucherx.claim.entry-scan-delay": "300ms",
            "voucherx.audit.enabled": auditing,
            "voucherx.audit.scan-delay": "400ms",
            "logging.level.com.voucherx.audit": "DEBUG",
            "logging.level.com.voucherx.admission": "DEBUG",
            "logging.level.com.voucherx.claim.DefaultClaimSubmissionService": "DEBUG",
            "spring.output.ansi.enabled": "never",
        }
        self.metadata = {"app": self.settings, "jvm": ["-Xms256m", "-Xmx512m", "-XX:ActiveProcessorCount=4"],
                         "otel": {"agent": options.agent.name, "sampler": "always_on", "exporter": "logging"}
                         if tracing else None}
        self.flags = list(self.metadata["jvm"])
        self.environment = dict(os.environ)
        if tracing:
            self.flags.append(f"-javaagent:{options.agent}")
            self.environment.update(OTEL_SERVICE_NAME="voucherx-spec06", OTEL_TRACES_EXPORTER="logging",
                                    OTEL_LOGS_EXPORTER="none", OTEL_METRICS_EXPORTER="none",
                                    OTEL_TRACES_SAMPLER="always_on", OTEL_BSP_SCHEDULE_DELAY="200")
        credentials = [{"token": services.token + "-merchant", "role": "MERCHANT", "merchant-id": 1}]
        credentials += [{"token": f"{services.token}-{user}", "role": "USER", "user-id": user}
                        for user in range(1, users + 1)]
        self.environment["SPRING_APPLICATION_JSON"] = json.dumps({
            **self.settings, "spring.datasource.password": services.app_password,
            "voucherx.dev-auth.credentials": credentials,
        }, separators=(",", ":"))

    def __enter__(self):
        write_json(self.work / f"{self.log.stem}-config.json", self.metadata)
        with self.log.open("w") as log:
            self.process = subprocess.Popen(["java", *self.flags, "-jar", str(self.options.jar)],
                                            stdout=log, stderr=subprocess.STDOUT, env=self.environment)
        try:
            def ready():
                if (code := self.process.poll()) is not None:
                    raise RuntimeError(f"评测应用启动退出 {code}，日志位于 {self.log}")
                return self.request("/actuator/health", management=True)[0] == 200

            eventually(ready, 45)
            return self
        except BaseException:
            self.stop()
            raise

    def __exit__(self, *args):
        self.stop()

    def stop(self, immediate=False):
        if self.process.poll() is None:
            (self.process.kill if immediate else self.process.terminate)()
            try:
                self.process.wait(12)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(5)

    def request(self, path, role=None, body=None, management=False):
        host_port = self.management_port if management else self.http_port
        headers = {"Content-Type": "application/json"}
        if role is not None:
            headers["Authorization"] = f"Bearer {self.services.token}-{role}"
        payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request = Request(f"http://127.0.0.1:{host_port}{path}", data=payload, headers=headers)
        try:
            with urlopen(request, timeout=self.options.request_timeout) as response:
                try:
                    return response.status, json.load(response)
                except ValueError:
                    return response.status, None
        except HTTPError as error:
            try:
                return error.code, json.load(error)
            except json.JSONDecodeError:
                return error.code, {}
        except (URLError, OSError) as error:
            return None, {"transport_error": str(error)}

    def metric(self, name, *tags):
        query = "?" + urlencode({"tag": tags}, doseq=True) if tags else ""
        status, response = self.request(f"/actuator/metrics/{quote(name)}{query}", management=True)
        return response.get("measurements", []) if status == 200 else []

    def gauge(self, name):
        return next((item["value"] for item in self.metric(name) if item["statistic"] == "VALUE"), None)

    def publish(self, label, quantity, buckets):
        now = datetime.now(timezone.utc)
        status, body = self.request("/api/merchant/activities", "merchant",
                                    {"publishRequestNo": f"publish-{label}", "name": label,
                                     "faceValueCents": 100, "totalQuantity": quantity, "bucketCount": buckets,
                                     "claimWindow": {"start": iso(now - timedelta(minutes=1)),
                                                     "end": iso(now + timedelta(hours=1))},
                                     "useWindow": {"start": iso(now - timedelta(minutes=1)),
                                                   "end": iso(now + timedelta(hours=2))}})
        if status != 201:
            raise RuntimeError(f"活动发布失败 {status} {body}")
        return int(body["activityId"])

    def await_entry(self, activities):
        ids = ",".join(map(str, activities))
        eventually(lambda: self.services.sql(f"SELECT COUNT(*) FROM coupon_activity WHERE id IN ({ids}) "
                                             "AND entry_state='OPEN'") == [[str(len(activities))]]
                   and self.gauge("voucherx.admission.paused") == 0.0, 20)
        server = self.services.docker("exec", self.services.name("redis"), "redis-cli", "--raw", "INFO",
                                      "server").stdout
        run_id = next(line.split(":", 1)[1].strip() for line in server.splitlines() if line.startswith("run_id:"))
        for activity in activities:
            eventually(lambda: self.services.docker("exec", self.services.name("redis"), "redis-cli", "--raw",
                                                    "HGET", f"voucherx:activity:{activity}:1", "state")
                       .stdout.strip() == "ENABLED", 10)
        return run_id


def planned_rows(options, activity_ids, kind, buckets, suite):
    """预生成确定的到达序列。每轮的物理原号保持全局唯一。"""
    rng = random.Random(options.seed)
    label = rng.getrandbits(128)
    phases = [("steady", options.seconds, options.claim_rate)]
    if suite == "admission":
        phases = [("steady", options.seconds, options.claim_rate), ("burst", options.seconds, options.burst_rate),
                  ("slow_grant", options.seconds, options.burst_rate),
                  ("recovery", options.seconds, options.claim_rate)]
    rows, claim_no, redeem_no, offset = [], 0, 0, 0
    for phase, period, qps in phases:
        if kind != "redeem":
            for index in range(period * qps):
                claim_no += 1
                activity = activity_ids[index % len(activity_ids)]
                request_id = str(uuid.UUID(int=(label + claim_no) % (1 << 128), version=4))
                rows.append({"kind": "claim", "phase": phase, "offset": offset + index / qps,
                             "seq": claim_no, "request_id": request_id, "user": claim_no,
                             "activity": activity, "buckets": buckets})
        if kind != "claim":
            for index in range(period * options.redemption_rate):
                redeem_no += 1
                rows.append({"kind": "redeem", "phase": phase, "offset": offset + index / options.redemption_rate,
                             "seq": redeem_no, "request_no": f"redeem-{redeem_no}", "coupon": redeem_no})
        offset += period
    rng.shuffle(rows)
    return sorted(rows, key=lambda row: row["offset"]), offset


def seed_fixtures(db, app, rows, buckets, label):
    count = max(1, sum(row["kind"] == "claim" for row in rows) + sum(row["kind"] == "redeem" for row in rows))
    users = ", ".join(f"({user},'trial-user')" for user in range(1, count + 1))
    db.sql(f"INSERT INTO merchant(id,name) VALUES(1,'trial'); INSERT INTO `user`(id,nickname) VALUES {users};")
    quantity = max(2 * count, buckets)
    activities = [app.publish(f"grab-{index}-{label}", quantity, buckets) for index in (1, 2)]
    redeem_count = sum(row["kind"] == "redeem" for row in rows)
    if redeem_count:
        redemption = app.publish(f"redemption-{label}", redeem_count, 1)
        claims, coupons = [], []
        first_user = 1 + sum(row["kind"] == "claim" for row in rows)
        for index in range(1, redeem_count + 1):
            request = uuid.uuid5(uuid.NAMESPACE_OID, f"preissued-voucherx-{index}")
            user = first_user + index - 1
            claims.append(f"(UNHEX('{request.hex}'),{redemption},{user},1,1,1,'SUCCEEDED',1)")
            coupons.append(f"({index},UNHEX('{request.hex}'),{user},{redemption},1)")
        db.sql("START TRANSACTION; INSERT INTO claim_request (request_id,activity_id,user_id,reservation_version,"
               "arrived_at,accepted_at,status,completed_at) VALUES " + ",".join(claims)
               + "; INSERT INTO user_coupon(id,claim_request_id,user_id,activity_id,granted_at) VALUES "
               + ",".join(coupons) + f"; UPDATE stock_bucket SET remaining_quantity=0 WHERE activity_id={redemption};"
               " COMMIT;")
    return activities


def perform(app, row, budget, starting):
    started = time.monotonic()
    sent_at = iso(datetime.now(timezone.utc), timespec="microseconds")
    try:
        if row["kind"] == "claim":
            status, body = app.request(CLAIM_PATH.format(row["activity"]), row["user"],
                                       {"requestId": row["request_id"]})
        else:
            status, body = app.request(REDEEM_PATH, "merchant",
                                       {"requestNo": row["request_no"], "couponId": row["coupon"]})
        return {**row, "sent": True, "status": status, "body": body,
                "start_s": started - starting, "done_s": time.monotonic() - starting,
                "sent_at": sent_at, "reply_at": iso(datetime.now(timezone.utc), timespec="microseconds")}
    finally:
        budget.release()


def observe_admission(app, stop, observations, starting):
    while not stop.is_set():
        observations.append({"at_s": time.monotonic() - starting,
                             **{name: app.gauge(f"voucherx.admission.{name}")
                                for name in ("pending", "paused", "rate", "round", "sample.age.seconds")}})
        stop.wait(0.25)


def run_load(options, app, rows, seconds, during=None):
    stop = threading.Event()
    budget = threading.BoundedSemaphore(options.concurrency)
    futures, omissions, readings = [], [], []
    monotonic_anchor, utc_anchor = time.monotonic(), datetime.now(timezone.utc)
    starting = monotonic_anchor + 0.2
    utc_start = utc_anchor + timedelta(seconds=0.2)
    monitor = threading.Thread(target=observe_admission, args=(app, stop, readings, starting), daemon=True)
    monitor.start()
    if during:
        during(starting)
    with ThreadPoolExecutor(options.concurrency) as pool:
        for row in rows:
            due = starting + row["offset"]
            time.sleep(max(0, due - time.monotonic()))
            if time.monotonic() - due > 0.10 or not budget.acquire(blocking=False):
                omissions.append({**row, "sent": False})
                continue
            futures.append(pool.submit(perform, app, row, budget, starting))
        stop.wait(max(0, starting + seconds - time.monotonic()))
        measured = {"java_cpu": cpu_seconds(app.process.pid), "mysql_cpu": cpu_seconds(app.services.mysql_pid),
                    "window_start_at": iso(utc_start, timespec="microseconds"),
                    "window_end_at": iso(utc_start + timedelta(seconds=seconds), timespec="microseconds")}
        stop.set()
    monitor.join(options.request_timeout + 1)
    return sorted(omissions + [future.result() for future in futures], key=lambda row: row["offset"]), readings, measured


def metric_snapshot(app):
    counters = {name: app.metric(name) for name in (
        "voucherx.claim.entry", "voucherx.operation.events", "voucherx.dependency.call",
        "voucherx.dependency.breaker.state", "voucherx.dependency.breaker.rejected",
        "voucherx.claim.pending.oldest.seconds", "voucherx.claim.grant.first",
        "voucherx.claim.grant.unpaired", "voucherx.claim.acceptance.to.terminal",
        "voucherx.background.run", "process.cpu.usage", "jvm.gc.pause",
        "hikaricp.connections.active", "hikaricp.connections.pending",
        "hikaricp.connections.acquire", "hikaricp.connections.timeout",
    )}
    counters["claim_arrived"] = app.metric("http.server.requests", "method:POST",
                                           "uri:/api/activities/{activityId}/claims")
    counters["redemption_arrived"] = app.metric("http.server.requests", "method:POST",
                                                "uri:/api/merchant/redemptions")
    counters["entry_by_event"] = {
        key: app.metric("voucherx.claim.entry", f"event:{key}")
        for key in ("new_reservation", "first_acceptance", "overload_rejection", "breaker_rejection",
                    "no_quota", "replay")
    }
    counters["pools"] = {
        pool: {name: app.metric(f"hikaricp.connections.{name}", f"pool:{pool}")
               for name in ("active", "pending", "acquire", "timeout")}
        for pool in ("voucherx-ordinary", "voucherx-redemption")
    }
    return counters


def count_measurement(items):
    return next((int(item["value"]) for item in items if item["statistic"] == "COUNT"), None)


def stage_locks(db, activities, seconds, dispatch, target):
    def lock():
        try:
            time.sleep(max(0, dispatch + 2 * seconds - time.monotonic()))
            with db.stock_lock(activities, seconds) as evidence:
                evidence["acquired_offset_s"] = time.monotonic() - dispatch
                target.append(evidence)
                time.sleep(max(0, dispatch + 3 * seconds - time.monotonic()))
                evidence["released_at"] = iso()
                evidence["released_offset_s"] = time.monotonic() - dispatch
        except Exception as error:
            target.append({"error": repr(error)})

    threading.Thread(target=lock, daemon=True).start()


def drained(db, activities, timeout):
    values = ",".join(map(str, activities))
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        count = int(db.sql(f"SELECT COUNT(*) FROM claim_request WHERE activity_id IN ({values}) "
                           "AND status='PENDING'")[0][0])
        if not count:
            return True
        time.sleep(0.20)
    return False


def verify_uncertain(app, replies):
    """窗口结束后凭原号只读查回未知答复，原始调用仍计为超时或未知。"""
    checked = []
    for row in replies:
        if not row["sent"] or (row["status"] is not None and reply_code(row) != "OUTCOME_UNKNOWN"):
            continue
        method = "GET"
        if row["kind"] == "claim":
            status, body = app.request(f"/api/claims/{row['request_id']}", row["user"])
            if status == 404:
                method = "POST"
                status, body = app.request(CLAIM_PATH.format(row["activity"]), row["user"],
                                           {"requestId": row["request_id"], "verifyExistingReservation": True})
        else:
            query = urlencode({"requestNo": row["request_no"]})
            status, body = app.request(f"{REDEEM_PATH}?{query}", "merchant")
        checked.append({**row, "status": status, "body": body, "method": method})
    return checked


def run_round(db, args, label, kind="mixed", suite="ordinary", **flags):
    print(f"开始 {label}", flush=True)
    work = db.out / label
    work.mkdir()
    args.topic = f"VoucherX_S06_{label.replace('-', '_')}"
    args.consumer = f"vx06_{label.replace('-', '_')}"
    db.initialize_broker(args.topic, args.consumer)
    buckets = flags.pop("buckets", args.buckets)
    template, duration = planned_rows(args, [1, 2], kind, buckets, suite)
    claim_ids = sum(row["kind"] == "claim" for row in template)
    with Application(db, work, args, claim_ids, "app", **flags) as app:
        db.reset_data()
        activities = seed_fixtures(db, app, template, buckets, label)
        for row in template:
            if row["kind"] == "claim":
                row["activity"] = activities[row["activity"] - 1]
        run_id = app.await_entry(activities)
        app.request("/api/claims/00000000-0000-4000-8000-000000000000", 1)
        plan_time = iso()
        token_state = db.docker("exec", db.name("redis"), "redis-cli", "--raw", "HMGET",
                                f"voucherx:reservation-ledger:{run_id}", "rate-round", "rate", "credit", "last")
        write_json(work / "plan.json", {"at": plan_time, "seconds": duration, "rows": template,
                                       "token_ledger_before": token_state.stdout.splitlines()})
        before_metrics = metric_snapshot(app)
        mysql_before = db.database_counters()
        cpu_before = {"java": cpu_seconds(app.process.pid), "mysql": cpu_seconds(db.mysql_pid)}
        faults = []
        during = None if suite != "admission" else lambda starting: stage_locks(db, activities, args.seconds,
                                                                                 starting, faults)
        replies, samples, at_end = run_load(args, app, template, duration, during)
        mysql_after = db.database_counters()
        after_metrics = metric_snapshot(app)
        verified_unknown = verify_uncertain(app, replies)
        fully_drained = drained(db, activities, args.drain_timeout)
        snapshot = db.snapshot()
        counted = load_counts(template, replies)

        for category in ("claim", "redemption"):
            key = f"{category}_arrived"
            previous = count_measurement(before_metrics[key]) or 0
            after = count_measurement(after_metrics[key])
            counted.setdefault("arrived_server_metric", {})[category] = after - previous if after is not None else None

        records = list(events(app.log))
        ids = {row["request_id"] for row in template if row["kind"] == "claim"}
        pairs = confirmation_pairs(records, accepted_ids(snapshot, ids))
        grants = grant_window(snapshot, ids, records, epoch_seconds(at_end["window_start_at"]),
                              epoch_seconds(at_end["window_end_at"]), unresolved_claims(replies))
        receipt_errors = inspect_receipts([*replies, *verified_unknown], snapshot)
        expected = [row for row in replies if row["kind"] == "redeem" and row["sent"]]
        red_success = len([row for row in expected if row.get("status") == 200])
        histogram = [(row["done_s"] - row["start_s"]) * 1000 for row in expected]
        sent_in_window = [row for row in replies if row["sent"]]
        start_lag = [(row["start_s"] - row["offset"]) * 1000 for row in sent_in_window]
        pending = [key for key in ids if snapshot["claims"].get(key, {}).get("status") == "PENDING"]
        recovery = None
        complete_locks = [row for row in faults if "released_offset_s" in row]
        if complete_locks:
            released = complete_locks[-1]["released_offset_s"]
            baseline_pending = max((point["pending"] for point in samples
                                    if point["at_s"] < 2 * args.seconds and point["pending"] is not None), default=0)
            recovery = next((point["at_s"] - released for point in samples if point["at_s"] >= released
                             and point["pending"] is not None and point["pending"] <= baseline_pending), None)
        entry_counts = {
            key: (count_measurement(value) or 0)
            - (count_measurement(before_metrics["entry_by_event"][key]) or 0)
            for key, value in after_metrics["entry_by_event"].items()
        }
        metrics = {
            "label": label, "entry_counts": entry_counts,
            "entry_rate": {key: count / duration for key, count in entry_counts.items()},
            "activity_rejections": activity_rejections(replies, records),
            "database_work": database_work(mysql_before, mysql_after, len(sent_in_window)),
            "confirmed_new_vouchers": len(grants["confirmed_in_window"]),
            "actual_grants_per_second": grants["actual_grants_per_second"],
            "possible_grants_per_second": grants["possible_grants_per_second"],
            "uncertain_grant_count": len(grants["uncertain"]),
            "redemption_samples": len(expected), "redemption_success": red_success,
            "redemption_success_rate": red_success / len(expected) if expected else None,
            "redemption_p99_ms": percentile(histogram), "terminal_p99_ms": pairs["p99_ms"],
            "paired_terminals": len(pairs["paired_ms"]),
            "missing_acceptance": len(pairs["missing_acceptance"]),
            "missing_terminal": len(pairs["missing_terminal"]), "missing_both": len(pairs["missing_both"]),
            "java_cpu_percent_single_core": elapsed_cpu(cpu_before["java"], at_end["java_cpu"], duration),
            "mysql_cpu_percent_single_core": elapsed_cpu(cpu_before["mysql"], at_end["mysql_cpu"], duration),
            "pending_peak_sampled": max((point["pending"] or 0 for point in samples), default=0),
            "observed_rates": sorted({point["rate"] for point in samples if point["rate"] is not None}),
            "shed": sum(counted["shed_by_generator"].values()), "load": counted,
            "business_violations": receipt_errors, "drained": fully_drained, "pending": sorted(pending),
            "faults": faults, "sampled_recovery_after_unlock_s": recovery, "window_start_at": at_end["window_start_at"], "window_end_at": at_end["window_end_at"], "request_start_lag_p99_ms": percentile(start_lag),
        }
        write_json(work / "responses.json", replies)
        write_json(work / "unknown-rechecks.json", verified_unknown)
        write_json(work / "database.json", snapshot)
        write_json(work / "database-counters.json", {"before": mysql_before, "after": mysql_after})
        write_json(work / "meters.json", {"before": before_metrics, "after": after_metrics})
        write_json(work / "admission.json", samples)
        write_json(work / "confirmation-pairs.json", pairs)
        write_json(work / "grant-window.json", grants)
        write_json(work / "summary.json", metrics)
        print(f"{label}: 发券 {metrics['actual_grants_per_second']:.1f}/s，"
              f"核销 P99 {metrics['redemption_p99_ms']} ms，业务违规 {len(receipt_errors)}", flush=True)
        return metrics


def collect_originals(app, originals, activity, deadline, stopped):
    completed, polls = {}, 0
    replies = []
    while len(completed) < len(originals) and time.monotonic() < deadline and not stopped.is_set():
        for request_id, user in originals.items():
            if time.monotonic() >= deadline or stopped.is_set():
                return completed, polls, replies
            if request_id in completed:
                continue
            status, body = app.request(f"/api/claims/{request_id}", user)
            polls += 1
            if not successful_http(status):
                continue
            reply = {"kind": "claim", "method": "GET", "request_id": request_id, "activity": activity,
                     "user": user, "status": status, "body": body, "time": iso(timespec="microseconds")}
            replies.append(reply)
            if (time.monotonic() <= deadline and status == 200 and isinstance(body, dict)
                    and body.get("status") in ("SUCCEEDED", "FAILED")):
                completed[request_id] = reply
        stopped.wait(0.10)
    return completed, polls, replies


def release_pending(db, originals, starting):
    """在首次重获原终态且新抢券已受理以后，再放开其余固定原号。"""
    keys = list(originals)
    released = []

    def restore(batch):
        ids = ",".join("'" + uuid.UUID(key).hex + "'" for key in batch)
        updated = db.sql("UPDATE claim_request SET next_retry_at=UNIX_TIMESTAMP()-1 "
                         f"WHERE status='PENDING' AND HEX(request_id) IN ({ids}); SELECT ROW_COUNT();")
        if updated != [[str(len(batch))]]:
            raise RuntimeError("未按计划释放暂缓补发的原申请")
        released.append({"offset_s": time.monotonic() - starting, "at": iso(timespec="microseconds"),
                         "request_ids": batch})

    time.sleep(max(0, starting + 0.35 - time.monotonic()))
    restore(keys[:4])
    # 原批使用最小的用户编号。预置核销券的固定受理时间为 1。
    eventually(lambda: db.sql(
        "SELECT EXISTS(SELECT 1 FROM claim_request "
        f"WHERE user_id>{len(originals)} AND accepted_at>1) AND EXISTS(SELECT 1 FROM claim_request "
        f"WHERE user_id<={len(originals)} AND status IN ('SUCCEEDED','FAILED'))") == [["1"]], 5)
    restore(keys[4:])
    return released


def restart_mixed(db, args, app, originals, activity, rows, starting_at, deadline):
    release_started = []
    stopped = threading.Event()
    with ThreadPoolExecutor(2) as workers:
        observed = workers.submit(collect_originals, app, originals, activity, deadline, stopped)

        def launch_release(start):
            release_started.append(workers.submit(release_pending, db, originals, start))

        try:
            replies, samples, window = run_load(args, app, rows, args.seconds, launch_release)
            released = release_started[0].result()
            completed, polls, original_replies = observed.result()
        finally:
            stopped.set()
    limit = app.settings["voucherx.claim.admission.resume-limit"]
    recovered = stable_recovery(samples, limit, released[-1]["offset_s"], 0.5)
    if recovered is not None:
        recovered += (datetime.fromisoformat(window["window_start_at"]) - starting_at).total_seconds()
    redemption_calls = [row for row in replies if row["kind"] == "redeem" and row["sent"]]
    return completed, polls, original_replies, replies, {
        "mix_window": window, "admission_samples": samples, "release_stages": released,
        "mix_plan": {"seconds": args.seconds, "claims_per_second": args.claim_rate,
                     "redemptions_per_second": args.redemption_rate},
        "pending_recovery_limit": limit, "pending_stability_s": 0.5, "global_pending_recovered_s": recovered,
        "new_load": load_counts(rows, replies),
        "redemption_p99_ms": percentile((row["done_s"] - row["start_s"]) * 1000 for row in redemption_calls),
        "redemption_success": sum(row["status"] == 200 for row in redemption_calls),
    }


def restart_trial(db, args, tracing, mixed=False):
    mode = "mixed" if mixed else ("on" if tracing else "off")
    work = db.out / f"restart-{mode}"
    work.mkdir()
    args.topic, args.consumer = f"VoucherX_S06_restart_{mode}", f"vx06_restart_{mode}"
    db.initialize_broker(args.topic, args.consumer)
    args = copy(args)
    amount = 12 if mixed else 4
    if mixed:
        args.seconds = 8
        args.claim_rate = min(args.claim_rate, 24)
        args.redemption_rate = min(args.redemption_rate, 12)
    rows, _ = planned_rows(args, [1, 2], "mixed", 2, "ordinary") if mixed else ([], 0)
    new_count = sum(row["kind"] == "claim" for row in rows)
    with Application(db, work, args, amount + new_count, "before", deliver=False, tracing=tracing) as first:
        db.reset_data()
        activities = seed_fixtures(db, first, [{"kind": "claim"}] * amount + rows, 2, f"restart-{mode}")
        first.await_entry(activities)
        for row in rows:
            if row["kind"] == "claim":
                row["activity"] = activities[row["activity"] - 1]
                row["user"] += amount
        originals = {}
        initial_replies = []
        for user in range(1, amount + 1):
            request_id = str(uuid.uuid4())

            def submit_original():
                status, body = first.request(CLAIM_PATH.format(activities[0]), user, {"requestId": request_id})
                if status == 503 and isinstance(body, dict) and body.get("code") == "BUSY":
                    return False
                if status != 202:
                    raise RuntimeError(f"重启试验申请 {request_id} 受理失败 {status} {body}")
                initial_replies.append({"kind": "claim", "request_id": request_id, "activity": activities[0],
                                        "user": user, "status": status, "body": body})
                return True

            eventually(submit_original, 5)
            originals[request_id] = user
        if mixed:
            db.sql("UPDATE claim_request SET next_retry_at=UNIX_TIMESTAMP()+3600 WHERE status='PENDING'")
        if any(event["event"] == "claim_message_sent" for event in events(first.log)):
            raise RuntimeError("停机同步点已经发生首投")
        if tracing:
            time.sleep(0.4)
        first.stop(immediate=True)
    before = db.snapshot()
    pending_before = {key: row["user"] for key, row in before["claims"].items() if row["status"] == "PENDING"}
    if pending_before != originals:
        raise RuntimeError("停机同步点没有固定预期的 PENDING 集合")
    reboot_at = datetime.now(timezone.utc)
    deadline = time.monotonic() + args.drain_timeout
    with Application(db, work, args, amount + new_count, "after", tracing=tracing) as restarted:
        stopped = threading.Event()
        if mixed:
            completed, polls, original_replies, new_replies, mixed_metrics = restart_mixed(
                db, args, restarted, originals, activities[0], rows, reboot_at, deadline)
        else:
            completed, polls, original_replies = collect_originals(restarted, originals, activities[0], deadline, stopped)
            new_replies, mixed_metrics = [], {}
        after = db.snapshot()
        combined = list(events(first.log)) + list(events(restarted.log))
        pairs = confirmation_pairs(combined, accepted_ids(after, originals))
        confirmation_events = [event for event in combined if event.get("claim_request_id") in originals]
        invalid = inspect_receipts([*initial_replies, *original_replies, *new_replies], after)
        valid = {key: result for key, result in completed.items() if key not in invalid}
        recorded = [(datetime.fromisoformat(result["time"]) - reboot_at).total_seconds() for result in valid.values()]
        restart_epoch = epoch_seconds(iso(reboot_at, timespec="microseconds"))
        confirmations = {event["claim_request_id"]: epoch_seconds(event["confirmed_at"])
                         for event in confirmation_events if event["event"] == "claim_terminal_confirmed"
                         and event.get("first_completion") == "true" and event["claim_request_id"] in valid}
        first_terminal = min(confirmations.values(), default=None)
        last_terminal = max(confirmations.values()) if len(confirmations) == len(originals) else None
        remaining = sorted(originals.keys() - valid.keys())
        observed_epoch = epoch_seconds(iso(timespec="microseconds"))
        waits = [float(observed_epoch - Decimal(row["accepted_at"])) for key in remaining
                 if (row := after["claims"].get(key)) and row["status"] == "PENDING"]
        if mixed:
            new_ids = {row["request_id"] for row in rows if row["kind"] == "claim"}
            start = epoch_seconds(mixed_metrics["mix_window"]["window_start_at"])
            end = epoch_seconds(mixed_metrics["mix_window"]["window_end_at"])
            overlap = 0
            redemption_overlap = []
            if first_terminal is not None and last_terminal is not None:
                overlap = sum(first_terminal <= epoch_seconds(event["confirmed_at"]) <= last_terminal for event in combined
                              if event["event"] == "claim_acceptance_confirmed"
                              and event.get("first_acceptance") == "true" and event.get("claim_request_id") in new_ids)
                redemption_overlap = [(row["done_s"] - row["start_s"]) * 1000 for row in new_replies
                                      if row["kind"] == "redeem" and row["sent"]
                                      and first_terminal <= epoch_seconds(row["sent_at"]) <= last_terminal]
            mixed_metrics.update(new_accepted=len(accepted_ids(after, new_ids)),
                                 new_accepted_between_original_terminals=overlap,
                                 redemption_calls_between_original_terminals=len(redemption_overlap),
                                 redemption_p99_between_original_terminals_ms=percentile(redemption_overlap),
                                 new_grants=grant_window(after, new_ids, combined, start, end,
                                                         unresolved_claims(new_replies)))
        report = {"originals": originals, "stop_before_first_send": True,
                  "restart_at": iso(reboot_at, timespec="microseconds"),
                  "recovery_deadline_s": args.drain_timeout, "poll_interval_s": 0.10, "queries": polls,
                  "terminal_count": len(valid), "remaining": remaining, "longest_pending_wait_s": max(waits, default=None),
                  "first_terminal_observed_s": min(recorded, default=None),
                  "all_terminal_observed_s": max(recorded) if len(valid) == len(originals) else None,
                  "first_terminal_confirmed_s": float(first_terminal - restart_epoch) if first_terminal is not None else None,
                  "all_terminal_confirmed_s": float(last_terminal - restart_epoch) if last_terminal is not None else None,
                  "receipt_errors": invalid, "violations": after["violations"], "trace_ids": sorted({
                      event["trace_id"] for event in confirmation_events if "trace_id" in event}),
                  "snapshot": after, "replies": completed, "pairs": pairs, "events": confirmation_events,
                  **mixed_metrics}
        write_json(work / "database-before.json", before)
        write_json(work / "new-replies.json", new_replies)
        write_json(work / "original-replies.json", initial_replies + original_replies)
        write_json(work / "recovery.json", report)
        print(f"restart-{mode}: 原批次终态 {len(valid)}/{len(originals)}", flush=True)
        return report


def audit_trial(db, args):
    work = db.out / "audit-differences"
    work.mkdir()
    args.topic, args.consumer = "VoucherX_S06_audit_diff", "vx06_audit_diff"
    db.initialize_broker(args.topic, args.consumer)
    with Application(db, work, args, 1, "app", auditing=True) as app:
        db.reset_data()
        stock_id, missing_id = seed_fixtures(db, app, [{"kind": "claim"}], 1, "audit-diff")
        app.await_entry([stock_id, missing_id])
        eventually(lambda: {str(stock_id), str(missing_id)} <= {
            row.get("activity_id") for row in events(app.log) if row["event"] == "audit_complete"}, 8)
        before = db.snapshot()
        injector = str(uuid.uuid4())
        injected = datetime.now(timezone.utc)
        db.sql(f"START TRANSACTION; UPDATE stock_bucket SET remaining_quantity=remaining_quantity-1 "
               f"WHERE activity_id={stock_id}; INSERT INTO claim_request(request_id,activity_id,user_id,"
               "reservation_version,arrived_at,accepted_at,status,completed_at) VALUES"
               f"(UNHEX(REPLACE('{injector}','-','')),{missing_id},1,1,1,1,'SUCCEEDED',1); COMMIT;")
        found = eventually(lambda: audit_differences(app.log, stock_id, missing_id, injector), 10)
        db.sql(f"START TRANSACTION; UPDATE stock_bucket SET remaining_quantity=remaining_quantity+1 "
               f"WHERE activity_id={stock_id}; DELETE FROM claim_request WHERE request_id="
               f"UNHEX(REPLACE('{injector}','-','')); COMMIT;")
        cleared = eventually(lambda: {str(stock_id), str(missing_id)} <= {
            row.get("activity_id") for row in events(app.log) if row["event"] == "audit_difference_resolved"}, 10)
        latencies = [(datetime.fromisoformat(row["line_time"]) - injected).total_seconds() for row in found]
        report = {"injected_at": iso(injected), "request_id": injector, "differences": found,
                  "initial_violations": before["violations"], "detected_after_s": latencies,
                  "after_restore": db.snapshot()["violations"], "cleared": cleared}
        write_json(work / "detections.json", report)
        return report


def audit_differences(log, stock, claim, request):
    records = list(events(log))
    stock_events = [row for row in records if row["event"] == "audit_stock_difference"
                    and row.get("activity_id") == str(stock)]
    claim_events = [row for row in records if row["event"] == "audit_claim_coupon_sample"
                    and row.get("activity_id") == str(claim) and row.get("claim_request_id") == request]
    return [stock_events[0], claim_events[0]] if stock_events and claim_events else None


def paired_report(round_pairs, thresholds):
    results = {}
    for suite, pairs in round_pairs.items():
        results[suite] = []
        for left, right in pairs:
            def grade(item):
                success = item["redemption_success_rate"]
                latency = item["redemption_p99_ms"]
                floor = thresholds["grant_rate_min"]
                grant_gate = (True if item["actual_grants_per_second"] >= floor else
                              False if item.get("possible_grants_per_second", item["actual_grants_per_second"]) < floor
                              else None)
                return {"redemption_success": success is not None and success >= thresholds["redemption_success_min"],
                        "redemption_p99": latency is not None and latency <= thresholds["redemption_p99_ms_max"],
                        "actual_grant_rate": grant_gate,
                        "business": not item["business_violations"],
                        "generator": item["shed"] == 0,
                        "drained": item["drained"],
                        "fault_hit": any("released_offset_s" in fault for fault in item["faults"])
                        if suite == "admission" else None}
            a_p99, b_p99 = left["redemption_p99_ms"], right["redemption_p99_ms"]
            results[suite].append({
                "a": left["label"], "b": right["label"], "a_pass": grade(left), "b_pass": grade(right),
                "grant_rate_delta": right["actual_grants_per_second"] - left["actual_grants_per_second"],
                "redemption_p99_delta_ms": b_p99 - a_p99 if a_p99 is not None and b_p99 is not None else None,
                "terminal_p99_delta_ms": right["terminal_p99_ms"] - left["terminal_p99_ms"]
                if right["terminal_p99_ms"] is not None and left["terminal_p99_ms"] is not None else None,
                "java_cpu_delta_points": right["java_cpu_percent_single_core"] - left["java_cpu_percent_single_core"]
                if right["java_cpu_percent_single_core"] is not None and left["java_cpu_percent_single_core"] is not None
                else None,
                "audit_grant_drop_pct": 100 * (1 - right["actual_grants_per_second"] / left["actual_grants_per_second"])
                if suite == "audit" and left["actual_grants_per_second"] else None,
                "audit_redemption_p99_increase_pct": 100 * (b_p99 / a_p99 - 1)
                if suite == "audit" and a_p99 and b_p99 is not None else None,
            })
    return results


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--jar", default=ROOT / "target/voucherx-0.1.0-SNAPSHOT.jar", type=Path)
    parser.add_argument("--agent", type=Path)
    parser.add_argument("--suite", action="append",
                        choices=("admission", "audit", "otel", "isolation", "buckets", "restart"),
                        help="可多次指定；省略时运行可用的全部场景")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=3, help="每个阶段的持续秒数")
    parser.add_argument("--claim-rate", type=int, default=24)
    parser.add_argument("--burst-rate", type=int, default=75)
    parser.add_argument("--redemption-rate", type=int, default=12)
    parser.add_argument("--rate", type=int, default=30, help="Redis 初始速率")
    parser.add_argument("--capacity", type=int, default=12)
    parser.add_argument("--buckets", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=64)
    parser.add_argument("--seed", type=int, default=20261128)
    parser.add_argument("--request-timeout", type=int, default=4)
    parser.add_argument("--drain-timeout", type=int, default=20)
    args = parser.parse_args()
    if min(args.seconds, args.repeat, args.claim_rate, args.burst_rate, args.redemption_rate, args.rate,
           args.capacity, args.buckets, args.concurrency, args.request_timeout, args.drain_timeout) <= 0:
        parser.error("时间、速率、重复次数和并发参数必须为正")
    if args.buckets > 256 or args.seconds * (args.claim_rate + args.burst_rate) * 2 > 1000:
        parser.error("单机夹具最多 256 个桶和 1000 个新用户，请减少持续时间或速率")
    args.out, args.jar = args.out.resolve(), args.jar.resolve()
    args.agent = args.agent.resolve() if args.agent else None
    if not args.jar.is_file() or (args.agent and not args.agent.is_file()):
        parser.error("先构建应用并检查传入的 Agent 文件")
    if not args.suite:
        args.suite = ["admission", "audit", "isolation", "buckets", "restart"]
        if args.agent:
            args.suite.append("otel")
    if "otel" in args.suite and not args.agent:
        parser.error("运行 OTel 对照需要 --agent")
    return args


def summarize_pairs(pairs, thresholds):
    comparison = paired_report(pairs, thresholds)
    summaries = {}
    for suite, rounds in pairs.items():
        summaries[suite] = {}
        for index, role in enumerate(("a", "b")):
            summaries[suite][role] = {}
            for key, worst in (("redemption_p99_ms", max), ("terminal_p99_ms", max),
                               ("actual_grants_per_second", min), ("redemption_success_rate", min),
                               ("java_cpu_percent_single_core", max), ("mysql_cpu_percent_single_core", max)):
                values = [round_[index][key] for round_ in rounds if round_[index][key] is not None]
                summaries[suite][role][key] = {"n": len(values), "median": statistics.median(values) if values else None,
                                                 "worst": worst(values) if values else None}
    return {"comparisons": comparison, "groups": summaries}


def main():
    args = arguments()
    args.out.mkdir(parents=True, exist_ok=False)
    write_json(args.out / "environment.json", {
        "arguments": {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()},
        "commit": command("git", "rev-parse", "HEAD").stdout.strip(),
        "worktree_dirty": bool(command("git", "status", "--porcelain").stdout),
        "jar_sha256": hashlib.file_digest(args.jar.open("rb"), "sha256").hexdigest(),
        "agent_sha256": hashlib.file_digest(args.agent.open("rb"), "sha256").hexdigest() if args.agent else None,
        "platform": platform.platform(), "machine": command("lscpu").stdout,
        "java": command("java", "-version").stderr,
        "docker": command("docker", "version", "--format", "{{.Server.Version}}").stdout.strip(),
    })
    with Services(args.out) as db:
        images = {name: db.docker("image", "inspect", "-f", "{{.Id}} {{json .RepoDigests}}", name).stdout.strip()
                  for name in (MYSQL, REDIS, MQ)}
        write_json(args.out / "images.json", images)
        redeem = run_round(db, args, "baseline-redemption", kind="redeem")
        grant = run_round(db, args, "baseline-grant", kind="claim")
        thresholds = {"defined_at": iso(), "redemption_success_min": 0.99,
                      "redemption_p99_ms_max": max(50, 2 * (redeem["redemption_p99_ms"] or 0)),
                      "grant_rate_min": min(grant["actual_grants_per_second"], args.claim_rate) * 0.7,
                      "audit_grant_drop_pct_max": 10, "audit_redemption_p99_increase_pct_max": 25,
                      "audit_detection_seconds_max": 3}
        write_json(args.out / "thresholds.json", thresholds)
        if any(baseline["business_violations"] or baseline["shed"] or not baseline["drained"]
               for baseline in (redeem, grant)):
            raise RuntimeError("基线存在业务违规、漏发或未排清，请先核查基础回执与末态")
        groups = {
            "admission": (("fixed", {}), ("aimd", {"adaptive": True})),
            "audit": (("off", {}), ("on", {"auditing": True})),
            "otel": (("off", {}), ("on", {"tracing": True})),
            "isolation": (("shared", {"shared": True}), ("dedicated", {})),
            "buckets": (("one", {"buckets": 1}), ("multi", {"buckets": args.buckets})),
        }
        pairs = {}
        for suite in args.suite:
            if suite not in groups:
                continue
            pairs[suite] = []
            for repeat in range(1, args.repeat + 1):
                first, second = groups[suite] if repeat % 2 else tuple(reversed(groups[suite]))
                measures = {}
                for name, flags in (first, second):
                    measures[name] = run_round(db, args, f"{suite}-{name}-{repeat}", suite=suite, **flags)
                left, right = groups[suite]
                pairs[suite].append((measures[left[0]], measures[right[0]]))
                write_json(args.out / "comparison.json", paired_report(pairs, thresholds))
        if "audit" in args.suite:
            audit_trial(db, args)
        if "restart" in args.suite:
            recoveries = [restart_trial(db, args, tracing=False)]
            if args.agent:
                recoveries.append(restart_trial(db, args, tracing=True))
            mixed = restart_trial(db, args, tracing=False, mixed=True)
            if (any(result["remaining"] or result["receipt_errors"] for result in [*recoveries, mixed])
                    or mixed["global_pending_recovered_s"] is None or not mixed["new_accepted_between_original_terminals"]
                    or not mixed["redemption_success"] or not mixed["redemption_calls_between_original_terminals"]):
                raise RuntimeError("重启试验未观察到完整的原批终态与混合负载恢复证据")
        write_json(args.out / "summary.json", {**summarize_pairs(pairs, thresholds),
                                                "baseline": [redeem, grant], "thresholds": thresholds})


if __name__ == "__main__":
    main()
