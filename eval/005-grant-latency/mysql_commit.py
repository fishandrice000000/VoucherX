"""采集隔离评测库的提交事件、时间校准和历史表覆盖范围。"""

import json
import os
import selectors
import subprocess
import time


INTERVAL_S = 1
QUERY_TIMEOUT_S = 4
WAIT_DETAIL_MIN_PS = 1_000_000_000
HISTORY = {
    "statements": "events_statements_history_long",
    "stages": "events_stages_history_long",
    "waits": "events_waits_history_long",
}
INSTRUMENTS = """
NAME = 'statement/sql/commit'
OR (NAME LIKE 'stage/sql/%' AND (LOWER(NAME) LIKE '%commit%' OR LOWER(NAME) LIKE '%sync%'))
OR NAME LIKE 'wait/io/file/sql/binlog%'
OR NAME = 'wait/io/file/innodb/innodb_log_file'
OR (NAME LIKE 'wait/synch/%' AND (LOWER(NAME) LIKE '%commit%' OR LOWER(NAME) LIKE '%binlog%'))
"""
SETUP = f"""
UPDATE performance_schema.setup_instruments SET ENABLED='YES', TIMED='YES'
WHERE {INSTRUMENTS} OR NAME = 'statement/sql/select';
UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME IN
    ('events_statements_current','events_statements_history_long',
     'events_stages_current','events_stages_history_long','events_waits_current','events_waits_history_long');
"""
METADATA = f"""
SELECT JSON_OBJECT('type','metadata','instance',@@server_uuid,'version',@@version,
  'session',CONNECTION_ID(),'thread',PS_CURRENT_THREAD_ID(),'performance_schema',@@performance_schema,
  'statements',@@performance_schema_events_statements_history_long_size,
  'stages',@@performance_schema_events_stages_history_long_size,
  'waits',@@performance_schema_events_waits_history_long_size,
  'log_bin',@@log_bin,'sync_binlog',@@sync_binlog,'flush_log_at_commit',@@innodb_flush_log_at_trx_commit);
SELECT JSON_OBJECT('type','instrument','name',NAME,'enabled',ENABLED,'timed',TIMED)
FROM performance_schema.setup_instruments WHERE {INSTRUMENTS};
SELECT JSON_OBJECT('type','consumer','name',NAME,'enabled',ENABLED)
FROM performance_schema.setup_consumers
WHERE NAME IN ('global_instrumentation','thread_instrumentation')
   OR NAME REGEXP '^events_(statements|stages|waits)_(current|history_long)$';
"""


class MysqlClient:
    """复用评测库客户端，用边界行识别每次查询结果。"""

    def __init__(self, services, errors):
        args, environment = services.mysql_command()
        self.process = subprocess.Popen(args, env=environment, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=errors)
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        self.buffer = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.selector.close()
        try:
            self.process.communicate(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate()

    def query(self, sql):
        marker = b"vx0053-query-end"
        self.process.stdin.write((sql + "\nSELECT 'vx0053-query-end';\n").encode())
        self.process.stdin.flush()
        deadline = time.monotonic() + QUERY_TIMEOUT_S
        rows = []
        while time.monotonic() < deadline:
            index = self.buffer.find(b"\n")
            if index >= 0:
                line = bytes(self.buffer[:index])
                del self.buffer[:index + 1]
                if line == marker:
                    return rows
                rows.append(line)
                continue
            if self.selector.select(max(0, deadline - time.monotonic())):
                chunk = os.read(self.process.stdout.fileno(), 65536)
                if not chunk:
                    raise RuntimeError("MySQL 采集客户端提前退出，请检查 mysql-commit-client.log")
                self.buffer.extend(chunk)
        raise TimeoutError("读取 MySQL 提交事件超时")


class MissingCalibration(RuntimeError):
    """查询成功，但相应事件已不在历史表或出现多条候选。"""


def calibrate(client, index, chain=None):
    """用同一请求括住语句时钟和可选的 WAIT 时钟。按会话和事件号确认唯一标记。"""
    token = f"vx0053-clock-{index}"
    select = "SELECT SLEEP(0.001), " if chain else "SELECT "
    start = time.time_ns()
    reply = client.query(f"{select}'{token}';")
    end = time.time_ns()
    expected = ("0\t" if chain else "") + token
    if reply != [expected.encode()]:
        raise RuntimeError("MySQL 时钟标记回执不匹配")
    extra = join = ""
    if chain:
        # 两类 Performance Schema 事件可以来自不同计时器。用事件号区间绑定父语句。
        extra = """,'wait',JSON_OBJECT('thread',w.THREAD_ID,'event',w.EVENT_ID,'name',w.EVENT_NAME,
            'start_ps',w.TIMER_START,'end_ps',w.TIMER_END)"""
        join = f"""JOIN performance_schema.events_waits_history_long w
            ON w.THREAD_ID=s.THREAD_ID AND w.EVENT_ID > s.EVENT_ID AND w.EVENT_ID <= s.END_EVENT_ID
            AND w.EVENT_NAME='{chain["WAIT_CLOCK"]}'"""
    matches = client.query(f"""
SELECT JSON_OBJECT('thread',s.THREAD_ID,'event',s.EVENT_ID,'start_ps',s.TIMER_START,'end_ps',s.TIMER_END{extra})
FROM performance_schema.events_statements_history_long s {join}
WHERE s.THREAD_ID=PS_CURRENT_THREAD_ID() AND s.SQL_TEXT=CONCAT('{select}',QUOTE('{token}'));
""")
    if len(matches) != 1:
        raise MissingCalibration("MySQL 时钟标记缺失或不唯一")
    event = json.loads(matches[0])
    if chain:
        wait = event["wait"]
        if not (wait["thread"] == event["thread"] and wait["event"] > event["event"]
                and wait["name"] == chain["WAIT_CLOCK"] and 0 < wait["start_ps"] < wait["end_ps"]):
            raise RuntimeError("MySQL WAIT 时钟标记身份或计时无效")
        wait.update(sent_ns=start, received_ns=end)
    return {**event, "sent_ns": start, "received_ns": end}



def capture_calibration(client, index, clock, write, retry):
    """在历史表覆盖不足时换一个标记。下一个批次仍从上次有效标记起算。"""
    for attempt in range(3 if retry else 1):
        token = f"{index}-retry-{attempt}" if attempt else index
        try:
            return calibrate(client, token, clock)
        except MissingCalibration as error:
            if not retry or attempt == 2:
                raise
            write(dict(type="calibration_retry", index=index, attempt=attempt+1, message=str(error)))

def grant_statements(previous, current):
    """只导出目标语句的类别与计时，原始 SQL 和绑定值留在临时库。"""
    return f"""
SELECT JSON_OBJECT('type','event','kind','grant_sql','thread',e.THREAD_ID,'event',e.EVENT_ID,
  'session',t.PROCESSLIST_ID,'os_tid',t.THREAD_OS_ID,'start_ps',e.TIMER_START,'end_ps',e.TIMER_END,'op',
  CASE
    WHEN e.EVENT_NAME='statement/sql/insert' AND e.SQL_TEXT LIKE '%INTO user_coupon%' THEN 'insert_coupon'
    WHEN e.EVENT_NAME='statement/sql/update' AND e.SQL_TEXT LIKE '%UPDATE claim_request%'
      AND e.SQL_TEXT LIKE '%SUCCEEDED%' THEN 'complete_claim'
    WHEN e.EVENT_NAME='statement/sql/select' AND e.SQL_TEXT LIKE '%@@%transaction_read_only%' THEN 'read_only'
    WHEN e.EVENT_NAME='statement/sql/select' AND e.SQL_TEXT LIKE '%FROM claim_request%'
      AND e.SQL_TEXT NOT LIKE '%FOR UPDATE%' THEN 'read_claim'
    WHEN e.EVENT_NAME='statement/sql/select' AND e.SQL_TEXT LIKE '%FROM coupon_activity%' THEN 'read_activity'
  END) AS payload
FROM performance_schema.events_statements_history_long e
JOIN performance_schema.threads t ON t.THREAD_ID=e.THREAD_ID
WHERE t.PROCESSLIST_USER='voucherx' AND e.TIMER_END > {previous} AND e.TIMER_END <= {current}
  AND e.EVENT_NAME IN ('statement/sql/select','statement/sql/insert','statement/sql/update')
HAVING JSON_TYPE(JSON_EXTRACT(payload,'$.op'))='STRING';
"""


def claim_insert_statements(previous, current):
    """保留本批受理表 INSERT 的事件号、计时和物理会话，省去绑定值。"""
    return f"""
SELECT JSON_OBJECT('type','event','kind','claim_insert','thread',e.THREAD_ID,'event',e.EVENT_ID,
  'last_event',e.END_EVENT_ID,'session',t.PROCESSLIST_ID,'os_tid',t.THREAD_OS_ID,
  'start_ps',e.TIMER_START,'end_ps',e.TIMER_END,'parent_type',e.NESTING_EVENT_TYPE,
  'parent_event',e.NESTING_EVENT_ID,'errors',e.ERRORS,'affected',e.ROWS_AFFECTED)
FROM performance_schema.events_statements_history_long e
JOIN performance_schema.threads t USING (THREAD_ID)
WHERE t.PROCESSLIST_USER='voucherx' AND e.EVENT_NAME='statement/sql/insert'
  AND e.CURRENT_SCHEMA='voucherx' AND e.SQL_TEXT LIKE '%INTO claim_request%'
  AND e.SQL_TEXT LIKE '%accepted_at%'
  AND e.TIMER_END > {previous} AND e.TIMER_END <= {current};
"""


def event_query(previous, current, grant_sql=False, chain=None, wait_bounds=None, claim_inserts=False):
    """在相邻时间标记间读取事件，保留历史表起点以识别覆盖。"""
    selections = [grant_statements(previous, current)] if grant_sql else []
    if claim_inserts:
        selections.append(claim_insert_statements(previous, current))
    if (chain or wait_bounds is not None) and (wait_bounds is None or not 0 < wait_bounds[0] < wait_bounds[1]):
        raise ValueError("增强采集需要连续的 WAIT 自身时钟水位")
    for kind, table in HISTORY.items():
        lo, hi = wait_bounds if wait_bounds is not None and kind == "waits" else (previous, current)
        filters = {
            "statements": "e.EVENT_NAME='statement/sql/commit'",
            "stages": "LOWER(e.EVENT_NAME) REGEXP 'commit|sync'",
            "waits": f"""e.TIMER_WAIT >= {WAIT_DETAIL_MIN_PS} AND (e.EVENT_NAME LIKE 'wait/io/file/sql/binlog%'
                OR e.EVENT_NAME='wait/io/file/innodb/innodb_log_file'
                OR (e.EVENT_NAME LIKE 'wait/synch/%' AND LOWER(e.EVENT_NAME) REGEXP 'commit|binlog'))""",
        }
        # 有历史但连接已关闭时仍保留线程号，由已归档映射补齐会话。
        operation = "e.OPERATION" if kind == "waits" else "NULL"
        extra = ""
        if chain:
            extra = ",'os_tid',t.THREAD_OS_ID"
            if kind == "waits":
                filters["waits"] = (f"({filters['waits']} OR "
                                    f"(e.TIMER_WAIT >= {WAIT_DETAIL_MIN_PS} AND {chain['EXACT_WAITS']}))")
                extra += ",'object_instance',e.OBJECT_INSTANCE_BEGIN,'object_name',e.OBJECT_NAME"
        if claim_inserts and kind in ("stages", "waits"):
            # INSERT 的库内慢段可能落在与 COMMIT 无关的等待。只扩展三峰前台长事件。
            filters[kind] = f"({filters[kind]} OR (t.PROCESSLIST_USER='voucherx' AND e.TIMER_WAIT >= {WAIT_DETAIL_MIN_PS}))"
        selections.append(f"""
SELECT JSON_OBJECT('type','event','kind','{kind}','thread',e.THREAD_ID,'event',e.EVENT_ID,
  'name',e.EVENT_NAME,'session',t.PROCESSLIST_ID,'thread_name',t.NAME,'parent_type',e.NESTING_EVENT_TYPE,
  'parent_event',e.NESTING_EVENT_ID,'start_ps',e.TIMER_START,'end_ps',e.TIMER_END,'operation',{operation}{extra})
FROM performance_schema.{table} e LEFT JOIN performance_schema.threads t USING (THREAD_ID)
WHERE e.TIMER_END > {lo} AND e.TIMER_END <= {hi} AND ({filters[kind]})
  AND (t.PROCESSLIST_USER='voucherx' OR t.PROCESSLIST_USER IS NULL);
SELECT JSON_OBJECT('type','coverage','kind','{kind}','oldest_ps',MIN(TIMER_END),'rows',COUNT(*))
FROM performance_schema.{table};
""")
    return "\n".join(selections)


def collect(app, stop, ready):
    """在真实负载开始前就绪，在停止后再取一次最终读数。"""
    try:
        with (app.work / "mysql-commit-client.log").open("wb") as errors, \
                (app.work / "mysql-commits.jsonl").open("w", buffering=1) as output, \
                MysqlClient(app.services, errors) as client:
            def write(row):
                output.write(json.dumps(row, separators=(",", ":")) + "\n")

            chain = getattr(app, "group_commit_chain", None)
            wait_clock = getattr(app, "commit_wait_clock", None)
            clock = chain or ({"WAIT_CLOCK": wait_clock} if wait_clock else None)
            chain_rows = []
            if chain:
                # 在公共探针动态开启计时项前核对 mysqld 启动阶段注册的锁实例。
                chain_rows = [json.loads(line) for line in client.query(chain["SETUP_SQL"])]
                chain["validate_setup"](chain_rows)
            setup = SETUP
            insert_window = getattr(app, "claim_insert_window", None)
            if insert_window:
                setup += "UPDATE performance_schema.setup_instruments SET ENABLED='YES', TIMED='YES' WHERE NAME='statement/sql/insert';"
            if app.sql_probe:
                setup += """UPDATE performance_schema.setup_instruments SET ENABLED='YES', TIMED='YES'
                            WHERE NAME IN ('statement/sql/select','statement/sql/insert','statement/sql/update');"""
            if client.query(setup):
                raise RuntimeError("MySQL 提交采集初始化返回了意外数据")
            metadata_sql = METADATA
            if insert_window:
                metadata_sql += """SELECT JSON_OBJECT('type','claim_insert_instrument','enabled',ENABLED,'timed',TIMED)
                                   FROM performance_schema.setup_instruments WHERE NAME='statement/sql/insert';"""
            if app.sql_probe:
                metadata_sql += """SELECT JSON_OBJECT('type','target_instrument','name',NAME,
                    'enabled',ENABLED,'timed',TIMED) FROM performance_schema.setup_instruments
                    WHERE NAME IN ('statement/sql/select','statement/sql/insert','statement/sql/update');"""
            rows = [json.loads(line) for line in client.query(metadata_sql)]
            if insert_window and not any(r["type"] == "claim_insert_instrument" and r["enabled"] == r["timed"] == "YES" for r in rows):
                raise RuntimeError("受理表 INSERT 未启用服务端计时")
            if app.sql_probe and {r["name"] for r in rows if r["type"] == "target_instrument"
                                  and r["enabled"] == r["timed"] == "YES"} != {
                                      "statement/sql/select", "statement/sql/insert", "statement/sql/update"}:
                raise RuntimeError("发券语句未启用服务端计时")
            metadata = rows[0]
            consumers = [row for row in rows if row["type"] == "consumer"]
            if (not metadata["performance_schema"] or any(metadata[key] <= 0 for key in HISTORY)
                    or len(consumers) != 8 or any(row["enabled"] != "YES" for row in consumers)
                    or not any(row.get("name") == "statement/sql/commit" and row["timed"] == "YES"
                               and row["enabled"] == "YES" for row in rows)):
                raise RuntimeError("MySQL 提交事件历史或计时未启用")
            write({"type": "setup", "grant_sql": app.sql_probe, "run": app.work.parent.parent.name,
                   "round": app.work.name, "rows": rows + chain_rows, "interval_s": INTERVAL_S,
                   **({"group_commit_chain": True} if chain else {}),
                   **({"wait_clock": "sleep_condition"} if clock else {}),
                   "wait_detail_min_ps": WAIT_DETAIL_MIN_PS})
            previous = capture_calibration(client, 0, clock, write, bool(insert_window))
            write({"type": "calibration", **previous})
            redo_lsn = getattr(app, "redo_lsn", None)
            if redo_lsn:
                redo_lsn.start(client, metadata)
            ready.set()
            index = 0
            done = False
            while not done:
                done = (redo_lsn.wait_for_history(client, stop, INTERVAL_S) if redo_lsn else stop.wait(INTERVAL_S))
                index += 1
                started = time.time_ns()
                current = capture_calibration(client, index, clock, write, bool(insert_window))
                if current["end_ps"] <= previous["end_ps"]:
                    raise RuntimeError("MySQL 事件计时未向前推进")
                write({"type": "calibration", **current})
                wait_bounds = (previous["wait"]["end_ps"], current["wait"]["end_ps"]) if clock else None
                include_inserts = bool(insert_window and insert_window(previous["sent_ns"], current["received_ns"]))
                sql = event_query(previous["end_ps"], current["end_ps"], app.sql_probe, chain, wait_bounds, include_inserts)
                batch = [json.loads(line) for line in client.query(sql)]
                write({"type": "batch", "from_ps": previous["end_ps"], "to_ps": current["end_ps"],
                       **({"wait_from_ps": wait_bounds[0], "wait_to_ps": wait_bounds[1]} if clock else {}),
                       **({"claim_inserts": include_inserts} if insert_window else {}),
                       "started_ns": started, "finished_ns": time.time_ns(), "rows": batch})
                previous = current
            if redo_lsn:
                redo_lsn.finish()
            write({"type": "complete"})
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        with (app.work / "mysql-commits.jsonl").open("a") as output:
            output.write(json.dumps({"type": "error", "message": str(error)}) + "\n")
    finally:
        ready.set()
