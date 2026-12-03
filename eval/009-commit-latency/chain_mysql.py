"""009-2 的 MySQL 组提交实例、全程等待和稳态短窗采集。"""

import json
import time

FROM_S, TO_S, INTERVAL_MS = 115, 145, 25
MUTEX = tuple("wait/synch/mutex/sql/MYSQL_BIN_LOG::" + name for name in (
    "LOCK_log", "LOCK_sync", "LOCK_commit", "LOCK_after_commit", "LOCK_done",
    "LOCK_flush_queue", "LOCK_sync_queue", "LOCK_commit_queue", "LOCK_after_commit_queue",
    "LOCK_wait_for_group_turn",
))
COND = tuple("wait/synch/cond/sql/MYSQL_BIN_LOG::" + name for name in (
    "COND_done", "COND_flush_queue", "COND_wait_for_group_turn",
))
WAIT_CLOCK = "wait/synch/cond/sql/Item_func_sleep::cond"
FILES = ("wait/io/file/sql/binlog", "wait/io/file/innodb/innodb_log_file")


def in_list(names):
    return "(" + ",".join("'" + name + "'" for name in names) + ")"


def startup_args():
    """在 mysqld 初始化组提交实例前打开这些专用 mutex 与 cond 的计时。"""
    return tuple(f"--performance-schema-instrument={name}=ON" for name in (*MUTEX, *COND, WAIT_CLOCK))


SETUP_SQL = f"""
SELECT JSON_OBJECT('type','chain_settings','binlog_order_commits',@@binlog_order_commits,
  'binlog_group_commit_sync_delay',@@binlog_group_commit_sync_delay,
  'binlog_group_commit_sync_no_delay_count',@@binlog_group_commit_sync_no_delay_count);
SELECT JSON_OBJECT('type','redo_setting','name',VARIABLE_NAME,'value',VARIABLE_VALUE)
FROM performance_schema.global_variables WHERE VARIABLE_NAME IN
  ('innodb_redo_log_capacity','innodb_flush_log_at_trx_commit','innodb_fsync_threshold',
   'innodb_flush_method','innodb_log_write_ahead_size','innodb_page_size','sync_binlog');
SELECT JSON_OBJECT('type','chain_instrument','name',NAME,'enabled',ENABLED,'timed',TIMED)
FROM performance_schema.setup_instruments WHERE NAME IN {in_list(MUTEX + COND)};
SELECT JSON_OBJECT('type','wait_clock_instrument','name',NAME,'enabled',ENABLED,'timed',TIMED)
FROM performance_schema.setup_instruments WHERE NAME='{WAIT_CLOCK}';
SELECT JSON_OBJECT('type','chain_instance','name',NAME,'object_instance',OBJECT_INSTANCE_BEGIN,
  'owner_thread',LOCKED_BY_THREAD_ID) FROM performance_schema.mutex_instances WHERE NAME IN {in_list(MUTEX)};
SELECT JSON_OBJECT('type','chain_instance','name',NAME,'object_instance',OBJECT_INSTANCE_BEGIN,
  'owner_thread',NULL) FROM performance_schema.cond_instances WHERE NAME IN {in_list(COND)};
SELECT JSON_OBJECT('type','chain_file','name',EVENT_NAME,'file',FILE_NAME,'open_count',OPEN_COUNT)
FROM performance_schema.file_instances WHERE EVENT_NAME IN {in_list(FILES)} AND OPEN_COUNT > 0;
"""


def validate_setup(rows):
    timed = {r["name"] for r in rows if r["type"] == "chain_instrument" and r["enabled"] == r["timed"] == "YES"}
    live = {r["name"] for r in rows if r["type"] == "chain_instance" and r["object_instance"]}
    missing_timers = sorted(set(MUTEX + COND) - timed)
    missing_instances = sorted(set(MUTEX + COND) - live)
    if missing_timers or missing_instances:
        raise ValueError(f"MySQL 组提交启动核验失败，缺少计时项 {missing_timers}，缺少实例 {missing_instances}")


# cond/mutex 允许 wait、lock、try_lock 等操作，不依赖 INDEX_NAME 或文件操作。
EXACT_WAITS = f"e.EVENT_NAME IN {in_list(MUTEX + COND)}"
CURRENT_SQL = f"""
SELECT JSON_OBJECT('type','wait','thread',e.THREAD_ID,'session',t.PROCESSLIST_ID,'os_tid',t.THREAD_OS_ID,
  'thread_name',t.NAME,'event',e.EVENT_ID,'name',e.EVENT_NAME,'operation',e.OPERATION,
  'object_instance',e.OBJECT_INSTANCE_BEGIN,'object_name',e.OBJECT_NAME,'start_ps',e.TIMER_START,
  'parent_type',e.NESTING_EVENT_TYPE,'parent_event',e.NESTING_EVENT_ID)
FROM performance_schema.events_waits_current e JOIN performance_schema.threads t USING(THREAD_ID)
WHERE e.END_EVENT_ID IS NULL AND ({EXACT_WAITS} OR e.EVENT_NAME IN {in_list(FILES)})
  AND (t.PROCESSLIST_USER='voucherx' OR t.TYPE='BACKGROUND')
UNION ALL
SELECT JSON_OBJECT('type','mutex','name',m.NAME,'object_instance',m.OBJECT_INSTANCE_BEGIN,
  'owner_thread',m.LOCKED_BY_THREAD_ID,'owner_os_tid',t.THREAD_OS_ID)
FROM performance_schema.mutex_instances m LEFT JOIN performance_schema.threads t ON t.THREAD_ID=m.LOCKED_BY_THREAD_ID
WHERE m.NAME IN {in_list(MUTEX)} AND m.LOCKED_BY_THREAD_ID IS NOT NULL
UNION ALL
SELECT JSON_OBJECT('type','thread','thread',s.THREAD_ID,'session',t.PROCESSLIST_ID,'os_tid',t.THREAD_OS_ID,
  'statement_event',s.EVENT_ID,'stage_event',g.EVENT_ID,'stage_name',g.EVENT_NAME,'start_ps',s.TIMER_START)
FROM performance_schema.events_statements_current s JOIN performance_schema.threads t USING(THREAD_ID)
LEFT JOIN performance_schema.events_stages_current g
  ON g.THREAD_ID=s.THREAD_ID AND g.NESTING_EVENT_TYPE='STATEMENT' AND g.NESTING_EVENT_ID=s.EVENT_ID
  AND g.END_EVENT_ID IS NULL
WHERE s.EVENT_NAME='statement/sql/commit' AND s.END_EVENT_ID IS NULL AND t.PROCESSLIST_USER='voucherx';
"""


def write(stream, row):
    stream.write(json.dumps(row, separators=(",", ":")) + "\n")


def steady_anchor(app, stop):
    clock = app.work / "pool-lease-clock.json"
    while not stop.is_set():
        if clock.is_file():
            try:
                return json.loads(clock.read_bytes())["steadyStartNs"]
            except json.JSONDecodeError:
                pass  # 时钟回执正在写入，下次轮询重新读取。
        stop.wait(.05)
    raise RuntimeError("组提交短窗开始前未读到连接探针稳态起点")


def collect_current(app, stop, client_factory, *, folder=None, window=None):
    """独立连接只在目标前后采活动事件。保留每次查询边界与实际采样空档。"""
    folder = folder or app.work
    path = folder / "mysql-chain-current.jsonl"
    with path.open("w", buffering=1) as stream:
        try:
            anchor = steady_anchor(app, stop)
            from_s = getattr(app, "group_commit_window_start_s", FROM_S)
            to_s = from_s + (TO_S - FROM_S)
            if window is not None:
                from_s, to_s = window
            start = anchor + from_s * 10**9
            end = anchor + to_s * 10**9
            with (folder / "mysql-chain-current-client.log").open("wb") as errors, client_factory(app.services, errors) as client:
                identity = client.query("SELECT @@server_uuid;")
                if len(identity) != 1:
                    raise ValueError("组提交短窗无法识别 MySQL 实例")
                write(stream, {"type": "setup", "run": app.work.parent.parent.name, "round": app.work.name,
                               "instance": identity[0].decode(), "steady_start_ns": anchor, "from_s": from_s,
                               "to_s": to_s, "interval_ms": INTERVAL_MS, "active_only": True})
                if stop.wait(max(0, (start - time.time_ns()) / 1e9)):
                    raise RuntimeError("试次在组提交短窗前退出")
                samples = 0
                while time.time_ns() < end and not stop.is_set():
                    began = time.time_ns()
                    rows = [json.loads(line) for line in client.query(CURRENT_SQL)]
                    finished = time.time_ns()
                    write(stream, {"type": "sample", "started_ns": began, "finished_ns": finished, "rows": rows})
                    samples += 1
                    delay = min(end, began + INTERVAL_MS * 10**6) - finished
                    stop.wait(max(0, delay / 1e9))
                if not samples or time.time_ns() < end:
                    raise RuntimeError("组提交短窗采集提前退出")
                write(stream, {"type": "complete", "samples": samples})
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
            write(stream, {"type": "error", "message": str(error)})
