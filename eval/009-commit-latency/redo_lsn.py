"""在已有提交诊断连接的采集间隙，保留 redo 水位和活跃文件边界。"""

import json
from pathlib import Path
import time

NS = 10**9
DEFAULT_START_S, WINDOW_S = 115, 30
TARGET_NS, HISTORY_NS = NS // 2, 5 * NS
COUNTERS = (
    'innodb_redo_log_current_lsn', 'innodb_redo_log_checkpoint_lsn',
    'innodb_redo_log_logical_size', 'innodb_redo_log_capacity_resized',
    'innodb_redo_log_resize_status',
)
STATUS_SQL = """
SELECT JSON_OBJECT('name',LOWER(VARIABLE_NAME),'value',VARIABLE_VALUE)
FROM performance_schema.global_status WHERE VARIABLE_NAME IN
(""" + ",".join("'" + name + "'" for name in COUNTERS) + ");"
FILES_SQL = """
SELECT JSON_OBJECT('file_id',FILE_ID,'path',FILE_NAME,'start_lsn',START_LSN,'end_lsn',END_LSN)
FROM performance_schema.innodb_redo_log_files ORDER BY FILE_ID;
"""


def clock():
    wall = time.time_ns()
    mono = time.monotonic_ns()
    return {'wall_before_ns': wall, 'mono_ns': mono, 'wall_after_ns': time.time_ns()}


def status_values(rows):
    result = {}
    for row in rows:
        name, value = row['name'], row['value']
        if name not in COUNTERS or name in result or value is None:
            raise ValueError('redo 状态名重复、未知或为空')
        result[name] = str(value) if name.endswith('resize_status') else int(value)
        if not name.endswith('resize_status') and result[name] < 0:
            raise ValueError('redo 状态值为负')
    if set(result) != set(COUNTERS) or not result['innodb_redo_log_resize_status']:
        raise ValueError('redo 状态项缺失')
    return result


def file_ranges(rows):
    seen = set()
    for row in rows:
        file_id = row['file_id']
        if (type(file_id) is not int or file_id in seen or not isinstance(row['path'], str)
                or Path(row['path']).name != f'#ib_redo{file_id}'
                or type(row['start_lsn']) is not int or type(row['end_lsn']) is not int
                or not 0 <= row['start_lsn'] < row['end_lsn']):
            raise ValueError('活跃 redo 文件身份或 LSN 范围无效')
        seen.add(file_id)
    if not rows:
        raise ValueError('未读到活跃 redo 文件')
    return rows


def query(client, sql, parse):
    before = clock()
    error = None
    try:
        rows = client.query(sql)
    except (OSError, RuntimeError) as exc:
        error = str(exc)
    after = clock()
    result = {'started_ns': before['wall_before_ns'], 'finished_ns': after['wall_after_ns'],
              'start_clock': before, 'end_clock': after}
    if error is not None:
        return {**result, 'connection_error': error}
    try:
        result['data'] = parse([json.loads(row) for row in rows])
    except (KeyError, TypeError, ValueError) as error:
        result['error'] = str(error)
    return result


class RedoLsnObserver:
    def __init__(self, work, warmup_seconds, window_start_s=DEFAULT_START_S):
        self.work = work
        self.path = work / 'mysql-redo-lsn.jsonl'
        self.warmup = warmup_seconds
        self.from_s = window_start_s
        self.to_s = window_start_s + WINDOW_S
        self.anchor = None
        self.next_history = 0
        self.next_target = 0
        self.samples = 0

    def write(self, row, mode='a'):
        with self.path.open(mode) as f:
            f.write(json.dumps(row, separators=(',', ':')) + '\n')

    def start(self, client, metadata):
        """调用者取得基线后才开放发压。归档再用独立稳态锚点核对顺序。"""
        self.write({'type': 'setup', 'run': self.work.parent.parent.name, 'round': self.work.name,
                    'instance': metadata['instance'], 'version': metadata['version'], 'session': metadata['session'],
                    'warmup_seconds': self.warmup, 'from_s': self.from_s, 'to_s': self.to_s,
                    'target_interval_ns': TARGET_NS, 'history_interval_ns': HISTORY_NS}, 'x')
        self.sample(client, 'before_load', time.time_ns())
        self.next_history = time.time_ns() + HISTORY_NS

    def sample(self, client, phase, scheduled):
        row = {'type': 'sample', 'phase': phase, 'scheduled_ns': scheduled}
        try:
            for key, sql, parser in (('status', STATUS_SQL, status_values), ('files', FILES_SQL, file_ranges)):
                row[key] = query(client, sql, parser)
                if 'connection_error' in row[key]:
                    raise RuntimeError(row[key]['connection_error'])
        finally:
            self.write(row)
            self.samples += 1

    def read_anchor(self):
        if self.anchor is None:
            try:
                self.anchor = json.loads((self.work / 'pool-lease-clock.json').read_bytes())['steadyStartNs']
            except (FileNotFoundError, json.JSONDecodeError):
                return
            self.next_target = self.anchor + self.from_s * NS
            self.write({'type': 'anchor', 'steady_start_ns': self.anchor})

    def wait_for_history(self, client, stop, seconds):
        """按原历史采集的等待期限取样。长查询留下真实空档，跳过错过的节拍。"""
        deadline = time.monotonic_ns() + round(seconds * NS)
        while not stop.is_set():
            remaining = deadline - time.monotonic_ns()
            if remaining <= 0:
                return False
            self.read_anchor()
            now = time.time_ns()
            phase, due = 'before_target', self.next_history
            if self.anchor is not None:
                start, end = self.anchor + self.from_s * NS, self.anchor + self.to_s * NS
                if now >= end:
                    return stop.wait(remaining / NS)
                if now >= start:
                    phase, due = 'target', self.next_target
                elif due >= start:
                    phase, due = 'target', start
            if now < due:
                if stop.wait(min(remaining, due - now) / NS):
                    return True
                continue
            if phase == 'target' and due >= end:
                return stop.wait(remaining / NS)
            self.sample(client, phase, due)
            now = time.time_ns()
            if phase == 'target':
                self.next_target = due + (max(0, now - due) // TARGET_NS + 1) * TARGET_NS
            else:
                self.next_history = now + HISTORY_NS
        return True

    def finish(self):
        self.write({'type': 'complete', 'samples': self.samples, 'finished_ns': time.time_ns()})


def review(work, run, round_name, steady_start_ns):
    """独立检查基线、导出值和查询边界。各指标异步导出，不合成精确最低消费 LSN。"""
    result = {'decision': 'incomplete', 'baseline_before_warmup': False, 'target_samples': 0}
    try:
        with (work / 'mysql-redo-lsn.jsonl').open() as stream:
            rows = [json.loads(line) for line in stream]
        plan = json.loads((work.parent.parent / 'input-plan.json').read_bytes())
        observation = plan['observation']
        if observation.get('redo_lsn') is not True or observation.get('group_commit_chain') is not True:
            raise ValueError('冻结配置未启用 redo 观测与组提交诊断')
        from_s = observation.get('group_commit_window_start_s', DEFAULT_START_S)
        to_s = from_s + WINDOW_S
        setup = rows[0]
        complete = rows[-1]
        anchor, = [r['steady_start_ns'] for r in rows if r['type'] == 'anchor']
        if (setup['type'], setup['run'], setup['round'], setup['version'], anchor) != (
                'setup', run, round_name, '8.0.46', steady_start_ns):
            raise ValueError('redo 观测身份、版本或稳态时钟不匹配')
        with (work / 'mysql-commits.jsonl').open() as stream:
            commit = json.loads(stream.readline())
        metadata, = [r for r in commit['rows'] if r['type'] == 'metadata']
        if (commit['run'], commit['round'], metadata['instance'], metadata['session']) != (
                run, round_name, setup['instance'], setup['session']):
            raise ValueError('redo 观测与提交诊断连接身份不符')
        samples = [r for r in rows if r['type'] == 'sample']
        before, = [r for r in samples if r['phase'] == 'before_load']
        result['baseline_before_warmup'] = before['files']['finished_ns'] <= anchor - setup['warmup_seconds'] * NS
        if not result['baseline_before_warmup'] or samples[0] != before:
            raise ValueError('首份基线未在预热前完成')
        start, end = anchor + from_s * NS, anchor + to_s * NS
        if (setup['warmup_seconds'] != plan['measurement']['warmup_seconds'] or (setup['from_s'], setup['to_s'], setup['target_interval_ns'], setup['history_interval_ns'])
                != (from_s, to_s, TARGET_NS, HISTORY_NS) or complete['type'] != 'complete'
                or complete['samples'] != len(samples) or complete['finished_ns'] < end):
            raise ValueError('redo 固定窗口参数或结束回执不完整')
        target = []
        previous = 0
        for row in samples:
            status, files = row['status'], row['files']
            if row.get('error') or status.get('error') or files.get('error'):
                raise ValueError('状态查询或文件清单不完整')
            status_values([{'name': k, 'value': v} for k, v in status['data'].items()])
            file_ranges(files['data'])
            for item in (status, files):
                a, b = item['start_clock'], item['end_clock']
                if not (previous <= item['started_ns'] == a['wall_before_ns'] <= a['wall_after_ns']
                        <= b['wall_before_ns'] <= b['wall_after_ns'] == item['finished_ns']
                        and a['mono_ns'] <= b['mono_ns']):
                    raise ValueError('redo 查询括界或时钟顺序错误')
                previous = item['finished_ns']
            if row['phase'] == 'target':
                if not start <= row['scheduled_ns'] <= status['started_ns'] < end:
                    raise ValueError('redo 目标查询不在固定窗口')
                target.append(row)
        if not target:
            raise ValueError('固定窗口没有 redo 样本')
        starts = [r['status']['started_ns'] for r in target]
        result.update(decision='complete', window_steady_s=[from_s, to_s], target_samples=len(target),
                      max_start_gap_ms=max(b-a for a,b in zip([start]+starts,starts+[end]))/1e6,
                      max_query_ms={k:max(r[k]['finished_ns']-r[k]['started_ns'] for r in target)/1e6
                                    for k in ('status','files')},
                      target_expected_slots=(end-start)//TARGET_NS,
                      target_empty_slots=len(set(range((end-start)//TARGET_NS))
                                             - {(t-start)//TARGET_NS for t in starts}),
                      first_target_lag_ms=(starts[0]-start)/1e6, last_target_to_end_ms=(end-starts[-1])/1e6,
                      before_target_samples=sum(r['phase']=='before_target' for r in samples))
    except (OSError, ValueError, TypeError, KeyError, IndexError) as error:
        result['reason'] = str(error)
    return result
