"""在严格配对的 JDBC → COMMIT 上复核 009-2 的等待、资源操作和调度记录。"""

from collections import defaultdict
from itertools import combinations
import json
from pathlib import Path

from chain_mysql import validate_setup
from diagnosis import PAIR

MS = 1_000_000


def json_rows(path):
    with path.open() as stream:
        for line in stream:
            yield json.loads(line)


def overlap(a, b):
    return max(0, min(a[1], b[1]) - max(a[0], b[0]))


def read_history(work, start, end, parent_events):
    """旧数据按父事件保留目标 wait；绝对时间定位只接受 WAIT 自己的标记。"""
    setup = {}
    markers, ends = [], []
    waits = {}
    for row in json_rows(work / 'mysql-commits.jsonl'):
        if row['type'] == 'setup':
            setup = row
        if row['type'] == 'calibration' and setup.get('wait_clock') == 'sleep_condition':
            marker = row['wait']
            if ends and marker['end_ps'] <= ends[-1]:
                raise ValueError('WAIT 时间标记没有向前推进')
            markers.append(marker)
            ends.append(marker['end_ps'])
        if row['type'] != 'batch':
            continue
        marked = setup.get('wait_clock') == 'sleep_condition'
        if marked and [row['wait_from_ps'], row['wait_to_ps']] != ends[-2:]:
            raise ValueError('WAIT history 缺少同层的相邻批次边界')
        near = marked and markers[-2]['sent_ns'] <= end and markers[-1]['received_ns'] >= start
        for item in row['rows']:
            if item['type'] != 'event' or item['kind'] != 'waits':
                continue
            if not item.get('os_tid') or not item.get('object_instance'):
                continue
            parent = (item['thread'], item['parent_type'], item['parent_event'])
            target_parent = parent in parent_events
            if not target_parent and not near:
                continue
            if marked:
                if not row['wait_from_ps'] < item['end_ps'] <= row['wait_to_ps']:
                    raise ValueError('历史等待结束时刻不在该 WAIT 批次内')
                began, finished = (PAIR['wait_epoch_bounds'](markers, ends, item[key]) for key in ('start_ps', 'end_ps'))
                if began and finished and all(0 <= r[1] - r[0] <= PAIR['MAX_OFFSET_WIDTH_NS'] for r in (began, finished)):
                    if target_parent or (began[0] <= end and finished[1] >= start):
                        waits[item['thread'], item['event']] = {**item, 'source':'history',
                                                               'start_bounds_ns': began, 'end_bounds_ns': finished}
                        continue
            if target_parent:
                waits[item['thread'], item['event']] = item
    return setup, waits


def read_current(work, window, instance, start, end):
    """保留查询往返区间；多个 current 观测只提供同一等待持续时长的下界。"""
    records = json_rows(work / 'mysql-chain-current.jsonl')
    setup = next(records, {})
    if (setup.get('type'), setup.get('run'), setup.get('round'), setup.get('steady_start_ns'),
            setup.get('instance'), setup.get('active_only')) != (
            'setup', window['run_id'], window['round'], window['probe_anchor_ns'], instance, True):
        raise ValueError('current 回执与目标试次或 MySQL 实例不符')
    if 'current_offsets_s' in window and [setup.get('from_s'), setup.get('to_s')] != window['current_offsets_s']:
        raise ValueError('current 采集窗口与目标峰不符')
    config = work / 'app-config.json'
    if config.is_file():
        from_s = json.loads(config.read_bytes()).get('observation', {}).get('group_commit_window_start_s', 115)
        if (setup.get('from_s'), setup.get('to_s')) != (from_s, from_s + 30):
            raise ValueError('current 采集窗口与本轮配置不符')
    snapshots = []
    last = setup
    count = 0
    previous = 0
    for last in records:
        if last['type'] != 'sample':
            continue
        count += 1
        if not previous <= last['started_ns'] <= last['finished_ns']:
            raise ValueError('current 查询时间边界不符')
        previous = last['finished_ns']
        if last['finished_ns'] >= start and last['started_ns'] <= end:
            snapshots.append(last)
    if last['type'] != 'complete' or not count or last.get('samples') != count:
        raise ValueError('current 回执缺少采集完成标记或采样数不符')
    return snapshots


def nested(row, sample):
    """接受直接挂到 COMMIT 或已配到同一 COMMIT 的 stage 的 wait。"""
    server = sample['server']
    if row['thread'] != server['thread'] or row.get('session') != sample['client']['session']:
        return False
    if row.get('parent_type') == 'STATEMENT':
        return row['parent_event'] == server['event']
    return row.get('parent_type') == 'STAGE' and any(
        s['kind'] == 'stages' and s['event'] == row['parent_event']
        and s['thread'] == server['thread'] and s['parent_type'] == 'STATEMENT'
        and s['parent_event'] == server['event'] for s in sample['nested'])


def target_waits(samples, history, snapshots):
    by_thread = defaultdict(list)
    for sample in samples:
        by_thread[sample['server']['thread']].append(sample)
    observations = defaultdict(list)
    stages = set()
    for snap in snapshots:
        for row in snap['rows']:
            if row['type'] == 'thread' and row.get('stage_event'):
                stages.add((row['thread'], row['session'], row['statement_event'], row['stage_event']))
            if row['type'] == 'wait' and row.get('object_instance') and row.get('os_tid'):
                key = (row['thread'], row['event'])
                observations[key].append((snap['started_ns'], snap['finished_ns'], row))
    found = []
    for key in sorted(history.keys() | observations.keys()):
        sightings = observations.get(key, [])
        row = history.get(key) or sightings[0][2]
        for sample in by_thread[row['thread']]:
            active_stage = (row['thread'], row['session'], sample['server']['event'], row['parent_event'])
            if row['session'] != sample['client']['session']:
                continue
            if not nested(row, sample) and not (row['parent_type'] == 'STAGE' and active_stage in stages):
                continue
            if any(any(view.get(k) != row.get(k) for k in (
                    'start_ps', 'name', 'session', 'parent_type', 'parent_event', 'object_instance', 'os_tid'))
                   for _, _, view in sightings):
                continue
            # WAIT 可以使用 CYCLE，STATEMENT/STAGE 可以使用 NANOSECOND。父子关系用事件号，
            # active-only 查询看到等待的确切瞬间在请求/回执之间，完全不需要跨类 TIMER_START。
            server_start = sample['server_start_epoch_bounds_ns']
            server_end = sample['server_end_epoch_bounds_ns']
            began = [server_start[0], server_end[1]]
            finished = [server_start[0], server_end[1]]
            calibrated = 'start_bounds_ns' in row and 'end_bounds_ns' in row
            if calibrated:
                began = [max(began[0], row['start_bounds_ns'][0]), min(began[1], row['start_bounds_ns'][1])]
                finished = [max(finished[0], row['end_bounds_ns'][0]), min(finished[1], row['end_bounds_ns'][1])]
            if sightings:
                began[1] = min(began[1], sightings[0][1])
                finished[0] = max(finished[0], sightings[-1][0])
            if began[0] > began[1] or finished[0] > finished[1] or began[0] > finished[1]:
                continue
            source = 'history+current' if key in history and sightings else ('history' if key in history else 'current')
            lower = max(0, finished[0] - began[1])
            result = {**row, 'start_bounds_ns': began, 'end_bounds_ns': finished, 'source': source,
                      'wait_clock_calibrated': calibrated, 'duration_bounds_ns': [lower, finished[1] - began[0]],
                      'observed_current_ns': [[a, b] for a, b, _ in sightings],
                      'statement_event': sample['server']['event'], 'jdbc_ns': sample['jdbc_ns'],
                      'session': sample['client']['session']}
            found.append(result)
    return found


def stable_span(wait):
    return [wait['start_bounds_ns'][1], wait['end_bounds_ns'][0]]


def file_operation(wait):
    return (wait['name'].startswith('wait/io/file/') and wait.get('object_name')
            and wait.get('operation') in {'sync', 'fsync', 'fdatasync', 'read', 'write', 'flush'})


def public_wait(wait):
    fields = ('session', 'thread', 'os_tid', 'statement_event', 'event', 'parent_event', 'parent_type',
              'name', 'operation', 'object_name', 'object_instance', 'source', 'start_ps', 'end_ps',
              'start_bounds_ns', 'end_bounds_ns', 'observed_current_ns', 'jdbc_ns', 'wait_clock_calibrated', 'duration_bounds_ns')
    return {key: wait[key] for key in fields if key in wait}


def clock_offset(meta):
    clocks = meta['clock']
    if len(clocks) < 2:
        raise ValueError('OS 时钟缺少两端校准')
    if any(c['wall_after_ns'] < c['wall_before_ns'] for c in clocks):
        raise ValueError('OS 时钟校准往返区间倒置')
    # 秒级采点的墙钟偏移可小幅变化。取覆盖所有实测括界的包络。
    low = min(c['wall_before_ns'] - c['mono_ns'] for c in clocks)
    high = max(c['wall_after_ns'] - c['mono_ns'] for c in clocks)
    if not 0 <= high - low <= 500_000:
        raise ValueError('OS 时钟偏移包络超过 500 微秒')
    return low, high


def os_evidence(work, window, start, end):
    from chain_os import trace_events

    meta = json.loads((work / 'mysql-chain-os.json').read_bytes())
    if meta.get('status') != 'complete':
        raise ValueError(f"OS 采集未完成：{meta.get('reason', meta.get('status'))}")
    if (meta['run'], meta['round'], meta['steady_start_ns']) != (
            window['run_id'], window['round'], window['probe_anchor_ns']):
        raise ValueError('OS 记录缺少完成回执或试次标识不符')
    offset = clock_offset(meta)
    info = {key: meta[key] for key in ('start_mono_ns', 'end_mono_ns', 'lost', 'clock')}
    info['offset_ns'] = offset
    if meta['lost']:
        raise ValueError(f"OS 轨迹丢失事件 {meta['lost']} 条")
    if not meta['clock'][0]['mono_ns'] <= meta['start_mono_ns'] < meta['end_mono_ns'] <= meta['clock'][-1]['mono_ns']:
        raise ValueError('OS 采集时间区间或校准覆盖不符')
    info['target_inside_capture'] = (meta['start_mono_ns'] + offset[1] <= start and end <= meta['end_mono_ns'] + offset[0])
    maps = [{r['host_tid']: r for r in meta[key]} for key in ('map_before', 'map_after')]
    tids = {host: row['container_tid'] for host, row in maps[0].items() if host in maps[1]
            and (row['container_tid'], row['start_ticks']) == (
                maps[1][host]['container_tid'], maps[1][host]['start_ticks'])}
    # ftrace 文本显示微秒；向两侧各扩一微秒。两端身份不同的线程不能连接。
    def stamp(ns):
        return [ns + offset[0] - 1000, ns + offset[1] + 1000]

    off_cpu = {}
    wakeups = defaultdict(list)
    syscalls = {}
    resources = []
    seen = defaultdict(int)
    for row in trace_events(work):
        point = stamp(row['ts_ns'])
        if info['target_inside_capture'] and point[0] > end + 20 * MS and seen['sched_waking'] and seen['sched_switch']:
            break
        name = row['event']
        seen[name] += 1
        if not info['target_inside_capture']:
            if seen['sched_waking'] and seen['sched_switch']:
                break
            continue
        tid = row['tid']
        if name == 'sched_switch':
            previous, nxt = row['prev_tid'], row['next_tid']
            blocked = off_cpu.pop(nxt, None)
            if blocked:
                blocked['resumed_ns'] = point
                if blocked.get('wake_ns') and point[1] >= start:
                    wakeups[tids[nxt]].append(blocked)
                elif point[1] >= start and blocked['state'] in ('R', 'R+', '0', '0x0'):
                    resources.append({'kind': 'runnable_off_cpu', 'os_tid': tids[nxt],
                                      'start_bounds_ns': blocked['switched_out_ns'], 'end_bounds_ns': point})
            if previous in tids:
                off_cpu[previous] = {'host_tid': previous, 'switched_out_ns': point, 'state': str(row['state'])}
        elif name == 'sched_waking':
            blocked = off_cpu.get(row['target_tid'])
            if (blocked and tid in tids and 'wake_ns' not in blocked and row.get('flags', '')[2:3] == '.'
                    and blocked['state'] not in ('R', 'R+', '0', '0x0')):
                call = syscalls.get(tid)
                blocked.update(wake_ns=point, waker_host_tid=tid, waker_os_tid=tids[tid],
                               waker_syscall=call[0] if call else None, flags=row['flags'])
            elif blocked:
                # 多次唤醒或唤醒者来自未映射的任务，无法认定唯一推进线程。
                blocked['ambiguous_wake'] = True
        elif tid in tids and name.startswith('sys_enter_'):
            syscalls[tid] = (name.removeprefix('sys_enter_'), point, row.get('fd'))
        elif tid in tids and name.startswith('sys_exit_'):
            call = syscalls.pop(tid, None)
            if (call and point[1] >= start - 10 * MS and name.removeprefix('sys_exit_') == call[0]
                    and row.get('ret', -1) >= 0
                    and call[0] in ('fsync', 'fdatasync', 'fallocate', 'ftruncate', 'pwrite64', 'pwritev', 'write')):
                fd = str(call[2])
                path = meta['fd_before'].get(fd)
                resources.append({'kind': call[0], 'os_tid': tids[tid], 'host_tid': tid,
                                  'fd': call[2], 'ret': row['ret'], 'path_at_both_snapshots': path if path == meta['fd_after'].get(fd) else None,
                                  'start_bounds_ns': call[1], 'end_bounds_ns': point})
    if not seen['sched_switch'] or not seen['sched_waking'] or not tids:
        raise ValueError('目标短窗没有可用的线程映射或调度记录')
    info.update(stable_tid_mappings=len(tids), parsed_events_through_cluster=dict(seen))
    return info, wakeups, resources, set(tids.values())


def direct_chains(waits):
    result = []
    files = [w for w in waits if file_operation(w)]
    for a, b in combinations(files, 2):
        if a['session'] == b['session'] or not overlap(stable_span(a), stable_span(b)):
            continue
        if all((stable_span(w)[1] - stable_span(w)[0]) * 2 >= w['jdbc_ns'] for w in (a, b)):
            result.append({'kind': 'overlapping_direct_file_operations', 'waits': [public_wait(a), public_wait(b)]})
    return result


def identifiable_resources(resources):
    """同线程的命名文件计时可以补齐短窗内轮转或关闭的 FD；裸 FD 只作为候选。"""
    named = [r for r in resources if r['kind'] == 'mysql_file_operation']
    result = []
    for res in resources:
        if res['kind'] in ('mysql_file_operation', 'runnable_off_cpu') or res.get('path_at_both_snapshots'):
            result.append(res)
            continue
        op = {'fsync': 'sync', 'fdatasync': 'sync', 'pwrite64': 'write', 'pwritev': 'write',
              'write': 'write'}.get(res['kind'])
        span = stable_span(res)
        matches = [f for f in named if f['os_tid'] == res['os_tid'] and f['operation'] == op
                   and overlap(stable_span(f), span) * 2 >= span[1] - span[0]]
        if len(matches) == 1:
            result.append({**res, 'mysql_file_evidence': matches[0]})
    return result


def direct_os_chains(samples, resources):
    """一个 MySQL 连接线程在严格配对的语句内执行系统调用或处于可运行等待的直接证据。"""
    members = []
    for sample in samples:
        server = sample['server']
        span = [sample['server_start_epoch_bounds_ns'][1], sample['server_end_epoch_bounds_ns'][0]]
        for res in resources:
            if server.get('os_tid') != res['os_tid'] or res['kind'] == 'mysql_file_operation':
                continue
            rs = stable_span(res)
            covered = [max(rs[0], span[0]), min(rs[1], span[1])]
            ns = covered[1] - covered[0]
            if ns * 2 >= sample['jdbc_ns']:
                members.append({'session': sample['client']['session'], 'thread': server['thread'],
                                'statement_event': server['event'], 'resource': res, 'overlap_ns': covered,
                                'duration_lower_ns': ns, 'jdbc_fraction_lower': ns / sample['jdbc_ns']})
    return [{'kind': 'overlapping_direct_os_intervals', 'members': [a, b]} for a, b in combinations(members, 2)
            if a['session'] != b['session'] and overlap(a['overlap_ns'], b['overlap_ns'])]


def follower_wakes(wait, wakes):
    """睡眠与已知活动等待重合，实际唤醒并恢复执行。连续睡眠跨过 current 采样可补 history。"""
    for wake in wakes:
        if wake.get('ambiguous_wake'):
            continue
        out, signal, resumed = (wake[k] for k in ('switched_out_ns', 'wake_ns', 'resumed_ns'))
        if not (out[1] < signal[0] and signal[1] <= wait['end_bounds_ns'][1] and resumed[0] >= signal[0]):
            continue
        seen_asleep = any(out[1] <= a and b <= signal[0] for a, b in wait['observed_current_ns'])
        asleep_in_timed_wait = (wait.get('wait_clock_calibrated', False)
                                and wait['start_bounds_ns'][1] <= out[0] < out[1] < wait['end_bounds_ns'][0])
        if not seen_asleep and not asleep_in_timed_wait:
            continue
        # 避开中途虚假唤醒或同一等待随后长时间重新阻塞。
        if wait['end_bounds_ns'][1] - signal[0] <= 10 * MS and resumed[1] <= wait['end_bounds_ns'][1] + MS:
            yield wake


def shared_chains(waits, wakes, resources):
    cohorts = defaultdict(list)
    for wait in waits:
        if wait['name'].startswith(('wait/synch/cond/', 'wait/synch/mutex/')):
            for edge in follower_wakes(wait, wakes.get(wait['os_tid'], [])):
                if edge['waker_os_tid'] != wait['os_tid']:
                    cohorts[wait['name'], wait['object_instance'], edge['waker_os_tid']].append((wait, edge))
    chains = []
    for (name, obj, leader), edges in cohorts.items():
        for res in resources:
            if res['os_tid'] != leader:
                continue
            members = []
            for wait, edge in edges:
                lag = edge['wake_ns'][0] - res['end_bounds_ns'][1]
                max_lag = edge['wake_ns'][1] - res['end_bounds_ns'][0]
                if lag < 0 or max_lag > 10 * MS:
                    continue
                ns = overlap(stable_span(res), [edge['switched_out_ns'][1], edge['wake_ns'][0]])
                if ns * 2 >= wait['jdbc_ns']:
                    members.append({'wait': public_wait(wait), 'wake': edge, 'overlap_lower_ns': ns,
                                    'jdbc_fraction_lower': ns / wait['jdbc_ns'], 'end_to_wake_bounds_ns': [lag, max_lag]})
            if len({m['wait']['session'] for m in members}) >= 2:
                chains.append({'kind': 'shared_object_waker_resource', 'name': name, 'object_instance': obj,
                               'leader_os_tid': leader, 'leader_resource': res, 'members': members})
    return chains


def review_chain(work, window, diagnosis, *, history_work=None):
    """从本轮原始记录重建链，区分可重试的缺证和应该暂停的探针盲区。"""
    target = window.get('target')
    result = {'decision': 'insufficient', 'reason': '', 'chains': [],
              'criteria': {'minimum_sessions': 2, 'minimum_jdbc_fraction': 0.5,
                           'maximum_resource_to_wake_ms': 10}}
    start, end = ((target['cluster_start_ns'], target['cluster_end_ns']) if target
                  else (window['steady_start_ns'], window['steady_start_ns']))
    work = Path(work)
    history_work = Path(history_work) if history_work else work
    samples = [s for s in diagnosis.get('samples', []) if s['status'] == 'paired']
    try:
        probe_anchor = json.loads((history_work / 'pool-lease-clock.json').read_bytes())['steadyStartNs']
        if abs(probe_anchor - window['steady_start_ns']) > PAIR['MAX_OFFSET_WIDTH_NS']:
            raise ValueError('连接时钟与业务锚点不符')
        window = {**window, 'probe_anchor_ns': probe_anchor}
        parents = {(s['server']['thread'], 'STATEMENT', s['server']['event']) for s in samples}
        parents.update((e['thread'], 'STAGE', e['event']) for s in samples for e in s['nested'] if e['kind'] == 'stages')
        setup, history = read_history(history_work, start - 20 * MS, end + 20 * MS, parents)
        if (setup.get('group_commit_chain'), setup.get('run'), setup.get('round')) != (True, window['run_id'], window['round']):
            raise ValueError('增强 history 未启用')
        validate_setup(setup['rows'])
        instance = next(r['instance'] for r in setup['rows'] if r['type'] == 'metadata')
        snaps = read_current(work, window, instance, start - 50 * MS, end + 50 * MS)
        waits = target_waits(samples, history, snaps)
    except (OSError, KeyError, ValueError, StopIteration) as exc:
        return {**result, 'decision': 'blind_spot', 'reason': f'MySQL 等待链采集无法复核：{exc}'}
    result.update(target_waits=[public_wait(w) for w in waits],
                  current_intervals_ns=[[s['started_ns'], s['finished_ns']] for s in snaps],
                  observed_mutex_owners=[{'sample_ns': [s['started_ns'], s['finished_ns']], **row}
                                         for s in snaps for row in s['rows'] if row['type'] == 'mutex'
                                         and row.get('owner_thread')],
                  history_coverage=diagnosis.get('coverage'))
    proven = direct_chains(waits)
    try:
        clock, wakes, resources, stable = os_evidence(work, window, start, end)
        result['os'] = clock
    except (OSError, KeyError, ValueError, RuntimeError) as exc:
        result['os_error'] = str(exc)
        if target and diagnosis.get('evidence_sufficient') and isinstance(exc, ValueError) and 'OS 轨迹丢失事件' in str(exc):
            from redo_chain import review_redo
            result['redo'] = review_redo(work, window, diagnosis, snaps, allow_partial=True)
        return {**result, 'decision': 'blind_spot', 'reason': f'OS 证据无法复核：{exc}', 'partial_mysql_chains': proven}
    if not target or not diagnosis.get('evidence_sufficient'):
        return {**result, 'reason': '目标未复现或缺少两个同时在提交的严格配对会话'}
    if not clock['target_inside_capture']:
        return {**result, 'reason': '本轮目标簇不在正常完成的 OS 采集短窗内', 'partial_mysql_chains': proven}
    from redo_chain import review_redo
    result['redo'] = review_redo(work, window, diagnosis, snaps, allow_partial=False)
    for resource in history.values():
        if file_operation(resource) and 'end_bounds_ns' in resource and resource['os_tid'] in stable:
            resources.append({'kind': 'mysql_file_operation', **public_wait(resource)})
    result['os_target_wakes'] = {tid: v for tid, v in wakes.items() if any(w['os_tid'] == tid for w in waits)}
    result['leader_resource_candidates'] = [r for r in resources if stable_span(r)[1] - stable_span(r)[0] >= MS
                                             and overlap(stable_span(r), [start - 10 * MS, end + 10 * MS])]
    identifiable = identifiable_resources(result['leader_resource_candidates'])
    proven.extend(direct_os_chains(samples, identifiable))
    shared = shared_chains(waits, wakes, identifiable)
    for chain in shared:
        chain['owner_observations'] = [m for m in result['observed_mutex_owners']
                                       if m['object_instance'] == chain['object_instance'] and m['name'] == chain['name']]
    proven.extend(shared)
    if result['redo'].get('evidence_sufficient') is True and result['redo'].get('decision') == 'sufficient':
        proven.append({'kind': 'redo_governor_resource_chain', 'evidence_field': 'redo'})
    if proven:
        return {**result, 'decision': 'sufficient', 'reason': '目标窗内多会话的主要耗时已获直接资源或实际唤醒链证明', 'chains': proven}
    if not snaps:
        return {**result, 'decision': 'insufficient', 'reason': '本次目标簇落在定向 current 采集窗口以外或采样间隙'}
    if not waits and diagnosis['coverage']['gaps']['waits']:
        return {**result, 'reason': '本窗等待历史覆盖有缺口，current 也未提供可嵌套的活动等待'}
    return {**result, 'reason': '可见记录尚未把至少两个重叠会话的主要耗时连接到可辨识的资源或推进线程'}
