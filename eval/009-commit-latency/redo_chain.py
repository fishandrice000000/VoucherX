"""用提交窗口内的当前等待、同址 futex 唤醒与串行同步写重建 redo 推进链。"""

from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import re

from chain_os import trace_events


MS = 1_000_000
FUTEX = re.compile(r'\buaddr:\s*(0x[0-9a-f]+).*?\bop:\s*(0x[0-9a-f]+|[0-9]+)', re.I)
LOCK = 'wait/synch/mutex/sql/MYSQL_BIN_LOG::LOCK_log'
COND = 'wait/synch/cond/sql/MYSQL_BIN_LOG::COND_done'
SYNC = {'fsync', 'fdatasync'}
WAIT_OPS = {0, 9}
WAKE_OPS = {1, 10}


def intersection(*intervals):
    return (max(x[0] for x in intervals), min(x[1] for x in intervals))


def duration(intervals):
    """计算多个相交区间的并集长度，重叠部分只计一次。"""
    end = -1
    total = 0
    for left, right in sorted(intervals):
        total += max(0, right - max(end, left))
        end = max(end, right)
    return total


def stable_threads(meta):
    after = {r['host_tid']: r for r in meta['map_after']}
    return {r['host_tid']: r for r in meta['map_before'] if r['host_tid'] in after
            and all(r.get(k) == after[r['host_tid']].get(k) for k in ('container_tid', 'start_ticks', 'comm'))}


def current_groups(snapshots, paired):
    """同笔事务须出现在当前 COMMIT，同一等待重复观测还须具有相同父事件号。"""
    owners = defaultdict(list)
    followers = defaultdict(list)
    for snap in snapshots:
        bound = [snap['started_ns'], snap['finished_ns']]
        stages = {(r['thread'], r['session'], r['stage_event']): r['statement_event']
                  for r in snap['rows'] if r['type'] == 'thread' and r.get('stage_event')}
        commits = {(r['thread'], r['os_tid'], r['statement_event']) for r in snap['rows'] if r['type'] == 'thread'}
        for row in snap['rows']:
            if row['type'] == 'mutex' and row['name'] == LOCK:
                tid = row['owner_os_tid']
                for sample in paired.get(tid, ()):
                    server = sample['server']
                    if (row['owner_thread'], tid, server['event']) in commits and row['owner_thread'] == server['thread']:
                        owners[tid, server['event'], row['object_instance']].append(bound)
            if row['type'] == 'wait' and row['name'] in (LOCK, COND):
                tid = row['os_tid']
                parent = row['parent_event']
                for sample in paired.get(tid, ()):
                    server = sample['server']
                    if row['thread'] != server['thread'] or row['session'] != sample['client']['session']:
                        continue
                    if row['parent_type'] == 'STAGE':
                        belongs = (stages.get((row['thread'], row['session'], parent)) == server['event']
                                   or any(s['kind'] == 'stages' and s['thread'] == row['thread']
                                          and s['event'] == parent and s['parent_type'] == 'STATEMENT'
                                          and s['parent_event'] == server['event'] for s in sample['nested']))
                    else:
                        belongs = row['parent_type'] == 'STATEMENT' and parent == server['event']
                    if belongs:
                        followers[tid, server['event'], row['name'], row['object_instance'], row['event']].append(bound)
    return owners, followers


def scan(events, threads, begin, end):
    """只连接实际睡眠、同址 FUTEX_WAKE、重新获调度和成功返回的 FUTEX_WAIT。时间为 trace 单调纳秒。"""
    calls, sleeps = {}, {}
    edges, files, ext4 = [], [], []
    block = []
    for row in events:
        ts = row['ts_ns']
        if ts < begin:
            continue
        if ts > end:
            break
        host, event = row['tid'], row['event']
        tid = threads[host]['container_tid'] if host in threads else None
        if event in ('block_rq_issue', 'block_rq_complete'):
            dev = re.match(r'(\d+),(\d+)\s', row['detail'])
            if dev:
                block.append({'ts': ts, 'event': event, 'tid': tid, 'dev': ':'.join(dev.groups())})
        if event.startswith('ext4_sync_file_') and tid is not None and row.get('ino') is not None:
            ext4.append({'tid': tid, 'ts': ts, 'event': event, 'ino': row['ino'],
                         'dev': row.get('dev'), 'ret': row.get('ret')})
        if event.startswith('sys_enter_') and tid is not None:
            call = {'name': event[10:], 'start': ts, 'fd': row.get('fd')}
            arg = FUTEX.search(row['detail']) if call['name'] == 'futex' else None
            if arg:
                call.update(addr=int(arg[1], 16), op=int(arg[2], 0) & 127)
            calls[host] = call
        elif event == 'sched_switch':
            old, new = row['prev_tid'], row['next_tid']
            if old in threads:
                sleeps.pop(old, None)
                if str(row['state']).startswith(('S', 'D')):
                    if old in calls:
                        calls[old].pop('edge', None)
                    sleeps[old] = {'out': ts}
            sleep = sleeps.pop(new, None)
            if sleep and 'edge' in sleep and not sleep.get('ambiguous'):
                wait = calls.get(new)
                if wait is sleep['wait']:
                    wait['edge'] = {**sleep['edge'], 'resume': ts}
        elif event == 'sched_waking' and row.get('target_tid') in sleeps:
            target = row['target_tid']
            sleep = sleeps[target]
            if 'attempt' in sleep:
                sleep['ambiguous'] = True
                continue
            sleep['attempt'] = ts
            wake, wait = calls.get(host, {}), calls.get(target, {})
            if (host == target or tid is None or row['flags'][2:3] != '.' or wake.get('op') not in WAKE_OPS
                    or wait.get('op') not in WAIT_OPS or wake['addr'] != wait['addr']):
                continue
            sleep['wait'] = wait
            sleep['edge'] = {'src': tid, 'dst': threads[target]['container_tid'], 'address': wait['addr'],
                             'sleep': sleep['out'], 'wake': ts, 'wait_start': wait['start']}
        elif event.startswith('sys_exit_') and tid is not None:
            call = calls.pop(host, None)
            if not call or event[9:] != call['name'] or row.get('ret', -1) < 0:
                continue
            if call['name'] == 'futex' and 'edge' in call:
                edges.append({**call['edge'], 'wait_end': ts})
            if call['name'] in SYNC and call['fd'] is not None:
                files.append({'tid': tid, 'operation': call['name'], 'fd': call['fd'], 'start': call['start'], 'end': ts})
    return edges, files, ext4, block


def paths_to_owner(edges, owner, role, start, end):
    """按实测线程角色与各次睡眠返回的顺序倒推；不把另一条线程或另一次未完成的等待接入链。"""
    inbound = defaultdict(list)
    for edge in edges:
        inbound[edge['dst']].append(edge)
    def predecessors(dest, limit, visited):
        for edge in inbound[dest]:
            src = edge['src']
            comm = role.get(src, '')
            if (src in visited or not comm.startswith('ib_log_') or edge['wake'] < start
                    or edge['wait_end'] > limit or limit - edge['wake'] > 10 * MS):
                continue
            if comm.startswith('ib_log_files_g'):
                yield [edge]
            else:
                for previous in predecessors(src, edge['wake'], visited | {src}):
                    yield [*previous, edge]
    # 短时间内同一批后台线程可能有多次往返，以实际唤醒边与睡眠长度选择处理顺序。
    return sorted(predecessors(owner, end, {owner}), key=lambda p: p[0]['wake'] - p[0]['sleep'], reverse=True)


def evaluate(meta, window, diagnosis, snapshots, events, identify):
    """以每笔 JDBC 为分母，计算确认的文件同步区间与等待线程真实睡眠的交集。"""
    from chain_review import clock_offset
    low, high = clock_offset(meta)
    low -= 1000
    high += 1000
    target = window['target']
    start, end = target['cluster_start_ns'], target['cluster_end_ns']
    if not (meta['start_mono_ns'] + high <= start < end <= meta['end_mono_ns'] + low):
        return {'decision': 'insufficient', 'evidence_sufficient': False, 'reasons': ['target_outside_os_capture']}
    threads = stable_threads(meta)
    role = {r['container_tid']: r['comm'] for r in threads.values()}
    paired = defaultdict(list)
    for sample in diagnosis['samples']:
        if sample['status'] == 'paired' and sample['server'].get('os_tid') in role:
            paired[sample['server']['os_tid']].append(sample)
    owners, followers = current_groups(snapshots, paired)
    edges, files, ext4, block = scan(events, threads, start - high - 100 * MS, end - low + 30 * MS)
    result = {'decision': 'insufficient', 'evidence_sufficient': False, 'reasons': [], 'lost': meta['lost'],
              'clock_offset_bounds_ns': [low, high], 'trace_time_base': 'monotonic_ns',
              'block_events_in_scan': dict(Counter(x['event'] for x in block if x['dev'] == meta['device'])), 'block_attribution': 'device_window_only', 'chains': []}
    for (owner, statement, lock), views in owners.items():
        if len(views) < 2:
            continue
        sample = next(s for s in paired[owner] if s['server']['event'] == statement)
        finish = sample['server_end_epoch_bounds_ns'][1] - low
        seen_paths = set()
        for path in paths_to_owner(edges, owner, role, sample['server_start_epoch_bounds_ns'][0] - high, finish):
            key = (path[0]['sleep'], path[0]['wake'], path[-1]['wake'])
            if key in seen_paths:
                continue
            seen_paths.add(key)
            writer = path[0]
            blocked = [writer['sleep'], writer['wake']]
            ops = [f for f in files if f['tid'] == writer['src'] and f['start'] < blocked[1] and f['end'] > blocked[0]]
            if not ops:
                continue
            operations = [{**f, 'identity': identify(f, ext4, meta)} for f in ops]
            spans = [(f['start'] + 1000, f['end'] - 1000) for f in operations]
            members = []
            for (tid, st, wait_name, obj, event), readings in followers.items():
                if len(readings) < 2 or (wait_name == LOCK and obj != lock):
                    continue
                commit = next(s for s in paired[tid] if s['server']['event'] == st)
                for edge in edges:
                    if edge['dst'] != tid or edge['src'] != owner or edge['wake'] < path[-1]['wait_end']:
                        continue
                    if (edge['wait_end'] + high > commit['server_end_epoch_bounds_ns'][1]
                            or commit['server_end_epoch_bounds_ns'][1] - (edge['wake'] + low) > 10 * MS):
                        continue
                    # 同一线程的连续 OS 睡眠中，两次 active-only 查询均观察到同一条父子事件。
                    if sum(edge['sleep'] + high <= a <= b <= edge['wake'] + low for a, b in readings) < 2:
                        continue
                    common = intersection(blocked, (edge['sleep'] + 1000, edge['wake'] - 1000),
                                          (views[0][1] - low, views[-1][0] - high),
                                          (commit['server_start_epoch_bounds_ns'][1] - low,
                                           commit['server_end_epoch_bounds_ns'][0] - high))
                    joined = [intersection(common, span) for span in spans]
                    ns = duration(joined)
                    named = duration([span for span, op in zip(joined, operations) if op['identity']])
                    members.append({'tid': tid, 'session': commit['client']['session'], 'event': event, 'wait': wait_name,
                                    'object': obj, 'statement': st, 'sightings': len(readings), 'wake': edge,
                                    'overlap_ns': ns, 'named_overlap_ns': named, 'jdbc_ns': commit['jdbc_ns']})
                    break
            # 条件变量必须由多个不同会话在同一个实例上等待，且在同一批唤醒中返回。
            counts = defaultdict(set)
            for member in members:
                if member['wait'] == COND and member['named_overlap_ns'] * 2 >= member['jdbc_ns']:
                    counts[member['object']].add(member['session'])
            strong = any(len(sessions) >= 2 for sessions in counts.values())
            lag = writer['wake'] - max(op['end'] for op in ops)
            target_device = [r for r in block if r['dev'] == meta['device'] and blocked[0] <= r['ts'] <= blocked[1]]
            issued_in_sync = [r for r in target_device if r['event'] == 'block_rq_issue' and r['tid'] == writer['src']
                              and any(left <= r['ts'] <= right for left, right in spans)]
            chain = {'lock_object': lock, 'owner_tid': owner, 'owner_statement': statement, 'owner_sightings': views,
                     'writer_sleep_mono_ns': blocked, 'edges': path, 'operations': operations,
                     'thread_roles': {tid: role[tid] for edge in path for tid in (edge['src'], edge['dst'])},
                     'file_operations_in_writer_sleep_ns': duration([intersection(blocked, span) for span in spans]),
                     'block_device': meta['device'],
                     'block_events_in_writer_sleep': dict(Counter(r['event'] for r in target_device)),
                     'block_issues_from_governor_in_sync': len(issued_in_sync),
                     'last_operation_to_writer_wake_ns': lag, 'members': members}
            result['chains'].append(chain)
            if (not meta['lost'] and diagnosis['evidence_sufficient'] and strong and 0 <= lag <= 10 * MS
                    and any(m['wait'] == LOCK and m['wake']['address'] == lock for m in members)):
                result.update(decision='sufficient', evidence_sufficient=True)
                return result
    if result['chains']:
        result['decision'] = 'candidate'
        result['reasons'].append('file_identity_or_overlapping_waiter_chain_incomplete')
    else:
        result['reasons'].append('repeated_owner_and_governor_wake_chain_not_established')
    if meta['lost']:
        result['reasons'].append('trace_events_lost')
    return result


def review_redo(work, window, diagnosis, snapshots, *, allow_partial=False):
    """有丢失的首对仅作线索，不参与足证判定。缺少回执时保留未证实原因。"""
    try:
        work = Path(work)
        meta = json.loads((work / 'mysql-chain-os.json').read_bytes())
        if (meta['status'], meta['run'], meta['round'], meta['steady_start_ns']) != (
                'complete', window['run_id'], window['round'], window['probe_anchor_ns']):
            raise ValueError('OS 回执的轮次或起点不符')
        if meta['lost'] and not allow_partial:
            raise ValueError('OS 轨迹存在丢失')
        return evaluate(meta, window, diagnosis, snapshots, trace_events(work), file_identity)
    except (OSError, KeyError, TypeError, ValueError, RuntimeError, StopIteration) as exc:
        return {'decision': 'insufficient', 'evidence_sufficient': False, 'reasons': [str(exc)]}


def file_identity(op, ext4, meta):
    """系统调用中嵌套的一对 ext4 事件给出设备和 inode，目录读数给出该 inode 在该时段对应的名字。"""
    inside = [r for r in ext4 if r['tid'] == op['tid'] and op['start'] < r['ts'] < op['end']]
    if len(inside) != 2:
        return None
    enter, leave = inside
    if not (enter['event'] == 'ext4_sync_file_enter' and leave['event'] == 'ext4_sync_file_exit'
            and enter['ts'] <= leave['ts'] and leave['ret'] == 0 and enter['ino'] == leave['ino']
            and enter['dev'] == leave['dev'] == meta['device']):
        return None
    ino, device = enter['ino'], enter['dev']

    def matches(row):
        return (row and row['ino'] == ino and f"{os.major(row['dev'])}:{os.minor(row['dev'])}" == device)

    def names(snap):
        return {name for name, file in snap['files'].items() if matches(file) and re.fullmatch(r'#ib_redo[0-9]+(?:_tmp)?', name)}

    before = after = None
    for snap in meta.get('redo_samples', []):
        left, right = snap['started_mono_ns'], snap['finished_mono_ns']
        if right <= op['start']:
            before = snap
        elif left >= op['end']:
            after = snap
            break
        elif op['start'] <= left <= right <= op['end']:
            fd = snap['fds'].get(str(op['fd']))
            if matches(fd) and fd['path'].startswith('/var/lib/mysql/#innodb_redo/'):
                name = Path(fd['path']).name
                if names(snap) == {name}:
                    return {'dev': device, 'ino': ino, 'name': name, 'kind': 'fd_during_sync',
                            'ext4_mono_ns': [enter['ts'], leave['ts']], 'snapshot_ns': [left, right]}
    # 只有紧邻调用的前后目录读数名字一致才把路径归给该 inode，同时保留文件系统计时。
    if before and after and after['finished_mono_ns'] - before['started_mono_ns'] <= 50 * MS:
        common = names(before)
        if len(common) == 1 and common == names(after):
            return {'dev': device, 'ino': ino, 'name': next(iter(common)), 'kind': 'directory_brackets_inode',
                    'ext4_mono_ns': [enter['ts'], leave['ts']],
                    'snapshot_ns': [before['finished_mono_ns'], after['started_mono_ns']]}
    return None
