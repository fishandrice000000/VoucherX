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
            call = calls.get(host)
            if call and call['name'] in SYNC:
                ext4.append({'tid': tid, 'ts': ts, 'event': event, 'ino': row['ino'], 'call_start': call['start'],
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
    clock_ticks = [c['mono_ns'] for c in meta['clock']]
    if (any(a >= b for a, b in zip(clock_ticks, clock_ticks[1:]))
            or not clock_ticks[0] <= meta['start_mono_ns'] < meta['end_mono_ns'] <= clock_ticks[-1]):
        raise ValueError('OS 轨迹缺少两端时钟括界')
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
                    directory_ns = duration([span for span, op in zip(joined, operations)
                                             if op['identity'] and op['identity']['name'] == REDO_DIRECTORY])
                    members.append({'tid': tid, 'session': commit['client']['session'], 'event': event, 'wait': wait_name,
                                    'object': obj, 'statement': st, 'sightings': len(readings), 'wake': edge,
                                    'overlap_ns': ns, 'named_overlap_ns': named, 'directory_overlap_ns': directory_ns,
                                    'jdbc_ns': commit['jdbc_ns']})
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
            chain['redo_renames'] = rename_summary(meta, chain)
            result['chains'].append(chain)
            if meta['lost'] or not diagnosis['evidence_sufficient'] or not 0 <= lag <= 10 * MS:
                continue
            proof, confirmed = None, set()
            if strong and any(m['wait'] == LOCK and m['wake']['address'] == lock for m in members):
                proof = 'futex_release_of_lock_and_condition'
                confirmed = set.union(*(ids for ids in counts.values() if len(ids) >= 2))
            else:
                confirmed = directory_followers(chain)
                if confirmed:
                    proof = 'directory_recycling_and_directly_awakened_condition_followers'
            if proof:
                all_paired = {s['client']['session'] for s in diagnosis['samples'] if s['status'] == 'paired'}
                unmapped = {s['client']['session'] for s in diagnosis['samples'] if s['status'] == 'paired'
                            and s['server'].get('os_tid') not in role}
                lock_waiters = {s['client']['session'] for tid, stmt, name, obj, _ in followers
                                if name == LOCK and obj == lock for s in paired[tid] if s['server']['event'] == stmt}
                chain.update(proof=proof, confirmed_condition_follower_sessions=sorted(confirmed),
                             paired_sessions_outside_confirmed_followers=sorted(all_paired - confirmed),
                             paired_sessions_without_stable_os_identity=sorted(unmapped),
                             observed_lock_waiter_sessions_outside_confirmed_followers=sorted(lock_waiters - confirmed))
                result.update(decision='sufficient', evidence_sufficient=True, confirmed_sessions=sorted(confirmed))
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
        sidecar_status = load_sidecars(work, meta)
        result = evaluate(meta, window, diagnosis, snapshots, trace_events(work), file_identity)
        result['sidecars'] = sidecar_status
        return result
    except (OSError, KeyError, TypeError, ValueError, RuntimeError, StopIteration) as exc:
        return {'decision': 'insufficient', 'evidence_sufficient': False, 'reasons': [str(exc)]}


def file_identity(op, ext4, meta):
    """系统调用中嵌套的一对 ext4 事件给出设备和 inode，目录读数给出该 inode 在该时段对应的名字。"""
    # 同一 TID 的 enter/exit 事件均在该系统调用打开后、返回前读到，微秒文本舍入可让相邻行同刻。
    inside = [r for r in ext4 if r['tid'] == op['tid'] and
              (r.get('call_start') == op['start'] if 'call_start' in r else op['start'] < r['ts'] < op['end'])]
    if len(inside) != 2:
        return None
    enter, leave = inside
    if not (enter['event'] == 'ext4_sync_file_enter' and leave['event'] == 'ext4_sync_file_exit'
            and enter['ts'] <= leave['ts'] and leave['ret'] == 0 and enter['ino'] == leave['ino']
            and enter['dev'] == leave['dev'] == meta['device']):
        return None
    ino, device = enter['ino'], enter['dev']
    directory = directory_identity(meta, ino, device, op['start'] - 1000, op['end'] + 1000)
    if directory:
        return {**directory, 'ext4_mono_ns': [enter['ts'], leave['ts']]}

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


REDO_DIRECTORY = '/var/lib/mysql/#innodb_redo'


def device_name(dev):
    return f'{os.major(dev)}:{os.minor(dev)}'


def load_sidecars(work, meta):
    """校验可选目录观察器与该轮 mysqld 的启动身份；缺旁路证据仍能复核原有文件证据。"""
    status = {}
    meta.pop('directory_observations', None)
    meta.pop('rename_observer', None)
    directories = work / 'mysql-redo-directories.jsonl'
    renames = work / 'mysql-redo-renames.jsonl'
    leader = [r for r in stable_threads(meta).values() if r.get('distro_tid') == meta['process_pid']
              and r['container_tid'] == 1 and r['comm'] == 'mysqld']
    if len(leader) != 1:
        return {'directories': 'process_start_unverified', 'inotify': 'process_start_unverified'}
    try:
        rows = [json.loads(line) for line in directories.read_text().splitlines()]
        for index, row in enumerate(rows):
            proc = row['identity']
            if (proc['pid'], proc['boot_id'], int(proc['start_ticks']), proc['comm']) != (
                    meta['process_pid'], meta['boot_id'], leader[0]['start_ticks'], 'mysqld'):
                raise ValueError('directory_process_mismatch')
            if (row['started_mono_ns'] > row['finished_mono_ns'] or
                    index and rows[index - 1]['finished_mono_ns'] > row['started_mono_ns']):
                raise ValueError('directory_clock_order')
        meta['directory_observations'] = rows
        status['directories'] = len(rows)
    except (KeyError, OSError, ValueError, TypeError) as exc:
        status['directories'] = str(exc)
    try:
        rows = [json.loads(line) for line in renames.read_text().splitlines()]
        setup = rows[0]
        if (setup['type'], setup['pid'], setup['boot_id'], device_name(setup['dev'])) != (
                'setup', meta['process_pid'], meta['boot_id'], meta['device']):
            raise ValueError('inotify_process_or_device_mismatch')
        last = setup['mono_ns']
        for row in rows[1:]:
            if row['type'] == 'complete':
                if row is not rows[-1] or row['mono_ns'] < last:
                    raise ValueError('inotify_completion')
                last = row['mono_ns']
            elif row['type'] == 'event':
                if (not setup['mono_ns'] <= row['prior_poll_mono_ns'] <= row['read_mono_ns'] or
                        row['read_mono_ns'] < last):
                    raise ValueError('inotify_clock_order')
                last = row['read_mono_ns']
            else:
                raise ValueError('inotify_unknown_row')
        meta['rename_observer'] = {'setup': setup, 'end': last, 'events': [r for r in rows if r['type'] == 'event']}
        status['inotify'] = len(meta['rename_observer']['events'])
    except (IndexError, KeyError, OSError, ValueError, TypeError) as exc:
        status['inotify'] = str(exc)
    return status


def directory_identity(meta, ino, device, start, end):
    before = after = None
    for row in meta.get('directory_observations', []):
        if row['finished_mono_ns'] <= start:
            before = row
        elif row['started_mono_ns'] >= end:
            after = row
            break
        else:
            contents = row['directories'].get(REDO_DIRECTORY, {})
            if contents.get('ino') != ino or device_name(contents.get('dev', 0)) != device:
                return None
    if not before or not after:
        return None
    for row in (before, after):
        contents = row['directories'].get(REDO_DIRECTORY, {})
        if contents.get('ino') != ino or device_name(contents.get('dev', 0)) != device:
            return None
    return {'kind': 'ext4_directory_brackets_inode', 'dev': device, 'ino': ino, 'name': REDO_DIRECTORY,
            'snapshot_ns': [before['finished_mono_ns'], after['started_mono_ns']]}


def rename_summary(meta, chain):
    """相同 cookie 连接每次 rename 的两端，用目录项快照逐个核实原名与最终备用名是同一 inode。"""
    watch = meta.get('rename_observer')
    if not watch:
        return {'verified': False, 'reason': 'no_verified_inotify_observer'}
    setup = watch['setup']
    wd = setup.get('wd', 1)
    # 第一笔 rename 在对应 fsync 之前，最后一笔 fsync 收尾后才唤醒 writer。
    # 使用完整提交事件外的稳态采集边界及文件名快照明确圈定这批改名，不截掉首个已在 fsync 的操作。
    operations = chain['operations']
    start = min(operations[0]['start'], chain['writer_sleep_mono_ns'][0])
    end = max(operations[-1]['end'], chain['writer_sleep_mono_ns'][1])
    snapshots = meta.get('redo_samples', [])
    earlier = [r for r in snapshots if r['finished_mono_ns'] <= start]
    later = [r for r in snapshots if r['started_mono_ns'] >= end]
    if not earlier or not later:
        return {'verified': False, 'reason': 'missing_file_inventory_brackets'}
    # inotify 返回上一轮轮询至读取完成的区间。各多取一个相邻目录快照，
    # 保留首条 rename 已发生而第一个 fsync 尚在执行的边界情形。
    before = earlier[-2] if len(earlier) > 1 else earlier[-1]
    after = later[1] if len(later) > 1 else later[0]
    left, right = before['finished_mono_ns'], after['started_mono_ns']
    if (setup['mono_ns'] > before['started_mono_ns'] or watch['end'] < after['finished_mono_ns']
            or not directory_identity(meta, setup['ino'], device_name(setup['dev']), left, right)):
        return {'verified': False, 'reason': 'inotify_identity_or_time_coverage'}
    cookies = defaultdict(list)
    events = watch['events']
    for i, row in enumerate(events):
        mask = row['mask']
        if mask & (0x4000 | 0x8000 | 0x400 | 0x800) and row['prior_poll_mono_ns'] <= after['finished_mono_ns']:
            return {'verified': False, 'reason': 'watch_overflow_or_directory_invalidated'}
        if row['wd'] == wd and row['cookie'] and mask & (0x40 | 0x80):
            cookies[row['cookie']].append((i, row))
    moves = []
    for cookie, pair in cookies.items():
        if not any(v['prior_poll_mono_ns'] <= right and v['read_mono_ns'] >= left for _, v in pair):
            continue
        if len(pair) != 2 or not (pair[0][1]['mask'] & 0x40 and pair[1][1]['mask'] & 0x80):
            return {'verified': False, 'reason': 'incomplete_rename_cookie'}
        (i, first), (j, last) = pair
        if left <= first['prior_poll_mono_ns'] and last['read_mono_ns'] <= right:
            moves.append({'cookie': cookie, 'from': first['name'], 'to': last['name'], 'first': i, 'last': j,
                          'mono_bounds_ns': [first['prior_poll_mono_ns'], last['read_mono_ns']]})
    moves.sort(key=lambda m: m['first'])
    recycled = []
    for change in moves:
        src, mid = change['from'], change['to']
        if not re.fullmatch(r'#ib_redo[0-9]+', src) or mid != src + '_tmp':
            continue
        target = next((m for m in moves if m['first'] > change['last'] and mid in (m['from'], m['to'])), None)
        if not target or target['from'] != mid:
            continue
        dest = target['to']
        if dest == mid or not re.fullmatch(r'#ib_redo[0-9]+_tmp', dest):
            continue
        prior = before['files'].get(src)
        later = after['files'].get(dest)
        if (not prior or not later or dest in before['files'] or src in after['files']
                or prior['ino'] != later['ino'] or prior['dev'] != later['dev']
                or device_name(prior['dev']) != meta['device']):
            continue
        # 核对原名至第一步、中间名至第二步、最终名至后快照都没有被其他操作替换。
        def changed(records, name):
            return any(r['wd'] == wd and r['name'] == name and r['mask'] & (0x40 | 0x80 | 0x100 | 0x200)
                       and r['read_mono_ns'] >= before['started_mono_ns']
                       and r['prior_poll_mono_ns'] <= after['finished_mono_ns'] for r in records)

        if (changed(events[:change['first']], src) or changed(events[change['last'] + 1:target['first']], mid)
                or changed(events[target['last'] + 1:], dest)):
            continue
        recycled.append({'dev': meta['device'], 'ino': prior['ino'], 'names': [src, mid, dest],
                         'sizes': [prior['size'], later['size']], 'cookies': [change['cookie'], target['cookie']],
                         'mono_bounds_ns': [change['mono_bounds_ns'][0], target['mono_bounds_ns'][1]]})
    return {'verified': True, 'watched_directory': {'dev': device_name(setup['dev']), 'ino': setup['ino']},
            'inventory_mono_bounds_ns': [left, right], 'paired_rename_count': len(moves),
            'verified_recycled_inode_count': len({r['ino'] for r in recycled}),
            'verified_recycling_rename_count': sum(len(r['cookies']) for r in recycled), 'recycled': recycled,
            'scope': 'within_bracketing_inventories', 'paired_renames': moves}


def directory_followers(chain):
    """同实例 COND 等待者可由其自己的睡眠和 holder 的直接唤醒逐笔证实。"""
    summary = chain['redo_renames']
    if not summary['verified']:
        return set()
    roles = [chain['thread_roles'][edge['src']] for edge in chain['edges']]
    expected = ('ib_log_files_g', 'ib_log_writer', 'ib_log_flush', 'ib_log_fl_notif')
    if len(roles) != len(expected) or not all(a.startswith(b) for a, b in zip(roles, expected)):
        return set()
    operations = chain['operations']
    window = operations[0]['start'], operations[-1]['end']
    recycled = [r for r in summary['recycled'] if r['mono_bounds_ns'][0] < window[1]
                and r['mono_bounds_ns'][1] > window[0]]
    if len({r['ino'] for r in recycled}) < 2:
        return set()
    objects = {(f['identity']['dev'], f['identity']['ino']) for f in operations if f['identity']
               and f['identity']['name'] == REDO_DIRECTORY}
    watched = summary['watched_directory']
    if objects != {(watched['dev'], watched['ino'])} or len(chain['owner_sightings']) < 2:
        return set()
    eligible = defaultdict(set)
    for m in chain['members']:
        if (m['wait'] == COND and m['wake']['src'] == chain['owner_tid']
                and m['directory_overlap_ns'] * 2 >= m['jdbc_ns']):
            eligible[m['object']].add(m['session'])
    groups = [sessions for sessions in eligible.values() if len(sessions) >= 2]
    return set.union(*groups) if groups else set()
