import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from copy import deepcopy

from redo_chain import COND, LOCK, MS, REDO_DIRECTORY, duration, evaluate, file_identity, load_sidecars, rename_summary


def fixture():
    clock = [{'wall_before_ns': t, 'mono_ns': t, 'wall_after_ns': t} for t in (0, 400 * MS)]
    names = ['ib_log_files_g', 'ib_log_writer', 'ib_log_flush', 'ib_log_fl_notif', 'connection',
             'connection', 'connection', 'connection']
    threads = [dict(host_tid=i, container_tid=i, start_ticks=i, comm=name) for i, name in enumerate(names, 1)]
    meta = dict(clock=clock, lost=0, start_mono_ns=MS, end_mono_ns=399 * MS, device='8:48',
                map_before=threads, map_after=deepcopy(threads), redo_samples=[])
    dev = os.makedev(8, 48)
    for t in range(100, 300, 10):
        file = {'dev': dev, 'ino': 200, 'size': 120}
        meta['redo_samples'].append({'started_mono_ns': t * MS, 'finished_mono_ns': t * MS + 100,
                                     'fds': {'19': {**file, 'path': '/var/lib/mysql/#innodb_redo/#ib_redo40_tmp'}},
                                     'files': {'#ib_redo40_tmp': file}})
    window = {'target': {'cluster_start_ns': 102 * MS, 'cluster_end_ns': 277 * MS}}
    paired = [{'status': 'paired', 'server': {'thread': i, 'event': 10, 'os_tid': i}, 'client': {'session': i},
               'jdbc_ns': 170 * MS, 'nested': [], 'server_start_epoch_bounds_ns': [102 * MS, 103 * MS],
               'server_end_epoch_bounds_ns': [271 * MS, 272 * MS]} for i in range(5, 9)]
    snapshots = []
    for t in (110, 150, 190, 230, 260):
        rows = [{'type': 'thread', 'thread': i, 'session': i, 'os_tid': i, 'stage_event': 12, 'statement_event': 10}
                for i in range(5, 9)]
        rows.append({'type': 'mutex', 'name': LOCK, 'owner_os_tid': 5, 'owner_thread': 5, 'object_instance': 57})
        for i in (6, 7, 8):
            rows.append({'type': 'wait', 'name': LOCK if i == 6 else COND, 'os_tid': i, 'thread': i,
                         'session': i, 'parent_type': 'STAGE', 'parent_event': 12, 'event': 14,
                         'object_instance': 57 if i == 6 else 159})
        snapshots.append({'started_ns': t * MS, 'finished_ns': t * MS + 200, 'rows': rows})
    events = []

    def emit(t, tid, event, detail='', **kw):
        events.append({'tid': tid, 'event': event, 'ts_ns': round(t * MS), 'flags': 'd..2.', 'detail': detail, **kw})

    def wake_edge(src, dst, address, sleep, wake):
        emit(sleep - .1, dst, 'sys_enter_futex', f'uaddr: {hex(address)}, op: 0x89')
        emit(sleep, dst, 'sched_switch', prev_tid=dst, next_tid=0, state='S')
        emit(wake - .01, src, 'sys_enter_futex', f'uaddr: {hex(address)}, op: 0x81')
        emit(wake, src, 'sched_waking', target_tid=dst)
        emit(wake + .01, src, 'sys_exit_futex', ret=1)
        emit(wake + .02, 0, 'sched_switch', prev_tid=0, next_tid=dst, state='R')
        emit(wake + .03, dst, 'sys_exit_futex', ret=0)

    wake_edge(1, 2, 20, 112, 262)
    wake_edge(2, 3, 31, 200, 263)
    wake_edge(3, 4, 42, 220, 264)
    wake_edge(4, 5, 53, 245, 265)
    wake_edge(5, 6, 57, 104, 266)
    wake_edge(5, 7, 95, 105, 267)
    wake_edge(5, 8, 95, 106, 268)
    for t in range(116, 261, 24):
        if t + 20 >= 262:
            continue
        emit(t, 1, 'sys_enter_fsync', fd=19)
        emit(t + .1, 1, 'ext4_sync_file_enter', dev='8:48', ino=200)
        emit(t + 19.8, 1, 'ext4_sync_file_exit', dev='8:48', ino=200, ret=0)
        emit(t + 20, 1, 'sys_exit_fsync', ret=0)
    emit(158, 1, 'block_rq_issue', '8,48 WS 4096')
    emit(159, 0, 'block_rq_complete', '8,48 WS 4096')
    return meta, window, {'samples': paired, 'evidence_sufficient': True}, snapshots, sorted(events, key=lambda r: r['ts_ns'])


class TestRedoChain(unittest.TestCase):
    def test_serial_operations_prove_majority_for_two_sessions(self):
        result = evaluate(*fixture(), file_identity)
        self.assertEqual('sufficient', result['decision'])
        chain = result['chains'][0]
        self.assertEqual([1, 2, 3, 4], [edge['src'] for edge in chain['edges']])
        self.assertEqual(6, len(chain['operations']))
        self.assertLess(max(x['end'] - x['start'] for x in chain['operations']), 85 * MS)
        self.assertEqual(1, chain['block_issues_from_governor_in_sync'])
        self.assertGreater(min(m['named_overlap_ns'] for m in chain['members']), 85 * MS)

    def test_loss_or_missing_inode_is_only_candidate(self):
        args = fixture()
        args[0]['lost'] = 9
        self.assertEqual('candidate', evaluate(*args, file_identity)['decision'])
        args[0]['lost'] = 0
        args[0]['redo_samples'].clear()
        self.assertFalse(evaluate(*args, file_identity)['evidence_sufficient'])

    def test_wrong_parent_wake_address_and_tid_reuse(self):
        for fault in ('parent', 'address', 'reuse'):
            with self.subTest(fault=fault):
                args = fixture()
                if fault == 'parent':
                    for snap in args[3]:
                        for row in snap['rows']:
                            if row.get('name') == COND:
                                row['parent_event'] = 333
                elif fault == 'address':
                    next(r for r in args[4] if r['tid'] == 1 and r['event'] == 'sys_enter_futex')['detail'] = 'uaddr: 0xff, op: 0x81'
                else:
                    args[0]['map_after'][0]['start_ticks'] += 1
                self.assertFalse(evaluate(*args, file_identity)['evidence_sufficient'])

    def test_filename_brackets_and_inode_reuse(self):
        meta, *unused = fixture()
        op = {'tid': 1, 'fd': 19, 'start': 153 * MS, 'end': 157 * MS}
        fs = [{'tid': 1, 'ts': t * MS, 'event': 'ext4_sync_file_' + suffix,
               'ino': 200, 'dev': '8:48', 'ret': value} for t, suffix, value in [(154, 'enter', None), (156, 'exit', 0)]]
        self.assertEqual('directory_brackets_inode', file_identity(op, fs, meta)['kind'])
        meta['redo_samples'][6]['files']['#ib_redo40_tmp']['ino'] = 900
        self.assertIsNone(file_identity(op, fs, meta))
        self.assertEqual(4, duration([(2, 4), (0, 3), (8, 7)]))


    def test_directory_sync_rename_cookies_and_process_identity(self):
        meta, *unused = fixture()
        meta.update(process_pid=301, boot_id='same')
        leader = dict(host_tid=21, distro_tid=301, container_tid=1, comm='mysqld', start_ticks=55)
        meta['map_before'].append(leader)
        meta['map_after'].append(dict(leader))
        dev = os.makedev(8, 48)
        directory = {'dev': dev, 'ino': 800}
        identity = {'pid': 301, 'start_ticks': '55', 'boot_id': 'same', 'comm': 'mysqld'}
        directory_rows = [{'identity': identity, 'started_mono_ns': t * MS, 'finished_mono_ns': t * MS + 100,
                           'directories': {REDO_DIRECTORY: directory}} for t in (90, 280)]
        oldname, temporary, newname = '#ib_redo8', '#ib_redo8_tmp', '#ib_redo41_tmp'
        for snap in meta['redo_samples']:
            name = oldname if snap['started_mono_ns'] < 155 * MS else newname
            snap['files'] = {name: {'dev': dev, 'ino': 505, 'size': 1000}}
        watch = [{'type': 'setup', 'pid': 301, 'mono_ns': 85 * MS, 'boot_id': 'same', **directory}]
        for idx, (mask, cookie, name) in enumerate([(64, 10, oldname), (128, 10, temporary),
                                                   (64, 12, temporary), (128, 12, newname)]):
            t = 153 * MS + idx * 4000
            watch.append({'type': 'event', 'wd': 1, 'mask': mask, 'name': name, 'cookie': cookie,
                          'prior_poll_mono_ns': t - 1000, 'read_mono_ns': t})
        watch.append({'type': 'complete', 'mono_ns': 175 * MS})
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            for name, rows in [('directories', directory_rows), ('renames', watch)]:
                (path / ('mysql-redo-' + name + '.jsonl')).write_text('\n'.join(map(json.dumps, rows)))
            self.assertEqual({'directories': 2, 'inotify': 4}, load_sidecars(path, meta))
            op = {'tid': 10, 'fd': 19, 'start': 154 * MS, 'end': 157 * MS}
            ext4 = [{'tid': 10, 'call_start': op['start'], 'ts': t * MS, 'event': 'ext4_sync_file_' + suffix,
                     'dev': '8:48', 'ino': 800, 'ret': ret}
                    for t, suffix, ret in [(154, 'enter', None), (157, 'exit', 0)]]
            self.assertEqual(REDO_DIRECTORY, file_identity(op, ext4, meta)['name'])
            chain = {'writer_sleep_mono_ns': [152 * MS, 158 * MS], 'operations': [op]}
            summary = rename_summary(meta, chain)
            self.assertEqual(2, summary['paired_rename_count'])
            self.assertEqual(1, summary['verified_recycled_inode_count'])
            self.assertEqual([oldname, temporary, newname], summary['recycled'][0]['names'])
            meta['redo_samples'][7]['files'][newname]['ino'] += 1
            self.assertEqual(0, rename_summary(meta, chain)['verified_recycled_inode_count'])
            watch[2]['mask'] = 0x4000
            (path / 'mysql-redo-renames.jsonl').write_text('\n'.join(map(json.dumps, watch)))
            load_sidecars(path, meta)
            self.assertFalse(rename_summary(meta, chain)['verified'])
            identity['boot_id'] = 'different'
            (path / 'mysql-redo-directories.jsonl').write_text('\n'.join(map(json.dumps, directory_rows)))
            clean = {k: v for k, v in meta.items() if k not in ('directory_observations', 'rename_observer')}
            self.assertEqual('directory_process_mismatch', load_sidecars(path, clean)['directories'])
            self.assertIsNone(file_identity(op, ext4, clean))


    def test_directory_followers_independently_verified_without_lock_waiter_wake(self):
        meta, window, diagnosis, snapshots, events = fixture()
        dev = os.makedev(8, 48)
        directory = {'dev': dev, 'ino': 200}
        meta['directory_observations'] = [{'started_mono_ns': t * MS, 'finished_mono_ns': t * MS + 100,
                                           'directories': {REDO_DIRECTORY: directory}} for t in (50, 300)]
        for snap in meta['redo_samples']:
            snap['files'] = {(f'#ib_redo{i}' if snap['started_mono_ns'] < 150 * MS else f'#ib_redo{i+32}_tmp'):
                             {'dev': dev, 'ino': i+400, 'size': 800} for i in (1, 2)}
        events = [r for r in events if not (r['event'] == 'sched_waking' and r['target_tid'] == 6)]
        moves = []
        for i in (1, 2):
            a, b, c = f'#ib_redo{i}', f'#ib_redo{i}_tmp', f'#ib_redo{i+32}_tmp'
            for j, (mask, name) in enumerate([(64, a), (128, b), (64, b), (128, c)]):
                t = (130 + i * 10 + j) * MS
                moves.append({'wd': 1, 'mask': mask, 'cookie': 2 * i + j//2, 'name': name,
                              'prior_poll_mono_ns': t - 100, 'read_mono_ns': t})
        meta['rename_observer'] = {'setup': {'mono_ns': 50 * MS, **directory}, 'end': 300 * MS, 'events': moves}
        args = meta, window, diagnosis, snapshots, events
        result = evaluate(*args, file_identity)
        self.assertEqual([7, 8], result['confirmed_sessions'])
        self.assertEqual([6], result['chains'][0]['observed_lock_waiter_sessions_outside_confirmed_followers'])
        self.assertEqual('directory_recycling_and_directly_awakened_condition_followers', result['chains'][0]['proof'])
        for fault in ('loss', 'unverified_inode', 'missing_role', 'different_condition', 'insufficient_overlap'):
            with self.subTest(fault=fault):
                altered = deepcopy(args)
                mm, _, dd, ss, _ = altered
                if fault == 'loss':
                    mm['lost'] = 1
                elif fault == 'unverified_inode':
                    for entry in mm['redo_samples']:
                        for name, value in entry['files'].items():
                            if name.endswith('_tmp'):
                                value['ino'] += 1
                elif fault == 'missing_role':
                    mm['map_before'][2]['comm'] = mm['map_after'][2]['comm'] = 'ib_log_other'
                elif fault == 'different_condition':
                    for snap in ss:
                        for row in snap['rows']:
                            if row.get('os_tid') == 8 and row['type'] == 'wait':
                                row['object_instance'] += 1
                elif fault == 'insufficient_overlap':
                    dd['samples'][-1]['jdbc_ns'] *= 3
                self.assertFalse(evaluate(*altered, file_identity)['evidence_sufficient'])


if __name__ == '__main__':
    unittest.main()
