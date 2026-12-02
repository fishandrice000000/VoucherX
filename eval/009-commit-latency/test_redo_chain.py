import os
import unittest
from copy import deepcopy

from redo_chain import COND, LOCK, MS, duration, evaluate, file_identity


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


if __name__ == '__main__':
    unittest.main()
