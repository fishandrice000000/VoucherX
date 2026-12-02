"""用最小窗口检验直接文件等待、真实唤醒以及相邻候选的边界。"""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from chain_mysql import COND, MUTEX
from chain_review import MS, clock_offset, direct_chains, direct_os_chains, identifiable_resources, os_evidence, read_history, review_chain, shared_chains, target_waits


def point(ms):
    t = ms * MS
    return [t - 1_000, t + 1_000]


def wait(session, *, name='wait/synch/cond/sql/MYSQL_BIN_LOG::COND_done', obj=100, start=0, end=108):
    return dict(session=session, thread=session + 10, os_tid=session + 30, event=20, statement_event=17,
                name=name, object_instance=obj, source='history', wait_clock_calibrated=True, start_bounds_ns=point(start),
                end_bounds_ns=point(end), observed_current_ns=[], jdbc_ns=110 * MS)


def wake(leader, signal=105):
    return dict(state='S', switched_out_ns=point(1), wake_ns=point(signal), resumed_ns=point(signal + 1),
                waker_os_tid=leader, waker_host_tid=leader + 10)


def resource(leader, start=15, end=100):
    return dict(kind='fsync', os_tid=leader, start_bounds_ns=point(start), end_bounds_ns=point(end))


class ChainTest(unittest.TestCase):
    def test_common_object_requires_actual_waker_and_dominant_resource(self):
        a, b = wait(1), wait(2)
        leader = 70
        wakes = {a['os_tid']: [wake(leader)], b['os_tid']: [wake(leader)]}
        self.assertFalse(shared_chains([a,b], wakes, []))
        self.assertFalse(shared_chains([a,b], {}, [resource(leader)]))
        self.assertFalse(shared_chains([a,b], wakes, [resource(leader + 1)]))
        self.assertFalse(shared_chains([a,b], wakes, [resource(leader, start=95)]))
        chains = shared_chains([a,b], wakes, [resource(leader)])
        self.assertEqual(chains[0]['object_instance'], 100)
        self.assertEqual(len(chains[0]['members']), 2)
        self.assertGreater(chains[0]['members'][0]['jdbc_fraction_lower'], .7)
        b['object_instance'] += 1
        self.assertFalse(shared_chains([a,b], wakes, [resource(leader)]))

    def test_current_only_evidence_requires_observation_inside_same_sleep(self):
        a, b = wait(1), wait(2)
        wakes = {w['os_tid']: [wake(80)] for w in (a,b)}
        for w in (a, b):
            w.update(source='current', wait_clock_calibrated=False, end_bounds_ns=[80 * MS, 108 * MS], observed_current_ns=[point(70)])
        self.assertTrue(shared_chains([a,b], wakes, [resource(80)]))
        b['observed_current_ns'] = [point(0)]
        self.assertFalse(shared_chains([a,b], wakes, [resource(80)]))
        b['observed_current_ns'] = [point(70)]
        wakes[b['os_tid']][0]['ambiguous_wake'] = True
        self.assertFalse(shared_chains([a,b], wakes, [resource(80)]))

    def test_direct_nested_files_can_explain_different_objects(self):
        a, b = wait(1, name='wait/io/file/sql/binlog'), wait(2, name='wait/io/file/innodb/innodb_log_file', obj=300)
        for w in (a, b):
            w.update(operation='sync', object_name=f'file-{w["object_instance"]}')
        self.assertTrue(direct_chains([a,b]))
        self.assertFalse(direct_chains([a,a]))
        b['start_bounds_ns'] = point(120)
        self.assertFalse(direct_chains([a,b]))

    def test_active_stage_can_restore_parentage_but_only_for_exact_statement(self):
        target = dict(server=dict(thread=8, event=9, start_ps=0, end_ps=10**12),
                      client=dict(session=3), nested=[], jdbc_ns=101*MS, clock_offset_bounds_ns=[0, 1000],
                      server_start_epoch_bounds_ns=point(0), server_end_epoch_bounds_ns=point(1000))
        row = dict(type='wait', name='wait/io/file/sql/binlog', thread=8, event=18, session=3, os_tid=19,
                   object_instance=2, start_ps=9300*MS*1000, parent_type='STAGE', parent_event=12)
        stage = dict(type='thread', thread=8, session=3, statement_event=9, stage_event=12)
        snaps = [dict(started_ns=90*MS, finished_ns=91*MS, rows=[row,stage]),
                 dict(started_ns=175*MS, finished_ns=176*MS, rows=[row,stage])]
        waits = target_waits([target], {}, snaps)
        self.assertEqual(waits[0]['end_bounds_ns'][0], 175*MS)
        self.assertEqual(waits[0]['duration_bounds_ns'][0],84*MS)
        self.assertFalse(waits[0]['wait_clock_calibrated'])
        stage['statement_event'] += 1
        self.assertFalse(target_waits([target], {}, snaps))

    def test_wait_history_uses_only_its_clock_and_rejects_wrong_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            ps = MS * 1000
            origin = 915 * ps
            calibrations = [dict(type='calibration',end_ps=t*ps,sent_ns=t*MS,received_ns=t*MS+500,
                                 wait=dict(end_ps=origin+t*ps,sent_ns=t*MS,received_ns=t*MS+500))
                            for t in (0,200)]
            event = dict(type='event',kind='waits',thread=7,event=2,os_tid=22,object_instance=59,
                         parent_type='STAGE',parent_event=1,start_ps=origin+23*ps,end_ps=origin+105*ps)
            batch = dict(type='batch',from_ps=0,to_ps=200*ps,wait_from_ps=origin,
                         wait_to_ps=origin+200*ps,rows=[event])
            def archive(marked=True):
                rows = [dict(type='setup',wait_clock='sleep_condition' if marked else None), *calibrations,batch]
                (work/'mysql-commits.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))
            archive()
            history = read_history(work,20*MS,120*MS,set())[1]
            self.assertEqual(history[7,2]['start_bounds_ns'], [23*MS,23*MS+500])
            batch['wait_from_ps'] += ps
            archive()
            with self.assertRaisesRegex(ValueError,'批次边界'):
                read_history(work,20*MS,120*MS,set())
            archive(False)
            self.assertFalse(read_history(work,20*MS,120*MS,set())[1])
            old = read_history(work,20*MS,120*MS,{(7,'STAGE',1)})[1][7,2]
            self.assertNotIn('start_bounds_ns',old)

    def test_os_edges_reject_interrupt_context_pid_reuse_and_loss(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            target = dict(run_id='r', round='diagnosis', probe_anchor_ns=0)
            tasks = [dict(host_tid=9,container_tid=1,start_ticks=6),dict(host_tid=20,container_tid=3,start_ticks=9)]
            meta = dict(status='complete',run='r',round='diagnosis',steady_start_ns=0,clock=[
                dict(mono_ns=0,wall_before_ns=0,wall_after_ns=100),
                dict(mono_ns=200*MS,wall_before_ns=200*MS+20,wall_after_ns=200*MS+120)],
                map_before=tasks,map_after=[dict(x) for x in tasks],fd_before={},fd_after={},start_mono_ns=0,
                end_mono_ns=200*MS,lost=0)
            records = [dict(event='sched_switch',ts_ns=20*MS,tid=9,prev_tid=9,next_tid=0,state='S'),
                       dict(event='sched_waking',ts_ns=90*MS,tid=20,target_tid=9,flags='d..2.'),
                       dict(event='sched_switch',ts_ns=91*MS,tid=0,prev_tid=0,next_tid=9,state='R')]
            def read():
                (work/'mysql-chain-os.json').write_text(json.dumps(meta))
                with patch('chain_os.trace_events', return_value=iter(records)):
                    return os_evidence(work, target, 15*MS, 105*MS)
            self.assertEqual(read()[1][1][0]['waker_os_tid'], 3)
            records[1]['flags'] = 'd.H2.'
            self.assertFalse(read()[1])
            records[1]['flags'] = 'd..2.'
            meta['map_after'][1]['start_ticks'] += 1
            self.assertFalse(read()[1])
            meta['lost'] = 1
            with self.assertRaisesRegex(ValueError, '丢失'):
                read()

    def test_crossing_or_reused_fd_needs_independent_file_identity(self):
        res = resource(50)
        self.assertFalse(identifiable_resources([res]))
        named = dict(kind='mysql_file_operation', os_tid=50, operation='sync', object_name='binlog.00008',
                     start_bounds_ns=point(13), end_bounds_ns=point(101))
        proven = identifiable_resources([res, named])
        self.assertEqual(proven[0]['mysql_file_evidence']['object_name'], 'binlog.00008')
        named['os_tid'] = 3
        self.assertEqual(identifiable_resources([res,named]), [named])

    def test_overlapping_os_resources_belong_to_paired_connection_threads(self):
        samples = [dict(server=dict(os_tid=i + 50, event=4, thread=i + 10), client=dict(session=i), jdbc_ns=110*MS,
                        server_start_epoch_bounds_ns=point(10), server_end_epoch_bounds_ns=point(105))
                   for i in (1,2)]
        resources = [resource(i + 50) for i in (1,2)]
        found = direct_os_chains(samples, resources)
        self.assertEqual(found[0]['members'][0]['statement_event'], 4)
        resources[1]['os_tid'] += 1
        self.assertFalse(direct_os_chains(samples, resources))

    def test_full_archive_requires_ready_os_even_without_target_and_preserves_partial_proof(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            def archive(name, rows):
                (work/name).write_text("".join(json.dumps(row) + "\n" for row in rows))
            # 业务锚点与连接锚点彼此相近，关联各自的原始时钟。
            (work/'pool-lease-clock.json').write_text('{"steadyStartNs":2000}')
            window = dict(run_id='r',round='diagnosis',steady_start_ns=0,
                          target=dict(cluster_start_ns=10*MS,cluster_end_ns=130*MS))
            meta = [dict(type='metadata',instance='uuid')]
            for i,name in enumerate(MUTEX + COND):
                meta.extend([dict(type='chain_instrument',name=name,enabled='YES',timed='YES'),
                             dict(type='chain_instance',name=name,object_instance=i+10)])
            setup = dict(type='setup',run='r',round='diagnosis',group_commit_chain=True,rows=meta)
            file_rows = []
            samples = []
            for i in (1, 2):
                file_rows.append(dict(type='event',kind='waits',thread=i+10,session=i,os_tid=i+30,event=20,
                                      name='wait/io/file/sql/binlog',object_name='binlog.00001',operation='sync',
                                      object_instance=20+i,start_ps=20*MS*1000,end_ps=109*MS*1000,
                                      parent_type='STATEMENT',parent_event=10))
                samples.append(dict(status='paired',client=dict(session=i),jdbc_ns=110*MS,clock_offset_bounds_ns=[0,100],
                                    server=dict(thread=i+10,session=i,os_tid=i+30,event=10,start_ps=10*MS*1000,
                                                end_ps=120*MS*1000),
                                    server_end_epoch_bounds_ns=point(120),server_start_epoch_bounds_ns=point(10),nested=[]))
            def history():
                archive('mysql-commits.jsonl',[setup,
                    dict(type='calibration',start_ps=0,end_ps=0,sent_ns=0,received_ns=100),
                    dict(type='calibration',start_ps=150*MS*1000,end_ps=150*MS*1000,sent_ns=150*MS,received_ns=150*MS+100),
                    dict(type='batch',from_ps=0,to_ps=150*MS*1000,rows=file_rows),dict(type='complete')])
            history()
            views = [{**item,'type':'wait'} for item in file_rows]
            archive('mysql-chain-current.jsonl',[
                dict(type='setup',run='r',round='diagnosis',instance='uuid',steady_start_ns=2000,active_only=True),
                dict(type='sample',started_ns=24*MS,finished_ns=25*MS,rows=views),
                dict(type='sample',started_ns=100*MS,finished_ns=101*MS,rows=views),dict(type='complete',samples=2)])
            diag = dict(evidence_sufficient=True,samples=samples,coverage={'gaps':{'waits':[]}})
            got = review_chain(work,window,diag)
            self.assertEqual(got['decision'], 'blind_spot')
            self.assertTrue(got['partial_mysql_chains'])
            missing_target = {**window, 'target':None}
            self.assertEqual(review_chain(work,missing_target,{})['decision'],'blind_spot')
            os_result = (dict(target_inside_capture=True), {}, [], {31,32})
            redo = {'decision':'insufficient', 'evidence_sufficient':False}
            with patch('redo_chain.review_redo', return_value=redo), patch('chain_review.os_evidence', return_value=os_result):
                self.assertEqual(review_chain(work,window,diag)['decision'],'sufficient')
                self.assertEqual(review_chain(work,missing_target,{})['decision'],'insufficient')
            os_result[0]['target_inside_capture'] = False
            with patch('chain_review.os_evidence', return_value=os_result):
                self.assertEqual(review_chain(work,window,diag)['decision'],'insufficient')
            for row in file_rows:
                row.update(name=COND[0],object_instance=89,operation='wait',object_name=None)
            history()
            got = review_chain(work,window,diag)
            self.assertEqual(got['decision'], 'blind_spot')
            self.assertFalse(got['chains'])
            os_result[0]['target_inside_capture'] = True
            redo = {'decision':'candidate', 'evidence_sufficient':False}
            with patch('redo_chain.review_redo', return_value=redo), patch('chain_review.os_evidence', return_value=os_result):
                self.assertEqual(review_chain(work,window,diag)['decision'],'insufficient')
                redo.update(decision='sufficient', evidence_sufficient=True)
                self.assertEqual(review_chain(work,window,diag)['chains'][0]['kind'],'redo_governor_resource_chain')
            with patch('redo_chain.review_redo', return_value=redo) as analyzer, patch(
                    'chain_review.os_evidence', side_effect=ValueError('OS 轨迹丢失事件 17 条')):
                got = review_chain(work,window,diag)
                self.assertTrue(analyzer.call_args.kwargs['allow_partial'])
                self.assertEqual(got['decision'],'blind_spot')

    def test_clock_step_and_absent_target(self):
        rows = [dict(mono_ns=0,wall_before_ns=1000,wall_after_ns=1100),
                dict(mono_ns=1_000_000,wall_before_ns=2_000_000,wall_after_ns=2_000_040)]
        with self.assertRaisesRegex(ValueError, '500'):
            clock_offset({'clock':rows})


if __name__ == '__main__':
    unittest.main()
