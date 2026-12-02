"""用可控双时钟验证 redo 采集节拍、连接复用、缺失回执与零值。"""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import redo_lsn as lsn


class Fixture:
    def __init__(self):
        self.now = 1_800_000_000 * lsn.NS
        self.stopped = False
        self.delay = lsn.NS // 1000
        self.fail_files = False

    def is_set(self):
        return self.stopped

    def wait(self, seconds):
        self.now += round(seconds * lsn.NS)
        return self.stopped

    def query(self, sql):
        self.now += self.delay
        if sql == lsn.STATUS_SQL:
            return [json.dumps({'name': k, 'value': 'OK' if k.endswith('resize_status') else '0'}).encode()
                    for k in lsn.COUNTERS]
        if sql != lsn.FILES_SQL:
            raise AssertionError(sql)
        if self.fail_files:
            raise TimeoutError('test timeout')
        return [b'{"file_id":0,"path":"./#innodb_redo/#ib_redo0","start_lsn":0,"end_lsn":2048}']


class RedoLsnTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name) / 'run1/report/half'
        self.work.mkdir(parents=True)
        self.plan = self.work.parent.parent / 'input-plan.json'
        self.plan.write_text(json.dumps({'observation': {'redo_lsn': True, 'group_commit_chain': True},
                                         'measurement': {'warmup_seconds': 90}}))
        self.io = Fixture()
        self.observer = lsn.RedoLsnObserver(self.work, 90)
        self.metadata = dict(type='metadata', instance='uuid', session=14, version='8.0.46')
        self.anchor = self.io.now + 92 * lsn.NS
        (self.work / 'mysql-commits.jsonl').write_text(json.dumps(
            {'run': 'run1', 'round': 'half', 'rows': [self.metadata]}) + '\n')
        p = patch.object(lsn.time, 'time_ns', side_effect=lambda: self.io.now)
        p.start()
        self.addCleanup(p.stop)
        p = patch.object(lsn.time, 'monotonic_ns', side_effect=lambda: self.io.now - 1000 * lsn.NS)
        p.start()
        self.addCleanup(p.stop)

    def rows(self):
        return [json.loads(l) for l in self.observer.path.read_text().splitlines()]

    def review(self):
        return lsn.review(self.work, 'run1', 'half', self.anchor)

    def capture(self):
        self.observer.start(self.io, self.metadata)
        (self.work / 'pool-lease-clock.json').write_text(json.dumps({'steadyStartNs': self.anchor}))
        self.observer.wait_for_history(self.io, self.io, 255)
        self.observer.finish()

    def test_baseline_and_separate_query_bounds_across_all_scheduled_slots(self):
        self.capture()
        rows = self.rows()
        baseline = rows[1]
        self.assertEqual(baseline['status']['data']['innodb_redo_log_current_lsn'], 0)
        self.assertEqual(baseline['files']['data'][0]['start_lsn'], 0)
        self.assertLess(baseline['status']['started_ns'], baseline['status']['finished_ns'])
        self.assertLessEqual(baseline['status']['finished_ns'], baseline['files']['started_ns'])
        self.assertLess(baseline['files']['started_ns'], baseline['files']['finished_ns'])
        self.assertEqual(baseline['files']['start_clock']['mono_ns'] + 1000*lsn.NS,
                         baseline['files']['started_ns'])
        result = self.review()
        self.assertEqual(result['decision'], 'complete', result)
        self.assertTrue(result['baseline_before_warmup'])
        self.assertEqual((result['target_samples'], result['target_empty_slots']), (60, 0))
        self.assertGreater(result['before_target_samples'], 35)
        self.assertEqual(result['max_start_gap_ms'], 500)

    def test_shifted_window_must_match_frozen_plan(self):
        self.observer = lsn.RedoLsnObserver(self.work, 90, 124)
        self.capture()
        self.assertEqual(self.review()['decision'], 'incomplete')
        plan = json.loads(self.plan.read_text())
        plan['observation']['group_commit_window_start_s'] = 124
        self.plan.write_text(json.dumps(plan))
        report = self.review()
        self.assertEqual((report['window_steady_s'], report['target_samples']), ([124, 154], 60))

    def test_history_work_skips_missed_slots_without_retroactive_timestamps(self):
        self.observer.start(self.io, self.metadata)
        (self.work / 'pool-lease-clock.json').write_text(json.dumps({'steadyStartNs': self.anchor}))
        self.io.now = self.anchor + 115 * lsn.NS
        self.observer.wait_for_history(self.io, self.io, 1)
        self.io.now += 2 * lsn.NS
        self.observer.wait_for_history(self.io, self.io, 29)
        self.observer.finish()
        result = self.review()
        self.assertGreaterEqual(result['target_empty_slots'], 3)
        self.assertGreaterEqual(result['max_start_gap_ms'], 2000)
        self.assertEqual(result['decision'], 'complete')

    def test_failed_second_query_preserves_status_and_failed_bounds(self):
        self.io.fail_files = True
        with self.assertRaisesRegex(RuntimeError, 'test timeout'):
            self.observer.start(self.io, self.metadata)
        row = self.rows()[-1]
        self.assertIn('data', row['status'])
        self.assertIn('connection_error', row['files'])
        self.assertLess(row['files']['started_ns'], row['files']['finished_ns'])
        self.assertEqual(self.review()['decision'], 'incomplete')

    def test_review_detects_wrong_session_missing_fields_and_late_baseline(self):
        self.capture()
        original = self.rows()
        for mutation in ('missing_status','session','late_baseline','early_end'):
            with self.subTest(mutation=mutation):
                rows = json.loads(json.dumps(original))
                if mutation == 'missing_status':
                    del rows[1]['status']['data'][lsn.COUNTERS[0]]
                elif mutation == 'session':
                    rows[0]['session'] += 1
                elif mutation == 'late_baseline':
                    rows[1]['files']['finished_ns'] = self.anchor
                else:
                    rows.pop()
                self.observer.path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
                self.assertEqual(self.review()['decision'], 'incomplete')

    def test_incomplete_file_or_status_cannot_be_used_as_a_sample(self):
        with self.assertRaises(ValueError):
            lsn.status_values([{'name':lsn.COUNTERS[0], 'value':0}])
        with self.assertRaises(ValueError):
            lsn.file_ranges([])
        with self.assertRaises(ValueError):
            lsn.file_ranges([{'file_id':0,'path':'#ib_redo0_tmp','start_lsn':0,'end_lsn':2048}])


if __name__ == '__main__':
    unittest.main()
