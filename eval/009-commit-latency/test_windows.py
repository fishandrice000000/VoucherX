"""验证慢窗、参照与远端采样边界的离线口径。"""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from windows import NS, analyze_window, commit_event, hot_window, wait_intervals


class WindowTest(unittest.TestCase):
    def test_earliest_tie_and_strict_threshold(self):
        self.assertEqual(1, hot_window([[2], [2], [9], [9], [2]], 2))
        self.assertIsNone(hot_window([[2], [2], [2]], 2))

    def test_file_counter_reset_and_missing_snapshot(self):
        def sample(start, count):
            row = {'started_ns': start, 'observed_ns': start + 2}
            if count is not None:
                row['mysql_detail'] = [{'event': 'redo', 'type': 'wait_counter', 'count': count, 'time_ps': 10 * count}]
            return row

        snapshots = [sample(i, n) for i, n in [(0, 3), (10, 5), (20, None), (30, 6), (40, 1)]]
        intervals = wait_intervals(snapshots, 4, 40)
        self.assertEqual(intervals[0]['previous_query_ns'], [0, 2])
        self.assertEqual(intervals[0]['current_query_ns'], [10, 12])
        self.assertEqual([i['deltas']['redo'] for i in intervals], [{'count': 2, 'time_ps': 20}, None, None, None])

    def test_concentrated_returns_count_distinct_sessions(self):
        rows = [(0, 1_000_000, 1, 'A'), (0, 1_000_001, 1, 'A'), (0, 1_999_999, 2, 'A'), (0, 3_000_000, 3, 'A')]
        result = commit_event((0, 3_000_000, rows))
        self.assertEqual(result['sessions'], 3)
        self.assertEqual(result['returns_within_1ms']['sessions'], [1, 2])
        exact = commit_event((0, 2_000_000, [(0, 1_000_000, 1, 'A'), (0, 2_000_000, 2, 'A')]))
        self.assertEqual(exact['returns_within_1ms']['sessions'], [1, 2])

    def test_round_context_and_negative_controls(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp) / 'attempt' / 'report' / 'reference'
            folder.mkdir(parents=True)
            # 所有秒均有 10 笔，只有第 9 秒的两笔超过 P99；共有三个同分候选窗。
            responses, durations = [], {}
            for i in range(210):
                offset = i / 10
                key = str(i)
                responses.append({'kind': 'claim', 'request_id': key, 'start_s': offset, 'sent': True})
                durations[key] = 20 if i in (100, 101) else 1
            (folder / 'responses.json').write_text(json.dumps(responses))
            (folder / 'confirmation-pairs.json').write_text(json.dumps({'paired_ms': durations}))
            origin = 10 * NS
            report = {'measurement': {'warmup_seconds': 1}, 'duration': 20, 'round': 'reference',
                      'consumer': 18, 'claim_rate': 10, 'start_at_epoch': '10',
                      'terminal_p99_ms': 1, 'db_accepted_of_sent': 200}
            (folder / 'steady-summary.json').write_text(json.dumps(report))
            a, b = origin + 9 * NS, origin + 9 * NS + 100_000_000
            lease = {'steadyStartNs': origin, 'tails': {'9': [
                {'session': i, 'stage': 'CLAIM_WRITE', 'commits': [[a, b]]} for i in [5, 7]]}}
            (folder / 'pool-leases.json').write_text(json.dumps(lease))
            for name in ['grant-diagnostics.jsonl', 'mysql-waits.jsonl']:
                (folder / name).write_text('')
            (folder / 'jvm-pauses.log').write_text('[1970-01-01T00:00:19.101+0000][1s][info][safepoint] Total: 3000000 ns\n')
            result = analyze_window(folder)
            self.assertEqual(result['target']['window_start_s'], 7)
            self.assertEqual(result['target']['cumulative_sent'], 100)
            self.assertEqual(result['target']['event_context']['safepoints'][0]['overlap_ns'], 2_000_000)
            self.assertEqual([ref['window_start_s'] for ref in result['controls'].values()], [1, 13])
            self.assertEqual(result['probe_samples']['mysql_snapshots'], 0)
            lease['tails'].clear()
            (folder / 'pool-leases.json').write_text(json.dumps(lease))
            self.assertIsNone(analyze_window(folder)['target'])


if __name__ == '__main__':
    unittest.main()
