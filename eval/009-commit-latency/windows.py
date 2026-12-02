"""从全量业务回执定位三秒慢窗，关联采到的 JDBC、MySQL、JVM 与消费端时间线。"""

import argparse
from bisect import bisect_left
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path
import re
from runpy import run_path
import sys

EVAL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(EVAL.parent / 'scripts/eval'))
from evidence import epoch_seconds, percentile, write_json

previous = run_path(str(EVAL / '008-consumer-concurrency/compare-008-2.py'))
commit_clusters = previous['commit_clusters']
read = previous['read']
NS = 1_000_000_000
WIDTH = 3
SAFEPOINT = re.compile(r'^\[([^]]+)\].*\[safepoint\].*\bTotal:\s*(\d+) ns')


def business_seconds(folder, report):
    """按原申请的实际起发归属稳态秒，累计实发量则计入预热和每一次发送。"""
    warmup, duration = report['measurement']['warmup_seconds'], report['duration']
    first, sent = {}, []
    for row in read(folder / 'responses.json'):
        if row['kind'] == 'claim' and row['sent']:
            offset = row['start_s']
            sent.append(offset)
            key = row['request_id']
            first[key] = min(first.get(key, offset), offset)
    seconds = [[] for _ in range(duration)]
    pairs = read(folder / 'confirmation-pairs.json')['paired_ms']
    for key, ms in pairs.items():
        if warmup <= first[key] < warmup + duration:
            seconds[int(first[key] - warmup)].append(ms)
    durations = [ms for bucket in seconds for ms in bucket]
    p99 = percentile(durations)
    if len(durations) != report['db_accepted_of_sent'] or p99 != report['terminal_p99_ms']:
        raise ValueError(f'{folder} 稳态受理数或终态 P99 与逐笔回执不符')
    return seconds, sorted(sent), p99


def hot_window(seconds, p99):
    """严格超过整窗 P99 的请求数最多的三秒窗，同数时取最早的窗口。"""
    counts = [sum(ms > p99 for ms in values) for values in seconds]
    if len(counts) < WIDTH or not any(counts):
        return None
    return max(range(len(counts) - WIDTH + 1), key=lambda i: sum(counts[i:i + WIDTH]))


def safepoints(path):
    """统一日志的毫秒墙钟标记是 safepoint 结束时刻，Total 给出完整纳秒时长。"""
    events = []
    lines = tagged = 0
    if not path.exists():
        return events, {'status': 'missing_file', 'tagged': 0, 'parsed': 0}
    with path.open() as stream:
        for line in stream:
            lines += 1
            if '[safepoint]' not in line:
                continue
            tagged += 1
            if match := SAFEPOINT.search(line):
                stamp = re.sub(r'([+-]\d\d)(\d\d)$', r'\1:\2', match[1])
                try:
                    end = int(epoch_seconds(stamp) * NS)
                except ValueError:
                    continue
                events.append((end - int(match[2]), end))
    if not lines:
        status = 'empty_file'
    elif tagged != len(events):
        status = 'unparsed_safepoint_rows'
    else:
        status = 'parsed' if tagged else 'no_safepoint_rows'
    return events, {'status': status, 'tagged': tagged, 'parsed': len(events)}


def observations(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def wait_intervals(samples, start, end):
    """保留每对相邻快照的查询起止。全库计数仅在相邻两次都有读数且无重置时作差。"""
    intervals = []
    for left, right in zip(samples, samples[1:]):
        if left['started_ns'] >= end or right['observed_ns'] <= start:
            continue
        previous, current = ({item['event']: item for item in (sample.get('mysql_detail') or [])
                              if item['type'] == 'wait_counter'} for sample in (left, right))
        deltas = {}
        for name in sorted(previous.keys() | current.keys()):
            before, after = previous.get(name), current.get(name)
            delta = None
            if before and after:
                count = after['count'] - before['count']
                time = after['time_ps'] - before['time_ps']
                if min(count, time) >= 0:
                    delta = {'count': count, 'time_ps': time}
            deltas[name] = delta
        intervals.append({'previous_query_ns': [left['started_ns'], left['observed_ns']],
                          'current_query_ns': [right['started_ns'], right['observed_ns']], 'deltas': deltas})
    return intervals


def queue_samples(rows):
    samples = []
    for row in rows:
        data = row.get('data') or {}
        if row['status'] != 200 or not data.get('ready') or len(data['queues']) != 8:
            continue
        queues = data['queues']
        activity = data['activity']
        sample = {'at_ns': data['localAtMs'] * 1_000_000, 'callbacks': activity['callbacks'],
                  'full_ns_cumulative': activity['fullNanos'],
                  'waiting': max(0, sum(q['cached'] - q['callbacks'] for q in queues)),
                  'pool_waiters': data['pools']['ordinary']['pending'], 'broker_not_pulled': None}
        if len(data.get('brokerQueues') or []) == len(queues):
            sample['broker_query_ns'] = [data['brokerStartedMs'] * 1_000_000, data['brokerObservedMs'] * 1_000_000]
            sample['broker_not_pulled'] = sum(max(0, q['maxOffset'] - q['brokerPullOffset']) for q in data['brokerQueues'])
        samples.append(sample)
    return samples


def context(start, end, queues, db, pauses):
    inside = [sample for sample in queues if start <= sample['at_ns'] < end]
    overlaps = [{'start_ns': a, 'end_ns': b, 'overlap_ns': min(b, end) - max(a, start)}
                for a, b in pauses if a < end and b > start]
    return {'queue_samples': inside,
            'queue_before': next((q for q in reversed(queues) if q['at_ns'] < start), None),
            'queue_after': next((q for q in queues if q['at_ns'] >= end), None),
            'mysql_file_wait_intervals': wait_intervals(db, start, end), 'safepoints': overlaps}


def commit_event(cluster):
    start, end, rows = cluster
    intervals = [{'start_ns': a, 'end_ns': b, 'session': session, 'stage': stage} for a, b, session, stage in rows]
    # 固定 1 ms 描述同时返回现象，保留所有明细供其他粒度重算。
    returns = sorted((b, session) for _, b, session, _ in rows)
    left = 0
    counts = Counter()
    best = (0, 0, 0)
    for right, (at, session) in enumerate(returns):
        counts[session] += 1
        while at - returns[left][0] > 1_000_000:
            expired = returns[left][1]
            counts[expired] -= 1
            if not counts[expired]:
                del counts[expired]
            left += 1
        if len(counts) > best[0]:
            best = (len(counts), left, right + 1)
    densest = returns[best[1]:best[2]]
    return {'cluster_start_ns': start, 'cluster_end_ns': end,
            'sessions': len({item['session'] for item in intervals}), 'intervals': intervals,
            'longest_commit_ms': max((b - a) / 1e6 for a, b, _, _ in rows),
            'returns_within_1ms': {'sessions': sorted({session for _, session in densest}),
                                   'first_ns': densest[0][0], 'last_ns': densest[-1][0]}}


def analyze_window(folder: Path) -> dict:
    folder = folder.resolve()
    report = read(folder / 'steady-summary.json')
    origin = int(Decimal(report['start_at_epoch']) * NS)
    lease = read(folder / 'pool-leases.json')
    if folder.name != report['round'] or abs(lease['steadyStartNs'] - origin) > 5_000_000:
        raise ValueError(f'{folder} 轮名或连接池计时锚点与稳态回执不符')
    seconds, sent, p99 = business_seconds(folder, report)
    clusters = commit_clusters(lease['tails'], origin, origin + len(seconds) * NS)
    result = {'round': report['round'], 'run_id': folder.parent.parent.name, 'steady_start_ns': origin,
              'lease_steady_start_ns': lease['steadyStartNs'], 'p99_ms': p99, 'steady_paired': sum(map(len, seconds)),
              'steady_tail': sum(ms > p99 for values in seconds for ms in values), 'claim_rate': report['claim_rate'],
              'consumer': report['consumer'], 'sampled_clusters': len(clusters), 'target': None,
              'business_window': None, 'controls': {'before': None, 'after': None}}
    index = hot_window(seconds, p99)
    if index is None:
        return result
    queues = queue_samples(observations(folder / 'grant-diagnostics.jsonl'))
    db = observations(folder / 'mysql-waits.jsonl')
    pauses, pause_coverage = safepoints(folder / 'jvm-pauses.log')
    result['probe_samples'] = {'jvm_safepoints': pause_coverage, 'queue_samples': len(queues),
                               'mysql_snapshots': len(db)}

    def overlapping(i):
        begin = origin + i * NS
        return [c for c in clusters if c[0] < begin + WIDTH * NS and c[1] > begin]

    def summarize(i):
        begin = origin + i * NS
        end = begin + WIDTH * NS
        durations = [ms for bucket in seconds[i:i + WIDTH] for ms in bucket]
        return {'window_start_s': i, 'start_ns': begin, 'end_ns': end, 'paired': len(durations),
                'above_p99': sum(ms > p99 for ms in durations), 'p99_ms': percentile(durations),
                **context(begin, end, queues, db, pauses)}

    result['business_window'] = summarize(index)
    hits = overlapping(index)
    if not hits:
        return result
    # 选有最长单次提交的相交事件，同耗时时按事件起点升序。
    chosen = max(hits, key=lambda c: max(b - a for a, b, _, _ in c[2]))
    start, end, _ = chosen
    offset = report['measurement']['warmup_seconds'] + (start - origin) / NS
    result['target'] = {'window_start_s': index, 'start_ns': origin + index * NS,
                        'end_ns': origin + (index + WIDTH) * NS, **commit_event(chosen),
                        'cumulative_sent': bisect_left(sent, offset), 'event_context': context(start, end, queues, db, pauses)}
    # 两侧各留满三秒保护邻近的恢复过程，在稳态内找最近的等宽无多会话事件窗口。
    for side, candidates in [('before', range(index - 2 * WIDTH, -1, -1)),
                             ('after', range(index + 2 * WIDTH, len(seconds) - WIDTH + 1))]:
        ref = next((i for i in candidates if not overlapping(i) and any(seconds[i:i + WIDTH])), None)
        if ref is not None:
            result['controls'][side] = summarize(ref)
    return result


def historical(raw):
    """逐个核对正式轮和已发表慢窗，按归档中保存的目录解析重试结果。"""
    frozen = read(raw / 'analysis.json')['slow_windows']
    if len(frozen) != 12 or {(r['pair'], r['n']) for r in frozen} != {(i, n) for i in range(1, 7) for n in (18, 20)}:
        raise ValueError('008-3 六对正式慢窗索引不完整')
    output = []
    for old in frozen:
        parts = Path(old['work']).parts
        folder = raw.joinpath(*parts[parts.index('008-3') + 1:])
        relative = folder.relative_to(raw)
        receipt = read(raw / relative.parts[0] / 'execution.json')
        if (receipt['pair'], receipt['status'], receipt['exit_status']) != (old['pair'], 'completed', 0):
            raise ValueError(f'{folder} 不属于正式配对')
        result = analyze_window(folder)
        target, details = result['target'], old['fixed_window_details']
        if (not target or result['consumer'] != old['n'] or result['claim_rate'] != old['rate'] or
                result['p99_ms'] != old['p99'] or target['window_start_s'] != old['worst3']['start'] or
                target['cumulative_sent'] != details['cumulative_sent'] or
                target['cluster_start_ns'] - result['lease_steady_start_ns'] != round(details['cluster_start'] * NS) or
                target['cluster_end_ns'] - result['lease_steady_start_ns'] != round(details['cluster_end'] * NS)):
            raise ValueError(f'{folder} 逐笔复算与 008-3 归档的位置、计数或耗时不符')
        output.append({'pair': old['pair'], 'source': str(folder.relative_to(raw)), **result})
    return {'source_batch': '008-3', 'rounds': output}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--round', type=Path, help='单轮稳态回执所在目录')
    source.add_argument('--history', type=Path, help='008-3 原始归档目录')
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    result = historical(args.history.resolve()) if args.history else analyze_window(args.round)
    write_json(args.out, result)


if __name__ == '__main__':
    main()
