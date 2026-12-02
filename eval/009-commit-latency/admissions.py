"""从 009-3 单对归档复核经过时间、实发抢券量、首次收到 HTTP 202 的唯一申请量三种预测。"""

import argparse
from bisect import bisect_left, bisect_right
from datetime import datetime, timezone
from itertools import combinations
import json
from pathlib import Path

import redo_timing
from windows import analyze_window

NS = 1_000_000_000
TOLERANCE = 3 * NS
ARMS = ('half', 'quarter')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def read(path):
    return json.loads(path.read_bytes())


def epoch_ns(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError('HTTP 响应缺少时区')
    delta = stamp - EPOCH
    return (delta.days * 86400 + delta.seconds) * NS + delta.microseconds * 1000


def timelines(rows, db_claims, anchor, warmup_s):
    """实发保留每次起发，202 按请求 ID 取最早回执；数据库核对限于本轮实际发出的请求。"""
    first_202 = {}
    all_ids, warm_success, busy_ids = set(), set(), set()
    sent, warm_busy, busy = [], 0, 0
    for row in rows:
        if row['kind'] != 'claim' or not row['sent']:
            continue
        request = row['request_id']
        if not request:
            raise ValueError('实发抢券缺少请求 ID')
        all_ids.add(request)
        start = round((row['start_s'] - warmup_s) * NS)
        sent.append(start)
        if row['status'] == 202:
            # reply_at 是驱动收到完整响应后的 UTC 墙钟。源文件顺序可能与完成顺序不同。
            when = epoch_ns(row['reply_at']) - anchor
            if request not in first_202 or when < first_202[request]:
                first_202[request] = when
            if start < 0:
                warm_success.add(request)
        elif row['status'] == 503 and isinstance(row.get('body'), dict) and row['body'].get('code') == 'BUSY':
            busy += 1
            busy_ids.add(request)
            warm_busy += start < 0
    sent.sort()
    accepted = sorted(first_202.values())
    acknowledged = set(first_202)
    database = all_ids.intersection(db_claims)
    crosscheck = {'unique_sent_ids': len(all_ids), 'unique_202_ids': len(acknowledged),
                  'unique_database_ids_of_sent': len(database), 'unique_202_and_database': len(acknowledged & database),
                  'unique_202_missing_database': len(acknowledged - database),
                  'unique_database_without_202': len(database - acknowledged),
                  'busy_only_ids_in_database': len((busy_ids - acknowledged) & database),
                  'matched': database == acknowledged}
    summary = {'total_sent': len(sent), 'warmup_sent': bisect_left(sent, 0),
               'total_http_503_busy': busy, 'warmup_http_503_busy_by_request_start': warm_busy,
               'unique_202_for_requests_started_in_warmup': len(warm_success),
               'unique_202_received_before_steady': bisect_left(accepted, 0), 'database': crosscheck}
    return {'sent': sent, 'first_202': accepted}, summary


def count_bounds(times, when):
    return [bisect_left(times, when[0]), bisect_right(times, when[1])]


def prediction(times, count):
    """从第 n 笔至下一笔之间累计值不变；半臂事件有时间括界时包含所有可能的 n。"""
    lo, hi = count
    if not 0 < lo <= hi < len(times):
        return None
    return [times[lo - 1], times[hi]]


def seconds(span):
    return [n / NS for n in span]


def comparison(half, quarter, clocks, *, valid_db=True):
    """用全误差带判定吻合与排除，只有与所有其他预测可区分时才给单一解释。"""
    counts = {arm: {name: count_bounds(seq, window) for name, seq in clocks[arm].items()}
              for arm, window in zip(ARMS, (half, quarter))}
    predictions = {'elapsed': half, **{name: prediction(seq, counts['half'][name])
                                       for name, seq in clocks['quarter'].items()}}
    results = {}
    for name, interval in predictions.items():
        if interval is None:
            results[name] = {'classification': 'not_covered'}
            continue
        residual = [quarter[0] - interval[1], quarter[1] - interval[0]]
        fit = 'overlaps_tolerance_edge'
        if -TOLERANCE <= residual[0] and residual[1] <= TOLERANCE:
            fit = 'within'
        elif residual[0] > TOLERANCE or residual[1] < -TOLERANCE:
            fit = 'outside'
        relative_pct = None
        if interval[0] > 0:
            relative_pct = [100 * (quarter[0] - interval[1]) / interval[1],
                            100 * (quarter[1] - interval[0]) / interval[0]]
        results[name] = {'prediction_steady_s': seconds(interval), 'observed_minus_prediction_s': seconds(residual),
                         'relative_error_pct_of_predicted_elapsed': relative_pct, 'classification': fit}
    comparisons = {}
    for a, b in combinations(predictions, 2):
        x, y = predictions[a], predictions[b]
        apart = None if x is None or y is None else max(0, y[0] - x[1], x[0] - y[1])
        comparisons[a + '_vs_' + b] = {'gap_s': None if apart is None else apart / NS,
                                         'distinguishable': apart is not None and apart > 2 * TOLERANCE}
    fits = [k for k, v in results.items() if v['classification'] == 'within']
    unique = None
    if len(fits) == 1 and valid_db:
        candidate = fits[0]
        resolvable = all(v['distinguishable'] for key, v in comparisons.items() if candidate in key.split('_vs_'))
        if resolvable and all(value['classification'] == 'outside' for name, value in results.items() if name != candidate):
            unique = candidate
    return {'half_event_steady_s': seconds(half), 'quarter_event_steady_s': seconds(quarter),
            'counts_at_events': counts, 'predictions': results, 'pairwise': comparisons, 'tolerance_s': TOLERANCE/NS,
            'database_crosscheck_matched': valid_db, 'unique_supported_prediction': unique}


def analyze(archive, pair_number):
    schedule = read(archive / 'schedule.json')
    directory = f'pair-{pair_number:02d}'
    if schedule.get('experiment') != '009-3' or schedule.get('pair') != directory:
        raise ValueError('归档实验或配对编号不符')
    pair = archive / directory
    batch = read(pair/'report/batch-summary.json')
    if int((pair/'exit.status').read_text()) != 0 or batch['status'] != 'completed' or batch['stop_reason']:
        raise ValueError('本对缺少正常完成的批次回执')
    official = read(archive/'review.json')
    indexed = [row['template'] for row in batch['attempts']]
    if sorted(indexed) != sorted(ARMS) or official.get('pair_number', 1) != pair_number:
        raise ValueError('两臂或冻结结果身份不符')
    clocks, summaries = {}, {}
    events = {'commit_cluster': {}, 'first_redo_rename': {}}
    unresolved = {}
    for row in batch['attempts']:
        arm = row['template']
        trial = pair/'report'/row['directory']
        work = trial/'report'/arm
        if int((trial/'exit.status').read_text()) or row['retry'] or not row['business_passed']:
            raise ValueError(f'{arm} 原始试次没有业务合格的退出回执')
        window = analyze_window(work)
        anchor = window['steady_start_ns']
        saved = official['arms'][arm]['window']
        if (window['run_id'], window['round'], anchor, window['target']) != (
                saved['run_id'], saved['round'], saved['steady_start_ns'], saved['target']):
            raise ValueError(f'{arm} 独立计算的目标窗口与冻结结果不符')
        config = read(trial/'input-plan.json')
        clocks[arm], summaries[arm] = timelines(read(work/'responses.json'), read(work/'database.json')['claims'],
                                                anchor, config['measurement']['warmup_seconds'])
        if window['target'] and official['comparison'].get('common_fingerprints'):
            t = window['target']['cluster_start_ns'] - anchor
            events['commit_cluster'][arm] = [t, t]
        else:
            unresolved.setdefault('commit_cluster', {})[arm] = '本对缺少共同已证等待指纹或目标慢窗'
        sent = [t / NS for t in clocks[arm]['sent']]
        from_s = config['observation'].get('group_commit_window_start_s', 115)
        redo = redo_timing.measure(work, window, sent, from_s=from_s)
        stored = official['independent_redo_recycling_comparison'][arm]
        if (redo['decision'], redo.get('first_rename_epoch_ns')) != (stored['decision'], stored.get('first_rename_epoch_ns')):
            raise ValueError(f'{arm} 原始目录事件与冻结结果不符')
        if redo['decision'] == 'measured':
            events['first_redo_rename'][arm] = [t - anchor for t in redo['first_rename_epoch_ns']]
        else:
            unresolved.setdefault('first_redo_rename', {})[arm] = redo.get('reason')
    valid_db = all(a['database']['matched'] for a in summaries.values())
    outcome = {key: (comparison(w['half'], w['quarter'], clocks, valid_db=valid_db)
                     if set(w) == set(ARMS) else {'unresolved': unresolved[key]}) for key, w in events.items()}
    return {'experiment': '009-3', 'pair': pair_number,
            'registration': 'exploratory_after_pair_1' if pair_number == 1 else 'specified_before_pair_2',
            'units': 'seconds relative to steady start', 'arms': summaries, 'outcomes': outcome}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    parser.add_argument('--pair', type=int, choices=(1, 2, 3), required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    result = analyze(args.archive, args.pair)
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + '\n')
