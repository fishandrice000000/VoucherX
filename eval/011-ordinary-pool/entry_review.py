"""复核 011-2 一对 40 档的抢券入口、线程计数与受理写服务端提交。"""

import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path
import re
from runpy import run_path
from statistics import mean
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts/eval"))
from evidence import KEY_VALUE, epoch_seconds, percentile
from run_011 import ENTRY_ORDER, WAIT_ORDER, PLAN_DIGESTS, read, wait_probe_retry_schedule

NS = 1_000_000_000
MS = 1_000_000
PHASES = ("to_filter", "pre", "to_insert", "post", "to_reply")
TICKS = ("filter", "scan_start", "scan_end", "borrow_start", "borrow_end", "first_jdbc")
CONTEXT = re.compile(r'\btrace_id=(\w+) span_id=(\w+)')
COMMIT = run_path(str(HERE.parent / "005-grant-latency/commit-review.py"))
SAFEPOINTS = run_path(str(HERE.parent / "009-commit-latency/windows.py"))["safepoints"]
OTEL = HERE.parent / "otel-analysis"
sys.path.insert(0, str(OTEL))


def epoch(iso):
    return int(epoch_seconds(iso) * NS)


def collect_business(work, *, wait_causes=False):
    """总体只按客户端实际起发挑选，缺少阶段证据的请求仍留在原分母。"""
    peaks = [p for p in read(work / "steady-summary.json")["stage_results"] if p["role"] == "burst"]
    if len(peaks) != 3:
        raise ValueError("缺少冻结三峰")
    items = {}
    for r in read(work / "responses.json"):
        if r["kind"] != "claim" or not r["sent"]:
            continue
        for i, p in enumerate(peaks, 1):
            if p["start_seconds"] <= r["start_s"] < p["end_seconds"]:
                ident = r["request_id"]
                if ident in items:
                    raise ValueError("重复的高峰申请号 " + ident)
                items[ident] = dict(id=ident, peak=i, user=r["user"], at_s=r["start_s"],
                                    http_ms=(r["done_s"] - r["start_s"]) * 1000,
                                    sent_ns=epoch(r["sent_at"]), reply_ns=epoch(r["reply_at"]) if r["reply_at"] else None,
                                    status=r["status"])
    q = percentile(x["http_ms"] for x in items.values())
    for i, p in enumerate(peaks, 1):
        group = [r for r in items.values() if r["peak"] == i]
        if len(group) != 4900 or abs(percentile(r["http_ms"] for r in group) - p["entry_p99_ms"]) > 1e-6:
            raise ValueError(f"峰 {i} 分母或入口 P99 与业务回执不符")
        lo, hi = (percentile((r["http_ms"] for r in group), prob) for prob in (.25, .75))
        for r in group:
            r.update(tail=r["http_ms"] > q, central=lo <= r["http_ms"] <= hi)
    claims = read(work / "database.json")["claims"]
    for k, r in items.items():
        if c := claims.get(k):
            if c["user"] != r["user"]:
                raise ValueError(f"{k} 客户端和主库账号不同")
            r["insert_ns"] = int(Decimal(c["accepted_at"]) * NS)
    with (work / "app.log").open() as stream:
        for line_no, line in enumerate(stream, 1):
            if not any(event in line for event in ('event="claim_entry_probe"', 'outcome="NEW_RESERVATION"',
                                                   'event="claim_acceptance_confirmed"')):
                continue
            fields = dict(KEY_VALUE.findall(line))
            r = items.get(fields.get("claim_request_id"))
            if r is None:
                continue
            event = fields["event"]
            if wait_causes:
                label = re.search(r"\s---\s+\[([^\]]+)\]", line)
                if label:
                    r.setdefault("log_threads", {})[event] = label[1]
            if event == "claim_entry_probe":
                if "probe" in r:
                    raise ValueError(f"重复的入口探针 {r['id']}")
                r["probe"] = dict(fields, line=line_no)
            elif event == "claim_entry_outcome" and fields.get("outcome") == "NEW_RESERVATION":
                if "reserved_ns" in r or int(fields["user_id"]) != r["user"]:
                    raise ValueError(f"预占身份或行数错误 {r['id']}")
                r.update(arrived_ns=epoch(fields["arrived_at"]), reserved_ns=epoch(line.split()[0]), reserve_line=line_no)
                r["trace"], r["entry_span"] = CONTEXT.search(line).groups()
            elif event == "claim_acceptance_confirmed" and fields["first_acceptance"] == "true":
                if "confirmed_ns" in r:
                    raise ValueError(f"重复的首次确认 {r['id']}")
                r.update(confirmed_ns=epoch(fields["confirmed_at"]), confirm_line=line_no,
                         confirm_context=CONTEXT.search(line).groups())
    for r in items.values():
        times = [r.get(k) for k in ("sent_ns", "arrived_ns", "reserved_ns", "insert_ns", "confirmed_ns", "reply_ns")]
        r["phase"] = "unclassified"
        if r["status"] == 202 and None not in times:
            if (r["trace"], r["entry_span"]) != r["confirm_context"]:
                raise ValueError(f"{r['id']} 预占和首次确认不在同一入口 span")
            r["phases_ms"] = {name: (b - a) / MS for name, a, b in zip(PHASES, times, times[1:])}
            r["phase"] = max(PHASES, key=r["phases_ms"].get)
    return q, items


def entry_spans(db, arms, *, extended=False):
    """按实际入口及其后代连接业务表，逐笔区分读事务提交和受理 INSERT 后的提交。"""
    import duckdb
    with duckdb.connect(str(db), read_only=True) as conn:
        cursor = conn.execute((OTEL / "queries/claim-entry-dependencies.sql").read_text())
        dep = defaultdict(list)
        for block in iter(lambda: cursor.fetchmany(8192), []):
            for arm, _, ident, trace, root, confirm, span, name, scope, a, b in block:
                r = arms.get(arm, {}).get(ident)
                if r and r.get("confirm_context") == (trace, root) and r["confirmed_ns"] == confirm:
                    if span == root:
                        r["sampled_http"] = True
                    else:
                        dep[arm, ident].append((a, b, name, scope, span))
    for (arm, ident), spans in dep.items():
        r = arms[arm][ident]
        if "phases_ms" not in r:
            continue
        first = spans[0]
        ops = [s for s in spans if s[2] == "INSERT voucherx.claim_request"]
        if len(ops) != 1:
            continue
        insert, = ops
        redis = [s for s in spans if "lettuce" in s[3] and s[0] < insert[0]]
        if len(redis) != 1 or redis[0][2] != "EVALSHA":
            continue
        # 预占之后，受理写事务还会对活动行加共享锁。首轮点查只取 Redis 预占之前。
        reads = [s[2] for s in spans if s[0] < redis[0][0] and s[2].startswith("SELECT ")]
        if reads != ["SELECT voucherx.claim_request", "SELECT voucherx.coupon_activity"] or first[0] < r["arrived_ns"]:
            continue
        if extended:
            r["dependency_spans"] = [dict(name=s[2], span=s[4], start_ns=s[0], end_ns=s[1])
                                     for s in spans if s[0] <= redis[0][0] or s == insert]
        r["first_ns"] = first[0]
        r["first_span"] = first[4]
        r["first_operation"] = first[2]
        r["first_ms"] = (first[0] - r["arrived_ns"]) / MS
        commits = [s for s in spans if (s[2], s[3]) == ("Commit", "MySQL Connector/J")
                   and insert[1] <= s[0] < s[1] <= r["confirmed_ns"]]
        if len(commits) == 1:
            c, = commits
            r["jdbc_trace"] = dict(**(dict(insert_start_ns=insert[0], insert_span=insert[4]) if extended else {}), span=c[4], start_ns=c[0], end_ns=c[1], insert_end_ns=insert[1],
                                   insert_remaining_ms=(insert[1] - r["insert_ns"]) / MS,
                                   insert_to_commit_ms=(c[0] - insert[1]) / MS,
                                   commit_ms=(c[1] - c[0]) / MS, after_commit_ms=(r["confirmed_ns"] - c[1]) / MS)


def interval(left, right):
    """真实业务窗排除两端读数本身，为 CPU 和可运行等待给出保守上下界。"""
    wall = right[0] - left[3]
    error = left[3] - left[0] + right[3] - right[0]
    if wall < 0 or min(left[3] - left[0], right[3] - right[0]) < 0:
        raise ValueError("线程快照顺序错误")
    out = {"wall_ms": wall / MS, "read_uncertainty_ms": error / MS}
    for index, name in [(1, "cpu_ms"), (2, "runqueue_ms")]:
        delta = right[index] - left[index]
        if left[index] >= 0 and 0 <= delta <= wall + error and (index != 2 or right[index] > 0):
            out[name] = [max(0, delta - error) / MS, min(wall, delta) / MS]
    return out


def pre_detail(r, pauses, pause_status):
    p = r.get("probe")
    if not p:
        return {"status": "missing_probe" if r.get("sampled_http") else "unsampled_http"}
    if "first_ns" not in r:
        return {"status": "incomplete_trace", "line": p["line"]}
    if (p["entry_trace"], p["entry_span"], epoch(p["arrived_at"])) != (r["trace"], r["entry_span"], r["arrived_ns"]):
        return {"status": "identity_mismatch"}
    lookup = p.get("auth_lookup", "scan")
    if lookup == "scan":
        if int(p["compared"]) != r["user"] + 1:
            return {"status": "credential_position_mismatch", "line": p["line"]}
    elif lookup == "indexed":
        if p.get("compared") != "1" or p.get("auth_user") != str(r["user"]):
            return {"status": "credential_identity_mismatch", "line": p["line"]}
    else:
        return {"status": "unknown_credential_lookup", "line": p["line"]}
    if int(p["read_lease"]) <= 0:
        return {"status": "missing_first_read", "line": p["line"]}
    try:
        ticks = [tuple(map(int, p[name].split(","))) for name in TICKS]
        if any(len(t) != 4 for t in ticks):
            raise ValueError("线程快照字段数错误")
        parts = {name: interval(a, b) for name, a, b in zip(
            ("before_auth", "auth", "after_auth_to_pool", "pool", "pool_to_jdbc"), ticks, ticks[1:])}
        if int(p["tid"]) < 1:
            for part in parts.values():
                part.pop("runqueue_ms", None)
        # 分段求和，排除内部四次快照开销，避免将探针读 /proc 的时间归给调度。
        whole = {"wall_ms": sum(v["wall_ms"] for v in parts.values())}
        for field in ("cpu_ms", "runqueue_ms"):
            if all(field in v for v in parts.values()):
                whole[field] = [sum(v[field][i] for v in parts.values()) for i in (0, 1)]
        cb, ca = int(p["clock_before_ns"]), int(p["clock_after_ns"])
        requested, acquired = int(p["requested_ns"]), int(p["acquired_ns"])
        if not (ticks[3][3] <= requested <= acquired <= ticks[4][0] and ticks[-1][3] <= cb <= ca):
            raise ValueError("借用或校时顺序错误")
    except (ValueError, TypeError):
        return {"status": "invalid_or_missing_tick", "line": p["line"]}
    wall = epoch(p["clock_at"])
    after = [r["first_ns"] - (wall + ticks[-1][3] - cb), r["first_ns"] - (wall + ticks[-1][3] - ca)]
    # OTel、UTC 和 System.nanoTime 的映射有误差；不把驱动 span 前未被 Java 快照包住的差额归给 CPU。
    leading = [wall + ticks[0][0] - ca - r["arrived_ns"], wall + ticks[0][0] - cb - r["arrived_ns"]]
    compatible = min(leading[1], after[1]) >= -COMMIT["CLIENT_CLOCK_MARGIN_NS"] and ca - cb <= COMMIT["MAX_OFFSET_WIDTH_NS"]
    lo, hi = r["arrived_ns"], r["first_ns"]
    pause_upper = None
    if pause_status in ("parsed", "no_safepoint_rows"):
        pause_upper = min(hi - lo, sum(max(0, min(b-a, min(hi, b+MS) - max(lo, a-MS))) for a,b in pauses)) / MS
    return dict(status="measured" if compatible else "clock_mismatch", line=p["line"], native_tid=int(p["tid"]),
                auth_lookup=lookup, compared=int(p["compared"]), read_lease=int(p["read_lease"]), method=p["first_method"],
                first_span=r["first_span"], first_operation=r["first_operation"], first_ms=r["first_ms"],
                filter_to_jdbc=whole, parts=parts, borrow_ms=(acquired-requested)/MS,
                filter_to_first_tick_ms=[v/MS for v in leading], jdbc_hook_to_span_ms=[v/MS for v in after],
                safepoint_upper_ms=pause_upper)


def post_detail(r, candidates, gaps, wait_markers=(), wait_ends=()):
    """已校准且服务端事件唯一时才拆发送前、服务端和返回后，同线程父子事件单独报告。"""
    if not candidates:
        return {"status": "missing_client"}
    if len(candidates) != 1:
        return {"status": "ambiguous_client"}
    event, = candidates
    c = event["client"]
    a, b = c["startNs"], c["endNs"]
    margin = COMMIT["CLIENT_CLOCK_MARGIN_NS"]
    if (c["session"] <= 0 or not c["succeeded"] or b <= a or a < r["insert_ns"]-margin
            or b > r["confirmed_ns"]+margin):
        return {"status": "identity_or_clock_mismatch"}
    if r.get("probe") and (c.get("entryTrace"), c.get("entrySpan")) != r.get("confirm_context"):
        return {"status": "missing_sampled_commit_identity"}
    if "jdbc_trace" in r:
        driver = r["jdbc_trace"]
        if max(abs(a-driver["start_ns"]), abs(b-driver["end_ns"])) > margin:
            return {"status": "driver_clock_mismatch"}
    result = dict(status=event["status"], session=c["session"], lease=c["lease"], ordinal=c["ordinal"],
                  jdbc_ms=(b-a)/MS, start_ns=a, end_ns=b, sampled_http="entryTrace" in c,
                  insert_to_commit_ms=(a-r["insert_ns"])/MS, commit_to_confirm_ms=(r["confirmed_ns"]-b)/MS)
    if result["status"] != "paired":
        return result
    s = event["server"]
    start, end = s["start_ps"], s["end_ps"]
    # 单一偏移必须同时满足服务端起止都落在 JDBC 内。用整数皮秒收紧两端界限。
    low, high = (v*1000 for v in event["clock_offset_bounds_ns"])
    low, high = max(low, a*1000-start), min(high, b*1000-end)
    if low > high or s["session"] != c["session"]:
        return dict(result, status="inconsistent_server")
    result.update(server_thread=s["thread"], server_event=s["event"], server_ms=(end-start)/1e9,
                  before_server_ms=[(start+v-a*1000)/1e9 for v in (low,high)],
                  after_server_ms=[(b*1000-end-v)/1e9 for v in (high,low)],
                  offset_bounds_ns=event["clock_offset_bounds_ns"],
                  history_gaps=sorted({g["kind"] for g in gaps if g["from_ps"] < end and start < g["to_ps"]}),
                  children=[dict(kind=t["kind"], name=t["name"], thread=t["thread"], event=t["event"],
                                 parent=t["parent_event"], duration_ms=(t["end_ps"]-t["start_ps"])/1e9)
                            for t in event["nested"]])
    for child, detail in zip(event["nested"], result["children"]):
        if child["kind"] == "waits" and wait_markers:
            left = COMMIT["wait_epoch_bounds"](wait_markers, wait_ends, child["start_ps"])
            right = COMMIT["wait_epoch_bounds"](wait_markers, wait_ends, child["end_ps"])
            if left and right and max(left[1] - left[0], right[1] - right[0]) <= COMMIT["MAX_OFFSET_WIDTH_NS"]:
                detail.update(start_bounds_ns=left, end_bounds_ns=right)
    return result


def comparisons(slow, peer, part):
    """只把相对普通请求的正差额归因，下界须覆盖对应慢段增量的一半。"""
    if not peer:
        return {}
    if part == "pre":
        a,b = slow["pre_detail"],peer["pre_detail"]
        if a["status"] != "measured" or b["status"] != "measured":
            return {}
        extra = a["first_ms"]-b["first_ms"]
        values = {}
        for name,x,y,k in (("credential_cpu",a["parts"]["auth"],b["parts"]["auth"],"cpu_ms"),
                           ("runqueue",a["filter_to_jdbc"],b["filter_to_jdbc"],"runqueue_ms")):
            if k in x and k in y:
                values[name] = x[k][0]-y[k][1]
        values["borrow"] = a["borrow_ms"]-b["borrow_ms"]
    else:
        a,b = slow["post_detail"],peer["post_detail"]
        if a["status"] != "paired" or b["status"] != "paired":
            return {}
        extra = a["jdbc_ms"]-b["jdbc_ms"]
        values = dict(mysql=a["server_ms"]-b["server_ms"],
                      before_mysql=a["before_server_ms"][0]-b["before_server_ms"][1],
                      after_mysql=a["after_server_ms"][0]-b["after_server_ms"][1])
    phase_extra = slow["phases_ms"][part]-peer["phases_ms"][part]
    # 同时检查窄段和整个业务慢段，避免把普通波动当成该笔主要原因。
    qualifying = [k for k,v in values.items() if extra > 0 and phase_extra > 0
                  and v > max(extra, phase_extra)/2]
    return dict(component_excess_ms=extra, phase_excess_ms=phase_extra, excess_lower_ms=values,
                remaining_excess_ms_by_component={k: max(0, phase_extra - max(0, v)) for k, v in values.items()},
                explains_majority=qualifying)


def choose_controls(rows, *, detailed):
    """同峰同账号十分位，取中间 50% 中起发最近者，只有详细配对限制采样资格。"""
    pools = defaultdict(list)
    for r in rows.values():
        if r["central"] and not r["tail"] and "phases_ms" in r and (not detailed or "first_ns" in r and "probe" in r):
            pools[r["peak"],(r["user"]-1)//7000].append(r)
    matched = {}
    for r in sorted((r for r in rows.values() if r["tail"]), key=lambda r: r["at_s"]):
        if detailed:
            has_pre = r["phase"] == "pre" and "probe" in r and "first_ns" in r
            has_post = r["phase"] == "post" and "jdbc_ms" in r.get("post_detail", {})
            if not (has_pre or has_post):
                continue
        candidates = pools[r["peak"],(r["user"]-1)//7000]
        if candidates:
            pos = min(range(len(candidates)), key=lambda i:(abs(r["at_s"]-candidates[i]["at_s"]), candidates[i]["id"]))
            matched[r["id"]] = candidates.pop(pos)
    return matched


def shown(r):
    keys = ("id", "peak", "user", "at_s", "http_ms", "tail", "phase", "phases_ms", "trace", "entry_span",
            "reserve_line", "confirm_line", "first_ms", "jdbc_trace", "pre_detail", "post_detail")
    return {k:r[k] for k in keys if k in r} if r else None


def summarize(arms, cutoffs):
    rows, stats, supported = [], {}, defaultdict(set)
    for name, group in arms.items():
        normal = choose_controls(group, detailed=False)
        detailed = choose_controls(group, detailed=True) if name == "diagnostic" else {}
        other = arms["reference" if name == "diagnostic" else "diagnostic"]
        tail = [r for r in group.values() if r["tail"]]
        stats[name] = dict(peak_claims=len(group), http_p99_ms=cutoffs[name], tail=len(tail),
                           peak_http_p99_ms=[percentile(r["http_ms"] for r in group.values() if r["peak"] == p)
                                             for p in (1, 2, 3)],
                           longest=dict(Counter(r["phase"] for r in tail)), groups={})
        for part in ("pre","post"):
            cases = [r for r in tail if r["phase"] == part]
            paired = [r for r in cases if r["id"] in normal]
            stats[name]["groups"][part] = dict(n=len(cases), normal_controls=len(paired),
                phase_ms=mean(r["phases_ms"][part] for r in paired) if paired else None,
                control_phase_ms=mean(normal[r["id"]]["phases_ms"][part] for r in paired) if paired else None,
                sampled_http=sum(bool(r.get("sampled_http")) for r in cases),
                complete_dependencies=sum("first_ns" in r for r in cases),
                detail_status=dict(Counter(r[part+"_detail"]["status"] for r in cases)) if name=="diagnostic" else {})
        for r in tail:
            peer = detailed.get(r["id"])
            contrast = {}
            if name == "diagnostic" and r["phase"] in ("pre","post"):
                contrast = comparisons(r, peer, r["phase"])
                for cause in contrast.get("explains_majority", []):
                    supported[r["phase"],cause].add((r["peak"],r["id"]))
            rows.append(dict(arm=name, slow=shown(r), ordinary=shown(normal.get(r["id"])),
                             detailed_ordinary=shown(peer), same_request_other_arm=shown(other.get(r["id"])),
                             comparison=contrast))
    coverage = {part:{cause:dict(cases=len(ids), peaks=sorted({p for p,_ in ids}))
                      for (phase,cause),ids in supported.items() if phase==part} for part in ("pre","post")}
    enough = all(any(len(v["peaks"])>=2 for v in g.values()) for g in coverage.values())
    return dict(arms=stats, coverage=coverage, repeated_explanation_for_both=enough, requests=rows)


def select_trials(pair, supplements, *, experiment="011-2", diagnostic_round=None):
    """从正式配对和显式补跑回执选出各一轮，保留原轮并核对冻结输入。"""
    schedule = read(pair/"inputs/schedule.json")
    progress = read(pair/"pairs.json")
    if experiment == "012-3":
        if (schedule["experiment"] != experiment or schedule["orders"] != [list(WAIT_ORDER[0])]
                or schedule["max_replacements"] != 0 or len(progress["attempts"]) != 1
                or len(supplements) > 1 or diagnostic_round not in (1, 2)):
            raise ValueError("012-3 需要完整的一参照两诊断及指定的诊断轮序")
        trials = progress["attempts"][0]["trials"]
        chosen = [(pair, trial) for trial in trials]
        if supplements:
            supplement, = supplements
            expected = wait_probe_retry_schedule(pair)
            extra = read(supplement / "inputs/schedule.json")
            receipt = read(supplement / "pairs.json")
            if (extra != expected or receipt["status"] != "completed" or len(receipt["attempts"]) != 1
                    or receipt["completed_single_arm"] != "diagnostic"
                    or receipt["valid_in_completed_pairs"] != {"diagnostic": 1}):
                raise ValueError("012-3 探针二补跑回执或冻结输入不符")
            retry, = receipt["attempts"][0]["trials"]
            chosen[-1] = (supplement, retry)
        elif progress["status"] != "completed" or progress["completed_pairs"] != 1:
            raise ValueError("012-3 缺少完整三轮或有效的探针二补跑")
        if ([t["arm"] for _, t in chosen] != list(WAIT_ORDER[0])
                or len({root / t["directory"] for root, t in chosen}) != 3
                or any(not t["correctness"] or t["invalid"] or not t.get("cleaned_at") for _, t in chosen)):
            raise ValueError("012-3 轮序、计量、正确性或清理回执不完整")
        return [chosen[0], chosen[diagnostic_round]]
    if diagnostic_round is not None:
        raise ValueError("指定诊断轮序需要 012-3")
    if (schedule["experiment"] != experiment or schedule["orders"] != [list(ENTRY_ORDER[0])]
            or schedule["max_replacements"] != 0 or len(progress["attempts"]) != 1):
        raise ValueError(f"需要 {experiment} 正式配对回执")
    completed = progress["status"] == "completed" and progress["completed_pairs"] == 1
    stopped = progress["status"] == "stopped" and progress["stop_reason"] == "pair_retry_budget_exhausted"
    replace_diagnostic = experiment == "012-2" and completed and len(supplements) == 1
    if not ((completed and not supplements) or (stopped and supplements) or replace_diagnostic):
        raise ValueError("需要完整正式配对或有效的单轮补跑")
    original = progress["attempts"][0]["trials"]
    order = ENTRY_ORDER[0]
    if [t["arm"] for t in original] != list(order[:len(original)]):
        raise ValueError("试次轮序不符")
    if any(t["correctness"] is not True or t.get("cleaned_at") is None for t in original):
        raise ValueError("原始试次未通过正确性或清理")
    selected = {t["arm"]: (pair, t) for t in original if not t["invalid"]}
    for supplement in supplements:
        extra = read(supplement/"inputs/schedule.json")
        receipt = read(supplement/"pairs.json")
        arm = extra.get("entry_arm")
        for key in ("experiment", "max_replacements", "cooldown_seconds", "baseline_sha256", "inputs", "artifacts"):
            if extra[key] != schedule[key]:
                raise ValueError(f"补跑的冻结输入不一致 {key}")
        allowed = arm == "diagnostic" if replace_diagnostic else arm in order and arm not in selected
        if (not allowed or extra["orders"] != [[arm]] or receipt["status"] != "completed"
                or receipt["completed_single_arm"] != arm or len(receipt["attempts"]) != 1):
            raise ValueError("单轮补跑回执与缺失组不一致")
        trial, = receipt["attempts"][0]["trials"]
        if trial["arm"] != arm or trial.get("cleaned_at") is None:
            raise ValueError("补跑的实际组或清理回执不符")
        selected[arm] = supplement, trial
    if selected.keys() != set(order):
        raise ValueError("两组均需有有效回执")
    return [selected[arm] for arm in order]


def review(pair, db, supplements=(), *, experiment="011-2", augment=None, diagnostic_round=None):
    """从选定的正式试次定位两臂，临时或缺失的目录不产生结论。"""
    import analyze
    trials = select_trials(pair, supplements, experiment=experiment, diagnostic_round=diagnostic_round)
    arms, cutoffs, locations = {}, {}, {}
    for root, t in trials:
        name = t["arm"]
        if t["invalid"] or not t["correctness"] or t["ordinary_max"] != 40:
            raise ValueError(f"{name} 计量或正确性未通过")
        work = root/t["directory"]/t["worker"]/"report/repeated-burst"
        locations[name] = work
        cfg = read(work/"app-config.json")
        if cfg["logical_sha256"] != PLAN_DIGESTS[128] or cfg["probes"].get("claim_entry_details", False) != (name=="diagnostic"):
            raise ValueError(f"{name} 实际配置与请求计划不符")
        receipt = analyze.prepare(SimpleNamespace(report=work.parent, db=db, run=name, round=work.name))
        m, = receipt["rounds"]
        if (m["sample_rate"] != .05 or m["trace_status"] != "present" or not m["collector_counters_match_file"]
                or m["agent_queue_dropped_spans_reported"] or m["agent_export_error_log_lines"]):
            raise ValueError(f"{name} OTel 采集回执不完整")
        cutoffs[name],arms[name] = collect_business(work, wait_causes=experiment == "012-3")
    if arms["reference"].keys() != arms["diagnostic"].keys() or any(
            (r["user"],r["peak"]) != (arms["diagnostic"][k]["user"],arms["diagnostic"][k]["peak"])
            for k,r in arms["reference"].items()):
        raise ValueError("两轮高峰申请号、账号或峰号不一致")
    if any("probe" in r for r in arms["reference"].values()):
        raise ValueError("参照轮出现入口探针记录")
    entry_spans(db, arms, extended=augment is not None)
    diag = locations["diagnostic"]
    with (diag / "mysql-commits.jsonl").open() as stream:
        records = [json.loads(line) for line in stream]
    markers = COMMIT["wait_markers"](records)
    ends = [marker["end_ps"] for marker in markers]
    mysql = COMMIT["review"](read(diag / "pool-leases.json"), records)
    if augment is None:
        del records
    if mysql["background_sync_timebase"] != "calibrated_wait":
        raise ValueError("诊断轮缺少 WAIT 自身的时钟标记")
    writes = defaultdict(list)
    for event in mysql["samples"]:
        c = event["client"]
        if c["stage"] == "CLAIM_WRITE" and c["requestId"]:
            writes[c["requestId"]].append(event)
    pauses, pause_receipt = SAFEPOINTS(diag/"jvm-pauses.log")
    for r in arms["diagnostic"].values():
        r["pre_detail"] = pre_detail(r, pauses, pause_receipt["status"])
        r["post_detail"] = (post_detail(r, writes[r["id"]], mysql["coverage_gaps"], markers, ends)
                            if "phases_ms" in r else {"status":"missing_business_edges"})
    result = summarize(arms, cutoffs)
    result["business_passed"] = {t["arm"]:t["business_passed"] for _, t in trials}
    result["selected_trial_directories"] = {t["arm"]:str(root/t["directory"]) for root, t in trials}
    result["safepoints"] = pause_receipt
    result["mysql_coverage_gaps"] = mysql["coverage_gaps"]
    diagnostic = arms["diagnostic"].values()
    result["probe_coverage"] = dict(sampled_entries=sum(bool(r.get("sampled_http")) for r in diagnostic),
                                    complete_dependencies=sum("first_ns" in r for r in diagnostic),
                                    entry_records=sum("probe" in r for r in diagnostic),
                                    sampled_without_record=sum(bool(r.get("sampled_http")) and "probe" not in r for r in diagnostic))
    if augment is not None:
        augment(result, arms, locations, mysql, records)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pair", type=Path, help="含 inputs/schedule.json 和 pairs.json 的归档根")
    parser.add_argument("--supplement", action="append", type=Path, default=[], help="一轮有效补跑的归档根，可重复指定")
    parser.add_argument("--db", type=Path, required=True, help="两轮专用的 OTel 离线库")
    parser.add_argument("--out", type=Path, required=True, help="逐笔对照及证据覆盖 JSON")
    args = parser.parse_args()
    result = review(args.pair, args.db, args.supplement)
    args.out.parent.mkdir(parents=True,exist_ok=True)
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2)+"\n")


if __name__ == "__main__":
    main()
