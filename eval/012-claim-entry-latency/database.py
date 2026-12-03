"""把同会话的受理 INSERT、慢 COMMIT、P_S 等待和内核唤醒连接到申请号。"""

from bisect import bisect_left
from collections import defaultdict

from chain_review import review_chain, stable_span
from diagnosis import PAIR, coverage, timed_sample

MS = 1_000_000


class Inserts:
    def __init__(self, records, gaps):
        self.clocks = {r["end_ps"]:r for r in records if r["type"] == "calibration"}
        self.bounds = sorted(self.clocks)
        self.sessions = defaultdict(list)
        self.gaps = list(gaps)
        self.children = defaultdict(list)
        self.captured = set()
        for batch in records:
            if batch["type"] != "batch":
                continue
            a, b = batch["from_ps"], batch["to_ps"]
            if batch.get("claim_inserts"):
                self.captured.add(b)
            else:
                self.gaps.append(dict(kind="statements", from_ps=a, to_ps=b))
            for row in batch["rows"]:
                if row["type"] != "event":
                    continue
                if row["kind"] == "claim_insert":
                    if not batch.get("claim_inserts") or not a < row["end_ps"] <= b:
                        raise ValueError("INSERT 不在已采集语句水位内")
                    offsets = PAIR["align"](self.clocks[a], self.clocks[b])
                    if offsets:
                        self.sessions[row["session"]].append((row, offsets))
                elif row["kind"] in ("waits", "stages"):
                    self.children[row["thread"], row["parent_type"], row["parent_event"]].append(row)

    def split(self, r):
        spans = [s for s in r.get("dependency_spans", ()) if s["name"] == "INSERT voucherx.claim_request"]
        post = r.get("post_detail", {})
        if (len(spans) != 1 or not post.get("session") or "jdbc_ms" not in post
                or post["status"] == "inconsistent_server"):
            return dict(status="missing_insert_span_or_write_session")
        span, = spans
        a, b = span["start_ns"], span["end_ns"]
        client = dict(startNs=a, endNs=b, session=post["session"], succeeded=True)
        status, match = PAIR["match"](client, self.sessions[client["session"]], self.clocks, self.bounds, self.gaps)
        base = dict(status=status, session=client["session"], jdbc_span=span["span"], jdbc_bounds_ns=[a,b])
        if match is None:
            return base
        event, (low, high) = match
        if ((post["status"] == "paired" and (event["thread"] != post["server_thread"] or event["event"] >= post["server_event"]))
                or event["errors"] or event["affected"] != 1 or b > post["start_ns"] + PAIR["CLIENT_CLOCK_MARGIN_NS"]):
            return dict(base, status="statement_identity_mismatch")
        s, e = event["start_ps"], event["end_ps"]
        # 如果长语句跨批次，各批都须有可兼容的校时，不能把结束批的偏移向前外推。
        i, j = bisect_left(self.bounds, s), bisect_left(self.bounds, e)
        if i < 1 or j >= len(self.bounds):
            return dict(base, status="outside_capture")
        for k in range(i, j + 1):
            offsets = PAIR["align"](self.clocks[self.bounds[k-1]], self.clocks[self.bounds[k]])
            if not offsets or self.bounds[k] not in self.captured:
                return dict(base, status="clock_or_capture_gap")
            low, high = max(low, offsets[0]), min(high, offsets[1])
        low, high = max(low*1000, a*1000-s), min(high*1000, b*1000-e)
        stamp = r["insert_ns"]*1000
        if low > high or e <= s or stamp > b*1000 or stamp < (a-PAIR["CLIENT_CLOCK_MARGIN_NS"])*1000:
            return dict(base, status="clock_mismatch")
        ranges = []
        for off in (low, high):
            # 将库内取时至 JDBC 返回按同一个偏移切段。结果上下界来自同一对端点。
            server_start, server_end = s+off, e+off
            ranges.append((max(0, server_start-stamp), max(0, server_end-max(stamp,server_start)),
                           b*1000-max(stamp,server_end)))
        children = list(self.children[event["thread"], "STATEMENT", event["event"]])
        for stage in tuple(children):
            if stage["kind"] == "stages":
                children.extend(self.children[event["thread"], "STAGE", stage["event"]])
        return dict(base, status="paired", thread=event["thread"], event=event["event"], server_ps=[s,e],
                    server_ms=(e-s)/1e9, offset_bounds_ps=[low,high], db_timestamp_ns=r["insert_ns"],
                    server_end_epoch_ns=[(e+low)//1000, -(-(e+high)//1000)],
                    split_ms={name:[min(x)/1e9,max(x)/1e9] for name,x in
                              zip(("before_server","remaining_in_mysql","after_server_to_jdbc"),zip(*ranges))},
                    children=[dict(kind=v["kind"], name=v["name"], event=v["event"], parent=v["parent_event"],
                                   ms=(v["end_ps"]-v["start_ps"])/1e9) for v in children],
                    history_gaps=sorted({g["kind"] for g in self.gaps if g["from_ps"] < e and s < g["to_ps"]}))


def select_cluster(samples, targets):
    best, rank = None, None
    for target in targets:
        a, b = target["server_start_epoch_bounds_ns"][1], target["server_end_epoch_bounds_ns"][0]
        nearby = [r for r in samples if r["server_start_epoch_bounds_ns"][1] < b and
                  a < r["server_end_epoch_bounds_ns"][0]]
        for moment in sorted({max(a, r["server_start_epoch_bounds_ns"][1]) for r in nearby}):
            group = [r for r in nearby if r["server_start_epoch_bounds_ns"][1] <= moment < r["server_end_epoch_bounds_ns"][0]]
            if target not in group:
                continue
            n = len({r["client"]["session"] for r in group})
            score = n, target["jdbc_ns"], -moment
            if rank is None or score > rank:
                best, rank = (target, group, moment), score
    return best


def proven_resources(report):
    """只投影 009 已证实的成员，保留重叠下界。同类多条旁证取最大单项。"""
    resources = defaultdict(dict)

    def record(session, statement, name, ns):
        if ns > 0:
            evidence = resources[session, statement]
            evidence[name] = max(ns/MS, evidence.get(name, 0))

    if report["decision"] != "sufficient":
        return resources
    for chain in report["chains"]:
        kind = chain["kind"]
        if kind == "overlapping_direct_file_operations":
            for wait in chain["waits"]:
                a, b = stable_span(wait)
                record(wait["session"], wait["statement_event"], wait["name"]+"/"+wait["operation"], b-a)
        elif kind == "overlapping_direct_os_intervals":
            for m in chain["members"]:
                record(m["session"], m["statement_event"], m["resource"]["kind"], m["duration_lower_ns"])
        elif kind == "shared_object_waker_resource":
            resource = chain["leader_resource"]
            cause = resource.get("name", resource["kind"]) + "/" + str(resource.get("operation") or resource["kind"])
            for m in chain["members"]:
                record(m["wait"]["session"], m["wait"]["statement_event"], cause, m["overlap_lower_ns"])
        elif kind == "redo_governor_resource_chain":
            redo = report["redo"]
            if redo["evidence_sufficient"]:
                for m in redo["chains"][-1]["members"]:
                    if m["session"] in redo["confirmed_sessions"]:
                        record(m["session"], m["statement"], "redo_directory_sync", m["directory_overlap_ns"])
    return resources


def commit_chain(work, folder, anchor, offsets, mysql, clocks, request_ids):
    rows = [timed_sample(s) for s in mysql["samples"] if s["status"] == "paired" and s["client"]["succeeded"]
            and s["server_ns"] >= s["jdbc_ns"] * .5]
    targets = [s for s in rows if s["client"]["stage"] == "CLAIM_WRITE" and s["client"]["requestId"] in request_ids]
    cluster = select_cluster(rows, targets)
    if not cluster:
        return dict(decision="insufficient", reason="无可校时的受理慢请求提交", candidate_requests=len(request_ids))
    target, group, moment = cluster
    start = min(r["client"]["startNs"] for r in group)
    end = max(r["client"]["endNs"] for r in group)
    window = dict(run_id=work.parent.parent.name, round=work.name, steady_start_ns=anchor, current_offsets_s=list(offsets),
                  target=dict(cluster_start_ns=start, cluster_end_ns=end))
    members = [dict(request=r["client"]["requestId"], stage=r["client"]["stage"], session=r["client"]["session"],
                    thread=r["server"]["thread"], event=r["server"]["event"], jdbc_ms=r["jdbc_ns"]/MS) for r in group]
    diagnosis = dict(samples=group, evidence_sufficient=len({m["session"] for m in members}) >= 2,
                     coverage=coverage(mysql, clocks, start, end))
    report = review_chain(folder, window, diagnosis, history_work=work)
    direct = proven_resources(report)
    for m in members:
        m["resource_lower_ms"] = direct.get((m["session"], m["event"]), {})
    return dict(target_request=target["client"]["requestId"], simultaneous_at_ns=moment, members=members,
                search_requests=len(request_ids), **report)
