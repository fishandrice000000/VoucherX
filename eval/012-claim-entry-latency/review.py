"""按 012-2 冻结的分母、同峰对照和跨组同号，离线复核两类尾部。"""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "011-ordinary-pool"), str(HERE.parent / "009-commit-latency")]
import entry_review
from chain_os import trace_events
from database import Inserts, commit_chain
from diagnosis import timed_sample
from group_review import rebuild, match_commit, overlaps_with_condition
from java_waits import read_waits, match_waits
from entry_capture import check_receipt, peak_windows
from scheduler import Scheduler

MS = 1_000_000


def scheduler_parts(r, scheduler, insert):
    detail = r.get("pre_detail", {})
    if detail.get("status") != "measured":
        return {"status":detail.get("status", "missing")}
    if scheduler is None:
        return {"status":"window_unavailable"}
    p = r["probe"]
    tid = detail["native_tid"]
    segments = {}
    def add(name, a, b):
        if a < b:
            segments[name] = scheduler.segment(tid, a, b)

    add("filter_to_reservation", r["arrived_ns"], r["reserved_ns"])
    add("filter_to_first_dependency", r["arrived_ns"], r["first_ns"])
    wall = entry_review.epoch(p["clock_at"])
    ticks = [tuple(map(int, p[name].split(","))) for name in entry_review.TICKS]
    for name, left, right in zip(("before_auth", "auth", "auth_to_pool", "borrow", "pool_to_jdbc"), ticks, ticks[1:]):
        # 收紧到所有 Java 时钟括界内都属于该调用的子区间。
        add(name, wall + left[3]-int(p["clock_before_ns"]), wall + right[0]-int(p["clock_after_ns"]))
    last = r["arrived_ns"]
    for s in r.get("dependency_spans", ()):
        if s["start_ns"] < r["arrived_ns"] or s["start_ns"] >= r["reserved_ns"]:
            continue
        add("before_"+s["span"], last, s["start_ns"])
        add(s["span"], s["start_ns"], min(s["end_ns"], r["reserved_ns"]))
        last = max(last, s["end_ns"])
    add("last_dependency_to_reservation", last, r["reserved_ns"])
    if insert.get("status") == "paired":
        add("insert_server_end_to_jdbc_end", insert["server_end_epoch_ns"][1], insert["jdbc_bounds_ns"][1])
    return dict(status="measured", segments=segments)


def delta(row, peer, phase):
    if not peer:
        return dict(status="missing_control")
    excess = row["phases_ms"][phase] - peer["phases_ms"][phase]
    a, b = row["root_detail"], peer["root_detail"]
    bounds = {}
    if phase == "pre":
        def states(x):
            return x["scheduler"].get("segments", {}).get("filter_to_reservation", {})
        sa, sb = states(a), states(b)
        if sa.get("status") == sb.get("status") == "measured":
            for key in sa["lower_ms"]:
                lo, hi = sa["lower_ms"][key], sb["lower_ms"][key]
                bounds[key] = [lo-hi-sb["unknown_ms"], lo+sa["unknown_ms"]-hi]
    if phase == "post":
        # 对照未测到同种资源时，其整个 JDBC 都是该资源时间的安全上界。
        control_jdbc = peer["post_detail"].get("jdbc_ms")
        if control_jdbc is not None:
            for cause, lower in a.get("commit_resource_lower_ms", {}).items():
                bounds[cause] = [lower - control_jdbc, row["post_detail"]["jdbc_ms"]]
        ia, ib = a["insert"], b["insert"]
        if ia["status"] == ib["status"] == "paired":
            for name, (lo,hi) in ia["split_ms"].items():
                other = ib["split_ms"][name]
                bounds[name] = [lo-other[1], hi-other[0]]
        pa, pb = row["post_detail"], peer["post_detail"]
        if pa["status"] == pb["status"] == "paired":
            extra = pa["server_ms"]-pb["server_ms"]
            bounds["mysql_commit"] = [extra,extra]
    return dict(phase_excess_ms=excess, measured_excess_ms=bounds,
                unexplained_after_each_ms={k:max(0,excess-max(0,lo)) for k,(lo,_) in bounds.items()},
                majority=[k for k,(lo,_) in bounds.items() if excess > 0 and lo >= excess/2])


def augment(result, arms, locations, mysql, records, focus=None):
    work = locations["diagnostic"]
    config = entry_review.read(work / "app-config.json")
    windows = peak_windows(config["stages"])
    anchor = entry_review.read(work / "pool-lease-clock.json")["steadyStartNs"]
    for arm, folder in locations.items():
        actual = entry_review.read(folder / "app-config.json")
        check_receipt(folder, actual, arm)
    cases = arms["diagnostic"]
    if focus and not any(r["id"] == focus and r["phase"] == "post" and r["tail"] for r in cases.values()):
        raise ValueError("--focus 需要诊断臂写后段最长的尾部申请号")
    selected = {obj["id"] for row in result["requests"] if row["arm"] == "diagnostic"
                for obj in (row["slow"],row["ordinary"],row["detailed_ordinary"]) if obj}
    selected.update(row["same_request_other_arm"]["id"] for row in result["requests"]
                    if row["arm"] == "reference" and row["same_request_other_arm"])
    inserts = Inserts(records, mysql["coverage_gaps"])
    wait_causes = config["observation"].get("wait_causes", False)
    waits = read_waits(work / "claim-waits.jfr") if wait_causes else {}
    commits = {(s["server"]["session"], s["server"]["event"]):timed_sample(s) for s in mysql["samples"]
               if wait_causes and s["status"] == "paired" and s["client"]["stage"] == "CLAIM_WRITE"}
    peaks = []
    for peak,(left,right) in enumerate(windows,1):
        folder = work / "entry-windows" / f"peak-{peak}"
        items = [cases[k] for k in sorted(selected) if cases[k]["peak"] == peak]
        scheduler = None
        status = {"peak":peak, "offsets_s":[left,right]}
        try:
            meta = entry_review.read(folder / "mysql-chain-os.json")
            if (meta["run"], meta["round"], meta["steady_start_ns"], meta["scheduled_start_epoch_ns"],
                    meta["scheduled_duration_s"]) != (work.parent.parent.name, work.name, anchor, anchor+left*10**9, right-left):
                raise ValueError("内核记录身份或时间窗不符")
            tids = {r["pre_detail"]["native_tid"] for r in items if r["pre_detail"].get("status") == "measured"}
            if wait_causes:
                tids.update(int(r["probe"]["tid"]) for r in items if r.get("probe"))
            scheduler = Scheduler(meta, trace_events(folder), tids)
            status.update(scheduler="complete", offset_ns=scheduler.offset)
        except (OSError, KeyError, ValueError) as exc:
            status.update(scheduler="unavailable", reason=str(exc))
        if wait_causes and scheduler:
            index, status["group_event_counts"] = rebuild(trace_events(folder), meta)
            before = {(v["container_tid"], v["host_tid"], v["start_ticks"]) for v in meta["map_before"]}
            host = {v["container_tid"]:v["host_tid"] for v in meta["map_after"]
                    if (v["container_tid"], v["host_tid"], v["start_ticks"]) in before}
        for r in items:
            insert = inserts.split(r)
            r["root_detail"] = dict(insert=insert, scheduler=scheduler_parts(r,scheduler,insert),
                                    dependencies=r.get("dependency_spans",[]),
                                    edges_ns={k:r[k] for k in ("arrived_ns","reserved_ns","insert_ns","confirmed_ns") if k in r})
            if wait_causes:
                root, post = r["root_detail"], r["post_detail"]
                tid = int(r["probe"]["tid"]) if r.get("probe") else None
                labels = r.get("log_threads", {})
                probe_thread = labels.get("claim_entry_probe")
                root["wait_thread_labels"] = labels
                spans = {}
                if tid and tid > 0 and probe_thread and probe_thread == labels.get("claim_entry_outcome") and "reserved_ns" in r:
                    spans["pre_reservation"] = (r["arrived_ns"], r["reserved_ns"])
                if (tid and tid > 0 and probe_thread and probe_thread == labels.get("claim_acceptance_confirmed")
                        and "end_ns" in post and "confirmed_ns" in r):
                    spans["commit_to_confirm"] = (post["end_ns"], r["confirmed_ns"])
                root["java_waits"] = {k:match_waits(waits, scheduler, tid, a, b)
                                      for k,(a,b) in spans.items() if a < b}
                sample = commits.get((post.get("session"), post.get("server_event")))
                if scheduler and sample and sample.get("server_start_epoch_bounds_ns"):
                    root["group_commit"] = match_commit(index, host.get(sample["server"].get("os_tid")), sample, scheduler.offset)
                    root["group_commit"]["condition_file_overlaps"] = overlaps_with_condition(
                        root["group_commit"], post["children"], scheduler.offset)
                else:
                    root["group_commit"] = dict(status="missing_server_or_kernel_identity")
        targets = {r["id"] for r in items if r["tail"] and r["phase"] == "post" and r["post_detail"]["status"] == "paired"
                   and (not focus or r["id"] == focus)}
        status["commit_chain"] = commit_chain(work, folder, anchor, (left,right), mysql, inserts.clocks, targets)
        for m in status["commit_chain"].get("members", []):
            target = cases.get(m["request"])
            if target and "root_detail" in target and m["stage"] == "CLAIM_WRITE":
                post = target["post_detail"]
                if (m["session"], m["event"]) == (post.get("session"), post.get("server_event")):
                    target["root_detail"]["commit_resource_lower_ms"] = m["resource_lower_ms"]
        peaks.append(status)
    counts, statuses = Counter(), Counter()
    for row in result["requests"]:
        if row["arm"] != "diagnostic":
            other = row["same_request_other_arm"]
            if other:
                other["root_detail"] = cases[other["id"]]["root_detail"]
            continue
        for name in ("slow","ordinary","detailed_ordinary"):
            obj = row[name]
            if obj:
                obj["root_detail"] = cases[obj["id"]]["root_detail"]
        r = cases[row["slow"]["id"]]
        if r["phase"] in ("pre","post"):
            peer = row["detailed_ordinary"]
            row["root_comparison"] = delta(r, cases[peer["id"]] if peer else None, r["phase"])
            counts[(r["phase"], "all_tail_cases")] += 1
            root = r["root_detail"]
            sched = root["scheduler"]
            status = sched.get("segments", {}).get("filter_to_reservation", sched)["status"]
            statuses[r["phase"], "scheduler", status] += 1
            statuses[r["phase"], "insert", root["insert"]["status"]] += 1
            statuses[r["phase"], "commit", r["post_detail"]["status"]] += 1
            for name in row["root_comparison"].get("majority", ()):
                counts[(r["phase"], name)] += 1
    result["repeated_stage_explanation_for_both"] = result.pop("repeated_explanation_for_both")
    result.update(experiment="012-3" if wait_causes else "012-2", peak_evidence=peaks,
                  detail_status_counts=[dict(phase=p, probe=k, status=s, count=n) for (p,k,s),n in sorted(statuses.items())],
                  diagnostic_counts={phase:{k:n for (p,k),n in counts.items() if p == phase} for phase in ("pre","post")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pair", type=Path)
    parser.add_argument("--supplement", type=Path, action="append", default=[])
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--focus", help="复核指定写后尾部申请所在的并发提交簇")
    parser.add_argument("--diagnostic-round", type=int, choices=(1, 2), help="012-3 组内的诊断轮")
    args = parser.parse_args()
    if args.diagnostic_round and args.db.exists():
        parser.error("012-3 每次复核须指定全新 DuckDB，避免两轮同名数据混用")
    def extend(result, arms, locations, mysql, records):
        augment(result, arms, locations, mysql, records, args.focus)
    result = entry_review.review(args.pair, args.db, args.supplement, experiment="012-3" if args.diagnostic_round else "012-2",
                                 diagnostic_round=args.diagnostic_round, augment=extend)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, allow_nan=False)
        stream.write("\n")


if __name__ == "__main__":
    main()
