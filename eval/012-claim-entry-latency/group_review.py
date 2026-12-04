"""按队列、通知链和 THD 本次进入 ordered_commit 的记录重建提交组。"""

from collections import defaultdict
import re

from group_probe import NEXT_OFFSET


def rebuild(events, meta):
    orders, active, notify, operations, syscalls = {}, {}, {}, {}, {}
    queues = defaultdict(list)
    by_tid = defaultdict(list)
    found = defaultdict(int)
    before, after = meta["group_file_ids"]
    stable = {fd:row for fd, row in before.items() if after.get(fd) == row}
    for row in events:
        name, tid, ts = row["event"], row["tid"], row["ts_ns"]
        if not name.startswith("vx_"):
            op = operations.get(tid)
            if op is None:
                continue
            if name in ("sys_enter_fdatasync", "sys_enter_fsync"):
                syscalls[tid] = dict(name=name[10:], start_ns=ts, fd=row.get("fd"))
            elif tid in syscalls:
                call = syscalls[tid]
                if name == "ext4_sync_file_enter":
                    call["inode"] = (row.get("dev"), row.get("ino"))
                elif name == "ext4_sync_file_exit":
                    call["ext4_ok"] = call.get("inode") == (row.get("dev"), row.get("ino")) and row.get("ret") == 0
                elif name == "sys_exit_" + call["name"]:
                    syscalls.pop(tid)
                    file = stable.get(str(call["fd"]))
                    if (file and row.get("ret") == 0 and call.get("ext4_ok")
                            and tuple(file[1:]) == call["inode"]):
                        op["files"].append(dict(call, path=file[0], end_ns=ts))
            continue
        found[name] += 1
        fields = {k:int(v, 0) for k,v in re.findall(r"\b(\w+)=(0x[0-9a-fA-F]+|[0-9]+)\b", row["detail"])}
        if name == "vx_order":
            if fields.get("thd"):
                orders[fields["thd"]] = (tid, ts)
        elif name in ("vx_flush", "vx_sync", "vx_sync_alt"):
            phase = "flush" if name == "vx_flush" else "sync"
            active.pop((tid, phase), None)
            head, tail, count = fields.get("head"), fields.get("tail_slot"), fields.get("count")
            if head and tail and count:
                group = dict(phase=phase, leader_tid=tid, dequeue_ns=ts, head=head, tail=tail-NEXT_OFFSET,
                             count=count, operation=None)
                queues[head].append(group)
                active[tid, phase] = group
        elif name in ("vx_engine_begin", "vx_bin_begin", "vx_engine_end", "vx_bin_end"):
            phase = "flush" if "engine" in name else "sync"
            group = active.get((tid, phase))
            if group and fields.get("head") == group["head"]:
                if name.endswith("begin"):
                    operations[tid] = dict(begin_ns=ts, files=[])
                else:
                    op = operations.pop(tid, None)
                    syscalls.pop(tid, None)
                    if op:
                        group["operation"] = dict(op, end_ns=ts)
        elif name == "vx_notify":
            notify[tid] = dict(head=fields.get("head"), stage=fields.get("stage"), members=[], begin_ns=ts)
        elif name == "vx_member" and tid in notify:
            thd = fields.get("thd")
            notify[tid]["members"].append((thd, fields.get("next"), orders.pop(thd, None)))
        elif name == "vx_broadcast" and tid in notify:
            batch = notify.pop(tid)
            members = batch["members"]
            ids = [m[0] for m in members]
            if (not ids or batch["stage"] != 0 or fields.get("stage") != 0 or ids[0] != batch["head"]
                    or len(set(ids)) != len(ids) or [m[1] for m in members] != ids[1:] + [0]):
                for thd in ids:
                    queues.pop(thd, None)
                continue
            for i, thd in enumerate(ids):
                for g in queues.pop(thd, ()):
                    subset = members[i:i+g["count"]]
                    if (len(subset) != g["count"] or subset[-1][0] != g["tail"]
                            or g["dequeue_ns"] > batch["begin_ns"]):
                        continue
                    # 短窗边缘遗漏的成员身份保持未知，只有目标自身的本次入口可以连接会话。
                    evidence = dict(g, notifying_tid=tid, notification_ns=ts, members=[m[0] for m in subset])
                    for member, _, order in subset:
                        if order and order[1] <= g["dequeue_ns"]:
                            by_tid[order[0]].append((order[1], member, evidence))
    return by_tid, dict(found)


def match_commit(index, host_tid, sample, offset):
    """仅接受确定落在同会话服务端 COMMIT 里的本次入口和完成通知。"""
    a, b = sample["server_start_epoch_bounds_ns"][1], sample["server_end_epoch_bounds_ns"][0]
    lo, hi = offset
    matches = [(start, thd, group) for start, thd, group in index.get(host_tid, ())
               if start + lo - 1000 >= a and group["notification_ns"] + hi + 1000 <= b]
    if not matches:
        return dict(status="missing_group")
    if len({(start, thd) for start,thd,_ in matches}) != 1:
        return dict(status="ambiguous_transaction")
    phases = [g["phase"] for _,_,g in matches]
    if len(set(phases)) != len(phases):
        return dict(status="ambiguous_group")
    return dict(status="matched", host_tid=host_tid, ordered_ns=matches[0][0], thd=matches[0][1],
                groups=[g for _,_,g in matches])


def overlaps_with_condition(group_match, children, offset):
    """同组 leader 同步与目标会话 COND_done 重叠的下界，按成员保留证据。"""
    results = []
    for group in group_match.get("groups", ()):
        for file in (group["operation"] or {}).get("files", ()):
            left = file["start_ns"] + offset[1] + 1000
            right = file["end_ns"] + offset[0] - 1000
            for wait in children:
                if (wait["kind"] != "waits" or not wait["name"].endswith("::COND_done")
                        or "start_bounds_ns" not in wait):
                    continue
                ns = min(right, wait["end_bounds_ns"][0]) - max(left, wait["start_bounds_ns"][1])
                if ns > 0:
                    results.append(dict(phase=group["phase"], dequeue_ns=group["dequeue_ns"],
                                        leader_tid=group["leader_tid"], path=file["path"], fd=file["fd"],
                                        syscall_start_ns=file["start_ns"], wait_event=wait["event"], lower_ms=ns/1e6))
    return results
