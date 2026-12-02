"""独立于 JDBC 目标窗，在每对预登记的 30 秒内查找唯一一批真实 redo 文件回收。"""

from bisect import bisect_left, bisect_right
from collections import defaultdict
import json
import re

from chain_review import clock_offset
from redo_chain import device_name, directory_identity, load_sidecars


NS = 10**9
BATCH_NS = NS
FROM_S, TO_S = 115, 145
ACTIVE = re.compile(r"#ib_redo[0-9]+")
SPARE = re.compile(r"#ib_redo[0-9]+_tmp")


def ordered_moves(watch, left, right):
    events = watch["events"]
    wd = watch["setup"].get("wd", 1)
    cookies = defaultdict(list)
    for i, row in enumerate(events):
        mask = row["mask"]
        if mask & (0x4000 | 0x8000 | 0x400 | 0x800):
            raise ValueError("目录监听溢出、移动、自删除或失效")
        if row["wd"] != wd:
            raise ValueError("目录事件的 watch descriptor 不符")
        if mask & (0x40 | 0x80):
            if not row["cookie"]:
                raise ValueError("目录改名缺少 cookie")
            cookies[row["cookie"]].append((i, row))
    moves = []
    for cookie, rows in cookies.items():
        if len(rows) != 2 or rows[0][1]["mask"] != 0x40 or rows[1][1]["mask"] != 0x80:
            if any(r["read_mono_ns"] >= left and r["prior_poll_mono_ns"] <= right for _, r in rows):
                raise ValueError("固定窗口内有未配对的 rename cookie")
            continue
        (i, a), (j, b) = rows
        # 同一 rename 的两个记录表示同一次系统操作；跨两次 read 时采用外包络。
        moves.append({"from": a["name"], "to": b["name"], "cookie": cookie, "first": i, "last": j,
                      "bounds": [a["prior_poll_mono_ns"], b["read_mono_ns"]]})
    return sorted(moves, key=lambda m: m["first"])


def recoveries(meta, left, right):
    """完整匹配两步改名，并取每个文件的紧邻库存验证 dev/ino、路径与中间无替换。"""
    watch = meta["rename_observer"]
    moves = ordered_moves(watch, left, right)
    files = meta["redo_samples"]
    pending = {}
    verified = []
    for move in moves:
        src, dst = move["from"], move["to"]
        if ACTIVE.fullmatch(src) and dst == src + "_tmp":
            if dst in pending:
                raise ValueError("同一回收中间名发生多次首步改名")
            pending[dst] = move
            continue
        if not (SPARE.fullmatch(src) and SPARE.fullmatch(dst) and src != dst):
            continue
        first = pending.pop(src, None)
        if move["bounds"][1] < left or (first or move)["bounds"][0] > right:
            continue
        if not first or first["bounds"][0] < left or move["bounds"][1] > right:
            raise ValueError("回收序列缺失首步或跨固定窗口边界")
        before = next((s for s in reversed(files) if s["finished_mono_ns"] <= first["bounds"][0]), None)
        after = next((s for s in files if s["started_mono_ns"] >= move["bounds"][1]), None)
        if not before or not after:
            raise ValueError("缺少该回收前后的完整 inode 库存")
        prior = before["files"].get(first["from"])
        later = after["files"].get(dst)
        if (not prior or not later or dst in before["files"] or first["from"] in after["files"]
                or (prior["dev"], prior["ino"]) != (later["dev"], later["ino"])
                or device_name(prior["dev"]) != meta["device"]):
            raise ValueError("回收前后的文件名或 inode 无法唯一配对")
        permitted = {first["first"], first["last"], move["first"], move["last"]}
        for i, r in enumerate(watch["events"]):
            if (i not in permitted and r["name"] in (first["from"], src, dst) and r["mask"] & 0x3C0
                    and r["read_mono_ns"] >= before["finished_mono_ns"]
                    and r["prior_poll_mono_ns"] <= after["started_mono_ns"]):
                raise ValueError("回收前后取证区间内存在同名文件再次变动")
        verified.append({"dev": meta["device"], "ino": prior["ino"], "names": [first["from"], src, dst],
                         "cookies": [first["cookie"], move["cookie"]], "first_rename_mono_ns": first["bounds"],
                         "last_rename_mono_ns": move["bounds"], "first_record": first["first"],
                         "inventory_brackets_ns": [before["finished_mono_ns"], after["started_mono_ns"]]})
    if any(m["bounds"][1] >= left and m["bounds"][0] <= right for m in pending.values()):
        raise ValueError("固定窗口内有未完成的回收首步")
    return sorted(verified, key=lambda r: r["first_record"])


def unique_batch(events, left, right):
    """先枚举完整事件，再按一秒间隔分组。时序误差可能改变分组时不作判定。"""
    groups = []
    for event in events:
        if groups:
            last = groups[-1]
            earliest = max(r["last_rename_mono_ns"][0] for r in last)
            latest = max(r["last_rename_mono_ns"][1] for r in last)
            gap_low = event["first_rename_mono_ns"][0] - latest
            gap_high = event["first_rename_mono_ns"][1] - earliest
            if gap_low <= BATCH_NS < gap_high:
                raise ValueError("两个回收的计时间隙跨越一秒门槛")
            if gap_high <= BATCH_NS:
                last.append(event)
                continue
        groups.append([event])
    candidates = []
    for group in groups:
        lo = group[0]["first_rename_mono_ns"][0]
        hi = max(r["last_rename_mono_ns"][1] for r in group)
        if lo - left < BATCH_NS or right - hi < BATCH_NS:
            raise ValueError("回收靠近窗口边界，可能属于截断批次")
        if len({r["ino"] for r in group}) < 2:
            continue
        if hi - lo > BATCH_NS:
            raise ValueError("连续回收不能唯一划为一秒内的一批")
        candidates.append(group)
    if len(candidates) != 1:
        raise ValueError(f"固定窗口中有 {len(candidates)} 批符合条件的回收")
    return candidates[0]


def measure(work, window, sent, *, from_s=FROM_S):
    """独立数据库事件只读取目录观测、校准、业务锚点和实发序列。"""
    to_s = from_s + TO_S - FROM_S
    result = {"decision": "unresolved", "search_steady_s": [from_s, to_s], "minimum_distinct_inodes": 2,
              "maximum_batch_span_ns": BATCH_NS}
    try:
        meta = json.loads((work / "mysql-chain-os.json").read_bytes())
        if (meta["status"], meta["run"], meta["round"], meta["steady_start_ns"]) != (
                "complete", window["run_id"], window["round"], window["lease_steady_start_ns"]):
            raise ValueError("采集身份与稳态锚点不符")
        low, high = clock_offset(meta)
        anchor = meta["steady_start_ns"]
        if "scheduled_start_epoch_ns" in meta or from_s != FROM_S:
            if (meta.get("scheduled_start_epoch_ns"), meta.get("scheduled_duration_s")) != (anchor + from_s * NS, to_s - from_s):
                raise ValueError("内核采集计划与本对预登记的窗口不符")
        # max/min 给出在所有偏移下都在固定窗内的区间；更宽外包络用于覆盖与截断检查。
        outer = [anchor + from_s * NS - high, anchor + to_s * NS - low]
        inner = [anchor + from_s * NS - low, anchor + to_s * NS - high]
        status = load_sidecars(work, meta)
        watch = meta.get("rename_observer")
        path = work / "mysql-redo-renames.jsonl"
        with path.open() as stream:
            last = next(reversed(stream.read().splitlines()), "")
        if not watch or not last or json.loads(last)["type"] != "complete":
            raise ValueError(f"目录监听缺少完整回执 {status}")
        setup = watch["setup"]
        if setup["mono_ns"] > outer[0] or watch["end"] < outer[1]:
            raise ValueError("目录监听未覆盖整个预登记窗口")
        if not directory_identity(meta, setup["ino"], meta["device"], *outer):
            raise ValueError("目标窗口两端或窗内 redo 目录 inode 未得到核验")
        snaps = meta["redo_samples"]
        if (not snaps or snaps[0]["finished_mono_ns"] > outer[0] or snaps[-1]["started_mono_ns"] < outer[1]
                or any(s["started_mono_ns"] > s["finished_mono_ns"] for s in snaps)
                or any(a["finished_mono_ns"] > b["started_mono_ns"] for a, b in zip(snaps, snaps[1:]))):
            raise ValueError("文件库存未覆盖两端或时序不连续")
        observed = recoveries(meta, *outer)
        cohort = unique_batch(observed, *inner)
        first = cohort[0]["first_rename_mono_ns"]
        if not meta["clock"][0]["mono_ns"] <= first[0] <= first[1] <= meta["clock"][-1]["mono_ns"]:
            raise ValueError("首个已证改名缺少两侧单调时钟校准")
        wall = [first[0] + low, first[1] + high]
        elapsed = [(t - window["steady_start_ns"]) / NS for t in wall]
        counts = [bisect_left(sent, elapsed[0]), bisect_right(sent, elapsed[1])]
        return {**result, "decision": "measured", "search_anchor_ns": anchor,
                "clock_offset_bounds_ns": [low, high], "directory_dev": meta["device"], "directory_ino": setup["ino"],
                "first_rename_mono_ns": first, "first_rename_epoch_ns": wall, "first_rename_steady_s": elapsed,
                "cumulative_actual_claims": counts, "recovered_inodes": len({r["ino"] for r in cohort}),
                "within_window_recoveries": len(observed), "batch": cohort}
    except (KeyError, IndexError, TypeError, ValueError, OSError, RuntimeError) as exc:
        return {**result, "reason": str(exc)}


def compare(half, quarter, quarter_sent, tolerance_s):
    result = {"decision": "inconclusive", "signal": "redo_file_recycling", "tolerance_s": tolerance_s,
              "half": half, "quarter": quarter}
    if half["decision"] != "measured" or quarter["decision"] != "measured":
        return {**result, "reason": "至少一臂缺少唯一且完整的回收批"}
    a, b = half["first_rename_steady_s"], quarter["first_rename_steady_s"]
    n, m = half["cumulative_actual_claims"], quarter["cumulative_actual_claims"]
    if not 0 < n[0] <= n[1] < len(quarter_sent):
        return {**result, "reason": "低预热组实发序列未覆盖参照量的整个误差带"}
    count = [quarter_sent[n[0] - 1], quarter_sent[n[1]]]
    def difference(x, y):
        return [x[0] - y[1], x[1] - y[0]]
    def within(x):
        return -tolerance_s <= x[0] and x[1] <= tolerance_s
    def outside(x):
        return x[1] < -tolerance_s or x[0] > tolerance_s
    time_residual, count_residual = difference(b, a), difference(b, count)
    separation = difference(count, a)
    if separation[0] > 2 * tolerance_s or separation[1] < -2 * tolerance_s:
        if within(time_residual) and outside(count_residual):
            result["decision"] = "supports_elapsed_time"
        elif within(count_residual) and outside(time_residual):
            result["decision"] = "supports_cumulative_count"
    return {**result, "steady_shift_s": time_residual, "cumulative_actual_claim_shift": difference(m, n),
            "elapsed_prediction_s": a, "count_prediction_s": count, "count_residual_s": count_residual,
            "prediction_separation_s": separation}
