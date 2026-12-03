"""从一个短窗恢复请求线程的调度状态和同一时段各服务核上的运行者。"""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import re

from chain_review import clock_offset

MS = 1_000_000
COMM = re.compile(r"\bnext_comm=(.*?) next_pid=")


class Intervals:
    def __init__(self):
        self.ends = []
        self.rows = []

    def add(self, start, end, label):
        if end > start:
            self.ends.append(end)
            self.rows.append((start, end, label))

    def overlaps(self, start, end):
        i = bisect_right(self.ends, start)
        while i < len(self.rows):
            a, b, label = self.rows[i]
            if a >= end:
                break
            yield max(a, start), min(b, end), label
            i += 1


class Scheduler:
    def __init__(self, meta, events, requested):
        if (meta["status"] != "complete" or meta["lost"] or meta.get("scheduler_scope") not in ("all_switches", "service_switches")
                or meta.get("service_cpus") != [4, 5, 6, 7]):
            raise ValueError("服务核调度记录缺失或有丢事件")
        self.offset = clock_offset(meta)
        self.bounds = meta["start_mono_ns"], meta["end_mono_ns"]
        if not meta["clock"][0]["mono_ns"] <= self.bounds[0] < self.bounds[1] <= meta["clock"][-1]["mono_ns"]:
            raise ValueError("调度短窗缺少首尾校时")
        self.app_tids = {}
        labels = {0: "idle"}
        for role, threads in meta["peer_threads"].items():
            for row in threads:
                tid = row["host_tid"]
                comm = row["comm"] if row["comm"] == row["comm_after"] else "name_changed"
                labels[tid] = f"{role}/{comm}"
                if role == "app":
                    self.app_tids[row["distro_tid"]] = tid
        before = {(r["host_tid"], r["start_ticks"], r["container_tid"]) for r in meta["map_before"]}
        for r in meta["map_after"]:
            if (r["host_tid"], r["start_ticks"], r["container_tid"]) in before:
                labels[r["host_tid"]] = "mysql/" + r["comm"]
        self.cpu = {n: Intervals() for n in meta["service_cpus"]}
        self.states = {self.app_tids[n]: Intervals() for n in requested if n in self.app_tids}
        self.edges = defaultdict(list)
        self.outside_service = set()
        active, last_out, wake = {}, {}, {}
        for row in events:
            ts, cpu = row["ts_ns"], row["cpu"]
            if row["event"] in ("sched_waking", "sched_wakeup"):
                tid = row.get("target_tid")
                if tid in self.states:
                    emitter = row.get("tid")
                    self.edges[tid].append((ts, row["event"], cpu, emitter, labels.get(emitter), None))
                if row["event"] == "sched_wakeup" and tid in last_out and ts >= last_out[tid][0]:
                    wake.setdefault(tid, ts)
            if row["event"] != "sched_switch" or "prev_tid" not in row:
                continue
            prev, nxt = row["prev_tid"], row["next_tid"]
            if cpu not in self.cpu:
                self.outside_service.update(t for t in (prev, nxt) if t in self.states)
                continue
            if cpu in active:
                since, expected, name = active[cpu]
                if expected != prev or since > ts:
                    raise ValueError("服务核相邻切换或时间不连续")
                self.cpu[cpu].add(since, ts, (prev, name))
                if prev in self.states:
                    self.states[prev].add(since, ts, "on_cpu")
            if prev in self.states:
                self.edges[prev].append((ts, "switch_out", cpu, nxt, labels.get(nxt), row["state"]))
                last_out[prev] = (ts, row["state"])
                wake.pop(prev, None)
            if nxt in self.states:
                self.edges[nxt].append((ts, "switch_in", cpu, prev, labels.get(prev), None))
            if nxt in last_out:
                since, state = last_out.pop(nxt)
                resumed = wake.pop(nxt, None)
                if state.startswith("R"):
                    self.states[nxt].add(since, ts, "runnable")
                elif resumed is not None and since <= resumed <= ts:
                    self.states[nxt].add(since, resumed, "sleeping")
                    self.states[nxt].add(resumed, ts, "runnable")
            name = labels.get(nxt)
            if name is None:
                match = COMM.search(row["detail"])
                name = "unmapped/" + (match[1] if match else "?")
            active[cpu] = ts, nxt, name

    def segment(self, native_tid, start, end):
        tid = self.app_tids.get(native_tid)
        if tid not in self.states:
            return {"status": "unmapped_tid", "native_tid": native_tid}
        if tid in self.outside_service:
            return {"status": "outside_service_cpus", "native_tid": native_tid}
        # 只使用每个可能偏移下均在请求区间内的时间。trace 文本的微秒边界另向内收紧。
        lo, hi = self.offset
        left, right = start - lo + 1000, end - hi - 1000
        if start - hi < self.bounds[0] or end - lo > self.bounds[1]:
            return {"status": "outside_capture"}
        state, occupancy = Counter(), defaultdict(Counter)
        runners = {}
        for a, b, label in self.states[tid].overlaps(left, right):
            a, b = a + 1000, b - 1000
            if a >= b:
                continue
            state[label] += b-a
            if label == "runnable":
                for cpu, intervals in self.cpu.items():
                    for x, y, (other, name) in intervals.overlaps(a, b):
                        dwell = max(0, y-x-2000)
                        if dwell:
                            occupancy[cpu][other] += dwell
                            runners[other] = name
        edges = self.edges[tid]
        first = bisect_left(edges, start-hi-1000, key=lambda e:e[0])
        last = bisect_right(edges, end-lo+1000, key=lambda e:e[0])
        switches = [dict(mono_ns=t, event=ev, cpu=cpu, peer_tid=other, peer_thread=name, prev_state=state)
                    for t,ev,cpu,other,name,state in edges[first:last]]
        return dict(status="measured", transitions=switches, native_tid=native_tid, kernel_tid=tid, wall_ms=(end-start)/MS,
                    lower_ms={k:state[k]/MS for k in ("on_cpu", "sleeping", "runnable")},
                    unknown_ms=(end-start-sum(state.values()))/MS,
                    running_during_queue_by_cpu={cpu:[dict(tid=t, thread=runners[t], ms=ns/MS)
                                                       for t, ns in values.most_common()]
                                                 for cpu, values in occupancy.items()})
