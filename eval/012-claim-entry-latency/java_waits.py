"""保存定向 JFR 记录，按请求的 OS 线程、业务边界和内核睡眠复核。"""

from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import re
import subprocess
import time

SETTINGS = Path(__file__).with_name("claim-waits.jfc").resolve()
EVENTS = ("jdk.JavaMonitorEnter", "jdk.ThreadPark")


@contextmanager
def recording(pid, work, receipt):
    def command(*args):
        run = subprocess.run(["jcmd", str(pid), *args], capture_output=True, text=True, timeout=20, check=True)
        return run.stdout.strip()

    path = work / "claim-waits.jfr"
    if path.exists():
        raise FileExistsError(path)
    start = command("JFR.start", "name=VoucherX012", f"settings={SETTINGS}", "disk=true")
    if "Started recording" not in start:
        raise RuntimeError(start)
    receipt.update(pid=pid, ready_ns=time.time_ns(), start=start)
    try:
        yield
    finally:
        receipt["stop_requested_ns"] = time.time_ns()
        receipt["stop"] = command("JFR.stop", "name=VoucherX012", f"filename={path}")
        summary = subprocess.check_output(["jfr", "summary", path], text=True, timeout=30)
        counts = {event:int(count) for event, count in re.findall(r"^\s*(jdk\.\w+)\s+(\d+)\s+\d+\s*$", summary, re.M)}
        receipt["events"] = {name:counts[name] for name in (*EVENTS, "jdk.DataLoss")}
        if counts["jdk.DataLoss"] or not path.stat().st_size:
            raise ValueError("等待 JFR 数据缺失")


def epoch_ns(timestamp):
    base, frac, zone = re.fullmatch(r"(.+?)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)", timestamp).groups()
    return int(datetime.fromisoformat(base + zone.replace("Z", "+00:00")).timestamp()) * 10**9 + int((frac or "").ljust(9, "0"))


def read_waits(path):
    # 分事件解码。JFR 的文本展开可远大于原件，内存只保留紧凑的等待和栈。
    decoder = json.JSONDecoder()
    waits = defaultdict(list)
    with subprocess.Popen(["jfr", "print", "--json", "--events", ",".join(EVENTS), "--stack-depth", "64", path],
                          stdout=subprocess.PIPE, text=True) as process:
        stream = process.stdout
        buf = ""
        while '"events": [' not in buf:
            line = stream.readline()
            if not line:
                raise ValueError("缺少 JFR events")
            buf += line
        buf = buf.split('"events": [', 1)[1]
        while True:
            buf = buf.lstrip()
            if buf.startswith("]"):
                break
            if buf.startswith(","):
                buf = buf[1:]
                continue
            try:
                event, used = decoder.raw_decode(buf)
            except json.JSONDecodeError:
                chunk = stream.read(65536)
                if not chunk:
                    raise ValueError("JFR 事件输出中断")
                buf += chunk
                continue
            buf = buf[used:]
            v = event["values"]
            start = epoch_ns(v["startTime"])
            hours, minutes, seconds = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:([0-9.]+)S)?", v["duration"]).groups()
            duration = 3600 * int(hours or 0) + 60 * int(minutes or 0) + Decimal(seconds or 0)
            end = start + int(duration * 10**9)
            cls = v.get("monitorClass") or v.get("parkedClass") or {}
            stack = v.get("stackTrace") or {}
            frames = [f["method"]["type"]["name"]+"."+f["method"]["name"] for f in stack.get("frames", ())]
            waits[v["eventThread"]["osThreadId"]].append(dict(kind=event["type"], start_ns=start, end_ns=end,
                      object_class=cls.get("name"), address=v.get("address"), stack=frames,
                      previous_owner_tid=(v.get("previousOwner") or {}).get("osThreadId")))
        stream.read()
        if process.wait():
            raise RuntimeError("jfr print 失败")
    return waits


def match_waits(waits, scheduler, tid, start, end):
    matches = []
    for wait in waits.get(tid, ()):
        a, b = max(start, wait["start_ns"]), min(end, wait["end_ns"])
        if a >= b:
            continue
        sched = scheduler.segment(tid, a, b) if scheduler else {"status":"unavailable"}
        waking = []
        for edge in sched.get("transitions", ()):
            if edge["event"] == "sched_waking":
                lo, hi = scheduler.offset
                if edge["mono_ns"] + lo - 1000 >= a and edge["mono_ns"] + hi + 1000 <= b:
                    waking.append(edge)
        owner = scheduler.app_tids.get(wait["previous_owner_tid"]) if scheduler else None
        matches.append(dict(wait, previous_owner_kernel_tid=owner, overlap_ms=(b-a)/1e6, sleeping_lower_ms=sched.get("lower_ms", {}).get("sleeping"),
                            waking=waking, owner_observed_waking=owner is not None and any(e["peer_tid"] == owner for e in waking),
                            scheduler=sched["status"]))
    return dict(native_tid=tid, start_ns=start, end_ns=end, matches=matches)
