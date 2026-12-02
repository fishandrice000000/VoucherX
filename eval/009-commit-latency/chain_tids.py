"""从绑定到发行版线程的 sched_switch 样本读取该线程的 VM 初始命名空间 TID。"""

import contextlib
import ctypes
import errno
import fcntl
import mmap
import os
from pathlib import Path
import platform
import re
import select
import struct
import time

SCHED_SWITCH = Path("/sys/kernel/tracing/events/sched/sched_switch")
ENABLE, DISABLE = 0x2400, 0x2401
SAMPLE = 9


def trace_pid_offsets():
    layout = (SCHED_SWITCH / "format").read_text()
    offsets = []
    for name in ("common_pid", "prev_pid"):
        match = re.search(rf"field:[^;]+\b{name};\s*offset:(\d+);\s*size:4;", layout)
        if not match:
            raise ValueError(f"sched_switch 不含预期的 {name} 字段")
        offsets.append(int(match[1]))
    return offsets


def open_switch(tid, event_id):
    nr = {"x86_64": 298, "aarch64": 241}.get(platform.machine())
    if nr is None:
        raise OSError(errno.ENOSYS, f"不支持此架构的 perf_event_open 编号：{platform.machine()}")
    # Linux perf_event_attr v0：TRACEPOINT，period=1，返回 TID 与原始事件，初始关闭。
    attr = struct.pack("=IIQQQQQIIQ", 2, 64, event_id, 1, (1 << 1) | (1 << 10), 0, 1, 1, 0, 0)
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.syscall(nr, ctypes.c_char_p(attr), tid, -1, -1, 8)
    if fd < 0:
        code = ctypes.get_errno()
        raise OSError(code, f"perf_event_open({tid}): {os.strerror(code)}")
    return fd


def sample_tid(ring, expected_tid, offsets):
    head, tail, data, size = struct.unpack_from("=QQQQ", ring, 1024)
    if size <= 0 or head - tail > size:
        return None

    def fetch(offset, length):
        begin = offset % size
        first = min(length, size - begin)
        return ring[data + begin:data + begin + first] + ring[data:data + length - first]

    while tail + 8 <= head:
        kind, _, length = struct.unpack("=IHH", fetch(tail, 8))
        if length < 8 or tail + length > head:
            break
        if kind == SAMPLE and length >= 20:
            body = fetch(tail + 8, length - 8)
            _, tid, raw_bytes = struct.unpack_from("=III", body)
            if tid == expected_tid and raw_bytes >= max(offsets) + 4 and raw_bytes <= len(body) - 12:
                common, previous = (struct.unpack_from("=i", body, 12 + off)[0] for off in offsets)
                if common == previous and previous > 0:
                    return previous
        tail += length
    return None


def ticks(task):
    return int((task / "stat").read_text().rsplit(")", 1)[1].split()[19])


def resolve_tids(proc, rows, timeout_s=1.0):
    """返回存活且身份跨观测不变的发行版 TID → VM TID，未切出的线程留空。"""
    offsets = trace_pid_offsets()
    trace_id = int((SCHED_SWITCH / "id").read_text())
    found = {}
    with contextlib.ExitStack() as stack:
        poll = select.poll()
        watches = {}
        for row in rows:
            tid = row["host_tid"]
            task = Path(proc) / "task" / str(tid)
            try:
                if ticks(task) != row["start_ticks"]:
                    continue
                fd = open_switch(tid, trace_id)
                stack.callback(os.close, fd)
                ring = stack.enter_context(mmap.mmap(fd, 9 * mmap.PAGESIZE, flags=mmap.MAP_SHARED,
                                                      prot=mmap.PROT_READ | mmap.PROT_WRITE))
                fcntl.ioctl(fd, ENABLE)
                watches[fd] = (tid, task, row["start_ticks"], ring)
                poll.register(fd, select.POLLIN)
            except OSError as error:
                if error.errno not in (errno.ENOENT, errno.ESRCH):
                    raise
        deadline = time.monotonic() + timeout_s
        while watches and time.monotonic() < deadline:
            for fd, _ in poll.poll(max(1, int((deadline - time.monotonic()) * 1000))):
                tid, task, before, ring = watches.pop(fd)
                poll.unregister(fd)
                try:
                    fcntl.ioctl(fd, DISABLE)
                    vm_tid = sample_tid(ring, tid, offsets)
                    if vm_tid and ticks(task) == before:
                        found[tid] = vm_tid
                except OSError as error:
                    if error.errno not in (errno.ENOENT, errno.ESRCH):
                        raise
    if len(found) != len(set(found.values())):
        raise ValueError("perf 线程映射出现重复 VM TID")
    return found
