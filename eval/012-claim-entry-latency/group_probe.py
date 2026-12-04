"""在专属 tracefs 实例记录冻结版本 mysqld 的提交组和通知链。"""

from contextlib import contextmanager
import hashlib
import os
from uuid import uuid4

MYSQL_SHA256 = "0cd129384163b5cfef7ac272dc1e7d8af2d106a0532d15f2c1abd336accf1f1d"
# 8.0.46 EL9 x86_64 的可执行段 p_vaddr - p_offset 为 0x400000。
# 队尾保存最后一个 THD 的 next_to_commit 字段地址，字段偏移为 0x2558。
NEXT_OFFSET = 0x2558
SYNC_QUEUE = "head=%r15:x64 tail_slot=+48(%cx):x64 count=+56(%cx):u32"
POINTS = {
    "vx_order": (0x133E030, "thd=%si:x64"),
    "vx_flush": (0x132A2D8, "head=%r12:x64 tail_slot=+16(%ax):x64 count=+24(%ax):u32"),
    "vx_engine_begin": (0x132A37B, "head=%r12:x64"),
    "vx_engine_end": (0x132A380, "head=%r12:x64"),
    "vx_sync": (0x133E230, SYNC_QUEUE),
    "vx_sync_alt": (0x133E3FA, SYNC_QUEUE),
    "vx_bin_begin": (0x133E815, "head=%r15:x64"),
    "vx_bin_end": (0x133E81A, "head=%r15:x64"),
    "vx_notify": (0x1351010, "head=%si:x64 stage=%dx:u32"),
    "vx_member": (0x1351068, "thd=%bx:x64 next=+9560(%bx):x64"),
    "vx_broadcast": (0x13510A4, "stage=%r14:u32"),
}


@contextmanager
def installed(trace, instance, exe):
    with exe.open("rb") as stream:
        fingerprint = hashlib.file_digest(stream, "sha256").hexdigest()
    if fingerprint != MYSQL_SHA256:
        raise ValueError(f"mysqld 与冻结探针位置不符 {fingerprint}")
    group = "vx012_" + uuid4().hex
    registry = trace / "uprobe_events"

    def write(command):
        # tracefs 的注册表不能 seek(SEEK_END)。一次 write 对应一条内核指令。
        fd = os.open(registry, os.O_WRONLY | os.O_APPEND)
        try:
            os.write(fd, (command + "\n").encode())
        finally:
            os.close(fd)

    names = []
    enable = instance / "events" / group / "enable"
    try:
        for name, (address, fields) in POINTS.items():
            write(f"p:{group}/{name} {exe}:0x{address-0x400000:x} {fields}")
            names.append(name)
        enable.write_text("1")
        yield dict(group=group, sha256=fingerprint, points=list(names))
    finally:
        if names:
            enable.write_text("0")
        for name in reversed(names):
            write(f"-:{group}/{name}")


def file_ids(proc):
    """记录打开的文件名与设备/inode，供同线程 ext4 同步核对。"""
    rows = {}
    for fd in (proc / "fd").iterdir():
        try:
            name = os.readlink(fd)
            if name.startswith("/var/lib/mysql/"):
                stat = fd.stat()
                if os.readlink(fd) == name:
                    rows[fd.name] = [name, f"{os.major(stat.st_dev)}:{os.minor(stat.st_dev)}", stat.st_ino]
        except FileNotFoundError:
            continue
    return rows


def trace_counts(path):
    names = {name: (": " + name + ":").encode("ascii") for name in POINTS}
    counts = dict.fromkeys(names, 0)
    with path.open("rb") as stream:
        for data in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            # 补到行尾，下一块总是从一条完整事件开始。
            data += stream.readline()
            for name, marker in names.items():
                counts[name] += data.count(marker)
    return counts


def check_image(exe):
    """在离线 ELF 上注册并卸载探针，确认内核解析字段且专属事件已回收。"""
    from pathlib import Path
    trace = Path("/sys/kernel/tracing")
    instance = trace / "instances" / ("vx012_check_" + uuid4().hex)
    instance.mkdir()
    try:
        (instance / "tracing_on").write_text("0")
        with installed(trace, instance, exe.resolve()) as info:
            for name in POINTS:
                event = instance / "events" / info["group"] / name
                if (event / "enable").read_text().strip() != "1":
                    raise RuntimeError(f"无法启用 {name}")
                schema = (event / "format").read_text()
                for field in POINTS[name][1].split():
                    if field.split("=")[0] + ";" not in schema:
                        raise RuntimeError(f"缺少字段 {name} {field}")
        if info["group"] in (trace / "uprobe_events").read_text():
            raise RuntimeError("离线探针未回收")
        return info
    finally:
        instance.rmdir()


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-image", type=Path, required=True)
    print(json.dumps(check_image(parser.parse_args().check_image)))
