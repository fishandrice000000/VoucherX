"""在 tracefs 短窗内登记 MySQL 数据目录 inode 和 redo 子目录的原始 inotify 事件。"""

import ctypes
import os
from pathlib import Path
import struct
import time


# Linux inotify_event 的固定头，后随长度为 len 的含 NUL 文件名。
HEADER = struct.Struct("=iIII")
WATCH_MASK = 0x40 | 0x80 | 0x100 | 0x200 | 0x400 | 0x800
MYSQL_DIR = "/var/lib/mysql"


def process_identity(proc):
    return {"pid": int(proc.name), "comm": (proc / "comm").read_text().strip(),
            "start_ticks": (proc / "stat").read_text().rsplit(")", 1)[1].split()[19],
            "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}


def inode(path):
    st = path.stat()
    return {"dev": st.st_dev, "ino": st.st_ino}


class DirectoryWatch:
    """只读监听一个目录。所有时间取自当前 WSL 内核的 CLOCK_MONOTONIC。"""

    def __init__(self, proc, datadir):
        self.proc = proc
        self.datadir = datadir
        self.redo = datadir / "#innodb_redo"
        self.identity = process_identity(proc)
        self.renames = []
        self.directories = []
        self.next_stat_ns = 0
        self.fd = None

    def __enter__(self):
        # init1 返回非阻塞文件描述符，由既有采集循环读取，不在 mysqld 线程中执行。
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        try:
            before = inode(self.redo)
            wd = libc.inotify_add_watch(self.fd, os.fsencode(self.redo), WATCH_MASK)
            if wd < 0:
                raise OSError(ctypes.get_errno(), "inotify_add_watch")
            if inode(self.redo) != before:
                raise ValueError("监听启用期间 redo 目录 inode 改变")
            # 先排尽注册时可能到达的旧事件；起点是已安装 watch 且队列为空的那次 read。
            while True:
                self.prior_poll = time.monotonic_ns()
                try:
                    os.read(self.fd, 65536)
                except BlockingIOError:
                    break
            self.renames.append({"type": "setup", "pid": self.identity["pid"], "boot_id": self.identity["boot_id"],
                                 **before, "mono_ns": self.prior_poll, "wd": wd})
            self.snapshot()
        except BaseException:
            os.close(self.fd)
            raise
        return self

    def __exit__(self, *_):
        os.close(self.fd)

    def snapshot(self):
        start = time.monotonic_ns()
        directories = {MYSQL_DIR: inode(self.datadir), MYSQL_DIR + "/#innodb_redo": inode(self.redo)}
        for entry in self.datadir.iterdir():
            if entry == self.redo or entry.is_symlink():
                continue
            try:
                if entry.is_dir():
                    directories[MYSQL_DIR + "/" + entry.name] = inode(entry)
            except FileNotFoundError:
                continue
        if process_identity(self.proc) != self.identity:
            raise ValueError("目录取证期间 mysqld 进程身份发生变化")
        self.directories.append({"identity": self.identity, "started_mono_ns": start,
                                 "finished_mono_ns": time.monotonic_ns(), "directories": directories})
        self.next_stat_ns = start + 10**9

    def poll(self):
        # 没有事件的一次非阻塞 read 同样给下一批事件提供前界；Q_OVERFLOW 的原始 mask 也会归档。
        while True:
            before = time.monotonic_ns()
            try:
                data = os.read(self.fd, 65536)
            except BlockingIOError:
                self.prior_poll = before
                break
            after = time.monotonic_ns()
            index = 0
            while index < len(data):
                wd, mask, cookie, length = HEADER.unpack_from(data, index)
                index += HEADER.size
                name = os.fsdecode(data[index:index + length].split(b"\x00", 1)[0])
                index += length
                self.renames.append({"type": "event", "prior_poll_mono_ns": self.prior_poll, "read_mono_ns": after,
                                     "wd": wd, "mask": mask, "cookie": cookie, "name": name})
        if before >= self.next_stat_ns:
            self.snapshot()

    def finish(self):
        self.snapshot()
        self.poll()
        # 最后一次空 read 开始后发生的变化无确定覆盖，因此使用保守下界作结束时刻。
        self.renames.append({"type": "complete", "mono_ns": self.prior_poll})
        return {"directories": self.directories, "renames": self.renames}
