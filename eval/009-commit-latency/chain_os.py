"""在独立 tracefs 实例内观察评测 MySQL 线程的调度、同步写及数据卷 I/O。"""

import argparse
import contextlib
from concurrent.futures import ThreadPoolExecutor
import ctypes
import json
import os
from pathlib import Path
import re
import resource
from runpy import run_path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from uuid import uuid4

HERE = Path(__file__).resolve()
WSL = "/mnt/c/Windows/System32/wsl.exe"
SYSCALLS = ("fsync", "fdatasync", "fallocate", "ftruncate", "pwrite64", "pwritev", "write", "futex")
TRACE = Path("/sys/kernel/tracing")
LINE = re.compile(r"^\s*.*?-(\d+)\s+(?:\(.*?\)\s+)?\[(\d+)\]\s+(\S+)\s+(\d+)\.(\d+):\s+(\w+)(:\s*|\(|\s+->\s*)(.*)$")


def bracket():
    before = time.time_ns()
    mono = time.monotonic_ns()
    return dict(wall_before_ns=before, mono_ns=mono, wall_after_ns=time.time_ns())


def mappings(proc):
    result = []
    for task in sorted((proc / "task").iterdir()):
        try:
            status = (task / "status").read_text()
            namespaces = next(s for s in status.splitlines() if s.startswith("NSpid:")).split()[1:]
            ticks = (task / "stat").read_text().rsplit(")", 1)[1].split()[19]
            result.append(dict(host_tid=int(task.name), container_tid=int(namespaces[-1]),
                               start_ticks=int(ticks), comm=(task / "comm").read_text().strip(),
                               affinity=next((line.split(":", 1)[1].strip() for line in status.splitlines()
                                              if line.startswith("Cpus_allowed_list:")), None)))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


def descriptors(proc):
    result = {}
    for item in (proc / "fd").iterdir():
        with contextlib.suppress(FileNotFoundError):
            path = os.readlink(item)
            if path.startswith("/"):
                result[item.name] = path
    return result


def redo_sample(proc, directory):
    """在同一轮单调时钟括界内登记 redo 目录项和 mysqld 的打开文件。"""
    started = time.monotonic_ns()
    files, fds = {}, {}
    for item in directory.iterdir():
        with contextlib.suppress(FileNotFoundError):
            stat = item.stat()
            files[item.name] = dict(dev=stat.st_dev, ino=stat.st_ino, size=stat.st_size)
    for item in (proc / "fd").iterdir():
        with contextlib.suppress(FileNotFoundError):
            path = os.readlink(item)
            if "/#innodb_redo/" in path:
                stat = item.stat()
                if os.readlink(item) == path:
                    fds[item.name] = dict(path=path, dev=stat.st_dev, ino=stat.st_ino, size=stat.st_size)
    return dict(started_mono_ns=started, finished_mono_ns=time.monotonic_ns(), files=files, fds=fds)


def tid_filter(field, tids):
    """用小区间容纳窗口内新建的相邻连接线程，归属另按前后两次真实 TID 映射核实。"""
    ranges = []
    for tid in sorted(tids):
        if ranges and tid - ranges[-1][1] <= 12:
            ranges[-1][1] = tid
        else:
            ranges.append([tid, tid])
    return " || ".join(f"({field}>={a} && {field}<={b})" if a != b else f"{field}=={a}" for a, b in ranges)


def tid_filter_exact_cpu(cpus):
    return " || ".join(f"target_cpu=={cpu}" for cpu in sorted(cpus))


def container_trace_tids(proc):
    """从调度器的容器 cgroup 行补齐过滤集合，逐线程归属仍以 perf 身份为准。"""
    path = (proc / "cgroup").read_text()
    found = re.search(r"[0-9a-f]{64}", path)
    if not found:
        return set()
    tids = set()
    with Path("/sys/kernel/debug/sched/debug").open() as stream:
        for line in stream:
            fields = line.split()
            if len(fields) > 4 and found[0] in fields[-1] and fields[2].isdecimal():
                tids.add(int(fields[2]))
    return tids


def kernel_capture(pid, start_epoch_ns, duration_s, fixture, peers=(), outputs=(), wait_causes=False):
    if outputs and any(not re.fullmatch(r"/proc/[1-9][0-9]*/fd/[0-9]+", path) for path in outputs):
        raise ValueError("专项 trace 输出需要调用方已打开的文件描述符")
    proc = Path("/proc") / str(pid)
    expected = "vx-os-fixture" if fixture else "mysqld"
    if (proc / "comm").read_text().strip() != expected:
        raise ValueError("目标进程身份与本轮 MySQL 或验证夹具不符")
    if not 0.2 <= duration_s <= 31 or abs(start_epoch_ns - time.time_ns()) > 12_000_000_000:
        raise ValueError("超出短窗范围")
    instance = TRACE / "instances" / f"vx0092-{uuid4().hex}"
    instance.mkdir()

    def set_value(name, value):
        (instance / name).write_text(str(value))

    def enable(name, predicate):
        base = "events/" + name + "/"
        set_value(base + "filter", predicate)
        set_value(base + "enable", "1")

    probes = contextlib.ExitStack()
    try:
        set_value("tracing_on", "0")
        set_value("trace_clock", "mono")
        # 首对 30 秒生成 284 万条事件。非服务核也会提交块请求或唤醒服务线程。
        set_value("buffer_size_kb", 256 if fixture else 16384)
        cpus = next(s.split(":", 1)[1].strip() for s in (proc/"status").read_text().splitlines()
                    if s.startswith("Cpus_allowed_list:"))
        numbers = set()
        for part in cpus.split(","):
            bounds = list(map(int, part.split("-")))
            numbers.update(range(bounds[0], bounds[-1] + 1))
        for cpu in numbers:
            set_value(f"per_cpu/cpu{cpu}/buffer_size_kb", 1024 if fixture else 98304)
        local_rows = mappings(proc)
        # perf 的命名空间 TID 与原始 sched_switch.prev_pid 来自同一条事件。
        resolve = run_path(str(HERE.with_name("chain_tids.py")))["resolve_tids"]
        vm_ids = resolve(proc, local_rows, 1.5)
        identities = {(row["host_tid"], row["start_ticks"]): vm_ids[row["host_tid"]]
                      for row in local_rows if row["host_tid"] in vm_ids}

        def translated(rows):
            return [dict(row, distro_tid=row["host_tid"], host_tid=identities[row["host_tid"], row["start_ticks"]])
                    for row in rows if (row["host_tid"], row["start_ticks"]) in identities]

        before = translated(local_rows)
        tids = {r["host_tid"] for r in before}
        if not tids:
            raise ValueError("未能把本轮 MySQL 线程映射到内核调度记录")
        if not fixture:
            tids.update(container_trace_tids(proc))
        peer_rows = {}
        for role, task_pid in peers:
            target = Path("/proc") / str(task_pid)
            if role not in ("app", "redis", "broker", "namesrv") or role in peer_rows:
                raise ValueError("未知或重复的调度观测进程")
            comm = (target / "comm").read_text().strip()
            if not (comm.startswith("redis-server") if role == "redis" else comm == "java"):
                raise ValueError(f"{role} 的进程身份与部署不符")
            peer_rows[role] = (target, mappings(target))
        if peers:
            # 每个并发 perf 观察用一个 fd，mmap 在此 Python 版本还会复制一个。
            required = len(list(Path("/proc/self/fd").iterdir())) + 64 + 2 * (
                len(local_rows) + sum(len(rows) for _, rows in peer_rows.values()))
            soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
            if soft != resource.RLIM_INFINITY and soft < required:
                if hard != resource.RLIM_INFINITY and hard < required:
                    raise ValueError("采集进程可打开的 fd 不足以同时验证服务线程身份")
                resource.setrlimit(resource.RLIMIT_NOFILE, (required, hard))
        # 专项短窗需要恢复服务核上先后运行的所有线程，包括两个无关竞争线程间的切换。
        switch_filter = tid_filter("prev_pid", tids) + " || " + tid_filter("next_pid", tids)
        if peers:
            switch_filter += " || " + " || ".join(f"CPU=={cpu}" for cpu in sorted(numbers))
        enable("sched/sched_switch", switch_filter)
        for event in ("sched_waking", "sched_wakeup"):
            wake_filter = tid_filter("pid", tids)
            if peers:
                wake_filter += " || " + tid_filter_exact_cpu(numbers)
            enable("sched/" + event, wake_filter)
        for name in SYSCALLS:
            for phase in ("enter", "exit"):
                enable(f"syscalls/sys_{phase}_{name}", tid_filter("common_pid", tids))
        vol = proc / ("cwd" if fixture else "root/var/lib/mysql")
        device = vol.stat().st_dev
        major, minor = os.major(device), os.minor(device)
        if not fixture and not (Path("/sys/dev/block") / f"{major}:{minor}").exists():
            raise ValueError(f"MySQL 数据目录的设备 {major}:{minor} 无对应 WSL 块设备")
        for event in ("block_rq_issue", "block_rq_complete"):
            enable("block/" + event, f"dev=={major << 20 | minor}")
        for event in ("ext4_sync_file_enter", "ext4_sync_file_exit"):
            enable("ext4/" + event, f"dev=={major << 20 | minor}" + " && (" + tid_filter("common_pid", tids) + ")")
        directory = vol / "#innodb_redo"
        if not fixture and not directory.is_dir():
            raise ValueError("没有找到本次 MySQL 数据卷的 redo 目录")
        fd_before = descriptors(proc)
        missing = [row for row in local_rows if row["host_tid"] not in vm_ids]
        group_info = None
        if wait_causes:
            group_probe = run_path(str(HERE.parent.parent / "012-claim-entry-latency/group_probe.py"))
            group_fds = group_probe["file_ids"](proc)
            group_info = probes.enter_context(group_probe["installed"](TRACE, instance, proc / "exe"))
        workers = ThreadPoolExecutor(max_workers=1 + len(peer_rows))
        late = workers.submit(resolve, proc, missing, duration_s + 3)
        peer_futures = {role: workers.submit(resolve, target, rows, duration_s + 7)
                        for role, (target, rows) in peer_rows.items()}
        guard_s = 0 if fixture else .2
        time.sleep(max(0.0, (start_epoch_ns - time.time_ns()) / 1e9 - guard_s))
        sidecars = {}
        with contextlib.ExitStack() as stack:
            watcher = None
            if not fixture:
                watch = run_path(str(HERE.with_name("redo_directory.py")))["DirectoryWatch"]
                watcher = stack.enter_context(watch(proc, vol))
            samples = [redo_sample(proc, directory)] if watcher else []
            time.sleep(max(0.0, (start_epoch_ns - time.time_ns()) / 1e9))
            clocks = [bracket()]
            set_value("tracing_on", "1")
            start = time.monotonic_ns()
            deadline = start + round(duration_s * 1e9)
            next_sample, next_clock = start, start + 10**9
            while time.monotonic_ns() < deadline:
                now = time.monotonic_ns()
                if now >= next_sample:
                    if not fixture:
                        watcher.poll()
                        samples.append(redo_sample(proc, directory))
                    next_sample = now + 20_000_000
                if now >= next_clock:
                    clocks.append(bracket())
                    next_clock = now + 10**9
                time.sleep(max(0, (min(deadline, next_sample, next_clock) - time.monotonic_ns()) / 1e9))
            end = time.monotonic_ns()
            set_value("tracing_on", "0")
            clocks.append(bracket())
            if watcher:
                # 监听覆盖两端的保护时间，事件搜索只使用本对预先冻结的 30 秒。
                until = time.monotonic_ns() + int(guard_s * 1e9)
                while time.monotonic_ns() < until:
                    watcher.poll()
                    time.sleep(.02)
                samples.append(redo_sample(proc, directory))
                sidecars = watcher.finish()
        cpu_stats = {}
        lost = 0
        for path in (instance / "per_cpu").glob("cpu*/stats"):
            counters = dict(line.split(":", 1) for line in path.read_text().splitlines() if ":" in line)
            cpu_stats[path.parent.name] = {key: value.strip() for key, value in counters.items()}
            lost += sum(int(counters[key]) for key in ("overrun", "commit overrun", "dropped events"))
        try:
            for distro, vm in late.result().items():
                if vm in tids:
                    vm_ids[distro] = vm
        finally:
            workers.shutdown()
        peer_threads = {}
        for role, (target, rows) in peer_rows.items():
            resolved = peer_futures[role].result()
            after = {(r["host_tid"], r["start_ticks"]): r for r in mappings(target)}
            peer_threads[role] = [dict(distro_tid=r["host_tid"], host_tid=resolved[r["host_tid"]],
                                       start_ticks=r["start_ticks"], comm=r["comm"],
                                       comm_after=after[r["host_tid"], r["start_ticks"]]["comm"])
                                  for r in rows if r["host_tid"] in resolved and (r["host_tid"], r["start_ticks"]) in after
                                  and (role != "app" or r["affinity"] == cpus
                                       == after[r["host_tid"], r["start_ticks"]]["affinity"])]
        identities.update({(row["host_tid"], row["start_ticks"]): vm_ids[row["host_tid"]]
                           for row in missing if row["host_tid"] in vm_ids})
        before = translated(local_rows)
        meta = dict(status="complete", clock=clocks, start_mono_ns=start, end_mono_ns=end,
                    map_before=before, map_after=translated(mappings(proc)), unmapped_container_tids=[
                        r["container_tid"] for r in local_rows if r["host_tid"] not in vm_ids], fd_before=fd_before, fd_after=descriptors(proc),
                    lost=lost, per_cpu=cpu_stats, redo_samples=samples, directory_sidecars=sidecars, device=f"{major}:{minor}", process_pid=pid,
                    boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip())
        if group_info:
            meta["group_probe"] = group_info
            meta["group_file_ids"] = [group_fds, group_probe["file_ids"](proc)]
        if peers:
            meta.update(scheduler_scope="service_switches", service_cpus=sorted(numbers), peer_threads=peer_threads,
                        peer_pids=dict(peers))
        # 专项短窗直接写入调用方已打开的文件。WSL/Windows 管道只传错误消息。
        with contextlib.ExitStack() as stack:
            trace_out = stack.enter_context(open(outputs[0], "wb")) if outputs else sys.stdout.buffer
            metadata_out = stack.enter_context(open(outputs[1], "w")) if outputs else sys.stderr
            with (instance / "trace").open("rb") as stream:
                shutil.copyfileobj(stream, trace_out)
            trace_out.flush()
            print(json.dumps(meta), file=metadata_out, flush=True)
    finally:
        try:
            set_value("tracing_on", "0")
        finally:
            try:
                probes.close()
            finally:
                instance.rmdir()


def capture(folder, pid, anchor, start, duration, fixture=False, *, peers=(), work=None, wait_causes=False):
    distro = os.environ.get("VOUCHERX_WSL_DISTRO") or os.environ.get("WSL_DISTRO_NAME") or "Ubuntu-thinkpad-server-backup"
    ns_path = f"/proc/{os.getpid()}/ns/pid"
    cmd = [WSL, "-d", distro, "-u", "root", "--exec"]
    if os.fsdecode(subprocess.check_output([*cmd, "/usr/bin/readlink", ns_path])).strip() != os.readlink(ns_path):
        raise ValueError("采集器所在 WSL PID 命名空间不符")
    # 只让短窗内核读取器获得 tracefs 访问权。制品由当前评测用户创建。
    args = [*cmd, "/usr/bin/taskset", "-c", "10-11", "/usr/bin/python3", "-IB", str(HERE),
            "--kernel", str(pid), str(start), str(duration)]
    for role, task_pid in peers:
        args.extend(("--peer", role, str(task_pid)))
    if wait_causes:
        args.append("--wait-causes")
    if fixture:
        args.append("--fixture")
    with (folder / "mysql-chain-os.trace").open("xb") as out, tempfile.TemporaryFile(dir=folder) as metadata:
        if peers:
            args.extend(("--outputs", f"/proc/{os.getpid()}/fd/{out.fileno()}",
                         f"/proc/{os.getpid()}/fd/{metadata.fileno()}"))
        run = subprocess.run(args, stdout=subprocess.DEVNULL if peers else out, stderr=subprocess.PIPE, timeout=65)
        errors = run.stderr.decode(errors="replace").splitlines()
        metadata.seek(0)
        if run.returncode or (not peers and not errors):
            raise RuntimeError("tracefs short window: " + " ".join(errors[-7:]))
        meta = json.load(metadata) if peers else json.loads(errors[-1])
    sidecars = meta.pop("directory_sidecars", {})
    for kind, rows in sidecars.items():
        if kind not in ("directories", "renames"):
            raise ValueError(f"未知 redo 目录旁证 {kind}")
        with (folder / f"mysql-redo-{kind}.jsonl").open("x") as stream:
            for row in rows:
                stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    work = work or folder
    meta.update(run=work.parent.parent.name, round=work.name, steady_start_ns=anchor,
                scheduled_start_epoch_ns=start, scheduled_duration_s=duration)
    (folder / "mysql-chain-os.json").write_text(json.dumps(meta, ensure_ascii=False) + "\n")


def collect(app, stop):
    """只在 B 组启动。读取本轮业务锚点，提前五秒配置独立的内核 trace 实例。"""
    try:
        clock = app.work / "pool-lease-clock.json"
        while not stop.is_set():
            try:
                anchor = json.loads(clock.read_bytes())["steadyStartNs"]
                break
            except (FileNotFoundError, json.JSONDecodeError):
                stop.wait(0.1)
        else:
            raise RuntimeError("负载结束前未得到稳态锚点")
        start = anchor + getattr(app, "group_commit_window_start_s", 115) * 10**9
        if stop.wait(max(0, (start - time.time_ns()) / 1e9 - 5)):
            raise RuntimeError("负载在内核采集窗口前终止")
        pid = int(app.services.docker("inspect", "-f", "{{.State.Pid}}", app.services.name("mysql")).stdout)
        capture(app.work, pid, anchor, start, 30)
    except (ValueError, OSError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        (app.work / "mysql-chain-os.json").write_text(json.dumps({"status": "error", "reason": str(error)}, ensure_ascii=False) + "\n")


def trace_events(work):
    """按 tracefs 单调时钟解析宿主线程事件。原始行保留文件描述符、地址及块扇区等细节。"""
    with (Path(work) / "mysql-chain-os.trace").open() as stream:
        for line in stream:
            match = LINE.match(line)
            if not match:
                continue
            tid, cpu, flags, seconds, fraction, event, separator, detail = match.groups()
            if event.startswith("sys_") and separator == "(":
                event = "sys_enter_" + event[4:]
            elif event.startswith("sys_") and "->" in separator:
                event = "sys_exit_" + event[4:]
            ts = int(seconds) * 10**9 + int(fraction.ljust(9, "0"))
            row = dict(tid=int(tid), cpu=int(cpu), flags=flags, ts_ns=ts, event=event, detail=detail.strip())
            if event.startswith("sched_wak"):
                pid = re.search(r"\bpid=(\d+)", detail)
                if pid:
                    row["target_tid"] = int(pid[1])
            elif event == "sched_switch":
                pair = re.search(r"prev_pid=(\d+).*?prev_state=(\S+).*?next_pid=(\d+)", detail)
                if pair:
                    row.update(prev_tid=int(pair[1]), state=pair[2], next_tid=int(pair[3]))
            elif event in ("ext4_sync_file_enter", "ext4_sync_file_exit"):
                target = re.search(r"\bdev (\d+),(\d+) ino (\d+)", detail)
                if target:
                    row.update(dev=f"{target[1]}:{target[2]}", ino=int(target[3]))
                    result = re.search(r"\bret (-?\d+)", detail)
                    if result:
                        row["ret"] = int(result[1])
            elif event.startswith("sys_enter_"):
                fd = re.search(r"\bfd:\s*(?:0x)?([0-9a-f]+)", detail, re.I)
                if fd:
                    row["fd"] = int(fd[1], 16)
            elif event.startswith("sys_exit_"):
                ret = re.search(r"(?:0x)?([0-9a-f]+)", detail, re.I)
                if ret:
                    val = int(ret[1], 16)
                    row["ret"] = val - 2**64 if val >= 2**63 else val
            yield row


def verify(folder):
    """以独立的短时 I/O 夹具校验调度与同步写的真实内核事件，全程不发送业务请求。"""
    folder.mkdir()
    libc = ctypes.CDLL(None)
    libc.prctl(15, b"vx-os-fixture", 0, 0, 0)
    os.sched_setaffinity(0, {4, 5})
    stop = threading.Event()
    def exercise():
        with tempfile.TemporaryFile(dir=folder) as file:
            while not stop.wait(0.04):
                file.write(b"verify\n")
                file.flush()
                os.fsync(file.fileno())
    worker = threading.Thread(target=exercise)
    worker.start()
    try:
        start = time.time_ns() + 2_000_000_000
        capture(folder, os.getpid(), start, start, 1, True)
        observed = {row["event"] for row in trace_events(folder)}
        required = {"sched_waking", "sched_switch", "sys_enter_fsync", "sys_exit_fsync", "ext4_sync_file_enter", "ext4_sync_file_exit"}
        if required - observed or json.loads((folder / "mysql-chain-os.json").read_bytes())["lost"]:
            raise RuntimeError(f"tracefs 预检缺失或丢事件 {required-observed}")
        print("tracefs fixture verified:", sorted(observed))
    finally:
        stop.set()
        worker.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--kernel", nargs=3, metavar=("MYSQL_PID", "START_NS", "SECONDS"))
    action.add_argument("--verify", type=Path)
    parser.add_argument("--wait-causes", action="store_true")
    parser.add_argument("--fixture", action="store_true")
    parser.add_argument("--outputs", nargs=2, default=[], metavar=("TRACE_FD", "METADATA_FD"))
    parser.add_argument("--peer", nargs=2, action="append", default=[], metavar=("ROLE", "PID"))
    args = parser.parse_args()
    if args.kernel:
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
        kernel_capture(int(args.kernel[0]), int(args.kernel[1]), float(args.kernel[2]), args.fixture,
                       [(name, int(pid)) for name, pid in args.peer], args.outputs, args.wait_causes)
    else:
        verify(args.verify)
