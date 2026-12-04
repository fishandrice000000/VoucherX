"""准备或执行 012 三峰抢券入口根因诊断。"""

import argparse
import os
from pathlib import Path
import signal
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "011-ordinary-pool"))
from entry_capture import check_receipt
from run_011 import ENTRY_ORDER, interrupted, prepare, prepare_wait_probe_retry, run_pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare", type=Path, metavar="NEW_DIRECTORY", help="离线展开并冻结两臂")
    mode.add_argument("--run", action="store_true", help="从持锁的 WSL 任务运行一对")
    parser.add_argument("--arm", choices=ENTRY_ORDER[0], help="只执行显式指定的补跑单轮")
    parser.add_argument("--wait-causes", action="store_true", help="012-3 一轮参照和两轮相同的等待原因诊断")
    parser.add_argument("--retry-probe-2", type=Path, metavar="ORIGINAL_JOB",
                        help="沿用原组冻结输入，单次补跑因发生器少发无效的探针二")
    args = parser.parse_args()
    if args.retry_probe_2 and (not args.wait_causes or not args.run or args.arm):
        parser.error("--retry-probe-2 需要 --wait-causes --run")
    if args.wait_causes and args.arm:
        parser.error("012-3 需要完整的一参照两诊断")
    if args.prepare:
        prepare(args.prepare, entry_pair=True, entry_arm=args.arm, isolated_mysql=True, wait_causes=args.wait_causes)
        return
    out = Path(os.environ["VOUCHERX_RESULT_DIR"])
    if args.retry_probe_2:
        schedule = prepare_wait_probe_retry(out / "inputs", args.retry_probe_2)
    else:
        schedule = prepare(out / "inputs", entry_pair=True, entry_arm=args.arm, isolated_mysql=True, wait_causes=args.wait_causes)
    run_pairs(out, schedule, check_collector=check_receipt)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()
