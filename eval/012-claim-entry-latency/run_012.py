"""准备或执行 012-1 三峰抢券入口根因诊断。"""

import argparse
import os
from pathlib import Path
import signal
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "011-ordinary-pool"))
from entry_capture import check_receipt
from run_011 import ENTRY_ORDER, interrupted, prepare, run_pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare", type=Path, metavar="NEW_DIRECTORY", help="离线展开并冻结两臂")
    mode.add_argument("--run", action="store_true", help="从持锁的 WSL 任务运行一对")
    parser.add_argument("--arm", choices=ENTRY_ORDER[0], help="只执行显式指定的补跑单轮")
    args = parser.parse_args()
    if args.prepare:
        prepare(args.prepare, entry_pair=True, entry_arm=args.arm, isolated_mysql=True)
        return
    out = Path(os.environ["VOUCHERX_RESULT_DIR"])
    schedule = prepare(out / "inputs", entry_pair=True, entry_arm=args.arm, isolated_mysql=True)
    run_pairs(out, schedule, check_collector=check_receipt)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()
