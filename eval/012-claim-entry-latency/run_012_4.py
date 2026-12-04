"""执行 012-4 三组应用版本对照并验收每轮采集。"""

import argparse
import os
from pathlib import Path
import shutil
import signal
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "011-ordinary-pool"))
from entry_capture import check_receipt
from run_011 import digest, interrupted, prepare, read, run_pairs, save

VERSIONS = {
    "a": "c53a0ab5a71edc36eb550db0cd83046a3f2c8565",
    "b": "105083768a4b0d4c65875ae7d41bb7e869490160",
    "c": "5f4b18a915194c5c219827ae5d8e5ab9bb527554",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True, help="WSL 的三份制品与构建回执目录")
    parser.add_argument("--prepare", type=Path, help="只在新目录展开冻结配置")
    args = parser.parse_args()

    build = args.build.resolve()
    if read(build / "exit.status") != 0:
        raise ValueError("三版本制品构建任务未通过")
    hashes = {Path(file).name: sha256 for sha256, file in
              (line.split() for line in (build / "jar-sha256.txt").read_text().splitlines())}
    jars = {arm: str(build / (revision + ".jar")) for arm, revision in VERSIONS.items()}
    if any(digest(path) != hashes[Path(path).name] for path in jars.values()):
        raise ValueError("JAR 与构建回执摘要不符")

    out = None if args.prepare else Path(os.environ["VOUCHERX_RESULT_DIR"])
    inputs = args.prepare if args.prepare else out / "inputs"
    schedule = prepare(inputs, entry_pair=True, isolated_mysql=True, wait_causes=True, version_jars=jars)
    schedule["versions"] = VERSIONS
    schedule["build_job"] = build.name
    save(inputs / "schedule.json", schedule)
    for name in ("source-sha256.txt", "jar-sha256.txt", "task.log", "exit.status"):
        shutil.copyfile(build / name, inputs / ("build-" + name))
    if out is not None:
        run_pairs(out, schedule, check_collector=check_receipt)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()
