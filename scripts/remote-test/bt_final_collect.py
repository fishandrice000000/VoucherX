#!/usr/bin/env python3
"""Collect complete attempts from the new final runner without touching its state."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

from bt_final_run import GROUPS, identity


ROOT = Path(__file__).resolve().parents[2]
SSH = os.environ.get("VOUCHERX_RUNNER_SSH", "voucherx-runner")
JOB = re.compile(r"bt-final-[a-z0-9]+(?:-[A-Za-z0-9]+)*\Z")
SLOT = re.compile(r"[a-z0-9-]+-a[1-4]\Z")
ALLOWED = {identity(group) for group in GROUPS}


def ssh(command):
    return subprocess.check_output(["ssh", "-o", "BatchMode=yes", SSH, command], text=True)


def verify_checksums(path):
    checks = path / "sha256.json"
    if not checks.is_file():
        if json.loads((path / "decision.json").read_text())["valid"]:
            raise OSError(f"Valid attempt is missing its checksum list: {path}")
        return  # A killed job can keep only partial originals and its decision.
    for name, expected in json.loads(checks.read_text()).items():
        file = path / name
        if not file.resolve().is_relative_to(path) or file.is_symlink():
            raise ValueError("Unexpected file in raw checksum list")
        with file.open("rb") as stream:
            got = hashlib.file_digest(stream, "sha256").hexdigest()
        if got != expected:
            raise OSError(f"Hash mismatch for {name}")


def acknowledge(job, path, dest):
    with (dest / "decision.json").open("rb") as stream:
        receipt = hashlib.file_digest(stream, "sha256").hexdigest()
    ssh(f"cd ~/voucherx-runner/results/{job}/{path} && printf '%s\n' {receipt} > collected.sha256.tmp && "
        "mv collected.sha256.tmp collected.sha256")


def collect(job, path, acknowledge_invalid):
    folder, attempt = path.split("/")
    if folder not in ALLOWED or not SLOT.fullmatch(attempt):
        raise ValueError("Unsafe final result path")
    raw = ROOT / "eval" / folder / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    dest = raw / attempt
    if dest.is_dir():
        old = (dest / "decision.json").read_text()
        if ssh(f"cat ~/voucherx-runner/results/{job}/{path}/decision.json") != old:
            raise FileExistsError(f"The attempt already exists with another receipt: {dest}")
        verify_checksums(dest)
        if acknowledge_invalid:
            acknowledge(job, path, dest)
        return
    stage = Path(tempfile.mkdtemp(prefix=".collect-", dir=raw))
    try:
        subprocess.run(["rsync", "-a", "--safe-links", "-e", "ssh -o BatchMode=yes", "--",
                        f"{SSH}:voucherx-runner/results/{job}/{path}/", str(stage) + "/"], check=True)
        json.loads((stage / "decision.json").read_text())
        verify_checksums(stage)
        stage.rename(dest)
        if acknowledge_invalid:
            acknowledge(job, path, dest)
        print(dest.relative_to(ROOT), flush=True)
    finally:
        if stage.exists():
            shutil.rmtree(stage)


def update(job, state_job, acknowledge_invalid, seen):
    remote = f'cd "$HOME/voucherx-runner/results/{state_job}" && '
    data = ssh(remote + "if test -f state.json; then cat state.json; else printf '{}'; fi")
    state = json.loads(data)
    for history in state.values():
        for row in history:
            if "path" in row and row["path"] not in seen:
                collect(state_job, row["path"], acknowledge_invalid and not row["valid"])
                seen.add(row["path"])
    status = ssh(f'cd "$HOME/voucherx-runner/results/{job}" && '
                 "if test -f exit.status; then cat exit.status; fi")
    if status.strip():
        first_group = next((folder for folder in sorted(ALLOWED)
                            if any(row.get("path", "").startswith(folder + "/")
                                   for history in state.values() for row in history)), None)
        if first_group:
            target = ROOT / "eval" / first_group / "raw" / job
            if not target.exists():
                stage = Path(tempfile.mkdtemp(prefix=".collect-", dir=target.parent))
                try:
                    subprocess.run(["rsync", "-a", "--safe-links", "--include=/task.log", "--include=/campaign.json",
                                    "--include=/state.json", "--include=/build.json", "--include=/exit.status",
                                    "--include=/boot.id", "--exclude=*", "-e", "ssh -o BatchMode=yes", "--",
                                    f"{SSH}:voucherx-runner/results/{job}/", str(stage) + "/"], check=True)
                    if (stage / "exit.status").read_text().strip() != status.strip():
                        raise OSError(f"Job exit receipt changed while collecting: {job}")
                    stage.rename(target)
                finally:
                    if stage.exists():
                        shutil.rmtree(stage)
        return int(status)
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job")
    parser.add_argument("--watch", action="store_true")
    parser.add_argument("--state-job")
    parser.add_argument("--acknowledge-invalid", action="store_true")
    args = parser.parse_args()
    state_job = args.state_job or args.job
    if not JOB.fullmatch(args.job) or not JOB.fullmatch(state_job):
        parser.error("Expected a final WSL job ID")
    seen = set()
    while True:
        try:
            status = update(args.job, state_job, args.acknowledge_invalid, seen)
        except (subprocess.SubprocessError, OSError) as error:
            if not args.watch:
                raise
            print(f"Retrying collection: {error}", flush=True)
        else:
            if status is not None:
                return status
            if not args.watch:
                return 0
        time.sleep(15)


if __name__ == "__main__":
    raise SystemExit(main())
