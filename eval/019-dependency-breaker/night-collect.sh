#!/usr/bin/env bash
# 在 thinkpad-server 执行。两端仅传输文件和定长摘要，完整归档落盘后才发布休眠回执。
set -euo pipefail
umask 077
repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
batch=VoucherX-B1-20261208
state="$HOME/.local/state/voucherx/$batch"
mkdir -p "$state"
ssh_options=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3)
marker=job.name
prefix=b1-night-20261208
number=019-1
mode=publish
upload=archive.upload
if [[ ${1:-batch} == preflight ]]; then
    marker=smoke.name
    prefix=b1-preflight-20261208
    number=019-0
    mode=verify-transfer
    upload=test.upload
elif [[ ${1:-batch} != batch ]]; then
    exit 2
fi
exec 9>"$state/$number.collect.lock"
flock -n 9
if [[ -s "$state/$number.delivered" ]]; then exit 0; fi
wsl(){ ssh "${ssh_options[@]}" voucherx-runner "$@"; }
job=$(wsl "cat ~/voucherx-runner/state/$batch/$marker")
[[ $job =~ ^${prefix}-[0-9]{8}T[0-9]{6}Z-[a-zA-Z0-9]{6}$ ]]
remote="voucherx-runner/results/$job"
while ! wsl "test -s ~/$remote/exit.status"; do sleep 30; done
archive="$repo/eval/019-dependency-breaker/raw/$number"
manifest="$state/$number.files"
if [[ ! -f "$archive/archive-receipt.json" ]]; then
    cd "$repo"
    if [[ ! -d "$archive" ]]; then
        scripts/remote-test/collect.sh "$job" 019-dependency-breaker "$number"
    fi
    wsl "set -o pipefail; cd ~/$remote && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum --" > "$manifest.tmp"
    test -s "$manifest.tmp"
    if ! (cd "$archive" && sha256sum -c --strict --quiet "$manifest.tmp"); then
        rsync -ac --safe-links -e 'ssh -o BatchMode=yes -o StrictHostKeyChecking=yes' "voucherx-runner:$remote/" "$archive/"
        (cd "$archive" && sha256sum -c --strict --quiet "$manifest.tmp")
    fi
    mv "$manifest.tmp" "$manifest"
    cp "$manifest" "$archive/SHA256SUMS"
    wsl 'systemctl show --value -p ActiveState systemd-timesyncd.service' > "$archive/clock-after.txt"
    wsl 'docker ps -a --format "{{.Names}}"' > "$archive/containers-after.txt"
    # Use a separate, read-only reconstruction on the receiving host before writing the receipt.
    python3 -B "$repo/eval/019-dependency-breaker/archive.py" "$archive" "$job" "$number"
fi
sync -f "$archive"
receipt="$archive/archive-receipt.json"
hash=$(sha256sum "$receipt" | cut -d' ' -f1)
scp -q "${ssh_options[@]}" "$receipt" "qimin@fishandrice-win:$batch/$upload"
ssh "${ssh_options[@]}" qimin@fishandrice-win "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File C:/Users/qimin/$batch/night-windows.ps1 $mode $hash"
date -Is > "$state/$number.delivered"
