#!/usr/bin/env bash
# 从 thinkpad 的一次性服务启动。控制台和回执均保存在 thinkpad。
set -euo pipefail
if (( $# != 3 )); then
    echo "Usage: $0 <state-directory> <Windows-wake-time-with-zone> <campaign-start-with-zone>" >&2
    exit 2
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
state_dir=$1
wake_time=$2
start_time=$3
umask 077
mkdir -p -- "$state_dir"
exec >>"$state_dir/launch.log" 2>&1
date -Is
# 专属唤醒任务在 Windows 执行。确认电源请求后，才允许 WSL 开始部署。
receipt=$(mktemp "$state_dir/.windows-receipt.XXXXXX")
trap 'rm -f -- "$receipt"' EXIT
for operation in guard isolate; do
    while ! python3 -B scripts/remote-test/bt_windows.py "$operation" --wake-at "$wake_time" >"$receipt"; do
        echo "等待 Windows $operation 回执" >&2
        sleep 5
    done
    mv -- "$receipt" "$state_dir/$operation.json"
done
exec python3 -u -B scripts/remote-test/bt_campaign.py launch --state "$state_dir" --not-before "$start_time"
