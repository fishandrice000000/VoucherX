#!/usr/bin/env bash
set -euo pipefail

if (( $# == 0 || EUID == 0 )); then
    printf 'Usage as an unprivileged WSL user: %s <command> [args...]\n' "$0" >&2
    exit 2
fi

service=systemd-timesyncd.service
state=$(systemctl show --property=ActiveState --value "$service")
printf 'WSL time sync before evaluation: %s\n' "$state"
case $state in
    inactive) exec "$@" ;;
    active) ;;
    *) printf 'Cannot pause WSL time sync in state %s\n' "$state" >&2; exit 1 ;;
esac

distro=${VOUCHERX_WSL_DISTRO:-${WSL_DISTRO_NAME:-Ubuntu-thinkpad-server-backup}}
wsl=$(command -v wsl.exe || printf '%s\n' /mnt/c/Windows/System32/wsl.exe)
as_root() {
    "$wsl" --distribution "$distro" --user root --exec "$@"
}

# 核对 Linux PID 命名空间，避免在另一个发行版停止校时。
namespace="/proc/$$/ns/pid"
if [[ $(as_root /usr/bin/readlink "$namespace") != "$(readlink "$namespace")" ]]; then
    printf 'Cannot access the current WSL distribution as root via wsl.exe: %s\n' "$distro" >&2
    exit 1
fi

guard="voucherx-capacity-clock-$$.service"
child=""

restore() {
    local status=$?
    trap '' HUP INT TERM
    if [[ $(systemctl show --property=LoadState --value "$guard") == loaded ]]; then
        as_root /usr/bin/systemctl stop "$guard" || true
    fi
    if systemctl is-active --quiet "$service"; then
        printf 'WSL time sync after evaluation: active\n'
    else
        printf 'WSL time sync was not restored. Check journalctl -u %s\n' "$guard" >&2
        if (( status == 0 )); then
            status=1
        fi
    fi
    exit "$status"
}

cancel() {
    if [[ -n $child ]]; then
        kill -TERM -- "-$child" 2>/dev/null || true
        wait "$child" || true
    fi
    exit "$1"
}

run_evaluation() {
    # exec 后 PID 保持不变。systemd 在评测进程退出后恢复校时，涵盖强制终止。
    as_root /usr/bin/systemd-run --quiet --collect --unit="$guard" --property=Type=exec \
        --property="ExecStartPre=/usr/bin/systemctl stop $service" \
        --property="ExecStopPost=/usr/bin/systemctl start $service" \
        /usr/bin/tail --pid="$BASHPID" --sleep-interval=0.25 -f /dev/null
    if [[ $(systemctl show --property=ActiveState --value "$service") != inactive ]]; then
        printf 'WSL time sync pause failed\n' >&2
        return 1
    fi
    printf 'WSL time sync paused for evaluation (%s)\n' "$guard"
    exec "$@"
}

trap restore EXIT
trap 'cancel 129' HUP
trap 'cancel 130' INT
trap 'cancel 143' TERM
# 让 tmux 先向本脚本发信号，再由本脚本把终止信号送到整个评测进程组。
set -m
run_evaluation "$@" &
child=$!
wait "$child"
