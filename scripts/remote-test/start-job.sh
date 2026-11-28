#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 )) || [[ ! $1 =~ ^[a-z][a-z0-9-]*$ ]]; then
    printf 'Usage: %s <job-prefix> <command> [args...]\n' "$0" >&2
    exit 2
fi

root="$HOME/voucherx-runner"
out=$(mktemp -d "$root/results/$1-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
shift
job=${out##*/}
tmux new-session -d -s "$job" -- /bin/bash -c '
    set -euo pipefail
    set -m
    root="$HOME/voucherx-runner"
    export VOUCHERX_RESULT_DIR=$1
    shift
    child=""
    exec >>"$VOUCHERX_RESULT_DIR/task.log" 2>&1

    record_exit() {
        code=$?
        printf "%s\n" "$code" > "$VOUCHERX_RESULT_DIR/exit.status.tmp"
        mv "$VOUCHERX_RESULT_DIR/exit.status.tmp" "$VOUCHERX_RESULT_DIR/exit.status"
    }
    on_signal() {
        trap "" HUP INT TERM
        if [[ -n $child ]]; then
            kill -s "$1" -- "-$child" 2>/dev/null || true
            wait "$child" || true
        fi
        exit "$2"
    }
    trap record_exit EXIT
    trap "on_signal HUP 129" HUP
    trap "on_signal INT 130" INT
    trap "on_signal TERM 143" TERM

    date -Is
    cat /proc/sys/kernel/random/boot_id > "$VOUCHERX_RESULT_DIR/boot.id"
    exec 9>>"$root/.source.lock"
    flock -n -E 75 9
    cd "$root/src"
    git rev-parse HEAD
    git status --short --branch
    taskset -pc "$$"
    "$@" &
    child=$!
    wait "$child"
    child=""
' voucherx-job "$out" "$@"
printf '%s\n' "$job"
