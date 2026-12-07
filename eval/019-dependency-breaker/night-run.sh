#!/usr/bin/env bash
# 安装到 WSL 的本批 state 目录后由 Windows 任务调用。
set -euo pipefail
umask 077
state=$(cd -- "$(dirname -- "$0")" && pwd)
root="$HOME/voucherx-runner"
cd "$root/src"
prefix=b1-night-20261208
check() {
    test "$(git rev-parse HEAD)" = "$(cat "$state/commit")"
    test -z "$(git status --porcelain)"
    sha256sum --quiet -c "$state/jar.sha256"
    docker info --format '{{.ServerVersion}}' >/dev/null
}
case "${1:-}" in
    check)
        check
        printf 'READY\n'
        ;;
    smoke|measure)
        check
        test "$(stat -c %a "$VOUCHERX_RESULT_DIR")" = 700
        args=(batch)
        if [[ $1 == smoke ]]; then
            python3 -B eval/019-dependency-breaker/b1.py preflight-random --out "$VOUCHERX_RESULT_DIR/random-preflight"
            args=(worker --case smoke)
        fi
        exec scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/019-dependency-breaker/b1.py \
            "${args[@]}" --out "$VOUCHERX_RESULT_DIR/report"
        ;;
    launch|preflight)
        exec 8>"$state/launch.lock"
        flock -w 30 8
        mode=measure
        marker="$state/job.name"
        if [[ $1 == preflight ]]; then mode=smoke; prefix=b1-preflight-20261208; marker="$state/smoke.name"; fi
        if [[ -s "$marker" ]]; then cat "$marker"; exit 0; fi
        check
        shopt -s nullglob
        matches=("$root/results/$prefix"-*)
        case ${#matches[@]} in
            0) job=$(scripts/remote-test/start-job.sh "$prefix" bash "$state/night-run.sh" "$mode" 8>&-);;
            1) job=$(basename "${matches[0]}");;
            *) echo '试次目录不唯一' >&2; exit 1;;
        esac
        [[ $job =~ ^${prefix}-[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9]{6}$ ]]
        printf '%s\n' "$job" > "$marker.tmp"
        mv "$marker.tmp" "$marker"
        cat "$marker"
        ;;
    *) exit 2;;
esac
