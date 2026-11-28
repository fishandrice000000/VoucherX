#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --worker ]]; then
    shift
    config=$1
    out=${VOUCHERX_RESULT_DIR:?}
    # Broker 从容器中读取临时挂载的配置，任务外层目录由 mktemp 设为私有。
    umask 022
    cp -- "$config" "$out/input.toml"
    python3 -B -m unittest discover -s scripts/eval
    mvn -B -DskipTests clean package
    exec "$(dirname -- "${BASH_SOURCE[0]}")/with-clock-sync-paused.sh" \
        python3 -B scripts/eval/run.py --config "$config" --out "$out/report"
fi

if (( $# != 1 )); then
    printf 'Usage: %s <WSL-config-path>\n' "$0" >&2
    exit 2
fi
config=$(realpath -e -- "$1")
test -f "$config"
script=$(realpath -- "${BASH_SOURCE[0]}")
exec "$(dirname -- "$script")/start-job.sh" capacity "$script" --worker "$config"
