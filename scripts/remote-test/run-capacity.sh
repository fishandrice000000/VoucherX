#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == --worker ]]; then
    shift
    config=$1
    shift
    out=${VOUCHERX_RESULT_DIR:?}
    # Broker 从容器中读取临时挂载的配置，任务外层目录由 mktemp 设为私有。
    umask 022
    cp -- "$config" "$out/input.toml"
    python3 -B -m unittest discover -s scripts/eval
    mvn -B -DskipTests clean package
    sha256sum target/voucherx-0.1.0-SNAPSHOT.jar > "$out/artifact-check.txt"
    exec "$(dirname -- "${BASH_SOURCE[0]}")/with-clock-sync-paused.sh" \
        python3 -B scripts/eval/run.py --config "$config" --out "$out/report" "$@"
fi

if (( $# < 1 )); then
    printf 'Usage: %s <WSL-config-path> [evaluation-options...]\n' "$0" >&2
    exit 2
fi
config=$(realpath -e -- "$1")
shift
test -f "$config"
script=$(realpath -- "${BASH_SOURCE[0]}")
preview=false
for argument in "$@"; do
    case "$argument" in
        --out|--out=*|--config|--config=*|--worker-*)
            printf 'The remote wrapper manages config, output and worker arguments: %s\n' "$argument" >&2
            exit 2
            ;;
    esac
    if [[ $argument == --dry-run || $argument == --list-scenarios ]]; then
        preview=true
    fi
done
if [[ $preview == true ]]; then
    cd -- "$(dirname -- "$script")/../.."
    exec python3 -B scripts/eval/run.py --config "$config" \
        --out "${TMPDIR:-/tmp}/voucherx-preview-$$" "$@"
fi
exec "$(dirname -- "$script")/start-job.sh" capacity "$script" --worker "$config" "$@"
