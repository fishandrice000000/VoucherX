#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 3 )) || [[ ! $1 =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ || ! $2 =~ ^[0-9]{3,}-[a-z0-9][a-z0-9-]*$ ]]; then
    printf 'Usage: %s <wsl-job> <numbered-result> [sub-batch], e.g. JOB 008-consumer-concurrency 008-2\n' "$0" >&2
    exit 2
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
runner=${VOUCHERX_RUNNER_SSH:-voucherx-runner}
job=$1
out="$root/eval/$2"
destination="$out/raw"
if (( $# == 3 )); then
    if [[ ! $3 =~ ^[0-9]{3,}-[0-9]+$ || ${3%%-*} != "${2%%-*}" || -L "$destination" ]]; then
        printf 'Invalid sub-batch destination: %s/%s\n' "$destination" "$3" >&2
        exit 2
    fi
    destination="$destination/$3"
fi
mkdir -p -- "$(dirname -- "$destination")"
if [[ -e "$destination" || -L "$destination" ]]; then
    printf 'Archive already exists at %s\n' "$destination" >&2
    exit 1
fi
stage=$(mktemp -d "$out/.raw-XXXXXX")
trap 'if [[ -d "$stage" ]]; then rm -rf -- "$stage"; fi' EXIT
rsync -a --safe-links -e 'ssh -o BatchMode=yes -o StrictHostKeyChecking=yes' \
    "$runner:voucherx-runner/results/$job/" "$stage/"
status=$(cat "$stage/exit.status")
[[ $status =~ ^[0-9]+$ ]]
test -f "$stage/task.log"
mv -nT -- "$stage" "$destination"
test ! -d "$stage"
printf 'Archived %s with exit status %s\n' "$destination" "$status"
