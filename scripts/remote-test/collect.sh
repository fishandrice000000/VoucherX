#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 4 )) || [[ ! $1 =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ || ! $2 =~ ^(bt-[0-9]{3}|[0-9]{3,})-[a-z0-9][a-z0-9-]*$ ]]; then
    printf 'Usage: %s <wsl-job> <numbered-result> [sub-batch [pair-directory]], e.g. JOB 008-consumer-concurrency 008-2\n' "$0" >&2
    exit 2
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
runner=${VOUCHERX_RUNNER_SSH:-voucherx-runner}
[[ $2 =~ ^(bt-[0-9]{3}|[0-9]{3,})- ]]
series=${BASH_REMATCH[1]}
job=$1
out="$root/eval/$2"
destination="$out/raw"
if (( $# >= 3 )); then
    if [[ ! $3 =~ ^(bt-[0-9]{3}|[0-9]{3,})-[0-9]+$ || ${BASH_REMATCH[1]} != "$series" || -L "$destination" ]]; then
        printf 'Invalid sub-batch destination: %s/%s\n' "$destination" "$3" >&2
        exit 2
    fi
    destination="$destination/$3"
fi
if (( $# == 4 )); then
    if [[ ! $4 =~ ^pair-[0-9]{2}(-supplement-(diagnostic|reference)-[0-9]{2})?$ || -L "$destination" ]]; then
        printf 'Invalid pair destination: %s/%s\n' "$destination" "$4" >&2
        exit 1
    fi
    destination="$destination/$4"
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
