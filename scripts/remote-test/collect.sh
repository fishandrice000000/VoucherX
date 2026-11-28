#!/usr/bin/env bash
set -euo pipefail

if (( $# != 2 )) || [[ ! $1 =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ || ! $2 =~ ^[0-9]{3,}-[a-z0-9][a-z0-9-]*$ ]]; then
    printf 'Usage: %s <wsl-job> <numbered-result>, e.g. 001-capacity-baseline\n' "$0" >&2
    exit 2
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
runner=${VOUCHERX_RUNNER_SSH:-voucherx-runner}
job=$1
out="$root/eval/$2"
mkdir -p -- "$out"
if [[ -e "$out/raw" || -L "$out/raw" ]]; then
    printf 'Archive already exists at %s\n' "$out/raw" >&2
    exit 1
fi
stage=$(mktemp -d "$out/.raw-XXXXXX")
trap 'if [[ -d "$stage" ]]; then rm -rf -- "$stage"; fi' EXIT
rsync -a --safe-links -e 'ssh -o BatchMode=yes -o StrictHostKeyChecking=yes' \
    "$runner:voucherx-runner/results/$job/" "$stage/"
status=$(cat "$stage/exit.status")
[[ $status =~ ^[0-9]+$ ]]
test -f "$stage/task.log"
mv -nT -- "$stage" "$out/raw"
test ! -d "$stage"
printf 'Archived %s with exit status %s\n' "$out/raw" "$status"
