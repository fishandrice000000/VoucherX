#!/usr/bin/env bash
set -euo pipefail

source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
runner=${VOUCHERX_RUNNER_SSH:-voucherx-runner}
destination=$runner:voucherx-runner/src/

case "${1:---preview}" in
    --preview) mode=(--dry-run) ;;
    --apply) mode=() ;;
    *) printf 'Usage: %s [--preview|--apply]\n' "$0" >&2; exit 2 ;;
esac
if (( $# > 1 )); then
    printf 'Usage: %s [--preview|--apply]\n' "$0" >&2
    exit 2
fi

if [[ $(git -C "$source_dir" rev-parse --show-toplevel) != "$source_dir" || ! -f $source_dir/pom.xml ]]; then
    printf 'VoucherX source workspace not found at %s\n' "$source_dir" >&2
    exit 2
fi

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
snapshot=$scratch/src
head=$(git -C "$source_dir" rev-parse HEAD)

# The load runner reads Git HEAD and status. Carry just the current commit,
# with a fresh index, without copying the original repository metadata.
git clone --quiet --depth 1 --no-tags --no-checkout --single-branch --template= \
    "file://$source_dir" "$snapshot"
test "$(git -C "$snapshot" rev-parse HEAD)" = "$head"
git -C "$snapshot" read-tree HEAD

source_filters=(
    --include='/.env.example'
    --exclude='.env' --exclude='.env.*'
    --exclude='/.codex/' --exclude='/.pi/' --exclude='/.idea/' --exclude='/.vscode/'
    --exclude='/eval/*/raw/' --exclude='/eval/*/.raw-*/'
    --exclude='/docs/' --exclude='target/' --exclude='node_modules/'
    --exclude='logs/' --exclude='tmp/' --exclude='temp/' --exclude='*.log'
    --exclude='*.tmp' --exclude='*.swp' --exclude='*.swo' --exclude='*~'
    --exclude='*.iml' --exclude='.DS_Store' --exclude='Thumbs.db'
    --exclude='__pycache__/' --exclude='*.pyc'
)
rsync -a --no-owner --no-group --safe-links --exclude='.git' \
    "${source_filters[@]}" "$source_dir/" "$snapshot/"
changes=$(rsync -a --no-owner --no-group --safe-links --dry-run --checksum \
    --delete --itemize-changes --exclude='.git' "${source_filters[@]}" "$source_dir/" "$snapshot/")
if [[ -n $changes || $(git -C "$source_dir" rev-parse HEAD) != "$head" ]]; then
    printf 'VoucherX source changed while taking the snapshot. Retry after edits settle.\n' >&2
    exit 1
fi

# This guard runs in the destination SSH shell before rsync starts.
remote='root="$HOME/voucherx-runner"; test -d "$root" && test ! -L "$root" && test -d "$root/src" && test ! -L "$root/src" && test -f "$root/.source-replica" && test ! -L "$root/.source-replica" && exec flock -n -E 75 "$root/.source.lock" rsync'

rsync -a --no-owner --no-group --safe-links --checksum --delay-updates \
    --delete-delay --itemize-changes "${mode[@]}" \
    -e 'ssh -o BatchMode=yes -o StrictHostKeyChecking=yes' --rsync-path="$remote" \
    --exclude='/.git/config' --exclude='/.git/hooks/' --exclude='/.git/logs/' \
    "${source_filters[@]}" "$snapshot/" "$destination"
