#!/usr/bin/env bash
# 从主工作区导出配对所需的两个历史版本。WSL 的浅克隆只保留当前提交。
set -euo pipefail
cd -- "$(dirname -- "$0")/../.."
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
while read -r commit expected; do
    git archive "$commit" pom.xml src/main > "$stage/$commit.tar"
    (cd "$stage" && echo "$expected  $commit.tar" | sha256sum -c -)
done < <(python3 -B -c 'import sys; sys.path.insert(0, "eval/018-claim-entry-protection"); from d1_build import VERSIONS; print("\n".join(" ".join(v) for v in VERSIONS.values()))')
test "$(find "$stage" -name '*.tar' | wc -l)" -eq 2
remote='root="$HOME/voucherx-runner"; test -f "$root/.source-replica" && exec flock -n -E 75 "$root/.source.lock" rsync'
rsync -a --checksum --mkpath --rsync-path="$remote" "$stage/" voucherx-runner:voucherx-runner/state/d1/sources/
