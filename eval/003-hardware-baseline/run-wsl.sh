#!/usr/bin/env bash
set -euo pipefail

out=${VOUCHERX_RESULT_DIR:?}
experiment=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
jar=target/voucherx-0.1.0-SNAPSHOT.jar
printf '%s  %s\n' 79c79b231f25bce11be3bc90571fd2095ae54d69a2861df41e3c4ca074a9e76e "$jar" \
    | sha256sum -c - | tee "$out/artifact-check.txt"
cp -- "$experiment"/{capacity.py,run-wsl.sh} eval/002-otel-impact/observe.py "$out/"
python3 -B -m unittest discover -s scripts/eval
exec scripts/remote-test/with-clock-sync-paused.sh \
    python3 -B "$experiment/capacity.py" --jar "$jar" --out "$out/report" "$@"
