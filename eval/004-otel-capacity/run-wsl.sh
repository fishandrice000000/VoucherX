#!/usr/bin/env bash
set -euo pipefail

out=${VOUCHERX_RESULT_DIR:?}
experiment=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
jar=target/voucherx-0.1.0-SNAPSHOT.jar
agent="$HOME/voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar"
umask 022
printf '%s  %s\n' \
    79c79b231f25bce11be3bc90571fd2095ae54d69a2861df41e3c4ca074a9e76e "$jar" \
    faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589 "$agent" \
    | sha256sum -c - | tee "$out/artifact-check.txt"
cp -- "$experiment/compare.py" "$out/compare-004.py"
cp -- eval/002-otel-impact/{compare.py,observe.py,collector.yaml} eval/003-hardware-baseline/capacity.py \
    "$experiment/run-wsl.sh" "$out/"
python3 -B -m unittest discover -s scripts/eval
exec scripts/remote-test/with-clock-sync-paused.sh \
    python3 -B "$experiment/compare.py" --jar "$jar" --agent "$agent" --out "$out/report" "$@"
