#!/usr/bin/env bash
set -euo pipefail

out=${VOUCHERX_RESULT_DIR:?}
experiment=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
jar=target/voucherx-0.1.0-SNAPSHOT.jar
agent="$HOME/voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar"

sha256sum "$jar" "$agent" | tee "$out/artifact-check.txt"
printf '%s  %s\n' faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589 "$agent" | sha256sum -c -
cp -- "$experiment/"{run-wsl.sh,run.py,mysql_commit.py,commit-review.py} "$out/"
python3 -B -m unittest discover -s scripts/eval
exec scripts/remote-test/with-clock-sync-paused.sh \
    python3 -B "$experiment/run.py" --jar "$jar" --agent "$agent" --out "$out/report" "$@"
