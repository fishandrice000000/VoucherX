#!/usr/bin/env bash
set -euo pipefail

out=${VOUCHERX_RESULT_DIR:?}
experiment=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
jar=target/voucherx-0.1.0-SNAPSHOT.jar
agent="$HOME/voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar"

sha256sum "$jar" "$agent" | tee "$out/artifact-check.txt"
printf '%s  %s\n' faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589 "$agent" | sha256sum -c -
cp -- "$experiment/"{run-wsl.sh,run.py,mysql_commit.py,commit-review.py,sql-review.py} "$out/"
python3 -B -m unittest discover -s scripts/eval
status=0
scripts/remote-test/with-clock-sync-paused.sh \
    python3 -B "$experiment/run.py" --jar "$jar" --agent "$agent" --out "$out/report" "$@" || status=$?

# 采集退出并恢复校时后复算。计量无效的尝试同样保留诊断回执。
if [[ -f "$out/measurement.json" ]] && python3 -c '
import json, sys
sys.exit(not json.load(open(sys.argv[1]))["phase"].startswith("sql-"))
' "$out/measurement.json" && [[ -f "$out/report/steady-summary.json" ]]; then
    python3 -B "$experiment/timeline.py" "$out/report" --include-warmup --out "$out/timeline.json"
    for round in "$out"/report/mix-*; do
        "${VOUCHERX_OTEL_PYTHON:-$HOME/.venvs/voucherx-otel-analysis/bin/python}" -B \
            "$experiment/sql-review.py" "$round" --timeline "$out/timeline.json" --out "$round/sql-review.json" || status=1
    done
fi
exit "$status"
