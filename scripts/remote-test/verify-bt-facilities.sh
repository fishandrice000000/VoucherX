#!/usr/bin/env bash
# 在 start-job.sh 的源码锁中运行离线矩阵与组件检查。
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
: "${VOUCHERX_RESULT_DIR:?请用 scripts/remote-test/start-job.sh 启动}"
case "${1:-all}" in
    all|--offline) ;;
    *) echo "Usage: $0 [--offline]" >&2; exit 2 ;;
esac
python3 -B -m unittest discover -s scripts/eval -p 'test_bt*.py' -v
python3 -B -m unittest discover -s scripts/eval -p 'test_bethere.py' -v
python3 -B -m unittest discover -s scripts/remote-test -p 'test_bt*.py' -v
otel_python=${BT_OTEL_PYTHON:-"$HOME/.venvs/voucherx-otel-analysis/bin/python"}
"$otel_python" -B eval/otel-analysis/test_analyze.py -v
python3 -B scripts/eval/bt_plan.py validate > "$VOUCHERX_RESULT_DIR/matrix.json"
python3 -B scripts/remote-test/bt_campaign.py plan > "$VOUCHERX_RESULT_DIR/campaign-plan.json"
if [[ ${1:-all} == --offline ]]; then
    exit 0
fi
mvn -B -ntp clean verify
mvn -B -ntp -f mock-channel/pom.xml clean verify
