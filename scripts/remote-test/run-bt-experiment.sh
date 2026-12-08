#!/usr/bin/env bash
set -euo pipefail
if (( $# == 0 )); then
    echo 'Usage: run-bt-experiment.sh --batch bt-001 [--trial 1|all] [--kind formal|prerun|rerun|directed|smoke] [--case NAME]' >&2
    exit 2
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
exec scripts/remote-test/start-job.sh bt-experiment scripts/remote-test/with-clock-sync-paused.sh python3 -B scripts/remote-test/bt_job.py "$@"
