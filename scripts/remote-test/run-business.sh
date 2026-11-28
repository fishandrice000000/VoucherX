#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ ${1:-} != --worker ]]; then
    if (( $# != 3 )) || [[ ! $2 =~ ^[a-z0-9][a-z0-9_-]*$ || ! $3 =~ ^[0-9]{1,5}$ ]] || (( 10#$3 < 1024 || 10#$3 > 65535 )); then
        printf 'Usage: %s <isolated-compose-directory> <compose-project> <application-port>\n' "$0" >&2
        exit 2
    fi
    deploy=$(realpath -e -- "$1")
    test -f "$deploy/compose.yaml"
    test -f "$deploy/.env"
    script=$(realpath -- "${BASH_SOURCE[0]}")
    exec "$(dirname -- "$script")/start-job.sh" business "$script" --worker "$deploy" "$2" "$((10#$3))"
fi

shift
deploy=$1
project=$2
port=$3
out=${VOUCHERX_RESULT_DIR:?}
mvn -B -DskipTests clean package
jar=$(realpath target/voucherx-0.1.0-SNAPSHOT.jar)
sha256sum "$jar" > "$out/jar.sha256"
export VOUCHERX_DRILL_README="$PWD/README.md" VOUCHERX_DRILL_RESULTS="$out/http"
export VOUCHERX_DRILL_PORT="$port"
cd "$deploy"

# Compose 部署目录和凭据由调用者在 WSL state 中准备。
source ./.env
export SPRING_DATASOURCE_URL="jdbc:mysql://127.0.0.1:${VOUCHERX_MYSQL_PORT:?}/${VOUCHERX_DB_NAME:?}"
export SPRING_DATASOURCE_USERNAME=${VOUCHERX_DB_USER:?}
export SPRING_DATASOURCE_PASSWORD=${VOUCHERX_DB_PASSWORD:?}
export VOUCHERX_CLAIM_REDIS_URI="redis://127.0.0.1:${VOUCHERX_REDIS_PORT:?}"
export VOUCHERX_CLAIM_DELIVERY_NAMESERVER="127.0.0.1:${VOUCHERX_ROCKETMQ_NAMESRV_PORT:?}"

# 先排除已有监听者，避免健康探测误命中另一实例。
python3 - "$port" <<'PY'
import socket
import sys

with socket.socket() as sock:
    sock.bind(("127.0.0.1", int(sys.argv[1])))
PY

MERCHANT_TOKEN=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
USER_TOKEN=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
export MERCHANT_TOKEN USER_TOKEN
SPRING_APPLICATION_JSON=$(python3 - <<'PY'
import json
import os

print(json.dumps({"voucherx.dev-auth.credentials": [
    {"token": os.environ["MERCHANT_TOKEN"], "role": "MERCHANT", "merchant-id": 1001},
    {"token": os.environ["USER_TOKEN"], "role": "USER", "user-id": 2001},
]}))
PY
)
export SPRING_APPLICATION_JSON
java -Xms128m -Xmx512m -XX:ActiveProcessorCount=4 -jar "$jar" \
    --spring.profiles.active=dev --server.address=127.0.0.1 --server.port="$port" > "$out/app.log" 2>&1 &
app=$!
trap 'kill "$app" 2>/dev/null || true; wait "$app" || true' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
timeout 90 bash -c '
    until curl -fsS --max-time 2 "http://127.0.0.1:$1/actuator/health" > "$2/health.json" 2>/dev/null; do
        kill -0 "$3" || exit 1
        sleep 1
    done
    kill -0 "$3"
' health-check "$port" "$out" "$app"

mysql_query() {
    docker compose -p "$project" exec -T mysql sh -c \
        'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" --batch'
}
mysql_query > "$out/flyway.tsv" <<'SQL'
SELECT version, success FROM flyway_schema_history WHERE version IS NOT NULL ORDER BY installed_rank;
INSERT INTO merchant (id, name) VALUES (1001, '演练商家') ON DUPLICATE KEY UPDATE id = id;
INSERT INTO `user` (id, nickname) VALUES (2001, '演练用户') ON DUPLICATE KEY UPDATE id = id;
SQL

python3 - <<'PY'
from pathlib import Path
import os

# 复用根 README 的运行示例，统一演练的 HTTP 流程和回执格式。
path = Path(os.environ["VOUCHERX_DRILL_README"])
section = path.read_text().split("## 走完一笔业务", 1)[1]
code = section.split("python3 - <<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
assert code.count('Path("tmp/basic-drill")') == 1
assert code.count("http://127.0.0.1:8080") == 1
code = code.replace('Path("tmp/basic-drill")', 'Path(os.environ["VOUCHERX_DRILL_RESULTS"])')
code = code.replace("http://127.0.0.1:8080", "http://127.0.0.1:" + os.environ["VOUCHERX_DRILL_PORT"])
exec(compile(code, str(path), "exec"))
PY

python3 - <<'PY' | mysql_query > "$out/business-db.tsv"
from pathlib import Path
from uuid import UUID
import json
import os

ids = json.loads((Path(os.environ["VOUCHERX_DRILL_RESULTS"]) / "ids.json").read_text())
activity = int(ids["A"])
coupon = int(ids["C"])
request = UUID(ids["R"]).hex
redemption = ids["V"].encode().hex()
print(f"""
SELECT status, COUNT(*) FROM claim_request WHERE request_id=UNHEX('{request}') GROUP BY status;
SELECT 'issued', COUNT(*) FROM user_coupon WHERE id={coupon} AND activity_id={activity} AND user_id=2001;
SELECT 'redeemed', COUNT(*) FROM coupon_redemption WHERE coupon_id={coupon} AND merchant_id=1001 AND request_no=UNHEX('{redemption}');
SELECT 'remaining', SUM(remaining_quantity) FROM stock_bucket WHERE activity_id={activity};
""")
PY
for row in SUCCEEDED issued redeemed remaining; do
    grep -Fx "$row"$'\t1' "$out/business-db.tsv"
done
request=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["R"])' "$out/http/ids.json")
grep -F "$request" "$out/app.log" > "$out/claim-events.log"
