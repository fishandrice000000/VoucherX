# VoucherX

VoucherX 是一个优惠券后端。商家发布活动，用户抢券并按申请号查询发券结果，商家再核销该券。Java 21 和 Spring Boot 提供 HTTP 接口，MySQL 保存库存、申请和核销记录，Redis 管理入口预占，RocketMQ 投递异步发券消息。抢券返回 `202` 时，申请已在 MySQL 受理，券由后续消费发出。

在维护环境中使用 WSL 构建和测试时，参见 [远程执行约定](AGENTS.md#远程执行)。

## 本地运行

需要 JDK 21、Maven、支持 `up --wait` 的 Docker Compose、Bash、curl 和 Python 3。在干净检出的仓库根目录打开同一个 Bash 会话，依次执行下面的命令。默认使用宿主机的 `8080`（应用）、`3306`（MySQL）、`6379`（Redis）、`9876`（NameServer）和 `10909`、`10911`、`8081`（Broker）。开始前确认这些端口空闲，Broker 的端口还用于其本地连接配置。[Compose 配置](compose.yaml)

### 启动中间件

从模板为本次运行生成 `.env` 和随机数据库密码。下面的命令使用新的 Compose 项目名和独立数据卷，并在已有 `.env` 时中止。开发凭据只用于本地演练。[环境变量模板](.env.example)

```bash
DRILL_PROJECT="voucherx-drill-$(python3 -c 'import secrets; print(secrets.token_hex(4))')"
(
  umask 077
  python3 - <<'PY'
from pathlib import Path
import secrets

template = Path(".env.example").read_text()
for name in ("VOUCHERX_DB_PASSWORD", "VOUCHERX_DB_ROOT_PASSWORD"):
    template = template.replace(name + "=\n", name + "=" + secrets.token_hex(16) + "\n")
with Path(".env").open("x") as env:
    env.write(template)
PY
) || exit 1

docker compose -p "$DRILL_PROJECT" up -d --build --wait --wait-timeout 120
docker compose -p "$DRILL_PROJECT" exec -T rocketmq-broker sh mqadmin updateTopic \
  -n rocketmq-namesrv:9876 -b 127.0.0.1:10911 -t VoucherX_ClaimGrant
docker compose -p "$DRILL_PROJECT" exec -T rocketmq-broker sh mqadmin updateSubGroup \
  -n rocketmq-namesrv:9876 -b 127.0.0.1:10911 -g voucherx-grant-consumer
```

### 启动应用并创建演练身份

给 JAR 单独配置数据源和中间件地址。应用启动时，Flyway 会把空库迁移到当前的 V5。健康检查通过后，写入与开发凭据对应的商家 `1001` 和用户 `2001`。以下初始化适用于新卷。[应用配置](src/main/resources/application.properties)

```bash
mvn -B -DskipTests package

source ./.env
export SPRING_DATASOURCE_URL="jdbc:mysql://127.0.0.1:${VOUCHERX_MYSQL_PORT}/${VOUCHERX_DB_NAME}"
export SPRING_DATASOURCE_USERNAME="$VOUCHERX_DB_USER"
export SPRING_DATASOURCE_PASSWORD="$VOUCHERX_DB_PASSWORD"
export VOUCHERX_CLAIM_REDIS_URI="redis://127.0.0.1:$VOUCHERX_REDIS_PORT"
export VOUCHERX_CLAIM_DELIVERY_NAMESERVER="127.0.0.1:$VOUCHERX_ROCKETMQ_NAMESRV_PORT"

export MERCHANT_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
export USER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
export SPRING_APPLICATION_JSON="$(python3 - <<'PY'
import json
import os

print(json.dumps({"voucherx.dev-auth.credentials": [
    {"token": os.environ["MERCHANT_TOKEN"], "role": "MERCHANT", "merchant-id": 1001},
    {"token": os.environ["USER_TOKEN"], "role": "USER", "user-id": 2001},
]}))
PY
)"

mkdir -p logs
java -jar target/voucherx-0.1.0-SNAPSHOT.jar --spring.profiles.active=dev \
  --server.address=127.0.0.1 > logs/basic-drill-app.log 2>&1 &
APP_PID=$!

for attempt in {1..60}; do
  if curl -fsS --max-time 2 http://127.0.0.1:8080/actuator/health >/dev/null 2>&1; then break; fi
  kill -0 "$APP_PID" 2>/dev/null || break
  sleep 1
done
curl -fsS --max-time 2 http://127.0.0.1:8080/actuator/health || exit 1

docker compose -p "$DRILL_PROJECT" exec -T mysql sh -c \
  'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE" --batch' <<'SQL'
SELECT version, success FROM flyway_schema_history WHERE version IS NOT NULL ORDER BY installed_rank;
INSERT INTO merchant (id, name) VALUES (1001, '演练商家');
INSERT INTO `user` (id, nickname) VALUES (2001, '演练用户');
SQL
```

## 走完一笔业务

用户在领取窗口内成功预占后即使离线，服务也会保留该名额。若预占回执丢失、MySQL 暂无申请，Java 巡检会凭 Redis 保存的原申请号、用户、活动版本和首次到达时间补受理。领取刚截止仍可继续，用券期已结束则按发券失败收尾。按原号 GET 可查到最终结果及成功领取的券。

普通提交、原号核实和 GET 共用 Redis 预占原号过滤器。热活动的新号可直接进入 Redis 令牌检查。过滤器重建时，请求短暂等待，超时可携原号重试。Redis 通信故障时，POST 和 GET 各有查回已受理原号的主库额度。

| 身份 | HTTP 操作 | 预期结果 |
| --- | --- | --- |
| 商家 | `POST /api/merchant/activities` | `201`，返回活动号 `A` 和 `firstPublication=true` |
| 用户 | `POST /api/activities/{A}/claims` | `202`，原申请号 `R` 为 `PENDING` |
| 用户 | `GET /api/claims/{R}` | `200`，发券完成后为 `SUCCEEDED`，返回券号 `C` |
| 商家 | `POST /api/merchant/redemptions` | `200`，返回核销号 `V`、券号 `C`、核销时刻 |
| 商家 | `GET /api/merchant/redemptions?requestNo={V}` | `200`，返回相同的核销回执 |

下面的示例发行两张券，领取和用券窗口以运行时刻为基准。Python 解析响应时会保留长整型 ID 的完整精度，并将响应里的活动号和券号直接传给后续接口。刚发布时可以遇到 `503 ENTRY_NOT_READY` 或 `503 BUSY`，示例每秒用同一申请号再试一次，最多等 60 秒。确认受理后，再用原号轮询主库结果。示例把业务原号和逐次 HTTP 回执留在 `tmp/basic-drill/`。遇到超时或 `OUTCOME_UNKNOWN` 时，保留原号和请求参数，查回或核实本次结果后再继续。

```bash
python3 - <<'PY'
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

out = Path("tmp/basic-drill")
out.mkdir(parents=True)
now = datetime.now(timezone.utc)
run = uuid4().hex
ids = {"P": "publish-" + run, "R": str(uuid4()), "V": "redeem-" + run}


def save_ids():
    (out / "ids.json").write_text(json.dumps(ids) + "\n")


def call(step, role, method, path, payload=None):
    headers = {"Authorization": "Bearer " + os.environ[role + "_TOKEN"]}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    record = {"step": step, "at": datetime.now(timezone.utc).isoformat(), "role": role,
              "method": method, "path": path, "request": payload}
    # 先写入原请求，连接中断时仍能按原号核实。
    (out / (step + "-request.json")).write_text(json.dumps(record) + "\n")
    try:
        response = urlopen(Request("http://127.0.0.1:8080" + path, data=body,
                                   headers=headers, method=method), timeout=5)
    except HTTPError as error:
        response = error
    with response:
        status, raw = response.status, response.read().decode()
    record.update(http=status, response=raw)
    with (out / "http.jsonl").open("a") as evidence:
        print(json.dumps(record, ensure_ascii=False), file=evidence)
    print(method, path, status, raw)
    return status, json.loads(raw)


def iso(minutes):
    return (now + timedelta(minutes=minutes)).isoformat()


save_ids()
status, published = call("publish", "MERCHANT", "POST", "/api/merchant/activities", {
    "publishRequestNo": ids["P"], "name": "VoucherX 本地演练",
    "faceValueCents": 500, "totalQuantity": 2, "bucketCount": 1,
    "claimWindow": {"start": iso(-1), "end": iso(30)},
    "useWindow": {"start": iso(-1), "end": iso(60)},
})
assert status == 201 and published["firstPublication"]
ids["A"] = published["activityId"]
save_ids()

deadline = time.monotonic() + 60
while True:
    status, claim = call("submit", "USER", "POST", f"/api/activities/{ids['A']}/claims", {
        "requestId": ids["R"],
    })
    if status != 503 or claim.get("code") not in {"ENTRY_NOT_READY", "BUSY"} or time.monotonic() >= deadline:
        break
    time.sleep(1)
assert status == 202 and (claim["status"], claim["requestId"], claim["activityId"]) == ("PENDING", ids["R"], ids["A"])

deadline = time.monotonic() + 60
while True:
    status, claim = call("query", "USER", "GET", f"/api/claims/{ids['R']}")
    if status != 200 or claim["status"] != "PENDING" or time.monotonic() >= deadline:
        break
    time.sleep(1)
assert status == 200 and claim["status"] == "SUCCEEDED"
coupon = claim["coupon"]
assert (coupon["claimRequestId"], coupon["activityId"], coupon["userId"]) == (ids["R"], ids["A"], 2001)
ids["C"] = coupon["id"]
save_ids()

path = "/api/merchant/redemptions"
status, receipt = call("redeem", "MERCHANT", "POST", path, {"requestNo": ids["V"], "couponId": ids["C"]})
assert status == 200 and (receipt["requestNo"], receipt["couponId"]) == (ids["V"], ids["C"])
status, replay = call("replay", "MERCHANT", "GET", path + "?" + urlencode({"requestNo": ids["V"]}))
assert status == 200 and replay == receipt and receipt["redeemedAt"]
PY
```

按这次的原申请号查看投递、发券终态和消费确认事件。日志和回执在应用停止后仍可查看。

```bash
REQUEST_ID="$(python3 -c 'import json; print(json.load(open("tmp/basic-drill/ids.json"))["R"])')"
grep -F "$REQUEST_ID" logs/basic-drill-app.log
```

### 停止

停止本次 JAR 和 Compose 项目。Compose 的命名卷会继续保留这笔演练数据。

```bash
kill "$APP_PID"
wait "$APP_PID" 2>/dev/null || true
docker compose -p "$DRILL_PROJECT" down
```

需要运行组件测试时，在 Docker 可用的环境执行 `mvn -B clean verify`。压测和故障评测另有独立脚本入口。[评测脚本](scripts/eval/README.md) · [WSL 远程测试](scripts/remote-test/README.md) · [评测结果](eval/README.md)
