# 到场 BeThere｜支持高并发的票务平台

BeThere 面向付费、无选座的场次。平台使用 Java 21、Spring Boot、MyBatis、MySQL、Redis 和 RocketMQ。场次、票价和库存以平台 MySQL 的提交记录为准。

## 在 WSL 启动平台

在仓库根目录使用远程同步脚本。WSL 副本位于 `~/voucherx-runner/src`，票务部署配置放在 `~/voucherx-runner/state/bethere`。先创建配置目录，将 [.env.example](.env.example) 复制为该目录下的 `.env`，填写本部署的独立密码，并将权限设为 600。

```bash
cd ~/voucherx-runner/src
state="$HOME/voucherx-runner/state/bethere"
mvn -B package
mvn -B -f mock-channel/pom.xml package
docker compose --env-file "$state/.env" up -d --build --wait
docker compose --env-file "$state/.env" exec -T rocketmq-broker sh mqadmin updateTopic -n rocketmq-namesrv:9876 -c BeThere -t BeThere_TicketWork
scripts/remote-test/run-bethere.sh
```

Compose 项目为 `bethere`，卷名由该项目单独生成。平台启动时通过 Flyway 在票务库建表。开发配置文件为 `$state/application.properties`。先在平台库创建该部署自己的主办方和观众，再为两个账号绑定凭据。

```properties
bethere.dev-auth.credentials[0].token=<主办方开发令牌>
bethere.dev-auth.credentials[0].role=organizer
bethere.dev-auth.credentials[0].organizer-id=101
bethere.dev-auth.credentials[1].token=<观众开发令牌>
bethere.dev-auth.credentials[1].role=user
bethere.dev-auth.credentials[1].user-id=102
```

## MQ 消费资源与切换

平台默认启用 `bethere.background.mode=isolated`。购票与原号查询、付款与支付恢复、渠道回调 HTTP 收悉分别借各自的池。三个 MQ 消费组分别使用独立回调线程和连接池。加上验票池，单实例七池合计最多占用平台 MySQL 的 172 个连接。

| 入口 | 线程 | 最小空闲 / 最大连接 | 配置前缀 |
| --- | ---: | ---: | --- |
| 购票与原号查询 | — | 6 / 24 | `spring.datasource.hikari` |
| 付款与支付恢复 | — | 12 / 48 | `bethere.database.ordinary.payment` |
| 渠道通知 HTTP 收悉 | — | 4 / 16 | `bethere.database.ordinary.callback` |
| 锁票 | 32 | 10 / 32 | `bethere.background.lock-order` |
| MQ 确认收款 | 32 | 5 / 32 | `bethere.background.payment-notice` |
| 出票 | 16 | 5 / 16 | `bethere.background.issue-ticket` |
| 验票 | — | 0 / 4 | `bethere.check-in.datasource.hikari` |
| Mock 渠道 MySQL | — | 2 / 64 | Mock 进程的 `spring.datasource.hikari` |

各池均可设置 `minimum-idle`、`maximum-pool-size`。三路消费分别设置 `concurrency`。同制品切为 `bethere.background.mode=shared` 后，只启用原通配组 G 和普通池，验票继续独立。共享线程默认 18，普通池默认 32 / 40。共享扩容在外部配置另设 `bethere.background.concurrency=32` 和 `spring.datasource.hikari.maximum-pool-size=56`。实际池预算见启动日志 `BETHERE_RUNTIME_SETTINGS`，SDK 的各组线程及标签见 `lock_consumer_started`。

G 由 `bethere.purchase.delivery.consumer-group` 配置。隔离模式在同一主题注册 G-lock-order、G-payment-notice 和 G-issue-ticket，分别订阅 LOCK_ORDER、PAYMENT_NOTICE 和 ISSUE_TICKET。切换或回退前记录旧组每队列位点、在途回调和三类待办，暂停新购票放量，等待在途完成并停止旧模式的全部实例。以新配置重启，核实各组订阅、队列分配及池预算，确认原号补投持续推进后恢复放量。各组续用自己的位点，新组从 Broker 保留区间起点读取。旧组重试及死信按旧组核对；空窗遗留的申请、通知和已付款订单由主库巡检分别按原号补投。

## 场次发布

主办方凭 Bearer 令牌调用 `POST /api/organizer/sessions`。先在主办方表创建对应 ID。票价以分计，售票和入场窗口均含开始、不含结束。

```json
{"publishRequestNo":"opening-001","name":"周末演出","priceCents":18000,"totalQuantity":10,"bucketCount":3,"saleWindow":{"start":"2027-03-10T08:00:00Z","end":"2027-03-10T10:00:00Z"},"admissionWindow":{"start":"2027-03-10T09:00:00Z","end":"2027-03-10T11:00:00Z"}}
```

首次提交返回 201 和场次号。相同发布配置和原号可重放，返回 200 和同一场次号。

## 购票与锁票

先在票务库创建 `audience_account` 并给开发凭据配置 `role=user` 和 `user-id`。平台使用 `bethere.redis.uri` 和 `bethere.mq.nameserver` 连接本部署。观众以 Bearer 凭据提交 `POST /api/sessions/{sessionId}/purchase-requests`，正文为 `{"requestId":"<首次发送前保存的 UUIDv4>"}`。收到 202 后按原号调用 `GET /api/purchase-requests/{requestId}`。锁票后可从 `order` 取得原单、来源桶、成交价和绝对付款截止。默认付款窗口为 10 分钟。入口按已受理待锁的积压调速，部署参数 `bethere.admission.mode=fixed` 可切换为固定速率。

### 单 Broker 同步受理试验

默认 `bethere.purchase.handoff=mysql`，申请在主库提交后答复。试验档先为单 Broker 设置 `flushDiskType=SYNC_FLUSH` 并重启，在平台环境提供至少 32 字节的高熵 `BT_PURCHASE_RECEIPT_SECRET`，同一部署重启沿用密钥。平台配置如下。

```properties
bethere.purchase.handoff=broker
bethere.purchase.registration.mode=adaptive
bethere.purchase.registration.workers=4
```

检查启动日志的 `flushDiskType=SYNC_FLUSH` 和 `BETHERE_RUNTIME_SETTINGS`。仅完整购票申请等待刷盘。LOCK_ORDER 保留 UUID 消息体和 Key，`BT_APPLICATION` 绑定原号、账号、场次、版本、原到达时间和实例。消费端先合批登记，再按原号锁票，终态提交后确认。主库巡检继续补投已登记的纯原号。支付和出票消息已有主库待办，无需等本次刷盘。

收到 202 后保存响应头 `X-BeThere-Receipt`，查询时在同名请求头带回。凭证与本人和原号绑定，仅证明受理。发送超时的当次请求只核实 Redis，无法确认时返回 503 `OUTCOME_UNKNOWN`，保留原号。GET 只读，核实 POST 和后台预占巡检可沿原号补送。等待付款仍以查出的原订单为准。

本档用于固定拓扑的单实例实验。切换前停新购票，保持消费，逐队列核对位点、重试、死信、在途预占与主库待处理，排清后再切换配置、制品和密钥。运行期间不更换节点或刷盘配置。基线丢失时旧版暂停。重建原号位图若发现未绑定的暂停版本，将暂停全局新预占并仅保留有预算的查回。排清重试和死信，逐号核对完整消息、主库和库存，恢复可信绑定后使 `bethere:purchase-filter:ready` 失效并核实重建，再恢复放号。主库登记前无法抵御唯一磁盘永久损坏和消息到期清理。试验入口和原件说明见[远程测试](scripts/remote-test/README.md)。

## 付款与独立渠道

观众点击付款时调用 `POST /api/orders/{orderId}/payments`，正文为 `{"attemptId":"<本次尝试号>"}`。观众取消同一订单可调用 `POST /api/orders/{orderId}/cancel`。付款结果未知时沿用尝试号，按购票原号查询已提交的进度。

独立的 `mock-channel` 服务使用 `channel-mysql` 和渠道自己的 Flyway V1。默认回调平台的 `/api/payment-notifications`，通知收悉后按原号经 MQ 确认收款。变更平台端口时一并修改 `BETHERE_CALLBACK_URL`。渠道池默认为 2–16 个连接。可在票务部署的 `.env` 设置 `BETHERE_MOCK_ENV_FILE` 指向独立的渠道环境文件，覆盖 `BETHERE_MOCK_*`、连接池或回调重试参数。未付关单、已付待出票和全额退款进度均由原订单裁决。

## 取票与验票

观众轮询原号时，平台可用 Redis 返回已持久受理的本人 `PENDING`。锁票成功或失败提交后清除该号缓存，后续查回走主库取得订单或失败原因。默认有效期为 `5000ms` 加均匀随机的 `0..2000ms`（含端点），从开始回源读取或首次写入 MQ 确认快照计时，命中不续期。可在平台配置中覆盖 `bethere.lookup.pending-cache.base-ttl` 和 `bethere.lookup.pending-cache.max-jitter`，后者设为 `0ms` 即固定 TTL。

平台确认收款后按原订单异步出票。观众用购票原号查询 `GET /api/purchase-requests/{requestId}`。看到 `ISSUED` 时，`order.ticketId` 即为该订单的电子票号。验票后用同一原号可查到 `CHECKED_IN` 和同一张票。

主办方调用 `POST /api/organizer/check-ins`，提交 `{"ticketId":123,"requestNo":"gate-001"}`。成功回执保存原验票号、票号和 `checkedInAt`。终端可用 `GET /api/organizer/check-ins?requestNo=gate-001` 查回本主办方的原回执。原号同票重复提交返回相同回执。

通过 WSL [远程测试入口](scripts/remote-test/README.md)运行单笔冒烟。每个任务目录的 `client/` 保存逐次 HTTP 回执，`ledger/` 保存平台库与渠道库快照、资源配置以及逐原号核对结果。[票务发生器与资金库存复算](scripts/eval/README.md)

## 验证与历史

在 WSL 执行 `mvn -B test` 运行单元测试，`mvn -B verify` 同时运行组件测试。远程执行和回收入口见[远程测试指南](scripts/remote-test/README.md)。券版交接源码保存在 Git 提交 `8213fee`，原场实测见[历史评测索引](eval/README.md)。

[BeThere 性能复测操作手册](scripts/eval/bethere-experiments.md)提供十批实验的冻结输入、部署、回收和离线复算入口。限流与分桶复测保留 250 ms 查锁票，首次查见待支付后付款一次。两批的付款至出票时长按原单离线复算。[出票计时与分母](scripts/eval/bethere-experiments.md#付款实发至出票提交)
