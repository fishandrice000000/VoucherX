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

平台默认启用 `bethere.background.mode=isolated`。购票与原号查询、付款与支付恢复、渠道回调 HTTP 收悉分别借各自的池。锁票、出票各有独立 MQ 回调线程和连接池。加上验票池，单实例六池合计最多占用平台 MySQL 的 204 个连接。新部署的 Compose 默认允许 256 个连接，已有部署请核实 `BETHERE_MYSQL_MAX_CONNECTIONS` 及数据库实际值。

| 入口 | 线程 | 最小空闲 / 最大连接 | 配置前缀 |
| --- | ---: | ---: | --- |
| 购票与原号查询 | — | 6 / 24 | `spring.datasource.hikari` |
| 付款与支付恢复 | — | 12 / 96 | `bethere.database.ordinary.payment` |
| 渠道通知 HTTP 收悉 | — | 4 / 32 | `bethere.database.ordinary.callback` |
| 锁票 | 32 | 10 / 32 | `bethere.background.lock-order` |
| 出票 | 16 | 5 / 16 | `bethere.background.issue-ticket` |
| 验票 | — | 0 / 4 | `bethere.check-in.datasource.hikari` |

各池均可设置 `minimum-idle`、`maximum-pool-size`。两路消费分别设置 `concurrency`。同制品切为 `bethere.background.mode=shared` 后，只启用共享组 G，订阅两个业务标签 和普通池，验票继续独立。共享线程默认 18，普通池默认 32 / 40。共享扩容在外部配置另设 `bethere.background.concurrency=32` 和 `spring.datasource.hikari.maximum-pool-size=56`。实际池预算见启动日志 `BETHERE_RUNTIME_SETTINGS`，SDK 的各组线程及标签见 `lock_consumer_started`。

G 由 `bethere.purchase.delivery.consumer-group` 配置。隔离模式在同一主题注册 G-lock-order 和 G-issue-ticket，分别订阅 `LOCK_ORDER` 和 `PAYMENT_CONFIRMED`。锁票组及位点沿用。V7 增加独立发件箱，保留通知表以及既往支付、订单和原始资料。

升级使用全新隔离环境，或先停购票及付款写入，让旧制品排清各组位点、在途、重试、死信、支付通知和未履约订单。核实没有超期原号、待查冲突或退款义务后，备份平台库及旧组位点，再停止旧实例。切换后先核对两组订阅和八队列分配，再恢复写入。沿用出票组在旧流量末尾的位点，旧收款组留作审计。新环境允许消费者在首笔收款之前从空主题开始。隔离与共享模式互换时分别核对将要启用组的位点与留存消息。

回退前停写并用当前制品排空事件发布、消费、出票和全额退款。旧制品切换后无法消费留存的支付事件，回退前须核对目标组位点并保证切换区间的每个原号均已结清。保留 V7 和历史证据，无需反向改库。

## 场次发布

主办方凭 Bearer 令牌调用 `POST /api/organizer/sessions`。先在主办方表创建对应 ID。票价以分计，售票和入场窗口均含开始、不含结束。

```json
{"publishRequestNo":"opening-001","name":"周末演出","priceCents":18000,"totalQuantity":10,"bucketCount":3,"saleWindow":{"start":"2027-03-10T08:00:00Z","end":"2027-03-10T10:00:00Z"},"admissionWindow":{"start":"2027-03-10T09:00:00Z","end":"2027-03-10T11:00:00Z"}}
```

首次提交返回 201 和场次号。相同发布配置和原号可重放，返回 200 和同一场次号。

## 购票与锁票

先在票务库创建 `audience_account` 并给开发凭据配置 `role=user` 和 `user-id`。平台使用 `bethere.redis.uri` 和 `bethere.mq.nameserver` 连接本部署。观众以 Bearer 凭据提交 `POST /api/sessions/{sessionId}/purchase-requests`，正文为 `{"requestId":"<首次发送前保存的 UUIDv4>"}`。收到 202 后按原号调用 `GET /api/purchase-requests/{requestId}`。锁票后可从 `order` 取得原单、来源桶、成交价和绝对付款截止。默认付款窗口为 10 分钟。入口按已受理待锁的积压调速，部署参数 `bethere.admission.mode=fixed` 可切换为固定速率。

### 单 Broker 同步受理和订单裁决

购票使用单 Broker 和固定签名密钥。[Broker 配置](docker/rocketmq/broker.conf)启用 `SYNC_FLUSH`。修改已有部署后须重启 Broker。平台启动时核对一台主 Broker 的实际刷盘设置，日志中应有 `flushDiskType=SYNC_FLUSH` 和 `BETHERE_RUNTIME_SETTINGS`。启动脚本首次生成独立的 `$state/purchase-receipt.secret`，重启和灾备时保留同一密钥。也可通过 `BT_PURCHASE_RECEIPT_SECRET` 提供至少 32 字节的独立高熵值。运行期保持拓扑、密钥和刷盘设置稳定。

1. Redis 预占记录原号、账号、场次、版本和首次到达时间。LOCK_ORDER 用原号做消息体和 Key，`BT_APPLICATION` 绑定完整申请和 Redis 实例。锁票申请和支付成功事件均要求 Broker 刷盘确认。确认后答复 202，保存响应头 `X-BeThere-Receipt`，GET 时在同名请求头带回。202 证明受理，锁票以查出的订单为准。发送超时当次仅核实 Redis，无确认返回 503 `OUTCOME_UNKNOWN`，保留原号。
2. 锁票组验签后先用只读事务查终态和桶数，再按桶尝试写事务。成功在同一事务扣桶和建单。确定性业务失败写入同表的 `LOCK_FAILED`，查询返回失败原因，不占购票资格。技术错误回滚并交 MQ 重试。原号唯一索引防止重复扣库存，终态提交后才能 ACK。
3. GET 只读。原占用尚未确认时，原号重提或 Redis 巡检可以补送同一签名申请。已确认超过 60 秒仍无结果只告警。AIMD 和固定限流硬保护查询全局未结清占用，包括尚未获得刷盘确认的占用和已裁决待结清的短暂间隔。

新购票令牌默认启用 AIMD，从 180/s 起步，最高 200/s，每次上调 20/s 或乘以 0.80 降速。切换到固定模式后默认补充 180/s。两种模式都使用 50 个令牌的桶，每 250 ms 采样，未结清占用达到 500 时当轮暂停新增预占。AIMD 在占用超过 120 且连续两个窗口的 Broker 发送确认量都超过首次裁决量时降速。每次乘性降速生效后，从触发该次降速的采样起再收集两个完整增长窗口，默认约 500 ms 后才可再次降速。窗口数由 `bethere.admission.growth-samples` 配置。

正常放行时，最近两个完整窗口的未结清预占均不超过 60，每窗的 Broker 发送确认量均不超过该窗首次锁票裁决量，且至少一窗出现过载拒绝，AIMD 才加性升速。AIMD 和固定模式在硬保护或样本过期后也逐窗核对预占和发送确认量，满足后恢复放行。恢复与升速的窗口数由 `bethere.admission.resume-samples` 配置。

### 故障恢复与切换

- 实际锁票组的 `%DLQ%<组名>` 是自动恢复来源。默认每 10 秒检查，冷却 60 秒，每轮最多 128 项，单实例每秒最多发送 16 次，每原号最多自动恢复 2 轮。对应 `bethere.purchase.dead-letter.` 下的 `scan-delay`、`cooldown`、`batch-size`、`rate-per-second`、`max-rounds`。超龄阈值为 `bethere.purchase.delivery.pending-alert-age`。
- 仅实际死信进入 `lock_dead_letter`。队列位点去重，按原号和恢复轮次唯一领取。重投沿用原申请，同号再次实际死信才能领取下一轮。检查 `MANUAL`、`UNKNOWN`、遗留的 `CLAIMED`、未决的 `SENT` 和位点缺口。先查原订单，再核对签名、重试和 Broker 证据。必要时人工按原号恢复，禁止重置轮数或重新预占。单盘永久丢失、消息过期或恢复时证据不足均需人工处理。
- Redis 短时不可读保留现场。实例变化、持有人与到期目录不符等失信情形封住旧版并限制全局新预占。同版已签名消息仍可完成。人工先停止新投递，核查旧版所有在途、队列位点、重试、死信、恢复记录、原号裁决和库存。证据不足保持暂停。经核账确认后，在停写窗口按场次和原版本条件将无绑定且已完成停占的暂停行推进至 `REBUILDING`，版本加一，清除准备额度。让 `bethere:purchase-filter:ready` 失效并核实重建及场次开放。禁止将新实例直接绑回失信的旧版本。
- 从旧制品升级前停新申请，排空预占、主库待处理、Broker 在途、重试和死信，停止旧实例并备份数据库。V5 检查旧表对应关系并把历史结果迁入订单表，核对后移除申请表，V6 建立死信记录。MySQL DDL 不能整批回滚。迁移中断先核对实际结构和备份，禁止盲目重跑。旧版无法直接回退到新库。移除旧的 `bethere.purchase.handoff`、`bethere.purchase.registration.*` 和 `bethere.recovery.lock-order.*` 配置。运行回执中的 `handoff=broker` 和 `outcome-store=ticket_order` 仅供核验。

## 付款与独立渠道

观众点击付款时调用 `POST /api/orders/{orderId}/payments`，正文为 `{"attemptId":"<本次尝试号>"}`。观众取消同一订单可调用 `POST /api/orders/{orderId}/cancel`。付款结果未知时沿用尝试号，按购票原号查询已提交的进度。

默认在独立虚拟线程中执行付款。原 HTTP 请求的总预算为 5 秒，从提交起包含排队、渠道调用及等待平台确认。`bethere.payment.executor.` 下的 `enabled=true`、`concurrency=128`、`queue-capacity=64`、`queue-timeout=250ms`、`response-timeout=5s`、`shutdown-timeout=10s` 均可配置。关闭执行器时在请求线程开始处理，仍可异步等待已在执行的确认。实际预算见启动回执。

- 队满、排队超时、停机拒绝或付款准备借连接失败时，返回 503 `PAYMENT_BUSY`。准备借连接失败另带 `reason=PREPARATION_CONNECTION`。本次调用没有发起渠道扣款，允许退避后按原尝试号重试。
- 渠道熔断时，新的付款尝试直接给出 503 `PAYMENT_BUSY` 和 `reason=CHANNEL_CIRCUIT_OPEN`。平台在独立额度内只读核实订单归属及原尝试，最多同时核实 8 笔。已付同号可查回原结果，可能已发的尝试仍待确认。此路径无付款执行排队、支付意图写入或出站扣款。
- 可能已发送且平台未核实结论，或原 HTTP 等待到期时，返回 504 `PAYMENT_RESULT_UNKNOWN`。保留原单、原尝试及已锁票额。客户端断开或先超时时可能收不到响应，可用购票原号查询平台已经提交的进度。按原尝试重放，明确拒付且原单仍可付款时才可使用新尝试号。
- 平台已提交匹配的实收后，返回 200，原尝试的 `attemptStatus=PAID`，附订单、支付号、尝试号及交易号。出票由已提交的事件后台驱动，按购票原号查票。

付款意图和可能发送标记默认合并提交，可用 `bethere.payment.merge-prepare=false` 改为两次事务。事务提交后要取得当前请求的发送权才调用渠道。同步回执、回调和主动查关单可共享逐字段匹配的实收结果。付款跟随期间释放执行名额和数据库资源。全实例 `bethere.payment.confirmation-waiter-capacity` 默认 512。预算耗尽时撤销本次订阅，继续保留在途裁决。明确未执行或已回滚时可选一位跟随者接管一次平台确认。移除旧部署的 `bethere.payment.confirmation-wait`。跨实例通过原订单行锁和数据库唯一约束裁决。首次确认记录 DIRECT、NOTICE 或 RECONCILE，同事务登记唯一 `PAYMENT_CONFIRMED` 事件及待出票义务。

发件箱提交后立即异步首投，使用独立 8 线程和 256 项队列。单 Broker 必须实际启用同步刷盘，发送需取得 `SEND_OK` 才记录发布时间。默认由一个线程合批更新，最多 32 条或等待 100 ms。首投、写回失败或重启后按稳定事件 ID 恢复。出票消费和待履约巡检复用原单裁决。巡检直接出票或在到达入场截止时原子返桶并登记全额退款。运行参数由 `bethere.payment.outbox.*` 和 `bethere.recovery.issue-ticket.*` 配置，实际值写入启动回执。

每个实例按 Redis、RocketMQ 和付款渠道分别共享熔断状态，配置前缀为 `bethere.breaker.redis.`、`bethere.breaker.rocketmq.`、`bethere.breaker.payment-channel.`。各依赖默认在统计窗口内至少有 8 次已完成调用且故障占比达到 50% 时开路。

- Redis 和 RocketMQ 的统计窗口为 10 秒，冷却 3 秒后半开试探 2 次。Redis 开路后，已有购票原号可按有界预算回查主库。MQ 开路期间，已有消息仍按本地事务裁决，待补送的死信和支付事件保留原身份。
- 付款渠道的统计窗口为 2.5 秒，冷却 1 秒后半开试探 3 次。渠道调用默认 300 ms 建连、1 s 完整 HTTP 响应。开路时暂停扣款、主动查关单和退款，仍接收回调，现有订单和资金义务按原号恢复。

独立的 [mock-channel](mock-channel/README.md) 在进程内保存支付、关单、退款和回调事实，重启后账本清空。默认回调平台的 `/api/payment-notifications`。平台完成资金确认、核实一致的已提交实收或持久登记异常证据后返回 204。同号通知冲突保留原文并触发主动查单。变更平台端口时一并修改 `BETHERE_MOCK_CALLBACKURL`。票务部署的 `.env` 可通过 `BETHERE_MOCK_ENV_FILE` 加载独立的 Mock 模拟耗时、故障、回调预算和评测凭据。

## 取票与验票

观众轮询原号时，平台可用 Redis 返回已持久受理的本人 `PENDING`。锁票成功或失败提交后清除该号缓存，后续查回走主库取得订单或失败原因。默认有效期为 `5000ms` 加均匀随机的 `0..2000ms`（含端点），从开始回源读取或首次写入 MQ 确认快照计时，命中不续期。可在平台配置中覆盖 `bethere.lookup.pending-cache.base-ttl` 和 `bethere.lookup.pending-cache.max-jitter`，后者设为 `0ms` 即固定 TTL。

平台确认收款后按原订单异步出票。观众用购票原号查询 `GET /api/purchase-requests/{requestId}`。看到 `ISSUED` 时，`order.ticketId` 即为该订单的电子票号。验票后用同一原号可查到 `CHECKED_IN` 和同一张票。

主办方调用 `POST /api/organizer/check-ins`，提交 `{"ticketId":123,"requestNo":"gate-001"}`。成功回执保存原验票号、票号和 `checkedInAt`。终端可用 `GET /api/organizer/check-ins?requestNo=gate-001` 查回本主办方的原回执。原号同票重复提交返回相同回执。

通过 WSL [远程测试入口](scripts/remote-test/README.md)运行单笔冒烟。每个任务目录的 `client/` 保存逐次 HTTP 回执，`ledger/` 保存平台 MySQL 与独立渠道账本快照、资源配置以及逐原号核对结果。[票务发生器与资金库存复算](scripts/eval/README.md)

## 验证与历史

在 WSL 执行 `mvn -B test` 运行单元测试，`mvn -B verify` 同时运行组件测试。远程执行和回收入口见[远程测试指南](scripts/remote-test/README.md)。券版交接源码保存在 Git 提交 `8213fee`，原场实测见[历史评测索引](eval/README.md)。

[BeThere 性能复测操作手册](scripts/eval/bethere-experiments.md)提供十批实验的冻结输入、部署、回收和离线复算入口。限流与分桶复测保留 250 ms 查锁票，首次查见待支付后付款一次。两批的付款至出票时长按原单离线复算。[出票计时与分母](scripts/eval/bethere-experiments.md#付款实发至出票提交)

[BeThere 性能基线](scripts/eval/bethere-capacity-baseline.md)提供固定资源下的参照、容量探查、长稳态、工作点与固定限流过载复测。
