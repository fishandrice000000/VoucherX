# BeThere 独立模拟支付渠道

平台通过 HTTP 传入原订单、票价（分）和绝对付款截止（Unix 秒）。渠道在自己的 MySQL 行锁中裁决付款、关单和退款。每笔实收与回调待办一起提交。请求可能重放时用原支付单和尝试号查回资金结果。

| 入口 | 输入和结果 |
| --- | --- |
| `POST /payments/{P}/attempts/{A}` | JSON 字段为 `orderId`、`amountCents`、`deadline`。确定结果保存在该支付单与尝试号下。 |
| `GET /payments/{P}` | 查整单的资金事实，含原交易号、实收时刻，以及已确认的退款号与时刻。查无支付单返回 404。 |
| `POST /payments/{P}/close` | 传入同一组订单字段。若付款命令仍在途，渠道可先提交关闭。 |
| `POST /payments/{P}/refund` | 传入 `transactionId` 与 `amountCents`，确认该笔实收的全额退款。 |

在 WSL runner 的工作副本执行 `mvn -f mock-channel/pom.xml verify` 可构建渠道 JAR 并在临时 MySQL 运行渠道事务用例。平台与渠道的 Compose 启动方法见[项目入口](../README.md)。独立启动时提供 `SPRING_DATASOURCE_URL`、`SPRING_DATASOURCE_USERNAME`、`SPRING_DATASOURCE_PASSWORD` 和 `BETHERE_MOCK_CALLBACKURL`，后者指向平台的 `/api/payment-notifications`。

| 运行文件 | 用途 |
| --- | --- |
| [pom.xml](pom.xml) | 独立构建、单元测试与 MySQL 组件验证。 |
| [Dockerfile](Dockerfile) | 将已构建的渠道 JAR 放入独立容器。 |
| [application.properties](src/main/resources/application.properties) | 渠道池最少空闲 2 个连接、最多 64 个连接，以及 HTTP 时限、有限重试和模拟延时默认值。 |
| [渠道 V1](src/main/resources/db/channel/V1__channel_ledger.sql) | 渠道单、原尝试与持久通知，维护单独的 Flyway 历史。 |

渠道默认关闭故障注入。功能夹具可设置 `bethere.mock.fault-injection.enabled=true`，通过 `mode` 选择 `DECLINE`（明确拒付）、`LOSE_REPLY`（提交后 HTTP 故障）、`DROP_CALLBACK`（模拟未送达回调）或 `UNAVAILABLE`（渠道调用故障），通过同前缀的 `targets` 指定尝试号、支付单号或通知号，星号命中全组。每笔通知最多发送四次，未收悉时等 1、3、10 秒再发送。重启后按渠道记录接续剩余机会，平台可继续按原支付单主动核实。

回调调度每批按空闲发送名额领取，单批最多 128 条，进程最多 256 条在途。短事务锁定到期通知，跳过其他领取者持有的行，按尝试次数批量更新。事务提交后并发发出逐笔 HTTP 回调并逐笔写回收悉。满批且有空位时立即续领，空闲时每 100 ms 再查。开启 `com.bethere.mock.CallbackDelivery` 的 DEBUG 日志可查看领取条数、领取事务用时与实际 HTTP 调用区间。
