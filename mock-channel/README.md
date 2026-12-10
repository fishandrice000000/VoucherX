# BeThere 独立模拟支付渠道

平台通过 HTTP 传入原订单、票价（分）和绝对付款截止（Unix 秒）。渠道在进程内按原支付单裁决付款、关单和退款。实收、尝试结果和原始待回调在同一临界区提交。当前进程完整保留账目，重启会清空账本。历史 MySQL 账本和归档继续按原部署版本读取。

| 入口 | 输入和结果 |
| --- | --- |
| `POST /payments/{P}/attempts/{A}` | 传入 `orderId`、`amountCents`、`deadline`。确定结果按原支付单和原尝试号重放。路径保留字符可通过 `BeThere-Attempt-Encoding: base64url` 传输。 |
| `GET /payments/{P}` | 读取整单实收与退款，找不到返回 404。 |
| `POST /payments/{P}/close` | 传入同一组订单字段，允许在第一次付款前关闭原支付单。 |
| `POST /payments/{P}/refund` | 传入原 `transactionId` 与 `amountCents`，登记或重放全额退款。 |

在 WSL runner 的工作副本执行 `mvn -f mock-channel/pom.xml verify` 运行原单、并发、回调和故障用例。平台与渠道的 Compose 启动方法见[项目入口](../README.md)。独立部署使用 `BETHERE_MOCK_CALLBACKURL` 指向平台的 `/api/payment-notifications`。

| 运行文件 | 用途 |
| --- | --- |
| [pom.xml](pom.xml) | 独立构建、单元测试与 HTTP 组件验证。 |
| [Dockerfile](Dockerfile) | 将已构建的 JAR 放入独立容器。 |
| [application.properties](src/main/resources/application.properties) | HTTP 时限、有限重试和模拟延时默认值。 |

回调按到期时间派发，最多 256 条在途。每条通知最多发送四次，在失败后分别等 1、3、10 秒。各次发送复用原通知号与原始正文，收到 HTTP 2xx 才记录实际 ACK。故障默认关闭。测试可按 `bethere.mock.fault-injection.` 下的 `enabled`、`mode` 和 `targets` 分别启用 `DECLINE`、`LOSE_REPLY`、`DROP_CALLBACK` 或 `UNAVAILABLE`，星号命中全部原号。

`bethere.mock.pay-delay-min-millis` 和 `bethere.mock.pay-delay-max-millis` 在整数毫秒范围内均匀抽取付款耗时，裁决前等待一次。两者默认为 0，沿用旧 `bethere.mock.artificial-delay`。非零付款区间启用时取代付款旧延时，查询、关闭、退款继续沿用旧延时。

## 评测控制面

专项运行器给每场生成运行号和高熵凭据，通过本机回环访问 Mock。手工启用时在私有 Mock 环境文件中同时配置 `BETHERE_MOCK_OBSERVATIONRUNID` 和 `BETHERE_MOCK_OBSERVATIONTOKEN`。默认禁用，所有读取须携带 `BeThere-Mock-Token`。状态 `GET /internal/mock-ledger/status` 提供启动号、账目数、最近收款时刻及运行指标。排空后在销毁前用 `GET /internal/mock-ledger/snapshot` 导出原单、尝试和通知的同一时点快照。评测以实际启动号核验快照与采样来自同一进程。
