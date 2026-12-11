# BeThere 付款结果与异步确认验收

2026-12-11 在 WSL 验证付款 HTTP 契约、已提交实收的异步共享、评测计划和原号履约。平台实现为 `4d42346`，评测时限和结果证据为 `61f2976`，隔离烟测快照入口修复为 `2a77ccb`。

## 验证目录

| 原件 | 实际退出码 | 结果 |
| --- | ---: | --- |
| [bt-012-1](raw/bt-012-1/task.log) | 1 | `mvn -B -ntp clean verify` 成功，67 项单元和 105 项组件通过，零跳过。其中真实 MySQL 的 `PaymentLedgerIT` 10 项、`ConsumerIsolationIT` 3 项通过。同一作业的离线设施旧断言仍要求新旧计划的付款预算相同，令作业以 1 退出。 |
| [bt-012-2](raw/bt-012-2/task.log) | 0 | 修订旧断言后，`verify-bt-facilities.sh --offline` 的 98 项评测、14 项票务原号、45 项远程设施及 7 项 OTel 离线用例通过。已生成[矩阵](raw/bt-012-2/matrix.json)和[协调器计划](raw/bt-012-2/campaign-plan.json)。 |
| [bt-012-3](raw/bt-012-3/task.log) | 1 | 第一次单笔购票、付款和验票回执成功。快照入口指定了现有根 Compose 文件，未继承本次隔离部署的 Compose 文件列，导致采集退出。原件留存。 |
| [bt-012-4](raw/bt-012-4/task.log) | 1 | 15 项票务取证用例通过。新部署一笔业务和账实检查通过，`verification.json` 的 `issues` 为空。附加的 Broker 读回使用正式评测读取器，读取器要求普通 dev 业务没有写入的 `BT_DELIVERY` 标记，因而退出。 |
| [bt-012-5](raw/bt-012-5/task.log) | 0 | 仅重启 bt-012-4 的隔离 Broker 与 NameServer，沿用同一命名卷读取已刷盘记录。读取脚本允许记录无评测代际标记，仍校验队列位点、原号、签名属性和正文。对同一原单的 Broker、平台及 Mock 账本核对通过。 |

## 单笔全链路

- 购票原号 `d4a80c6f-decd-45f8-9e05-a21d65d6cba6` 返回 202，GET 查回锁票订单 `2131210345564573698`。平台付款返回 200、`attemptStatus=PAID` 和 `PAID_PENDING_ISSUE`，确认来源 DIRECT，渠道回调收到 204。平台与独立渠道的原交易一致，均实收 18,000 分。[逐阶段日志](raw/bt-012-4/task.log) · [独立渠道快照](raw/bt-012-4/ledger/channel.json)
- 同一支付的唯一 Outbox 已记录发布时间。Broker 实际为 `SYNC_FLUSH`，八个读队列合计保留一条 `LOCK_ORDER` 和一条 `PAYMENT_CONFIRMED`。支付事件的订单、支付号、实际尝试、原交易和金额均与两侧账本相符。[平台快照](raw/bt-012-4/ledger/platform.json) · [Broker 核对](raw/bt-012-5/broker-verification.json)
- 同一原单出票 `2131210347489759233`。验票号 `9158722b-4875-444d-9542-74c494f3fecf` 的首次验票、同号重放和 GET 原回执均返回 200，票号及验票时刻一致。[HTTP 原件](raw/bt-012-4/client/http.jsonl) · [账实验收](raw/bt-012-4/ledger/verification.json)
- 启动快照回读用户付款总预算 5 s、排队 250 ms、渠道 1 s、停机 10 s 和跟随订阅上限 512。实际付款与回调池上限为 96 和 32。单笔付款客户端使用 5,000 ms。[部署回执](raw/bt-012-4/ledger/deployment.json)

旧基线 012 使用当前评分器离线复算。冻结试次、计量、业务、性能和容量付款判定逐字段与[原报告](../bt-000-capacity-baseline/raw/bt-000-012/round/report.json)相同，原安全停止判定保留。本轮验证范围仅为正确性、评测设施和单笔履约。130/s 的稳定容量仍待正式验证。
