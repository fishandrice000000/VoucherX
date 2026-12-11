# bt-final-007-payment-isolation

本页只汇总本轮新采集并回收的试次。

| 原件 | 有效性 | 组件或采集退出 | 业务 | 耗时（秒） |
| --- | --- | --- | --- | ---: |
| [`pool-isolation-a1`](raw/pool-isolation-a1/decision.json) | 无效 | 1 | 待按原号核账 | 31.320 |
| [`pool-isolation-a2`](raw/pool-isolation-a2/decision.json) | 无效 | — | — | — |
| [`pool-isolation-a3`](raw/pool-isolation-a3/decision.json) | 有效 | 0 | 通过 | 79.474 |

## 逐原号汇总

- gate 20，lock 20，issue 20，payment 1，same-attempt-after-release 1。 [逐原号](raw/pool-isolation-a3/originals.jsonl)

## 取证边界

- 物理池 `bethere-payment` 的真实有效上限和同时活跃连接都是 2。观测到 1 个等待连接的付款请求，返回 503 `PAYMENT_BUSY / PREPARATION_CONNECTION`。持有区间为 12.958 秒，区间内的投递原号为购票 20/20、已收待出票 20/20 和验票 20/20。
- 通过平台日志和逐号回执关联出 20 次区间内真实锁票提交、20 次出票提交，以及 20 对验票 POST/GET 一致回执。归还连接后，受阻的原订单按同一尝试号完成付款和出票。该场使用小容量、真实分池的组件部署和独立 HTTP 渠道夹具。
- 首次尝试在 Spring 启动时遇到分层凭据数组的绑定错误。第二次尝试在修复同步前中断，保留了部分组件日志。第三次输入采用从索引 0 开始的完整凭据列表，业务夹具获得目标证据。
- 复算入口为 `python3 -B scripts/eval/bt_final_report.py 7`。原始平台日志保留 `lock_committed`、`ticket_issued` 与每次 HTTP 调用目标，原件保存池最大活跃数及实际等待数。
