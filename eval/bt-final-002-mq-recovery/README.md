# bt-final-002-mq-recovery

本页只汇总本轮新采集并回收的试次。

| 原件 | 有效性 | 组件或采集退出 | 业务 | 耗时（秒） |
| --- | --- | --- | --- | ---: |
| [`mq-confirmation-a1`](raw/mq-confirmation-a1/decision.json) | 有效 | 0 | 通过 | 57.210 |
| [`mq-dead-letter-a1`](raw/mq-dead-letter-a1/decision.json) | 有效 | 0 | 通过 | 90.169 |
| [`mq-redelivery-a1`](raw/mq-redelivery-a1/decision.json) | 有效 | 0 | 通过 | 77.590 |

## 逐原号汇总

- 读到本次故障位置 20，观察到最终原单 20，净库存扣减 20，发布结果 {"503": 20}，死信最终状态 {}。 [逐原号](raw/mq-confirmation-a1/originals.jsonl)
- 读到本次故障位置 20，观察到最终原单 20，净库存扣减 20，发布结果 {}，死信最终状态 {"RESOLVED": 20}。 [逐原号](raw/mq-dead-letter-a1/originals.jsonl)
- 读到本次故障位置 20，观察到最终原单 20，净库存扣减 20，发布结果 {}，死信最终状态 {}。 [逐原号](raw/mq-redelivery-a1/originals.jsonl)

## 取证边界

- 首投确认未知 20/20 命中。实际 SYNC_FLUSH 单 Broker 已确认，发送封装向业务返回未知。20 次 HTTP 均为 503 `OUTCOME_UNKNOWN`。平台日志可逐号对应 20 笔 Redis 预占、20 次 Broker 投递和 20 次锁票提交。解除消费屏障后由原消息自然消费恢复，未计入后台补送。
- 提交后重投 20/20 命中。真实锁票业务完成后在消费者返回处分流为 `RETRY`，触发 Broker 再次交付。日志有 40 次目标投递与 20 次首次锁票提交。
- 真实死信 20/20 命中。二十个目标产生二十个不同死信位点，源轮次 0 和领取轮次 1 逐号对应。解除序号屏障后用生产扫描入口读出并重发，二十笔全部结清，每个原号最终只有一个有效订单和一张净扣库存。测试夹具主动按 500 ms 间隔调用同一生产扫描方法，Broker 使用一轮正常重投和 1 秒死信冷却，报表不把这套测试时程当作正式部署的恢复 SLA。
- 首投和重投场沿用同一测试容器配置且每场重建。退出、组件日志及回收校验在表格链接所在目录。复算使用 `python3 -B scripts/eval/bt_final_report.py 2`。
