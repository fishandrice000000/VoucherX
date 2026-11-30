# 005 发券等待诊断

004-4 在四个服务 vCPU、单活动 64 桶、普通池 32、核销专池上限 4、8 个 MQ 队列及 OTel 5% 采样下，`260+10` 三轮业务通过。005 先以并发 16 复现消费前等待，确认队列和线程状态后再决定是否对照并发 20。[004-4 对照结果](../004-otel-capacity/004-4.md)

## 2026-11-30 执行结果

**005 在诊断阶段收口，保留发券并发 16。** 在有效轮中，消息已经被拉到客户端，消费回调持续占满，同一慢窗也出现普通池用满和借连接等待。后续应先查普通池连接被哪些事务占用、持有时间是否增加，再判断连接分配能否缩短等待。`16 → 20` 对照和 `270+10` 提档均未触发。

| 任务 | 稳态发券 TPS | 入口 P99 | 终态 P99 | 核销 P99 | 结果 |
| --- | ---: | ---: | ---: | ---: | --- |
| [100+10 冒烟](raw/vx005-smoke-20261130T045534Z-G7rHDK/report/steady-summary.json) | 99.97 | 54.42 ms | 60.20 ms | 46.26 ms | 通过，退出 0 |
| [首个 260+10 诊断轮](raw/vx005-diag-20261130T045818Z-qGWp88/report/steady-summary.json) | 259.80 | 116.57 ms | 507.54 ms | 86.29 ms | 在途槽用满，25 笔抢券、1 笔核销漏发，计量无效，退出 1 |
| [260+10 原配置复跑](raw/vx005-diag-20261130T050510Z-LL7y8I/report/steady-summary.json) | 259.99 | 97.69 ms | 327.00 ms | 68.45 ms | 业务与计量门槛全部通过，退出 0 |

有效轮稳态实发 46,800 笔抢券和 1,800 笔首次核销，新预占、首次受理和终态配对各 46,800，核销全部成功。零传输未知、零主库业务违规。应用积压采样峰值 98 笔、最老 236 ms，末段减首段平均积压 −0.9 笔，停发后 63.9 ms 确认排空。实际 CPU 掩码为服务 4–7、发生器 8–9、Collector 10–11，服务组稳态均值 86.83%。两个正式轮的逻辑请求计划哈希均与 004-4 的 5% 组一致，使用同一诊断 JAR 和 Agent。004-4 的 P99 为 244–276 ms。本轮结论采用 005 内的同步观测，跨批次 P99 差值同时包含轮间变化和新增观测的影响。[实际环境](raw/vx005-diag-20261130T050510Z-LL7y8I/report/environment.json) · [稳态复算](raw/vx005-diag-20261130T050510Z-LL7y8I/steady-recount.json)

### 有效轮的慢窗

- **队列与回调。** 最慢 1% 的 468 笔都在稳态第 67–69 秒受理。按逐笔业务确认，PENDING 从第 67 秒起点的 15 笔升至第 69 秒起点的 117 笔。客户端缓存峰值样本为 115 笔，其中 16 个回调在用，估计待执行 99 笔。第 68、69 秒归集的回调满载时长约为 995、994 ms，均观测到 16 个许可在用。慢窗的 Broker 最新位点和 Broker 记录的拉取位点在每个秒级采样相同，已提交消费位点随处理推进另行记录。[有效轮时间线](raw/vx005-diag-20261130T050510Z-LL7y8I/timeline.json) · [应用与 Broker 原始采样](raw/vx005-diag-20261130T050510Z-LL7y8I/report/mix-260-r1-c16/grant-diagnostics.jsonl)
- **下游。** 慢窗普通池用满 32 个连接，最多 10 个线程等借连接。同期核销池采样为 1 个活跃、3 个空闲，待借用为 0。第 67 秒归集的普通池借连接累计时间增量为 13.34 秒，说明该秒内完成的多次借用存在重叠等待。服务组 CPU 的三个秒级值为 74.4%、87.5%、89.1%。库中也采到了库存桶锁等待，峰值样本有 7 条等待边，具体热点桶及长时间持有连接的事务仍需定位。Hikari 的连接数与等待者 gauge 约每秒刷新，250 ms 请求频率主要用于回调和客户端缓存，池状态可用于判断同一慢窗。[有效轮时间线](raw/vx005-diag-20261130T050510Z-LL7y8I/timeline.json) · [MySQL 原始采样](raw/vx005-diag-20261130T050510Z-LL7y8I/report/mix-260-r1-c16/mysql-waits.jsonl)
- **逐笔。** 18 条完整慢请求 trace 的最长阶段均为发布结束到消费开始，这段中位数为 302.4 ms。同秒受理的 9 条普通对照样本该段中位数为 220.7 ms。按慢请求中可配对的日志计算，终态确认到应用消费 ACK 日志的 P99 为 8.49 ms。以原号 `535a1ddb-7abd-4666-909a-ba521d10a4b3` 为例，总耗时 452.8 ms，其中回调前等待 399.8 ms，回调开始到终态为 51.4 ms。[逐笔 MQ 耗时](raw/vx005-diag-20261130T050510Z-LL7y8I/trace-pairs.json) · [原号终态日志](raw/vx005-diag-20261130T050510Z-LL7y8I/report/mix-260-r1-c16/app.log)

计量无效的首轮保留作故障定位。第 151 秒普通池同样用满 32，最多 31 个借连接等待者。26 条完整慢请求 trace 中有 25 条最长段在发布结束至消费开始。该轮峰值附近发生漏发，跨轮性能评价采用有效轮的指标。[首轮业务时间线](raw/vx005-diag-20261130T045818Z-qGWp88/timeline.json) · [首轮运行记录](raw/vx005-diag-20261130T045818Z-qGWp88/task.log)

### 验证与回执

- 短测核对 302 次应用诊断读取、76 次 Broker 位点读取、76 次 MySQL 读取。7,500 次回调进入与退出一致，排空后回调、许可和客户端缓存均为零。应用诊断 HTTP 读取的 P50/P95 为 2.57/8.76 ms，外部 MySQL 读数为 60.00/75.65 ms，其中包括启动本地客户端的时间。采集请求耗时用于检查采样节奏，相对于原版的吞吐和尾延迟开销未作单独配对。
- 两个诊断轮各有 1,082 次应用观测、271 次 Broker 观测、271 次 MySQL 观测，均取得可读结果。Collector 接收、导出、文件计数一致，分别归档 208,022 和 214,743 个 span，Agent 日志均无丢弃或导出错误。两轮整轮与稳态证据均已离线复算。配置、JAR 和 Agent 哈希、时间序列和退出状态随任务保存。[有效轮 trace 清单](raw/vx005-diag-20261130T050510Z-LL7y8I/trace-manifest.json) · [有效轮整轮复算](raw/vx005-diag-20261130T050510Z-LL7y8I/recount.json)
- WSL Maven 构建通过，29 项单元用例、27 项 `ClaimDeliveryIT` 通过，每个负载任务的 31 项 Python 回归均通过。首个构建发现 SDK 无 `getTopic()` 并退出 1，改用现有订阅配置后重建。负载任务结束后校时恢复为 `active`。[首次构建记录](raw/vx005-smoke-20261130T045437Z-dB5Fud/task.log) · [Java 验证记录](raw/vx005-verify-20261130T051127Z-kgWtvp/task.log)

## 运行入口

在 WSL 源码副本完成构建后，在源码锁下运行。

```bash
scripts/remote-test/start-job.sh vx005-smoke bash eval/005-grant-latency/run-wsl.sh --phase smoke
scripts/remote-test/start-job.sh vx005-diag bash eval/005-grant-latency/run-wsl.sh --phase diagnosis
```

`smoke` 以 100 抢券/s、10 核销/s 验证数据采集。正式轮预热 90 秒，前 45 秒抢券半速，稳态 180 秒。诊断成立时用 `--phase compare` 在 `260+10` 下按 16/20、20/16、16/20 运行三对。并发 20 在三对中均改善全量终态 P99，同一等待段同步缩短，且业务门槛通过时，用 `--phase capacity` 在 `270+10` 下验证三轮 20 并发。各轮报告中的 `invalid` 和 `failures` 为业务计量判定，任务退出码记录命令的实际执行状态。[远程执行与回收](../../scripts/remote-test/README.md) · [稳态验收判定](../002-otel-impact/observe.py)

## 数据与复算

- `grant-diagnostics.jsonl` 每 250 ms 读取回调数、在用许可和池状态，每秒读取 Broker 最新、拉取和已提交位点。客户端缓存包含处理中消息，当次缓存数减活跃回调数是待执行量的估计。缓存和回调的读取时点有先后差，临界值与单笔变化按原始时刻复核。客户端拉取下界取已见缓存最高位点加一，缓存清空时取本地已消费位点。Broker 报告的拉取位点也按采样时点保留。
- `mysql-waits.jsonl` 每秒归档全库行锁等待计数、累计用时和库存桶正在等待的锁边数。库存桶快照可能错过采样间的短等待，累计量用于补充判断。
- `timeline.py` 按原验收口径复算每笔受理至终态，从全量稳态 cohort 取最慢 1%。每秒满载累计值来自相邻的应用快照，采样间隔按右端时刻归入该秒。运行如下命令把可关联的 MQ trace 段合到业务时间线。

```bash
python3 -B eval/otel-analysis/analyze.py prepare <归档任务>/report --db <本地数据库>
python3 -B eval/otel-analysis/analyze.py query <本地数据库> \
    --sql eval/otel-analysis/queries/grant-delivery.sql > <逐笔追踪.json>
python3 -B eval/005-grant-latency/timeline.py <归档任务>/report \
    --trace-pairs <逐笔追踪.json> --out <时间线.json>
```

采集配置与口径见 [WSL 入口](run-wsl.sh)、[评测脚本](run.py)、[业务时间线](timeline.py)和 [MQ 追踪查询](../otel-analysis/queries/grant-delivery.sql)。
