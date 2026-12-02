# VoucherX 评测结果

每次实验批次使用一个递增编号。重试、失败与提前停止同样归档。每个编号目录跟踪结论、复现配置和必要的复算说明，原始回执、日志、快照和远端退出记录保存在 Git 忽略的 `raw/`。已有历史实验仍由原文档索引。

[容量压测指标手册](metrics.md)说明计量有效性、性能门槛的相对容差、恢复积压的整数上限、业务验收、资源使用和诊断观测指标。

| 编号 | 实验 | 结果 |
| --- | --- | --- |
| [001](001-capacity-baseline/README.md) | 单热门活动四桶容量摸底 | 纯抢券 100/s 三轮通过。叠加核销 10/s 时，抢券 75/s 三轮通过 |
| [002](002-otel-impact/README.md) | OTel 开关及追踪链路 | 75 档关闭 3/3、全采样开启 2/3。抢券、发券和核销 trace 已核实 |
| [003](003-hardware-baseline/README.md) | 四个服务 vCPU 的容量基线 | [003-1](003-hardware-baseline/003-1.md) 保留首次测试，[003-2](003-hardware-baseline/003-2.md) 采用 260+10，三轮长窗全部业务通过 |
| [004](004-otel-capacity/README.md) | 四个服务 vCPU 下的 OTel 容量对照 | [004-1](004-otel-capacity/004-1.md) 保留原始结果。[004-2](004-otel-capacity/004-2.md) 的 240+10 对照中，全采样少发 15.5%–16.1%，10% 少发 3.2%–3.7%。[004-3](004-otel-capacity/004-3.md) 的低采样档均未守住 240+10。[004-4](004-otel-capacity/004-4.md) 采用 003-2 的 260+10，5% 三轮均通过，2% 与 1% 各通过 1/3 |
| [005](005-grant-latency/README.md) | 260+10 的发券消费等待、提交延时与轮间静置 | [005-1](005-grant-latency/005-1.md) 定位客户端积压和普通池等待。[005-2](005-grant-latency/005-2.md) 测量连接持有时间。[005-3](005-grant-latency/005-3.md) 配对 JDBC 与 MySQL 提交。[005-4](005-grant-latency/005-4.md) 完成 24 次轮间静置对照，积压改善尚未稳定复现 |
| [006](006-cpu-operating-range/README.md) | 当前配置下的 CPU 50%–70% 运行区间 | [006-1](006-cpu-operating-range/006-1.md) 已收工，采用 175+10 基线；共 12 轮整窗通过，175 档六个长窗 CPU 均值 65.47%–66.10%，偶发短时波动经用户接受并保留记录 |
| [007](007-scenario-baselines/README.md) | 五类场景性能基线 | 175+10 沿用五个正式轮。新场景逐档结果见 [007-1](007-scenario-baselines/007-1.md)、[007-2](007-scenario-baselines/007-2.md)、[007-3](007-scenario-baselines/007-3.md)、[007-4](007-scenario-baselines/007-4.md) |
| [008-1](008-consumer-concurrency/README.md) | 245+10 反复突发下的发券消费并发对照 | [五对实测](008-consumer-concurrency/008-1.md)中，并发 16 合格 5/5，并发 18 合格 4/5，终态 P99 配对降幅中位数为 3.47%，保留 16 |
| [008-2](008-2-consumer-concurrency/README.md) | 发券消费并发 16、18、20 的三档对照 | [九轮结果](008-2-consumer-concurrency/008-2.md)中，18 和 20 各合格 3/3，相对 16 的高峰终态 P99 配对降幅中位数分别为 18.87% 和 12.37%，优先复验 18 |
| [008-3](008-3-consumer-concurrency/README.md) | 175+10、205+10 持续负载的发券消费对照 | [六对实测](008-3-consumer-concurrency/008-3.md)全部业务合格。并发 20 的配对降幅中位数分别为 −4.04% 和 +4.74%，两档优先 18 |

运行与回收见[评测工具](../scripts/eval/README.md)和[远程测试](../scripts/remote-test/README.md)。

分析已回收的 trace 从 [OTel 归档分析](otel-analysis/README.md)开始。
