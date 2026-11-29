# VoucherX 评测结果

每次实验批次使用一个递增编号。重试、失败与提前停止同样归档。每个编号目录跟踪结论、复现配置和必要的复算说明，原始回执、日志、快照和远端退出记录保存在 Git 忽略的 `raw/`。已有历史实验仍由原文档索引。

| 编号 | 实验 | 结果 |
| --- | --- | --- |
| [001](001-capacity-baseline/README.md) | 单热门活动四桶容量摸底 | 纯抢券 100/s 三轮通过。叠加核销 10/s 时，抢券 75/s 三轮通过 |
| [002](002-otel-impact/README.md) | OTel 开关及追踪链路 | 75 档关闭 3/3、全采样开启 2/3。抢券、发券和核销 trace 已核实 |
| [003](003-hardware-baseline/README.md) | 四个服务 vCPU 的容量基线 | [003-1](003-hardware-baseline/003-1.md) 保留首次测试，[003-2](003-hardware-baseline/003-2.md) 采用 260+10，三轮长窗全部业务通过 |
| [004](004-otel-capacity/README.md) | 四个服务 vCPU 下的 OTel 容量对照 | [004-1](004-otel-capacity/004-1.md) 保留原始结果，[004-2](004-otel-capacity/004-2.md) 复测关闭组约 240 TPS，全采样少发 15.5%–16.1%，10% 采样少发 3.2%–3.7%。[004-3](004-otel-capacity/004-3.md) 的 5%、2%、1% 均未守住 240+10 |

运行与回收见[评测工具](../scripts/eval/README.md)和[远程测试](../scripts/remote-test/README.md)。
