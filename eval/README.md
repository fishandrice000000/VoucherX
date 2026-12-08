# VoucherX 评测结果

每次实验批次使用一个递增编号。重试、失败与提前停止同样归档。每个编号目录跟踪结论、复现配置和必要的复算说明，原始回执、日志、快照和远端退出记录保存在 Git 忽略的 `raw/`。已有历史实验仍由原文档索引。

[压测场景手册](scenarios.md)登记一号至六号场景的固定简称、流量阶段和运行配置。
[容量压测指标手册](metrics.md)说明计量有效性、正确性与用户延迟门槛、按申请号统计的降流恢复、最终排空、场景交付量和诊断观测指标。

| 编号 | 实验 | 结果 |
| --- | --- | --- |
| [001](001-capacity-baseline/README.md) | 单热门活动四桶容量摸底 | 纯抢券 100/s 三轮通过。叠加核销 10/s 时，抢券 75/s 三轮通过 |
| [002](002-otel-impact/README.md) | OTel 开关及追踪链路 | 75 档关闭 3/3、全采样开启 2/3。抢券、发券和核销 trace 已核实 |
| [003](003-hardware-baseline/README.md) | 四个服务 vCPU 的容量基线 | [003-1](003-hardware-baseline/003-1.md) 保留首次测试，[003-2](003-hardware-baseline/003-2.md) 采用 260+10，三轮长窗全部业务通过 |
| [004](004-otel-capacity/README.md) | 四个服务 vCPU 下的 OTel 容量对照 | [004-1](004-otel-capacity/004-1.md) 保留原始结果。[004-2](004-otel-capacity/004-2.md) 的 240+10 对照中，全采样少发 15.5%–16.1%，10% 少发 3.2%–3.7%。[004-3](004-otel-capacity/004-3.md) 的低采样档均未守住 240+10。[004-4](004-otel-capacity/004-4.md) 采用 003-2 的 260+10，5% 三轮均通过，2% 与 1% 各通过 1/3 |
| [005](005-grant-latency/README.md) | 260+10 的发券消费等待、提交延时与轮间静置 | [005-1](005-grant-latency/005-1.md) 定位客户端积压和普通池等待。[005-2](005-grant-latency/005-2.md) 测量连接持有时间。[005-3](005-grant-latency/005-3.md) 配对 JDBC 与 MySQL 提交。[005-4](005-grant-latency/005-4.md) 完成 24 次轮间静置对照，积压改善尚未稳定复现 |
| [006](006-cpu-operating-range/README.md) | 当前配置下的 CPU 50%–70% 运行区间 | [006-1](006-cpu-operating-range/006-1.md) 已收工，采用 175+10 基线；共 12 轮整窗通过，175 档六个长窗 CPU 均值 65.47%–66.10%，偶发短时波动经用户接受并保留记录 |
| [007](007-scenario-baselines/README.md) | 五类场景性能基线 | 175+10 沿用五个正式轮。新场景逐档结果见 [007-1](007-scenario-baselines/007-1.md)、[007-2](007-scenario-baselines/007-2.md)、[007-3](007-scenario-baselines/007-3.md)、[007-4](007-scenario-baselines/007-4.md) |
| [008](008-consumer-concurrency/README.md) | 发券消费并发 16、18、20 对照 | [008-1](008-consumer-concurrency/008-1.md) 和 [008-2](008-consumer-concurrency/008-2.md) 比较反复突发，[008-3](008-consumer-concurrency/008-3.md) 比较持续负载。依据 008-2 和 008-3，默认并发选定为 18 |
| [009](009-commit-latency/README.md) | 多连接慢提交来源 | 已结项。[009-1](009-commit-latency/009-1.md) 将 31 个会话的慢提交定位到 MySQL 提交阶段。[009-2](009-commit-latency/009-2.md) 将三个会话的主要耗时追到 InnoDB 批量回收 redo 文件时的父目录同步。[009-3](009-commit-latency/009-3.md) 四轮复现，改变预热量后仍在同一 redo 文件边界观察到回收。数据库调参效果待验证 |
| [010](010-stock-buckets/README.md) | 热门抢券活动 32、64、128、192 桶 | 已结项，单个热门活动[选定 128 桶](010-stock-buckets/README.md#最终选型)，消费并发 18。相对 64 桶，[三号场景五对](010-stock-buckets/analysis.md)的高峰发券 P99 降幅中位数为 8.18%，[一号场景三轮](010-stock-buckets/010-5.md#一号场景结果分析)的稳态 P99 均值降低 2.77%。其余两档见 [192 桶](010-stock-buckets/010-3.md)和 [32 桶](010-stock-buckets/010-4.md)。 |
| [011](011-ordinary-pool/README.md) | 抢券入口两段延迟定位 | [011-2](011-ordinary-pool/011-2.md) 已完成一对有效试次。原 011-1 上限配对归入 012-1 |
| [012](012-claim-entry-latency/README.md) | 三峰抢券 HTTP 入口尾延迟根因 | [012-1](012-claim-entry-latency/012-1.md) 收录普通池 32 / 40 的三对六场。[012-2 逐笔分析](012-claim-entry-latency/012-2-analysis.md) 量出服务线程调度、普通池借用、MySQL INSERT 与组提交、提交返回后确认的差额。[012-3 逐笔分析](012-claim-entry-latency/012-3-analysis.md) 定位到 HTTP 线程就绪排队、普通池与统计锁等待，以及相邻 MySQL 提交组之间的锁等待和唤醒。[012-4 版本对照分析](012-claim-entry-latency/012-4-analysis.md) 核实了连接统计锁等待、鉴权索引收益和改动后仍可见的 MySQL 提交等待 |
| [013](013-admission-rate/README.md) | 固定限速与发券积压 | [013-1](013-admission-rate/013-1.md) 九轮计量有效，按当轮评分，175、205 档各通过 3/3，245 档通过 2/3。[013-2](013-admission-rate/013-2.md) 的 300/s 摸底轮计量有效，第二项 P99 为 1,347.90 ms。[013-3](013-admission-rate/013-3.md) 的 275/s 三轮整体高压第二项 P99 为 275.80–343.76 ms，按新版手册复核通过。[013-4](013-admission-rate/013-4.md) 的三对 250/s 起步试次均有效，AIMD 降低减速阶段终态延迟，六场仍超过 500 ms 门槛。[013-5](013-admission-rate/013-5.md) 去掉发券减速后两场均通过业务复核，AIMD 在持续高压时多发约 24 张/s。[013-6](013-admission-rate/013-6.md) 在 350/s 输入下两组均通过业务复核，AIMD 多发约 33 张/s，第二项 P99 为 384.57 ms。[013-7](013-admission-rate/013-7.md) 对比两条 AIMD 预警线，90 笔在两对减速实验中均降低第二项 P99，其中一场达到 500 ms 门槛。[013-7 复测](013-admission-rate/013-7-repeat.md) 四场中三场有效，减速 90 笔再次通过，健康两档均有分段 P99 越线。[013-9](013-admission-rate/013-9.md) 四对均有效，+20/s 在健康高峰和解除减速后均多发券。[013-10](013-admission-rate/013-10.md) 补充比较 +15/s 与 +20/s，+20/s 在两次解除减速后都给新到请求多发券、少拒绝。[013-11](013-admission-rate/013-11.md) 对比降速乘数 0.7 与 0.8，0.7 在解除减速后两对均多发券、少拒绝。[013-12](013-admission-rate/013-12.md) 在 350/s 输入的发券降级场验证固定 200 和 210 令牌/s，各两场均通过，220 档一场延迟越线，230 档两场触发硬保护，采用 210/s 作为对照基准。[013-13](013-admission-rate/013-13.md) 对比 0.70 与 0.65，0.65 减少受限阶段慢请求，解除限制后两对均少发新券，保留 0.70。[013-14](013-admission-rate/013-14.md) 对比 AIMD 上限 300 与 280/s，后者降低解除限制后的等券延迟，两对降级初段均有更多慢请求，保留 300/s。[013-15](013-admission-rate/013-15.md) 健康和降级各五对，500 毫秒在五次解除降级后均多给新请求发券，受限段两档各有两场达标。[013-16](013-admission-rate/013-16.md) 中提高下限在健康与降级整峰分别多发 1.11%、1.97%，保留最低放行速率 10/s 以应对更深降级。 [013-17](013-admission-rate/013-17.md) 六号场景健康、降级各两对有效。健康组 AIMD 合计多发 11.41%，降级组两对均减少积压和慢申请。 |
| [014](014-bucket-attempts/README.md) | 热点库存换桶预算 | [定向两对](014-bucket-attempts/analysis.md)及[随机 16/2](014-bucket-attempts/analysis.md#随机账号从满库存抢券)显示 2 档有长等待。[随机 24/16/8](014-bucket-attempts/analysis.md#随机账号三档比较)三场有效，8 档有 5 人等待补发，24 和 16 档均为零，保留 16 |
| [015](015-claim-recovery/README.md) | 六号随机负载中断恢复 | [015-1](015-claim-recovery/015-1.md) 首场健康基线合格，三次强停确认 3、5、3 笔漏首投且均补发成功。三场因重启窗口发生器少发，整场计量无效 |
| [016](016-redemption-capacity/README.md) | 核销与发券资源隔离 | [016-1](016-redemption-capacity/016-1.md) 固定 40/4 池上限，10/s 参照档计量有效，因延迟和分窗发券未过线停止升档。[016-4](016-redemption-capacity/016-4.md) 中 10/s 复测和 60/s 均通过，60/s 档正式段维持 209.32 发券 TPS 和 59.99 核销 TPS。[016-6](016-redemption-capacity/016-6.md) 在 120/s 测到核销专池排队及借用超时，停档。[016-7](016-redemption-capacity/016-7.md) 补测 110/s，发券为 207.82 TPS，核销 P99 和一窗完成量未过线。[016-8](016-redemption-capacity/016-8.md) 补测 100/s，发券 206.71 TPS，核销 99.98 TPS，仅核销 P99 未达标。 |
| [017](017-idempotency/README.md) | 极端时序下的幂等与恢复 | [017-1](017-idempotency/017-1.md) 完成一对正式场，故障组 600/600 个目标号按原号恢复，零业务违规，客户端恢复 P99 为 312.15 ms。[017-2](017-idempotency/017-2.md) 完成旧语义 A2 正式场，600/600 个无人重试原号自动归还，到期至归还 P99 1.173 秒，末张转领和核销通过。[017-3](017-idempotency/017-3.md) 记录新版 A2 定向验收。[017-4](017-idempotency/017-4.md) 新版 A2 正式场 600/600 个无人重试原号补受理发券，到期至结清 P99 1.214 秒，末张归属及独立领券和核销通过。 |
| [018](018-claim-entry-protection/README.md) | 抢券入口主库读保护 | 热活动前置 SQL 计数、布隆误判、重建参数与分页、Redis 故障查回、暂停接续的组件证据 |
| [019](019-dependency-breaker/README.md) | MQ 熔断、后台补发和入口 AIMD | [019-1](019-dependency-breaker/019-1.md) 的 21 场均有效。八对实际故障发送减少 64.71%，旧积压清空慢 5.30–7.64 秒。10,378 笔仅靠补发入队后全部发券。故障窗等券 P99 均超线。 |

运行与回收见[评测工具](../scripts/eval/README.md)和[远程测试](../scripts/remote-test/README.md)。

分析已回收的 trace 从 [OTel 归档分析](otel-analysis/README.md)开始。
