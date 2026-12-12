# VoucherX 与 BeThere 评测结果

VoucherX 优惠券版沿用 `001-<name>` 起的编号。BeThere 票务版另从 `bt-001-<name>` 起按 `bt-0XX-<name>` 编号，产生结果后在此登记。重试、失败与提前停止同样归档。每个编号目录跟踪结论、复现配置和必要的复算说明，原始回执、日志、快照和远端退出记录保存在 Git 忽略的 `raw/`。

[BeThere 256 MiB 基线 021–031](bt-000-capacity-baseline/bt-000-021-031.md)确定 180 笔新购票/s、正式 180 秒的实验基线。独立补测三场全部通过，正式 97,200 笔受理均出票。190/s、180/s 的 300 秒长稳态各一次有效失败，报告保留短窗边界、长稳态积压和付款裁决。

[BeThere 性能基线](bt-000-capacity-baseline/README.md)的[付款改造后 013–019](bt-000-capacity-baseline/bt-000-013-019.md)共 7 场计量和业务通过，正式段 195,863 笔受理全部履约。180 秒最高通过档为 130/s，300 秒下 130/s 和 120/s 均未达标。[首轮 001–012](bt-000-capacity-baseline/bt-000-001-012.md)保留旧版付款 HTTP 500 的逐单结论和安全停止记录。

[BeThere 020 redo 容量对照](bt-000-capacity-baseline/bt-000-020.md)复现 018 的 130/s、300 秒条件。256 MiB 下锁票提交空档 ≥500 ms 从 34 次降至 2 次，单场按原门槛通过。后续 BeThere 压测采用 256 MiB，报告同时复算 015 的正式窗 HTTP 实发量。

[BeThere 付款结果与异步确认验收](bt-012-payment-http/README.md)记录 WSL 正确性、评测设施、单笔购票付款至验票原号回执及 Broker 独立读回。

[BeThere 依赖级熔断功能验证](bt-022-dependency-breakers/README.md)记录共享熔断、付款开路只读、完整 HTTP 响应超时、真实 Redis 和 RocketMQ 恢复及离线评分的 WSL 验证。

[BeThere 独立 Mock 回调容量专项](bt-011-mock-callback-capacity/README.md)记录渠道新付款、首次通知和停发排空的实测。

[BeThere 锁票首桶事务合并重复试验](bt-002-admission-rate/bt-002-10.md)对比原事务路径与两次合并版本的锁票可见延迟、排队和履约量。

[BeThere 三组 MQ 消费资源隔离实测](bt-002-admission-rate/bt-002-13.md)记录 16/8/8 单场的实际锁票、渠道实收与出票，对照历史 18/40，列出隔离场的起发迟到、采样缺口、行锁和连接等待。

[BeThere 代理与普通池扩容复测](bt-002-admission-rate/bt-002-14.md)记录代理 96、普通池 48 生效后的一场实测，含付款失败归因、收款组排队、锁票及采样覆盖。

[BeThere 消费与发生器扩容复测](bt-002-admission-rate/bt-002-15.md)记录 32/16/16、普通池 64 和购票/付款槽位 512/256 的业务产出、等待和计量故障。

[BeThere 双向直连与持久关闭校时复测](bt-002-admission-rate/bt-002-16.md)核对渠道实收、付款熔断、平台入口等待与发生器漏发。

[BeThere 平台组 4 与 8 个逻辑 CPU 对照](bt-002-admission-rate/bt-002-17.md)记录同制品的锁票吞吐、购票回包与实收至出票延迟。

[BeThere 平台普通池分流实测](bt-002-admission-rate/bt-002-18.md)记录购票、付款与回调的物理池等待和首次回调结果。

[BeThere 前台连接池扩容对照](bt-002-admission-rate/bt-002-19.md)记录 48/96/32 下的首次回调、确认收款积压和锁票吞吐。

[BeThere 确认收款 32/32 对照](bt-002-admission-rate/bt-002-20.md)记录收款线程占用、连接持有时间及出票积压。

[BeThere 收款与出票各 24/24 对照](bt-002-admission-rate/bt-002-21.md)记录同预算调配后的履约延迟、出票量和收款排队。

[BeThere 收款与出票双 36 三次复测](bt-002-admission-rate/bt-002-22-24.md)记录收款积压、窗内出票吞吐、锁票长尾与三场计量结果。

[BeThere 三组消费各 48/48](bt-002-admission-rate/bt-002-25.md)记录锁票与出票吞吐、购票超时原号及渠道通知延迟。

[BeThere 付款事务精简与 Mock 内存账本实测](bt-002-admission-rate/bt-002-34.md)记录双向直连复测、付款执行器与独立渠道账本核账，计量和业务通过，首次验票 P99 仍超门槛。

[BeThere 75% 购票专项首场](bt-002-admission-rate/bt-002-35.md)保留冻结计划与鉴权名册错配的计量无效证据。[修复后的正式补跑](bt-002-admission-rate/bt-002-36.md)在 150/s 固定入口下正式窗提交 24,397 笔锁票、135.54 笔/s，计量与业务通过，首次验票 P99 为 376.01 ms。

[BeThere 健康限流实验 B](bt-002-admission-rate/bt-002-37-40.md)归档一对同源试次，固定侧为 180/s，AIMD 初始 180/s、上限 200/s。两场计量、业务及性能均通过，AIMD 正式窗少锁票 340 笔、未结预占面积减小 29.99%。

[BeThere 健康限流实验 B 新默认值复测](bt-002-admission-rate/bt-002-41.md)以 AIMD 初始 180/s、上限 240/s、升速加 20/s、降速乘 0.70 跑一场，计量、业务及性能均通过。正式窗锁票 31,024 笔，并与固定及旧 AIMD 两场按相同输入对照。

[BeThere 健康随机长窗两对](bt-002-admission-rate/bt-002-42-46.md)按两个种子正反序对照固定 180/s 和 AIMD 初始 180/s、上限 200/s。正式期内 AIMD 两场硬保护为零，固定两场共 8 次。AIMD 的正式原号最终出票合计少 2.15%，保留付款与验票未达标证据。

[BeThere AIMD 降速新窗首对摸底](bt-002-admission-rate/bt-002-47-48.md)以种子 131701 完成固定 180/s → AIMD 一对。AIMD 30 次乘性降速均使用两个新窗，硬保护为零，锁票可见 P99 为 1.623 秒。固定侧进入五次保护，最终比 AIMD 多出票 54 张。

[BeThere AIMD 方案 B 摸底停试](bt-002-admission-rate/bt-002-49.md)归档固定侧第 49 场的实际发流、发生器收尾超时及逐号核账。计量无效，检查点停试，方案 B 未冻结。

[BeThere AIMD 方案 B 单场复测](bt-002-admission-rate/bt-002-50.md)记录第 50 场实际确认的 20 次仅两窗合计条件放行的升速。计量有效，硬保护为零，发生 8 笔执行前付款排队超时，正式首次验票 P99 为 626.29 ms。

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
| [015](015-claim-recovery/README.md) | 六号随机负载中断恢复 | [015-1](015-claim-recovery/015-1.md) 首场健康基线合格，三次强停确认 3、5、3 笔漏首投且均补发成功。三场因重启窗口发生器少发，整场计量无效。[015-4](015-claim-recovery/015-4.md) 在应用持续在线时验证 600/600 个原号漏首投后全部补发成功，目标等券 P99 为 5.600 秒 |
| [016](016-redemption-capacity/README.md) | 核销与发券资源隔离 | [016-1](016-redemption-capacity/016-1.md) 固定 40/4 池上限，10/s 参照档计量有效，因延迟和分窗发券未过线停止升档。[016-4](016-redemption-capacity/016-4.md) 中 10/s 复测和 60/s 均通过，60/s 档正式段维持 209.32 发券 TPS 和 59.99 核销 TPS。[016-6](016-redemption-capacity/016-6.md) 在 120/s 测到核销专池排队及借用超时，停档。[016-7](016-redemption-capacity/016-7.md) 补测 110/s，发券为 207.82 TPS，核销 P99 和一窗完成量未过线。[016-8](016-redemption-capacity/016-8.md) 补测 100/s，发券 206.71 TPS，核销 99.98 TPS，仅核销 P99 未达标。 [016-9](016-redemption-capacity/016-9.md) 的 100/s 正反序两对均约 100 核销 TPS，等预算共享池的核销 P99 分别低 71.28% 和 33.00%，两场均通过全部门槛。 |
| [017](017-idempotency/README.md) | 极端时序下的幂等与恢复 | [017-1](017-idempotency/017-1.md) 完成一对正式场，故障组 600/600 个目标号按原号恢复，零业务违规，客户端恢复 P99 为 312.15 ms。[017-2](017-idempotency/017-2.md) 完成旧语义 A2 正式场，600/600 个无人重试原号自动归还，到期至归还 P99 1.173 秒，末张转领和核销通过。[017-3](017-idempotency/017-3.md) 记录新版 A2 定向验收。[017-4](017-idempotency/017-4.md) 新版 A2 正式场 600/600 个无人重试原号补受理发券，到期至结清 P99 1.214 秒，末张归属及独立领券和核销通过。[017-5](017-idempotency/017-5.md) C1 单场中 600/600 个丢失首次 202 的原号在待发时重提，各发一张券、扣一次库存。[017-6](017-idempotency/017-6.md) C2 单场 600/600 组在待发时八路同号重叠，4,800 次重提均返回待发，最终各只发一张券、扣一次库存。[017-7](017-idempotency/017-7.md) C3 单场 20/20 次同账号换号均指回末张在途原号，两台设备查到同一张券。 |
| [018](018-claim-entry-protection/README.md) | 抢券入口主库读保护 | 热活动前置 SQL 计数、布隆误判、重建参数与分页、Redis 故障查回、暂停接续的组件证据，以及 [018-8](018-claim-entry-protection/018-8.md) 的 D1 新旧入口四对实测。每万笔实发的两类前置点查各从 10,000 降至 0，令牌耗尽和受理 P99 的配对降幅中位数为 94.39% 和 71.59%。[018-9](018-claim-entry-protection/018-9.md) 单场 Redis 整库失联，500/s 新号安全拒绝，25/s 原号查询与 10/s 核销全部成功。[018-10](018-claim-entry-protection/018-10.md) 的 1,500/s 档出现调度漏发。[018-11](018-claim-entry-protection/018-11.md) 的 3,000/s 档出现普通池排队与在途槽满，原号查询 P99 为 397.26 ms。[018-12](018-claim-entry-protection/018-12.md) 启用 200/200/8 后完整送达，9,000 笔查询全部查回原券，P99 为 19.80 ms |
| [019](019-dependency-breaker/README.md) | MQ 与 Redis 熔断、后台补发和入口 AIMD | [019-1](019-dependency-breaker/019-1.md) 的 21 场均有效。八对实际故障发送减少 64.71%，旧积压清空慢 5.30–7.64 秒。10,378 笔仅靠补发入队后全部发券。故障窗等券 P99 均超线。[019-2](019-dependency-breaker/019-2.md) 将冷却从 3 秒缩至 1 秒，故障发送多 5 次，旧申请全部拿券提前 1.974 秒。[019-3](019-dependency-breaker/019-3.md) 每批 64 笔、轮后等 500 毫秒，清完旧积压提前 11.875 秒。[019-4](019-dependency-breaker/019-4.md) 的 Redis 新预占正反序各一对均通过，故障命令合计减少 81.44%。 |

运行与回收见[评测工具](../scripts/eval/README.md)和[远程测试](../scripts/remote-test/README.md)。

分析已回收的 trace 从 [OTel 归档分析](otel-analysis/README.md)开始。

- [bt-001-idempotency](bt-001-idempotency/README.md) 票务试次与原始证据。

- [bt-002-admission-rate](bt-002-admission-rate/README.md) 票务试次与原始证据。

## BeThere 最终取证

本轮场次和定向夹具使用独立数据。原件按尝试号保存，报告区分无效、业务失败和有效的性能结果。五条简历证据与复核入口见[最终汇总](bt-final-summary.md)。[补测汇总](bt-final-summary.md#补测汇总)覆盖五对限流、三对分桶和三对新版付款熔断。

| 归档 | 实验 |
| --- | --- |
| [bt-final-001](bt-final-001-business-consistency/README.md) | 并发抢票与收款竞争 |
| [bt-final-002](bt-final-002-mq-recovery/README.md) | Broker 同步受理、消费重投和死信恢复 |
| [bt-final-003](bt-final-003-aimd/README.md) | AIMD 对固定 180/s · [五对汇总](bt-final-003-aimd/supplement.md) |
| [bt-final-004](bt-final-004-stock-buckets/README.md) | 单桶对 128 桶 · [三对汇总](bt-final-004-stock-buckets/supplement.md) |
| [bt-final-005](bt-final-005-entry-reads/README.md) | 前置点查对入口读保护 |
| [bt-final-006](bt-final-006-payment-breaker/README.md) | 付款渠道熔断 · [新版参数三对及未决核账](bt-final-006-payment-breaker/supplement.md) |
| [bt-final-007](bt-final-007-payment-isolation/README.md) | 付款池耗尽时的真实业务隔离 |
