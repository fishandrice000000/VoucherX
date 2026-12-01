# 007 场景基线

本目录登记五类负载场景及其基线证据。`steady-175` 引用已有五个有效通过长窗；另外四类保存待探索候选。本次完成配置与入口准备，**尚未执行四个新场景的正式压测**。

| 文件或入口 | 用途 |
| --- | --- |
| [candidates.toml](candidates.toml) | 五个可选场景、四个新候选的默认探索顺序和 60 s 静置 |
| [baselines.json](baselines.json) | 人工可审计的基线登记、五轮原始路径、配置／制品摘要与指标 |
| [入口准备验证](validation.md) | WSL 111 项离线测试、场景预览与旧175计划一致性回执 |
| [通用压测说明](../../scripts/eval/usage.md) | 场景选择、阶段参数、预览、判定与归档 |
| [远程执行说明](../../scripts/remote-test/README.md) | WSL 同步、tmux、源码锁、执行和回收 |
| [容量指标手册](../metrics.md) | 现行计量有效性、业务门槛和资源口径 |

## 场景登记

下表中的抢券速率单位为次/s，所有阶段核销固定 10/s。新候选均预热 90 s，前 45 s 抢券半速、后 45 s 使用公共 `load.claim_rate=100`，核销保持 10/s；表中阶段从预热结束后开始。

| 场景 ID | 状态 | 正式测量阶段 | 含预热总时长 |
| --- | --- | --- | ---: |
| `steady-175` | 已有基线，默认不重跑 | 175 稳态 180 s；保留原 175 档的 90 s 预热、前 45 s 半速 | 270 s |
| `light-medium` | 未冻结候选 | 100 稳态 180 s | 270 s |
| `opening-burst` | 未冻结候选 | 300 峰值 20 s → 100 恢复 60 s → 100 稳态 180 s | 350 s |
| `repeated-burst` | 未冻结候选 | 3 ×（300 峰值 20 s → 100 恢复 60 s）→ 100 稳态 180 s | 510 s |
| `hotspot-background` | 未冻结候选 | A75+B25 稳态 60 s → A275+B25 峰值 20 s → A75+B25 恢复 60 s → A75+B25 稳态 180 s | 410 s |

热点场景有两个活动，`activity_rates` 是按活动声明顺序填写的**绝对抢券速率数组**。正式阶段 B 始终保持 25/s，A 从 75/s 提升至 275/s；预热使用总速率和 `hot_activity_share=0.75` 分配，前 45 s 总速率减半，B 也随之减半。核销 10/s 是整轮总速率。

本场景固定 B 的到达流量，分别报告其拒绝率、完成量和延迟。当前采用全局限流与保护，峰值阶段 B 也可能被快速拒绝；本轮没有单独约定 B 的最低产出，因此场景合格不能作为活动间隔离的证明。

`light-medium` 另设服务组 CPU 均值 **0%–55%** 的候选筛查范围，相对 175 档五轮均值约 65.785% 留出明显余量。55% 仅用于本次轻中场景的描述匹配，不是通用 CPU 健康门槛；100+10 是否命中该范围尚待实测。其余三个新场景不设置全程 CPU 区间目标。

默认 `batch.sequence` 仅包含四个新候选，`repeat=1` 用于准备下一步探索，**不代表正式五轮确认**。`--all-scenarios` 显式选择全部五类，包括重新执行 `steady-175`；入口不会根据历史清单自动跳过它。

## 固定环境与预算

沿用 006 的应用与观测配置：服务 vCPU 4–7、发生器 8–9、Collector 10–11；64 桶、每活动库存 100,000；消费并发 16、普通池 32、核销池 4；令牌 400/s、容量 100；JVM 初始／最大堆 256／512 MiB；RocketMQ 读写队列各 8；Redis AOF 与定时 RDB 关闭。

OTel Agent 2.28.1、5% 采样、HTTP/protobuf 导出及 `voucherx-006` 服务名保持一致。发券过程、连接借还和 JVM 暂停探针开启，提交及 SQL 明细关闭；MySQL statements/waits 长历史容量为 30,000／50,000。基础 CPU／准入采样 1,000 ms，应用 250 ms，锁与 Broker 1,000 ms。

新候选统一使用 70,000 个抢券账号，`max_users=75,100` 覆盖最长 510 s × 10/s 的 5,100 个核销账号。`steady-175` 单独保留原 `max_users=72,700`。计划生成后仍逐活动校验账号与库存预算；阶段之间延续同轮活动和账号状态，下一次试次重新准备独立环境。

每次尝试退出并完成资源清理后静置 **60 s**。当前候选配置不自动替补无效轮，业务失败始终保留。计量、正确性和库存对账口径不因峰值输入放宽。

## 既有 175+10 基线

基线登记引用以下五份原始稳态回执，均为 90 s 预热＋180 s 稳态、计量有效、业务通过且 CPU 目标命中。清单同时保存各轮环境、应用配置与软件摘要，直接从原始 JSON 提取指标。[完整登记](baselines.json)

| 原始试次 | 稳态 CPU 均值 | 约 1 s CPU 采样峰值 | 终态 P99 |
| --- | ---: | ---: | ---: |
| [006 第一批第 5 轮](../006-cpu-operating-range/raw/report/attempts/005-confirm-confirm-175/report/steady-summary.json) | 65.73% | 70.34% | 84.43 ms |
| [006 第一批第 6 轮](../006-cpu-operating-range/raw/report/attempts/006-confirm-confirm-175/report/steady-summary.json) | 65.78% | 70.84% | 82.42 ms |
| [006 第一批第 9 轮](../006-cpu-operating-range/raw/report/attempts/009-confirm-confirm-175/report/steady-summary.json) | 65.84% | 71.62% | 87.66 ms |
| [006 追加第 1 轮](../006-cpu-operating-range/raw/confirmation-175/report/attempts/001-fixed-confirm-configured/report/steady-summary.json) | 66.10% | 69.39% | 79.69 ms |
| [006 追加第 2 轮](../006-cpu-operating-range/raw/confirmation-175/report/attempts/002-fixed-confirm-configured/report/steady-summary.json) | 65.47% | 71.87% | 79.63 ms |

五轮均使用提交 `acdda0bd76d5fa529099a7ecf9563f362188df2d`，JAR SHA-256 为 `decf969fb781f09759f3acace6ddb029ada7f8a342c742f4a3bac69ab1068718`，Agent SHA-256 为 `faa89bdeebf9b1f52be4a4374689176717b02a59df2d8f8b6eb9aa39f9292589`。CPU 50%–70% 是稳态均值目标，采样峰值用于诊断。

`baselines.json` 是证据索引，路径相对本目录；运行器从 `candidates.toml` 读取场景，不读取该 JSON 自动复用结果或执行历史任务。显式重跑 `steady-175` 时归档本次配置、JAR 与 Agent 摘要，再与历史基线比较。

## 选择与预览

在 WSL 仓库根目录列出场景，查看一个候选、选定组合或全部场景：

```bash
python3 -B scripts/eval/run.py --config eval/007-scenario-baselines/candidates.toml \
  --list-scenarios

scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml \
  --scenario opening-burst --dry-run

scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml \
  --scenario light-medium --scenario hotspot-background --dry-run

scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml \
  --all-scenarios --dry-run
```

无选择参数时预览默认四个新候选。场景选择保留原批次的重复次数、60 s 静置及无效处理预算；它不会把所选场景降成绕过批次管理的单轮。预览要求已有 JAR／Agent，不构建、不发压；列表和预览可用于本次准备验收。

## 从候选到正式基线

四个新候选的 `scenario.frozen=false`，每场景要求 `minimum_valid_trials=5`。探索先检查实际阶段形状、发压与计量完整性、业务结果及过载证据，再冻结配置。峰值阶段显式保存 `grant_rate_min=166.25 TPS`，来源为已有 175 档参照的 95%；通用入口不内置该数字。

三个峰值场景要求每个峰值阶段确实触达过载：该阶段服务组 **CPU 均值达到 85%**，或出现明确 `OVERLOADED` 拒绝。85% 是可配置的候选负载画像阈值；约 1 s 峰值和积压增长仅作诊断，不单独证明过载。没有触达时记录场景不匹配。当前 `recovery_pending_max` 尚未填写，应根据同配置低段基线确定并冻结；缺少该参考时，恢复判定保持未确认，不推导成通过。

恢复阶段从降档边界后的 0–10 s 内寻找一个连续 30 s 的稳定窗口，使用该窗口的原始请求重算 P99 与吞吐，并要求积压不高于冻结参考、没有暂停。核销在整个恢复阶段仍要求成功率 ≥99%、P99 ≤150 ms，不使用抢券恢复宽限。先让候选数据证明恢复口径可用，再将场景设为 `frozen=true`，另存正式配置并把每场景重复次数改为 5。阶段配置使用 `stages` 时不通过 `--claim-rate` 或 `--steady` 等整体覆盖改变负载形状。

正式基线要求同一冻结配置下**恰好五个有效轮全部具有候选资格**。有效业务失败不以额外通过轮替换；未冻结、恢复未确认、过载形状不匹配或计量不完整均不能登记为新基线。最终以逐轮结果及 `batch-summary.json.scenarios` 的计数、原因和 `baseline_qualified` 为准。后续实验报告另行补充实际执行、验证与归档结果。
