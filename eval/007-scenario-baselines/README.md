# 007 场景基线

本目录登记五类负载场景及其基线证据。`steady-175` 引用已有五个有效通过长窗；另外四类分别探索并确认冻结档位。四个新场景的实测正在进行，原始模板和选档办法如下。

| 文件或入口 | 用途 |
| --- | --- |
| [candidates.toml](candidates.toml) | 五个可选场景、四个新候选的默认探索顺序和 60 s 静置 |
| [执行控制器](execute.py) | 四个新场景的有界探索、低段校准、参数冻结与五轮确认 |
| [峰值选档逻辑](peak_adjustment.py) | 按业务超限幅度、受影响阶段比例和 CPU 缺口决定升降档 |
| [控制器离线测试](test_execute.py) | 选档边界、失败保留、恢复计数与 PENDING 参考提取 |
| [baselines.json](baselines.json) | 人工可审计的基线登记、五轮原始路径、配置／制品摘要与指标 |
| [入口准备验证](validation.md) | WSL 通用入口与控制器测试、边界配置预览及旧175计划一致性回执 |
| [通用压测说明](../../scripts/eval/usage.md) | 场景选择、阶段参数、预览、判定与归档 |
| [远程执行说明](../../scripts/remote-test/README.md) | WSL 同步、tmux、源码锁、执行和回收 |
| [容量指标手册](../metrics.md) | 现行计量有效性、业务门槛和资源口径 |

自 007-3 重测 245/s 起，新候选启用 10% 相对容差。下文的场景目标和校准参考均为名义值。007-1、007-2 及此前的 007-3 回执使用当时的门槛。007-3 恢复参考为 7 时，明确接受窗口峰值 8 笔。新旧规则的适用范围、通过线和整数积压示例见 [指标手册](../metrics.md#硬件波动与验收容差)。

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

## 本轮执行与恢复

本轮使用 [execute.py](execute.py) 编排四个新场景，已有 `steady-175` 基线保持引用。每个场景仅建立一个正式逻辑组，优先由一个 `repeat=5` 批次完成五个有效轮；探索和校准结果不计入正式五轮。

| 编号 | 场景 | 有限探索与冻结依据 |
| --- | --- | --- |
| `007-1` | `light-medium` | 低段 L 依次尝试 100、75、50，最多三个有效候选；选定后冻结并正式确认五轮。取这五轮完整稳态有效准入样本中的最大 PENDING，作为单活动恢复参考 R |
| `007-2` | `opening-burst` | 高段 H 从 300 起选档，恢复低段使用 L，积压参考使用 R |
| `007-3` | `repeated-burst` | H 优先从 `007-2` 选定值开始；未选定时从 300 开始，恢复低段与积压参考仍为 L、R |
| `007-4` | `hotspot-background` | 先以 A=L−25、B=25 的单一 180 s 稳态完成三轮低段校准，取有效准入样本最大 PENDING 为 R4；H 优先从 `007-2` 选定值开始，未选定时从 300 开始，峰值 A=H−25、B=25 |

三个峰值场景各自在 200–400/s 内选档。007-3 与 007-4 的第一档优先使用 007-2 的选定值。每次调整只改高峰抢券速率，恢复低段、核销、持续时间和验收门槛沿用该场景的冻结输入。

| 调档依据 | 计算口径 | 下一档的建议步长 |
| --- | --- | --- |
| 业务门槛超限 | 以实测值偏离门槛的比例计算。对每类阶段取最大相对偏差，乘以该类失败阶段数／该类阶段总数，再取最严重的一类。同一高峰的入口和已受理入口延迟只计一次 | 向下调。偏差 ≤10% 降 5/s，≤30% 降 10/s，≤75% 降 15/s，更大降 25/s。只有定性失败证据时从 5/s 起 |
| 业务通过但高峰未触达过载 | 只统计未出现明确过载拒绝、CPU 均值又低于门槛的高峰。取其中最大的 CPU 百分点缺口 | 向上调。缺口 ≤3 个百分点升 5/s，≤7 升 10/s，≤15 升 15/s，更大升 25/s |
| 已有上下边界 | 下界为业务通过但超重未复现的最高档，上界为有效业务失败的最低档。从最近完成的实测档向区间内移动，较远的诊断档只提供边界。首次接手缺少调档顺序的旧记录时才比较两侧相对偏差 | 保留两端证据。建议步长触及对侧边界时取区间中间的整数速率，避免重复已测档 |

正式五轮的升降幅度还计入出现同类问题的轮数占比。例如同一个峰偶发超限一次的调档幅度，可小于五轮持续超限的调档幅度。所有有效失败仍进入原组，单次失败就不能登记该组为基线。

初选最多四个不同的有效候选。每个已跑满五个有效轮、因业务门槛或超重条件需要调档的正式组，可以再试一个相邻候选。每个新档位先探索，形成候选后独立冻结并完成五个有效确认轮。每次决策保存参照档、实测值、门槛、阶段数与实际步长。历史版本的已完成试次保留原回执。

007-3 的三个 255/s 高峰中有一个入口 P99 达到 191.97 ms，门槛为 150 ms。相对超出约 27.98%，按一个受影响高峰占三个计算，调档用偏差约为 9.33%，对应下一档 250/s。

在 WSL 仓库根目录先查看控制器计划。`plan` 只打印候选与阶段安排，不构建或发压：

```bash
python3 -B eval/007-scenario-baselines/execute.py plan \
  --template eval/007-scenario-baselines/candidates.toml
```

源码同步与离线验收完成后，从同一目录启动一个总任务，复用已有 JAR 和 Agent：

```bash
scripts/remote-test/start-job.sh vx007 \
  scripts/remote-test/with-clock-sync-paused.sh \
  python3 -B eval/007-scenario-baselines/execute.py run \
  --template eval/007-scenario-baselines/candidates.toml \
  --jar target/voucherx-0.1.0-SNAPSHOT.jar \
  --agent "$HOME/voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar"
```

保存启动器返回的任务名。`--result-root` 默认读取启动器设置的 `VOUCHERX_RESULT_DIR`；在该环境外调用必须显式传入结果目录。外层 tmux 任务全程持有源码锁，并暂停校时、在退出时恢复原状态。控制器固定源码和制品，不重新构建；子批次直接调用评测入口，不再次启动持锁任务。每个子批次内沿用 60 s 静置，跨探索、校准和确认批次也在上次资源清理完成后静置 60 s。

任一计量无效轮会立即使执行进入 `needs_attention` 并退出，保留 `attention.json`、日志和实际退出码，不自动重跑。排查完成后使用 `--resume --ack-invalid`，说明本次恢复依据；只补同一逻辑组剩余的有效槽，每个编号最多补两次。有效业务失败保留在正式组中，不以额外成功轮替换，也不另开正式组重选结果。

恢复时通过新的 tmux 任务继续写入原结果目录，原任务的退出回执保持原样：

```bash
scripts/remote-test/start-job.sh vx007-continuation \
  scripts/remote-test/with-clock-sync-paused.sh \
  python3 -B eval/007-scenario-baselines/execute.py run \
  --template eval/007-scenario-baselines/candidates.toml \
  --jar target/voucherx-0.1.0-SNAPSHOT.jar \
  --agent "$HOME/voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar" \
  --result-root "$HOME/voucherx-runner/results/$JOB" \
  --resume --ack-invalid '填写已核实的异常原因和恢复依据'
```

这里的 `JOB` 是首次总任务名。恢复必须先核对原任务已经退出、异常原因已明确及源码与制品仍一致，不能把占位说明直接作为排查依据。每次 controller 调用单独保存 invocation 与外层任务路径，原任务及恢复任务的退出回执分别保留。

## 执行结果归档

总结果目录记录 `execution-summary.json`，按编号区分场景，按用途区分探索、校准和正式确认。每次子批次使用新的 `segment-NNN` 目录，保留实际配置、报告、日志和退出码：

```text
results/<总任务名>/
  task.log
  exit.status
  boot.id
  execution-summary.json
  attention.json                         # 无效轮暂停时
  controller-invocations/                 # 每次调用及外层任务回执
  007-X/
    exploration/<候选组>/segment-NNN/
    calibration/<校准组>/segment-NNN/
    confirmation/<唯一正式组>/segment-NNN/
      config.toml
      task.log
      exit.status
      report/
```

`report/` 保留通用入口的 `batch-summary.json` 和逐场景尝试目录；即使恢复分成多个 segment，仍按同一冻结配置的正式逻辑组汇总五个有效轮。报告分别说明计量有效性、业务结果与场景匹配，记录每个峰值的过载证据及恢复窗口；CPU 均值和采样峰值分别列出。新增基线登记需引用五份精确原始路径、冻结配置、校准来源及源码／制品摘要。

总任务与所有恢复任务退出后，按 invocation 记录的外层任务路径，将各已完成任务的 `task.log`、`exit.status` 和 `boot.id` 汇集至总目录的 `controller-invocations/`，注明来源。保留各自真实回执，不改写首次任务的退出状态。确认回执齐全后，在 thinkpad-server 一次回收整个总任务：

```bash
scripts/remote-test/collect.sh "$JOB" 007-scenario-baselines
```

回收后分类目录位于 `raw/007-X/{exploration,calibration,confirmation}/`。[collect.sh](../../scripts/remote-test/collect.sh) 保留非零退出回执，整体复制后原子落盘；`raw/` 已存在时拒绝覆盖，因此先完成各阶段与恢复证据整理，再执行这一次回收。实际执行、验证和是否形成新基线以随后归档的报告为准。
