# BeThere 性能基线操作手册

使用 [bt-000 性能基线归档](../../eval/bt-000-capacity-baseline/README.md) 和 `~/.local/state/bethere-capacity/`。每次 `launch` 只启动一场。编号、执行和回收状态由本手册的独立入口维护。健康固定侧的原号、支付、出票和排空审计沿用 [BeThere 复测设施](bethere-experiments.md)。

[健康实验 B](bethere-experiments.md#健康实验-b)复用逐场执行、独立取证和回收复算，使用独立检查点及归档目录。

## 运行条件

从 [第 36 场](../../eval/bt-002-admission-rate/bt-002-36.md) 继承平台 JVM 256/768 MiB、8 个活跃处理器，平台和中间件 CPU 4–7、12–15，驱动 8–9，采集和 MQ 代理 10–11，Mock 20–21。渠道使用进程内账本、新付款 100–120 ms 模拟延迟和双向回环直连。平台 `split32` 的前台购票、付款、回调物理池上限分别为 48、96、32，锁票和出票各 32 个线程及 32 个连接，验票 4 个连接，MySQL 上限 312。业务主题八条读写队列和单 Broker 同步刷盘，OTel 比例 5%。新版计划在部署检查通过后静置 30 秒，再准备夹具。原号查锁票间隔 250 ms，首见待付时付款一次，出票通过提交探针和快照确认。

每次固定 100 个令牌容量，未决预占保护线 500。正式和低谷共用一个预发布的 100,000 张、128 桶热门场次。四取三 reference 的预热沿用同场，其余场使用相同规格的预热专场。验票在另一个场次保持 10/s。各次实验创建独立库和渠道账本，恒定负载的购票和验票账号区间随子批次编号分配。reference 保留原归档的逻辑原号、账号和到达微秒。

驱动按 CPU 分进程使用独立的回环源地址和连接预算。每个进程由专用线程按四路槽位合计预绑未连接的 socket，默认每路驱动 3,136 个。实际连接和预绑库存共用预算，发流时按需连接，连接关闭后才补充预绑库存。准备完毕后才冻结发流时钟，起发迟延仍计入发流期间实际等待预绑和连接的时间。实际槽位、进程 CPU、原始排队和 socket 时序在 `client/run.json`、`client/driver-workers.json` 和 `client/http.jsonl`，驱动回执还保存就绪时长、连接峰值、待绑定次数和绑定耗时。应用指标和行锁每 250 ms 安排一次，单次读取限时 480 ms。采样按单调网格记录实际收件、迟到、漏点与失败。较慢读取完成后，采集进程立即取最近一个到期点的真实读数。`runtime.json`、快照和独立 Broker 原件提供生效设置、时钟、进程身份、CPU、制品和存储证据。

新试次的用户付款 HTTP 客户端与平台预算均为 5 秒，其他客户端请求保持 4 秒。计划、部署及发生器回执分别保留实际时限。客户端先到期时单列无 HTTP 回包的超时，收到平台 504 `PAYMENT_RESULT_UNKNOWN` 时单列已收到的未知结论。503 `PAYMENT_BUSY` 带 `reason=PREPARATION_CONNECTION` 时属于准备借连接失败。503 `PAYMENT_BUSY` 带 `reason=CHANNEL_CIRCUIT_OPEN` 单列为渠道开路拒绝，不能用来匹配执行器队满或排队超时。已归档试次按其原版时限和判分回放。

容量场的行锁探针从真实等待边出发，按锁 ID 查等待端和阻塞端。无等待边时直接得到空样本。

新基线系列在 `init` 时把独立平台 MySQL 的 redo 容量冻结为 256 MiB，逐场回收时核对 `mysql-redo.json` 与冻结值。原有基线检查点沿用其冻结的版本和部署设置。单场对照仍由 `replay-freeze --redo-capacity-mib` 显式指定容量。[部署与回读](../remote-test/README.md#票务性能实验设施)

## 试次准备与回收

新系列的 `trial.json` 使用 `runProfile=fast-v1`。部署就绪后静置 30 秒。付款后观察 30 秒，起点取末次付款实发与末次渠道实收中的较晚时刻。付款观察到期重读渠道账本，若有迟到实收就顺延截止时间。预热、正式、低谷和锁票排空仍分别计时。缺少该标记的存量计划保留各 60 秒的原始约定，历史回放沿用来源计划。

背景验票使用独立的 10,000 张场次，按实际验票输入数备票。夹具通过购票、查锁、付款、出票取得，最多同时处理 64 笔，按每秒 90 笔平滑启动。驱动在备票期间并行预绑回环 socket。两路驱动就绪、夹具全部可用后才设定发流起点。准备耗时按两个区间的并集统计，重叠部分只记一次。

同一系列首次运行时在 WSL 源码锁下构建平台、Mock 和 Broker 取证类，固定文件摘要及 Mock 镜像 ID。后续场在同一提交上逐文件核验后复用，部署时再核对实际 JAR、镜像及容器中的渠道 JAR。固定清单缺失或内容漂移时停止。各场仍独立创建 Compose 项目、数据卷、账本、凭据和场次。

`deployment-phases.json` 记录构建、部署、静置、驱动、核查、快照、清场、导出和评分的时间点。`client/readiness.json` 记录夹具和各路驱动准备过程，`client/drain.json` 记录观察截止及渠道回读。评分完成才写入的 `scoreEnd` 仅用于统计耗时。

回收通过 rsync 协商无损压缩，优先使用 zstd。传输计量在 `raw/.collection-metrics/<归档名>.json`，检查点的复算目录另存 `collection-metrics.json`。远端清单、本地逐文件 SHA-256、场内摘要、实际退出码、当场和离线两份评分仍逐项核对。单次回收中只复用同一设备、inode、大小、修改时间及状态变更时间均未变化的文件摘要，独立复算重新读取。

## 选场规则

| 阶段 | 负载、门槛及下一场 |
| --- | --- |
| `reference` | 复现种子 131701 的绑定，逐阶段四取三，固定 150/s；90 秒预热、180 秒正式、60 秒低谷。先完成计量、账实和现行延迟门槛。有效性能失败时在此停留，确认后可用 `retry-reference` 重新冻结。 |
| `calibration` | 先在回环服务上以 675 购票/s、每单四次查锁和一次付款及 120 验票/s 发流 15 秒，单独审计零漏发、客户端和服务端一一对齐及各路起发 P99 ≤20 ms。通过后运行真实栈的 300 新购票/s，20 秒预热、30 秒正式和 10 秒低谷。保留其原有延迟和吞吐结果，用计量与账实决定是否进入摸底。 |
| `coarse` | 150、180、210、240、270、300/s 向上探查。首次有效性能失败停止上探。150/s 先失败时向下补 120/s，120/s 也失败时结束探测，记录探查范围内尚无通过档。 |
| `fine` | 从通过档加 10/s 起沿 10/s 网格逐档测试，通过档与首次失败档收窄到相邻网格。 |
| `boundary` | 临近首次失败档再测一次。保留两次有效结果。复测通过时记录同档抖动，稳定性候选仍取其下方的最高短窗通过档。 |
| `stable` | 从候选档开始测 300 秒，需三场独立有效且全通过。有一次有效性能失败即下降 10/s，同档重新累计三次。最低档 120/s 仍失败时，记录测试范围内尚无确认的稳定容量。300/s 三场通过时将 300/s 记为本次探索的容量下界。 |
| `normal` | 按 `W = 5 × floor(0.8C / 5)` 选择工作点，正式 300 秒，固定令牌补充 500/s。记录有效性能失败的工作点，过载场仍保留为独立读数。 |
| `overload` | 正式 180 秒以 `1.5C` 发起新购票，固定入口 `W`。按 `W × 180 + 100` 校验正式和低谷的库存预算，统计令牌拒绝、合法受理的完整履约及低谷恢复。 |

恒定负载以 `R` 表示正式新购票/s。除校准外，两个 45 秒预热子窗依次为 `0.5R`、`0.75R`，正式 180 或 300 秒，60 秒低谷为 `0.4R`。真实栈校准使用两个 10 秒预热子窗，倍率相同。每个子窗从其起点按有理偏移计算，写入整数微秒。摸底、细化和长稳态使用固定令牌补充 500/s。300/s 长稳态正式和低谷共 97,200 笔新购票，预热用独立库存。过载时热门场的正式库存上界采用固定令牌预算含 100 令牌容量，另加实际低谷全部计划到达。

无效测量单独编号，下一次仍选同阶段和速率。库存、资金、重复履约及其他业务错误进入 `safety-stop`。从已复核参照或直接摸底启动的独立系列可以单列 `payment-overload`。该判定要求计量有效、业务问题原号集合完全相等，且每个原号只有一次执行前的付款 HTTP 503 `PAYMENT_BUSY`，与实际执行器队满或排队超时计数吻合。受理和锁票证据完整，拒绝原号停在待付款，平台和渠道均无对应支付、尝试、实收、确认、票或退款。其余订单完成账实核对，队列和 Outbox 全部排空。计量有效的试次发生准备借连接 503 `PREPARATION_CONNECTION` 时进入 `safety-stop`。

`payment-overload` 保留原评分中的业务失败和各项性能判定，选场时按失败处理。300/s 真实栈短校准发生此类失败时，进入 150/s 摸底。摸底、细化和长稳态按失败收窄边界或降档。工作点和过载均独立记录失败。`next` 保留当前边界和结果，`C` 仍来自三场独立长稳态全通过。

## 计量和判分

- 计量要求冻结计划与凭据一致，每条主请求和已计划的衍生请求零漏发，HTTP 起发和服务端收件一一对应，主要路起发 P99 ≤20 ms，时钟偏差 ≤10 ms。按阶段核对实际采样覆盖、单调网格和读到回执的时刻。文件缺失、篡改、制品漂移或缺失真实退出状态归入计量无效。
- 从确认的 Broker 受理、承诺 202、锁票决策、库存和交易一直核对到同账号、同原号、同资金事实及唯一出票。最终核对 Broker 队列、通知、Outbox、付款和出票排空。合格受理均须完成付款与出票，保留独立证明的业务错误。
- 购票全部、202 和有样本的 BUSY 入口 P99 ≤150 ms，首次查锁结果 P99 ≤5 s，首次付款至出票提交 P99 ≤10 s，验票成功率 ≥99%、P99 ≤500 ms，停发至锁票排空 ≤10 s。实际受理、查锁、付款及验票必须具备所需计时分母。
- `coarse`、`fine`、`boundary`、`stable`、`normal` 另要求正式窗的 202 / 实际购票实发 ≥99.5%，该窗锁票与出票提交各达到正式冻结需求的 99%。除校准外，保护线须始终未触发，付款拒绝和未解决未知均为零。超时的付款以实际扣款和出票两份事实核定是否已解决。
- `overload` 要求正式拒绝均可归因到令牌耗尽且数量符合固定令牌预算，202 数须在 `0.99 × 180W` 到 `180W + 100` 内。低谷最后 30 秒，202 达到该段冻结需求的 99.5%，锁票与出票各达到 99%。每笔真实受理继续逐号核对、保留完整清场。
- 300 秒场按 30 秒统计预占、Broker 到锁票、实收到出票、Outbox 待发布和发送/确认队列。积压首尾各两个子窗的均值差大于 `max(10, ceil(0.1R))` 笔，并且存在至少三次连续增长（每次超过一笔）或首两窗后累计流入减完成大于两倍阈值时，本场有效性能失败。预占和队列采用实际采样均值，其余由开始、结束边界重建区间内均值。稳定性判分只使用正式窗口。

评分的 30 秒表按实际首次发出时刻归组，另按实际 Broker 确认、锁票提交、实收、平台确认提交和出票提交计数，并列出跨窗数。两类统计分别计算，首发在某窗的原号可能在后续窗形成提交。超出末窗的原号仍有最终逐号账实和排空结果。锁票事务、付款 HTTP、行锁、资源池和每段 CPU 百分比用于定位负载拐点。

## 执行、回收与复算

在 thinkpad-server 的 VoucherX 源码目录操作。从同一干净源码版本启动所有基线轮次；WSL 按源码锁串行执行，并以首个成功构建的平台及 Mock JAR 摘要固定该系列制品。开测前从运行的 Mock 容器回读 JAR 摘要，并核对平台启动回执中的固定准入设置。可先执行离线回归，使用已有 `start-job.sh` 的源码锁。

```bash
scripts/remote-test/sync-voucherx.sh --preview
scripts/remote-test/sync-voucherx.sh --apply
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/start-job.sh bt-capacity-offline scripts/remote-test/verify-bt-facilities.sh --offline'
```

已有基线检查点时，从 `next` 开始。

```bash
python3 -B scripts/remote-test/bt_capacity.py init
python3 -B scripts/remote-test/bt_capacity.py next
python3 -B scripts/remote-test/bt_capacity.py freeze
python3 -B scripts/remote-test/bt_capacity.py launch
python3 -B scripts/remote-test/bt_capacity.py wait --timeout 1800
python3 -B scripts/remote-test/bt_capacity.py collect
```

`wait` 只监听本次已启动的冻结作业。返回 `ended` 时检查 JSON 的 `exit`，超时后可重新等待同一场。

`freeze` 持久化当前选场及 Git 版本。重复 `launch` 使用同一冻结身份查找 WSL 原作业。中断 SSH 后先读 `status`，可用 `tmux attach -t <作业名>` 检查任务日志。WSL 重启使 tmux 和退出回执缺失时，`collect` 回收仍在的文件并保留退出状态为空。正常结束回收实际作业、逐场和驱动退出码，在同盘临时目录核对每个文件 SHA-256 后发布原件。`collect` 按原件离线重算并与当场的逐号和精简评分比较，通过校验后写入本地检查点。`next` 给出下一场，再按冻结、启动、状态、回收的顺序执行。`retry-reference` 只用于已归档的参照有效性能失败。

### 从 150/s 恒定输入直接摸底

付款改造后可指定新状态目录和未占用的归档首号，直接开始 `coarse`。该入口与 `--reviewed-reference` 互斥。空检查点的首场按 150/s 恒定新购票及固定 500/s 放行预算生成，正式 180 秒共 27,000 笔。每场冻结用户付款 5,000 ms、其他客户端请求 4,000 ms 和现行平台付款配置。从该系列冻结的 Git 版本重建平台及 Mock，使用本系列首场构建的摘要。回收复算使用归档中的启动方式和该场证据。

```bash
capacity_state="$HOME/.local/state/bethere-capacity-payment-7ccfe74"
python3 -B scripts/remote-test/bt_capacity.py --state "$capacity_state" init \
  --start-coarse --first-number 13
python3 -B scripts/remote-test/bt_capacity.py --state "$capacity_state" next
```

后续逐场命令继续使用同一个 `--state`。`--first-number` 使用当前归档中未占用的编号。

### 从已复核参照开始独立系列

现场已获得有效参照且确认业务失败仅来自执行前付款拒绝时，可用原件作为独立系列的起点。先执行只读复核，再指定新状态目录和未占用编号初始化。复核逐文件验证 SHA-256、退出码和冻结试次，要求离线重算与当场评分一致，再逐号验证拒绝、库存、资金和排空。独立检查点保留原任务、原件摘要、计量及原失败判定；新系列首场为 `calibration`。WSL 使用参照归档所用 Git 版本的构建时间重建两个 JAR，部署前同时核对归档中的两个 SHA-256。新系列记录其当前执行版本和制品来源版本。

```bash
reference=eval/bt-000-capacity-baseline/raw/bt-000-003
capacity_state="$HOME/.local/state/bethere-capacity-reviewed-003"
python3 -B scripts/remote-test/bt_capacity.py review-reference "$reference"
python3 -B scripts/remote-test/bt_capacity.py --state "$capacity_state" init \
  --reviewed-reference "$reference" --first-number 4
python3 -B scripts/remote-test/bt_capacity.py --state "$capacity_state" next
```

后续 `freeze`、`launch`、`status`、`stop`、`collect` 继续传入同一个 `--state`。

### 长稳态单场 redo 容量对照

`replay-freeze` 复核来源场的完整回执、原判分、两份 JAR 摘要和逻辑到达指纹。冻结试次仍使用来源编号计算账号、原号及到达偏移。新编号用于独立回收，部署生成新的库卷、会话 ID、签名密钥和渠道账本。WSL 在发压前核对历史制品、基础镜像、生效设置与 redo 实际容量。`mysql-redo.json` 保存镜像默认值、实例实际值、持久性配置及评测隔离卷名。

```bash
replay_state="$HOME/.local/state/bethere-capacity-redo-020"
python3 -B scripts/remote-test/bt_capacity.py --state "$replay_state" replay-freeze \
  eval/bt-000-capacity-baseline/raw/bt-000-018 --archive-number 20 --redo-capacity-mib 256
python3 -B scripts/remote-test/bt_capacity.py --state "$replay_state" replay-launch
python3 -B scripts/remote-test/bt_capacity.py --state "$replay_state" replay-status
python3 -B scripts/remote-test/bt_capacity.py --state "$replay_state" replay-collect
```

同一归档号只对应一个 WSL 作业。回收验证抵达计划指纹及完整与精简评分，判分沿用来源场的冻结门槛。单场检查点无后续选场。

需停止当前异常场时，使用 `python3 -B scripts/remote-test/bt_capacity.py stop`。它按冻结身份核对属于本场的 WSL 任务进程，发送终止信号由任务清场并写退出码。待状态结束后使用 `collect` 保留原件。

使用新输出目录独立复算。`decision.json` 列出回执、证据缺项、当次评分和业务、计量、性能结论，完整评分在 `report.json`。

```bash
python3 -B scripts/remote-test/bt_capacity.py recount \
  eval/bt-000-capacity-baseline/raw/bt-000-001 --output tmp/bt-capacity-recount/bt-000-001
```

[负载、序列与评分离线回归](test_bt_capacity.py)、[付款拒绝复核](test_bt_capacity_review.py)和 [归档、幂等与判定离线回归](../remote-test/test_bt_capacity_archive.py)覆盖失败、无效和边界反例。[WSL 离线入口](../remote-test/verify-bt-facilities.sh)包括这些回归及现有基线矩阵回归。
