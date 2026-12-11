# BeThere 票务复测操作手册

生产评测使用当前检出的平台和 Mock 制品。每个试次重新创建专属 Compose 项目、账号、场次、两座 MySQL、Redis、RocketMQ 和驱动名册。批号标识实验，trial 是批内从 1 开始的执行序号，kind 区分正式、预跑、补跑、定向和接线冒烟。同组两侧复用逻辑身份、输入时刻和顺序。发布生成的数据库主键保存在当场回执中。

## 从检出到展开计划

在 thinkpad-server 仓库根目录执行。Python 3.11+ 的发生器与评分器使用标准库。指定 WSL runner 安装了 Java 21、Maven、Docker Compose、tmux、taskset、rsync，提供 32 个在线逻辑 CPU。根目录 `docs/` 为本机设计资料，干净检出可以直接使用下列入口。

```bash
python3 -B scripts/eval/bt_plan.py list --batch bt-003
python3 -B scripts/eval/bt_plan.py validate
mkdir -p tmp/bt-plan
python3 -B scripts/eval/bt_plan.py show --batch bt-003 --trial 4 --output tmp/bt-plan/trial.json
python3 -B scripts/eval/bt_plan.py expand --batch bt-003 --trial 4 --output tmp/bt-plan/arrivals.jsonl
scripts/remote-test/sync-voucherx.sh --preview
scripts/remote-test/sync-voucherx.sh --apply
```

预览时核对删除清单，待本机编辑稳定后同步。`expand` 排列独立到达，含阶段、偏移微秒、账号、原申请号、尝试号和目标标志；等待 202、查见待支付、收到付款结果后派生的动作随实际执行写入 `client/actions.jsonl`。输出文件使用新路径。同批配对的选择、参数及输入摘要可在 WSL 留存。

```bash
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/start-job.sh bt-validate python3 -B scripts/eval/bt_plan.py validate'
```

## 选批与选场

当前 40 场矩阵的预跑、正式和补跑均将新购票流折半。先展开券版原始时刻，依原序两笔取第一笔，末笔落单保留。bt-001、005、006 每对若含故障目标则优先保留目标，每秒仍有 5 个。保留原微秒、账号和请求号。验票、独立查询、旧单付款、定向用例与单笔冒烟保持原计划，按实际结果派生锁票查询和付款。

`trial.json` 的 `load.purchaseStride=2` 指定抽样步长，固定流 `purchasePerSecond` 为抽样后的正式速率，随机流该字段为空。固定流预热各 45 s，依次为 25、50/s，普通正式流为 87.5/s。随机流种子 131701、131702 正式购票分别为 19,511、18,978，预热和波谷分别为 3,375、3,000，正式验票均为 1,800。入口令牌限速独立配置。历史试次没有步长时回放全量，缺少 `score` 时按原锁票 1 s 门槛复算，付款至出票只统计。

| 批次 | 正式场数 | 输入与对照 | 定向 case |
| --- | ---: | --- | --- |
| bt-001 | 2 | 87.5 次新购票/s、10 次异场验票/s、120 s。每秒 5 个不同目标，收到首次 202 后各补 8 路重提。独立查库后汇合，消费者事务外等待至多 2.5 s。 | last-device、dual-accepted、issue-replay、checkin-race |
| bt-002 | 6 | 依次为 131701 健康（固定→AIMD）、131701 降级（AIMD→固定）、131702 健康（AIMD→固定），固定 210/s 对 AIMD 200 起步。180 s 随机段后接 60 s 波谷。降级窗为 55–111 s，限锁票交付 150/s。 | — |
| bt-003 | 6 | 两份冻结输入，种子依次 131701、131702。桶数顺序为 1/64/128、128/64/1。128 桶发布省略桶数，查主库核实。固定 500/s、容量 100、积压硬保护 500。 | — |
| bt-004 | 4 | 2 对交替顺序。前置点查对热路由/布隆。正式 120 s 只发新购票 500/s。排空、按号查询和库存复核在窗后进行。 | read-calibration |
| bt-005 | 2 | 27,751 张、128 桶。每场 600 个目标，真实 Lua 新预占后丢回执，只发一次，各自核对归属、到期和关单原桶返还。 | last-return |
| bt-006 | 4 | 2 对正常/跳过首次入队，故障目标 600 个，首检 5 s、每批 64、轮后 500 ms、再次检查 10 s。按独立 Broker 队列历史复算。 | notice-recovery、issue-recovery |
| bt-007 | 4 | 2 对，固定 87.5/s，固定入口 210/s，第 30–60 s 拦截专线的新预占命令。 | — |
| bt-008 | 4 | 固定流 1 对（启用→旁路），131702 冻结流 1 对（旁路→启用）。对应第 30、20 s 起拦截 30 s 锁票 SEND，补发每批 32、轮后 1 s。 | — |
| bt-009 | 4 | 2 对。6,000 个待支付原订单，首次付款 50/s × 120 s、128 在途。第 30–60 s 拦截新付款。旧单检查单独调度。 | payment-recovery、mock-outage |
| bt-010 | 4 | 2 对，60 s。新 POST 1,500/s、待支付/已出票本人 GET 各 75/s、异场有效验票 60/s。POST 与 GET 默认各 200/s、8 在查，对照只旁路这两项。 | — |

bt-002、bt-003 两侧均使用 5% OTel，并在首次查见待支付时付款一次。预热、正式段和波谷都在付款后停止查票。单笔接线冒烟在排空后查回一次并验票。其余批次默认关闭 OTel。随机时间表直接读取[六号流量冻结文件](../../eval/013-admission-rate/scenario-6/README.md)。三类依赖熔断仅改变所选 breaker 的 enabled 设置。Mock 整体失联夹具另建至少 100 笔已收未确认和 100 笔待关原单，保留 30 秒内新付款及共享查关预算证据。

常规驱动的锁票与出票派生查询共用 512 个客户端在途槽。每原号串行查询，间隔 250 ms。常规到达流和付款分别使用 256、128 个槽。驱动在启动时核对文件描述符上限，实际并发配置记录在 `client/run.json`。

用户付款的客户端预算为 5,000 ms，其他 HTTP 调用为 4,000 ms。新计划写入 `load.paymentHttpTimeoutMs`，`runtime.json`、`client/run.json` 和逐请求 `clientTimeoutMs` 共同核对实际配置。平台付款总预算默认 5 s，和客户端分别计时。客户端超时与收到 504 `PAYMENT_RESULT_UNKNOWN` 单列。定向故障场收到未知时通过原单持久记录核实支付关联。历史原件保持其冻结时限和原评分。

## 启动与状态

从 thinkpad-server 仓库根目录执行。以下示例各启动独立的 tmux 作业；同一 runner 同时持有一把源码锁。先回收上一作业，再启动下一项。可任选批次或场次。运行器每批构建一次，按排定顺序逐场部署。部署、证据采集或发生器异常会留下退出记录。每场的计量、业务和性能结论见独立报告。

bt-006 跳过锁票首投侧和 bt-001 的 `last-device`、`dual-accepted` 定向夹具使用历史购票申请表或 MySQL 待锁补投。复现这些场次需检出原版本。现行执行入口继续支持支付通知和出票恢复定向场。

```bash
# 单笔功能接线
JOB=$(ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-bt-experiment.sh --batch bt-007 --kind smoke --trial 1')
python3 -B scripts/remote-test/bt_archive.py status "$JOB"

# 下阶段健康预跑
JOB=$(ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-bt-experiment.sh --batch bt-002 --kind prerun --trial 1')

# 本批全部 6 场正式试次，或把 all 换成一个从1开始的 trial
JOB=$(ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-bt-experiment.sh --batch bt-002 --kind formal --trial all')

# 单独的定向夹具与补跑
JOB=$(ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-bt-experiment.sh --batch bt-006 --kind directed --case outbox-recovery --trial 1')
JOB=$(ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-bt-experiment.sh --batch bt-002 --kind rerun --trial 3')
```

单独启动的预跑、正式和补跑计划使用 `runProfile=fast-v1`。部署就绪检查通过后静置 30 秒。定向夹具和存量协调器沿用原计划，未标记版本的试次静置 60 秒。背景验票夹具从受理回包开始最多按原号观察 120 秒，给 Broker 普通重投留出时间，夹具齐全后才进入预热和正式发压。任务标识用启动命令的标准输出保存。SSH 断开时用 `ssh voucherx-runner 'tmux list-sessions'` 查看，重新连接同一个任务。状态命令读取 `task.log` 尾部和真实 `exit.status`。源码锁占用时新作业退出 75。WSL 停机后的恢复见[远程执行说明](../remote-test/README.md)。

### Broker 同步刷盘受理专项

[第 32 场 C1](../../eval/bt-002-admission-rate/bt-002-32.md)使用试验同步 Broker 受理和独立登记表，其后采用订单终态裁决。早期制品的三组订阅、消息属性、锁票恢复与平台字段以各自归档命令为准。

作业为本场生成独立 Broker 同步刷盘配置，回读实际值写入 `broker-config.json` 和 `runtime.json`。平台签名密钥存于本场私有状态和进程环境。`broker.jsonl` 记录锁票申请签名属性存在及 Broker 留存的 `WAIT` 值。驱动按原号带回受理凭证，HTTP 原件记录凭证收发标记。`metrics.mqAcceptance` 统计 Broker 确认、未发送、结果未知和成功或失败裁决。消费者可能先于生产端收到确认完成裁决，确认至裁决提交的时间差允许为负。逐号核对主库裁决、Broker 签名原件和客户回执，LOCK_FAILED 与 REQUEST_CLOSED 单独保留。

### 统一收款与支付事件专项

在 WSL 运行单场 bt-002 健康固定侧正式第 1 场。购票输入以种子 131701 的原 VX 冻结时间表为准，预热、正式、低谷各自每 4 笔取前 3 笔，保留各笔原时间、账号和原号，验票仍按原计划。平台前台池 48／96／32，锁票和出票分别为 32 线程、32 连接，验票 4，合计 244。MySQL 上限 312。

```bash
scripts/remote-test/run-bt-experiment.sh --batch bt-002 --trial 1 --kind formal \
  --platform-cpus 8 --consumer-profile split32 --foreground-pool-max 48 96 32 \
  --lock-order-resources 32 32 --issue-ticket-resources 32 32 \
  --purchase-load-percent 75 --fixed-admission-rate 150 \
  --platform-mysql-max-connections 312 --mock-pay-delay 100 120
```

部署用同一份冻结试次生成凭据，发压前核对账号名册，并在 `runtime.json` 留存账号数量和摘要。评分从实际文件交叉核实 `PAYMENT_CONFIRMED` 是否使用稳定 ID、版本化资金事实与同步刷盘属性，逐笔关联原支付、发件箱、Broker、消费或直接恢复、票或退款。发布状态按 Broker 确认后合批写回，`payment-drain.json` 记录最终发布、待出票、异步发送和状态写回积压。定向 `outbox-recovery` 分别注入首次漏投、Broker 确认未写回和已发布事件的出票消费受阻。

### 健康实验 B

原配对固定 180/s 在前，AIMD 从 180/s 起步、上限 200/s 在后。复现原配对时沿用当时冻结的准入参数，分别核对 Redis 实际起点与各阶段的速率。旧矩阵和容量试次沿用各自冻结的历史参数。健康 B 在种子 131701 下使用同一逻辑输入，预热前后各 45 秒为 90/s、135/s，正式三个窗口为 130/s × 30 秒、250/s × 90 秒、220/s × 60 秒，共 39,600 笔。低谷 70/s × 60 秒，全程在另一场次验票 10/s。锁票消费全程健康。

两场复用 [容量基线的硬件分配及 fast-v1](bethere-capacity-baseline.md#运行条件)，采用独立数据库、凭据和渠道账本。两场同源核对平台与渠道 JAR、Mock 镜像、Broker 取证类、实际 CPU 分配和基础镜像。Broker 在系列私有标签下构建一次，各场按其内容标识部署。每侧使用同一冻结的到达微秒、账号、购票原号、付款尝试及验票请求号。

```bash
state="$HOME/.local/state/bethere-experiment-b"
python3 -B scripts/remote-test/bt_capacity.py --state "$state" init --experiment-b --first-number 37
python3 -B scripts/remote-test/bt_capacity.py --state "$state" freeze
python3 -B scripts/remote-test/bt_capacity.py --state "$state" launch
python3 -B scripts/remote-test/bt_capacity.py --state "$state" wait --timeout 1800
python3 -B scripts/remote-test/bt_capacity.py --state "$state" collect
```

固定侧回收后执行 `next`。给出 AIMD 时沿用相同步骤执行该侧，原件发布到 [bt-002 限流归档](../../eval/bt-002-admission-rate/README.md)。回收校验文件摘要，独立重算完整和精简评分。计量有效的性能失败保留，账实安全失败停试。计量无效且已有发流起点时停止，待查明实发范围。证据确认发流起点尚未发布的启动失败按新编号保留并重试。

健康 B 有意让正式流量超出两侧放行预算。逐号核对入口拒绝是否来自令牌耗尽，硬保护与付款拒绝均须为零。沿用容量基线的计量、业务核账、入口和锁可见 P99、首次付款至出票 P99、首次验票及锁票排空门槛。正式报窗内锁票与出票、按首次实发归组的原号最终结果、速率轨迹及积压。此对照衡量增加上限后的策略表现。

历史单场 AIMD 初始 180/s、上限 240/s、乘性系数 0.70、加性步长 20/s。使用现行制品重放时显式使用冻结的历史参数。输入和评分边界复用原配对。实际发流后按该场计量、业务及性能裁定结束。初始化后沿用上面的 `freeze`、`launch`、`wait`、`collect`。

```bash
state="$HOME/.local/state/bethere-experiment-b-aimd-240"
python3 -B scripts/remote-test/bt_capacity.py --state "$state" init --experiment-b-aimd-240 --first-number 41
```

#### 健康随机长窗

按固定 131701、AIMD 131701、AIMD 131702、固定 131702 顺序使用四场独立新环境。四场使用同一套冻结制品和镜像，仅在平台准入模式和对应种子输入上切换。两侧共同使用 50 个令牌、250 ms 采样、积压恢复线 60、预警线 120、硬保护线 500、样本有效期 5 秒。初始与固定都为 180/s，AIMD 上限 200/s，乘性系数 0.80，加性步长 20/s。部署从制品回读其实际默认值并检查逐轮取证已经启动。

预热前后 45 秒分别为 120/s、160/s。正式 300 秒共有十个 30 秒周期，每个周期将六个 5 秒需求窗口独立洗牌。前两周期使用 100、120、140、160、180、200/s，中间四周期使用 120、150、160、200、210、240/s，末四周期使用 160、180、200、220、240、260/s。每个 5 秒窗口独立抽取对应数量的到达微秒，排序后保留同微秒的请求顺序。正式共 55,800 笔，低谷 60 秒为 80/s，全程在独立场次验票 4,500 笔。冻结计划和原件按种子对照。

```bash
state="$HOME/.local/state/bethere-experiment-b-long"
python3 -B scripts/remote-test/bt_capacity.py --state "$state" init --experiment-b-long --first-number 42
```

按上面的 `freeze`、`launch`、`wait`、`collect` 逐场执行。逐轮控制日志含执行时刻、连续取证序号、输入计数差、暂停状态、策略目标和 Redis 回执。调速 Lua 在同次操作返回已保存的余额和补充时刻。待核实回执、真实新轮及同轮重读分别可查。保留外部探针及所有旧档的评分口径。按健康 B 门槛判定，计量有效的普通性能失败继续下一场，实发后计量失效或账实安全问题暂停。

现行 AIMD 首次降速需要连续两个窗口发送确认量大于首次裁决量，且最新未结清预占超过 120。每次乘性降速获 Redis 确认后，下一次降速从该次的触发采样开始重新收集 `growth-samples` 个完整窗口。在 `admission_control` 内用 `growthBaselineTick` 找到上次已确认降速的触发采样，用 `growthWindowCount` 取 `windows` 末尾可供降速判断的窗口。基线为 0 表示尚未确认过乘性降速。`decreaseTargetTick` 随写入记录该目标的降速触发采样，其他调速写入记为 0。同轮重试沿用原目标和触发采样。只有回执确认轮次与速率均匹配时才记录 `appliedDecreaseTick`。该值用于核对下一次判断的基线，重试先确认时也可在同轮判断中生效。

沿用方案 A 核对现行 AIMD 正常放行中的升速。取 `policyInputPaused=false` 且 `windows` 末尾满 `resume-samples` 个完整窗口的控制轮，默认为两个。每窗均须满足 `pending <= 60` 与 `accepted <= completed`，且至少一窗 `rejected > 0`。目标速率在原生效速率上加 20/s，最高 200/s，以 Redis 回执确认实际生效。AIMD 和固定模式均逐窗核对预占和发送确认量来判断暂停恢复。

##### 第 50 场的历史升速规则

第 50 场运行的方案 B 对正常升速要求各完整窗口的 `pending <= 60`，至少一窗 `rejected > 0`，且两窗 `accepted` 合计不超过 `completed` 合计。暂停恢复按逐窗条件判断，乘性降速从上次触发采样后累计新窗口。按该场的冻结制品和逐轮 Redis 回执复核。[第 50 场报告](../../eval/bt-002-admission-rate/bt-002-50.md)

## 环境、故障与原件

每场运行器生成随机项目名和私有凭据文件。部署端口由[实验 Compose](../remote-test/bt-compose.yaml)和[作业入口](../remote-test/bt_job.py)定义。平台 JVM 默认使用 256/768 MiB、4 个处理器；平台/平台库/Redis/MQ 绑定 4–7，驱动 8–9，采集和代理 10–11，Mock 20–21、渠道库 22–23。bt-010 四个发流进程各用 8、12、14、16 中的一个核，每进程 64 在途，CPU 18 校准回包。平台共享 18 个消费线程，普通池 32–40、验票池 0–4、渠道池 2–64。每场在 `runtime.json` 的 `requestedApp` 记录消费线程数和普通池上限，并与实际启动值核对。旧归档缺少这两个键时按 18 和 40 复算。共用业务主题的读写各 8 条队列。采集使用实际容器进程和 JVM 掩码、JVM flags、平台和渠道实际绑定配置。渠道池请求上限写入 `runtime.json`，评分按回执核对，早期未记录该项的归档按 16 个连接复算。

| 原件 | 用途 |
| --- | --- |
| trial.json、runtime.json、deployment-phases.json | 运行类型、矩阵配置、制品摘要、CPU 拓扑及掩码、从部署结束计的静置时间 |
| client/plan.jsonl、actions.jsonl、http.jsonl、run.json、drain.json | 独立到达与派生动作、服务端响应头、超时、排队、未获知结果、预置/预热/发流/排空边界 |
| client/witness.jsonl、client/case.json 和相应定向名册 | 独立连接所见 Redis/主库事实、定向回执与异常原号 |
| platform.log、services.log、proxy.jsonl、wire-window.json | 每个 HTTP 动作的服务器收件、事务完成、本地拒绝、锁票和支付事件首投与重试、代理实际起止和逐号线端命中 |
| app-samples.jsonl、host.jsonl、clock.jsonl、queue-progress.jsonl、bucket-waits.jsonl | 250 ms 应用/时钟，1 s 资源、分组队列和渠道池计量，250 ms 平台 InnoDB 行锁等待（旧原件只含每秒库存桶样本） |
| broker.tsv、broker.jsonl、broker-queues.json | 逐队列从零读到冻结末位点，保存业务键、标签、首投/补投和 Broker 存入时间 |
| broker-config.json | 单 Broker 回读的实际刷盘类型 |
| mysql-redo.json | 新性能试次隔离平台库的镜像默认值、256 MiB 请求后的实际 redo 容量和提交持久性设置 |
| snapshot/、final-queues.json、payment-drain.json、otel/ | 两个独立库的只读一致性快照（含订单裁决与异常恢复状态）、时钟误差上下界、两端实效预算、队列收尾与诊断采样 |
| execution-errors.json、driver.exit、exit.status、sha256.json | 设施异常、真实退出状态和回收文件摘要 |

代理逐帧检查 RocketMQ 标签和来源，付款和回调查原支付号，Redis 新预占使用独立连接。bt-010 在故障窗断开应用通向整库的连接。故障窗和解除时刻由代理记录。bt-005 的丢回执点位于真实 Lua 扣额后。当场的数据库写入和清场作用于运行器新建的专属资源，凭据只存于 WSL 的私有 state 目录。bt-001 的双号跨桶夹具显式结清第一笔仍待锁的 Redis 占用，使同账号第二个号也取得真实 202，随后同步两个锁票事务检验 MySQL 账号唯一约束。

## 回收、复算与判定

```bash
# 冒烟回收到 tmp/bt-receipts/$JOB，无需编号
python3 -B scripts/remote-test/bt_archive.py collect "$JOB"

# 首次有实际实验结果时，分配本批尚未使用的数字子批次。例如 bt-002-1
python3 -B scripts/remote-test/bt_archive.py collect "$JOB" --sub-batch 1

# 整批校验原件 SHA-256 后，在新目录重建各场报告和 comparison.json
python3 -B scripts/remote-test/bt_archive.py rebuild eval/bt-002-admission-rate/raw/bt-002-1 --output tmp/bt-002-recount

# 单场或人工选择的匹配组
RAW=eval/bt-002-admission-rate/raw/bt-002-1/bt-002-formal-01
python3 -B scripts/eval/bt_score.py round "$RAW" --output tmp/bt-002-r01.json
python3 -B scripts/eval/bt_score.py compare tmp/bt-002-recount/[0-9]*.json --output tmp/bt-002-pairs.json
```

回收完成时检查远端真实退出记录与逐场摘要。带数字的回收会创建或补充该编号的目录索引。无效与失败轮照常回收，补跑使用新作业及子批次，原件和历史报告均保留。配对汇总以批、区组、输入和执行类型匹配；选择补跑后重新调用 compare，保留原对照或缺场说明。bt-002、bt-003 的采样可以直接交给[OTel 离线分析入口](../../eval/otel-analysis/README.md)。

报告分别列计量有效性、双向账实与逐桶余额、性能项目。计量核对冻结输入及实发、服务端收件、调度 P99 ≤20 ms 和时钟跳变 ≤10 ms。分位数取排序后第 ceil(0.99 × N) 项；空组、跨窗提交、未知或未排空原号均保留。健康轮入口 P99 ≤150 ms、查见锁票 P99 ≤5 s、停发至锁票排空 ≤10 s，按时足额实收逐单出票。bt-004 的窗内没有主动查询；bt-010 待支付、已出票两组分别以各自全部实发 GET 计算正确率，成功查回的 P99 单列。性能判定需对应实测输入和正式回执。

### 首次验票

bt-002 健康场和 bt-003 的预跑、正式及补跑在 `trial.json` 中冻结 `score.firstCheckInP99Ms=500`。正式段首次验票从客户端实际发出 POST 计至收到响应，P99 ≤500 ms 达标。成功率仍须 ≥99%，逐笔匹配原验票号、票号与已提交回执。购票入口 P99 仍为 150 ms。旧试次缺少该字段时按原门槛 150 ms 复算。

### 付款实发至出票提交

健康 bt-002 与 bt-003 将 `score.visibleLockP99Ms=5000` 和 `score.firstPaymentToIssueP99Ms=10000` 写入试次。按正式段首次购票所属原号计分，锁票成功与失败分组，首次付款实发至出票提交 P99 单独判定。等于门槛视为达标。渠道实收至出票仅用于诊断。无样本时该项留空，漏票仍逐单判业务失败。

bt-002、bt-003 的新计划在 `trial.json` 记录 `load.pollAfterPayment=false`。收到 202 后仍每次间隔 250 ms 查锁票。所有派生付款请求结束后，驱动从本场最后一次付款实发与渠道最后实收的较晚时刻起观察 30 秒（原计划 60 秒），到期重读渠道账本，迟到实收延长观察。`client/drain.json` 记录实发、最后实收、截止和实际观察时刻。最终逐笔结果取自平台和渠道快照及出票提交事件。

`metrics.paymentFulfillment` 按原购票所属预热、正式、波谷分别统计。每组列出下列时间分布及其样本数。

| 报告字段 | 起止与样本 |
| --- | --- |
| `firstPaymentToIssueMs`（主指标） | 首次付款 POST 实发至出票事务提交确认，即同一原单的 `issueCommitNs − firstPaymentSentNs`。 |
| `paidToIssueMs` | Mock 渠道实收至同一次出票提交，即 `issueCommitNs − paidNs`。 |
| `paymentHttpMs` | 单次付款 POST 实发至客户端收到 HTTP 回复。超时和无回包另计入 `paymentNoResponse`。 |

前两项在时钟校验通过后，对有实收、唯一票及提交证据的原单计算 P50/P99。每阶段同时列出付款实发原单数、渠道实收数、付款后无票原号及其中已实收的原号。缺提交证据及观察超窗分别列出。旧原件缺少轮询开关时沿用客户端查票验收，也可从已有证据补算新耗时。启用和关闭查票轮询的试次分别配对。

## 整套编排与恢复

[整套协调器](../remote-test/bt_campaign.py)在 thinkpad-server 持久保存每次启动、失败、补跑和回收的检查点。40 场正式试次按上表顺序展开。每批先安排一次健康预跑，bt-008 以熔断启用配置分别预跑固定曲线（trial 1）与随机曲线（trial 4），共 11 场预跑。另有 10 场模块定向用例，整套共 61 场。三种类型分别编号。每个 WSL 任务只负责一场。只读查看计划和状态可随时执行。

```bash
STATE="$HOME/.local/state/bethere-campaign/bt-40"
python3 -B scripts/remote-test/bt_campaign.py plan
python3 -B scripts/remote-test/bt_campaign.py status --state "$STATE"
# 先预览并同步已提交的源码。验收作业成功后写入本次通过的修订和具体验证依据。
python3 -B scripts/remote-test/bt_campaign.py ready --state "$STATE" --reason '在此填写通过验收的 WSL 任务名'
python3 -u -B scripts/remote-test/bt_campaign.py launch --state "$STATE" --not-before '2026-12-09T07:05:00+08:00'
```

已有全量购票试次的检查点不能混入折半试次，新负载需使用独立状态目录。矩阵转换仅适用于归档输入一致的前缀。旧 80 场协调器已暂停并回收当前失败场时，可对原状态目录执行 `python3 -B scripts/remote-test/bt_campaign.py replan --state "$STATE"`。它保存原检查点 `campaign-80.json`，按归档中的 `selection.json` 核对并继承已完成的前缀，保留阻塞场及其归档。随后用新版本执行 `ready`，诊断完成后再执行 `retry`。直接读取旧原件时按原矩阵配对。按转换后的检查点汇总时，已核对相符的原件计入 40 场计划。

每次新实验使用自己的状态目录，重连、重启协调器和离线汇总时传入原目录。启动后可从另一个终端执行 `status`。本机先持久化本次尝试的唯一标识，远端以相同标识查找已有 tmux 作业。首次任务持有源码锁、建立批次选择与启动回执后，本机生成 `first-start.json`。同一时刻只有一个协调器可启动作业。

每场退出即回收。WSL 在任务结束后对实际文件计算 SHA-256，thinkpad 通过 SSH 标准输出获取清单，将文件复制至同盘临时目录，逐一验证字节后发布编号归档。回执 `archive-receipt.json` 含源任务、实际退出码及各文件摘要。重连可以凭原作业名重复执行回收。准备失败、计量无效或业务错误时，协调器保留已收原件和失败原因，暂停该批。有效试次的性能未达到门槛时继续执行。诊断修复后使用以下入口。改变配对制品时，更新验收标志并从本对的第一侧或三档组的第一档重新执行。

```bash
python3 -B scripts/remote-test/bt_campaign.py status --state "$STATE"
# 若修复涉及源码，提交、同步、验证并再次执行 ready
python3 -B scripts/remote-test/bt_campaign.py retry --state "$STATE" --reason '填写这次故障的证据和修复'
python3 -u -B scripts/remote-test/bt_campaign.py launch --state "$STATE"
```

## Windows 唤醒、收尾与本地统计

[电源操作](../remote-test/bt_windows.py)在 Windows 注册有名称的一次性任务，使用 [SYSTEM 保活脚本](../remote-test/bt_windows_guard.ps1)持有可释放的系统电源请求，防止无人值守唤醒后的自动待机。Windows 命令通过 SSH 标准输入传脚本，JSON 回执在 thinkpad 写文件。以下示例的日期对应本次调度。独立 [启动脚本](../remote-test/launch-bt-campaign.sh)供 thinkpad 的一次性定时器调用，取得 Windows 保活回执，核实测试用发行版身份，隔离已登记的非测试发行版，然后启动上节协调器。

```bash
WAKE='2026-12-09T07:00+08:00'
START='2026-12-09T07:05:00+08:00'
python3 -B scripts/remote-test/bt_windows.py status --wake-at "$WAKE"
scripts/remote-test/launch-bt-campaign.sh "$STATE" "$WAKE" "$START"
```

全部场次的原始数据回到 thinkpad 后会生成 `all-collected.json`。监控会话核对三类完成数量与每次回收状态，随后解除实验电源请求并休眠 Windows。统计完全使用本地原件。以下命令分别产生 Windows 休眠任务回执、逐场统计 JSON 与 Markdown 表格。统计保留无效、失败和补跑的原记录，列出分母、样本数、分位数和已完成配对的数值差。

```bash
test -s "$STATE/all-collected.json" && python3 -B scripts/remote-test/bt_windows.py hibernate-after --wake-at "$WAKE" > "$STATE/hibernate-after.json"
python3 -B scripts/remote-test/bt_windows.py wait-hibernate --wake-at "$WAKE" --receipt "$STATE/hibernate-after.json" > "$STATE/hibernate-offline.json" &&
python3 -B scripts/eval/bt_statistics.py --campaign "$STATE/campaign.json" --json "${STATE}-stats/statistics.json" --markdown "${STATE}-stats/statistics.md"
```

## 设施自检

在 WSL 的源码副本启动以下验收作业。它检查十批的冻结输入、评分正反例、跨任务恢复、代理协议、OTel 归档和 Java 默认路径。真实接线冒烟用上文单场入口单独启动。吞吐、送达能力和各项性能门槛使用预跑及正式试次的原始数据。

```bash
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/start-job.sh bt-facility-verification scripts/remote-test/verify-bt-facilities.sh'
```

## 2026-12-09 设施验收记录

WSL 全套作业 `bt-facility-verification-20261208T215002Z-T0QsfJ` 退出 0，平台 50 个单元、107 个集成测试，Mock 4 个单元、4 个集成测试全部通过。最终离线作业 `bt-facility-offline-20261208T215736Z-PJrbXd` 退出 0，30 个矩阵、发生器、评分和统计用例，12 个原票务脚本用例，19 个远程运行设施用例及 7 个 OTel 用例通过。验收作业的日志、退出码与展开计划保存在本机 `tmp/bt-validation/<任务名>/`。以下真实接线均在独立资源上执行，本机原件位于 `tmp/bt-receipts/<任务名>/`，各场可重复离线复算。

| 批次 | 本次验收与证据 | 下一阶段实测 |
| --- | --- | --- |
| bt-001 | `bt-experiment-20261208T214113Z-35swM1` 一笔真实 202 加八次同号重提。`bt-experiment-20261208T213500Z-MqEFXw` 跨桶双号竞争。`bt-experiment-20261208T214620Z-oc3pPD` 同票验票并发、截止后查回原回执。 | 两场各 600 个目标及其余定向样本 |
| bt-002 | 全部 6 场从原冻结流展开，按种子核对两臂、限速窗和顺序。OTel 采集与 bt-003 共用真实接线。 | 150/s 交付窗的实际执行时刻、跨窗结果、延迟 |
| bt-003 | 两组三档顺序均通过离线校验。`bt-experiment-20261208T214441Z-m4q1OF` 独立主库实见 1 桶，单笔出票，5% 采样导入 49 个 span。 | 三档桶数的锁事务、锁等待与吞吐差异 |
| bt-004 | `bt-experiment-20261208T214805Z-Kw79nJ` 独立校准冷场次、已知原号和同账号换号的实际 SQL 原因。 | 500 新 POST/s 完整送达及两侧点查数 |
| bt-005 | `bt-experiment-20261208T214248Z-U0QG4z` 一笔真实 Redis 预占丢回执，独立查见平台未受理并验证原号自然恢复，零付款。 | 600 个目标逐号恢复，以及最后一张票的默认关单、返还和再购 |
| bt-006 | `bt-experiment-20261208T213916Z-NBLngL` 支付通知首次漏投，`bt-experiment-20261208T215811Z-X9gtWM` 收款后出票首次漏投。两场均采到自然补投、真实 Broker 记录和唯一票。 | 正常首投与 600 个锁票漏首投目标的配对 |
| bt-007 | 真实单笔购票经 Redis 预占专线，完成付款、出票和首次验票。协议夹具验证拦截一条预占后，同连接后续 PING 仍获得正确回复。 | 故障窗实际调用、半开探测和恢复 |
| bt-008 | 固定和随机两条曲线各一对。回环 TCP 夹具逐帧验证丢弃锁票 SEND 时出票 SEND 仍到达。 | 首投和补投的线端命中、Broker 存入与恢复 |
| bt-009 | 冻结输入核对 6,000 原订单的正式首次付款和独立旧单检查。离线反例覆盖错误尝试号、误判观察截止及自然关单。 | 真实 6,000 笔预置、两类渠道故障、查关共享预算 |
| bt-010 | 按原号验证两类 GET 分母、成功子集 P99、验票及恢复核账。离线校准夹具检查各 CPU 进程及四路收件。 | 四路同时送达、整库失联期间的实际许可与查回分位数 |

两条早期冒烟保存在 `bt-facility-dual-20261208T213022Z-dXPZqS` 和 `bt-facility-notice-20261208T213238Z-56KCJC`。第一条在准入状态尚未恢复时收到 BUSY，第二条遇到时钟跳变且主动查单先于通知补投。后续修订增加独立准入就绪见证、WSL 校时保护和针对原支付号的隔离，成功复验各用新任务目录。早期 Redis 健康冒烟 `bt-experiment-20261208T212753Z-gS232z` 有完整双库账实，其旧版运行回执缺少进程级 OTel 设置，最新评分标为计量缺证。

最终干净检出 `cc22dc4` 上，对同一协调标识连续调用两次 ensure，WSL 仅建立 `btm-03dad2f1f50a-000-a1-20261208T220103Z-DDtUDQ`。该单笔健康冒烟的计量和业务均通过。连续两次回收核对相同的 50 个文件，归档目录唯一。

bt-007、bt-008 额外安排五次旧单付款和五次旧单 GET，两侧使用同一到达计划。bt-010 将每进程 64 槽分为新 POST 52 槽，两类 GET 和验票各 4 槽。四路各自轮转 CPU，校准、正式两臂使用同一分配。以上为在公共参数预算内选取的调度方式。


## 消费资源专项

在 WSL 源码目录运行 `scripts/remote-test/run-bt-experiment.sh --batch bt-002 --trial 1 --kind formal --consumer-profile isolated`。同一入口支持 shared18、shared32、isolated、isolated32 四档。isolated 的普通池最小空闲 12、上限 48，三个消费专池仍为 16/8/8。实验代理的付款、查单及回调 HTTP 共用 96 个转发线程，默认值可用 BT_PROXY_FORWARD_WORKERS 覆盖。实际配置随 proxy.ready 和 runtime.json 回收。每次使用新任务目录，按当次授权选择档位和场数。各场按 CPU 掩码部署，按冻结版本静置后准备夹具，按同一种子与原定时窗发流，独立回收。本命令仅选实验二固定健康侧一场。

报告的 `consumerGroups` 按消费组记录八队列的客户端缓存峰值、平均在用线程、满占比例及停发后首次观察到最终主题水位和队列排空的时间。该时间包含采样间隔。带标签订阅的位点在整个物理主题内推进；组内缓存只含交付给该组的消息。`firstBrokerToCallbackMs` 按正式窗开始回调的首投消息分标签计量。各池平均借连接耗时取窗口首末获取耗时增量除以次数增量，另列等待人数及活动峰值、超时增量。内存渠道每秒从私有控制面采样进程启动号、账目量、回调在途和 JVM 堆用量。容器内存与 CPU 见 `host.jsonl`。旧场继续核验 `mock-pool.jsonl` 与渠道 MySQL 连接数。行锁明细记录会话、事务、请求锁、阻塞锁的模式、可得的池名和 SQL 摘要；累计等待边观测次数可重复采到同一等待。业务和性能打分沿用原场。[采集与评分口径](bt_consumer_resources.py)

isolated32 仅用于固定健康侧正式第 1 场。三个标签的回调线程和消费专池上限同为 32/16/16，普通池 64、验票池 4，平台共 132 个连接。该档发生器购票 512、付款 256、派生查询 512、验票 256。冻结到达文件、各池最小空闲和代理转发线程沿用前场。实际发生器上限见 client/run.json 的 driverLimits。

健康吞吐场（bt-002、bt-003 的无故障试次）使用双向回环直连。平台付款、查单等请求发往 Mock 的 28090；Mock 在运行器 host 网络里将通知投给平台 28089。两端都只绑定回环，渠道库仍独立。故障场的 HTTP 代理继续使用 28091/28092 和 96 个转发线程。健康场代理只处理其余协议，支付监听列表为空。新回执记录 paymentTransport、两端地址、监听列表及容器网络；历史场仍按原接线解读。

bt-002 固定健康侧正式第 1 场可加 `--platform-cpus 8`，让平台 JVM、平台 MySQL、Redis、Broker 和 NameServer 共用逻辑 CPU 4–7、12–15，平台 JVM 的 ActiveProcessorCount 同步为 8。默认值 4 沿用 4–7。其他服务保持各自掩码。用 `--build-timestamp <基准提交的 Unix 时间戳>` 可在应用源码与依赖相同时复现基准 JAR，按两场 runtime.json 中的 SHA-256 核对。
