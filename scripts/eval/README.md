# BeThere 与 VoucherX 评测

## BeThere 购票驱动与账实核对

[票务驱动](bethere_driver.py)从冻结的 UUIDv4 发起购票，使用同一个原号查订单、按原尝试号付款，也可继续验票并查原回执。每个客户端原号最多一笔 GET 在途，两次查询相隔至少 250 ms，用户付款 HTTP 时限为 5 s，其他 API 保持 4 s。客户端限时及实际收到的 504 分别记录。测试账号和主办方凭据从环境变量读取。为同场的不同观众分别绑定账号和凭据。

付款 503 按执行器繁忙、准备借连接失败和渠道开路拒绝分类。旧归档继续按当时的回执口径复算。[票务基线判定](bethere-capacity-baseline.md)

快照与冒烟沿用环境中的 `COMPOSE_FILE`，快照也接受显式的 `--compose-file`。在 WSL 用一笔新购票检查服务接线时，先设置 `BETHERE_AUDIENCE_TOKEN` 和 `BETHERE_ORGANIZER_TOKEN`。输出目录须尚未存在。若已有跨批保存的原单，可向 smoke 传入 `--fixture fixture.json`，内容为含 `sessionId`、`requestId` 以及可选 `orderId`、`attemptId`、`checkInNo` 的对象。首次提交、付款及验票前即保存计划，HTTP 实发、状态、时间和原始正文写入 `http.jsonl`。

```bash
python3 scripts/eval/bethere_driver.py smoke --base-url http://127.0.0.1:18089 --output results/client
# 从部署的私有 BETHERE_MOCK_ENV_FILE 载入同一控制面凭据。
source "$HOME/voucherx-runner/state/bethere/mock.env"
export BETHERE_MOCK_OBSERVATION_TOKEN="${BETHERE_MOCK_OBSERVATIONTOKEN:?}"
export BETHERE_MOCK_OBSERVATION_URL="${BETHERE_MOCK_OBSERVATION_URL:-http://127.0.0.1:18090}"
python3 scripts/eval/bethere_ledger.py snapshot --compose-env "$HOME/voucherx-runner/state/bethere/.env" --output results/ledger
python3 scripts/eval/bethere_ledger.py verify results/ledger --client results/client > results/verification.json
```

[账实复算](bethere_ledger.py)从专用票务验收库和独立 Mock 账本分别取只读一致性快照，用于本轮独占的两份账本。停发并排空后采集，覆盖包括停发后到账的全部渠道实收、所有电子票和平台退款。平台按原申请核对账号、场次、原订单和来源桶，对每场和每桶分别核对库存。每条验票回执按原票校验主办方及入场时间，要求不早于出票，且落在含开始、不含截止的场次入场窗口。渠道分别读取应付额、独立的实收列 `received_cents` 和实退列 `refunded_cents`。复算逐笔比对平台应收、已确认实收及已确认退款，核对两端唯一成功的付款尝试 (P,A)。回调确认时，原通知须对应这笔成功尝试。复算按原交易核对到账截止、出票或预期全额退款。输出逐号异常和两端笔数、金额，异常返回非零。健康轮禁止退款替代出票，故障轮按事前指定的原订单逐项传 `--expected-refund ORDER_ID`。

复算按原号列出计划、客户端实发、已观测到的服务端入口、首次预占到达、MySQL 受理/锁票、渠道实收、平台确认、出票和客户端首见票。HTTP 无回执时，服务端是否到达留待服务端记录核实。平台 MySQL 与独立 Mock 分别冻结本地证据。跨进程耗时只在提供 `--clock-tolerance-ms` 且两端相对采集机的时钟偏差上下界均在容限内时计算。采集应与客户端位于同一 WSL 主机。新试次 `split32` 的前台连接上限默认 24/96/32，MQ 并发沿用该对照档的 32/16/16，历史评分沿用原件中的实际预算。[预算覆盖示例](../remote-test/README.md#票务性能实验设施)

按 `confirmation_source` 区分同步确认 DIRECT、回调 NOTICE 和回查 RECONCILE。DIRECT 不绑定确认通知号，仍逐笔核对两端成功尝试、实收和出票。定向通知与出票补投夹具关闭同步确认和快速应答，保留通知入库证据。NOTICE 取原通知入库到平台确认的时差，RECONCILE 在两端时钟通过后计算渠道实收到主动核实确认的时差。可用 `--recovery-events events.json` 提供驱动同机实际解除故障的申请号到 Unix 纳秒映射，按该原号首次查见终态计量恢复。渠道记录实际 HTTP 收悉、次数、下一次到期及收悉时刻。单次 HTTP 往返耗时取自渠道日志或追踪。续办既有原单时，仅有本次重放时刻，原首次提交到锁票的时长留空。若续办时首次观察已经有票，同样保留首见边界未知。主库的时间取自事务内写入的字段，提交后可见，不能精确标出物理 COMMIT 返回时刻。用 verify 的 `--window START_EPOCH_S END_EPOCH_S` 可按同一半开窗口分别统计实际扣桶建单与出票数及速率。snapshot 加 `--platform-pid PID` 可在启动平台的 WSL 主机记录独立 JVM 的实际 CPU 掩码。同时传入 `--platform-log PATH` 可从平台和独立 Mock 的启动日志采集各自的生效配置。部署快照保留平台 Flyway 版本、Mock 启动身份、代码版本、Git 状态、容器资源预算和实际 CPU 掩码。新档的渠道原件由本场 Mock 在销毁前导出，控制面 token 由独立试次生成。旧渠道 MySQL 部署可指定 `snapshot --channel-service channel-mysql`，历史归档继续按原判据离线复评。Mock 的逐次注入命中写入 `channel-faults.jsonl`，包含实际时刻、原号与故障位置。正式轮可传 `--fault-since` 和带时区的本轮开始时刻来过滤早期事件。冻结的故障清单随相应任务归档。

冻结计划用 `plan --seed 23 --count 2 --spacing-ms 250 --token-env AUDIENCE_1 --token-env AUDIENCE_2 --action pay --output plan.json`，执行用 `run --base-url URL --session ID --plan plan.json --workers 2 --output OUTPUT`。同号重提交可加 `--copies 2`，每个原号生成两行同时刻的独立 POST 计划。两个命令均通过 `python3 scripts/eval/bethere_driver.py` 调用。动作 submit 仅提交，lock 轮询至锁票，pay 继续付款与查票，checkin 再核实入场回执。配对使用相同的计划和种子，每场使用独立部署及场次。[单笔与离线回归](test_bethere.py)核对冻结输入、资金反例、票额、健康／故障退款规则和回收目录。

每个计划行有独立的 `submissionNo`。驱动在 `http.jsonl` 记录该行每次购票 POST 的计划时刻、实际起止、状态与响应，冒烟重试会递增 `postAttempt`。
`submissions.json` 保留每行的最终提交结果，包括本地出错而未发出的行。首次取得原号的成功提交后，驱动为该原号启动一个后续任务，串行查询并按计划最多发起一次付款。若同原号行设置了不同行为，使用第一条要求走到最远阶段的行所指定的付款和验票原号。
`outcomes.json` 记录每个原号的最终结果。复算分别汇总计划 POST 数、实际发出的 POST 数（含重试）、原号数和实发原号数，锁票、出票及首见耗时每原号只计一次。

## VoucherX 历史评测

`run.py` 启动独立的 MySQL、Redis 和 RocketMQ，运行打包后的 VoucherX，按预生成时刻回放请求。各轮使用相同逻辑账号、请求顺序和新建活动，重新准备预发券并清空隔离库内上一轮数据。结束时清理本次创建的容器、网络和临时卷。每轮保存请求计划、原始回执、应用日志、采样、计量快照、数据库计数及独立主库末态。

## 通用稳态压测

在 TOML 中声明 `[measurement]` 后，统一入口按预热和稳态窗口执行容量试次。负载、夹具、应用参数、CPU 分组、探针、CPU 目标和批次顺序均由配置指定。计量有效性、业务门槛及 CPU 目标分别输出。同一批次冻结软件制品，各试次独立准备环境和记录结果。

现有评分器按当轮有效配置执行，支持 `thresholds.relative_tolerance` 和 `scenario.recovery_pending_limit`。按新版手册判读时，应核对实际生效的数值，并用主库末态与逐笔确认记录复核各波谷的遗留申请和新增待发走势。计量回执和复核结论分列。[容量压测指标手册](../../eval/metrics.md)

| 文档或入口 | 用途 |
| --- | --- |
| [使用说明](usage.md) | 环境准备、参数与默认值（含原号过滤器重建）、配置预览、重复与交错顺序、CPU 均值与采样峰值、结果判读和回收 |
| [统一入口](run.py) | 解析 TOML 与命令行、预览计划、执行压测；主库快照按号输出原始到达、受理和完成时间，供 [A2 原号复核](../../eval/017-idempotency/README.md#a2-无人重试时按原号发券) 使用 |
| [WSL 容量任务](../remote-test/run-capacity.sh) | 一次构建、tmux、源码锁及校时策略 |
| [006 CPU 区间探索](../../eval/006-cpu-operating-range/README.md) | 50%–70% CPU 目标、本轮配置与结果入口 |
| [007 场景基线](../../eval/007-scenario-baselines/README.md) | 五类场景目录、175 既有基线与四个待探索候选 |
| [009-1 目标窗提交诊断](../../eval/009-commit-latency/009-1.md) | 逐对配对 JDBC 与 MySQL 提交，证据充足即止，最多三对 |
| [009-2 组提交探针](../../eval/009-commit-latency/chain_mysql.py) | 通过 `observation.group_commit_chain` 采集组提交等待、持锁会话与线程号，配置见[使用说明](usage.md) |
| [009-3 redo 水位采集](../../eval/009-commit-latency/redo_lsn.py) | 通过 `observation.redo_lsn` 在已配置的组提交窗口跟踪 checkpoint、当前 LSN 和活跃文件边界 |
| [六号场景计划生成](freeze_scenario_six.py) · [冻结回放](arrival_replay.py) | [013-17 配置](../../eval/013-admission-rate/013-17.toml)使用三份已冻结逐笔计划。[输入索引](../../eval/013-admission-rate/scenario-6/README.md)列出离线复建与预览命令 |
| [发券减速与恢复](grant_pacing.py) | [013-4 配对配置](../../eval/013-admission-rate/013-4.toml)按阶段对发券消费统一限速，记录实际边界和实发券量，附[离线回归](test_grant_pacing.py) |
| [容量指标手册](../../eval/metrics.md) | 计量有效性、业务验收和资源指标口径 |
| [012-1 普通连接池上限配对](../../eval/012-claim-entry-latency/012-1.md) | 生成 32/40 两档输入，发流前核实两池配置和逐桶库存，逐场核验并记录有效配对 |
| [011-2 抢券入口诊断](../../eval/011-ordinary-pool/011-2-plan.md) | `claim_entry_details` 记录采样抢券的线程、借连接和提交边界，一对 40 档试次后逐笔复核 |
| [012-2 抢券入口根因诊断](../../eval/012-claim-entry-latency/012-2.md) | 三峰窗口、独立 MySQL 采集进程、同会话 INSERT 和内核唤醒链的离线复核 |
| [012-3 等待原因诊断](../../eval/012-claim-entry-latency/012-3.md) | `wait_causes` 配合独立采集器，在两轮探针记录 JFR 和 MySQL 提交组，每轮与同一参照比较 |
| [015 中断恢复](../../eval/015-claim-recovery/README.md) | 复用六号随机负载，按健康历史门槛放行三次独立 JVM 中断 |
| [016 核销容量](../../eval/016-redemption-capacity/README.md) | [四档完成吞吐与资源判读](redemption_capacity.py)、[离线回归](test_redemption_capacity.py)和独立发生器冒烟 |

[013-1 固定速率标定](../../eval/013-admission-rate/README.md)使用 `fixed_rate_steps` 逐档收齐有效轮，在显式标记的 180 秒长峰计算六窗积压和净增量，档内失败时停止升档。配置预览、回执字段和归档复算见该实验目录。离线回归用例见[固定速率评分与停档测试](test_fixed_rate.py)。

下面保留原有 SPEC 06 场景和不含 `[measurement]` 的容量配置说明。新稳态实验的完整操作以[使用说明](usage.md)为准。

新容量场景使用 `[[rounds]]` 的名称作为 ID，可通过 `--list-scenarios` 查看、可重复的 `--scenario ID` 选择组合，或用 `--all-scenarios` 选择全部。选择保留 `batch.repeat`、静置和无效处理预算。`[[rounds.stages]]` 声明稳态、峰值及恢复阶段，按阶段与活动记录结果；候选未冻结或恢复参考未确定时，不标记正式基线达标。007 当前默认仅选择四个新候选、每场景一次探索，正式五轮确认尚未执行。

## 运行

在 VoucherX 的 WSL runner 上，从[远程容量任务入口](../remote-test/README.md)启动。该入口会在实际评测期间暂停 WSL 内的时间同步，结束后恢复服务。

需要 Linux、Docker、Java 21、Python 3.11+ 和 Maven。评测在本机回环地址使用临时端口。Docker 需要能取得 `mysql:8.0`、`redis:7.4-alpine` 和 `apache/rocketmq:5.3.4`。应用与负载发生器共用本机资源，输出目录应为一个尚未存在的路径。

```bash
mvn -B -DskipTests package
python3 scripts/eval/run.py --out eval/002-stability/raw/trial --repeat 1 --suite admission --suite audit
```

正式比较默认三对轮次，按 AB、BA、AB 交替。省略 `--suite` 时运行固定／AIMD、核账开关、共享／专用核销池、单桶／多桶和重启。如果同时提供 Agent，加入 OTel 开关对照及带追踪的重启。两类基线总在比较前运行，阈值随即写入 `thresholds.json`。

```bash
python3 scripts/eval/run.py --out eval/003-comparison/raw/compare \
  --agent /absolute/path/to/opentelemetry-javaagent-2.28.1.jar
```

Agent 组使用本地日志导出、`always_on` 采样，日志输出量计入本次 CPU 开销。业务日志格式在各组相同。应用本身通过 `-javaagent` 加载代理，未设置该选项时可以使用同一 JAR。生产启用时另行设置 OTLP 导出端与采样率。[OpenTelemetry Java Agent](https://opentelemetry.io/docs/zero-code/java/agent/)

## 场景与证据

| 场景 | 运行条件和原始证据 |
| --- | --- |
| 固定／AIMD | 平稳、突发、库存桶锁减慢发券、解锁恢复。锁同步点从 MySQL 连接读回，限流速率、轮次与积压记录于 `admission.json`。 |
| 核账开关 | 同一混合流量，比较 `database-counters.json` 查询次数、读行和等待时长，以及 `meters.json` 完整核账耗时。差异试验在完整核对后注入并撤回一张库存差和一笔成功缺券，报告定位号与发现时间。 |
| 共享／专用池 | 两组总连接预算均为 12，分别配置一个 12 连接池与 8 + 4 两池。对齐 SQL、行锁、借连接和驱动限时，报告两组核销延迟和发券吞吐。 |
| 单桶／多桶 | 固定请求流量和发行量，变更抢券活动的分桶数。两场活动分别保留原号和回执，可据此计算各活动拒绝率。 |
| 重启 | 应用首先关闭发券投递配置，确认固定的一批申请均为 `PENDING` 且无真实发送，再结束进程。恢复投递配置启动新进程，记录原批次首次及全部可查询终态的时间。带 Agent 时保留前后日志和原号关联证据。混合组安排 8 秒新抢券和核销，分别限于每秒 24 次和 12 次。先恢复首批原申请的补发，主库见到原批终态和新受理后再放开剩余原号。报告原批首尾、新旧工作的重叠、全局积压持续回到恢复线的观察时刻和同期核销 P99。 |

`responses.json` 保留计划时间、实际发送、超时、状态和时延。发生器没有发出的请求单列。HTTP 服务指标统计形成响应的请求，网络超时以主库和日志继续核实。抢券、核销和原号查询的每个 2xx 回执先核对接口允许的状态再核对正文，恢复轮询也保留核验过的成功状态回执。有效的首次核销从客户端送出到响应或超时进入 P99。计划的单调时钟边界对应固定 UTC 起点和终点。主库写入时间与应用确认时间夹住实际提交，只有整个区间落在计时窗内才计为窗口内发券。跨边界、缺少确认和结果仍未知的原号在 `grant-window.json` 单列，报告可证实 TPS 和上界。配对分母取主库已受理原号，保存各端缺失、两端均缺失及时间倒序的原号。确认提交的第一现场和之后查回原结果在日志中可区分。

连接池、限流和 JVM 指标由实验应用的回环管理端口读取。每轮按首次新申请号统计过载率。出自相同 HTTP 忙碌答复的过载、熔断和连接失败通过逐笔入口事件区分，重放另计。并发重放按同号在途窗口与服务端事件一一对应。证据能覆盖全部调用且均为重放时，逐次计重放，该号退出新申请分母。首次结果仍有多个可能时，报告归因未知，过载率留空。缺少原因的历史忙碌答复也单列为未知。每万次实发请求的主库点读和写入也随轮保留。数据库指标保留 MySQL Performance Schema 语句摘要和 InnoDB 状态。试验机 CPU 百分比按单核运行时间计算，可以超过 100%。应用日志和回执包含评测用原号，不含认证凭据。

仓库组件测试覆盖真实 Redis 对同轮与旧轮的令牌状态、主库两项核账读取之间有并发提交、超时后其他活动继续核账、主库提交确认丢失和 Redis 连续性回退。容量试验提供本机短时样本。Broker 确认、重投以及实际死信入队由独立的联合组件回归核实。

- [run.py](run.py) 创建环境、回放请求、触发库存锁和重启。
- [evidence.py](evidence.py) 配对提交确认并用独立快照验证逐笔回执。
- [recount.py](recount.py) 从已有原始回执、主库快照和应用日志生成更正报告，保留归档文件。

```bash
python3 scripts/eval/recount.py eval/003-comparison/raw/compare --out eval/003-comparison/raw/recount.json
```

## TOML 实验配置

[消费并发示例](consumer-compare.toml)用同一 JAR、相同的逻辑负载、库存和数据库连接预算运行两轮。应用日志和 `observed-config.json` 记录 RocketMQ 客户端实际启动时的消费并发。

```bash
python3 scripts/eval/run.py --config scripts/eval/consumer-compare.toml --out eval/004-consumer/raw/compare
```

`version = 1`。省略 `--config` 时沿用原有 SPEC 06 CLI。配置文件中的 `mode = "spec06"` 沿用稳定性评测预设，可在 `[spec06]` 声明 `suite` 和 `repeat`，并在 `[[rounds]]` 按归档名覆盖选定轮次。 `mode = "capacity"` 从 JAR 内的业务默认起步，只运行文件声明的轮次，可用 `[load]` 选择 `claim`、`redeem` 或 `mixed`。

配置按模式预设、公共配置、轮次覆盖、显式 CLI 依次合并。Spring 完整属性名在 `[app]` 和 `[rounds.app]` 中加引号。可用属性来自 JAR 的配置和脚本补充的连接池、日志和 HTTP 键。服务地址、凭据、主题、消费组及监听端口由评测创建。配置错误在创建输出目录和容器之前报出。每轮 `app-config.json` 保留启动覆盖值与 JAR、依赖来源，顶层 `environment.json` 保存输入摘要和哈希。

核销专池可配置 `voucherx.redemption.database.minimum-idle`，默认 0，范围为 0 到专池连接上限。活动恢复页长、单活动版本巡检上限、旧版清理 SCAN COUNT 提示、零配额核查页长分别由 `voucherx.claim.entry-scan-page-size`、`voucherx.claim.redis.inspection-per-version-limit`、`voucherx.claim.redis.cleanup-scan-count`、`voucherx.claim.zero-quota-page-size` 控制，默认 64、8、32、32。四项均接受正整数。默认值随 JAR 发布，均可在 `[app]` 中覆盖。

### 负载与夹具

容量轮的 `[load]` 支持 `seconds`、`claim_rate`、`redemption_rate`、`concurrency`、`seed`、`request_timeout_seconds`、`drain_timeout_seconds` 及 `replay_share`。重放占比取 `[0, 1)`，从此前计划发送过的原号选择，同一原号沿用活动和账号。在途调度可能让后发的请求先抵达服务，实际首次与重放按回执窗口和入口事件核对。报告同时记录发生器计划的首次、重放及各自实发数。

`[fixtures]` 支持 `activity_count`、`buckets`、`quantity_per_activity`、`max_users`。省略库存时按计划分配充足库存，显式库存可用于售罄。省略 `hot_activity_share` 时新原号按活动轮转，指定后按比例向第一场活动分配新原号。 `user_distribution` 默认 `unique`，每个新原号一个用户。使用 `round-robin` 或 `uniform` 时须指定 `claim_users`，可让同一用户在同场活动提交不同原号。核销预发券使用独立账号，合计账号须在 `max_users` 内。

`plan.json` 的逻辑哈希在写入每轮实际活动 ID 前计算。应用凭据由仅本次进程可读的临时配置提供，JAR 完成启动后即清理。连接事件的后台汇总与队列满计数见[观察配置](usage.md)。应用启动时按令牌摘要构建只读身份索引。实际账号数和最后一个抢券账号的查询验证记入 `observed-config.json`，凭据查找计时见 `meters.json` 的 `voucherx.auth.token.lookup`。

### 运行环境、观察和门槛

可选的顶层 `jar` 与 `[environment.otel].agent` 路径相对 TOML 文件解析，显式 `--jar`、`--agent` 优先。以下设置可以加入消费并发示例的公共配置，也可以按轮覆盖 JVM、主题与遥测设置。

```toml
[environment.jvm]
heap_initial_mib = 256
heap_max_mib = 512
active_processors = 4

[environment.redis]
appendonly = true
appendfsync = "everysec"
rdb_save = [[60, 100]]

[environment.rocketmq]
read_queues = 4
write_queues = 4

[observation]
sample_interval_ms = 250
recovery_stable_seconds = 0.5
recovery_timeout_seconds = 20

[thresholds]
grant_rate_min = 15
redemption_success_min = 0.99
redemption_p99_ms_max = 150
```

Redis 设置在整个实验内共享，比较两套持久化配置时分别运行两份实验。默认关闭 AOF 与 RDB。主题队列可以逐轮设置。写队列数须不大于读队列数，以便发出的消息都有可消费的队列。启用 Agent 时可指定 `sampler`、`sampler_arg`、`traces_exporter`、`logs_exporter`、`metrics_exporter`、`protocol`、`endpoint`、`service_name` 和 `bsp_schedule_delay_ms`。OTLP 导出头通过 `headers_env` 指向环境变量，归档只记录变量名。容量轮可通过 `enabled` 逐轮启停 Agent，SPEC 06 由场景决定启停。

`observed-services.json` 读回 Redis 持久化参数。`observed-config.json` 记录 RocketMQ 主题路由、应用消费并发、Redis 初始速率、Hikari 连接池与夹具读数。每轮的 `thresholds.json` 保存评分时使用的门槛。容量轮缺少门槛时报告 `ungraded`，缺少足够证据时保留空值，纯抢券轮的核销评分为 `not_applicable`。业务正确性、排空与发生器漏发独立验收。

### CPU 亲和性

可选的 `[environment.cpu]` 对整次实验生效，所有轮和重启前后的 JVM 共用同一分组。省略该表时沿用原有调度行为。启用时需要 Linux、`taskset` 和支持 cpuset 的 Docker Engine。

```toml
[environment.cpu]
service_cpus = "4-7"
driver_cpus = "8-9"
```

两组都必须填写且互斥，支持逗号分隔的 CPU 编号和闭区间。启动 Python 时，调用者有效掩码及其所在 cgroup 的 `AllowedCPUs` 需要包含两组。Python 将发压和采样线程限制在 `driver_cpus`。每次 JVM 启动用 `taskset` 切换到 `service_cpus`，MySQL、Redis、RocketMQ NameServer 和 Broker 容器通过 `--cpuset-cpus` 共用同一组。JVM 的 `ActiveProcessorCount` 沿用 `[environment.jvm]`。

`environment.json` 保存请求分组、调用者掩码和 Python 实际掩码。`observed-services.json` 保存各容器的 Docker cpuset 配置和容器 PID 1 的实际掩码。`app-config.json` 保存 JVM PID 和实际掩码，重启轮分别保存为 `before-config.json` 和 `after-config.json`。调用进程或服务掩码校验失败时，本轮业务请求不会启动。

构建 JAR 后，在具有示例 CPU 分组的 WSL 目录运行 [低负载冒烟配置](remote-smoke.toml)。

```bash
python3 scripts/eval/run.py --config scripts/eval/remote-smoke.toml --out /tmp/voucherx-remote-smoke
```

请使用尚未存在的输出目录。示例计划在 8 秒内发 32 次抢券和 16 次核销。耗时、漏发和 CPU 掩码分别核对。`responses.json` 中的 `dispatch_late` 表示调度循环抵达计划点时已晚于 100 ms，`concurrency_full` 表示当时并发槽已用完。结合 `dispatch_lag_ms`、已发送请求的开始与完成时间判断瓶颈，再决定是否增加发压端 vCPU。

混合重启使用合并后的采样周期、稳定观察时长、恢复预算和应用样本有效期。运行与复算均从重启起算，预算内完成的样本才能确认积压恢复。截止前未满足稳定条件时，报告记录 `timed_out`，恢复耗时留空。复算同时支持新的容量归档和原 SPEC 06 归档，容量评分沿用原轮归档的门槛。

SPEC 06 固定桶数的场景会检查该轮显式填写的 `[rounds.fixtures].buckets`。与场景桶数冲突时，启动前会报出轮名和两个桶数。公共桶数和旧 CLI 的 `--buckets` 仍用于多桶组，单桶组始终使用 1 桶。容量轮的名称用于标识归档，负载按该轮解析后的配置生成。

## BeThere 十批性能复测

[新购票负载与分母](bethere-experiments.md#选批与选场)按券版输入折半，保留背景验票、独立旧单和故障名册。健康 bt-002、bt-003 锁票可见和首次付款至出票的 P99 分别以 5 s、10 s 计分。[首次验票](bethere-experiments.md#首次验票)要求成功率 ≥99%、P99 ≤500 ms。旧原件沿用各自试次配置。

[试次准备与回收](bethere-capacity-baseline.md#试次准备与回收)说明新版计划的静置、并行备票、发压器就绪和付款观察时限。

[批次、执行与离线复算](bethere-experiments.md)列出 bt-001 至 bt-010 的 40 场正式矩阵、11 场预跑、10 场定向用例、定向夹具、部署静置、发生器、共享与隔离消费配置、发生器各路在途上限、健康场双向支付直连、采集文件和 CLI。入口分别为[计划展开](bt_plan.py)、[逐场驱动](bt_drive.py)、[评分](bt_score.py)和[配对汇总](bt_score_compare.py)。

[离线统计](bt_statistics.py)从整套协调器的检查点或指定的本地原件生成 JSON 和 Markdown。bt-002、bt-003 按原单统计首次付款实发至出票提交的 P50/P99 和已收款未出票数。逐单回执、计时公式和分母见[付款实发至出票提交](bethere-experiments.md#付款实发至出票提交)。

[MQ 消费资源对照](bethere-experiments.md#消费资源专项)列出各消费档及平台组 4/8 逻辑 CPU 的启动参数、代理转发线程、各组与物理池观测口径（含渠道进程内采样）。[消费资源核对](bt_consumer_resources.py)供启动器和离线评分共用。

默认隔离模式按锁票和出票两组配置。消费资源覆盖与 MySQL 连接上限、redo 容量回读见[单场启动参数](../remote-test/README.md#票务性能实验设施)。现行场由 [支付发件箱评分](bt_score_outbox.py)逐号核对实收、事件、Broker 和业务履约。旧制品按原消息标签、异步发送属性和原池预算复算。

[统一收款专项](bethere-experiments.md#统一收款与支付事件专项)使用 bt-002 正式第 1 场，从原 VX 冻结购票按阶段取 75%，入口设为 150/s。发生器与鉴权凭据共用冻结计划并核对名册。预热、正式、低谷购票分别为 5,063、29,267、4,500，验票保持 900、1,800、600。

[Broker 同步刷盘受理专项](bethere-experiments.md#broker-同步刷盘受理专项)使用现行单 Broker 同步刷盘及 `ticket_order` 裁决。驱动带回受理凭证，并继续观察发送结果未知的原号。[专项评分](bt_score_handoff.py)将发送结果、确认受理、锁票裁决与死信恢复记录按原号核对。受理时点来自确认事件，裁决提交来自锁票成功或失败探针，主库只读快照提供最终裁决和账实。失败及受理前关闭记录独立计数。

历史 D 和 C1 原件仍按各自的申请表、合批探针及启动回执离线复算。历史 `metrics.registrationBatches` 按提交时刻取正式窗，按笔统计排队，按批统计事务、提交阶段和连接占用。现行输出的 `metrics.mqAcceptance` 使用锁票裁决计数及时间界。

## BeThere 性能基线

[健康实验 B](bethere-experiments.md#健康实验-b)复用逐场容量设施，对照固定 180/s 与从 180/s 起步、上限 200/s 的 AIMD。[健康随机长窗](bethere-experiments.md#健康随机长窗)列出冻结输入和现行 AIMD 的取证字段，用于核对降速新窗口与逐窗升速条件。[第 50 场的历史升速规则](bethere-experiments.md#第-50-场的历史升速规则)用于复核该场的合计判定。

[性能基线操作手册](bethere-capacity-baseline.md)列出参照、短校准、直接摸底、容量边界、五分钟长稳态、工作点和过载。入口见[冻结输入](bt_plan.py)、[选场规则](bt_capacity_sequence.py)、[容量驱动与连接预算](bt_capacity_drive.py)、[运行采样与行锁探针](../remote-test/bt_observe.py)、[容量评分](bt_capacity_score.py)和[单场运行与复算](../remote-test/bt_capacity.py)。

[付款拒绝证据复核](bt_capacity_review.py)核对执行器、逐号账实和排空，用于从已归档的参照开启独立系列并保留失败判定。

## BeThere 最终取证

- [冻结计划](bt_final_plan.py) 按归档版本展开购票、付款和验票输入，逐对使用相同原号和到达指纹。补测 003、004 显式沿用 `10s / 3s / 2` 的付款渠道参数，006 以制品默认 `2500ms / 1s / 3` 对照旁路和启用。三组均为 8 个最少样本、50% 失败阈值。
- [逐场复算](bt_final_score.py) 读取单场实际收件、库表、Broker 和独立渠道，输出各组指标及测量和业务问题。执行 `python3 -B scripts/eval/bt_final_score.py <原件目录> <报告路径>`。
- [入口 SQL 计数](bt_final_mysql.py) 在正式起止边界保存 MySQL 语句摘要及计数。对照 Mapper 探针时保留两次查询自身的取样区间。
- [首批汇总](bt_final_report.py) 按第一版固定种子生成表格，保留首批预跑和重试，排除补测。
- [补测配对统计](bt_supplement_stats.py) 从各组原件核对唯一有效尝试、输入和配对环境，输出逐对原值及相对降幅的中位数、最小值与最大值。支付组另查故障窗口、实际出站、半开试探、原号资金和出票。无法确认的试探数保留空值与可证实的下界。新旧支付参数须分开执行。003 和 004 的 v3 计划顺延使用 131706，保留 v2 中两次越过正式窗口的 003 原件，仅剔除计量无效的尝试。

```sh
python3 -B scripts/eval/bt_supplement_stats.py 3 131701 131702 131706 131704 131705
python3 -B scripts/eval/bt_supplement_stats.py 4 131701 131702 131706
python3 -B scripts/eval/bt_supplement_stats.py 6 131703 131704 131705
```
