# 通用稳态压测使用说明

`scripts/eval/run.py` 读取 TOML，生成最终请求计划，按配置完成预热、稳态采集和结果判定。WSL 的 `scripts/remote-test/run-capacity.sh` 负责构建、tmux、源码锁及校时策略。通用能力放在 `scripts/eval/`，具体实验的配置和报告放在编号 `eval/` 目录。

本说明适用于 `mode = "capacity"` 且包含 `[measurement]` 的配置。没有 `[measurement]` 的容量配置、SPEC 06 场景和历史入口保留原有行为，见[目录说明](README.md)。指标含义见[容量压测指标手册](../../eval/metrics.md)。

## 准备环境与预览

在 thinkpad-server 编辑源码，在 WSL runner 构建和执行。需要 Linux、Docker、Java 21、Python 3.11+、Maven、`taskset` 和现有 `voucherx-runner` SSH 入口。启用 OTel 时还需准备配置所指向的 Agent 和 Collector 镜像。CPU 编号必须属于 WSL 实际可用掩码。

先在主仓库预览同步，核对删除项，等源码编辑稳定后应用：

```bash
scripts/remote-test/sync-voucherx.sh --preview
scripts/remote-test/sync-voucherx.sh --apply
```

配置预览会解析 JAR 中的业务默认值，因此预览前需要已有 JAR。以下命令在 WSL 仓库根目录执行，输出目录使用尚未存在的路径：

```bash
python3 -B scripts/eval/run.py \
  --config eval/006-cpu-operating-range/exploration.toml \
  --out /tmp/voucherx-cpu-preview --dry-run
```

预览展示最终参数、请求数量和逻辑计划哈希。固定批次展开完整序列；CPU 探索展示模板与搜索边界，并预检范围内补档的预算，实际选档随后按结果记录。预览不创建业务容器或发压。正式执行前核对速率、预热、探针、CPU 分组和批次尝试上限。新的输出路径不会覆盖旧结果。

下面是一份不启用 OTel 的完整低负载配置，可保存为 WSL 的 `~/voucherx-runner/state/minimal-capacity.toml`。CPU 编号按实际环境调整：

```toml
version = 1
mode = "capacity"

[load]
kind = "mixed"
claim_rate = 25
redemption_rate = 5
concurrency = 64

[fixtures]
activity_count = 1
buckets = 4
quantity_per_activity = 10000
max_users = 5000

[measurement]
warmup_seconds = 15
steady_seconds = 60
pending_window_seconds = 10

[environment.cpu]
service_cpus = "4-7"
driver_cpus = "8-9"

[observation]
sample_interval_ms = 1000

[batch]
sequence = ["load"]

[[rounds]]
name = "load"
```

在 WSL 仓库根目录先预览，再按需正式执行：

```bash
scripts/remote-test/run-capacity.sh "$HOME/voucherx-runner/state/minimal-capacity.toml" --dry-run
scripts/remote-test/run-capacity.sh "$HOME/voucherx-runner/state/minimal-capacity.toml"
```

## 配置合并与文件路径

配置格式沿用 TOML v1：

```toml
version = 1
mode = "capacity"
```

同一字段按 **默认值 → 公共配置 → 轮次覆盖 → 显式命令行参数** 合并。命令行未填写的参数不会覆盖文件。`[rounds.load]`、`[rounds.fixtures]`、`[rounds.app]` 等表属于它前面的 `[[rounds]]`。各轮名称用于引用和归档，不决定负载语义。

顶层 `jar` 和 `[environment.otel].agent` 相对 TOML 所在目录解析；`--jar`、`--agent` 的相对路径按运行命令的当前目录解析。完整的 Spring 属性名要加引号。端口、临时凭据、服务地址、MQ 主题和消费组由评测创建。

非法字段、类型错误、重复名称、无效的序列引用、预算不足和配置冲突在创建评测资源前报出。预热和稳态同时声明时，总负载时长由两者相加；显式 `load.seconds` 必须与这个总时长一致。

## 负载、夹具和应用参数

下表列出容量模式的公共默认值。除全实验环境外，可用对应的 `rounds` 子表逐轮覆盖。

| 配置键 | 默认值 | 含义与约束 |
| --- | --- | --- |
| `load.kind` | `mixed` | `claim`、`redeem` 或 `mixed` |
| `load.claim_rate` | 24 | 每秒抢券请求数，正整数 |
| `load.redemption_rate` | 12 | 每秒首次核销数，正整数 |
| `load.concurrency` | 64 | 发生器在途上限，正整数 |
| `load.seed` | 20261128 | 请求计划随机种子，整数 |
| `load.request_timeout_seconds` | 4 | 单请求客户端超时，正秒数 |
| `load.drain_timeout_seconds` | 20 | 停发后的观察预算，正秒数；与业务排空门槛分别记录 |
| `load.replay_share` | 0 | 同原号重放占比，范围 `[0,1)`；纯核销不适用 |
| `fixtures.activity_count` | 2 | 活动数量，正整数 |
| `fixtures.buckets` | 4 | 每活动库存桶数，1–256 |
| `fixtures.quantity_per_activity` | 按计划计算 | 每活动库存，不小于桶数且不超过 Java long 范围 |
| `fixtures.max_users` | 1000 | 抢券和预发核销券合计账号预算，正整数 |
| `fixtures.user_distribution` | `unique` | `unique`、`round-robin` 或 `uniform` |
| `fixtures.claim_users` | 未指定 | `round-robin`、`uniform` 必填，`unique` 不填写 |
| `fixtures.hot_activity_share` | 未指定 | 第一活动的新原号占比，范围 `[0,1]`；未指定时轮转分配 |

预热低速段也参与最终计划和预算计算。同一轮模板、参数和种子生成相同逻辑计划，重复与补测复用该计划；速率或窗口不同的试次分别记录哈希。实际活动 ID 在准备环境后写入请求。

稳态容量路径要求新申请在同一活动使用不同账号，库存覆盖实际计划；同原号重放可通过 `replay_share` 安排。旧的无 `[measurement]` 容量路径仍可用于重复用户或售罄实验。

`[app]` 支持 JAR 已声明的业务配置以及脚本开放的连接池、日志和 HTTP 参数。默认值随所用 JAR 读取，`app-config.json` 保留生效值和来源。常用配置如下：

```toml
[app]
"voucherx.claim.redis.tokens-per-second" = 400
"voucherx.claim.redis.token-capacity" = 100
"voucherx.claim.delivery.consumer-concurrency" = 16
"spring.datasource.hikari.maximum-pool-size" = 32
"voucherx.redemption.database.maximum-pool-size" = 4
"voucherx.redemption.database.minimum-idle" = 0
```

连接池最小空闲数不得超过池上限，数据库时限、准入水位等关联约束沿用应用配置校验。结构化探针与 `[app]` 同时声明相同观测开关时，两者必须一致。

原号过滤器缺失时，以下启动参数可在 `[app]` 或 `[rounds.app]` 中使用。完整键名由 `voucherx.claim.filter-rebuild.` 加上下表后缀组成，例如 `"voucherx.claim.filter-rebuild.request-page-size" = 64`。

| 后缀 | 默认值 | 控制范围 |
| --- | --- | --- |
| `wait-timeout` | `"2s"` | 一次入口查询等待重建的总预算。等待到期返回可重试的 503，后台继续重建。 |
| `retry-interval` | `"100ms"` | 后台未取得租约、丢失租约或主库分页失败后，再次认领前的等待时间。 |
| `lease-duration` | `"10s"` | 持有者取得和逐页续租的时长。Redis 按整毫秒计，至少 1 ms。 |
| `request-page-size` | `256` | MySQL 每页读取的历史申请号上限。 |
| `active-scan-count` | `256` | 扫描 Redis 在途申请号的 HSCAN COUNT 提示，实际返回条数由 Redis 决定。 |
| `binding-page-size` | `128` | 每页从 MySQL 读取并逐条撤销的旧 Redis 实例活动绑定数上限。 |

等待时间、重试间隔与三个批量值均须为正。租约应覆盖最慢一页的处理时间，否则后台会失去所有权并重新扫描。

## 窗口、探针与判定目标

稳态容量实验可设置 `observation.verify_trial_inputs = true`。每场发流前用 Hikari 两池实值、消费并发、队列数、账号和主库期初逐桶余额核对该场配置，结果写入 `fixture-preflight.json`。核验失败时结束本场，原始配置和主库期初快照供复查。

`[measurement]` 开启稳态路径，支持公共配置和 `[rounds.measurement]` 覆盖：

| 配置键 | 默认值 | 含义与约束 |
| --- | --- | --- |
| `warmup_seconds` | 0 | 预热总秒数，非负整数 |
| `steady_seconds` | 180 | 稳态秒数，正整数 |
| `warmup_low_rate_seconds` | 0 | 预热开头的低速段秒数，不能超过预热总时长 |
| `warmup_claim_rate_ratio` | 0.5 | 低速段抢券速率相对于目标速率的比例，范围 `(0,1]`；核销速率保持不变 |
| `pending_window_seconds` | 稳态至少 180 秒时为 30，否则为 10 | 计算平均积压差的首尾取样秒数，正整数，两个取样窗不能重叠 |
| `segment_seconds` | 30 | CPU 与积压分段秒数，正整数且不超过稳态时长 |

```toml
[measurement]
warmup_seconds = 90
steady_seconds = 180
warmup_low_rate_seconds = 45
warmup_claim_rate_ratio = 0.5
pending_window_seconds = 30
segment_seconds = 30

[observation.probes]
grant = true
pool_leases = true
commit_details = false
sql_details = false
claim_entry_details = false
jvm_pauses = true

[targets.cpu]
min_pct = 50
max_pct = 70
```

六个探针开关默认均为 `false`。`grant` 采集消费过程，`pool_leases` 采集连接借还和持有，`commit_details` 增加 JDBC/MySQL 提交明细，`sql_details` 增加逐笔 SQL 配对，`jvm_pauses` 保存 GC 与 safepoint 日志。连接探针依赖消费观测，提交明细依赖连接探针，SQL 明细依赖提交明细。提交诊断还要求开启 OTel、OTLP 追踪导出和有效采样。

连接事件在业务线程记录 JDBC 时刻、申请号和会话，后台按入队顺序汇总。读取 `pool-leases.json` 前会等待此前登记的事件处理完成。`recordingQueueCapacityWaits` 是业务线程投递事件时遇到 4,096 个待处理事件上限的次数，大于零时应计入探针扰动。

`claim_entry_details` 同样依赖 `commit_details`。它为已采样的抢券 POST 记录凭据索引查找、首次借用和读连接的 JDBC 边界，按 HTTP 身份保留受理写提交，并给 MySQL WAIT 启用独立校时和历史水位。入口记录包含 `auth_lookup=indexed`、命中的 `auth_user` 与实际核对的候选数 `compared`。旧归档缺少索引标记时仍按原凭据排位复核。[011-2 采集与复核口径](../../eval/011-ordinary-pool/011-2-plan.md)

CPU 目标可省略，此时只记录资源数据。声明后必须同时给出 `min_pct`、`max_pct`，范围为 0–100 的有限数，下限不大于上限，且配置显式 CPU 分组。CPU 使用闭区间判定，目标不写入业务 `failures`。

稳态业务判定使用以下默认门槛，可在 `[thresholds]` 或 `[rounds.thresholds]` 显式覆盖，并随轮归档：

| 键 | 默认值 | 单位与含义 |
| --- | --- | --- |
| `throughput_ratio_min` | 0.95 | 确认发券 TPS 相对于目标抢券速率的最低比例 |
| `entry_p99_ms_max` | 150 | 抢券入口 P99 上限，毫秒 |
| `terminal_p99_ms_max` | 500 | 受理至终态 P99 上限，毫秒 |
| `redemption_success_min` | 0.99 | 首次核销成功率下限 |
| `redemption_p99_ms_max` | 150 | 首次核销 P99 上限，毫秒 |
| `pending_growth_max` | 2 | 末段减首段平均 PENDING 的上限，笔 |
| `oldest_pending_seconds_max` | 5 | 稳态最老 PENDING 年龄上限，秒 |
| `drain_seconds_max` | 10 | 停发后排空时间上限，秒 |

显式 `grant_rate_min` 可指定固定的发券 TPS 下限。正确性、库存对账、计量证据和保护暂停仍分别检查。本轮 006 配置显式保存现行数值。稳态时长与基础采样间隔须理论上至少容纳 55 个样本，运行后还会检查实际样本数及完整性。

## 单档、多档与批次顺序

`[[rounds]]` 定义可执行模板，`[batch]` 指定模板顺序及重复方式。每个执行位置都有独立尝试目录，相同模板多次出现也不会覆盖结果。

| `batch` 键 | 默认值 | 含义与约束 |
| --- | --- | --- |
| `strategy` | `sequence` | `sequence` 按声明顺序运行，`cpu_band` 按 CPU 目标筛查，`fixed_rate_steps` 按令牌速率从低到高逐档标定 |
| `sequence` | 所有模板的声明顺序 | 已声明模板名组成的非空数组，可重复引用 |
| `repeat` | 1 | 正整数。`sequence` 重复完整序列，`fixed_rate_steps` 在每一档收齐此数量的有效轮 |
| `cooldown_seconds` | 0 | 每次尝试退出并清理后到下一次启动前的静置秒数，非负数 |
| `retry_invalid_per_round` | 0 | 一个计划位置允许的无效补测次数，非负整数 |
| `retry_invalid_total` | 0 | 全批无效补测总上限，非负整数 |
| `retry_invalid_per_step` | 1 | 仅适用于 `fixed_rate_steps`，限制一档内所有试次合计的无效替补数 |
| `stop_after_consecutive_invalid` | 2 | 连续无效达到该次数后停止，正整数 |

单档重复可以使用：

```toml
[batch]
sequence = ["load"]
repeat = 3
cooldown_seconds = 60

[[rounds]]
name = "load"
[rounds.load]
claim_rate = 150
```

两档各三次的交错序列：

```toml
[batch]
sequence = ["low", "high", "high", "low", "low", "high"]
cooldown_seconds = 60
retry_invalid_per_round = 1
retry_invalid_total = 3
stop_after_consecutive_invalid = 2

[[rounds]]
name = "low"
[rounds.load]
claim_rate = 150

[[rounds]]
name = "high"
[rounds.load]
claim_rate = 175
```

以上是可以加入公共配置的片段。[006 完整配置](../../eval/006-cpu-operating-range/exploration.toml)包含环境、夹具和 CPU 探索的全部设置。其 `cpu_band` 策略支持以下字段：

| 字段 | 默认值 | 含义 |
| --- | --- | --- |
| `screen_round` | 必填 | 短窗筛查模板名 |
| `confirm_round` | 必填 | 长窗确认模板名，两模板 CPU 目标须一致 |
| `smoke_round` | 不执行冒烟 | 可选的入口冒烟模板名 |
| `initial_rates` | `[150,175]` | 最多两个不重复的初始抢券速率 |
| `min_rate` / `max_rate` | 100 / 225 | 可探索的抢券速率范围 |
| `max_screen_rounds` | 4 | 不同筛查档位的数量上限 |
| `confirm_repetitions` | 3 | 每个候选需要的有效长窗数 |

`cpu_band` 不接受 `sequence`、整批 `repeat` 或 `--claim-rate` 覆盖。候选、补档理由及实际顺序写入批次回执。业务失败和 CPU 出界均是有效结果，不触发无效补测。正确性失败立即中止；时钟或发生器计量无效需要先排查，补测仍受单位置和全批预算限制。

常用 CLI 可临时覆盖 TOML：

| 参数 | 对应配置 |
| --- | --- |
| `--config`、`--out` | 输入 TOML 和新输出目录 |
| `--jar`、`--agent` | 本次软件制品路径 |
| `--dry-run` | 只检查并展示计划 |
| `--round NAME` | 旧式单模板选择；场景配置优先使用 `--scenario` 保留完整批次设置 |
| `--list-scenarios` | 列出配置中的场景定义与默认选择，不发压 |
| `--scenario ID` | 选择场景；可重复填写，保留批次重复、静置和无效处理预算 |
| `--all-scenarios` | 显式选择配置中的全部场景 |
| `--claim-rate`、`--redemption-rate`、`--concurrency`、`--seed` | 负载速率、并发和种子 |
| `--request-timeout`、`--drain-timeout` | 请求超时、排空观察预算 |
| `--warmup`、`--steady` | 预热和稳态秒数 |
| `--ramp-seconds`、`--warmup-ratio` | 低速预热时长和比例 |
| `--buckets`、`--consumer` | 库存桶数、消费并发 |
| `--ordinary-pool`、`--redemption-pool` | 普通池、核销池连接上限 |
| `--rate`、`--capacity` | Redis 令牌速率和容量 |
| `--otel-sampling` | 开启 OTel 并指定比例采样率 |
| `--service-cpus`、`--driver-cpus`、`--collector-cpus` | 三组 CPU 掩码 |
| `--repeat` | `sequence` 完整序列重复次数 |

命令行覆盖作用于被选中的所有模板。`sequence` 多档对照使用 `--claim-rate` 会把各模板覆盖为同一速率，应先读预览结果；`cpu_band` 通过 `initial_rates` 和搜索范围控制档位。窗口 CLI 要求配置已声明 `[measurement]`。

## 场景选择与阶段负载

场景沿用 `[[rounds]]`，`name` 即选择时使用的场景 ID。[007 场景目录](../../eval/007-scenario-baselines/README.md)登记五类场景，[候选配置](../../eval/007-scenario-baselines/candidates.toml)默认只选择四个新候选。已有 `steady-175` 保留旧的 90 s 预热＋180 s 稳态路径，默认不重跑；`--all-scenarios` 会显式把它加入本次执行。

```bash
# 在 WSL 列出配置中的场景。
python3 -B scripts/eval/run.py --config eval/007-scenario-baselines/candidates.toml \
  --list-scenarios

# 预览一个场景、指定组合或全部场景。
scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml \
  --scenario opening-burst --dry-run
scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml \
  --scenario light-medium --scenario hotspot-background --dry-run
scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml \
  --all-scenarios --dry-run
```

场景选择保留 `batch.repeat`、`cooldown_seconds` 与无效处理预算；选一个场景仍通过批次控制器执行。没有选择参数时使用配置的默认序列。列表只展示定义，预览展示所选最终计划，两者都不创建业务资源。`--scenario`、`--all-scenarios` 与旧的 `--round` 不混用。场景目录来源于当前 TOML，历史 `baselines.json` 是人工可审计索引，不会自动触发重跑或导入历史结果。

在场景内增加 `[[rounds.stages]]`，即可定义预热结束后的阶段。以下为可加入公共配置的片段：

```toml
[[rounds]]
name = "opening-burst"
[rounds.scenario]
description = "开场峰值后降档恢复"
frozen = false
require_overload = true
overload_cpu_pct = 85
minimum_valid_trials = 5
# 探索同配置低段后，再填写 recovery_pending_max 并冻结。

[[rounds.stages]]
name = "opening"
role = "burst"
seconds = 20
claim_rate = 300
redemption_rate = 10
grant_rate_min = 166.25

[[rounds.stages]]
name = "recovery"
role = "recovery"
seconds = 60
claim_rate = 100
redemption_rate = 10
recovery_start_seconds = 10
recovery_stable_seconds = 30

[[rounds.stages]]
name = "steady"
role = "steady"
seconds = 180
claim_rate = 100
redemption_rate = 10
```

`measurement.warmup_seconds` 仍控制预热，预热速率来自公共或轮次 `load`，前段抢券比例由 `warmup_claim_rate_ratio` 指定。声明阶段时，正式测量时长由各阶段秒数求和；通常省略 `measurement.steady_seconds` 与 `load.seconds`，显式填写时必须与阶段总长及预热总长一致。发生器为每个请求保留阶段、活动和原申请号，阶段之间不清空正在处理的业务。

六号场景在 `[rounds.arrivals]` 指定相对 TOML 的 `file` 和解压内容的 `sha256`，阶段和逐笔抢券时刻来自同一文件。`--dry-run` 展示八段流量、各观察窗口的实际计划笔数和整轮逻辑摘要。健康场与降级场共用窗口边界，降级场额外指定 `pacing_stage` 和 `pacing_rate`。回放前会核对规则生成的预热抢券、全程核销时间戳和全部逻辑请求摘要。阶段结果中的 `terminal_over_500_ms_count` 统计受理至终态超过 500 ms 的已配对申请数，比例以窗口内实发且已受理的申请为分母。分母为空或配对缺失时比例留空。[六号场景冻结计划](../../eval/013-admission-rate/scenario-6/README.md)

| `rounds.scenario` 键 | 默认值 | 含义与约束 |
| --- | --- | --- |
| `description` | 空字符串 | 场景说明 |
| `frozen` | `false` | 已冻结阶段、业务与恢复参考等参数；未冻结场景不会获得正式基线资格 |
| `require_overload` | `false` | 要求每个 `burst` 阶段有过载触达证据；开启时至少需要一个峰值阶段 |
| `overload_cpu_pct` | 85 | 过载证据使用的峰值阶段服务组 CPU **均值**阈值，范围 `(0,100]`；属于场景画像，不代表常规 CPU 健康上限 |
| `recovery_pending_max` | 未确认 | 恢复稳定窗允许的最大 PENDING，非负有限数；依据同配置低段基线确定 |
| `minimum_valid_trials` | 5 | 同一冻结场景正式确认所需有效试次数，正整数 |

场景元数据也可单独用于原有恒定负载模板，无需改成阶段路径。已冻结且含恢复阶段的场景必须填写 `recovery_pending_max`；含抢券峰值的场景必须为每个峰值显式填写正的 `grant_rate_min`。候选可暂未确定这些参考，但结果会保留未确认状态，不能由默认值补成通过。

| `rounds.stages` 键 | 默认值 | 含义与约束 |
| --- | --- | --- |
| `name` | 必填 | 轮内唯一阶段名，1–48 个字母、数字、下划线或连字符，首字符为字母或数字，不能为 `warmup` |
| `role` | 必填 | `steady`、`burst` 或 `recovery` |
| `seconds` | 必填 | 正整数秒数 |
| `claim_rate`、`redemption_rate` | 必填 | 每秒抢券／首次核销数，非负整数；纯抢券或纯核销模式的另一类速率必须为 0 |
| `activity_rates` | 沿夹具活动分配 | 各活动绝对抢券速率的非负整数数组，长度等于活动数、合计等于本阶段 `claim_rate` |
| `grant_pacing_rate` | 关闭 | 阶段内所有发券消费线程合计每秒的交付名额，须为正整数，阶段须含抢券。每轮支持一个减速窗口。 |
| `grant_rate_min` | 未指定 | 本阶段确认发券 TPS 下限，非负有限数且不大于输入抢券速率；峰值参考由实验显式确定 |
| `recovery_start_seconds` | 10 | 降档后允许找到稳定窗口起点的最晚秒数，非负有限数，仅适用于 `recovery` |
| `recovery_stable_seconds` | 30 | 连续稳定观察时长，正有限秒数，仅适用于 `recovery` |
| `fixed_rate_calibration` | false | 对单活动 180 秒 `burst` 启用六窗积压、实际速率、保护暂停和逐笔对账检查。逐档重复、停档条件及样例见 [013-1](../../eval/013-admission-rate/README.md) |

启用 `grant_pacing_rate` 时，发生器在预热时将窗口起止时间提交给隔离测试 JVM 的本机管理端点。JVM 定时切换，减速期仍持续消费，解除时唤醒等待线程。设置控速的阶段前应留有预热或正常发券阶段。采集器会在发流前检查端点，归档 `grant-pacing.json`。缺少回执、目标不符、无交付名额被使用，或实际启停偏离计划超过一个采样间隔，均记为该阶段计量无效。允许的时钟误差只用于核对注入时刻。分阶段结果的 `grant_pacing` 给出 JVM 回执、边界偏差以及实际启停区间的成功发券 TPS，`permits` 统计消费交付（含重投）。[013-4 配对配置](../../eval/013-admission-rate/013-4.toml)

恢复起点上限与连续稳定时长之和不能超过恢复阶段长度。例如 10＋30 配合 60 s 恢复阶段，表示从降档后的 0–10 s 内寻找一个完整连续 30 s 窗口。该窗口用原始请求重算 P99、吞吐，要求所有有效采样的 PENDING 不超过冻结参考且无暂停；缺少参考时 `recovery_confirmed` 为未确认。恢复前段允许明确的抢券拒绝或保护暂停，但核销在整个恢复阶段仍需成功率 ≥99%、P99 ≤150 ms，不采用抢券恢复宽限。

只有显式 `burst` 允许输入抢券速率超过应用令牌速率，预热、稳态和恢复仍按令牌配置校验；场景不修改应用自身的限流规则。阶段模式暂不支持同原号重放，要求 `load.replay_share=0`，原有容量路径仍可使用重放。选中的模板包含阶段时，`--claim-rate`、`--redemption-rate`、`--burst-rate`、`--seconds`、`--steady` 会报冲突，应修改对应阶段后重新预览。

多活动示例中 `activity_rates=[275,25]` 表示 A 275/s、B 25/s，输入总速率为 300/s；它不使用百分比随总速率同时放大 B。预热仍使用 `fixtures.hot_activity_share` 分配总速率，因此半速预热也会降低 B 的输入。预览须检查每个阶段、每个活动的请求数和全程账号／库存预算。

007 当前四个候选均未冻结，默认 `batch.repeat=1` 用于探索准备。`light-medium` 的 CPU 均值 0%–55% 是本次轻中场景筛查条件，尚未由 100+10 实测证明；55% 不是通用健康门槛。三个峰值场景的 166.25 TPS 来自 175 档参照的 95%，该值只保存在实验 TOML，通用入口不内置。探索后冻结恢复参考与负载形状，再把正式配置的重复次数设为 5，核对五个有效轮全部通过。

## 环境与观测

服务组、发生器和 Collector 使用独立 CPU 分组。服务组用于 JVM、MySQL、Redis、RocketMQ NameServer 和 Broker；发生器组运行发压及采样。CPU 利用率按实际分组的忙碌时间计算，进程 CPU 另按单核基准记录。

```toml
[environment.cpu]
service_cpus = "4-7"
driver_cpus = "8-9"
collector_cpus = "10-11"

[environment.jvm]
heap_initial_mib = 256
heap_max_mib = 512
active_processors = 4

[environment.redis]
appendonly = false
appendfsync = "everysec"
rdb_save = []

[environment.rocketmq]
read_queues = 8
write_queues = 8

[environment.mysql]
events_statements_history_long_size = 30000
events_waits_history_long_size = 50000
```

CPU 分组与 Redis 设置在整个实验中固定。CPU 表省略时沿用运行器的调度环境，归档记录 JVM 和发生器的实际掩码，此时两组可能重叠。声明 CPU 表后服务组和发生器组必填，所有声明的组互斥，启动服务后还会核对实际掩码。JVM 默认值为上例数值，初始堆不得大于最大堆。Redis 默认关闭 AOF、RDB，`appendfsync` 可选 `always`、`everysec`、`no`。MQ 默认读写队列各 8，写队列不得多于读队列。

MySQL 的两项设置控制 Performance Schema 长历史容量，稳态测量默认分别为 30,000 和 50,000。开启专项诊断时，采集完整性会结合实际历史覆盖检查。

OTel 使用已有配置：

```toml
[environment.otel]
enabled = true
agent = "/home/fishandrice/voucherx-runner/state/opentelemetry-javaagent-2.28.1.jar"
service_name = "voucherx-capacity"
sampler = "parentbased_traceidratio"
sampler_arg = 0.05
traces_exporter = "otlp"
metrics_exporter = "none"
logs_exporter = "none"
protocol = "http/protobuf"
endpoint = "http://127.0.0.1:14318"
bsp_schedule_delay_ms = 200
```

采样比例在 `[0,1]` 内，只有比例采样器使用 `sampler_arg`。启用 OTel 必须有有效 Agent；新稳态 OTLP 采集需要显式 Collector CPU 分组。当前受控 Collector 使用 `http/protobuf`，地址为 `http://127.0.0.1:14318` 或 `http://localhost:14318`。OTLP 导出头通过 `headers_env` 引用环境变量，归档保存变量名。

稳态观测支持以下参数，均可在 `[rounds.observation]` 覆盖：

| 键 | 默认值 | 用途 |
| --- | --- | --- |
| `sample_interval_ms` | 250 | 基础 CPU、准入与积压采样间隔，正整数毫秒 |
| `application_interval_ms` | 250 | 消费诊断应用采样间隔，正整数毫秒 |
| `lock_interval_ms` | 1000 | MySQL 锁和等待计数采样间隔，正整数毫秒 |
| `broker_interval_ms` | 1000 | Broker 位点采样目标间隔，正整数毫秒 |
| `commit_pairing_scope` | `whole_round` | 开启提交明细时，默认核对整轮所有预期写类均有配对。`target_window` 保留整轮缺失写类的回执，由批次工具判断目标窗内的配对是否足够。采集损坏仍计为无效 |
| `isolated_mysql` | `false` | [012-2](../../eval/012-claim-entry-latency/012-2.md) 三峰诊断专用。两臂将公共 MySQL 锁采集移到 CPU 10–11 的独立进程，诊断臂同时开启入口与提交明细并记录三峰的调度、INSERT 历史和组提交资源链 |
| `group_commit_chain` | `false` | 009-2 组提交诊断。依赖 `commit_details`。启动 MySQL 时开启组提交锁计时，逐轮核对实例，在预定的 30 秒窗口采集活动等待、持锁线程和 OS 证据 |
| `group_commit_window_start_s` | 115 | 从稳态开始计时，指定组提交窗口起点，取非负整数。需启用 `group_commit_chain` 且稳态覆盖该起点后 30 秒 |
| `redo_lsn` | `false` | 需启用 `group_commit_chain`。复用提交诊断连接，预热前记录基线，随后每 5 秒、组提交窗口内每 500 ms 读取 redo 水位与活跃文件 LSN。实际查询边界保存在 `mysql-redo-lsn.jsonl` |
| `driver_gc_disabled` | `true` | 负载期间关闭发生器 Python 循环 GC，退出后恢复原状态 |

006 的基础采样间隔显式固定为 1000 ms。探针采集、依赖及完整性要求随有效配置记录。

## 执行、查看进度与回收

从 thinkpad-server 启动一次完整批次：

```bash
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/006-cpu-operating-range/exploration.toml'
```

包装入口先运行 Python 检查和 Maven 构建，再冻结本批 JAR、Agent 和配置。一个 tmux 批次全程持有 `~/voucherx-runner/.source.lock`，内部每次尝试使用独立子进程和环境。上一试次退出、清理并写入回执后，按单调时钟等待配置的静置时间；最后一次不额外静置。批次内部不嵌套启动另一个持同一源码锁的任务。

包装入口接受配置后的 CLI 参数并透传，例如追加 `--round smoke` 只运行冒烟模板。追加 `--dry-run` 只检查计划，不构建、不发压，要求指定的 JAR 已存在。

场景配置使用可重复的 `--scenario ID` 或 `--all-scenarios`，同样保留一个批次的源码锁和静置管理。`--list-scenarios` 列出目录，不构建、不启动压测任务。007 本次只准备入口与候选，示例中的正式五轮执行应在参数冻结及相应实测授权后进行。

将启动器返回的名称填入 `JOB`：

```bash
JOB=capacity-实际任务名
ssh voucherx-runner "tail -n 60 ~/voucherx-runner/results/$JOB/task.log"
ssh voucherx-runner "cat ~/voucherx-runner/results/$JOB/exit.status"
```

`exit.status` 在任务退出后生成。脚本退出码、计量有效性、业务结果和 CPU 目标分别读取。进程正常结束不能单独证明业务通过。

| 退出码 | 含义 |
| --- | --- |
| 0 | 已完整执行计划；仍需检查业务结果和 CPU 目标 |
| 1 | 计量或运行问题、正确性问题等导致批次中止 |
| 2 | 参数或配置错误 |
| 75 | 远程启动时源码锁被占用 |
| 128＋信号号 | 任务收到终止信号 |

SSH 断开后先检查 `tmux list-sessions` 和原结果目录。确认仍在运行时继续查看或 `tmux attach`，不要重复发起同一批次。缺少退出回执时结合 `task.log` 和 `boot.id` 判断是否发生中断。中断和失败目录都保留；需要改变软件或观测条件时另开批次，记录新的制品和配置哈希。

批次结束后回收：

```bash
scripts/remote-test/collect.sh "$JOB" 006-cpu-operating-range
```

回收入口要求目标编号目录尚无 `raw/`，避免覆盖既有归档。运行中的结果留在 WSL 的 `results/`，回收后原始数据位于编号目录的 `raw/`。最后核对运行器的持久校时策略、实际退出码、临时资源清理和报告完整性。[远程操作说明](../remote-test/README.md)

## 结果判读与复算

先检查计量证据，再读业务结果和 CPU 目标：

- `invalid` 列出无效计量原因，例如发生器漏发、起发迟到、墙钟跳差、配对缺失、连接持有或 OTel 采集不完整。
- `failures` 列出业务未通过项。有效但业务失败的轮次保留在结果中，补跑不替换它。
- `cpu_band_passed` 表示声明的 CPU 区间是否命中；未声明目标时保留空值。CPU 未命中独立于业务失败。

单试次 `report/summary.json` 保留整轮结果，`report/steady-summary.json` 汇总稳态轮次；每轮目录也有 `steady-summary.json`。稳态回执同时保存测量窗口、探针、评分门槛、CPU 分组均值及分核结果、分段值、峰值和逐笔业务指标。启用 OTel 时保留 `otel_validation`，连接借还探针保留池计量校验。

`cpu.service.average_pct` 是服务组稳态均值，`cpu.service.group_peak_pct` 是窗口内相邻 CPU 采样之间的服务组平均忙碌率最大值。名义间隔为 1 s 时，可称为约 1 s 采样峰值；它不表示瞬时峰值，也不表示单核或宿主机整机峰值。分析原始 `cpu.jsonl` 中的预热数据时，应与稳态分别统计，剔除负载起点之前的样本，不跨阶段连接采样点。

启用 SQL 明细时，每轮还保存 `sql-review-execution.json`，记录 SQL 复算子进程的实际退出状态。SQL 复算执行失败或归因证据不可用会进入计量无效原因；离线复算读取同一份执行回执。

批次的报告目录包括：

| 文件或目录 | 内容 |
| --- | --- |
| `plan.json` | 输入解析后的计划、参数、请求数量和哈希 |
| `frozen-inputs.json` | 整批冻结的软件、配置和采集脚本文件摘要 |
| `batch-summary.json` | 批次结果、候选、完成数和停止原因 |
| `attempts.jsonl` | 每次尝试的顺序、角色、结果和替补关系 |
| `attempts/<编号-名称>/input-plan.json` | 该次尝试的实际输入计划 |
| `attempts/<编号-名称>/task.log`、`exit.status` | 独立子进程日志及实际退出码 |
| `attempts/<编号-名称>/report/` | 本次环境、配置、请求与稳态回执 |

场景批次在报告根目录按 `scenarios/<场景ID>/attempts/<编号-fixed-名称>/` 隔离输出，其中单轮原始数据位于 `report/<场景ID>/`；`batch-summary.json` 和 `attempts.jsonl` 仍保留整批实际顺序。没有场景元数据的 006 配置继续使用原 `attempts/` 路径。阶段试次继续保存原始逐笔回执，并输出 `stage_results`，分别记录各阶段的请求 cohort 分位数、确认窗口吞吐、前段遗留提交、CPU、拒绝与积压，不能只用全程平均值判断峰值和恢复。

`scenario_match` 表示负载形状是否与场景要求匹配，`scenario_witness` 保存证据。需要过载的场景逐个峰值阶段检查服务组 CPU **阶段均值**是否达到阈值，或是否有明确 `OVERLOADED` 拒绝；未触达时保留不匹配。约 1 s CPU 峰值和 PENDING 增长仅作诊断，不单独构成过载见证。声明 CPU 目标的场景还检查该目标。`recovery_confirmed` 区分通过、失败和参考缺失时的未确认，`trial_eligible` 与 `qualification_status` 表示该次试次是否具备正式确认资格；`frozen=false` 永远不会获得该资格。

批次 `scenarios` 按场景分别列出尝试数、有效数、业务通过数、具备资格的试次数及 `baseline_qualified`／`reasons`。只有冻结配置与逻辑计划一致、有效轮数恰好达到 `minimum_valid_trials`、全部有效轮均具备资格，才标记基线达标。有效业务失败不靠增跑成功轮覆盖；单轮探索成功、恢复参考未定或配置未冻结均不能写为新基线。

`batch-summary.json.status` 为 `running`、`needs_attention`、`stopped` 或 `completed`。`attempt_count`、`valid_count`、`business_pass_count` 和 `retry_count` 分别统计尝试、有效、业务通过及补测次数；`qualified`、`recommended` 给出通过完整长窗要求的候选和推荐档位，空值表示没有取得相应结论。

时钟或发生器异常需要排查时，批次写出 `attention.json`，状态变为 `needs_attention` 并等待处理结果。先检查对应试次证据，完成环境排查后，在 WSL 原报告目录原子发布恢复文件。以下 `JOB` 使用原批次名，`reason` 应替换为实际核实的原因、处理动作和证据：

```bash
BATCH_REPORT="$HOME/voucherx-runner/results/$JOB/report"
cat > "$BATCH_REPORT/attention-resolution.json.tmp" <<'JSON'
{"action":"retry","reason":"填写已核实的异常原因、处理动作和预检证据"}
JSON
mv "$BATCH_REPORT/attention-resolution.json.tmp" "$BATCH_REPORT/attention-resolution.json"
```

`action` 可选 `retry` 或 `stop`，`reason` 必须非空。控制器保存该处理回执后再决定补测，补测仍受次数上限限制。`stop` 结束原批次并保留证据。连续无效达到停止条件或预算耗尽时直接停止，不再等待恢复文件。

CPU 目标使用服务组稳态平均值，分段和峰值用于解释短时压力。终态 P99 按全量主库受理原号配对，OTel 采样率不会缩小业务 P99 的统计分母。长短窗口分别分组，不能把 60 秒筛查通过直接表述为 180 秒稳定基线。

离线复算沿用归档保存的配置和口径。对一个新入口试次的 `report/` 执行：

```bash
python3 -B scripts/eval/steady_runtime.py <单次尝试>/report \
  --out /tmp/voucherx-steady-recount.json
```

输出文件必须尚未存在。业务时间线、提交与 SQL 诊断使用对应的原始文件；开启专项诊断后按[005 诊断说明](../../eval/005-grant-latency/README.md)和[OTel 归档分析](../../eval/otel-analysis/README.md)复算。历史口径的重算写入新文件，不覆盖原回执。
