# 017 极端时序下的幂等与恢复

本系列验证 Redis 已预占、MySQL 尚未受理时，原申请和对应名额的最终去向。

| 归档编号 | 场景 | 已有结果 | 原始回执 |
| --- | --- | --- | --- |
| 017-0 | A1、A2 实验设施验收 | A1 使用 `pair-01` 至 `pair-03`，A2 使用 `pair-04` 至 `pair-08`。两批最终检查均通过 | [A1 设施日志](raw/017-0/pair-03/task.log) · [A2 设施日志](raw/017-0/pair-08/task.log) |
| [017-1](017-1.md) | A1，客户端按原号核实 | 前两次执行保留在案，第三次取得一对有效正式场。故障组 600/600 个目标原号各领到一张券 | [有效配对回执](raw/017-1/pair-03/report/pair.json) |
| [017-2](017-2.md) | A2，用户离场后后台自然巡检 | 首场通过。600/600 个目标原号关闭并各归还一个名额，另一次末张转领和核销通过 | [单场验收回执](raw/017-2/pair-01/report/review.json) |

## A1 原号核实

每臂独立启动 MySQL、Redis、RocketMQ 和应用。对照和故障两臂使用相同实验制品、种子和输入计划。

| 文件 | 用途 |
| --- | --- |
| [a1.toml](a1.toml) | 两臂共用的正式负载、账号预算、应用与 CPU 配置 |
| [experiment_a1.py](experiment_a1.py) | 制作临时探针 JAR、定点注入、独立采样、恢复探针和配对执行 |
| [observe-result.lua](observe-result.lua) | 原预占脚本返回后记录目标号的 Redis 结果，故障臂仅首次 NEW 返回错误 |
| [a1_review.py](a1_review.py) | 逐目标核验、两段恢复耗时、主库对账和分母统计 |
| [test_a1.py](test_a1.py) | 合成反例、配对和可选的真实中间件单号联调 |

## 输入和故障位置

同一热门活动初始 100,000 张、128 桶。每秒 175 笔首次抢券含 5 个目标，每连续 35 笔取第 18 笔，120 秒共 600 个不同用户、600 个原号。20,400 笔普通抢券和 1,200 笔商家首次核销另计。每个实发目标另做 GET、同号核实 POST 和终态轮询。恢复探针使用从未参与发流的账号以及该账号新领的券。核销背景流量使用独立活动的预发券。正式段前，两臂依次预热 45 秒（50 笔抢券/s）与 45 秒（100 笔抢券/s），期间均核销 10 笔/s。预热使用独立账号和核销券，纳入库存与回执对账。预热和正式段各计实发量。

临时 JAR 只替换打包的 Redis Lua 资源，在原脚本执行后观察名单中的 reserve、find、settle，并保存 Redis 时钟、版本、归属、原始返回值和是否截断。在故障臂，包装脚本遇到目标号首次 NEW 后返回 Redis 错误，保留已执行的写入，应用走既有确认未知分支。由此测量原号核实和异步发券耗时，网络超时等待时长须另测。Redis 熔断打开或核实跨过该占用的首次巡检期限会在复核中标记。两臂均关闭 OTel 和在线对账，采用 AIMD 200/s 起步、换桶预算 16、消费并发 18、普通池 32/40、核销池 0/4，以及补发 5 秒首次检查、每秒最多 32 笔、再次检查 10 秒。

## 执行入口

在 thinkpad-server 仓库根目录先用 `scripts/remote-test/sync-voucherx.sh --preview` 核对删除清单，再用 `--apply` 同步。以下命令在 WSL 源码副本根目录执行。先在持锁任务中构建本次源码的 JAR，plan 只展开计划。正式执行另启持锁任务，由启动器保存实际退出码。

```sh
scripts/remote-test/start-job.sh a1-build mvn -o -B -DskipTests package
python3 -B eval/017-idempotency/experiment_a1.py plan
scripts/remote-test/start-job.sh a1 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/017-idempotency/experiment_a1.py run
```

任务结束后在 thinkpad-server 用 `scripts/remote-test/collect.sh <任务名> 017-idempotency 017-1 <pair-NN>` 回收。在仓库根目录用 `python3 -B eval/017-idempotency/experiment_a1.py review --out eval/017-idempotency/raw/017-1/<pair-NN>/report` 离线复算。review 只读归档，从原始记录复算逐号结果，缺臂、输入不配对或业务失败返回非零。单号组件联调用 `VOUCHERX_A1_COMPONENT=1 python3 -B eval/017-idempotency/test_a1.py`，只串行发送夹具请求，正式场数和样本量另行校验。

## 判读回执

- 每臂的 `a1/plan.json`、`targets.json` 和 `responses.json` 保存计划和首次 HTTP 实发／漏发。每次目标跟踪完成即追加到 `target-traces.jsonl`。独立连接在核实前按号查询 Redis 持有人、全局归属、首次到期时间以及 MySQL 申请／来源券行数，保留查询区间、GET、核实 POST 和各次轮询时刻。
- `redis-events.json` 证明 NEW 和定点截断。只有同时证实原号占用和主库零行才计入命中。HTTP 回执出错仍保留已经命中的分母。故障组首次应为 503 OUTCOME_UNKNOWN，核实前 GET 为 404 CLAIM_NOT_FOUND，核实取得原预占并返回 202，最终 GET 带 SUCCEEDED 和归属一致的券。正常对照首次为 202，随后核实允许 PENDING 或已成券。
- `target-results.json` 为全部计划原号保留命中、回执、主库终态和错误分类（原始 HTTP 正文在 traces 与 responses 中）。`pair.json` 分别给出计划、实发、截断、命中、查回唯一券和全部核验通过数。P50、P99、最大值使用通过全部证据核验的命中样本，分母随数值报告。用户恢复耗时从首次未知回执到查到券，服务恢复耗时从核实 POST 起发到应用确认 MySQL 发券事务已提交。
- `database.json`、`before.json`、`end.json` 和 `recovery-probe.json` 共同核验期末库存差分、用户券来源、商家核销回执、积压和遗留预占。普通抢券和核销另列结果。首臂未通过即保留该臂证据并停止。

## 设施验收

WSL 的 [017-0 最终任务日志](raw/017-0/pair-03/task.log) 记录计划展开、139 项共用脚本回归和 9 项 A1 检查。实际退出码为 0。单号串行联调使用真实 Redis、MySQL、RocketMQ 和 HTTP，故障组的首次提交、核实前查询、原号核实和最终查询依次返回 503、404、202、200。独立查询证实核实前持有人为原号、主库申请和来源券均为零行。两臂均完成新用户领券与核销。单号夹具保留正式样本量不足标记。[对照回执](raw/017-0/pair-03/single-request-check/control/component-review.json) · [故障组逐号记录](raw/017-0/pair-03/single-request-check/fault/a1/target-results.json) · [故障组原始回执](raw/017-0/pair-03/single-request-check/fault/a1/target-traces.jsonl)

## A2 无人重试时的预占巡检

[A2 配置](a2.toml)冻结同一活动 27,750 张、128 桶，复用 A1 的预热和混合负载。正式 120 秒每秒从 175 笔首次抢券中选 5 笔，另有每秒 10 笔核销。600 个原号各提交一次，首次真实预占后返回错误，客户端仅用 GET 观察。默认巡检自然到期，所有依赖继续正常工作。一场正式验收通过，600/600 个目标原号自然关闭并归还，末张券已由另一用户领取并核销。[017-2 正式验收](017-2.md)

| 文件 | 用途 |
| --- | --- |
| [experiment_a2.py](experiment_a2.py) | 展开计划、调度发流和只读取证、停止新增请求、归档现场 |
| [observe-inspection.lua](observe-inspection.lua) | 隔离 JAR 内按号记录预占、到期扫描和原子结清前后名额 |
| [a2_review.py](a2_review.py) | 独立复算每个原号、末张流转、库存、用户券和核销回执 |
| [test-a2-observer.lua](test-a2-observer.lua) | 用 Lua 5.1 内存替身验证实验脚本的原始返回、定向截断和名额前后值 |
| [test_a2.py](test_a2.py) | 使用合成 JAR、全量合成业务原件及单项反例离线验证 |

第一段要求 600 笔命中、600 次自然关闭、每号恰好归还一次。Redis 到期索引、独立主库零行和首次只读 GET 保存于 `windows.jsonl`，首次发流和所有后续 HTTP 回执分别保存于 `first.jsonl`、`checks.jsonl`。Redis 事件保留原操作、原子名额差值、归属、到期时间和清理结果，分别计算预占至归还及到期至归还耗时。每个原号允许观察 60 秒。出现异常时在 `issues.jsonl` 记录业务号和触发原因，保留后续已在途操作的结果及终场主库快照。

第一段核对后应剩 600 张。599 个新用户逐一领券，最后两名用户分别放弃末张及重新领取末张，全程在同一个活动和版本中操作。乙在占用期间收到 409 NO_QUOTA_AVAILABLE，归还后用同一个号领券，GET 查到自己的券后实际核销并查回。末张样本单列。各阶段的库存桶、申请状态、Redis 名额和索引数保存于 `points.jsonl`，尾段静置 30 秒再次核对。通过条件包括普通申请、核销、全场库存逐笔对账以及积压排空。

在 WSL 源码根目录运行以下离线入口。plan 使用已有 JAR 读取应用默认配置。test_a2 自行创建仅含配置和脚本的合成 JAR。

```sh
python3 -B eval/017-idempotency/experiment_a2.py plan
python3 -B eval/017-idempotency/test_a2.py
lua5.1 eval/017-idempotency/test-a2-observer.lua eval/017-idempotency/observe-inspection.lua src/main/resources/redis/reservations.lua
```

[A2 离线验收回执](raw/017-0/pair-08/task.log)记录 15 项 A2 Python 检查、Lua 5.1 内存探针检查、9 项 A1 离线回归及 139 项共用脚本测试通过，跳过 1 项 A1 真实组件联调。合成归档覆盖完整的 600 个目标及末张流转。此前离线检查暴露的计划输出目录冲突和测试替身返回值不可序列化均已修复。正式场的命中数、时延与期末对账见 [017-2](017-2.md)。

正式场另行授权后，先预览并同步源码、构建当前应用 JAR，再在 WSL 用以下入口开启单场。启动器在 tmux 内持有源码锁，任务退出后用 collect 回收到 017-2。归档目录中的 report 可用 review 离线复核，缺证、超时、业务差异均返回非零。

```sh
scripts/remote-test/start-job.sh a2 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/017-idempotency/experiment_a2.py run
python3 -B eval/017-idempotency/experiment_a2.py review --out eval/017-idempotency/raw/017-2/pair-01/report
```
