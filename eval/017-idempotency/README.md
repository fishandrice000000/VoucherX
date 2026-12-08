# 017 极端时序下的幂等与恢复

本系列验证回执丢失、同号重提和同账号换号等时序下，原申请、库存和用户券的一致性。

| 归档编号 | 场景 | 已有结果 | 原始回执 |
| --- | --- | --- | --- |
| 017-0 | A1、A2 实验设施验收 | A1 使用 `pair-01` 至 `pair-03`，A2 使用 `pair-04` 至 `pair-08`。两批最终检查均通过 | [A1 设施日志](raw/017-0/pair-03/task.log) · [A2 设施日志](raw/017-0/pair-08/task.log) |
| [017-1](017-1.md) | A1，客户端按原号核实 | 前两次执行保留在案，第三次取得一对有效正式场。故障组 600/600 个目标原号各领到一张券 | [有效配对回执](raw/017-1/pair-03/report/pair.json) |
| [017-2](017-2.md) | 历史 A2，用户离场后后台自然巡检 | 首场通过。600/600 个目标原号关闭并各归还一个名额，另一次末张转领和核销通过 | [单场验收回执](raw/017-2/pair-01/report/review.json) |
| [017-3](017-3.md) | 新版 A2 定向验收 | WSL 定向测试与真实两张券联调 | [两张券的故障窗口](raw/017-3/pair-04/two-coupon-check/a2/windows.jsonl) |
| [017-4](017-4.md) | 新版 A2 正式验收 | 前两轮各少发一笔，第三轮通过。故障组 600/600 个目标原号由巡检补受理并各发一张券，末张归原持有人，独立活动领券与核销通过 | [有效单场回执](raw/017-4/pair-03/report/review.json) |
| [017-5](017-5.md) | C1，MySQL 已受理而客户端丢失首次 202 | 单场 600/600 个目标号在待发时同号重提，各发一张券且各扣一份库存，独立领券和核销通过 | [单场回执](raw/017-5/report/result.json) |
| [017-6](017-6.md) | C2，待发时八路同号重提 | 单场 600/600 组实际重叠，4,800 次重提均返回待发，各原号只发一张券、扣一份库存 | [单场回执](raw/017-6/pair-02/report/result.json) |
| [017-7](017-7.md) | C3，同账号换号争末张 | 20/20 次换号均指回在途原号，两台设备均查回同一张券，换号零占位、零受理、零首投 | [单场回执](raw/017-7/report/result.json) |

## C1 受理回执丢失后同号重提

单场预热 90 秒，正式段 120 秒。每秒 175 笔抢券中固定选择 5 个目标原号，背景核销每秒 10 笔。目标首次 POST 由本地代理取得完整的上游 `202 PENDING`，随后关闭连接。客户端独立读取 MySQL 待发状态，再 GET 原号、普通 POST 原号。测试制品只在目标进入发券事务前等待，每笔最多 2.5 秒。客户端完成重提后放行，MQ 首投照常执行。待发和 MQ 积压排空后，独立账号用可用库存领券，实际核销并按原号查回。

| 文件 | 用途 |
| --- | --- |
| [c1.py](c1.py) | 制作临时 JAR、截断首次 HTTP 回执、采集主库窗口并执行单场 |
| [C1GrantProbe.java](C1GrantProbe.java) | 控制目标进入发券事务的时机，记录真实提交的扣桶 |
| [c1_review.py](c1_review.py) | 从原件复算计划、实发、截断、命中和业务结果 |
| [test_c1.py](test_c1.py) | 校验本地连接断开和窗口命中分母 |

同步并在 WSL 持锁构建后，先执行 `python3 -B eval/017-idempotency/test_c1.py` 和 `python3 -B eval/017-idempotency/c1.py plan`。实际评测用 `scripts/remote-test/start-job.sh c1 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/017-idempotency/c1.py run`。回收后用 `python3 -B eval/017-idempotency/c1.py review --out <归档目录>/report` 离线复算。

## C2 待发申请的八路同号重提

沿用 C1 的混合负载和发券取证。600 个目标各收到首次 `202 PENDING` 后查主库，再让 8 次普通 POST 在服务端入口汇合。探针记录业务入口收到与完成处理的单调时间，回执收齐后放行发券。逐号复算实际重叠区间、一次成功扣桶、来源券和原号查回。

| 文件 | 用途 |
| --- | --- |
| [c2.py](c2.py) | 并发发流、合成实验制品和回收端到端证据 |
| [C2RetryProbe.java](C2RetryProbe.java) | 在业务逻辑之前汇合 8 次同号重提并采集处理区间 |
| [c2_review.py](c2_review.py) | 根据服务端区间和逐笔回执复算实际命中 |
| [test_c2.py](test_c2.py) | 核验重叠区间及重试错误的判定 |

同步并在 WSL 持锁构建后，用 `python3 -B eval/017-idempotency/test_c2.py` 检查设施，用 `python3 -B eval/017-idempotency/c2.py plan` 展开计划。实际评测用 `scripts/remote-test/start-job.sh c2 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/017-idempotency/c2.py run`。回收后用 `python3 -B eval/017-idempotency/c2.py review --out <归档目录>/report` 离线复算。

## C3 同账号换号争末张

使用 20 个独立活动和目标账号。每个活动发行 128 张券、分 128 桶，先经过真实抢券发放 127 张。正式段轮到目标活动时，设备 A 用 R1 占住末张并正常收到 202。发券探针在事务前等待，同账号的设备 B 用 R2 普通提交。复算验证 R2 返回 R1、两台设备查回原券及 R2 未占位、未受理、未入 MQ。背景抢券和核销分别使用独立活动。

| 文件 | 用途 |
| --- | --- |
| [c3.py](c3.py) | 通过真实抢券准备末张，记录换号过程和前后快照 |
| [c3_review.py](c3_review.py) | 逐号校验末张时序、回执、库存和恢复 |
| [test_c3.py](test_c3.py) | 检查窗口命中与错误回执的复算 |

同步并在 WSL 持锁构建后，先用 `python3 -B eval/017-idempotency/test_c3.py` 验证设施，再用 `scripts/remote-test/start-job.sh c3 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/017-idempotency/c3.py run` 执行单场。归档后用 `python3 -B eval/017-idempotency/c3.py review --out <归档目录>/report` 离线复算。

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

## A2 无人重试时按原号发券

同一热门活动发行 27,751 张。预热 6,750 笔、稳态普通领取 20,400 笔和故障目标 600 笔共使用 27,750 张，留下独立的末张。稳态持续 120 秒，每秒 175 笔首次抢券中含 5 笔目标，另有每秒 10 笔核销。每个目标只发一次 POST。探针在原 Lua 首次成功扣名额后截断回执，独立读 Redis 和 MySQL，再用只读 GET 查终态。吞吐、时延和 600 笔的实际命中率须由正式场取得。[A2 配置](a2.toml)

| 文件 | 用途 |
| --- | --- |
| [experiment_a2.py](experiment_a2.py) | 构建隔离探针 JAR、生成固定计划、发流、独立取证及停止条件 |
| [observe-inspection.lua](observe-inspection.lua) | 保留原脚本结果，按号记录预占、到期扫描、原始到达时间和结清前后名额 |
| [a2_review.py](a2_review.py) | 分列计划、实发、截断、命中、主库已发券及逐号通过数，独立复算 |
| [test-a2-observer.lua](test-a2-observer.lua) | 用 Lua 5.1 内存替身核实探针 |
| [test_a2.py](test_a2.py) | 全量合成原件、反例和可选的真实两张券定向联调 |

**故障窗口。** 在首次到期前，逐号查到原持有人、全局归属、到期时间，主库中原号申请与来源券均为零，才计入命中。初次 HTTP 状态和实际发券另计。自然巡检、主库首次受理与发券、Redis 成功结清和最终 GET 的顺序必须成立。逐号比对 Redis 原始时间与 MySQL 到达时间、券的用户和来源申请号，成功结清时 Redis 名额保持原值。每个原号有 60 秒观察期。

**最后一张。** 甲独占末张时，乙收到 409 NO_QUOTA_AVAILABLE。最终只有甲能按自己的原号查到这张券，热门活动的库存桶合计与可抢数均为零。随后另发一个有一张库存的活动，第三位从未领券的用户正常领取，商家用这张有效券核销并查回。静置 30 秒后复核库存、申请、占用和核销回执。

`first.jsonl` 保存首次发流，`windows.jsonl` 保存独立查询，`redis-events.json` 保存 Lua 事件，`checks.jsonl` 保存后续 HTTP 回执。`points.jsonl` 和 `database.json` 提供阶段库存与来源券，`issues.jsonl` 记录停止原因。正式判定须核对归档的计划、实际生效配置和全部业务原件。

在 WSL 当前构建的 JAR 上运行下列定向入口。真实组件模式仅使用两张热门活动库存。

```sh
python3 -B eval/017-idempotency/experiment_a2.py plan
python3 -B eval/017-idempotency/test_a2.py
VOUCHERX_A2_COMPONENT=1 python3 -B eval/017-idempotency/test_a2.py TwoCouponComponentTest
lua5.1 eval/017-idempotency/test-a2-observer.lua eval/017-idempotency/observe-inspection.lua src/main/resources/redis/reservations.lua
```

新版正式场使用持锁入口。回收、实际生效配置和本轮结果见 [017-4](017-4.md)。在仓库根目录用 `experiment_a2.py review --out <归档的 report 目录>` 离线复算。历史 A2 的封版源码与判定见 `aaaab54`，结果保存在 [017-2](017-2.md)。

```sh
scripts/remote-test/start-job.sh a2 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/017-idempotency/experiment_a2.py run
```
