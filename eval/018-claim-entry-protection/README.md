# 018 抢券入口主库读保护

本批以真实 HTTP、MySQL、Redis 和 RocketMQ 验证入口读保护、过滤器重建和暂停恢复。组件用例构造指定时序，容量指标留给独立负载试验。

| 场景 | 检查方式 |
| --- | --- |
| 热活动全新号、令牌耗尽 | 在实际执行的两个 MyBatis 语句上计数。普通 POST 返回 BUSY，新号 GET 返回 404，申请和活动前置点查均为零。 |
| 误判 | 在真实位图设置目标 UUID 的六个位，在同样的令牌余额下 POST 多一次原号点查，活动点查仍为零，库存名额保持原值。 |
| 缺键与重建 | 占住跨进程租约并移除就绪位图，GET、核实 POST 等待到期时均未逐号查库。接手恢复已结清原号、历史 CLOSED 和仅在 Redis 的原号。 |
| 重建竞态 | 过期持有者追加和发布均被拒绝。扫描完在途集合后新建的预占出现在最终位图。旧进程标识不能授权使用位图。 |
| 无法访问 Redis | 暂停真实 Redis 接收命令，已受理原号通过 GET 和核实 POST 查到原券。独立用例核对额度耗尽与 GET 预留并发。 |
| 暂停与离线 | Lua 已停占、Java 丢失回执后，同版无法新占，可信旧占用可以补受理。恢复任务按持久意图确认。持久快照恢复后核对实际进程及旧版封版。上批末张和单券扣减用例一并复验。 |

SQL 计数和恢复步骤见 [HTTP 组件用例](../../src/test/java/com/voucherx/claim/ClaimDeliveryIT.java)、[租约竞态用例](../../src/test/java/com/voucherx/reservation/RedisRateLimitIT.java)及[回退预算用例](../../src/test/java/com/voucherx/claim/ClaimEntryReadsTest.java)。既有定向末张联调见 [017-3](../017-idempotency/017-3.md)。

## 执行回执

- [首次回归](raw/018-1/task.log)记录两个 Flyway 迁移数量断言和一个故障夹具的检查失败。首次建位图已会主动撤销旧进程绑定，模拟绑定不一致的用例先建好位图后再独立制造故障。
- [修复后回归](raw/018-2/task.log)通过 34 项单元和 95 项组件测试。
- [加入租约与故障预算后的回归](raw/018-3/task.log)通过 35 项单元和 96 项组件测试。017 离线脚本通过 25 项，两个需显式启用真实中间件的联调用例另计。
- [最终源码全量验收](raw/018-4/task.log)执行 WSL 的 `mvn -B clean verify`，35 项单元和 96 项组件测试全部通过，零跳过。抢券交付 33 项，Redis 脚本 3 项。故障夹具还验证了 257 笔历史 CLOSED 的最后一页，以及 Redis 未确认停占时主库保留待办。
- [017 真实中间件联调复验](raw/018-5/task.log)显式启用两个组件开关后，27 项全部通过。A1 单号对照和回执截断各通过 1 个目标，截断组恢复命中 1 次。A2 定向联调中，两笔目标都在预占后丢失回执且没有客户端重提，用户 2 最终领到自己预占的末张券。热活动阶段库存依次为 2、1、1、0、0、0，独立恢复活动发券与核销的券号一致。[A1 故障回执](raw/018-5/single-request-check/fault/component-review.json) · [A2 两张券回执](raw/018-5/two-coupon-check/component-review.json)
- 开放重建参数后的首次回归遇到 WSL 时钟回拨，发号器拒绝创建活动，18 项抢券交付用例失败。[首次日志](raw/018-6/task.log)
- 同一份源码临时暂停 WSL 校时后复验，14 项 TOML 配置测试、35 项 Java 单元测试及 96 项组件测试全部通过，校时已恢复。用例核对前台等待 3 秒、历史原号按 32 条分页、旧绑定按 1 条分页，以及 Redis 实际接收的扫描提示 7 和认领、续约的 TTL。[完整回执](raw/018-7/task.log)

新版 A2 正式混合负载已通过 600 笔原号巡检发券验收。单实例每秒 1,000 个全新号的容量对照已完成。[017-4 正式验收](../017-idempotency/017-4.md) · [018-8 容量结果](018-8.md)

## D1 单热门活动入口读容量对照

一对包含旧版 `30181ad` 和新版 `eefa5bd` 各一场。两版在独立临时中间件上重放同一组用户、申请号和相对到达时刻。活动有 10 万张券、128 桶，换桶预算 16。固定令牌 210/s，积压硬保护 500，发券并发 18，普通池 32/40、核销池 0/4，补发间隔 500ms、每批 64 笔。两版使用相同的 CPU 分组、HTTP 长连接和真实鉴权逻辑。测试凭据在建索引前一次展开，正式用户、预热用户、开场和恢复探针用户互相独立。

| 入口 | 用途 |
| --- | --- |
| [sync-d1-inputs.sh](sync-d1-inputs.sh) · [d1_build.py](d1_build.py) | 从主工作区导出两版固定源码，校验摘要，在 WSL 临时目录插入探针并构建，记录源码及制品摘要 |
| [D1ReadProbe.java](D1ReadProbe.java) | 按原号记录提交服务入口、过滤器与活动路由结果、真正下发的两类 MyBatis 查询，以及 Lua 令牌余额不足的结果 |
| [d1.py](d1.py) | 展开计划、执行一对、校验配置与探针阳性对照、采集回执及普通池指标、停压后排空并以新用户领券核销 |
| [d1_review.py](d1_review.py) | 从原始请求、SQL 时间戳及 MySQL 快照，复算每万实发的前置读、两类尾延迟、普通池借用等待及业务对账 |
| [D1ProbeCheck.java](D1ProbeCheck.java) · [test_d1.py](test_d1.py) | 离线检查实际 MyBatis 处理器和 JDBC 替身、计量归属、漏发或错券反例，以及合成配对归档 |

首笔冷活动提交和同号查回分别校准活动读和申请读探针。预热 45 秒 × 50/s、45 秒 × 100/s，等待已受理申请排空，单列库存基线。新版在正式段前核对位图长度、就绪进程和热路由绑定。正式段仅有 120 秒 × 1,000/s 的全新 POST，每个账号、原号只发送一次。两场分别记录计划、实发、服务入口、令牌耗尽以及新版可信阴性且路由命中的次数。每万笔前置读以实际发出的 POST 作分母，SQL 每秒数按真实语句时刻统计。HTTP 延迟从客户端实际起发到回包，普通池等待报告借用耗时均值、等待者采样峰值与超时数。普通池窗口覆盖全部正式请求返回。文件中的 `guard` 表示积压许可未放行，`token` 表示 Lua 令牌耗尽。

发生器沿用 100ms 迟发预算，漏发、两场逻辑计划不同、入口计量缺失或校准未覆盖两类点查，均保留原件并标记无效。成功受理逐号核对 MySQL 的成功申请、同账号同活动来源券和库存净扣减。对未知回执执行原号 GET，停压后核对 MySQL 待发、Redis 在途和 MQ 位点。恢复探针用另一合格账号从本场活动剩余库存领券，核销并按商家原号查回。首场业务违规或无效时保留现场回执并停止配对。两场业务与计量均通过后才计算配对差值。

WSL 持锁完成两版构建、真实 MyBatis 处理器与 JDBC 替身检查、6 项合成数据验收。两版各展开 6,750 笔预热和 120,000 笔正式请求，计划摘要均为 `d072dcfe5d72bc11d62a15f5192038778f4ad8e0c435745eb900e5ef3aef916e`。018-0 归档设施回执，018-8 收录四对有效试次，两种执行顺序各两对。[构建日志](raw/018-0/pair-01/task.log) · [最终设施检查](raw/018-0/pair-02/task.log) · [两版制品摘要](raw/018-0/pair-02/build.json)

### 使用

在主工作区预览并应用常规源码同步，再执行 `eval/018-claim-entry-protection/sync-d1-inputs.sh` 同步冻结的两个历史源码包。WSL 上从副本根目录运行下列设施检查。构建目标采用新目录，重复使用已验收的制品时可直接执行 plan 和离线检查。

```sh
scripts/remote-test/start-job.sh d1-facility bash -ec '
  cd eval/018-claim-entry-protection
  state="$HOME/voucherx-runner/state/d1"
  python3 -B d1.py build "$state/sources" "$state/build-v1"
  python3 -B d1.py plan "$state/build-v1"
  python3 -B test_d1.py probe "$state/build-v1/old.jar" "$state/build-v1/current.jar"
  python3 -B -m unittest -v test_d1
'
```

获准实测后，WSL 的正式入口如下。单场有效性回执位于 `report/{old,current}/result.json`，配对回执在 `report/result.json`。主机使用 `scripts/remote-test/collect.sh JOB 018-claim-entry-protection 018-8 pair-01` 回收；离线复算入口为 `python3 -B eval/018-claim-entry-protection/d1.py review <归档目录>/report`。

```sh
scripts/remote-test/start-job.sh d1-pair scripts/remote-test/with-clock-sync-paused.sh bash -ec '
  python3 -B eval/018-claim-entry-protection/d1.py pair "$HOME/voucherx-runner/state/d1/build-v1" "$VOUCHERX_RESULT_DIR/report"
'
```

正式入口可传 `--first current` 先测新版，默认先测旧版。实际顺序记录在 `report/order.json`。

如果旧版已通过业务与计量验收且新版尚未启动，可对同一构建目录使用 `pair ... --resume <原试次的 report 目录>`。接跑前复算旧版回执和计划摘要，并核对制品。

## D3 整个 Redis 不可用时的主库回查压测

[018-9 单场结果](018-9.md)记录三路回执、入口 SQL、连接池、逐号对账及恢复探针。[018-10 单场结果](018-10.md)记录 1,500/s 档的实际供量、业务核对和恢复结果。[018-11 单场结果](018-11.md)记录 3,000/s 档的并发槽漏发、普通池排队、原号查回 P99 和恢复结果。

在 WSL 持锁运行 `python3 -B eval/018-claim-entry-protection/d3.py "$VOUCHERX_RESULT_DIR/report"`。入口从当前提交构建临时制品，旁路 GET 和 POST 的故障回查额度，记录熔断决策及实际 MyBatis 语句。只暂停本场独占的 Redis，正式窗口为 180 秒，默认每秒安排 500 笔全新 POST、25 笔本人已受理原号 GET 和 10 笔有效券首次核销。可传 `--post-rate 1500` 指定 1,500 笔新 POST/s，GET 和核销分别按指定速率的 5% 和 2% 生成。老用户在准备阶段取得真实受理回执并完成发券。12 笔校准 GET 单列。恢复后核对普通池、核销专池、主库快照、库存桶、MQ 位点及新用户完整业务探针。已回收数据可用 `d3_review.py <归档>/report` 离线复算。

使用 `--post-rate 3000 --seconds 60 --parallel` 运行 3,000/s 短时档。四个发流进程共用 256 的在途预算，正式运行前用本地 HTTP 回包服务校验三路完整供量。校验回执在 `report/driver-calibration.json`，正式逐秒统计在 `report/d3/driver-formal.json`。

在同一个 3,000/s 并行命令上加 `--bounded` 可以使用真实故障回查预算，POST/GET 各 200/s、各最多 8 笔同时回查。[018-12 有界结果](018-12.md)记录查库前拒绝、实际点查、两池观测、原号查询及核销回执。
