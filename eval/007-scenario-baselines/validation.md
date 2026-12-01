# 007 入口准备验证

2026-12-01 在 WSL runner 完成通用场景入口的离线验证，任务为 `vx007-entry-validation-20261201T112048Z-5SmRHN`，实际退出码 **0**。该准备任务仅验证入口。

| 检查 | 实际结果 |
| --- | --- |
| Python 评测测试 | `python3 -B -m unittest discover -s scripts/eval -v`，**111 项全部通过** |
| 远程包装脚本语法 | `bash -n scripts/remote-test/run-capacity.sh` 通过 |
| 场景目录 | 直接入口及 WSL 包装入口均列出相同的五个场景；列出目录不需要 JAR 或输出目录 |
| 单选 | 五个场景分别完成预览；各自有效配置与整份配置预览一致，60 s 静置保留 |
| 多选及重复 | 开场突发与热点背景两个场景按配置顺序交错五次，10 个计划试次，静置仍为60 s |
| 默认与全部选择 | 默认仅四个新候选；显式全部选择包含五类，175 不会隐式重跑 |
| 旧175路径 | 原006追加配置与新175模板的负载、夹具及逻辑请求哈希完全一致 |
| 时长与预算 | 五类含预热时长为270／270／350／510／410 s；最长场景账号预算为75,100 |
| 预览副作用 | 所有预览均未创建指定输出目录；没有执行实际请求 |

测试覆盖场景选择与批次规则、阶段边界和活动绝对速率、跨阶段终态、前段遗留产出、快速拒绝与依赖异常区分、恢复开始与确认两个时刻、采样缺口、未确认条件、CPU目标、冻结配置以及五轮资格。业务失败不能通过追加有效轮掩盖；worker实际配置与父进程计划不一致时不能通过冻结检查。

本次复用006已有应用制品，没有修改Java源码或重新构建应用。JAR SHA-256为 `decf969fb781f09759f3acace6ddb029ada7f8a342c742f4a3bac69ab1068718`；175模板保持逻辑请求SHA-256 `ab1047110ab17d1573523f7548d15e61593042543622d00db9cb43653d2c6677`。各场景的 CPU、延迟和恢复实测见本目录索引。

## 验证回执

使用远程回收入口取回后，准备阶段的原始输出保存在Git忽略的 `.raw-entry-validation/`，正式压测回执保存在 `raw/`。

| 回执 | 内容 |
| --- | --- |
| [验证摘要](.raw-entry-validation/validation.json) | 场景数量、选择顺序、静置与旧计划一致性断言 |
| [测试日志](.raw-entry-validation/unit-tests.log) | 111项逐项结果 |
| [任务日志](.raw-entry-validation/task.log) | WSL任务起点、来源工作区、检查结果 |
| [退出码](.raw-entry-validation/exit.status) | 实际退出码0 |
| [目录清单](.raw-entry-validation/catalog.json) | 五个场景声明 |
| [默认预览](.raw-entry-validation/default-preview.json) | 四个新候选及完整生效配置 |
| [多选预览](.raw-entry-validation/selected-preview.json) | 两场景各重复五次 |
| [全部预览](.raw-entry-validation/all-preview.json) | 显式五场景计划 |
| [旧175预览](.raw-entry-validation/legacy-preview.json) | 原006配置的展开结果 |
| [制品摘要](.raw-entry-validation/artifact-check.txt) | 复用的JAR摘要 |

## 有界执行控制器验证

2026-12-01 在 WSL 完成任务 `vx007-controller-final-validation-20261201T120246Z-lJANFB`，实际退出码 0。原有评测测试 111 项通过，新增控制器测试 12 项通过；六组派生配置均经通用入口解析，包括最低轻段、最高峰值、最长重复峰值、双活动分配及三轮低段校准。该验证没有启动业务容器或发压。

控制器测试覆盖 200–400 的搜索边界、一次 25 档细化、继承 275/325 档的搜索、有效失败不可替换、混合配置与正确性失败阻断、硬错误不可作为计量补测、五个通过轮仍不能掩盖批次异常退出、已完成组不重放，以及每编号最多两次显式补测。恢复参考从完整低段原始采样提取最大 PENDING，排除预热并校验采样有效期；同时记录文件摘要、窗口边界与最大值对应时刻。

| 回执 | 内容 |
| --- | --- |
| [任务日志](.raw-controller-validation/task.log) | 来源状态与配置检查结果 |
| [退出码](.raw-controller-validation/exit.status) | 实际退出码 0 |
| [既有测试](.raw-controller-validation/eval-tests.log) | 111 项通过 |
| [控制器测试](.raw-controller-validation/controller-tests.log) | 12 项通过 |
| [边界配置与制品摘要](.raw-controller-validation/configuration-check.json) | 六组派生计划、预算、逻辑摘要及复用制品 SHA-256 |
| [执行策略](.raw-controller-validation/plan.json) | 搜索、确认与补测上限 |


## 按偏差调整负载的验证

WSL 在独立校验目录运行了更新后的 14 项控制器测试，全部通过。覆盖多峰中局部超限、重复延迟指标去重、CPU 百分点缺口、上下界内细分、不重复已测档、正式组未复现时重新选档、恢复窗口以及同一冻结组的五轮确认。

使用已完成的 007-3 原始回执离线计算，255/s 的第三个峰入口 P99 比 150 ms 高 41.97 ms，其他两个峰通过。结合 205/s 业务通过但三峰 CPU 不足的回执，得出下一档 250/s。另用 007-2 回执校验偏差分档：260/s 终态 P99 为 513.07 ms，建议下调 5/s；300/s 终态 P99 为 1828.41 ms，建议下调 25/s。这两条是同一新规则的离线重放，007-2 的实际调档顺序有独立回执。


针对后续调档增加最近档位及正式组失败频次的回归检查，WSL 控制器测试共 16 项，全部通过。007-3 的 250/s 正式首轮第三峰入口 P99 为 237.42 ms。用这一份回执单独演算时，下一档从 250/s 降 10/s。合成的五轮夹具保留这份失败、其余四轮通过时，从 250/s 降 5/s。两种情况下业务失败均保留。实际选档使用完整正式组，205/s 的诊断数据仅提供下界。

## 10% 相对容差与实测验证

WSL 的稳态入口测试 112 项、007 编排器测试 16 项全部通过。覆盖 7 笔积压的实际边界 7.7、CPU 均值下限 76.5%、阶段发券下限 149.625 TPS、核销成功率下限 89.1%、降流后 11 秒的恢复起点边界，以及重放时只换算一次。250/s 五轮的原始数据用新门槛独立回放，三轮同时通过业务和场景判定。[回放结果](raw/tolerance-10-245/replay250/summary.json)

最终版稳态入口 113 项、007 编排器 17 项测试全部通过。[测试回执](raw/validation/vx007-cap8-tests-20261201T173720Z-LZPZbA/task.log)

007-3 的最终整数上限为 8，另以同一套规则复算 245/s 和 250/s 的完整归档，逐轮核对原始 CPU、延迟、核销成功率、限流和实际负载。[统一评分回执](raw/pending8-review/summary.json)

原门槛共复算 27 个完整试次和 128 个阶段 CPU 均值及峰值，核对 15 份配置。试次清理至下一轮写入计划的最短间隔 60.193 秒。上轮停发至下一轮起发为 142.00–299.30 秒，包含排空、清理、静置和部署。外层压测任务退出码为 143，离线校验退出码为 0。[逐轮核验](raw/validation/recount-checks.json) · [间隔回执](raw/validation/intervals.json) · [环境收尾](raw/validation/host-completion.json)

245/s 新门槛共复算 6 个完整试次和 48 个阶段 CPU 均值及峰值，核对 2 份配置。试次清理至下一轮写入计划的最短间隔 60.366 秒。上轮停发至下一轮起发为 171.79–180.13 秒，包含排空、清理、静置和部署。外层压测任务退出码为 0，离线校验退出码为 0。[逐轮核验](raw/tolerance-10-245/validation/recount-checks.json) · [间隔回执](raw/tolerance-10-245/validation/intervals.json) · [环境收尾](raw/tolerance-10-245/validation/host-completion.json)

双活动新门槛共复算 9 个完整试次和 36 个阶段 CPU 均值及峰值，核对 4 份配置。试次清理至下一轮写入计划的最短间隔 60.191 秒。上轮停发至下一轮起发为 142.18–159.43 秒，包含排空、清理、静置和部署。外层压测任务退出码为 143，离线校验退出码为 0。[逐轮核验](raw/tolerance-10-ab/validation/recount-checks.json) · [间隔回执](raw/tolerance-10-ab/validation/intervals.json) · [环境收尾](raw/tolerance-10-ab/validation/host-completion.json)

007-4 的正式五轮统一按恢复积压上限 8 笔复算。逐轮核对原始 CPU、延迟、核销成功率、限流和实际负载。[双活动复核回执](raw/pending8-ab-review/summary.json)
