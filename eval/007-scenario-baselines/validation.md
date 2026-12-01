# 007 入口准备验证

2026-12-01 在 WSL runner 完成通用场景入口的离线验证，任务为 `vx007-entry-validation-20261201T112048Z-5SmRHN`，实际退出码 **0**。本次未启动业务容器、发压或四个新场景的性能探索。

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

本次复用006已有应用制品，没有修改Java源码或重新构建应用。JAR SHA-256为 `decf969fb781f09759f3acace6ddb029ada7f8a342c742f4a3bac69ab1068718`；175模板保持逻辑请求SHA-256 `ab1047110ab17d1573523f7548d15e61593042543622d00db9cb43653d2c6677`。新场景的真实性能、CPU区间和恢复表现仍待后续实测。

## 验证回执

使用远程回收入口取回后，准备阶段的原始输出保存在Git忽略的 `.raw-entry-validation/`，正式压测的 `raw/` 路径尚未占用。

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
