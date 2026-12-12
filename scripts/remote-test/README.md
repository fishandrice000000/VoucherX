# WSL 远程测试

在 thinkpad-server 的 VoucherX 仓库执行同步和归档，在 WSL 的 `~/voucherx-runner/src` 执行构建、测试和评测。默认 SSH 别名为 `voucherx-runner`，可用 `VOUCHERX_RUNNER_SSH` 为同步和归档指定其他别名。WSL 的 `state/` 提供运行配置和隔离部署，`results/` 保存任务输出。

## 同步和启动

```bash
scripts/remote-test/sync-voucherx.sh --preview
# 核对删除清单，等编辑稳定后执行。
scripts/remote-test/sync-voucherx.sh --apply
ssh voucherx-runner 'cd ~/voucherx-runner/src && git status --short --branch && git rev-parse HEAD'
```

[同步工具](sync-voucherx.sh)使用远程源码锁，保留 WSL 的运行配置与报告。同步预览会列出旧浅检出 Git 对象包和移除的源码路径。源端 `docs/` 和 `eval/*/raw/` 留在本地。

```bash
# WSL 有相应 CPU 分组时，运行低负载冒烟。
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh scripts/eval/remote-smoke.toml'

# 在同一锁下运行 Maven 单元与组件测试。
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/start-job.sh verify mvn -B clean verify'
```

[容量任务](run-capacity.sh)接收 WSL 上的 TOML 路径及可选的后续 CLI 参数，保存输入文件，运行 Python 测试、打包并执行评测。TOML 中相对的 JAR 和 Agent 路径以原文件所在目录解析。[通用压测使用说明](../eval/usage.md)列出参数、批次顺序、静置和结果判读；[评测目录](../eval/README.md)保留旧场景说明。

包含 `[measurement]` 的容量配置使用通用稳态路径。一个批次只启动一个 tmux 任务，整批测试、构建一次并冻结软件制品，全程持有源码锁。内部各试次使用独立子进程和环境，保留独立日志及实际退出码；试次退出并完成清理后，按 `batch.cooldown_seconds` 静置。006 探索配置使用 60 秒。

```bash
# 预览需要已有 JAR；不构建、不创建中间件、不发压。
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/006-cpu-operating-range/exploration.toml --dry-run'

# 正式运行整批；--round smoke 可选择只执行冒烟模板。
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/006-cpu-operating-range/exploration.toml'
```

[007 场景目录](../../eval/007-scenario-baselines/README.md)提供五个可选定义，默认批次只选择四个新候选；已有 175+10 场景仅在显式选择时重跑。场景列表与候选计划可先只读检查：

```bash
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml --list-scenarios'
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml --scenario opening-burst --dry-run'
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml --scenario light-medium --scenario hotspot-background --dry-run'
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-capacity.sh eval/007-scenario-baselines/candidates.toml --all-scenarios --dry-run'
```

`--list-scenarios` 不构建或发压；`--dry-run` 需要已有 JAR／Agent。可重复 `--scenario` 与 `--all-scenarios` 均透传到入口并保留原批次重复次数、60 s 静置及无效处理预算；执行时仍只有一个持锁任务。007 候选的 `repeat=1` 用于探索，未冻结参数不能标记新基线，正式确认要求每场景五个有效轮全部通过。

007 本轮的探索、校准和确认使用 [execute.py](../../eval/007-scenario-baselines/execute.py) 在一个总任务中编排。先只读查看有界计划：

```bash
ssh voucherx-runner 'cd ~/voucherx-runner/src && python3 -B eval/007-scenario-baselines/execute.py plan --template eval/007-scenario-baselines/candidates.toml'
```

执行通过 `start-job.sh vx007 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/007-scenario-baselines/execute.py run ...` 启动，复用并冻结已有 JAR／Agent，全程持锁并管理校时，不重新构建。子批次之间也静置 60 s；无效轮立即暂停，排查后显式恢复。完整启动、恢复与 `raw/007-X/` 分类归档步骤见 [007 本轮执行说明](../../eval/007-scenario-baselines/README.md#本轮执行与恢复)。

批次内部不再次调用 `start-job.sh` 或 `run-capacity.sh`，以免嵌套争抢源码锁或重新构建。CPU 目标未命中、业务门槛未通过及计量无效分别写入回执，任务退出码不能代替业务结论。时钟或发生器计量异常需要排查时，查看报告目录的 `attention.json` 和任务日志，再按使用说明处理。

专用 WSL 主机采用常驻关闭校时。为两个发行版分别执行 `systemctl mask --now systemd-timesyncd.service`，安装[TimeSync 设备规则](90-voucherx-wsl-timesync.rules)到 `/etc/udev/rules.d/`，执行 `udevadm control --reload` 后，对该规则所列 class_id 的 VMBus 设备执行 `udevadm trigger --action=add --settle /sys/bus/vmbus/devices/<设备号>`。脚本以普通用户验证和执行评测。已停用的 NTP 在任务结束后继续停用。两个发行版共享内核，规则在启动和设备重新出现时解绑专用 TimeSync 通道；网络、存储和普通时钟源各用原驱动。以服务 `inactive/masked`、该设备无 `driver` 链接且 `driver_override` 为 `voucherx-no-timesync` 验证。系统启动时仍需初始化时间，评测继续核对实时时钟与单调时钟的差值。[任务包装器](with-clock-sync-paused.sh)

恢复时先在两个发行版移除上述规则并重载 udev，在共享设备的 `driver_override` 写入空行，将设备号写入 `/sys/bus/vmbus/drivers_probe`。对需要 NTP 的发行版执行 `systemctl unmask systemd-timesyncd.service` 和 `systemctl enable --now systemd-timesyncd.service`。

脚本经 `wsl.exe` 在当前发行版创建一个临时 systemd 服务，只负责校时的停止和恢复。临时服务跟随评测进程的寿命，评测失败或被强制终止时也会触发恢复。优先使用 `VOUCHERX_WSL_DISTRO` 或 `WSL_DISTRO_NAME` 指定发行版，SSH 会话缺少两项时使用 `Ubuntu-thinkpad-server-backup`。服务的开机启用设置沿用原值。

[业务演练](run-business.sh)从调用者提供的独立 Compose 目录读取运行配置。先按根 README 启动该部署的中间件和发券主题，再传入目录、Compose 项目名和可用的回环应用端口。演练会在该隔离库写入演练账号及业务数据，生成本次临时令牌，运行根 README 的领券、发券与核销流程，留下独立主库核对。结束时关闭此次启动的 JVM。

```bash
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/run-business.sh "$HOME/voucherx-runner/state/first-round" voucherx-runner-drill 18080'
```

[任务启动器](start-job.sh)返回唯一任务名。tmux 作业持有源码锁，记录 `task.log`、`boot.id` 和实际 `exit.status`，锁冲突返回 `75`。SSH 中断后可用 `ssh voucherx-runner 'tmux list-sessions'` 找回原任务。

## 编号归档

在 thinkpad-server 查看结果并回收。将下列 `JOB` 设为启动时返回的任务名。

```bash
ssh voucherx-runner "tail -n 60 ~/voucherx-runner/results/$JOB/task.log"
ssh voucherx-runner "cat ~/voucherx-runner/results/$JOB/exit.status"
scripts/remote-test/collect.sh "$JOB" 002-capacity-smoke
```

[回收脚本](collect.sh)检验退出记录后保存到编号目录的 `raw/`，保留成功和失败的任务证据。编号先查[评测结果索引](../../eval/README.md)。

同一编号包含多个子批次时，第三个参数指定子批次号。例如 `scripts/remote-test/collect.sh "$JOB" 008-consumer-concurrency 008-2` 写入 `eval/008-consumer-concurrency/raw/008-2/`。目标目录已存在时，脚本保留归档并退出。

配对实验可用第四个参数指定独立的配对或补跑目录，例如 `scripts/remote-test/collect.sh "$JOB" 012-claim-entry-latency 012-2 pair-01`。补跑名称如 `pair-01-supplement-diagnostic-01`。同一配对的原件和补跑件分别保留。[012 归档与复核](../../eval/012-claim-entry-latency/012-2.md)

## BeThere 部署

票务应用复用同一 WSL 源码目录。部署配置使用 `~/voucherx-runner/state/bethere/`，Compose 项目使用 `bethere`。[票务启动方式与 API](../../README.md)提供独立端口、建表和发布入口。上文的券版演练与容量脚本按原归档提交使用。

[票务 JVM 启动器](run-bethere.sh)读取该目录的外部配置，默认监听 18089。首次启动时在私有状态目录创建签名密钥，后续启动复用，并通过平台进程环境传递。

[单笔功能冒烟](bethere-smoke.py)通过任务启动器运行，使用票务库的主办方 901 和观众 902，在独立部署目录保存本轮的购票原号及发布配置。先按[控制面说明](../../mock-channel/README.md#评测控制面)启用私有凭据。在任务进程内从部署的 `BETHERE_MOCK_ENV_FILE` 载入相同凭据，默认访问本机 18090。部署另设渠道端口时，在同一私有文件提供 `BETHERE_MOCK_OBSERVATION_URL`。

```bash
mock_env="$HOME/voucherx-runner/state/bethere/mock.env"
scripts/remote-test/start-job.sh bt-smoke bash -ec '
  source "$1"
  export BETHERE_MOCK_OBSERVATION_TOKEN="${BETHERE_MOCK_OBSERVATIONTOKEN:?}"
  export BETHERE_MOCK_OBSERVATION_URL
  exec python3 scripts/remote-test/bethere-smoke.py
' bethere-smoke "$mock_env"
```

渠道 Mock 的 Docker 构建上下文为独立 Maven 工程 `mock-channel/`。在 WSL 先打包该工程，再按[票务启动说明](../../README.md)启动平台 MySQL 和独立 Mock。

单笔冒烟按 5 秒用户付款时限验收到 `attemptStatus=PAID`。接受 DIRECT 或 NOTICE 收款来源，独立验证渠道收到回调应答、平台已入库通知最终处理完成及平台和独立渠道交易一致。单笔冒烟先回读 Broker 实际刷盘类型，在 WSL 启动并关闭一次平台 JVM。购票收到 202 时核对凭据，并在原号 GET 带回。同一 Mock 进程内重复运行可复核原收款、原票及验票回执。Mock 重启清空独立账本，须使用新夹具和独立部署。每次的 `ledger/verification.json` 保存逐笔裁决、资金和库存，`ledger/deployment.json` 保存平台 Flyway、渠道启动号、进程实际 CPU 掩码及启动预算。

票务验收结果按独立编号回收。例如 `scripts/remote-test/collect.sh "$JOB" bt-001-checkin bt-001-1` 写入 `eval/bt-001-checkin/raw/bt-001-1/`。回收要求任务日志及实际退出码齐全。只有实际试次产生后才在评测索引登记编号。[票务驱动、采集和逐单核对](../eval/README.md#bethere-购票驱动与账实核对)

## 票务性能实验设施

[启动试次](run-bt-experiment.sh)在已有 tmux 源码锁下使用[独立 Compose 部署](bt-compose.yaml)。[状态、回收与复算](bt_archive.py)支持单场和整批，冒烟回收至本地 tmp。[十批复测操作手册](../eval/bethere-experiments.md)列出从干净检出展开计划、预跑、正式场、定向场和补跑的命令。

新基线系列和 BeThere 批次的预跑、正式、定向与补跑使用平台 MySQL redo 容量 256 MiB（268435456 字节）。运行器仅在本场生成的独立 Compose 项目中设置 `innodb_redo_log_capacity`。发流前核对声明值、实际扩缩后的容量、独立库卷和提交持久性设置。回执保存为 `mysql-redo.json`，`runtime.json` 记录请求值。回读不符时本场退出。批次的接线冒烟沿用镜像默认值。

新计划按[票务购票流量](../eval/bethere-experiments.md#选批与选场)折半。协调器将购票步长保存在检查点，已有全量试次的目录保留给原版本和离线统计，新负载使用独立目录。

[设施验收](verify-bt-facilities.sh)运行离线矩阵、评分和组件测试。新计划的用户付款客户端预算 5 秒、其他请求 4 秒。启动回执核对平台 5 秒付款预算和 512 个跟随订阅位置，运行回执保存发生器预算。[整套协调器](bt_campaign.py)管理 40 场正式矩阵的执行、暂停、旧检查点转换和编号回收。[整套启动脚本](launch-bt-campaign.sh)组合 [Windows 电源工具](bt_windows.py)和[本场电源请求](bt_windows_guard.ps1)。部署、线端和原件分别由[实验模板](bt-compose.yaml)、[健康吞吐双向直连接线](bt-compose-direct.yaml)、[协议代理](bt_proxy.py)、[运行采样](bt_observe.py)和[独立队列读取](BtTopicEvidence.java)提供。

电源工具的 `wait-hibernate` 读取已保存的任务回执，等待约定时刻过后连续观察 Windows SSH 端口离线。该回执供监控会话在本地统计前核对。

单笔冒烟可设 `BETHERE_SMOKE_FRESH=1` 将新原号留在该作业目录，`BETHERE_SMOKE_PROJECT` 指向本次创建的独立票务 Compose 项目。代理的 HTTP 转发线程上限默认 96，生效配置写入 `proxy.ready` 和 `runtime.json`。消费资源与平台 CPU 专项的单场启动参数及采集口径见[消费资源专项](../eval/bethere-experiments.md#消费资源专项)。

专项每秒从只读控制面采集 `mock-ledger.jsonl`，核验本场启动号、回调状态和堆用量。排空后导出 `channel-memory.json`、`channel-transport.json`、归一化 `channel.json` 及独立时钟边界，随后销毁容器。旧场继续核对 `mock-pool.jsonl` 与渠道 MySQL 的连接数。运行器 `--mock-pay-delay MIN_MS MAX_MS` 可显式设置本轮独立付款模拟延时。

普通池分流使用 `--consumer-profile split32`，默认购票／付款／回调分别 24／96／32，最小空闲 6／12／4。锁票、出票线程和连接可分别由 `--lock-order-resources`、`--issue-ticket-resources` 覆盖。平台 MySQL 默认留出六池总上限之外的 36 个连接。需要与历史特定值对齐时使用 `--platform-mysql-max-connections`，运行器从数据库回读实际值。

统一收款专项选择 bt-002 健康固定侧正式第 1 场。使用 `--purchase-load-percent 75 --fixed-admission-rate 150` 展开原 VX 冻结购票的四取三并固定入口令牌补充速率。每阶段重新计数，保持原号、原账号和时间。完整复跑命令及证据见[统一收款专项](../eval/bethere-experiments.md#统一收款与支付事件专项)。旧的收款消费组预算与通知漏投侧由原制品和脚本重现。

现行试次使用单 Broker 同步刷盘受理和 `ticket_order` 裁决。每场生成私有签名密钥和同步刷盘配置，发压前核对 Broker 实际值及应用启动回读。回收原件含刷盘回读、完整申请属性存在标记、凭证收发标记、终态裁决、死信恢复台账、支付发件箱、事件正文和支付履约排空。[Broker 同步刷盘受理专项](../eval/bethere-experiments.md#broker-同步刷盘受理专项)

历史购票合批对照按归档离线复算。历史锁票漏首投侧和依赖独立待锁申请的定向夹具需使用原版本复现。

## BeThere 性能基线

[基线逐场入口](bt_capacity.py)冻结当前试次并按子批次编号启动、查询、回收和复算。基线使用现有 WSL 源码锁、tmux 和校时包装。新系列的静置和付款观察各 30 秒，历史回放与原始计划一致，详见[试次准备与回收](../eval/bethere-capacity-baseline.md#试次准备与回收)。可以使用独立检查点从 150/s 恒定新购票直接摸底，操作见[性能基线手册](../eval/bethere-capacity-baseline.md)，原件按[基线索引](../../eval/bt-000-capacity-baseline/README.md)登记。

[制品管理](bt_capacity_artifacts.py)在同系列中按提交和摘要复用构建产物与 Mock 镜像。[归档器](bt_archive.py)记录无损压缩传输的实际字节数，逐文件比对远端和场内摘要。[制品回归](test_bt_capacity_artifacts.py)与[回收回归](test_bt_capacity_archive.py)覆盖缓存漂移、回执篡改和重复回收。基线的 `wait --timeout 1800` 只监听当前冻结任务，返回后核对真实退出码再回收。

[长稳态单场 redo 容量对照](../eval/bethere-capacity-baseline.md#长稳态单场-redo-容量对照)用独立检查点和归档号重放已复核的长稳态输入，并归档 MySQL 容量回读。

[健康实验 B](../eval/bethere-experiments.md#健康实验-b)支持原健康配对、历史单场 AIMD 和两种子正反序的健康随机长窗。每个系列复用同一 Broker 镜像，Compose 项目各自创建独立的 Broker 容器和数据卷。运行器按冻结档位核对实际准入参数，随机长窗另核对逐轮控制记录及其 Redis 回执。

## BeThere 最终取证

最终取证使用独立的 [WSL 执行器](bt_final_run.py) 和 [原件回收器](bt_final_collect.py)。执行器按稳定场次保存部署、退出和评分，区分测量无效与业务未达标。每个逻辑场次最多四次，目录在重启后继续编号。无效正式场需要回收确认后才进入重试。

```sh
python3 -B scripts/remote-test/bt_final_run.py --offline
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/start-job.sh bt-final-pairs scripts/remote-test/with-clock-sync-paused.sh python3 -B scripts/remote-test/bt_final_run.py --groups 3 4 5 6 --await-collection'
python3 -B scripts/remote-test/bt_final_collect.py <返回的作业名> --watch --acknowledge-invalid
```

`--supplement-replacement` 以独立版本运行 003、004 的八场混合补测。计划在原 AB 位置采用 131706，保留 003 的 131704 BA 与 131705 AB。新预跑使用 `replacement-prerun-*`。通过 `--supplement-replacement --offline` 检查计划指纹，按相同源码锁和回收入口执行。

选择 `--groups 1 2 7` 执行真实组件定向夹具，选择 `--rehearsal-only` 仅运行所选配对组的短预跑。各试次的原件回收后先校验 SHA-256，再原子移入对应的 `eval/bt-final-*/raw/`。本轮资金快照和失效尝试均按创建的独立路径保留。离线逐场复算入口和指标见[最终取证统计](../eval/README.md#bethere-最终取证)。

`--supplement` 运行独立的 14 场补测，默认按 006、003、004 顺序执行。预跑使用 `supplement-prerun-*`，正式种子从 131703 起。执行器在发流前回读三路熔断设置，并核对配对中保持一致的配置。中断后通过新的锁内作业传入 `--supplement --resume <原作业名>` 续跑，回收器同时接收 `<新作业名> --state-job <原作业名>`。

```sh
python3 -B scripts/remote-test/bt_final_run.py --supplement --offline
ssh voucherx-runner 'cd ~/voucherx-runner/src && scripts/remote-test/start-job.sh bt-final-supplement scripts/remote-test/with-clock-sync-paused.sh python3 -B scripts/remote-test/bt_final_run.py --supplement --await-collection'
python3 -B scripts/remote-test/bt_final_collect.py <返回的作业名> --watch --acknowledge-invalid
```
