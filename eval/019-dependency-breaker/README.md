# 019 依赖熔断实验

019-1 验证发券生产者超时、MySQL 到期补发和积压限流。每场独立创建服务，预热后对当前主题的带标签发券 SEND 注入 30 秒故障。回环转发器读出原申请号和首投或补发来源，在消息送到 Broker 前丢弃该帧，默认 MQ 客户端自行等待 1 秒超时。消费者、查询、心跳与管理调用继续转发。

| 负载 | 配对与窗口 |
| --- | --- |
| F1–F3 | 固定 175/s 抢券和 10/s 核销。90 秒预热后正式发流 120 秒，故障为正式段第 30–60 秒。各一对 AIMD 正常熔断 A 与 AIMD 旁路 B。 |
| R1–R5 | 回放[六号场景冻结计划](../013-admission-rate/scenario-6/README.md)。依次使用 131702、131703、131705、131701、131704，正式段第 20、106、42、2、24 秒起注入故障。每个种子增加固定 210/s 正常熔断 C。 |
| 对照 | A/B 测 MQ 熔断，A/C 测两套入口策略。三对随机与持续高负载、尖峰分开报告。R5 以首次 OPEN 是否落在第 32–38 秒判定定向命中。 |

AIMD 初始 200/s、范围 10–300/s。保留 500 笔硬保护，4 个核销连接、普通池 32/40、128 桶、换桶预算 16、消费并发 18。关闭在线对账及 OTel。补发沿用首次 5 秒、每轮后等 1 秒、批量 32、再次到期 10 秒。每场前后用不同新用户、独立活动和原号查券；恢复探针另含核销提交和原号查回。

| 文件 | 用途 |
| --- | --- |
| [019-1 正式结果](019-1.md) | 21 场逐号核对、八对熔断的保护与恢复代价、五对 AIMD 的分阶段比较 |
| [019-2 冷却时间结果](019-2.md) | 3 秒对 1 秒，实际丢弃多 5 次，故障解除后旧申请全部拿券提前 1.974 秒 |
| [019-3 补发批量与轮后等待结果](019-3.md) | 32 笔和 1 秒对 64 笔和 500 毫秒，清完旧积压提前 11.875 秒 |
| [b1.py](b1.py) | 展开固定试次顺序、WSL 独立夹具、时钟、负载、主库检查和后端恢复探针 |
| [broker_link.py](broker_link.py) | 将实验回环地址转发到当场 Broker，记录实际经过的 SEND 和注入命中 |
| [review.py](review.py) | 逐申请核对 HTTP、MySQL、日志和八条队列；计算配对差值 |
| [test_b1.py](test_b1.py) | 校验三组的输入相同、仅策略参数不同、请求计数与窗口归属 |
| [night-run.sh](night-run.sh) | WSL 校验冻结提交、干净副本及制品，幂等启动 tmux 持锁任务 |
| [night-register.ps1](night-register.ps1) 和 [night-windows.ps1](night-windows.ps1) | 北京时间单次唤醒与开跑、测试 WSL 保活及校验回执后休眠 |
| [night-collect.sh](night-collect.sh) 和 [archive.py](archive.py) | thinkpad-server 回收并逐文件校验、复算后把短回执以文件传给 Windows |

在已同步并构建的 WSL 副本执行 `python3 -B eval/019-dependency-breaker/b1.py plan` 查看排程，`python3 -B -m unittest discover -s eval/019-dependency-breaker` 验证计划。每场保留原计划、实发、按原号发送/储存/受理/发券证据、失败原因及核销结果。只有时钟、发生器或积压采样计量无效时追加一次同配置试次，保留首场。准备阶段的容器或路由故障会保留日志，静置后重建一次；仍失败就停止批次并回收诊断。业务违规保留证据，不因效果较差或错过尖峰而重跑。

夜间预检归档为 `raw/019-0`，正式批次为 `raw/019-1`。报告中的正常场与历史试次不混用。入口和核销 P99、核销成功率、终态 P99、最终排空采用[现行指标门槛](../metrics.md)。

## 019-2 MQ 冷却时间配对

沿用 F1 的同一冻结输入。依次运行 3 秒和 1 秒冷却各一场，正式段第 30–60 秒注入故障，场间静置 60 秒。两场均开启 AIMD 和 MQ 熔断，配对复核要求应用有效配置的唯一差异为 `voucherx.claim.delivery.breaker-cooldown`。记录故障解除到首次成功发送、旧申请发券完成、恢复头 30 秒的新券和实际丢弃的发送次数。

在同步后用 `python3 -B eval/019-dependency-breaker/b1.py plan --suite cooldown` 查看计划。在 WSL 使用 [start-job.sh](../../scripts/remote-test/start-job.sh) 持锁构建和运行，例如在 WSL 源码副本执行以下命令。

```bash
scripts/remote-test/start-job.sh b1-cooldown bash -euc '
    python3 -B -m unittest discover -s eval/019-dependency-breaker
    mvn -B -DskipTests clean package
    exec scripts/remote-test/with-clock-sync-paused.sh python3 -B \
        eval/019-dependency-breaker/b1.py batch --suite cooldown --out "$VOUCHERX_RESULT_DIR/report"
'
```

使用 [collect.sh](../../scripts/remote-test/collect.sh) 回收至 `raw/019-2`，校验远端 SHA-256 清单并用 [archive.py](archive.py) 逐场复算。

## 019-3 后台补发批量与扫描间隔

019-3 完成后，应用默认采用每批最多 64 笔、轮后等待 500 毫秒，首次检查为 5 秒、补发后再次检查为 10 秒。该配对在 MQ 熔断冷却 1 秒下测量，应用的默认冷却为 3 秒。[应用配置](../../src/main/resources/application.properties) · [默认配置打包验证](raw/019-3/pair-01-supplement-diagnostic-01/task.log)

沿用 019-2 的 F1 请求计划与故障窗口，两场的 MQ 冷却均为 1 秒。基线每批最多 32 笔、轮后等 1 秒，候选每批最多 64 笔、轮后等 500 毫秒。用上述持锁入口执行 `batch --suite retry`，归档至 `raw/019-3`。配对结果衡量两个参数共同调整后的变化。按解除时仍待发的原号核对补发批数、批间等待、最后一笔发券时间，以及恢复头 30 秒新用户拿券和核销表现。

## 019-4 D2 Redis 新预占熔断

正反序各一对均通过，故障预占命令合计减少 81.44%，恢复首张券的额外耗时为 2.52–2.53 秒。[正式结果](019-4.md)

两对分别按启用→旁路、旁路→启用执行。每场同一热门活动 10 万张、128 桶、换桶预算 16，发券并发 18、普通池 32/40、核销池 0/4，后台补发每 500ms 扫描、每批 64 笔。两场固定令牌 210/s 并保留积压硬保护。预热 90 秒，抢券 50/s、100/s 各 45 秒。正式段 120 秒，抢券 175/s，正式段第 30–60 秒注入超时。预热与正式段均有核销 10/s。

| 文件 | 用途 |
| --- | --- |
| [d2.py](d2.py) · [d2_build.py](d2_build.py) | 构建同一实验 JAR，按指定顺序持锁运行，保存逐笔计划、回执与主库快照 |
| [D2ReserveProbe.java](D2ReserveProbe.java) · [d2_sink.py](d2_sink.py) | 仅把故障窗的真实 `reserve` 命令发往独立超时代理。代理记录命令并保持连接，Java 等到原始命令超时 |
| [d2_review.py](d2_review.py) · [test_d2.py](test_d2.py) | 关联源端许可、实际到达代理的命令、HTTP 回执与 MySQL，校验发券、库存、核销及恢复 |

旁路仅提高新预占实例的开闸样本数，其他 Redis 命令走原客户端。超时代理的命令全部留在代理，真实 Redis 仅接收健康流量。在 WSL 按远程测试入口持锁运行：

```sh
scripts/remote-test/start-job.sh d2-pair scripts/remote-test/with-clock-sync-paused.sh bash -ec '
    python3 -B eval/019-dependency-breaker/d2.py pair "$VOUCHERX_RESULT_DIR/report" "$HOME/voucherx-runner/state/d2/build-v1/d2.jar" --first enabled
'
```

先用 `d2.py build <制品目录>` 构建实验 JAR，`d2.py smoke <回执目录> <JAR>` 验证真实超时与恢复，第二对把正式入口的 `--first` 改为 `bypass`。按 019-4 回收，使用 `d2.py review <回收的 report 目录>` 离线复算。
