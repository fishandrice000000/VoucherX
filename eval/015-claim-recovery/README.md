# 015 六号随机负载的首投漏发与恢复

本目录保存评测设施。当前参数为首次检查 5 秒、扫描间隔 1 秒、每批 32 笔、再次检查 10 秒。发流使用 [013-18 的健康 AIMD 模板](../013-admission-rate/013-18.toml)和同一份 [131704 冻结计划](../013-admission-rate/scenario-6/README.md)，全程 330 秒。沿用其 OTel、连接池、消费诊断、CPU 分组、库存、发券并发和入口策略。每场新建独立环境，批内共用一份 JAR，清理后场间静置 60 秒。

| 文件 | 用途 |
| --- | --- |
| [experiment_015.py](experiment_015.py) | 离线预览、健康门槛和三次中断编排、重启及采集 |
| [recovery.py](recovery.py) | 历史区间、消费位点校验、按号分组、延迟和业务对账 |
| [history.json](history.json) | 从 013-18 的 verified.json 冻结的六场健康正式段数据和来源 SHA-256 |
| [TopicEvidence.java](TopicEvidence.java) | 使用本场客户端库按八个队列读取完整 Broker 消息历史 |
| [test_recovery.py](test_recovery.py) | 合成回执、位点缺口、中断边界和健康重试规则的离线验证 |
| [015-1](015-1.md) | 5 秒基线实测、三场停机逐笔恢复及计量核对 |

## 健康门槛和中断时点

先执行一场健康场，计量、业务对账和历史门槛通过后立即转入中断场。每次不通过均保留原件，最多再试两次。三次健康场均不通过则退出。比较窗口按实际起发时间选正式随机段第 0–180 秒的抢券原号。两项历史门槛均取 013-18 三个健康 AIMD 场的实际最小值至最大值，含边界。

- 第二项 P99 用原号的首次受理确认至首次终态确认计算。历史区间 161.709588–550.132740 ms。
- 受理比例用正式段已受理原号数除以实发抢券数。历史下界为 36,340 / 38,366，上界为 38,771 / 39,745，门槛使用未舍入的值。固定 210/s 的三场单列参照。
- 保留合格健康场的正式段和八个分段第二项 P99，以及登记到终态确认至少 1、2、3、5 秒的数量和分母。停机中断了确认日志时，缺失原号单列，该窗完整 P99 留空。

三场中断各复用同一输入，独立随机种子为 15001、15002、15003。预览显示预先冻结的中断偏移。健康场在这三个时点留存主库快照。每个中断场只强停本场 JVM 一次，发生器沿原端口继续发送。旧数据库连接退出后，从一致快照取该热门活动累计受理数及 PENDING 原号，再启动新 JVM，共用原数据库、主题、消费组及凭据。新实例启动、扫描和调度时间分别记录。三场完成后一起退出，零漏投正常计数，失败的中断场不补跑。

## 证据与使用入口

`experiment_015.py plan` 只读取已冻结输入。离线设施验证在 WSL 仓库根目录运行。

```bash
python3 -B eval/015-claim-recovery/experiment_015.py plan
python3 -B -m unittest discover -s eval/015-claim-recovery
```

后续实测使用同步预览、同步应用和 WSL 的任务启动器。在 WSL 仓库根目录启动整个批次的命令如下。

```bash
scripts/remote-test/start-job.sh claim-recovery bash -ec '
  mvn -B -DskipTests clean package
  scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/015-claim-recovery/experiment_015.py run --out "$VOUCHERX_RESULT_DIR/report"
'
```

回收用 `scripts/remote-test/collect.sh <任务名> 015-claim-recovery 015-1`。从本地仓库根目录执行 `python3 -B eval/015-claim-recovery/experiment_015.py recount <单场目录>` 可根据原始回执复算。每场目录含 task.log、exit.status 和 result.json，批次目录含 plan.json、attempts.json、batch.json。

中断评测给测试消息附加进程代次和首投或补发来源。读证工具使用独立消费组，核验每个队列从零到末位点覆盖完整，再按停机时仍待发的原号分为三组。

- 旧 JVM 的首投已到达 Broker。
- 仅旧 JVM 的补发到达 Broker。
- 旧 JVM 的首投、补发均未到达 Broker。

后两组之和为停机名单中的漏首投数，第三组为需要恢复后首次送出的数量。每场同时列出故障前累计受理数、边界 PENDING 数和零漏投结果。旧消息的 Broker 入库时间与退出时间同毫秒时保留边界标记。缺少位点、代次或已确认发送时，漏投数记为未知。

每笔列出首次受理确认到恢复后首次补发调度、调度到首次发券成功、受理到成功的毫秒数，以及 JVM 退出、重新启动两个起点到成功的时间。若强停截断了受理确认日志，用主库登记时刻单列等待上界。正常场统计已补发原号数、已完成的消费回调次数、额外回调数及受理分母。中断场另列边界名单以外原号的相同指标。旧进程被杀时尚未写出 ACK/RETRY 日志的回调可能缺少回执。

两类场次在发流前后采集 MySQL 摘要，复算业务点读、写语句及锁等待，单列补发扫描 SELECT 和延期 UPDATE 的调用数、检查行数、影响行数及总耗时。中断场另存排空时主库 PENDING 检查结果。停发到最后终态确认的精确等待要求每个受理原号均有终态时间，缺少确认时记为未知。
