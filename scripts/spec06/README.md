# SPEC 06 稳定性评测

`run.py` 启动独立的 MySQL、Redis 和 RocketMQ，运行打包后的 VoucherX，按预生成时刻回放请求。各轮使用相同逻辑账号、请求顺序和新建活动，重新准备预发券并清空隔离库内上一轮数据。结束时清理本次创建的容器、网络和临时卷。每轮保存请求计划、原始回执、应用日志、采样、计量快照、数据库计数及独立主库末态。

## 运行

需要 Linux、Docker、Java 21、Python 3.11+ 和 Maven。评测在本机回环地址使用临时端口。Docker 需要能取得 `mysql:8.0`、`redis:7.4-alpine` 和 `apache/rocketmq:5.3.4`。应用与负载发生器共用本机资源，输出目录应为一个尚未存在的路径。

```bash
mvn -B -DskipTests package
python3 scripts/spec06/run.py --out tmp/spec06/trial --repeat 1 --suite admission --suite audit
```

正式比较默认三对轮次，按 AB、BA、AB 交替。省略 `--suite` 时运行固定／AIMD、核账开关、共享／专用核销池、单桶／多桶和重启。如果同时提供 Agent，加入 OTel 开关对照及带追踪的重启。两类基线总在比较前运行，阈值随即写入 `thresholds.json`。

```bash
python3 scripts/spec06/run.py --out tmp/spec06/compare \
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
| 重启 | 应用首先关闭发券投递配置，确认固定的一批申请均为 `PENDING` 且无真实发送，再结束进程。恢复投递配置启动新进程，记录原批次首次及全部可查询终态的时间。带 Agent 时保留前后日志和原号关联证据。 |

`responses.json` 保留计划时间、实际发送、超时、状态和时延。发生器没有发出的请求单列。HTTP 服务指标统计形成响应的请求，网络超时以主库和日志继续核实。有效的首次核销从客户端送出到响应或超时进入 P99。新发券 TPS 以计时窗前后已提交的主库券数差计算，结束后的排清另记。配对延迟仅采用同一原号的首次受理和首次终态确认，保存缺端及时间倒序原号。确认提交的第一现场和之后查回原结果在日志中可区分。

连接池、限流和 JVM 指标由实验应用的回环管理端口读取。每轮报告入口的分类计数、两场活动的拒绝率，以及每万次实发请求的主库点读和写入。数据库指标保留 MySQL Performance Schema 语句摘要和 InnoDB 状态。试验机 CPU 百分比按单核运行时间计算，可以超过 100%。应用日志和回执包含评测用原号，不含认证凭据。

仓库组件测试覆盖真实 Redis 对同轮与旧轮的令牌状态、主库两项核账读取之间有并发提交、超时后其他活动继续核账、主库提交确认丢失和 Redis 连续性回退。容量试验提供本机短时样本。Broker 确认、重投以及实际死信入队由独立的联合组件回归核实。

- [run.py](run.py) 创建环境、回放请求、触发库存锁和重启。
- [evidence.py](evidence.py) 配对提交确认并用独立快照验证逐笔回执。
