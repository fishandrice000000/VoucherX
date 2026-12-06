# 014 热点库存换桶预算

本目录用于判断 `voucherx.claim.max-bucket-attempts` 的默认值 16 是否值得调整。定向负载首对顺序为 16 → 2。首对出现明显的重试与尾部等待差异，随后完成 2 → 16 确认。两对四场有效，保留默认值 16。[实测报告](analysis.md)

| 文件 | 用途 |
| --- | --- |
| [analysis.md](analysis.md) | 四场回执、逐笔对账和默认值选型 |
| [experiment_014.py](experiment_014.py) | 预览两档配置、建立独立环境、准备和计量、生成逐对差值，支持回收后离线复算 |
| [tail_window.py](tail_window.py) | 生成确定性账号和请求时刻，按原申请号复算等待、库存与数据库成本 |
| [test_tail_window.py](test_tail_window.py) | 用合成回执验证账号分布、尾券时刻、SQL 窗界、少受理、售罄和证据缺失 |

## 固定输入

每场新建隔离的 MySQL、Redis、RocketMQ 和应用。从 [013 的选定配置](../013-admission-rate/013-18.toml) 读取公共应用设置、CPU 分组、JVM、Redis 和队列设置。单活动 128 桶，消费并发 18，普通池 32/40，核销专池 0/4。只发抢券请求，入口 AIMD 从 200/s 起步，令牌容量 100。两场都关闭 OTel。每对使用同一 JAR、种子和逻辑请求摘要，两场之间在环境清理后静置 60 秒。

1. 正常发布 2,048 张，核实每桶 16 张。固定账号先以 128 笔/s 请求 14 秒。1,792 笔均须成功、对账、排空。起点为 0–63 号桶各零张、64–127 号桶各 4 张。再核对 Redis 可预占 256 张、占用归零、入口开放、当前令牌速率 200/s 和可用令牌 100 个。按 Redis 时间与 Lua 补充公式换算可用令牌，原始余额、速率和时间戳随场保存。
2. 计量使用另一组 256 个账号，每个首桶恰有两个账号。固定洗牌后，相邻两批间隔 100 ms，每批 16 笔同时计划起发。停发边界为计量起点后 1.6 秒。保存每笔的原号、用户、计划偏移、实际起发时刻和回执。各场的数据库活动主键独立映射。
3. 计量前和停发后排空时各读一次 MySQL 语句摘要和带事件标签的计数。最长观察 30 秒，业务排空线为 10 秒。未决回执按原号回查，保留原始回执。起点核验失败时停止发流；计量、正确性或排空证据异常时保留该场并停止后续场。业务延迟超线保留计分。

## 在 WSL 使用

按[远程测试入口](../../scripts/remote-test/README.md)同步源码，在 `~/voucherx-runner/src` 下执行。预览读取已有 JAR 的属性和 CPU 掩码，只输出计划。专项测试使用本地合成数据。

```bash
python3 -B -m unittest discover -s eval/014-bucket-attempts
python3 -B eval/014-bucket-attempts/experiment_014.py plan
```

正式运行需使用本提交对应的 JAR。以下是一次构建、首对运行及离线复算的独立入口。构建成功后启动首对，任务输出写入各自的 results 目录。换序复用同一 JAR，并核对两对的 SHA-256。

```bash
scripts/remote-test/start-job.sh bucket-build mvn -B -DskipTests clean package
scripts/remote-test/start-job.sh bucket-pilot scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/014-bucket-attempts/experiment_014.py pilot
python3 -B eval/014-bucket-attempts/experiment_014.py review --out <回收目录>/report
```

换序确认的子命令是 `reverse`，只启动该对。在线入口拒绝覆盖已有输出。按[回收说明](../../scripts/remote-test/README.md)将首对与换序对分别回收到本目录 `raw/014-1/`、`raw/014-2/`。

## 随机账号对照

`plan --random-accounts` 预览，`pilot --random-accounts` 运行一对 16 → 2。种子 1401 从 8,192 个账号中均匀、不放回地抽取 2,048 人。前 1,792 笔从满库存自然消耗，后 256 笔计量，各桶分到的账号数由抽样决定。两场复用完整账号、原号和计划时刻，沿用上文发流节奏和入口参数。准备段对账、排空后，用已发布的库存及环形扣桶顺序推算每桶余额，两场都要与主库 128 个桶逐项吻合。离线复算从归档计划读取抽样模式。

## 回执判读

- `plan.json`、`fixture.json`、`entry-before.json` 和两份主库快照记录输入边界。两段请求各有回执；准备段只进入整场对账。确认时间来自应用日志，逐笔配对名单见 `summary.json`。记录实际入口采样、时钟跳差、漏发和起发延迟 P99。
- 按主库去重统计首次受理、新券和失败原因。Redis 无名额按 HTTP 回执与事件增量核对。`grant_contention` 是一次发券调用的返回计数，可能含锁竞争和事务回滚。另列 `grant_lock_failure`、消息重试和重投。仅凭这些聚合计数无法确定一次调用耗尽预算的具体原因。
- `empty_first_success` 统计首桶起初为零却最终取得新券的原申请号。定向场发完时为 128 笔，随机场由实际首桶和逐桶余额决定。零行扣桶和候选查询次数均须覆盖实得下界。两项每券 SQL 成本分别用窗口内扣桶调用总数、候选查询总数除以窗口内最终新券数，同时公布调用数、影响行数和分母。
- 成功子集按首次受理至首次成功终态取 P99 并列样本数。末券耗时从第一笔实发到第 256 张首次确认，最后 32 张耗时为第 256 张减第 224 张的确认时刻。未发完时两项留空，公布实发券数、余券和拒绝原因。停发后排空耗时覆盖所有已受理原号。
- `pair.json` 按执行顺序列出各场结果与“2 减 16”的差值。`full_tail_comparable` 表示两侧都取得完整尾券且计量和正确性证据通过。延迟、排空业务门槛与配对可比性分别列出。先核实逐笔归属、库存守恒和排空，再结合两档延迟、重试、SQL 成本决定是否需要换序。通用业务口径见[指标手册](../metrics.md)。
