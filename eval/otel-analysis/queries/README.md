# OTel 查询模板

用 [分析入口](../README.md) 生成数据库后，将以下 SQL 传给 `query --sql`。时间窗用 Unix 纳秒表示，耗时列使用毫秒。

| 查询 | 读取范围 | 结果 |
| --- | --- | --- |
| [http-latency.sql](http-latency.sql) | 稳态内的抢券、核销服务端入口 span | 每批、每轮、每路由的样本数、P50、P95、P99 和采集状态 |
| [operation-latency.sql](operation-latency.sql) | 稳态内的 JDBC、MySQL Connector/J、Lettuce、Jedis，以及 PRODUCER 和 CONSUMER span | 每批、每轮、每种操作和 instrumentation scope 的样本数、P50、P95、P99。MySQL 驱动的 `Commit` 等事务操作单独显示 |
| [slow-traces.sql](slow-traces.sql) | 稳态内的抢券、核销服务端入口 span | 每批、每轮、每路由最慢五条，含 trace ID、span ID、耗时和该组样本数 |
| [grant-delivery.sql](grant-delivery.sql) | 整轮已发券原号的首次受理和终态确认，以及时间顺序明确且唯一对应的 MQ 发布、处理 span | 按原号列出各段耗时和确认日志行号，可与全量慢请求名单连接 |
| [http-event-window.sql](http-event-window.sql) | 指定批次、轮次、相对稳态时间窗内的业务确认事件，以及其整轮 trace 和 HTTP 入口 | 保留未采样请求，输出业务号、日志行号、trace span 数和入口耗时；可与 `responses.json` 的 `request_id`／`request_no` 连接核对慢请求采样覆盖 |
| [span-overlap-window.sql](span-overlap-window.sql) | 指定批次、轮次中，与相对稳态时间窗相交的整轮 span | 查找跨窗长 span 和同时发生的独立调用，输出起止时间、父子 ID 和耗时 |
| [claim-entry-dependencies.sql](claim-entry-dependencies.sql) | 每笔已采到抢券 HTTP 入口、并记录受理确认的请求 | 按入口的父子关系取确认前 JDBC、Connector/J 和 Redis 操作，保留申请号、入口身份、span ID 和纳秒边界 |

自写查询可使用 `rounds`、`spans`、`steady_spans`、`voucherx_http` 和 `business_events`。跨表关联时同时使用 `run_id` 和 `round`。如果一条请求有多个 trace，用业务号找确认事件，再沿各事件的 trace 和 span ID 查链路。

两个时间窗模板在顶部 `parameters` 中指定批次、轮次与秒数，示例定位 006-1 追加第三轮；数据库需以 `--run vx006-confirm175-final --round confirm` 导入对应报告，或将参数改为实际标识。`http-event-window.sql` 以事件发生时间筛选，客户端请求分母仍需从 `responses.json` 按请求开始时间确定。空入口不代表请求没有执行：结合 `exported_trace_spans` 判断是否有导出证据，并报告慢请求的采样覆盖数。父子 span 耗时有包含关系，不能直接相加。

[005-5 发券 SQL 样本](grant-sql.sql) 返回采中调用、对应 JDBC 与驱动只读检查，以及有消费 span 的成功终态业务号，用于核对覆盖分母。

[首桶命中锁票事务](ticket-first-bucket.sql)按正式窗口进入 MQ 回调的采样记录，选取仅一次锁申请、扣桶、建单和标记申请，且包含后续提交的回调。按实际 Commit 次数分组，报告带锁查询耗时及查询返回至驱动提交返回的时间。后者是客户端观察区间，包含提交往返，不能精确定位 InnoDB 释放行锁的时刻。
