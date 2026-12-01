# OTel 查询模板

用 [分析入口](../README.md) 生成数据库后，将以下 SQL 传给 `query --sql`。时间窗用 Unix 纳秒表示，耗时列使用毫秒。

| 查询 | 读取范围 | 结果 |
| --- | --- | --- |
| [http-latency.sql](http-latency.sql) | 稳态内的抢券、核销服务端入口 span | 每批、每轮、每路由的样本数、P50、P95、P99 和采集状态 |
| [operation-latency.sql](operation-latency.sql) | 稳态内的 JDBC、MySQL Connector/J、Lettuce、Jedis，以及 PRODUCER 和 CONSUMER span | 每批、每轮、每种操作和 instrumentation scope 的样本数、P50、P95、P99。MySQL 驱动的 `Commit` 等事务操作单独显示 |
| [slow-traces.sql](slow-traces.sql) | 稳态内的抢券、核销服务端入口 span | 每批、每轮、每路由最慢五条，含 trace ID、span ID、耗时和该组样本数 |
| [grant-delivery.sql](grant-delivery.sql) | 整轮已发券原号的首次受理和终态确认，以及时间顺序明确且唯一对应的 MQ 发布、处理 span | 按原号列出各段耗时和确认日志行号，可与全量慢请求名单连接 |

自写查询可使用 `rounds`、`spans`、`steady_spans`、`voucherx_http` 和 `business_events`。跨表关联时同时使用 `run_id` 和 `round`。如果一条请求有多个 trace，用业务号找确认事件，再沿各事件的 trace 和 span ID 查链路。

[005-5 发券 SQL 样本](grant-sql.sql) 返回采中调用、对应 JDBC 与驱动只读检查，以及有消费 span 的成功终态业务号，用于核对覆盖分母。
