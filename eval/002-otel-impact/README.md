# 002 OpenTelemetry 开销与追踪可用性

**全采样 OTLP 配置未达到 75 抢券/s + 10 核销/s 的采用标准。** 关闭组 3/3 通过，开启组 2/3 通过。六对发券 TPS 的差值均在 0.07 TPS 以内，开启后服务组 CPU 每对增加 3.50–6.51 个百分点。75 档第一对的入口、终态和核销 P99 均超过门槛，稳态末段的平均积压比初段增加 15 笔。

## 配对结果

每格按关闭 → 开启排列。每轮前 30 秒预热，后 60 秒计量。两档均叠加 10 次首次核销/s。

| 抢券负载与配对 | 确认发券 TPS | 抢券入口 P99，ms | 受理至终态 P99，ms | 核销 P99，ms | 服务组平均 CPU | 判定 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 75，第 1 对 | 74.97 → 74.95 | 44.04 → 487.15 | 49.73 → 531.64 | 40.87 → 343.59 | 34.97% → 39.94% | 通过 → 未通过 |
| 75，第 2 对 | 74.98 → 75.00 | 45.75 → 50.89 | 54.46 → 65.54 | 42.49 → 47.95 | 35.64% → 39.14% | 通过 → 通过 |
| 75，第 3 对 | 74.97 → 74.97 | 44.00 → 48.84 | 51.21 → 62.53 | 42.00 → 44.85 | 35.39% → 39.24% | 通过 → 通过 |
| 100，第 1 对 | 99.97 → 100.00 | 51.71 → 51.20 | 76.65 → 83.48 | 42.27 → 44.57 | 42.16% → 47.09% | 通过 → 通过 |
| 100，第 2 对 | 100.05 → 99.98 | 46.53 → 50.54 | 69.08 → 81.84 | 41.41 → 46.13 | 39.36% → 44.41% | 通过 → 通过 |
| 100，第 3 对 | 99.98 → 100.03 | 51.10 → 50.75 | 78.83 → 89.38 | 43.05 → 49.98 | 40.32% → 46.83% | 通过 → 通过 |

六个配对的受理至终态 P99 均上升，其中五对增加 6.83–12.76 ms，75 档第一对增加 481.91 ms。JVM CPU 按单核口径每对增加 13.74–17.91 个百分点。100 档这批开关组各 3/3 通过，作为近边界样本。超过计划速率的确认 TPS 可以包含预热尾部受理后在稳态窗提交的券。窗内发券以主库与应用确认夹定的提交时间为准。

## 业务与证据核验

12 轮共实发 105,300 笔请求，零发生器漏发、零客户端传输超时、零主库业务违规。稳态 63,000 笔抢券全部有 Redis 新预占和主库受理记录，7,200 笔首次核销全部成功。各轮四桶均扣减，库存与发券数一致，最后的受理申请均排空。停发至最后一次终态确认最多 57.8 ms。46 张券的提交证据区间跨越稳态边界，归档单列。

75 档第一对的稳态积压峰值从 5 增至 52 笔，最老年龄从 54 ms 增至 873 ms。整轮 MySQL 行锁等待从 15 增至 79 次，累计从 159 ms 增至 918 ms。

归档复算覆盖 12 轮整轮发券及回执、12 轮稳态和 6 对差值，均与原统计一致。WSL 的 31 项 Python 回归通过，远端退出码为 0。实测墙钟最大跳差约 0.013 ms，任务结束后校时服务恢复 active，本次容器和网络已清理。[稳态明细](raw/report/steady-summary.json) · [任务日志](raw/task.log)

## 实验条件

WSL 任务为 `otel-002-20261128T183002Z-rYwPHX`，运行源码为 `d5a96bf`，复用 001 原始 JAR，SHA-256 为 `79c79b231f25bce11be3bc90571fd2095ae54d69a2861df41e3c4ca074a9e76e`。单热门活动四桶，每桶 6,000 张，16,384 个抢券账号，另有 900 张有效预发券。服务组 vCPU 4–7，发生器 8–9。两档各按关开、开关、关开运行。各档逻辑计划哈希与 001 相同。[001 容量基线](../001-capacity-baseline/README.md) · [环境归档](raw/report/environment.json)

开启组使用 OpenTelemetry Java Agent 2.28.1、全采样和 OTLP HTTP。Collector Contrib 0.128.0 的镜像以摘要固定，运行在 vCPU 10–11，开关组均启动同样的 Collector。文件保存 OTLP JSON 行，压缩发生在轮次结束后。每个开启轮的 Collector 进程累计用掉 29.74–40.28 CPU 秒，按各轮进程生命周期统计。该项与上表服务组 CPU 分别计量。[Collector 配置](collector.yaml) · [文件导出器说明](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.128.0/exporter/fileexporter/README.md)

## Trace 可用性

开启组稳态 31,500 笔抢券均可按申请号关联入口、主库受理、MQ 发布与消费、发券 SQL 和终态确认，受理与发券确认的 trace ID 一致。3,600 笔首次核销均可按核销原号定位 HTTP span、插入核销记录的 SQL span 和成功确认日志。本批覆盖正常混合负载。

六个开启轮的 Collector 各轮接收数、导出数和落盘实数一致，合计 3,245,268 个 span。Collector 拒收和文件导出失败计数均为 0，应用日志未出现 span 导出失败记录。六个关闭轮的 Collector 未收到 span。压缩后的 span 文件共约 216 MiB。MySQL Connector/J 产生了 73.9% 的 span，主要包括驱动执行语句和事务操作。[Trace 复核](raw/trace-review.json) · [Collector 原始归档](raw/report/collector/)

同一开启轮 `mix-75-p1-on` 的两个样例可直接按下表定位。[应用确认日志](raw/report/mix-75-p1-on/app.log)

| 操作 | 业务原号 | Trace ID | 证据 |
| --- | --- | --- | --- |
| 抢券与异步发券 | `00172f47-35f4-41f9-967a-f818c5974016` | `02c1bc2a47193c9c64bde8dffaf3c3d7` | HTTP、申请插入及提交、RocketMQ 发布与处理、库存扣减、券插入及提交 |
| 核销 | `redeem-301` | `6572e343b7470f3a27d31d69db8526ee` | HTTP、核销记录插入、提交及成功确认 |

后续可先以 75 档复验较低采样率下的性能和业务链路覆盖，为调优选择常开配置。

## 复现与复算

- [实验矩阵](compare.toml)保存配对顺序和参数。
- [WSL 入口](run-wsl.sh)校验 001 JAR 和 WSL `state/` 中的 Agent 哈希，运行 Python 回归，再使用校时保护启动[配对脚本](compare.py)。[稳态计量](observe.py)沿用 001 归档的计量逻辑。
- [逐轮稳态](raw/report/steady-summary.json)、[配对差值](raw/report/pairs.json)、[WSL 任务日志](raw/task.log)和[整轮复算](raw/recount.json)保存在 `raw/`。

```bash
# WSL 已有指定哈希的 001 JAR、Agent 和 Collector 镜像时启动
scripts/remote-test/start-job.sh otel-002 bash eval/002-otel-impact/run-wsl.sh

# 源端离线复算
python3 -B scripts/eval/recount.py eval/002-otel-impact/raw/report \
  --out /tmp/voucherx-002-recount.json
python3 -B eval/002-otel-impact/check-traces.py eval/002-otel-impact/raw/report \
  --out /tmp/voucherx-002-trace-review.json
```
