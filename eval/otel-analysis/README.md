# OTel 归档分析

从已回收的压测报告统计 span、比较采样轮次、按业务号追查抢券和核销。日常查询在 thinkpad-server 就地执行。WSL 使用同一依赖验收脚本，也可以直接查询 WSL 的历史结果目录。

## 安装与第一次查询

从仓库根目录执行，依赖只有 DuckDB Python 包。`jq` 用于显示示例中的 JSON 字段。

```bash
python3 -m venv ~/.venvs/voucherx-otel-analysis
otel_python=~/.venvs/voucherx-otel-analysis/bin/python
"$otel_python" -m pip install -r eval/otel-analysis/requirements.txt
otel_tool=eval/otel-analysis/analyze.py
otel_db=tmp/otel-analysis/004-4.duckdb
otel_5=otel-004-4-260-5pct-20261129T140918Z-TijViZ
otel_2=otel-004-4-260-2pct-20261129T142653Z-z8SU4o
otel_archives=eval/004-otel-capacity/raw/004-4
```

只查历史复核结果时，读取已有的 `trace-review.json`。

```bash
jq '.rounds[] | {round, steady_http_spans}' "$otel_archives/$otel_5/trace-review.json"
```

进行新统计时，将报告导入本地数据库。命令默认导入报告里的所有轮次，也可加 `--round`。导入输出列出每轮采样率、稳态窗、导出文件、Collector 前后快照计数、与文件总数的核对结果，以及 Agent 日志中的丢弃数。输入来自 [002](../002-otel-impact/README.md) 和 [004](../004-otel-capacity/README.md) 这类结构的报告，包括 `steady-summary.json`、`collector/<轮次>/traces.jsonl.gz` 和可用的 `<轮次>/app.log`。

```bash
"$otel_python" -B "$otel_tool" prepare "$otel_archives/$otel_5/report" --db "$otel_db"
"$otel_python" -B "$otel_tool" prepare "$otel_archives/$otel_2/report" --db "$otel_db"
"$otel_python" -B "$otel_tool" query "$otel_db" --sql eval/otel-analysis/queries/http-latency.sql |
  jq -r '.[] | [.run_id,.round,.route,.sample_count,.p99_ms] | @tsv'
```

5% 档三轮应依次得到 **2,299 / 2,317 / 2,401** 条抢券入口 span 与 **113 / 97 / 88** 条核销入口 span。轮次名可以在不同批次重复，查证时使用 `run_id + round`。批次名默认取 `report/` 的父目录名，直接位于 `raw/report/` 的历史归档取实验目录名，也可显式传入 `--run`。同一归档的同名轮次再次导入会标为 `reused`。补回缺失文件后使用新数据库重新导入。数据库可重建，放在仓库忽略的 `tmp/`。

## 比较前核对统计口径

| 字段或数据源 | 口径 |
| --- | --- |
| `rounds.span_count` | 文件中的整轮 span 数，包含预热、稳态和排空。导出缺失时为 `null` |
| `steady_spans` | span 开始时间在 `[steady_start_ns, steady_end_ns)`。窗口取本轮归档，`window_source` 标明来源 |
| HTTP 入口分位数 | 只统计采样到的服务端入口 span，使用 DuckDB 的连续分位数 `quantile_cont`，单位为毫秒。比较时连同每轮样本数一起看 |
| `trace_status` | `disabled` 表示关闭，`missing` 表示开启但缺文件，`empty` 表示开启且文件中没有 span，`present` 表示已导入 span。可读的归档中没有匹配的入口 span 时，样本数为 0。关闭或缺文件时为 `null` |
| `sample_rate` | 取该轮的运行环境回执。缺少回执时，若 TOML 显式覆盖该轮的采样器或比例，按公共配置与轮次配置合并计算。其余轮次从批次测量参数或 TOML 公共配置读取 |
| 发券终态 P99、核销 P99、积压和发券 TPS | 从 `steady-summary.json` 查看，导入时也保存在 `rounds`。容量判定采用这些全量业务统计及原实验核账结果 |
| `pending_growth_window_seconds` | 单个首尾积压取样窗的秒数，与 `pending_last_minus_first` 一起查询。历史稳态报告有首尾差字段时按 10 秒导入。对已有数据库重新执行 `prepare` 可补充取样窗字段。 |

先按批次和轮次对齐负载、窗口、采样配置，再比较样本数和时延。5% 档每轮核销入口只有约 100 条样本，少数尾部请求就会影响 P99。Collector 计数能复核到达 Collector 后的数据，Agent 丢弃看应用日志。显示零丢弃表示日志中没有识别到丢弃记录。

## 查一笔请求

按 trace ID 查看慢 HTTP 样本时，先用 [slow-traces.sql](queries/slow-traces.sql) 取得批次、轮次和 trace ID，再将下面命令的 `--request-id` 换成 `--trace-id`。追查慢发券时，从业务确认日志或原压测回执确定业务请求号，再按业务号查找受理和终态。受理和消费可能分属不同 trace。

```bash
"$otel_python" -B "$otel_tool" trace "$otel_db" --run "$otel_5" --round mix-260-p1-on \
  --request-id 00a29a45-be56-4b50-ac4f-99b3b5a9ce53 |
  jq '{events, spans:[.spans[] | {name,kind,duration_ms,trace_id,span_id,parent_span_id}]}'
```

这笔请求的两条确认事件都有 `span_evidence: "found"`。用 `parent_span_id` 和 `links` 检查 SQL、MQ 发布与消费的关系，日志路径和行号可回到原始证据。查询保留整轮的相关 span，因此也会显示稳态结束后的异步调用。若看到 `absent` 或 `no_context`，仍可查看已有业务事件，分别表示归档没有匹配的 span 或日志没有 trace 上下文。

同轮将业务号换成 `e2fb3088-11cb-4455-a89c-4773f996a734`，可看到两条确认事件和约 447 ms 的事件时间差，导出的 span 列表为空。这个样本可用来核实业务时间线，进一步归因需要有 span 或其他观测证据。

任意查询可以保存为 SQL 文件，通过 `query --sql` 执行一条 `SELECT`。先从[查询索引](queries/README.md)选模板，再按实际问题修改筛选条件。需要复核 002 或 004 原报告时，使用各自的历史入口。[002 复核脚本](../002-otel-impact/check-traces.py) · [004 复核脚本](../004-otel-capacity/check-traces.py)

入口见 [analyze.py](analyze.py)，表和视图定义见 [schema.sql](schema.sql)，OTLP JSON 展开见 [import-spans.sql](import-spans.sql)。用 `"$otel_python" -B eval/otel-analysis/test_analyze.py -v` 验证小型归档、窗口边界、跨 trace 关联和中断回滚。

## BeThere 票务试次

归档单场目录含 `trial.json`、`client/run.json`、`platform.log` 和 `otel/`。将上文 `prepare` 的报告路径换成这一级目录即可导入。窗口从正式起点起算，终点取该场正式段秒数，排空和预热保留在整场 span 中。bt-002、bt-003 的两侧均使用 5% 采样。SQL 诊断继续使用[操作延迟](queries/operation-latency.sql)等现有查询。业务评分与逐原号资金核对见[票务实验运行说明](../../scripts/eval/bethere-experiments.md)。
