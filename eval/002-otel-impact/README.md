# 002 OpenTelemetry 开销与追踪可用性

沿用 [001 容量基线](../001-capacity-baseline/README.md) 的 JAR、夹具和判定线。75、100 次抢券/s 均叠加 10 次首次核销/s，各做三对开关对照。每轮前 30 秒预热，后 60 秒计量。

开启组使用 OpenTelemetry Java Agent 2.28.1、全采样和 OTLP HTTP。Collector 固定在 vCPU 10–11，开关组均运行 Collector，输出为本地 OTLP JSON 行。应用和业务中间件仍用 4–7，发生器仍用 8–9。[Collector 文件导出](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.128.0/exporter/fileexporter/README.md)

- [实验矩阵](compare.toml)保存配对顺序和参数。
- [Collector 配置](collector.yaml)保存回环端点和文件导出路径。
- [WSL 入口](run-wsl.sh)校验 001 JAR 和 Agent 哈希、运行 Python 回归，再使用校时保护启动[配对脚本](compare.py)。[稳态计量](observe.py)沿用 001 归档中的计量逻辑。

```bash
scripts/remote-test/start-job.sh otel-002 bash eval/002-otel-impact/run-wsl.sh
```
