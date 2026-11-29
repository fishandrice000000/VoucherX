# 004 四个服务 vCPU 下的 OTel 容量对照

基于 003 的单热门活动、64 桶与 240 抢券/s + 10 核销/s，验证全采样 OTLP 的业务和追踪开销。以相同夹具、90 秒渐进预热及 180 秒稳态对照，同一档位开关组共享逻辑请求计划。

[配对入口](compare.py)生成有效 TOML 并保存整轮、稳态和配对数据。[WSL 启动脚本](run-wsl.sh)验证固定 JAR 与 Agent，并复用 002 的 Collector 镜像与配置。

```bash
scripts/remote-test/start-job.sh otel-004 bash eval/004-otel-capacity/run-wsl.sh
```
