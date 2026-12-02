# 010 热门活动库存桶数

- [五对结果分析](analysis.md) 给出两档的发券尾延迟、库存竞争、发布与运行成本，以及[排除两轮集中波动后的均值对照](analysis.md#排除两轮集中波动后的收益)。
- [与 009 的 redo 回收对时](analysis.md#与-009-的-redo-回收对时) 对照高峰和恢复段的慢提交时刻，并[按相同申请号剔除峰内慢窗](analysis.md#同步剔除峰内慢窗后的实测收益)。
- [010-1](010-1.md) 记录 245+10 反复突发场景的执行条件与结果回执。
- [010-2](010-2.md) 记录沿同一配置追加的第 4、5 对。
- [010-3](010-3.md) 保留 128 桶为候选，单独测五轮 192 桶，并按预先约定的规则处理偶发高峰波动。
- [run.py](run.py) 从 007-3 冻结场景生成配对配置并逐对执行。
- [evidence_010.py](evidence_010.py) 校验归档请求计划、主库库存与逐笔回执，复算逐峰和配对指标。

在 WSL 源码目录使用已有 JAR 和 Agent。预览使用新目录。

```bash
python3 -B eval/010-stock-buckets/run.py --prepare /tmp/voucherx-010-preview
scripts/remote-test/start-job.sh vx010-1 scripts/remote-test/with-clock-sync-paused.sh python3 -B eval/010-stock-buckets/run.py
```

若第三对的 128 桶轮在发流前因 Collector 端口绑定失败，确认端口释放后，从原任务补跑第三对。新任务保留原尝试与回执，回收时使用新任务名。

```bash
scripts/remote-test/start-job.sh vx010-1-resume scripts/remote-test/with-clock-sync-paused.sh \
  python3 -B eval/010-stock-buckets/run.py --resume-from "$PARENT_JOB"
```

在 thinkpad-server 的仓库根目录回收任务并生成指标回执。

```bash
scripts/remote-test/collect.sh "$JOB" 010-stock-buckets 010-1
python3 -B eval/010-stock-buckets/evidence_010.py eval/010-stock-buckets/raw/010-1 \
  --out eval/010-stock-buckets/raw/010-1/results.json
```
