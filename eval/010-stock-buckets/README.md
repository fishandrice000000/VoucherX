# 010 热门活动库存桶数

- [五对结果分析](analysis.md) 给出两档的发券尾延迟、库存竞争、发布与运行成本，以及[排除两轮集中波动后的均值对照](analysis.md#排除两轮集中波动后的收益)。
- [与 009 的 redo 回收对时](analysis.md#与-009-的-redo-回收对时) 对照高峰和恢复段的慢提交时刻，并[按相同申请号剔除峰内慢窗](analysis.md#同步剔除峰内慢窗后的实测收益)。
- [010-1](010-1.md) 记录 245+10 反复突发场景的执行条件与结果回执。
- [010-2](010-2.md) 记录沿同一配置追加的第 4、5 对。
- [010-3](010-3.md) 分析五轮独立 192 桶试次。较历史 128 桶，高峰桶锁命中率从 18.33% 降至 10.33%，调整后发券 P99 均值从 102.48 升至 116.64 ms。192 桶五轮业务合格，保留 128 桶为扩桶候选。
- [010-4](010-4.md) 的五轮有效 32 桶试次均业务合格。相对 010-1 正式 64 桶，发券 P99 均值高 25.38 ms，桶锁命中率高 25.55 个百分点。
- [010-5](010-5.md) 的一号场景中，64 桶补测与 128 桶各三轮业务通过，发券 P99 均值分别为 85.05 ms 和 82.69 ms，稳态桶锁命中率由 16.48% 降至 8.52%。[结果分析](010-5.md#一号场景结果分析) 对照历史 64 桶、逐轮分位数和慢提交窗口内外的尾延迟。
- [run.py](run.py) 从 007-3 冻结场景生成配对配置并逐对执行。
- [evidence_010.py](evidence_010.py) 校验归档请求计划、主库库存与逐笔回执，复算逐峰和配对指标。
- [compare_010_3.py](compare_010_3.py) 从三档业务日志重放三峰耗时，核对慢提交与超线时窗，按同桶未标记试次计算均值。
- [compare_010_4.py](compare_010_4.py) 复算 32 桶实测与历史 64 桶参照。
- [run_010_5.py](run_010_5.py) 校准一号场景的 64 桶并执行三轮 128 桶，支持引用通过的校准回执续跑。
- [compare_010_5.py](compare_010_5.py) 重放一号场景的业务评分、库存对账和历史对照。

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

回收 010-1 至 010-3 后，在 thinkpad-server 离线复算三档试次与库存 SQL 计时。

```bash
python3 -B eval/010-stock-buckets/compare_010_3.py eval/010-stock-buckets/raw \
  --out eval/010-stock-buckets/raw/010-3/results.json
```
