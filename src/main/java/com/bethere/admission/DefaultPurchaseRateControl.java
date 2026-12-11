package com.bethere.admission;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.bethere.admission.AimdRatePolicy.Decision;
import com.bethere.admission.AimdRatePolicy.Window;
import com.bethere.admission.RedisRateLimitStore.AppliedRate;
import com.bethere.eval.ExperimentProbe;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.common.ResultUnavailableException;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.TicketMetrics.PurchaseEvent;
import com.bethere.reservation.RedisPurchaseProperties;

/** 串行采集 Redis 原占用和进程内计数，向新预占入口发布带有效期的积压保护样本。 */
@Component
@EnableConfigurationProperties(PurchaseAdmissionProperties.class)
final class DefaultPurchaseRateControl implements PurchaseRateControlJob {

    /** 记录采样和调速的结构化结果。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultPurchaseRateControl.class);
    /** 读取本进程刷盘确认和首次裁决计数。 */
    private final PurchaseProcessingMetrics processing;
    /** 全局原占用覆盖所有尚未结清的申请。 */
    private final com.bethere.reservation.PurchaseEntryIndex brokerIndex;
    /** 为样本记录观察起点。 */
    private final Clock clock;
    /** Redis 启用开关及固定速率。 */
    private final RedisPurchaseProperties redis;
    /** 样本、积压和策略配置。 */
    private final PurchaseAdmissionProperties properties;
    /** AIMD 调速策略。 */
    private final AimdRatePolicy policy;
    /** Redis 内实际生效的轮次及令牌补充速率。 */
    private final RedisRateLimitStore rates;
    /** 读取真实过载拒绝累计值。 */
    private final PurchasePipelineMetrics metrics;
    /** 仅由采样线程读取和更新的连续窗口。 */
    private final Deque<Window> windows = new ArrayDeque<>();
    /** 入口线程直接读取的最近样本。 */
    private volatile AdmissionSnapshot current;
    /** 上一份可用于构造完整窗口的采样基线。 */
    private Sample previous;
    /** 已发出但此前未确认的绝对速率目标及其降速触发点。 */
    private RateTarget unconfirmed;
    /** 等待连续恢复样本或确认重开速率时保持暂停。 */
    private boolean paused = true;
    /** 硬保护或过期后用保守速率重开。 */
    private boolean recoveryRequired;
    /** 固定组连续满足恢复条件的窗口数。 */
    private int fixedRecovery;
    /** 只在隔离实验中注册的逐行事件出口。 */
    @Autowired(required = false)
    private ExperimentProbe experiment;
    /** 仅在冻结试次明确启用时保存每次控制判断。 */
    @Value("${bethere.eval.admission-decisions:false}")
    private boolean recordDecisions;
    /** 同一进程内的连续采样序号，覆盖提前退出和未知回执。 */
    private long sampleTick;
    /** 最近一次确认的乘性降速由哪轮采样触发，尚未降速时为零。 */
    private long growthBaselineTick;

    /**
     * 装配调速依赖并校验 AIMD 初始速率。
     * @param processing 本进程发送确认和首次裁决计数
     * @param clock 样本时间来源
     * @param redis Redis 启用状态及固定速率
     * @param properties 采样与积压配置
     * @param policy AIMD 决策规则
     * @param rates Redis 调速轮次
     * @param index 当前实例全局占用目录
     * @param metrics 入口计数
     * @throws IllegalArgumentException AIMD 的初始速率超出配置范围
     */
    DefaultPurchaseRateControl(PurchaseProcessingMetrics processing, Clock clock, RedisPurchaseProperties redis,
            PurchaseAdmissionProperties properties, AimdRatePolicy policy, RedisRateLimitStore rates,
            PurchasePipelineMetrics metrics,
            com.bethere.reservation.PurchaseEntryIndex index) {
        this.brokerIndex = index;
        if (properties.adaptive() && (redis.tokensPerSecond() < properties.minimumRate()
                || redis.tokensPerSecond() > properties.maximumRate())) {
            throw new IllegalArgumentException("bethere.admission.initial-rate 必须在 minimum-rate 和 maximum-rate 之间");
        }
        this.processing = processing;
        this.clock = clock;
        this.redis = redis;
        this.properties = properties;
        this.policy = policy;
        this.rates = rates;
        this.metrics = metrics;
    }

    /** 为每次采样编号，确认调速目标，并在同一处整体发布入口快照。 */
    @Scheduled(fixedDelayString = "${bethere.admission.sample-delay}")
    @Override
    public synchronized void sampleAndAdjust() {
        if (!redis.enabled()) {
            return;
        }
        Instant observed = clock.instant();
        sampleTick++;
        if (!recordDecisions || experiment == null) {
            decide(observed, null);
            return;
        }
        var evidence = new DecisionEvidence(sampleTick);
        try {
            decide(observed, evidence);
        } finally {
            experiment.event("admission_control", "tick", evidence.tick, "observedNs", nanos(observed),
                    "mode", properties.adaptive() ? "aimd" : "fixed", "detail", evidence.detail,
                    "publications", evidence.publications, "paused", paused, "recoveryRequired", recoveryRequired,
                    "snapshotValidUntilNs", current == null ? null : nanos(current.validUntil()));
        }
    }

    /**
     * 采集并执行一次调速判断。降速只使用最近一次已确认降速的触发采样之后形成的窗口。
     * 取证启用时保留策略输入、降速基线和实际发布。
     * @param observed 本次采样开始时刻
     * @param evidence 本轮取证容器，普通运行时为空
     */
    private void decide(Instant observed, DecisionEvidence evidence) {
        AdmissionSnapshot prior = current;
        Sample sample = readSample(observed);
        if (sample == null) {
            mark(evidence, "outcome", "sample_failed");
            return;
        }
        if (evidence != null) {
            evidence.detail.put("sample", Map.of("pending", sample.pending(), "accepted", sample.accepted(),
                    "completed", sample.completed(), "rejected", sample.rejected()));
        }
        Instant sampledAt = clock.instant();
        boolean expired = expired(prior, sampledAt);
        if (expired) {
            requireFreshRecovery();
        }
        if (!sampledAt.isBefore(observed.plus(properties.sampleValidity()))) {
            resetWindows();
            mark(evidence, "outcome", "sample_expired");
            return;
        }
        boolean protection = sample.pending() >= properties.protectionLimit();
        mark(evidence, "hardProtection", protection);
        recoveryRequired |= protection;
        paused |= protection;
        recordWindow(sample);
        if (paused) {
            // Hard protection takes effect before waiting on Redis.
            publish(sample, true, evidence);
        }
        try {
            boolean retried = unconfirmed != null;
            Optional<AppliedRate> applied = retried ? Optional.of(confirmTarget(evidence, true)) : rates.current();
            Instant redisReadAt = clock.instant();
            if (!redisReadAt.isBefore(observed.plus(properties.sampleValidity()))) {
                requireFreshRecovery();
                mark(evidence, "outcome", "redis_read_expired");
                return;
            }
            if (!expired && expired(prior, redisReadAt)) {
                requireFreshRecovery();
                recordWindow(sample);
                publish(sample, true, evidence);
                expired = true;
            }
            long rate = applied.map(AppliedRate::tokensPerSecond).orElse((long) redis.tokensPerSecond());
            // 触发采样结束了旧窗口，也为下一个完整窗口提供起点。
            int growthWindowCount = (int) Math.min(windows.size(), sampleTick - growthBaselineTick);
            if (evidence != null) {
                evidence.detail.put("policyInputRate", rate);
                evidence.detail.put("policyInputRound", applied.map(AppliedRate::round).orElse(0L));
                evidence.detail.put("policyInputPaused", paused);
                evidence.detail.put("growthBaselineTick", growthBaselineTick);
                evidence.detail.put("growthWindowCount", growthWindowCount);
                evidence.detail.put("windows", windows.stream().map(window -> Map.of("pending", window.pending(),
                        "accepted", window.accepted(), "completed", window.completed(), "rejected",
                        window.overloadRejections())).toList());
            }
            Decision decision = properties.adaptive()
                    ? policy.decide(rate, paused, List.copyOf(windows), growthWindowCount)
                    : fixedDecision(sample);
            if (paused && !recoveryRequired && !decision.paused() && properties.adaptive()) {
                decision = new Decision(rate, false);
            }
            if (evidence != null) {
                evidence.detail.put("targetRate", decision.tokensPerSecond());
                evidence.detail.put("targetPaused", decision.paused());
            }
            if (applied.isEmpty() || (!retried && decision.tokensPerSecond() != rate)) {
                var target = new AppliedRate(Math.incrementExact(applied.map(AppliedRate::round).orElse(0L)),
                        decision.tokensPerSecond());
                unconfirmed = new RateTarget(target, decision.multiplicativeDecrease() ? sampleTick : 0L);
                applied = Optional.of(confirmTarget(evidence, false));
            }
            AppliedRate effective = applied.orElseThrow();
            if (evidence != null) {
                evidence.detail.put("round", effective.round());
                evidence.detail.put("rate", effective.tokensPerSecond());
            }
            Instant publicationTime = clock.instant();
            if (!publicationTime.isBefore(observed.plus(properties.sampleValidity()))) {
                requireFreshRecovery();
                mark(evidence, "outcome", "publish_expired");
            } else if (!expired && expired(prior, publicationTime)) {
                // 在 Redis 等待期间断开的样本链，只能从本次样本重新建立基线。
                requireFreshRecovery();
                recordWindow(sample);
                publish(sample, true, evidence);
                mark(evidence, "outcome", "previous_expired_at_publish");
            } else {
                paused = decision.paused() || (paused && decision.tokensPerSecond() != effective.tokensPerSecond());
                recoveryRequired &= paused;
                publish(sample, paused, evidence);
                mark(evidence, "outcome", "published");
            }
            metrics.recordAdmissionRate(effective.round(), effective.tokensPerSecond());
            LOGGER.atDebug().addKeyValue("event", "admission_decision")
                    .addKeyValue("admission_round", effective.round())
                    .addKeyValue("pending", sample.pending()).addKeyValue("accepted", sample.accepted())
                    .addKeyValue("completed", sample.completed()).addKeyValue("overload", sample.rejected())
                    .addKeyValue("tokens_per_second", effective.tokensPerSecond()).addKeyValue("paused", paused)
                    .addKeyValue("sample_age_ms", Duration.between(observed, clock.instant()).toMillis())
                    .log("已确认入口调速轮次");
        } catch (ResultUnavailableException failure) {
            Instant failedAt = clock.instant();
            if (!expired && expired(prior, failedAt)) {
                requireFreshRecovery();
                if (failedAt.isBefore(observed.plus(properties.sampleValidity()))) {
                    recordWindow(sample);
                    publish(sample, true, evidence);
                }
            }
            mark(evidence, "outcome", "redis_unconfirmed");
            LOGGER.atDebug().setCause(failure).log("Redis 调速确认待核实");
        }
    }

    /**
     * 在启用逐轮取证时写入一个字段。
     * @param evidence 当前取证容器，未启用时为空
     * @param key 日志字段名
     * @param value 字段值
     */
    private static void mark(DecisionEvidence evidence, String key, Object value) {
        if (evidence != null) {
            evidence.detail.put(key, value);
        }
    }

    /**
     * 把与平台使用相同时间源的时刻转换为离线逐笔对照用的 UTC 纳秒。
     * @param time 待转换时刻
     * @return 自 Unix 纪元起的纳秒
     */
    private static long nanos(Instant time) {
        return time.getEpochSecond() * 1_000_000_000L + time.getNano();
    }

    /**
     * 判断本轮开始前发布的样本在指定时刻是否已经到期。
     * @param snapshot 上一份样本，首次采样时为空
     * @param instant 检查时刻
     * @return 存在旧样本且已达到有效期终点时为真
     */
    private static boolean expired(AdmissionSnapshot snapshot, Instant instant) {
        return snapshot != null && !instant.isBefore(snapshot.validUntil());
    }

    /** 停止新预占的恢复决策，清除连续窗口并锁定保守恢复。 */
    private void requireFreshRecovery() {
        paused = true;
        recoveryRequired = true;
        resetWindows();
    }

    /**
     * 将同一份入口快照发布给实时请求和指标采集。
     * @param sample 用于发布的完整样本
     * @param pause 当前是否禁止新预占
     * @param evidence 当前取证容器，未启用时为空
     */
    private void publish(Sample sample, boolean pause, DecisionEvidence evidence) {
        Instant observed = sample.observed();
        Instant until = observed.plus(properties.sampleValidity());
        if (evidence != null) {
            evidence.publications.add(Map.of("atNs", nanos(clock.instant()), "validUntilNs", nanos(until),
                    "paused", pause));
        }
        current = new AdmissionSnapshot(observed, until, pause);
        metrics.recordAdmission(sample.pending(), observed, until, pause);
    }

    /**
     * 读取本进程累计值和 Redis 未结清占用，记录耗时。
     * @param observed 观察起点
     * @return 完整且计数一致的读数，查询失败时为空
     */
    private Sample readSample(Instant observed) {
        long started = System.nanoTime();
        try {
            var totals = processing.totals();
            long outstanding = brokerIndex.holdCount();
            metrics.recordBackground("admission_sample", true, Duration.ofNanos(System.nanoTime() - started));
            return new Sample(observed, totals.confirmedSends(), totals.firstCompletions(),
                    metrics.purchaseCount(PurchaseEvent.OVERLOAD_REJECTION), outstanding);
        } catch (DataAccessException | ResultUnavailableException failure) {
            metrics.recordBackground("admission_sample", false, Duration.ofNanos(System.nanoTime() - started));
            resetWindows();
            LOGGER.atWarn().addKeyValue("elapsed_nanos", System.nanoTime() - started).setCause(failure)
                    .log("积压采样失败，保留原样本有效期");
            return null;
        }
    }

    /**
     * 由相邻样本构造一个窗口，只保留策略需要的最近窗口。
     * @param sample 当前完整样本
     */
    private void recordWindow(Sample sample) {
        if (previous != null) {
            if (sample.accepted() < previous.accepted() || sample.completed() < previous.completed()
                    || sample.rejected() < previous.rejected()
                    || !sample.observed().isBefore(previous.observed().plus(properties.sampleValidity()))) {
                resetWindows();
            } else {
                windows.addLast(new Window(sample.pending(), sample.accepted() - previous.accepted(),
                        sample.completed() - previous.completed(), sample.rejected() - previous.rejected()));
                if (windows.size() > Math.max(properties.growthSamples(), properties.resumeSamples())) {
                    windows.removeFirst();
                }
            }
        }
        previous = sample;
    }

    /**
     * 使用固定速率并遵守主库积压恢复线。
     * @param sample 当前主库计数
     * @return 固定目标速率及暂停状态
     */
    private Decision fixedDecision(Sample sample) {
        if (!paused || sample.pending() > properties.resumeLimit() || windows.isEmpty()
                || windows.getLast().accepted() > windows.getLast().completed()) {
            fixedRecovery = 0;
        } else if (fixedRecovery < properties.resumeSamples()) {
            fixedRecovery++;
        }
        return new Decision(redis.tokensPerSecond(), paused && fixedRecovery < properties.resumeSamples());
    }

    /**
     * 提交待确认的绝对速率目标，重试沿用同一轮次。Redis 确认该次乘性降速实际生效后，
     * 以最初触发写入的采样为新的降速基线。收到可信回执后释放待确认项。
     * @param evidence 当前取证容器，未启用时为空
     * @param retry 本次调用是否尝试确认先前结果未知的写入
     * @return Redis 实际已应用的配置
     * @throws ResultUnavailableException 这次仍未能取得确认
     */
    private AppliedRate confirmTarget(DecisionEvidence evidence, boolean retry) throws ResultUnavailableException {
        RateTarget target = unconfirmed;
        if (evidence != null) {
            evidence.detail.put("writeTarget", Map.of("round", target.rate().round(), "rate",
                    target.rate().tokensPerSecond(), "retry", retry));
            evidence.detail.put("decreaseTargetTick", target.decreaseTick());
        }
        var update = rates.apply(target.rate());
        unconfirmed = null;
        if (target.decreaseTick() != 0L && update.effective().equals(target.rate())) {
            growthBaselineTick = target.decreaseTick();
            mark(evidence, "appliedDecreaseTick", growthBaselineTick);
        }
        if (evidence != null) {
            var write = new LinkedHashMap<String, Object>();
            write.put("confirmedNs", nanos(clock.instant()));
            write.put("round", update.effective().round());
            write.put("rate", update.effective().tokensPerSecond());
            write.put("kind", update.kind());
            write.put("creditMilli", update.creditMilli());
            write.put("creditAtMs", update.creditAtMs());
            evidence.detail.put("writeReceipt", write);
        }
        return update.effective();
    }

    /** 清空被中断的计数基线及窗口。 */
    private void resetWindows() {
        previous = null;
        windows.clear();
        fixedRecovery = 0;
    }

    /**
     * 读取最近发布的快照。
     * @return 已发布样本，尚未完成首轮时为空
     */
    @Override
    public Optional<AdmissionSnapshot> latestSnapshot() {
        return Optional.ofNullable(current);
    }

    /** 在一个控制轮内收集字段，末尾整体发布一条试次记录。 */
    private static final class DecisionEvidence {
        /** 同一进程内连续递增的判断编号。 */
        private final long tick;
        /** 本轮采样输入、判断和调速回执。 */
        private final Map<String, Object> detail = new LinkedHashMap<>();
        /** 同一轮内按时间记录立即保护和最终发布，供重建暂停时间。 */
        private final List<Map<String, Object>> publications = new ArrayList<>();

        /**
         * 分配本轮编号，并预置未正常结束的标记。
         * @param tick 本轮取证连续序号
         */
        private DecisionEvidence(long tick) {
            this.tick = tick;
            detail.put("outcome", "interrupted");
        }
    }

    /**
     * 保留待确认的 Redis 绝对速率目标和最初触发降速的采样。
     * @param rate 待应用的轮次和速率
     * @param decreaseTick 乘性降速触发采样的序号，其他写入为零
     */
    private record RateTarget(AppliedRate rate, long decreaseTick) {
    }

    /**
     * 构造相邻窗口所需的计数。
     * @param observed 观察起点
     * @param accepted 本进程累计发送确认
     * @param completed 本进程首次裁决计数
     * @param rejected 本进程累计真实过载拒绝
     * @param held 当前所有未结清预占
     */
    private record Sample(Instant observed, long accepted, long completed, long rejected, long held) {
        /**
         * 等待同步发送、消费和结清的原号均计入保护。
         * @return 保护使用的待处理量
         */
        long pending() {
            return held;
        }
    }
}
