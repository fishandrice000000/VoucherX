package com.bethere.admission;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.bethere.admission.AimdRatePolicy.Decision;
import com.bethere.admission.AimdRatePolicy.Window;
import com.bethere.admission.RedisRateLimitStore.AppliedRate;
import com.bethere.purchase.PurchaseRequestMapper;
import com.bethere.common.ResultUnavailableException;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.TicketMetrics.PurchaseEvent;
import com.bethere.reservation.RedisPurchaseProperties;

/** 串行采集主库和入口计数，向新预占入口发布带有效期的积压保护样本。 */
@Component
@EnableConfigurationProperties(PurchaseAdmissionProperties.class)
final class DefaultPurchaseRateControl implements PurchaseRateControlJob {

    /** 记录采样和调速的结构化结果。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultPurchaseRateControl.class);
    /** 从普通池读取全平台累计计数。 */
    private final PurchaseRequestMapper requests;
    /** Broker 档使用原占用总量覆盖尚未进入主库的申请。 */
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
    /** 已发出但此前未确认的绝对速率目标。 */
    private AppliedRate unconfirmed;
    /** 等待连续恢复样本或确认重开速率时保持暂停。 */
    private boolean paused = true;
    /** 硬保护或过期后用保守速率重开。 */
    private boolean recoveryRequired;
    /** 固定组连续满足恢复条件的窗口数。 */
    private int fixedRecovery;

    /**
     * 装配调速依赖并校验 AIMD 初始速率。
     * @param requests 累计受理和完成量的持久化查询
     * @param clock 样本时间来源
     * @param redis Redis 启用状态及固定速率
     * @param properties 采样与积压配置
     * @param policy AIMD 决策规则
     * @param rates Redis 调速轮次
     * @param handoff 持久化策略
     * @param index 当前实例全局占用目录
     * @param metrics 入口计数
     * @throws IllegalArgumentException AIMD 的初始速率超出配置范围
     */
    DefaultPurchaseRateControl(PurchaseRequestMapper requests, Clock clock, RedisPurchaseProperties redis,
            PurchaseAdmissionProperties properties, AimdRatePolicy policy, RedisRateLimitStore rates,
            PurchasePipelineMetrics metrics, com.bethere.purchase.PurchaseHandoff handoff,
            com.bethere.reservation.PurchaseEntryIndex index) {
        this.brokerIndex = handoff.broker() ? index : null;
        if (properties.adaptive() && (redis.tokensPerSecond() < properties.minimumRate()
                || redis.tokensPerSecond() > properties.maximumRate())) {
            throw new IllegalArgumentException("bethere.admission.initial-rate 必须在 minimum-rate 和 maximum-rate 之间");
        }
        this.requests = requests;
        this.clock = clock;
        this.redis = redis;
        this.properties = properties;
        this.policy = policy;
        this.rates = rates;
        this.metrics = metrics;
    }

    /** 采集完整样本，确认调速目标，并在同一处整体发布入口快照。 */
    @Scheduled(fixedDelayString = "${bethere.admission.sample-delay}")
    @Override
    public synchronized void sampleAndAdjust() {
        if (!redis.enabled()) {
            return;
        }
        AdmissionSnapshot prior = current;
        Instant observed = clock.instant();
        Sample sample = readSample(observed);
        if (sample == null) {
            return;
        }
        Instant sampledAt = clock.instant();
        boolean expired = expired(prior, sampledAt);
        if (expired) {
            requireFreshRecovery();
        }
        if (!sampledAt.isBefore(observed.plus(properties.sampleValidity()))) {
            resetWindows();
            return;
        }
        boolean protection = sample.pending() >= properties.protectionLimit();
        recoveryRequired |= protection;
        paused |= protection;
        recordWindow(sample);
        if (paused) {
            // Hard protection takes effect before waiting on Redis.
            publish(sample, true);
        }
        try {
            boolean retried = unconfirmed != null;
            Optional<AppliedRate> applied = retried ? Optional.of(confirmTarget()) : rates.current();
            Instant redisReadAt = clock.instant();
            if (!redisReadAt.isBefore(observed.plus(properties.sampleValidity()))) {
                requireFreshRecovery();
                return;
            }
            if (!expired && expired(prior, redisReadAt)) {
                requireFreshRecovery();
                recordWindow(sample);
                publish(sample, true);
                expired = true;
            }
            long rate = applied.map(AppliedRate::tokensPerSecond).orElse((long) redis.tokensPerSecond());
            Decision decision = properties.adaptive() ? policy.decide(rate, paused, List.copyOf(windows))
                    : fixedDecision(sample);
            if (paused && !recoveryRequired && !decision.paused() && properties.adaptive()) {
                decision = new Decision(rate, false);
            }
            if (applied.isEmpty() || (!retried && decision.tokensPerSecond() != rate)) {
                unconfirmed = new AppliedRate(Math.incrementExact(applied.map(AppliedRate::round).orElse(0L)),
                        decision.tokensPerSecond());
                applied = Optional.of(confirmTarget());
            }
            AppliedRate effective = applied.orElseThrow();
            Instant publicationTime = clock.instant();
            if (!publicationTime.isBefore(observed.plus(properties.sampleValidity()))) {
                requireFreshRecovery();
            } else if (!expired && expired(prior, publicationTime)) {
                // 在 Redis 等待期间断开的样本链，只能从本次样本重新建立基线。
                requireFreshRecovery();
                recordWindow(sample);
                publish(sample, true);
            } else {
                paused = decision.paused() || (paused && decision.tokensPerSecond() != effective.tokensPerSecond());
                recoveryRequired &= paused;
                publish(sample, paused);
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
                    publish(sample, true);
                }
            }
            LOGGER.atDebug().setCause(failure).log("Redis 调速确认待核实");
        }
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
     */
    private void publish(Sample sample, boolean pause) {
        Instant observed = sample.observed();
        Instant until = observed.plus(properties.sampleValidity());
        current = new AdmissionSnapshot(observed, until, pause);
        metrics.recordAdmission(sample.pending(), observed, until, pause);
    }

    /**
     * 查询同一读视图，记录逻辑扫描量及实际查询耗时。
     * @param observed 观察起点
     * @return 完整且计数一致的读数，查询失败时为空
     */
    private Sample readSample(Instant observed) {
        long started = System.nanoTime();
        try {
            var totals = requests.readTotals();
            metrics.recordBackground("admission_sample", true, Duration.ofNanos(System.nanoTime() - started));
            LOGGER.atDebug().addKeyValue("accepted", totals.accepted()).addKeyValue("completed", totals.completed())
                    .addKeyValue("matched_rows", totals.accepted())
                    .addKeyValue("elapsed_nanos", System.nanoTime() - started).log("已采集主库积压");
            if (totals.completed() > totals.accepted()) {
                resetWindows();
                return null;
            }
            return new Sample(observed, totals.accepted(), totals.completed(),
                    metrics.purchaseCount(PurchaseEvent.OVERLOAD_REJECTION),
                    brokerIndex == null ? 0 : brokerIndex.holdCount());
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
     * 重试原轮次及原目标，收到确认后释放待确认项。
     * @return Redis 实际已应用的配置
     * @throws ResultUnavailableException 这次仍未能取得确认
     */
    private AppliedRate confirmTarget() throws ResultUnavailableException {
        AppliedRate applied = rates.apply(unconfirmed);
        unconfirmed = null;
        return applied;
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

    /**
     * 构造相邻窗口所需的计数。
     * @param observed 观察起点
     * @param accepted 主库累计受理
     * @param completed 主库累计完成
     * @param rejected 本进程累计真实过载拒绝
     * @param held 当前所有未结清预占，主库档为零
     */
    private record Sample(Instant observed, long accepted, long completed, long rejected, long held) {
        /**
         * 原占用涵盖已登记待锁工作，取较大值避免重复累加。
         * @return 保护使用的待处理量
         */
        long pending() {
            return Math.max(held, accepted - completed);
        }
    }
}
