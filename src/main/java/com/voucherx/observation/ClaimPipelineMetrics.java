package com.voucherx.observation;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.voucherx.admission.CircuitBreaker;
import com.voucherx.observation.VoucherMetrics.CallOutcome;
import com.voucherx.observation.VoucherMetrics.ClaimEvent;
import com.voucherx.observation.VoucherMetrics.Operation;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/** 以有限标签发布抢券、投递、核销与后台任务指标。 */
@Component
public final class ClaimPipelineMetrics implements VoucherMetrics {

    /** 记录两个依赖各自的状态切换。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ClaimPipelineMetrics.class);
    /** 依赖最近一次已观察的阶段。 */
    private final ConcurrentMap<Operation, CircuitBreaker.State> states = new ConcurrentHashMap<>();
    /** 缓存实际依赖调用计时器。 */
    private final ConcurrentMap<Call, Timer> calls = new ConcurrentHashMap<>();
    /** 缓存入口计数器，供调速读取累计过载拒绝。 */
    private final ConcurrentMap<ClaimEvent, Counter> events = new ConcurrentHashMap<>();
    /** 应用内可供 Actuator 采集的指标注册表。 */
    private final MeterRegistry registry;
    /** 最近一次完整的主库积压观察。 */
    private volatile AdmissionReading admission;
    /** Redis 已确认生效的速率与轮次。 */
    private volatile RateReading rate;
    /** 主库最近确认的最长待处理年龄，未知时为空。 */
    private volatile Duration oldestPending;
    /** RocketMQ 已启动的发券消费线程数，未订阅时为零。 */
    private volatile int grantConsumerConcurrency;

    /**
     * 注册快照型指标，后续调用只更新值。
     * @param registry 应用内指标注册表
     * @param clock 样本年龄的 UTC 时钟
     */
    public ClaimPipelineMetrics(MeterRegistry registry, Clock clock) {
        this.registry = registry;
        registry.gauge("voucherx.admission.pending", this,
                metrics -> metrics.admission == null ? Double.NaN : metrics.admission.pending());
        registry.gauge("voucherx.admission.sample.age.seconds", this, metrics -> metrics.admission == null ? Double.NaN
                : Duration.between(metrics.admission.observed(), clock.instant()).toMillis() / 1000.0);
        registry.gauge("voucherx.admission.round", this,
                metrics -> metrics.rate == null ? Double.NaN : metrics.rate.round());
        registry.gauge("voucherx.admission.rate", this,
                metrics -> metrics.rate == null ? Double.NaN : metrics.rate.tokensPerSecond());
        registry.gauge("voucherx.admission.paused", this,
                metrics -> metrics.admission == null || metrics.admission.paused()
                        || !clock.instant().isBefore(metrics.admission.validUntil()) ? 1 : 0);
        registry.gauge("voucherx.claim.delivery.consumer.concurrency", this,
                metrics -> metrics.grantConsumerConcurrency);
        registry.gauge("voucherx.claim.pending.oldest.seconds", this, metrics -> {
            Duration age = metrics.oldestPending;
            return age == null ? Double.NaN : age.toMillis() / 1000.0;
        });
        for (Operation operation : Operation.values()) {
            io.micrometer.core.instrument.Gauge.builder("voucherx.dependency.breaker.state", states,
                    value -> value.containsKey(operation) ? value.get(operation).ordinal() : Double.NaN)
                    .tag("operation", tag(operation)).register(registry);
        }
    }

    /**
     * 发布 SDK 已启动的发券消费线程上限，关闭订阅时写零。
     * @param concurrency 已启动的消费线程数，未订阅时为零
     */
    public void recordGrantConsumerConcurrency(int concurrency) {
        grantConsumerConcurrency = concurrency;
    }

    /**
     * 记录一次真实依赖调用及其耗时。
     * @param operation 本次依赖
     * @param phase 取得许可时的阶段
     * @param outcome 已知调用结果
     * @param elapsed 调用耗时
     */
    @Override
    public void recordCall(Operation operation, CircuitBreaker.State phase, CallOutcome outcome, Duration elapsed) {
        Call key = new Call(operation, phase, outcome);
        calls.computeIfAbsent(key, ignored -> registry.timer("voucherx.dependency.call",
                "operation", tag(operation), "phase", tag(phase), "outcome", tag(outcome))).record(elapsed);
    }

    /**
     * 计数 Java 本地没有取得依赖许可的请求。
     * @param operation 本次被拒的操作
     */
    @Override
    public void recordBreakerRejection(Operation operation) {
        registry.counter("voucherx.dependency.breaker.rejected", "operation", tag(operation)).increment();
    }

    /**
     * 更新实例状态并记录实际切换。
     * @param operation 变更的操作
     * @param state 当前阶段
     */
    @Override
    public void recordBreakerState(Operation operation, CircuitBreaker.State state) {
        if (states.put(operation, state) != state) {
            LOGGER.atInfo().addKeyValue("operation", operation).addKeyValue("breaker_state", state)
                    .log("依赖熔断状态变化");
        }
    }

    /**
     * 计数一次入口事件。
     * @param event 入口观察到的结果类型
     */
    @Override
    public void recordClaim(ClaimEvent event) {
        events.computeIfAbsent(event, key -> registry.counter("voucherx.claim.entry", "event", tag(key))).increment();
    }

    /**
     * 读取一种入口事件的累计值。
     * @param event 采样所需的事件类型
     * @return 自进程启动以来观察到的事件数
     */
    public long claimCount(ClaimEvent event) {
        Counter counter = events.get(event);
        return counter == null ? 0 : (long) counter.count();
    }

    /**
     * 记录首次发券终态与是否配到受理确认。
     * @param granted 是否创建了用户券
     * @param sinceAcceptance 与本进程受理确认配对的耗时，缺端时为空
     */
    @Override
    public void recordGrant(boolean granted, Duration sinceAcceptance) {
        String outcome = granted ? "granted" : "failed";
        registry.counter("voucherx.claim.grant.first", "outcome", outcome).increment();
        if (sinceAcceptance == null) {
            registry.counter("voucherx.claim.grant.unpaired", "outcome", outcome).increment();
        } else {
            registry.timer("voucherx.claim.acceptance.to.terminal", "outcome", outcome).record(sinceAcceptance);
        }
    }

    /**
     * 记录核销成功答复和处理耗时。
     * @param firstRedemption 是否首次提交
     * @param elapsed 核销服务处理时间
     */
    @Override
    public void recordRedemption(boolean firstRedemption, Duration elapsed) {
        registry.timer("voucherx.redemption.service", "outcome", firstRedemption ? "first" : "replay").record(elapsed);
    }

    /**
     * 记录受理首次提交确认与 HTTP 到达之间的间隔。
     * @param elapsed 此次服务端受理延迟
     */
    public void recordAcceptance(Duration elapsed) {
        registry.timer("voucherx.claim.acceptance").record(elapsed);
    }

    /**
     * 记录一次有限类别的主库或投递结果。
     * @param event 计数事件
     */
    public void recordEvent(OperationalEvent event) {
        registry.counter("voucherx.operation.events", "event", tag(event)).increment();
    }

    /**
     * 记录一次核账或积压采样的耗时。
     * @param task 有限后台操作名称
     * @param completed 是否完成整个操作
     * @param elapsed 该操作的耗时
     */
    public void recordBackground(String task, boolean completed, Duration elapsed) {
        registry.timer("voucherx.background.run", "task", task, "outcome", completed ? "complete" : "incomplete")
                .record(elapsed);
    }

    /**
     * 发布最近主库读数及入口保护状态。
     * @param pending 当前积压
     * @param observed 完整样本的观测起点
     * @param validUntil 入口允许使用该样本的截止时刻
     * @param paused 已进入积压保护状态时为真
     */
    public void recordAdmission(long pending, Instant observed, Instant validUntil, boolean paused) {
        admission = new AdmissionReading(pending, observed, validUntil, paused);
    }

    /**
     * 更新最近确认的 Redis 调速轮次和速率。
     * @param round 已应用轮次
     * @param tokensPerSecond 实际生效的速率
     */
    public void recordAdmissionRate(long round, long tokensPerSecond) {
        rate = new RateReading(round, tokensPerSecond);
    }

    /**
     * 更新主库观察到的最长待处理时长。
     * @param age 最老待处理年龄，读取失败时为空，无待处理时为零
     */
    public void recordOldestPending(Duration age) {
        oldestPending = age;
    }

    /**
     * 将枚举值转换成稳定的指标标签。
     * @param value 有限的枚举值
     * @return 小写标签
     */
    private static String tag(Enum<?> value) {
        return value.name().toLowerCase(Locale.ROOT);
    }

    /**
     * 实际依赖调用的标签组合。
     * @param operation 依赖操作
     * @param phase 放行阶段
     * @param outcome 依赖答复
     */
    private record Call(Operation operation, CircuitBreaker.State phase, CallOutcome outcome) {
    }

    /**
     * 用于指标采集的主库样本。
     * @param pending 待处理量
     * @param observed 采样观察时刻
     * @param validUntil 样本到期时间
     * @param paused 是否已开启保护
     */
    private record AdmissionReading(long pending, Instant observed, Instant validUntil, boolean paused) {
    }

    /**
     * Redis 已确认应用的入口速率。
     * @param round 已确认轮次
     * @param tokensPerSecond 每秒补充量
     */
    private record RateReading(long round, long tokensPerSecond) {
    }

    /** 消息、事务与后台告警的有限事件。 */
    public enum OperationalEvent {
        /** 受理提交待核实。 */
        ACCEPTANCE_UNKNOWN,
        /** 发券提交待核实。 */
        GRANT_UNKNOWN,
        /** 核销提交待核实。 */
        REDEMPTION_UNKNOWN,
        /** 发券主库争用重试。 */
        GRANT_CONTENTION,
        /** 发券明确检测到数据库锁等待故障。 */
        GRANT_LOCK_FAILURE,
        /** 核销明确检测到数据库锁等待故障。 */
        REDEMPTION_LOCK_FAILURE,
        /** 补发确认更新了下次检查时间。 */
        RETRY_SCHEDULED,
        /** 本次补发时间推进未获确认。 */
        RETRY_UPDATE_UNCONFIRMED,
        /** 消费者收到 Broker 重投。 */
        MESSAGE_REDELIVERED,
        /** 消费者请求 Broker 重投。 */
        MESSAGE_RETRY,
        /** 交付已达到死信重投上限。 */
        MESSAGE_REDELIVERY_EXHAUSTED,
        /** 已达重投上限的申请后来取到发券终态。 */
        MESSAGE_EXHAUSTION_RECOVERED,
        /** 主库最老待处理超龄。 */
        PENDING_OVERDUE,
        /** 已排清超龄待处理。 */
        PENDING_AGE_RECOVERED,
        /** 活动完整核账发现差异。 */
        AUDIT_DIFFERENCE,
        /** 活动完整核账确认差异已消失。 */
        AUDIT_DIFFERENCE_RESOLVED,
        /** 活动一定时间未完成完整核账。 */
        AUDIT_COVERAGE_OVERDUE,
        /** 活动恢复完整核账。 */
        AUDIT_COVERAGE_RESTORED
    }
}
