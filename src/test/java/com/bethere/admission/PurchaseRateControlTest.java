package com.bethere.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.test.util.ReflectionTestUtils;

import com.bethere.admission.AimdRatePolicy.Decision;
import com.bethere.admission.AimdRatePolicy.Window;
import com.bethere.admission.RedisRateLimitStore.AppliedRate;
import com.bethere.admission.RedisRateLimitStore.RateUpdate;
import com.bethere.observation.PurchaseProcessingMetrics;
import com.bethere.observation.PurchaseProcessingMetrics.Totals;
import com.bethere.common.ResultUnavailableException;
import com.bethere.eval.ExperimentProbe;
import com.bethere.observation.PurchasePipelineMetrics;
import com.bethere.observation.TicketMetrics.PurchaseEvent;
import com.bethere.reservation.RedisPurchaseProperties;

/** 验证采样失败、回执丢失和积压恢复的调速顺序。 */
final class PurchaseRateControlTest {

    /** 由 JUnit 创建测试实例。 */
    PurchaseRateControlTest() {
    }

    /**
     * 两个高速增长窗口乘性降速，丢回执后重试同轮，积压超过上限后从保守值重开，
     * 正常放行时，持续取得两个逐窗稳定的窗口且有过载拒绝后升速。
     * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
     */
    @Test
    void retriesTheAbsoluteTargetAndRecoversAtConservativeRate() throws ResultUnavailableException {
        var fixture = new Fixture();
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isFalse();

        fixture.sample(50, 0);
        fixture.sample(85, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));
        fixture.sample(100, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));
        assertThat(fixture.adjustments.get()).isEqualTo(2);
        assertThat(fixture.paused()).isTrue();

        fixture.sample(100, 90);
        fixture.sample(100, 90);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 30));
        assertThat(fixture.paused()).isFalse();
        fixture.metrics.recordPurchase(PurchaseEvent.NO_QUOTA);
        fixture.sample(100, 90);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 30));
        fixture.sample(101, 90);
        fixture.metrics.recordPurchase(PurchaseEvent.OVERLOAD_REJECTION);
        fixture.sample(102, 92);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 30));
        fixture.sample(102, 92);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(10, 40));
    }

    /**
     * 首次降速及后续降速都恰好需要配置数量的增长窗口。降速后的首个间隔从触发采样开始。
     * @param growthSamples 每次降速所需的完整增长窗口数
     * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
     */
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void waitsForExactlyTheConfiguredNumberOfNewGrowthWindows(int growthSamples) throws ResultUnavailableException {
        var fixture = new Fixture(true, growthSamples);
        fixture.loseFirstDecreaseReceipt = false;
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isFalse();

        int accepted = 60;
        for (int i = 1; i <= growthSamples; i++) {
            fixture.sample(++accepted, 0);
            assertThat(fixture.applied.get().tokensPerSecond()).isEqualTo(i < growthSamples ? 100 : 50);
        }
        for (int i = 1; i <= growthSamples; i++) {
            fixture.sample(++accepted, 0);
            assertThat(fixture.applied.get().tokensPerSecond()).isEqualTo(i < growthSamples ? 50 : 25);
        }
        for (int i = 1; i <= growthSamples; i++) {
            fixture.sample(++accepted, 0);
            assertThat(fixture.applied.get().tokensPerSecond()).isEqualTo(i < growthSamples ? 25 : 12);
        }
        assertThat(fixture.adjustments.get()).isEqualTo(3);
    }

    /**
     * 降速后的窗口必须连续净增长。中间持平时，之后要重新取得两段增长。
     * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
     */
    @Test
    void aNonGrowingWindowInterruptsTheNewGrowthSequence() throws ResultUnavailableException {
        var fixture = new Fixture();
        fixture.loseFirstDecreaseReceipt = false;
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(50, 0);
        fixture.sample(60, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(7, 100));
        fixture.sample(65, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));

        fixture.sample(70, 0);
        fixture.sample(73, 3);
        fixture.sample(78, 3);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));
        fixture.sample(83, 3);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 25));
    }

    /**
     * 两个完整窗口确认量固定为 40 和 45。各窗占用和净流均满足条件才可因过载拒绝升速。
     * @param scenario 测试报告中的场景名
     * @param firstCompleted 前窗首次裁决量
     * @param lastCompleted 后窗首次裁决量
     * @param firstPending 前窗未结清预占数
     * @param lastPending 后窗未结清预占数
     * @param rejections 前窗过载拒绝数
     * @param expectedRate 本轮应采用的每秒令牌补充数
     */
    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "两窗持平且占用等于恢复线, 40, 45, 60, 60, 1, 180",
            "两窗均净减, 41, 46, 60, 59, 1, 180",
            "前窗增长且合计持平, 37, 48, 60, 60, 1, 160",
            "后窗增长且合计持平, 43, 42, 60, 60, 1, 160",
            "前窗增长且合计净减一笔, 37, 49, 60, 60, 1, 160",
            "后窗增长且合计净减一笔, 44, 42, 60, 60, 1, 160",
            "前窗占用超线, 40, 45, 61, 60, 1, 160",
            "后窗占用超线, 40, 45, 60, 61, 1, 160",
            "没有过载拒绝, 40, 45, 60, 60, 0, 160"
    })
    void increasesOnlyWithLowBacklogDemandAndNonGrowingWindows(String scenario, long firstCompleted,
            long lastCompleted, long firstPending, long lastPending, long rejections, long expectedRate) {
        var policy = policyWithResumeSamples(2);
        var windows = List.of(new Window(firstPending, 40, firstCompleted, rejections),
                new Window(lastPending, 45, lastCompleted, 0));
        assertThat(policy.decide(160, false, windows, 2)).isEqualTo(new Decision(expectedRate, false));
    }

    /**
     * 配置使用三个完整窗口，两个窗口或只有末尾两窗稳定时都不升速。最新三个窗口均稳定时，
     * 更旧的超线窗口不参与判断，步长受最高速率约束。
     */
    @Test
    void increaseUsesOnlyTheConfiguredNumberOfCompleteWindows() {
        var policy = policyWithResumeSamples(3);
        var windows = List.of(new Window(61, 40, 40, 0),
                new Window(57, 40, 40, 0),
                new Window(57, 40, 40, 1),
                new Window(55, 40, 42, 0));
        var growingFirst = List.of(new Window(57, 41, 40, 0), windows.get(2), windows.get(3));
        assertThat(policy.decide(195, false, windows.subList(2, 4), 2)).isEqualTo(new Decision(195, false));
        assertThat(policy.decide(195, false, growingFirst, 3)).isEqualTo(new Decision(195, false));
        assertThat(policy.decide(195, false, windows, 4)).isEqualTo(new Decision(200, false));
    }

    /**
     * 用部署默认阈值和速率配置构造策略，按测试改变恢复与升速使用的窗口数。
     * @param resumeSamples 恢复和升速所需的连续完整窗口数
     * @return 使用指定窗口数的 AIMD 策略
     */
    private BacklogAimdRatePolicy policyWithResumeSamples(int resumeSamples) {
        var config = new PurchaseAdmissionProperties(PurchaseAdmissionProperties.Mode.AIMD,
                Duration.ofMillis(250), Duration.ofSeconds(5), 500, 120, 60, resumeSamples, 2, 10, 200, 50, 20, 0.8);
        return new BacklogAimdRatePolicy(config);
    }

    /**
     * 首次写入结果未知时，同轮确认沿用最初的降速触发点，原窗口及真实账本余额均可取证。
     * @param alreadyApplied 首次未知写入是否已在 Redis 生效
     * @throws ResultUnavailableException 模拟依赖不能按顺序返回采样或调速结果
     */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void recordsDecisionWindowAndBalanceWhenConfirmingAnUnknownWrite(boolean alreadyApplied)
            throws ResultUnavailableException {
        var fixture = new Fixture();
        fixture.applyBeforeLostReceipt = alreadyApplied;
        var events = new ArrayList<Map<String, Object>>();
        var probe = mock(ExperimentProbe.class, invocation -> {
            Object[] raw = invocation.getRawArguments();
            assertThat(raw[0]).isEqualTo("admission_control");
            Object[] fields = (Object[]) raw[1];
            var event = new LinkedHashMap<String, Object>();
            for (int i = 0; i < fields.length; i += 2) {
                event.put((String) fields[i], fields[i + 1]);
            }
            events.add(event);
            return null;
        });
        ReflectionTestUtils.setField(fixture.control, "experiment", probe);
        ReflectionTestUtils.setField(fixture.control, "recordDecisions", true);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(50, 0);
        fixture.sample(85, 0);
        fixture.sample(90, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));
        assertThat(fixture.adjustments.get()).isEqualTo(2);
        fixture.sample(95, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 25));

        assertThat(events).hasSize(7);
        assertThat(events.get(4).get("tick")).isEqualTo(5L);
        var sent = (Map<?, ?>) events.get(4).get("detail");
        assertThat(sent.get("outcome")).isEqualTo("redis_unconfirmed");
        assertThat(sent.get("growthBaselineTick")).isEqualTo(0L);
        assertThat(sent.get("growthWindowCount")).isEqualTo(2);
        assertThat(sent.get("decreaseTargetTick")).isEqualTo(5L);
        assertThat(sent.get("appliedDecreaseTick")).isNull();
        assertThat(sent.get("writeTarget")).isEqualTo(Map.of("round", 8L, "rate", 50L, "retry", false));
        assertThat(sent.get("writeReceipt")).isNull();
        assertThat(sent.get("windows")).isEqualTo(List.of(
                Map.of("pending", 50L, "accepted", 50L, "completed", 0L, "rejected", 0L),
                Map.of("pending", 85L, "accepted", 35L, "completed", 0L, "rejected", 0L)));
        var confirmed = (Map<?, ?>) events.get(5).get("detail");
        assertThat(confirmed.get("growthBaselineTick")).isEqualTo(5L);
        assertThat(confirmed.get("growthWindowCount")).isEqualTo(1);
        assertThat(confirmed.get("appliedDecreaseTick")).isEqualTo(5L);
        assertThat(confirmed.get("writeTarget")).isEqualTo(Map.of("round", 8L, "rate", 50L, "retry", true));
        var receipt = (Map<?, ?>) confirmed.get("writeReceipt");
        assertThat(receipt.get("kind")).isEqualTo(alreadyApplied ? "retained" : "changed");
        assertThat(receipt.get("creditMilli")).isEqualTo(2040L);
        var next = (Map<?, ?>) events.get(6).get("detail");
        assertThat(next.get("growthBaselineTick")).isEqualTo(5L);
        assertThat(next.get("growthWindowCount")).isEqualTo(2);
        assertThat(next.get("appliedDecreaseTick")).isEqualTo(7L);
    }

    /**
     * 降速后的增长采样中断时，保留原快照，并在下一份完整读数上重建窗口基线。
     * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
     */
    @Test
    void failedSampleBreaksTheGrowthSequenceAfterADecrease() throws ResultUnavailableException {
        var fixture = new Fixture();
        fixture.loseFirstDecreaseReceipt = false;
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(50, 0);
        fixture.sample(65, 0);
        fixture.sample(70, 0);

        AdmissionSnapshot previous = fixture.control.latestSnapshot().orElseThrow();
        when(fixture.requests.totals()).thenThrow(new QueryTimeoutException("测试中断采样"));
        fixture.control.sampleAndAdjust();
        assertThat(fixture.control.latestSnapshot()).contains(previous);
        fixture.time.updateAndGet(now -> now.plusSeconds(1));
        fixture.sample(75, 0);
        fixture.sample(80, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));
        fixture.sample(85, 0);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 25));
    }

    /**
     * 首降后的第一个窗口到达硬保护线时，在等待 Redis 调速账本前暂停新预占。积压稳定后按原条件恢复。
     * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
     */
    @Test
    void hardProtectionStillPausesImmediatelyAfterADecrease() throws ResultUnavailableException {
        var fixture = new Fixture();
        fixture.loseFirstDecreaseReceipt = false;
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(50, 0);
        fixture.sample(65, 0);
        assertThat(fixture.paused()).isFalse();
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));

        when(fixture.rates.current()).thenAnswer(call -> {
            assertThat(fixture.paused()).isTrue();
            return Optional.of(fixture.applied.get());
        }).thenAnswer(call -> Optional.of(fixture.applied.get()));
        fixture.sample(100, 0);
        assertThat(fixture.paused()).isTrue();
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(8, 50));
        fixture.sample(100, 90);
        assertThat(fixture.paused()).isTrue();
        fixture.sample(100, 90);
        assertThat(fixture.paused()).isFalse();
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 30));
    }

    /**
     * 硬保护和过期暂停后，即使两个低占用窗口的合计净流不为正且有过载拒绝，
     * 只要有一窗净流为正就继续暂停，之后需要连续两个逐窗稳定的窗口。
     * @param adaptive 是否启用 AIMD
     * @param expired 是否由样本过期触发暂停，为假时由硬保护触发
     * @throws ResultUnavailableException 测试中的调速存储无法提供预期结果
     */
    @ParameterizedTest
    @CsvSource({ "true,false", "true,true", "false,false", "false,true" })
    void aGrowingWindowPreventsReopeningDespiteNonPositiveCombinedFlow(boolean adaptive, boolean expired)
            throws ResultUnavailableException {
        var fixture = new Fixture(adaptive);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isFalse();

        if (expired) {
            fixture.time.set(fixture.control.latestSnapshot().orElseThrow().validUntil());
            fixture.sample(100, 80);
        } else {
            fixture.sample(100, 0);
        }
        assertThat(fixture.paused()).isTrue();

        fixture.sample(110, 100);
        fixture.metrics.recordPurchase(PurchaseEvent.OVERLOAD_REJECTION);
        fixture.sample(120, 100);
        assertThat(fixture.paused()).isTrue();
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(7, 100));
        fixture.sample(120, 100);
        assertThat(fixture.paused()).isTrue();
        fixture.sample(120, 100);
        assertThat(fixture.paused()).isFalse();
        assertThat(fixture.applied.get()).isEqualTo(adaptive ? new AppliedRate(8, 30) : new AppliedRate(7, 100));
    }

    /**
     * 查询超时保留原有效期，超过原有效期后需要重新累计恢复窗口。
     * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
     */
    @Test
    void failedSampleLeavesTheOldExpiryAndRestartsTheWindow() throws ResultUnavailableException {
        var fixture = new Fixture();
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        AdmissionSnapshot previous = fixture.control.latestSnapshot().orElseThrow();
        when(fixture.requests.totals()).thenThrow(new QueryTimeoutException("测试中断采样"));
        fixture.control.sampleAndAdjust();
        assertThat(fixture.control.latestSnapshot()).contains(previous);

        fixture.time.set(previous.validUntil());
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isTrue();
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isTrue();
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isFalse();
        assertThat(fixture.applied.get().tokensPerSecond()).isEqualTo(30);
    }

    /**
     * 从旧样本到期前开始的依赖调用，在到期后返回时仅建立新基线。
     * @param adaptive 是否使用 AIMD
     * @param waitingAt 推进时钟的依赖调用
     * @throws ResultUnavailableException 测试中的调速存储无法提供预期结果
     */
    @ParameterizedTest
    @CsvSource({ "false,counter", "true,counter", "false,redis-read", "true,redis-read",
            "false,redis-apply", "true,redis-apply" })
    void expiryDuringDependencyCallRequiresTwoNewWindows(boolean adaptive, String waitingAt)
            throws ResultUnavailableException {
        var fixture = new Fixture(adaptive);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isFalse();

        Instant expiry = fixture.control.latestSnapshot().orElseThrow().validUntil();
        fixture.time.set(expiry.minusSeconds(1));
        Instant returnedAt = expiry.plusSeconds(1);
        switch (waitingAt) {
            case "counter" -> when(fixture.requests.totals()).thenAnswer(call -> {
                fixture.time.set(returnedAt);
                return new Totals(0, 0, 0, 0);
            });
            case "redis-read" -> when(fixture.rates.current()).thenAnswer(call -> {
                fixture.time.set(returnedAt);
                return Optional.of(fixture.applied.get());
            }).thenAnswer(call -> Optional.of(fixture.applied.get()));
            case "redis-apply" -> {
                if (adaptive) {
                    fixture.metrics.recordPurchase(PurchaseEvent.OVERLOAD_REJECTION);
                } else {
                    fixture.applied.set(new AppliedRate(7, 80));
                }
                fixture.beforeApply.set(() -> fixture.time.set(returnedAt));
            }
            default -> throw new IllegalArgumentException(waitingAt);
        }
        fixture.control.sampleAndAdjust();
        assertThat(fixture.paused()).isTrue();
        assertThat(fixture.control.latestSnapshot().orElseThrow().observedAt()).isEqualTo(expiry.minusSeconds(1));

        fixture.time.set(returnedAt.plusSeconds(1));
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isTrue();
        fixture.sample(0, 0);
        assertThat(fixture.paused()).isFalse();
        assertThat(fixture.applied.get().tokensPerSecond()).isEqualTo(adaptive ? 30 : 100);
    }

    /** 提供手动时钟、主库聚合值和可丢失一次回执的调速存储。 */
    private static final class Fixture {

        /** 下次采样的观察时刻。 */
        private final AtomicReference<Instant> time = new AtomicReference<>(Instant.parse("2026-11-28T00:00:00Z"));
        /** 本进程累计计数。 */
        private final PurchaseProcessingMetrics requests = mock(PurchaseProcessingMetrics.class);
        /** 原子读取真实在途数量的替身。 */
        private final com.bethere.reservation.PurchaseEntryIndex index = mock(
                com.bethere.reservation.PurchaseEntryIndex.class);
        /** 暴露实际拒绝来源的入口计数。 */
        private final PurchasePipelineMetrics metrics = new PurchasePipelineMetrics(
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), Clock.systemUTC());
        /** 模拟 Redis 实际生效值。 */
        private final AtomicReference<AppliedRate> applied = new AtomicReference<>(new AppliedRate(7, 100));
        /** 已发送的调速命令总数，包含重试。 */
        private final AtomicInteger adjustments = new AtomicInteger();
        /** 调速写入前只执行一次的测试同步点。 */
        private final AtomicReference<Runnable> beforeApply = new AtomicReference<>();
        /** 首次降到 50/s 时是否模拟回执未知。 */
        private boolean loseFirstDecreaseReceipt = true;
        /** 首次降速回执未知时，是否已实际应用该轮。 */
        private boolean applyBeforeLostReceipt = true;
        /** 测试里的调速存储。 */
        private final RedisRateLimitStore rates = mock(RedisRateLimitStore.class);
        /** 测试直接触发的调速任务。 */
        private final DefaultPurchaseRateControl control;

        /**
         * 初始化一组固定的窗口配置，只丢失第 8 轮首次确认。
         * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
         */
        Fixture() throws ResultUnavailableException {
            this(true);
        }

        /**
         * 装配指定调速模式。
         * @param adaptive 是否使用 AIMD
         * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
         */
        Fixture(boolean adaptive) throws ResultUnavailableException {
            this(adaptive, 2);
        }

        /**
         * 装配指定调速模式和降速窗口数。
         * @param adaptive 是否使用 AIMD
         * @param growthSamples 每次降速所需的完整增长窗口数
         * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
         */
        Fixture(boolean adaptive, int growthSamples) throws ResultUnavailableException {
            var clock = mock(Clock.class);
            when(clock.instant()).thenAnswer(call -> time.get());
            var redis = new RedisPurchaseProperties("redis://fixture", Duration.ofSeconds(1), 100, 10,
                    Duration.ofSeconds(15), Duration.ofSeconds(10), Duration.ofSeconds(3), 8, 50, 2, 8, 32, true);
            var config = new PurchaseAdmissionProperties(
                    adaptive ? PurchaseAdmissionProperties.Mode.AIMD : PurchaseAdmissionProperties.Mode.FIXED,
                    Duration.ofSeconds(1), Duration.ofSeconds(4),
                    100, 60, 20, 2, growthSamples, 10, 200, 30, 10, 0.5);
            when(rates.current()).thenAnswer(call -> Optional.of(applied.get()));
            when(rates.apply(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> {
                Runnable hook = beforeApply.getAndSet(null);
                if (hook != null) {
                    hook.run();
                }
                AppliedRate target = call.getArgument(0);
                AppliedRate before = applied.get();
                adjustments.incrementAndGet();
                if (target.round() > before.round()) {
                    if (loseFirstDecreaseReceipt && target.round() == 8 && target.tokensPerSecond() == 50) {
                        loseFirstDecreaseReceipt = false;
                        if (applyBeforeLostReceipt) {
                            applied.set(target);
                        }
                        throw new ResultUnavailableException(new IllegalStateException("第 8 轮回执丢失"));
                    }
                    applied.set(target);
                } else {
                    assertThat(target).isEqualTo(before);
                }
                return new RateUpdate(applied.get(), target.round() > before.round() ? "changed" : "retained", 2040L,
                        time.get().toEpochMilli());
            });
            control = new DefaultPurchaseRateControl(requests, clock, redis, config, new BacklogAimdRatePolicy(config),
                    rates, metrics, index);
        }

        /**
         * 提供下一份完整样本。
         * @param accepted 累计受理数
         * @param completed 累计完成数
         */
        void sample(long accepted, long completed) {
            try {
                org.mockito.Mockito.doReturn(accepted - completed).when(index).holdCount();
            } catch (com.bethere.common.ResultUnavailableException unexpected) {
                throw new AssertionError(unexpected);
            }
            org.mockito.Mockito.doReturn(new Totals(accepted, completed, 0, 0)).when(requests).totals();
            control.sampleAndAdjust();
            time.updateAndGet(now -> now.plusSeconds(1));
        }

        /**
         * 读取当前保护状态。
         * @return 新预占暂停时为真
         */
        boolean paused() {
            return control.latestSnapshot().orElseThrow().paused();
        }
    }
}
