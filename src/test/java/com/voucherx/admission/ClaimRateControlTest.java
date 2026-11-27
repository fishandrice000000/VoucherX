package com.voucherx.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;

import com.voucherx.admission.RedisRateLimitStore.AppliedRate;
import com.voucherx.claim.ClaimRequestMapper;
import com.voucherx.claim.ClaimRequestMapper.Totals;
import com.voucherx.common.ResultUnavailableException;
import com.voucherx.observation.ClaimPipelineMetrics;
import com.voucherx.observation.VoucherMetrics.ClaimEvent;
import com.voucherx.reservation.RedisClaimProperties;

/** 验证采样失败、回执丢失和积压恢复的调速顺序。 */
final class ClaimRateControlTest {

    /** 由 JUnit 创建测试实例。 */
    ClaimRateControlTest() {
    }

    /**
     * 两个高速增长窗口乘性降速，丢回执后重试同轮，积压超过上限后从保守值重开。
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
        fixture.metrics.recordClaim(ClaimEvent.NO_QUOTA);
        fixture.sample(100, 90);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(9, 30));
        fixture.metrics.recordClaim(ClaimEvent.OVERLOAD_REJECTION);
        fixture.sample(100, 90);
        assertThat(fixture.applied.get()).isEqualTo(new AppliedRate(10, 40));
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
        when(fixture.requests.readTotals()).thenThrow(new QueryTimeoutException("测试中断采样"));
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

    /** 提供手动时钟、主库聚合值和可丢失一次回执的调速存储。 */
    private static final class Fixture {

        /** 下次采样的观察时刻。 */
        private final AtomicReference<Instant> time = new AtomicReference<>(Instant.parse("2026-11-28T00:00:00Z"));
        /** 主库累计计数查询。 */
        private final ClaimRequestMapper requests = mock(ClaimRequestMapper.class);
        /** 暴露实际拒绝来源的入口计数。 */
        private final ClaimPipelineMetrics metrics = new ClaimPipelineMetrics(
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), Clock.systemUTC());
        /** 模拟 Redis 实际生效值。 */
        private final AtomicReference<AppliedRate> applied = new AtomicReference<>(new AppliedRate(7, 100));
        /** 已发送的调速命令总数，包含重试。 */
        private final AtomicInteger adjustments = new AtomicInteger();
        /** 测试直接触发的调速任务。 */
        private final DefaultClaimRateControl control;

        /**
         * 初始化一组固定的窗口配置，只丢失第 8 轮首次确认。
         * @throws ResultUnavailableException 模拟依赖没有按预定顺序给出回答
         */
        Fixture() throws ResultUnavailableException {
            var clock = mock(Clock.class);
            when(clock.instant()).thenAnswer(call -> time.get());
            var redis = new RedisClaimProperties("redis://fixture", Duration.ofSeconds(1), 100, 10,
                    Duration.ofSeconds(15), Duration.ofSeconds(10), Duration.ofSeconds(3), 8, 50, 2);
            var config = new ClaimAdmissionProperties(true, Duration.ofSeconds(1), Duration.ofSeconds(4),
                    100, 60, 20, 2, 2, 10, 200, 30, 10, 0.5);
            var rates = mock(RedisRateLimitStore.class);
            when(rates.current()).thenAnswer(call -> Optional.of(applied.get()));
            when(rates.apply(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> {
                AppliedRate target = call.getArgument(0);
                AppliedRate before = applied.get();
                adjustments.incrementAndGet();
                if (target.round() > before.round()) {
                    applied.set(target);
                    if (target.round() == 8 && target.tokensPerSecond() == 50) {
                        throw new ResultUnavailableException(new IllegalStateException("第 8 轮回执丢失"));
                    }
                } else {
                    assertThat(target).isEqualTo(before);
                }
                return applied.get();
            });
            control = new DefaultClaimRateControl(requests, clock, redis, config, new BacklogAimdRatePolicy(config),
                    rates, metrics);
        }

        /**
         * 提供下一份完整样本。
         * @param accepted 累计受理数
         * @param completed 累计完成数
         */
        void sample(long accepted, long completed) {
            org.mockito.Mockito.doReturn(new Totals(accepted, completed)).when(requests).readTotals();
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
