package com.bethere.admission;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** 用稳定的单调时钟验证拒绝、试探许可归还及迟到回报。 */
final class DependencyCircuitBreakerTest {
    /** 由 JUnit 创建测试实例。 */
    DependencyCircuitBreakerTest() {
    }

    /** 本地拒绝和归还均不计样本，迟到的调用不能决定当前半开轮次。 */
    @Test
    void boundsHalfOpenTrialsAndIgnoresPreviousRoundReports() {
        var clock = new AtomicLong();
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(1), Duration.ofMillis(100), 2, 50, 2,
                clock::get);
        var delayed = breaker.tryAcquire().orElseThrow();
        breaker.tryAcquire().orElseThrow().complete(true);
        breaker.tryAcquire().orElseThrow().complete(false);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(breaker.tryAcquire()).isEmpty();

        clock.addAndGet(Duration.ofMillis(100).toNanos());
        var unused = breaker.tryAcquire().orElseThrow();
        var first = breaker.tryAcquire().orElseThrow();
        assertThat(breaker.tryAcquire()).isEmpty();
        unused.close();
        unused.close();
        var second = breaker.tryAcquire().orElseThrow();
        assertThat(breaker.tryAcquire()).isEmpty();
        delayed.complete(false);
        first.complete(true);
        first.complete(true);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        second.complete(true);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    /** 实际试探失败时重新暂停，前一轮成功不能提前恢复。 */
    @Test
    void reopensOnFailedTrial() {
        var clock = new AtomicLong();
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(1), Duration.ofMillis(100), 1, 100, 2,
                clock::get);
        breaker.tryAcquire().orElseThrow().complete(false);
        clock.addAndGet(Duration.ofMillis(100).toNanos());
        var failed = breaker.tryAcquire().orElseThrow();
        var delayed = breaker.tryAcquire().orElseThrow();
        failed.complete(false);
        delayed.complete(true);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(breaker.tryAcquire()).isEmpty();
    }

    /** 实际死信读可发现待恢复原号，并把共享位置归还给真实发送试探。 */
    @Test
    void auxiliaryReadDoesNotCloseCircuitAfterSendFailure() {
        var clock = new AtomicLong();
        var breaker = new DependencyCircuitBreaker(Duration.ofSeconds(10), Duration.ofSeconds(1), 1, 100, 1,
                clock::get);
        var queued = breaker.tryAcquire().orElseThrow();
        breaker.tryAcquire().orElseThrow().complete(false);
        assertThat(queued.revoked()).isTrue();
        assertThat(breaker.rejecting()).isTrue();
        assertThat(breaker.tryAcquire(false)).isEmpty();

        clock.addAndGet(Duration.ofSeconds(1).toNanos());
        assertThat(breaker.rejecting()).isFalse();
        var read = breaker.tryAcquire(false).orElseThrow();
        assertThat(breaker.tryAcquire()).isEmpty();
        read.complete(true);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        breaker.tryAcquire().orElseThrow().complete(true);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}
