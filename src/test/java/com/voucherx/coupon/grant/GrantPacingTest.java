package com.voucherx.coupon.grant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

/** 离线核对评测时钟、跨消费线程共享的名额及解除后的行为。 */
class GrantPacingTest {
    /**
     * 一个低速窗口仅容纳一个交付，其他线程在正常解除时一起恢复。
     * @throws Exception 等待并发任务或取得名额失败
     */
    @Test
    void sharesPermitsAndReleasesWaitersAtTheEnd() throws Exception {
        var pacing = new GrantPacing();
        try (var workers = Executors.newFixedThreadPool(3)) {
            pacing.awaitPermit();
            long start = System.currentTimeMillis() + 150;
            pacing.schedule(1, start, start + 700);
            await().pollInterval(Duration.ofMillis(5)).atMost(Duration.ofSeconds(3))
                    .until(() -> pacing.receipt().enabledMs() > 0);
            var jobs = Collections.<Callable<Void>>nCopies(3, () -> {
                pacing.awaitPermit();
                return null;
            });
            for (var done : workers.invokeAll(jobs, 4, TimeUnit.SECONDS)) {
                done.get();
            }
            var result = pacing.receipt();
            assertThat(result.releasedMs()).isGreaterThan(result.enabledMs());
            assertThat(result.permits()).isEqualTo(1);
            pacing.awaitPermit();
            assertThat(pacing.receipt()).isEqualTo(result);
        } finally {
            pacing.close();
        }
    }

    /** 拒绝已经错过的计划，相同计划可以安全重试且另一份计划无法覆盖它。 */
    @Test
    void rejectsInvalidOrConflictingPlans() {
        var pacing = new GrantPacing();
        try {
            long start = System.currentTimeMillis() + 60_000;
            assertThatThrownBy(() -> pacing.schedule(0, start, start + 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> pacing.schedule(220, 1, 2)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> pacing.schedule(220, start, start)).isInstanceOf(IllegalArgumentException.class);
            var first = pacing.schedule(220, start, start + 60_000);
            assertThat(pacing.schedule(220, start, start + 60_000)).isEqualTo(first);
            assertThatThrownBy(() -> pacing.schedule(221, start, start + 60_000))
                    .isInstanceOf(IllegalStateException.class);
        } finally {
            pacing.close();
        }
    }
}
