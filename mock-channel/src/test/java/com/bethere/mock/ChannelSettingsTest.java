package com.bethere.mock;

import static org.assertj.core.api.Assertions.*;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 渠道回调重试和故障原号边界的基础用例。 */
class ChannelSettingsTest {
    /** 次数、等待序列和建连预算在启动时校验。 */
    @Test
    void callbackScheduleHasOneDelayForEachRetry() {
        var s = new ChannelSettings.Callback(Duration.ofMillis(300), Duration.ofSeconds(1), 4,
                List.of(Duration.ofSeconds(1), Duration.ofSeconds(3), Duration.ofSeconds(10)));
        assertThat(s.maxAttempts()).isEqualTo(4);
        assertThat(
                new ChannelSettings.Callback(Duration.ofMillis(50), Duration.ofMillis(100), 1, List.of()).retryDelays())
                .isEmpty();
        assertThatThrownBy(
                () -> new ChannelSettings.Callback(Duration.ofMillis(300), Duration.ofSeconds(1), 3, List.of()))
                .hasMessageContaining("retry-delays");
        assertThatThrownBy(
                () -> new ChannelSettings.Callback(Duration.ofSeconds(2), Duration.ofSeconds(1), 1, List.of()))
                .hasMessageContaining("connect-timeout");
    }

    /** 注入范围和类别均须命中，默认关闭的设置不改变渠道结果。 */
    @Test
    void injectsFaultOnlyForSelectedOriginalIds() {
        var off = new ChannelSettings.FaultInjection(false, null, null);
        assertThat(off.hits("DECLINE", "A1")).isFalse();
        var on = new ChannelSettings.FaultInjection(true, "DECLINE", List.of("A1"));
        assertThat(on.hits("DECLINE", "A1")).isTrue();
        assertThat(on.hits("DECLINE", "A2")).isFalse();
        assertThat(on.hits("LOSE_REPLY", "A1")).isFalse();
    }
}
