package com.bethere.reservation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** 核实毫秒级连续取值、固定 TTL 及无效配置。 */
class PendingCacheSettingsTest {
    /** 默认抖动使用毫秒粒度，可配置为完全固定。 */
    @Test
    void samplesMillisecondJitterWithinInclusiveBounds() {
        var settings = new PendingCacheSettings(Duration.ofSeconds(5), Duration.ofSeconds(2));
        var ttl = java.util.stream.LongStream.generate(settings::ttlMillis).limit(128).boxed().toList();
        assertThat(ttl).allMatch(value -> value >= 5000 && value <= 7000)
                .anyMatch(value -> value % 1000 != 0);
        assertThat(new PendingCacheSettings(Duration.ofMillis(43), Duration.ZERO).ttlMillis()).isEqualTo(43);
    }

    /** 不允许生成 Redis 不能按整毫秒执行的区间。 */
    @Test
    void rejectsInvalidRanges() {
        assertThatIllegalArgumentException().isThrownBy(() -> new PendingCacheSettings(Duration.ZERO, Duration.ZERO));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new PendingCacheSettings(Duration.ofMillis(1), Duration.ofMillis(-1)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new PendingCacheSettings(Duration.ofMillis(1), Duration.ofNanos(42)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new PendingCacheSettings(Duration.ofMillis(Long.MAX_VALUE), Duration.ofMillis(1)));
    }
}
