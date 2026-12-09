package com.bethere.reservation;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 原号 GET 待锁票结果的过期配置，按整毫秒计算。
 * @param baseTtl 最短有效时长
 * @param maxJitter 随机增加的最大时长，包含上界
 */
@ConfigurationProperties("bethere.lookup.pending-cache")
public record PendingCacheSettings(Duration baseTtl, Duration maxJitter) {
    /**
     * 校验基础时长、抖动范围及毫秒数之和。
     * @param baseTtl 至少一毫秒的基础时长
     * @param maxJitter 非负的最大附加时长
     * @throws IllegalArgumentException 参数缺失、精度不足一毫秒或取值越界
     */
    public PendingCacheSettings {
        if (baseTtl == null || maxJitter == null || !baseTtl.isPositive() || maxJitter.isNegative()
                || baseTtl.getNano() % 1_000_000 != 0 || maxJitter.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException("待锁票缓存需要正的基础 TTL 和非负抖动，精度均为整毫秒");
        }
        try {
            baseTtl.plus(maxJitter).toMillis();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("待锁票缓存 TTL 超出毫秒范围", overflow);
        }
    }

    /**
     * 为本次缓存从含两个端点的毫秒区间独立均匀取样。
     * @return 从首次查库开始计算的有效毫秒数
     */
    long ttlMillis() {
        return baseTtl.toMillis() + ThreadLocalRandom.current().nextLong(maxJitter.toMillis() + 1);
    }
}
