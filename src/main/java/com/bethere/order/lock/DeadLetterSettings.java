package com.bethere.order.lock;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 单实例死信扫描及自动恢复预算。
 * @param scanDelay 轮次间隔
 * @param cooldown 首次发现或再次死信后的冷却时间
 * @param ratePerSecond 每秒最多恢复发送数
 * @param maxRounds 同号跨重启最多自动恢复轮数
 * @param batchSize 单轮最多处理的原号数
 */
@ConfigurationProperties("bethere.purchase.dead-letter")
public record DeadLetterSettings(Duration scanDelay, Duration cooldown, int ratePerSecond, int maxRounds,
        int batchSize) {
    /**
     * 检查调度和恢复预算。
     * @param scanDelay 两轮扫描间隔
     * @param cooldown 最短冷却时间
     * @param ratePerSecond 每秒发送预算
     * @param maxRounds 原号轮数
     * @param batchSize 扫描上限
     * @throws IllegalArgumentException 任一时限或预算无效
     */
    public DeadLetterSettings {
        if (!scanDelay.isPositive() || !cooldown.isPositive() || ratePerSecond < 1 || maxRounds < 1 || batchSize < 1) {
            throw new IllegalArgumentException("锁票死信检查间隔和恢复预算必须为正");
        }
    }
}
