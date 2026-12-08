package com.bethere.purchase;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 主库受理与锁票的初始补发和等待预算。实际默认值由应用配置提供。
 *
 * @param firstCheckDelay 首次登记到补发扫描可见的间隔
 * @param maxBucketAttempts 一次锁票调用允许的扣桶尝试次数，为一时先按主库候选选择该次尝试
 * @param lockWaitSeconds 普通连接池每条会话等待 InnoDB 行锁的秒数上限
 */
@ConfigurationProperties("bethere.purchase")
public record PurchaseProcessingProperties(Duration firstCheckDelay, int maxBucketAttempts, int lockWaitSeconds) {

    /**
     * 校验经过绑定的等待与尝试预算。
     *
     * @param firstCheckDelay 首次补发等待间隔
     * @param maxBucketAttempts 每次调用可尝试的桶数上限
     * @param lockWaitSeconds 普通池 InnoDB 行锁等待秒数
     * @throws IllegalArgumentException 任一预算为空或非正数，或锁等待秒数超出 MySQL 的字段范围
     */
    public PurchaseProcessingProperties {
        if (firstCheckDelay == null || !firstCheckDelay.isPositive()) {
            throw new IllegalArgumentException("首次补发间隔须为正数");
        }
        if (maxBucketAttempts < 1) {
            throw new IllegalArgumentException("锁票尝试预算须为正数");
        }
        if (lockWaitSeconds < 1 || lockWaitSeconds > 1_073_741_824) {
            throw new IllegalArgumentException("普通池行锁等待秒数超出 MySQL 支持范围");
        }
    }
}
