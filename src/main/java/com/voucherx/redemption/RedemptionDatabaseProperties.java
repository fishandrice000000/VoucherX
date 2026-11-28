package com.voucherx.redemption;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 核销专用连接池的资源与等待上限。普通池继续使用现有数据源配置。
 *
 * @param maximumPoolSize 核销专用池最大连接数
 * @param minimumIdle 核销专用池维持的最少空闲连接数，可为零
 * @param connectionTimeout 从专用池借连接的最长等待时间
 * @param lockWaitSeconds 主库每次等待核销记录相关行锁的秒数
 * @param databaseTimeoutSeconds 核销 SQL 及专用连接 JDBC 网络调用的等待上限
 */
@ConfigurationProperties("voucherx.redemption.database")
public record RedemptionDatabaseProperties(int maximumPoolSize, int minimumIdle, Duration connectionTimeout,
        int lockWaitSeconds,
        int databaseTimeoutSeconds) {

    /**
     * 校验连接预算和等待上限，优先让 MySQL 报告行锁等待超时。
     *
     * @param maximumPoolSize 核销专用池最大连接数
     * @param minimumIdle 核销专用池目标空闲连接数
     * @param connectionTimeout 从专用池借连接的最长等待时间
     * @param lockWaitSeconds 主库行锁等待上限，单位为秒
     * @param databaseTimeoutSeconds SQL 及网络调用等待上限，单位为秒
     * @throws IllegalArgumentException 最大连接数非正、空闲连接数超出池预算、借连接超时小于 Hikari 下限或数据库等待上限不合法
     */
    public RedemptionDatabaseProperties {
        if (maximumPoolSize < 1 || minimumIdle < 0 || minimumIdle > maximumPoolSize
                || connectionTimeout.compareTo(Duration.ofMillis(250)) < 0
                || lockWaitSeconds < 1 || databaseTimeoutSeconds <= lockWaitSeconds
                || databaseTimeoutSeconds > Integer.MAX_VALUE / 1000) {
            throw new IllegalArgumentException("无效的核销连接池或数据库等待配置");
        }
    }
}
