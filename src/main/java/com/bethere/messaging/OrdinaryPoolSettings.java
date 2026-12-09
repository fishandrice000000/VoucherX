package com.bethere.messaging;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 普通业务在平台主库使用的物理连接池，购票池沿用 Spring 数据源参数。
 * @param split 隔离订阅模式下是否为付款与回调分别建池
 * @param payment 用户付款和支付恢复的连接预算
 * @param callback 渠道通知持久收悉的连接预算
 */
@ConfigurationProperties("bethere.database.ordinary")
public record OrdinaryPoolSettings(boolean split, Budget payment, Budget callback) {
    /**
     * 单个前台业务池的连接预算。
     * @param minimumIdle Hikari 尝试维持的空闲数
     * @param maximumPoolSize 空闲和已借连接合计上限
     */
    public record Budget(int minimumIdle, int maximumPoolSize) {
        /**
         * 校验最小空闲和最大连接数的关系。
         * @param minimumIdle 空闲目标
         * @param maximumPoolSize 连接上限
         * @throws IllegalArgumentException 上限非正，空闲数为负或超过上限
         */
        public Budget {
            if (maximumPoolSize < 1 || minimumIdle < 0 || minimumIdle > maximumPoolSize) {
                throw new IllegalArgumentException("业务池上限须为正，最小空闲须在零与上限之间");
            }
        }
    }
}
