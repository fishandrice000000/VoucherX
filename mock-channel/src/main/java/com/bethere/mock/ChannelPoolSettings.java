package com.bethere.mock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** 在渠道池启动时拒绝连接配置的非法组合并记录两项实际预算。 */
@Component
class ChannelPoolSettings {
    /** 渠道实例的预算日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(ChannelPoolSettings.class);

    /** 验证渠道专属连接池的最小空闲和最大连接数。
     * @param min 最少空闲连接数
     * @param max 最大连接数
     */
    ChannelPoolSettings(@Value("${spring.datasource.hikari.minimum-idle:2}") int min,
            @Value("${spring.datasource.hikari.maximum-pool-size:64}") int max) {
        if (min < 0 || max <= 0 || min > max) {
            throw new IllegalArgumentException(
                    "spring.datasource.hikari.minimum-idle 必须非负且不大于正的 spring.datasource.hikari.maximum-pool-size");
        }
        LOG.info("channel pool minimumIdle={} maximumPoolSize={}", min, max);
    }
}
