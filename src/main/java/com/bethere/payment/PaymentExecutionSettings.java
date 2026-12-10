package com.bethere.payment;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 单个平台实例的付款执行和 HTTP 等待预算。渠道调用时限、主动查单和 MySQL 连接池独立配置。
 * @param enabled 是否异步执行用户付款
 * @param concurrency 同时执行的最大任务数
 * @param queueCapacity 尚未开始执行的排队上限，零表示直接交接
 * @param queueTimeout 从提交到开始执行的最长等待
 * @param responseTimeout 包含排队在内的 HTTP 等待时限
 * @param shutdownTimeout 停机等待已执行任务结束的时限
 */
@ConfigurationProperties("bethere.payment.executor")
public record PaymentExecutionSettings(@DefaultValue("true") boolean enabled, @DefaultValue("128") int concurrency,
        @DefaultValue("64") int queueCapacity, @DefaultValue("250ms") Duration queueTimeout,
        @DefaultValue("3500ms") Duration responseTimeout, @DefaultValue("10s") Duration shutdownTimeout) {
    /**
     * 启动时排除无界等待、非法容量和不能留出执行时间的配置。
     * @param enabled 付款异步开关
     * @param concurrency 并发上限
     * @param queueCapacity 等待上限
     * @param queueTimeout 排队时限
     * @param responseTimeout HTTP 等待时限
     * @param shutdownTimeout 停机等待时限
     * @throws IllegalArgumentException 并发非正、队列容量为负、时限不足一毫秒或响应预算不大于排队预算
     */
    public PaymentExecutionSettings {
        if (concurrency < 1 || queueCapacity < 0 || queueTimeout.toMillis() < 1 || shutdownTimeout.toMillis() < 1
                || responseTimeout.toMillis() <= queueTimeout.toMillis()) {
            throw new IllegalArgumentException("bethere.payment.executor 并发须为正，队列容量不能为负，时限至少 1ms 且响应时限须大于排队时限");
        }
    }
}
