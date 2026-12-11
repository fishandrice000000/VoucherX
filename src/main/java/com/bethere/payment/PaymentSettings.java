package com.bethere.payment;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 平台对 Mock 支付及主动核实的预算。
 * @param channelBaseUrl 渠道 HTTP 基址
 * @param http 单次调用预算
 * @param reconcile 主动查单和关单的共享额度
 * @param mergePrepare 是否在一次事务登记付款并标记可能已发出
 * @param confirmationWaiterCapacity 本实例尚未取得同笔确认结果的订阅数上限
 */
@ConfigurationProperties("bethere.payment")
public record PaymentSettings(URI channelBaseUrl, @DefaultValue Http http, @DefaultValue Reconcile reconcile,
        @DefaultValue("true") boolean mergePrepare, @DefaultValue("512") int confirmationWaiterCapacity) {
    /** 验证部署提供的渠道地址。
     * @param channelBaseUrl 渠道根地址
     * @param http 调用预算
     * @param reconcile 查关单预算
     * @param mergePrepare 发送前事务合并开关
     * @param confirmationWaiterCapacity 本实例跟随订阅的容量
     */
    public PaymentSettings {
        if (confirmationWaiterCapacity <= 0) {
            throw new IllegalArgumentException("bethere.payment.confirmation-waiter-capacity 必须为正");
        }
        if (channelBaseUrl != null && (channelBaseUrl.getHost() == null
                || !List.of("http", "https").contains(channelBaseUrl.getScheme()))) {
            throw new IllegalArgumentException("bethere.payment.channel-base-url 必须为 HTTP 绝对地址");
        }
    }

    /**
     * HTTP 超时覆盖连接及完整响应。
     * @param connectTimeout 建连预算
     * @param callTimeout 单笔总时限
     */
    public record Http(@DefaultValue("300ms") Duration connectTimeout, @DefaultValue("1s") Duration callTimeout) {
        /** 校验整次调用预算。
         * @param connectTimeout 建立连接的时限
         * @param callTimeout 整次呼叫时限
         */
        public Http {
            if (!connectTimeout.isPositive() || !callTimeout.isPositive()
                    || connectTimeout.compareTo(callTimeout) > 0) {
                throw new IllegalArgumentException(
                        "bethere.payment.http.connect-timeout 必须为正且不超过 bethere.payment.http.call-timeout");
            }
        }
    }

    /**
     * 同一实例跨操作共享令牌、在途和复查延时。
     * @param ratePerSecond 每秒补充令牌
     * @param burstCapacity 瞬时容量
     * @param concurrency 并发上限
     * @param firstCheckDelay 首检等待
     * @param retryInterval 再次核实间隔
     */
    public record Reconcile(@DefaultValue("20") int ratePerSecond, @DefaultValue("20") int burstCapacity,
            @DefaultValue("4") int concurrency, @DefaultValue("5s") Duration firstCheckDelay,
            @DefaultValue("5s") Duration retryInterval) {
        /** 检查每项主动核实额度。
         * @param ratePerSecond 每秒速率
         * @param burstCapacity 突发容量
         * @param concurrency 在途数
         * @param firstCheckDelay 第一次核实时限
         * @param retryInterval 再次核实周期
         */
        public Reconcile {
            if (ratePerSecond <= 0 || burstCapacity <= 0 || concurrency <= 0 || !firstCheckDelay.isPositive()
                    || !retryInterval.isPositive()) {
                throw new IllegalArgumentException(
                        "bethere.payment.reconcile 的 rate-per-second、burst-capacity、concurrency、first-check-delay、retry-interval 必须为正");
            }
        }
    }
}
