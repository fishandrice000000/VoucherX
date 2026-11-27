package com.voucherx.coupon.grant;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * RocketMQ Remoting 和有界发券投递配置。
 * @param nameserver NameServer 地址，留空时不连接 MQ
 * @param topic 发券主题
 * @param producerGroup 发送者组名
 * @param consumerGroup 发券消费组名
 * @param sendTimeout 单次同步发送时限
 * @param firstThreads 首投线程数
 * @param firstQueueCapacity 首投队列容量
 * @param consumerConcurrency 借普通池连接前的发券许可上限
 * @param maxRedeliveries Broker 投递重试上限
 * @param retryBatch 每次扫描的到期申请数
 * @param retryInterval 领取到期申请后推迟的间隔
 * @param pendingAlertAge 待处理超龄告警阈值
 * @param breakerWindow 发送熔断采样窗口
 * @param breakerCooldown 发送熔断冷却时间
 * @param breakerMinimum 判断故障比例的最少调用样本
 * @param breakerFailurePercent 触发暂停的失败比例
 * @param breakerProbes 半开试探数
 */
@ConfigurationProperties("voucherx.claim.delivery")
public record GrantDeliveryProperties(String nameserver, String topic, String producerGroup, String consumerGroup,
        Duration sendTimeout, int firstThreads, int firstQueueCapacity, int consumerConcurrency,
        int maxRedeliveries, int retryBatch, Duration retryInterval, Duration pendingAlertAge,
        Duration breakerWindow, Duration breakerCooldown, int breakerMinimum, int breakerFailurePercent,
        int breakerProbes) {
    /**
     * 校验可用的投递及扫描配置。
     * @param nameserver Remoting 地址
     * @param topic 发券主题
     * @param producerGroup 发送者组名
     * @param consumerGroup 发券消费组名
     * @param sendTimeout 发送超时
     * @param firstThreads 首投线程上限
     * @param firstQueueCapacity 首投队列上限
     * @param consumerConcurrency 发券并发许可
     * @param maxRedeliveries 消费重试上限
     * @param retryBatch 扫描批量
     * @param retryInterval 推迟检查的间隔
     * @param pendingAlertAge 待处理超龄告警阈值
     * @param breakerWindow 熔断采样时间
     * @param breakerCooldown 熔断等待
     * @param breakerMinimum 熔断样本下限
     * @param breakerFailurePercent 熔断故障百分比
     * @param breakerProbes 试探数量
     * @throws IllegalArgumentException 任一必需的主题、时限或数量无效
     */
    public GrantDeliveryProperties {
        if (topic.isBlank() || producerGroup.isBlank() || consumerGroup.isBlank()
                || sendTimeout.toMillis() < 1 || firstThreads < 1 || firstQueueCapacity < 1
                || consumerConcurrency < 1 || maxRedeliveries < 1 || retryBatch < 1
                || !retryInterval.isPositive() || !pendingAlertAge.isPositive()) {
            throw new IllegalArgumentException("无效的发券投递配置");
        }
    }

    /**
     * 判断应用是否配置了可尝试连接的 Broker 路由。
     * @return 已配置 Remoting 地址时为真
     */
    public boolean enabled() {
        return nameserver != null && !nameserver.isBlank();
    }
}
