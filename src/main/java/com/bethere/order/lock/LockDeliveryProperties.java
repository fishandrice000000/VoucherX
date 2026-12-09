package com.bethere.order.lock;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * RocketMQ Remoting 和有界锁票投递配置。
 * @param nameserver NameServer 地址，留空时不连接 MQ
 * @param topic 锁票主题
 * @param producerGroup 发送者组名
 * @param consumerGroup 锁票消费组名
 * @param sendTimeout 单次同步发送时限
 * @param firstThreads 首投线程数
 * @param firstQueueCapacity 首投队列容量
 * @param consumerConcurrency 共享模式的 SDK 回调线程数
 * @param maxRedeliveries Broker 投递重试上限
 * @param retryBatch 每次扫描的到期申请数
 * @param retryInterval 领取到期申请后推迟的间隔
 * @param pendingAlertAge 待处理超龄告警阈值
 */
@ConfigurationProperties("bethere.purchase.delivery")
public record LockDeliveryProperties(String nameserver, String topic, String producerGroup, String consumerGroup,
        Duration sendTimeout, int firstThreads, int firstQueueCapacity, int consumerConcurrency,
        int maxRedeliveries, int retryBatch, Duration retryInterval, Duration pendingAlertAge) {
    /**
     * 校验可用的投递及扫描配置。
     * @param nameserver Remoting 地址
     * @param topic 锁票主题
     * @param producerGroup 发送者组名
     * @param consumerGroup 锁票消费组名
     * @param sendTimeout 发送超时
     * @param firstThreads 首投线程上限
     * @param firstQueueCapacity 首投队列上限
     * @param consumerConcurrency 共享模式的回调线程数
     * @param maxRedeliveries 消费重试上限
     * @param retryBatch 扫描批量
     * @param retryInterval 推迟检查的间隔
     * @param pendingAlertAge 待处理超龄告警阈值
     * @throws IllegalArgumentException 任一必需的主题、时限或数量无效
     */
    public LockDeliveryProperties {
        if (topic.isBlank() || producerGroup.isBlank() || consumerGroup.isBlank()
                || sendTimeout.toMillis() < 1 || firstThreads < 1 || firstQueueCapacity < 1
                || consumerConcurrency < 1 || maxRedeliveries < 1 || retryBatch < 1
                || !retryInterval.isPositive() || !pendingAlertAge.isPositive()) {
            throw new IllegalArgumentException("无效的锁票投递配置");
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
