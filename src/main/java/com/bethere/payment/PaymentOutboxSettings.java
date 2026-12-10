package com.bethere.payment;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 首投和恢复共同使用的有界发送与写回预算。
 * @param sendThreads 并行发送数
 * @param sendQueueCapacity 待发送队列容量
 * @param ackQueueCapacity 已获 Broker 确认等待写回的容量
 * @param ackBatchSize 单次状态写回的最大记录数
 * @param ackMaxWait 最早确认达到该时长时立即写回
 * @param firstCheckDelay 创建事件后最早重新扫描时刻
 * @param scanDelay 扫描间隔
 * @param batchSize 每轮最多检查事件数
 * @param retryInterval 认领事件后再次允许认领的间隔
 */
@ConfigurationProperties("bethere.payment.outbox")
public record PaymentOutboxSettings(@DefaultValue("8") int sendThreads,
        @DefaultValue("256") int sendQueueCapacity, @DefaultValue("4096") int ackQueueCapacity,
        @DefaultValue("32") int ackBatchSize, @DefaultValue("100ms") Duration ackMaxWait,
        @DefaultValue("5s") Duration firstCheckDelay, @DefaultValue("500ms") Duration scanDelay,
        @DefaultValue("64") int batchSize, @DefaultValue("10s") Duration retryInterval) {
    /**
     * 检查各项预算并拒绝无法执行的批量设置。
     * @param sendThreads 并行发送数
     * @param sendQueueCapacity 发送队列容量
     * @param ackQueueCapacity 确认队列容量
     * @param ackBatchSize 写回最大批量
     * @param ackMaxWait 最早确认写回等待
     * @param firstCheckDelay 首次扫描资格时限
     * @param scanDelay 扫描等待
     * @param batchSize 扫描批量
     * @param retryInterval 再次认领间隔
     */
    public PaymentOutboxSettings {
        if (sendThreads < 1 || sendQueueCapacity < 1 || ackBatchSize < 1 || ackBatchSize > ackQueueCapacity
                || batchSize < 1 || !ackMaxWait.isPositive() || !firstCheckDelay.isPositive()
                || !scanDelay.isPositive() || !retryInterval.isPositive()) {
            throw new IllegalArgumentException("bethere.payment.outbox 的并发、批量、容量和时间预算无效");
        }
    }
}
