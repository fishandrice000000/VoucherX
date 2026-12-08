package com.bethere.order.lock;

import java.util.UUID;

/**
 * RocketMQ 首投、补发与重复投递共用的锁票消息。业务载荷仅有申请号，消费者到主库取归属和状态。后续追踪上下文使用消息头。
 *
 * @param purchaseRequestId 主库已受理的全局申请号，补发始终沿用原号
 */
public record OrderLockMessage(UUID purchaseRequestId) {
}
