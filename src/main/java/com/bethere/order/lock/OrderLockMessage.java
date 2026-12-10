package com.bethere.order.lock;

import java.util.UUID;

/**
 * RocketMQ 首投、补发与重复投递共用的锁票消息。消息体为原号，签名属性包含首次到达、归属和占用版本。
 *
 * @param purchaseRequestId 预占时的全局申请号，补发始终沿用原号
 */
public record OrderLockMessage(UUID purchaseRequestId) {
}
