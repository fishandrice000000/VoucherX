package com.bethere.purchase;

import com.bethere.reservation.PurchaseReservation;
import java.time.Instant;

/**
 * 从订单表投影的原号裁决。成功后关单、付款与出票均保留同一份锁票事实。
 * @param reservation 原号、场次、账号和预占版本
 * @param arrivedAt 原始到达时间，历史受理前关闭记录为空
 * @param status 成功、失败或历史受理前关闭
 * @param completedAt 锁票裁决时间
 * @param failureReason 确定性业务失败的原因
 */
public record PurchaseRequest(PurchaseReservation reservation, Instant arrivedAt, PurchaseStatus status,
        Instant completedAt, PurchaseFailureReason failureReason) {
}
