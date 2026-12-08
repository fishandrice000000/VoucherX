package com.bethere.purchase;

import com.bethere.reservation.PurchaseReservation;
import java.time.Instant;

/**
 * 申请号在主库的唯一事实。受理与受理前关闭争用同一唯一键。已受理行保留原预占版本与入口到达时间，供重放与恢复使用。
 *
 * @param reservation 这笔申请号绑定的场次、用户与原版本，关闭时取自原占用
 * @param arrivedAt 首次成功预占时使用的服务端到达时刻，历史关闭行中为空
 * @param acceptedAt 首次写入待处理行时的 MySQL 时刻，此后保留，受理前关闭时为空
 * @param status 申请当前已提交的状态
 * @param nextRetryAt 待处理行按 MySQL 时钟安排的下次补发检查时刻，终态为空
 * @param completedAt 锁票终态提交或受理前关闭的记录时刻，待处理时为空
 * @param failureReason 仅业务失败时携带终结原因
 */
public record PurchaseRequest(PurchaseReservation reservation, Instant arrivedAt, Instant acceptedAt,
        PurchaseStatus status,
        Instant nextRetryAt, Instant completedAt, PurchaseFailureReason failureReason) {
}
