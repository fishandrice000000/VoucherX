package com.bethere.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import com.bethere.reservation.PurchaseReservation;

/**
 * 由锁票事务写入的原订单。付款与出票沿用成交时固化的金额、来源桶和付款截止。
 * @param id 原订单号
 * @param purchaseRequestId 建成此订单的购票申请号
 * @param userId 购票账号
 * @param sessionId 票务场次
 * @param sourceBucketNo 实际扣减的库存桶号
 * @param priceCents 锁票时的单张价格，单位分
 * @param lockedAt 主库记录的锁票时刻
 * @param paymentWindowSeconds 锁票时适用的付款时长，单位秒
 * @param paymentDeadline 截止时刻，此时起不得收取新款
 * @param status 平台已提交的订单进度
 * @param ticketId 出票后持久保存的电子票号
 */
public record TicketOrder(long id, UUID purchaseRequestId, long userId, long sessionId, int sourceBucketNo,
        long priceCents, Instant lockedAt, BigDecimal paymentWindowSeconds, Instant paymentDeadline, String status,
        Long ticketId) {

    /**
     * 对照申请号、场次和账号核实订单归属。
     * @param source 已受理的原预占
     * @return 三项归属均一致时为真
     */
    public boolean matchesSource(PurchaseReservation source) {
        return purchaseRequestId.equals(source.requestId()) && sessionId == source.sessionId()
                && userId == source.userId();
    }
}
