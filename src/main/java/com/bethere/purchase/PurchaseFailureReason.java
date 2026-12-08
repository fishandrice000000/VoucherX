package com.bethere.purchase;

/**
 * 已提交失败申请的业务原因。锁票时依次复核入场截止、限领和全场次库存。
 */
public enum PurchaseFailureReason {
    /**
     * 锁票复核时已到使用截止时刻。
     */
    PAYMENT_WINDOW_TOO_SHORT,

    /**
     * 该用户在本场次已经取得订单，出票和入场后继续占用资格。
     */
    ALREADY_ORDERED,

    /**
     * 在主库一个新的一致性快照中确认整场场次所有桶均无余额。
     */
    SOLD_OUT
}
