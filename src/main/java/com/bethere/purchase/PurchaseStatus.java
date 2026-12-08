package com.bethere.purchase;

/**
 * 主库中一笔申请的状态。首行只能是待处理或关闭，只有待处理可以转入锁票成功或业务失败。
 */
public enum PurchaseStatus {
    /**
     * 主库已提交受理记录，等待锁票终态。
     */
    PENDING,

    /**
     * 扣桶、建单与申请成功在同一事务内提交。
     */
    SUCCEEDED,

    /**
     * 已受理申请因已确认的业务原因结束。
     */
    FAILED,

    /**
     * 历史受理前关闭记录，该号永久结束。
     */
    CLOSED
}
