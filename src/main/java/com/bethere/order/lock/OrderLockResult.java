package com.bethere.order.lock;

import com.bethere.purchase.PurchaseFailureReason;
import com.bethere.reservation.PurchaseReservation;

/**
 * 一次锁票尝试返回给消费者的结果。只有已提交或查回的终态可以结清预占、确认消费。
 */
public sealed interface OrderLockResult {

    /**
     * 已确认主库终态，可交给原版本预占结清服务。
     */
    public sealed interface Terminal extends OrderLockResult {

        /**
         * 取得已确认申请行记录的原预占归属。
         *
         * @return 申请在受理时使用的场次、版本、用户和申请号
         */
        PurchaseReservation reservation();

        /**
         * 区分本次提交终态与重复消费查回终态，供锁票量及完成量计数。
         *
         * @return 本次首次提交锁票终态时为真
         */
        boolean firstCompletion();
    }

    /**
     * 扣桶、建单与申请成功均已在同一事务中提交。
     *
     * @param reservation 该成功申请绑定的原占用
     * @param orderId 按来源申请号确定的唯一原单
     * @param firstCompletion 本次新建单时为真，重复消息查回原单时为假
     */
    public record Locked(PurchaseReservation reservation, long orderId, boolean firstCompletion) implements Terminal {
    }

    /**
     * 待处理申请以业务原因进入失败终态。
     *
     * @param reservation 该失败申请绑定的原占用
     * @param reason 决定返还名额、补已领标记或触发场次核查的原因
     * @param firstCompletion 本次首次写失败时为真，查回原失败时为假
     */
    public record Failed(PurchaseReservation reservation, PurchaseFailureReason reason, boolean firstCompletion)
            implements Terminal {
    }

    /**
     * 消费者保留原号交给 MQ 重投，达到约定上限后按死信处理。
     */
    public enum Retry implements OrderLockResult {
        /**
         * 锁等待超时或尝试预算用尽，整笔锁票尝试已回滚。
         */
        CONTENTION,

        /**
         * 当前无法取得可信主库事实。
         */
        PRIMARY_UNAVAILABLE,

        /**
         * 锁票事务可能已提交，须在新事务查回。
         */
        COMMIT_UNKNOWN,

        /**
         * 消息引用无申请或受理前已关闭的号，记录异常并受限重试。
         */
        INVALID_REQUEST
    }
}
