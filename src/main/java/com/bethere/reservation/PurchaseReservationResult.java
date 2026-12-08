package com.bethere.reservation;

import java.time.Instant;
import java.util.UUID;

/**
 * 可能创建预占的一次调用结果。明确业务答复、未发出命令和命令回复未知有不同的恢复及计量方式。
 */
public sealed interface PurchaseReservationResult {

    /**
     * 已结清锁票的本人原申请，由主库读取当前订单进度。
     * @param requestId 该账号在本场的建单原号
     */
    record ExistingOrder(UUID requestId) implements PurchaseReservationResult {
    }

    /**
     * 本号可以凭这一份预占进入受理登记。
     *
     * @param reservation Redis 原子操作返回的真实归属及版本
     * @param arrivedAt 首次成功预占时使用的服务端到达时间
     * @param newlyReserved 本次新占时为真，沿用同号占用时为假
     */
    public record Held(PurchaseReservation reservation, Instant arrivedAt, boolean newlyReserved)
            implements PurchaseReservationResult {
    }

    /**
     * 同一用户在本场次已用另一申请号占用名额。
     *
     * @param existingRequestId 归属于该用户的在途申请号
     */
    public record OtherRequestInProgress(UUID existingRequestId) implements PurchaseReservationResult {
    }

    /**
     * 本次没有得到可交给受理服务的占用。
     */
    public enum Problem implements PurchaseReservationResult {
        /**
         * 本地未获许可，本次发出的 Redis 预占命令数为零。
         */
        BREAKER_OPEN,

        /** 先前的阴性在预占前已变化，需要重新核实原号。 */
        RECHECK,

        /**
         * 尝试连接失败，确认命令尚未发出，计入熔断故障样本。
         */
        CONNECTION_FAILED,

        /**
         * 命令已发出而回复未知，停止登记并凭原号核实。
         */
        OUTCOME_UNKNOWN,

        /**
         * 积压保护、样本过期或全局令牌不足，Redis 明确答复，单计过载拒绝。
         */
        OVERLOADED,

        /**
         * 当前版本无可抢名额，用户可在领取期内再试。
         */
        NO_QUOTA_AVAILABLE,

        /**
         * 原子操作命中本用户的已领标记。
         */
        ALREADY_ORDERED,

        /**
         * 本次到达时刻在售票窗口之外。
         */
        OUTSIDE_PURCHASE_WINDOW,

        /**
         * 版本元数据缺失、已暂停或尚未启用，必要时查主库核实场次。
         */
        VERSION_NOT_READY,

        /** 全局活跃申请号已经由另一用户或场次持有。 */
        REQUEST_CONFLICT
    }
}
