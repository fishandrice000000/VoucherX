package com.bethere.purchase;

import com.bethere.reservation.PurchaseReservation;

/**
 * 普通提交与原号核实共用的入口。用完整原号过滤器决定是否查主库，按本次意图调用预占或只读核实，由 Broker 同步刷盘确认受理。
 */
public interface PurchaseSubmissionService {

    /**
     * 重放已有记录时直接返回原结果。核实原占用时只允许凭匹配的原版本继续投递。预占回复或受理提交未知时保留原号，向用户返回待确认。
     *
     * @param command 本次主体、场次、原号、入口到达时间及核实意图
     * @return 可查询的原记录、本人另一在途号，或本次明确拒绝和待确认原因
     */
    PurchaseSubmissionResult submit(SubmitPurchaseCommand command);

    /**
     * 已确认的原号直接复用承诺，未确认的原占用同步补投。
     * @param command 归属与首次到达时刻
     * @param reservation 同一 Lua 调用核实的原占用
     * @param redisServerId 被核实的 Redis 实例
     * @return 受理确认或结果待核实
     */
    PurchaseSubmissionResult register(SubmitPurchaseCommand command, PurchaseReservation reservation,
            String redisServerId);
}
