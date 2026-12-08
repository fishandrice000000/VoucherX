package com.bethere.purchase;

import java.time.Instant;
import java.util.UUID;

/**
 * 一次购票提交或原号补受理的业务输入。首次预占使用本次服务端到达时间，复用已有名额时登记它保存的原始时间。
 *
 * @param userId 认证上下文取得的用户编号
 * @param sessionId 用户申领的场次编号
 * @param requestId 客户端在首次提交前保存的随机 UUIDv4，重试沿用
 * @param arrivedAt 服务端记录的到达时间；登记已有名额时为其首次预占所用的时间
 * @param verifyExistingReservation 普通提交为假，核实原占用为真。核实未命中时须由另一次普通提交重新争取名额
 * @param membership 本次服务端入口读取的原号过滤器结果
 */
public record SubmitPurchaseCommand(long userId, long sessionId, UUID requestId, Instant arrivedAt,
        boolean verifyExistingReservation, Membership membership) {
    /** 区分业务输入和已经由本次入口实际探测过过滤器的请求。 */
    public enum Membership {
        /** 尚未经过入口查回，或来自内部的原占用登记。 */
        UNCHECKED,
        /** 完整位图明确排除了该原号。 */
        ABSENT,
        /** 至少一次预占可能使用过该原号。 */
        MAYBE
    }

    /**
     * 以普通查回语义构建入口或恢复请求。
     * @param userId 已认证的用户
     * @param sessionId 目标场次
     * @param requestId 原申请号
     * @param arrivedAt 首次或本次到达时刻
     * @param verifyExistingReservation 是否只核实现有占用
     */
    public SubmitPurchaseCommand(long userId, long sessionId, UUID requestId, Instant arrivedAt,
            boolean verifyExistingReservation) {
        this(userId, sessionId, requestId, arrivedAt, verifyExistingReservation, Membership.UNCHECKED);
    }

    /**
     * 携带本次实际读到的布隆结果；阴性要求创建前原子复核原号。
     * @param negative 服务端是否刚取得可信阴性
     * @return 带相同身份与到达时刻的命令
     */
    public SubmitPurchaseCommand withNegativeLookup(boolean negative) {
        return new SubmitPurchaseCommand(userId, sessionId, requestId, arrivedAt, verifyExistingReservation,
                negative ? Membership.ABSENT : Membership.MAYBE);
    }

    /**
     * 保留本次请求的身份，将登记凭据绑定到 Redis 中已经取得的原占用。
     * @param originalArrival 首次占用名额时记录的到达时间
     * @return 保留本次身份和提交意图的登记命令
     */
    public SubmitPurchaseCommand atOriginalArrival(Instant originalArrival) {
        return new SubmitPurchaseCommand(userId, sessionId, requestId, originalArrival, verifyExistingReservation);
    }
}
