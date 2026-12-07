package com.voucherx.claim;

import java.time.Instant;
import java.util.UUID;

/**
 * 一次抢券 HTTP 调用的业务输入。同一逻辑申领可多次调用，每次使用这次调用自己的入口到达时间。
 *
 * @param userId 认证上下文取得的用户编号
 * @param activityId 用户申领的活动编号
 * @param requestId 客户端在首次提交前保存的随机 UUIDv4，重试沿用
 * @param arrivedAt 请求进入服务时记录的时间，用于复核领取窗口
 * @param verifyExistingReservation 普通提交为假，核实原占用为真。两种调用都先查主库，核实未命中时须由另一次普通提交重新争取名额
 */
public record SubmitClaimCommand(long userId, long activityId, UUID requestId, Instant arrivedAt,
        boolean verifyExistingReservation) {
    /**
     * 保留本次请求的身份，将登记凭据绑定到 Redis 中已经取得的原占用。
     * @param originalArrival 首次占用名额时记录的到达时间
     * @return 保留本次身份和提交意图的登记命令
     */
    public SubmitClaimCommand atOriginalArrival(Instant originalArrival) {
        return new SubmitClaimCommand(userId, activityId, requestId, originalArrival, verifyExistingReservation);
    }
}
