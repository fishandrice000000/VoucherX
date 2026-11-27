package com.voucherx.claim;

/**
 * 已提交失败申请的业务原因。发券时依次复核用券截止、限领和全活动库存。
 */
public enum ClaimFailureReason {
    /**
     * 发券复核时已到使用截止时刻。
     */
    USE_WINDOW_ENDED,

    /**
     * 该用户在本活动已经领过一张券，包括后来已核销的券。
     */
    ALREADY_CLAIMED,

    /**
     * 在主库一个新的一致性快照中确认整场活动所有桶均无余额。
     */
    SOLD_OUT
}
