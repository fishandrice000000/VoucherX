package com.voucherx.redemption;

import java.time.Instant;

/**
 * 收银台确认本笔抵扣的凭据。只有已提交的成功记录才产生回执，同号同券重放返回原核销时间。
 *
 * @param requestNo 本商家的原核销请求号
 * @param couponId 被该请求核销的券号
 * @param redeemedAt 成功记录中保存的原到达时刻
 */
public record RedemptionReceipt(String requestNo, long couponId, Instant redeemedAt) {
}
