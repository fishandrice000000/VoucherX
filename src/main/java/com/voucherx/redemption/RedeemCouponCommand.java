package com.voucherx.redemption;

import java.time.Instant;

/**
 * 一次收银台核销提交。网络重提沿用原商家、券与核销号，同时记录新调用自己的到达时间。
 *
 * @param merchantId 来自认证上下文的商家编号
 * @param couponId 本次消费使用的券号
 * @param requestNo 商家生成的非空白核销号，区分大小写
 * @param arrivedAt 本次请求到达服务的时刻，用于校验用券窗口
 */
public record RedeemCouponCommand(long merchantId, long couponId, String requestNo, Instant arrivedAt) {
}
