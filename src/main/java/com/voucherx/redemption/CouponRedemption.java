package com.voucherx.redemption;

import java.time.Instant;

/**
 * 核销专用池写入的主库成功记录。券号唯一，商家与核销请求号组合唯一，失败的尝试没有核销记录。
 *
 * @param couponId 已被本笔消费使用的券号
 * @param merchantId 与发券活动归属相符的认证商家
 * @param requestNo 商家在首次提交前保存的核销号，在该商家内唯一
 * @param redeemedAt 成功调用在服务入口记录的到达时间
 */
public record CouponRedemption(long couponId, long merchantId, String requestNo, Instant redeemedAt) {
}
