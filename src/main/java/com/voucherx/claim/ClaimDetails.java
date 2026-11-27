package com.voucherx.claim;

import com.voucherx.coupon.UserCoupon;
import java.util.UUID;

/**
 * 用户按原号查回的主库申请详情。四种状态均可查询。成功时携原券，业务失败时携原因，待处理及受理前关闭时两项均为空。
 *
 * @param requestId 用户事先保留的全局申请号
 * @param activityId 申请绑定的活动
 * @param status 当前已提交状态
 * @param coupon 仅成功时存在，来源号、活动和持有人须与申请一致
 * @param failureReason 仅业务失败时存在，受理前关闭另由状态表达
 */
public record ClaimDetails(UUID requestId, long activityId, ClaimStatus status, UserCoupon coupon,
        ClaimFailureReason failureReason) {
}
