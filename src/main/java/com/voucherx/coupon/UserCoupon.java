package com.voucherx.coupon;

import java.time.Instant;
import java.util.UUID;

import com.voucherx.reservation.ClaimReservation;

/**
 * 一张已经发出的用户券。来源申请号唯一，活动和持有人组合也唯一，核销后仍参与限领及累计发券核账。
 *
 * @param id 本张券的唯一券号
 * @param claimRequestId 与扣桶和建券一起提交为成功的申请号
 * @param userId 持有人账号
 * @param activityId 决定发券商家、面额和用券窗口的活动
 * @param grantedAt 主库记录的实际发券时刻
 */
public record UserCoupon(long id, UUID claimRequestId, long userId, long activityId, Instant grantedAt) {

    /**
     * 核对来源申请号、发券活动和持有人，供查回成功事实时验证原券。
     *
     * @param source 本次要核实的申请归属
     * @return 三项归属一致时为真
     */
    public boolean matchesSource(ClaimReservation source) {
        return claimRequestId.equals(source.requestId()) && activityId == source.activityId()
                && userId == source.userId();
    }
}
