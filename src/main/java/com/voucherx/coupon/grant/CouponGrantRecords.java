package com.voucherx.coupon.grant;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.voucherx.claim.ClaimRequest;
import com.voucherx.claim.ClaimStatus;
import com.voucherx.coupon.UserCoupon;
import com.voucherx.coupon.UserCouponMapper;
import com.voucherx.coupon.grant.CouponGrantResult.Failed;
import com.voucherx.coupon.grant.CouponGrantResult.Granted;
import com.voucherx.coupon.grant.CouponGrantResult.Retry;

/**
 * 将当前事务读到的申请转换为可直接确认的发券结果。成功申请须有归属一致的来源券。
 */
@Component
final class CouponGrantRecords {

    /** 记录异常申请号及缺少可信来源券的情况。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(CouponGrantRecords.class);

    /** 从当前事务读取已成功申请的原券。 */
    private final UserCouponMapper coupons;

    /**
     * 使用普通池的用户券 Mapper 核对成功事实。
     *
     * @param coupons 用户券 Mapper
     */
    CouponGrantRecords(UserCouponMapper coupons) {
        this.coupons = coupons;
    }

    /**
     * 读到待处理行时交给发券流程，其余状态在原号上裁决。
     *
     * @param requestId 发券调用提供的全局号
     * @param claim 当前事务读到的申请行，查无时为空
     * @return 已有终态或不能继续处理的原因，只有待处理时返回空
     */
    Optional<CouponGrantResult> readKnown(UUID requestId, ClaimRequest claim) {
        ClaimStatus status = claim == null ? ClaimStatus.CLOSED : claim.status();
        return switch (status) {
            case PENDING -> Optional.empty();
            case SUCCEEDED -> Optional.of(readGranted(claim));
            case FAILED -> Optional.of(new Failed(claim.reservation(), claim.failureReason(), false));
            case CLOSED -> {
                LOGGER.atWarn().addKeyValue("claim_request_id", requestId).log("发券申请不存在或已在受理前关闭");
                yield Optional.of(Retry.INVALID_REQUEST);
            }
        };
    }

    /**
     * 按来源号和归属核实既有成功结果。
     *
     * @param claim 已提交的成功申请
     * @return 查回的原券，或主库事实无法核实时的重试结果
     */
    private CouponGrantResult readGranted(ClaimRequest claim) {
        var reservation = claim.reservation();
        UserCoupon coupon = coupons.findByClaimRequest(reservation.requestId())
                .filter(value -> value.matchesSource(reservation)).orElse(null);
        if (coupon == null) {
            LOGGER.atError().addKeyValue("claim_request_id", reservation.requestId())
                    .log("成功申请缺少归属一致的来源券");
            return Retry.PRIMARY_UNAVAILABLE;
        }
        return new Granted(reservation, coupon.id(), false);
    }
}
