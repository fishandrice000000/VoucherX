package com.voucherx.redemption;

import com.voucherx.activity.TimeWindow;
import java.util.Optional;
import org.apache.ibatis.annotations.Param;

/**
 * 全部操作均在核销专用池执行。用专用池的联查取得商家和用券窗口，同一笔核销无需借用普通池。
 */
public interface RedemptionMapper {

    /**
     * 按商家和请求号查回成功记录，用于提交第一步、唯一键冲突复查及原号查询。
     *
     * @param merchantId 认证商家
     * @param requestNo 该商家的原核销号
     * @return 该商家自己的成功记录，暂未查到时为空
     */
    Optional<CouponRedemption> findByRequest(@Param("merchantId") long merchantId,
            @Param("requestNo") String requestNo);

    /**
     * 联查用户券和活动，取核销所需的发券商家与使用窗口。
     *
     * @param couponId 收银台准备核销的券号
     * @return 券的核销条件，券不存在时为空
     */
    Optional<CouponTerms> findCouponTerms(@Param("couponId") long couponId);

    /**
     * 按券号查是否已由某笔请求核销。向其他收银请求回复已核销时隐藏胜者的请求号。
     *
     * @param couponId 已核对发券商家归属的券
     * @return 已提交的成功记录，查无时为空
     */
    Optional<CouponRedemption> findByCoupon(@Param("couponId") long couponId);

    /**
     * 插入唯一成功事实，券号主键及商家与请求号唯一键共同仲裁并发。在提交确认前收银台不能确认抵扣。
     *
     * @param redemption 商家、券、原号及本次入口到达时间
     */
    void insert(CouponRedemption redemption);

    /**
     * 专用池联查得到的一张券的抵扣条件。
     *
     * @param merchantId 发券活动的商家编号
     * @param useWindow 发券活动发布后固定的使用窗口
     */
    public record CouponTerms(long merchantId, TimeWindow useWindow) {
    }
}
