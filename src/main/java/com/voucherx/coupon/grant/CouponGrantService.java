package com.voucherx.coupon.grant;

import java.util.UUID;

/**
 * 消费者的发券入口。先查主库终态，再协调有界的单桶尝试。首桶扣空后按新快照找正余额桶，整场售罄须有主库一致性读依据。
 */
public interface CouponGrantService {

    /**
     * 按原号处理首投或重投，同一号的成功重放必须返回同一张券。预算耗尽或主库结果不明时保留待处理事实，交消费者重试。
     *
     * @param claimRequestId 发券消息中已经受理的申请号
     * @return 已确认的原终态或本次需要稍后重试的原因
     */
    CouponGrantResult grantCoupon(UUID claimRequestId);
}
