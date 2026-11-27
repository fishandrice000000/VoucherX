package com.voucherx.activity;

/**
 * 商家发布的活动主库记录。活动配置与全部桶一起提交，随后入口恢复流程按期望状态和版本推进受理。
 *
 * @param id 平台分配的活动编号
 * @param merchantId 发布活动的认证商家
 * @param publishRequestNo 该商家标识本次发布的原始请求号，同商家内唯一
 * @param configuration 该活动固定的面额、总量、分桶及领用规则
 * @param reservationVersion 该活动当前的正整数预占版本，换版时递增
 * @param entryState 当前版本在主库的受理状态
 */
public record CouponActivity(long id, long merchantId, String publishRequestNo, ActivityConfiguration configuration,
        long reservationVersion, ActivityEntryState entryState) {
}
