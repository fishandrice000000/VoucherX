package com.voucherx.activity;

/**
 * 一次发布或原号重放的结果。只有活动和全部库存桶的主库事务已确认提交，调用方才能取得活动号。
 */
public sealed interface PublishActivityResult {

    /**
     * 一场已经发布的活动。原号原配置重放可取回同一活动号。
     *
     * @param activityId 已提交的活动编号
     * @param firstPublication 本调用首次提交活动时为真，查回原发布时为假
     */
    public record Published(long activityId, boolean firstPublication) implements PublishActivityResult {
    }

    /**
     * 发布调用未取得成功回执时的处理依据。
     */
    public enum Problem implements PublishActivityResult {
        /**
         * 活动名称、面额、库存、桶数或领用时段不符合发布要求，或首次创建的请求在领取截止时或之后到达。
         */
        INVALID_CONFIGURATION,

        /**
         * 该商家的原号已用于一份不同的配置。
         */
        REQUEST_CONFLICT,

        /**
         * 依赖暂不可用，已确认本次未提交，或发布号冲突后暂时读不到已提交的活动。
         */
        UNAVAILABLE,

        /**
         * 提交确认丢失，商家须以原号和原配置重提。
         */
        OUTCOME_UNKNOWN
    }
}
