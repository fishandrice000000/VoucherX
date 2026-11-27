package com.voucherx.redemption;

/**
 * 一次核销提交的结果，决定收银台可否确认当前消费已经抵扣。
 */
public sealed interface RedemptionResult {

    /**
     * 商家自己的请求已确认写入成功。
     *
     * @param receipt 可按原商家和核销号再查回的凭据
     * @param firstRedemption 本调用首次写成时为真，原号重放时为假
     */
    public record Succeeded(RedemptionReceipt receipt, boolean firstRedemption) implements RedemptionResult {
    }

    /**
     * 本次核销未返回成功凭据的原因。
     */
    public enum Problem implements RedemptionResult {
        /**
         * 同一商家的请求号已经成功核销过另一张券。
         */
        REQUEST_CONFLICT,

        /**
         * 券不存在或不属于本商家，对外给出同一答复。
         */
        INVALID_COUPON,

        /**
         * 本商家的另一笔请求已经核销该券。
         */
        ALREADY_REDEEMED,

        /**
         * 本次到达时刻早于用券开始。
         */
        NOT_YET_VALID,

        /**
         * 本次到达时刻达到或超过用券截止。
         */
        EXPIRED,

        /**
         * 当前无法完成校验且尚未提交本次核销。
         */
        UNAVAILABLE,

        /**
         * 已发出提交但结果待核实，收银台须凭原号查回。
         */
        OUTCOME_UNKNOWN
    }
}
