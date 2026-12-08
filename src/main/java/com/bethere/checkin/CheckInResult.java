package com.bethere.checkin;

/**
 * 一次验票提交的结果，决定验票终端可否确认当前入场已经入场。
 */
public sealed interface CheckInResult {

    /**
     * 主办方自己的请求已确认写入成功。
     *
     * @param receipt 可按原主办方和验票号再查回的凭据
     * @param firstCheckIn 本调用首次写成时为真，原号重放时为假
     */
    public record Succeeded(CheckInReceipt receipt, boolean firstCheckIn) implements CheckInResult {
    }

    /**
     * 本次验票未返回成功凭据的原因。
     */
    public enum Problem implements CheckInResult {
        /**
         * 同一主办方的请求号已经成功验票过另一张票。
         */
        REQUEST_CONFLICT,

        /**
         * 票不存在或不属于本主办方，对外给出同一答复。
         */
        INVALID_TICKET,

        /**
         * 本主办方的另一笔请求已经验票该票。
         */
        ALREADY_CHECKED_IN,

        /**
         * 本次到达时刻早于入场开始。
         */
        NOT_YET_VALID,

        /**
         * 本次到达时刻达到或超过入场截止。
         */
        EXPIRED,

        /**
         * 当前无法完成校验且尚未提交本次验票。
         */
        UNAVAILABLE,

        /**
         * 已发出提交但结果待核实，验票终端须凭原号查回。
         */
        OUTCOME_UNKNOWN
    }
}
