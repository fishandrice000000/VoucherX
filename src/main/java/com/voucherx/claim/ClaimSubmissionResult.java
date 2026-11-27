package com.voucherx.claim;

import java.util.UUID;

/**
 * 一次抢券提交给予用户的答复。仅登记主库记录或查回原记录的分支携带申请详情。
 */
public sealed interface ClaimSubmissionResult {

    /**
     * 本号已在主库留下可查回的事实，包括受理前关闭。
     *
     * @param claim 已核对用户和活动的原申请详情
     */
    public record Recorded(ClaimDetails claim) implements ClaimSubmissionResult {
    }

    /**
     * 同一用户在本活动用另一个号持有名额，这次提交可转去查询那个号。
     *
     * @param existingRequestId 已经核对为本用户的在途申请号
     */
    public record OtherRequestInProgress(UUID existingRequestId) implements ClaimSubmissionResult {
    }

    /**
     * 一次提交在返回申请详情前结束的原因。
     */
    public enum Problem implements ClaimSubmissionResult {
        /**
         * 新预占因过载、熔断或连接失败暂时无法进行。
         */
        BUSY,

        /**
         * 当前没有可抢的入口名额，领取期内可用原号再试。
         */
        NO_QUOTA_AVAILABLE,

        /**
         * 已命中本用户在该活动的已领标记。
         */
        ALREADY_CLAIMED,

        /**
         * 这次调用的入口到达时刻在领取窗口之外。
         */
        OUTSIDE_CLAIM_WINDOW,

        /**
         * 主库已确认指定活动不存在。
         */
        ACTIVITY_NOT_FOUND,

        /**
         * 活动正在暂停、准备或换版，待入口恢复后可凭原号再试。
         */
        ENTRY_NOT_READY,

        /**
         * 原申请号的用户或活动与本次不符，答复不携原记录。
         */
        REQUEST_CONFLICT,

        /**
         * 核实已完成且查无匹配原占用，用户可携原号再次普通提交。
         */
        RESERVATION_NOT_FOUND,

        /**
         * 主库等依赖暂不可读，无法继续本次判断。
         */
        UNAVAILABLE,

        /**
         * 预占、受理提交或原占用核实结果待确认，用户须保留原号。
         */
        OUTCOME_UNKNOWN
    }
}
