package com.bethere.purchase;

import java.util.UUID;

/**
 * 一次购票提交给予用户的答复。确认 Broker 持久化或取得主库记录的分支携带申请详情。
 */
public sealed interface PurchaseSubmissionResult {

    /**
     * 已确认受理或已从主库查到原号裁决，包括受理前关闭。
     *
     * @param purchase 已核对用户和场次的原申请详情
     */
    public record Recorded(PurchaseDetails purchase) implements PurchaseSubmissionResult {
    }

    /**
     * 同一用户在本场次用另一个号持有名额，这次提交可转去查询那个号。
     *
     * @param existingRequestId 已经核对为本用户的在途申请号
     */
    public record OtherRequestInProgress(UUID existingRequestId) implements PurchaseSubmissionResult {
    }

    /**
     * 一次提交在返回申请详情前结束的原因。
     */
    public enum Problem implements PurchaseSubmissionResult {
        /**
         * 新预占因过载、熔断或连接失败暂时无法进行。
         */
        BUSY,

        /**
         * 当前没有可抢的入口名额，领取期内可用原号再试。
         */
        NO_QUOTA_AVAILABLE,

        /**
         * 已命中本用户在该场次的已领标记。
         */
        ALREADY_ORDERED,

        /**
         * 这次调用的入口到达时刻在售票窗口之外。
         */
        OUTSIDE_PURCHASE_WINDOW,

        /**
         * 主库已确认指定场次不存在。
         */
        SESSION_NOT_FOUND,

        /**
         * 场次正在暂停、准备或换版，待入口恢复后可凭原号再试。
         */
        ENTRY_NOT_READY,

        /**
         * 原申请号的用户或场次与本次不符，答复不携原记录。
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
