package com.voucherx.audit;

/**
 * 按活动轮转的只读核账入口，记录差异、上次完整检查时间和覆盖不足，操作不改写业务表。
 */
public interface ActivityAuditJob {

    /**
     * 在普通池同一只读快照完成申请与券的双向核查和总量校验。超时记录中断步骤，只有两项都完成才更新该活动完整覆盖时间。
     *
     * @param activityId 本轮轮转到的活动
     */
    void audit(long activityId);
}
