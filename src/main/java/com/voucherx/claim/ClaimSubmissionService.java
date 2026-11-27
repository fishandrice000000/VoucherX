package com.voucherx.claim;

/**
 * 普通提交与原号核实共用的入口。先查主库，再按本次意图调用预占或只读核实，登记事务确认首次受理后才安排发券首投。
 */
public interface ClaimSubmissionService {

    /**
     * 重放已有记录时直接返回原结果。核实原占用时只允许凭匹配的原版本继续登记。预占回复或受理提交未知时保留原号，向用户返回待确认。
     *
     * @param command 本次主体、活动、原号、入口到达时间及核实意图
     * @return 可查询的原记录、本人另一在途号，或本次明确拒绝和待确认原因
     */
    ClaimSubmissionResult submit(SubmitClaimCommand command);
}
