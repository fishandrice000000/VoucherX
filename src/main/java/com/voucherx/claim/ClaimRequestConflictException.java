package com.voucherx.claim;

/**
 * 全局申请号已经绑定其他用户或活动。提交入口据此停止预占并答复参数冲突，异常对外不携带原持有人或活动信息。
 */
@SuppressWarnings("serial")
public final class ClaimRequestConflictException extends Exception {

    /**
     * 表示原号归属冲突。提交服务据此对外给出统一的冲突答复。
     */
    public ClaimRequestConflictException() {
    }
}
