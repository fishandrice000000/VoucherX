package com.voucherx.coupon.grant;

/**
 * 从主库补发已受理申请。每轮按数据库时钟串行处理到期号，未获发送许可的号保留原检查时间。
 */
public interface PendingClaimRetryJob {

    /**
     * 按检查时间及申请号升序处理。取得某号的许可后，短事务只推进仍待处理且到期的行，确认提交才凭同一许可发送。未命中、回滚或提交未知时归还未用许可。
     *
     * @param limit 本轮最多检查的到期申请数，须为正数
     */
    void retryDue(int limit);
}
