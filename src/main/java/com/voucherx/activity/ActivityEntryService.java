package com.voucherx.activity;

import com.voucherx.common.ResultUnavailableException;

/**
 * 按活动推进主库状态和 Redis 入口版本。每次只推进前提已满足的一步，等待旧申请排清时释放普通池连接。
 */
public interface ActivityEntryService {

    /**
     * 持有预占却确认主库售罄时，先按原版本暂停 Redis 新预占，再有条件地将同版主库行置为暂停核查。差异条目保留到恢复任务接手。
     *
     * @param version 发现差异时的活动与原预占版本
     * @throws ResultUnavailableException 无法确认暂停或核查进度，后续按主库和原版条目继续
     */
    void pauseForInspection(ActivityVersion version) throws ResultUnavailableException;

    /**
     * 核对活动桶余额和在途预占，区别待发、已发待清和无法解释的差异。需换版时以同一事务递增版本并置为重建中，封住旧版登记。
     *
     * @param version 由恢复任务按活动合并得到的待核查版本
     * @throws ResultUnavailableException 余额、归属或换版提交结果无法确认
     */
    void review(ActivityVersion version) throws ResultUnavailableException;

    /**
     * 排清此前已受理申请后按主库余额准备目标版。在领取窗口内确认主库同版开放，再启用同版 Redis。重复准备和启用须保留已有余额及占用。
     *
     * @param version 首次发布或重建需要准备的主库版本
     * @throws ResultUnavailableException 无法确认准备、开放或启用，下一轮须重新核实已完成的步骤
     */
    void prepareAndOpen(ActivityVersion version) throws ResultUnavailableException;
}
