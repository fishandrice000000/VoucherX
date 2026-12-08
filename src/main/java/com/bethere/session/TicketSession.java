package com.bethere.session;

/**
 * 主办方发布的场次主库记录。场次配置与全部桶一起提交，随后入口恢复流程按期望状态和版本推进受理。
 *
 * @param id 平台分配的场次编号
 * @param organizerId 发布场次的认证主办方
 * @param publishRequestNo 该主办方标识本次发布的原始请求号，同主办方内唯一
 * @param configuration 该场次固定的票价、总量、分桶及售票规则
 * @param reservationVersion 该场次当前的正整数预占版本，换版时递增
 * @param defaultedBuckets 首次发布是否省略桶数，重放时用于恢复该场次固化的默认值
 * @param entryState 当前版本在主库的受理状态
 */
public record TicketSession(long id, long organizerId, String publishRequestNo, SessionConfiguration configuration,
        long reservationVersion, SessionEntryState entryState, boolean defaultedBuckets) {
    /**
     * 建立显式指定桶数的场次事实。
     * @param id 场次编号
     * @param organizerId 主办方编号
     * @param publishRequestNo 主办方原发布号
     * @param configuration 显式指定桶数的发布配置
     * @param reservationVersion 当前预占版本
     * @param entryState 当前版本的入口状态
     */
    public TicketSession(long id, long organizerId, String publishRequestNo, SessionConfiguration configuration,
            long reservationVersion, SessionEntryState entryState) {
        this(id, organizerId, publishRequestNo, configuration, reservationVersion, entryState, false);
    }

}
