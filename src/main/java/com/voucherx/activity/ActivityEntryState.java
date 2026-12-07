package com.voucherx.activity;

/**
 * 活动主库行保存的新申请受理状态。一次网络故障不会自行改变活动状态。
 */
public enum ActivityEntryState {
    /**
     * 主库允许受理当前版本，仍须核对预占版本与领取窗口。
     */
    OPEN,

    /**
     * 活动正在核查入口名额，暂停新预占，已有可信占用可沿原版本登记。
     */
    PAUSED_FOR_INSPECTION,

    /**
     * 目标版本正在准备，等待此前已受理申请排清及 Redis 就绪。
     */
    REBUILDING
}
