package com.bethere.session;

/**
 * 场次主库行保存的新申请受理状态。一次网络故障不会自行改变场次状态。
 */
public enum SessionEntryState {
    /**
     * 主库允许受理当前版本，仍须核对预占版本与售票窗口。
     */
    OPEN,

    /**
     * 场次正在核查入口名额，暂停新预占，已有可信占用可沿原版本登记。
     */
    PAUSED_FOR_INSPECTION,

    /**
     * 目标版本正在准备，等待此前已受理申请排清及 Redis 就绪。
     */
    REBUILDING
}
