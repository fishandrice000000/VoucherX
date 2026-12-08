package com.bethere.session;

/**
 * 启动、周期巡检及 Redis 重连后的场次级恢复入口。按场次合并信号，以主库受理状态和原版 Redis 状态定位中断步骤。
 */
public interface SessionEntryRecoveryJob {

    /**
     * 处理待核查、重建中或主库开放而同版 Redis 尚未启用的场次。持续零名额先核对余额和有效占用，单次拒绝不直接触发换版。
     *
     * @param version 本轮发现异常或待接续的场次及版本
     */
    void recover(SessionVersion version);

    /**
     * 合并同版真实零名额拒绝，由后台核对是否持续出现无法解释的差异。
     * @param version Redis 检查后给出零名额的场次版本
     */
    void observeZeroQuota(SessionVersion version);
}
