package com.voucherx.reservation;

import com.voucherx.activity.ActivityVersion;
import com.voucherx.activity.TimeWindow;
import com.voucherx.common.ResultUnavailableException;

/**
 * 单个活动的整版入口操作。与逐笔占用共用活动和版本的键约定，准备就绪与正式启用分别记录。
 */
public interface RedisReservationVersionStore {

    /**
     * 读取当前 Redis 运行实例标识，用于建立或核对活动版本的连续性基线。
     *
     * @return 当前实例的运行标识
     * @throws ResultUnavailableException 无法取得可信实例标识
     */
    String serverId() throws ResultUnavailableException;

    /**
     * 读取目标版的准备及启用状态。完整读取确认不存在时返回缺失，数据连续性存疑时交核查。
     *
     * @param version 待核实的活动版本
     * @return 该版已确认的 Redis 状态
     * @throws ResultUnavailableException Redis 不可读或现存数据无法信任
     */
    State readState(ActivityVersion version) throws ResultUnavailableException;

    /**
     * 仅在目标版本可以初始化时按主库余额和领取窗口原子准备。重复调用保留已就绪或启用的原值，遇到矛盾交活动核查。
     *
     * @param version 主库授权准备的目标版
     * @param serverId 主库为目标版本记录的 Redis 实例标识
     * @param available 旧申请排清后按同一主库视图读出的总余额
     * @param claimWindow 本活动发布时固定的领取窗口
     * @return 目标版已按要求就绪或已启用时为真，版本已过时或数据矛盾时为假
     * @throws ResultUnavailableException Redis 未确认目标版准备结果
     */
    boolean prepareIfAbsent(ActivityVersion version, String serverId, long available, TimeWindow claimWindow)
            throws ResultUnavailableException;

    /**
     * 仅在 Redis 当前版本匹配时暂停新预占，保留原占用供巡检。
     *
     * @param version 需暂停的原版本
     * @return 目标仍为当前版且已暂停时为真
     * @throws ResultUnavailableException 无法确认目标版是否暂停
     */
    boolean pauseIfCurrent(ActivityVersion version) throws ResultUnavailableException;

    /**
     * 调用方确认主库同版开放后，仅对同版就绪数据启用新预占。重复启用保留名额与占用。
     *
     * @param version 已核实主库开放的目标版本
     * @param serverId 主库已确认开放的版本所绑定的 Redis 实例标识
     * @return 同版已启用时为真，已换版或前提不满足时为假
     * @throws ResultUnavailableException 无法确认该版启用结果
     */
    boolean enableIfReady(ActivityVersion version, String serverId) throws ResultUnavailableException;

    /**
     * 指定 Redis 版本的数据状态。
     */
    public enum State {
        /**
         * 可信读取未发现该版数据。
         */
        ABSENT,

        /**
         * 目标版本正在准备，尚未就绪。
         */
        PREPARING,

        /**
         * 该版名额及元数据已就绪，等待主库开放。
         */
        READY,

        /**
         * 该版已启用，可在满足领取条件时预占。
         */
        ENABLED,

        /**
         * 该版暂停新预占，保留已有占用。
         */
        PAUSED,

        /** 原版与当前 Redis 实例或必需数据不匹配。 */
        UNTRUSTED
    }
}
