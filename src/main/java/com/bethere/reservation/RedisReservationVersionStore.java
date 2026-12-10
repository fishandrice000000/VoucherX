package com.bethere.reservation;

import java.util.List;
import java.util.UUID;

import com.bethere.session.SessionVersion;
import com.bethere.session.TimeWindow;
import com.bethere.common.ResultUnavailableException;

/**
 * 单个场次的整版入口操作。与逐笔占用共用场次和版本的键约定，准备就绪与正式启用分别记录。
 */
public interface RedisReservationVersionStore {

    /**
     * 把已提交的归还补到归还事务锁定的开放版本；仅清除仍指向原号的账号标记。
     * @param version 归还时读取的开放版本
     * @param server 归还时可信的 Redis 实例
     * @param accountId 原订单账号
     * @param requestId 建单原号
     * @return 已补入时为 APPLIED，原预占尚待结清时为 WAIT，版本不可信时为 REBUILD
     * @throws ResultUnavailableException 未确认 Redis 响应
     */
    String creditReturnedOrder(SessionVersion version, String server, long accountId, UUID requestId)
            throws ResultUnavailableException;

    /**
     * 将一页仍占资格的账号和建单原号写入当前待启用版本。
     * @param version 待启用场次版本
     * @param serverId 该版可信实例
     * @param owners 仍持有库存资格的订单
     * @return 已准备本页或同版已启用为真
     * @throws ResultUnavailableException 无法确认 Redis 写入结果
     */
    boolean seedOrderOwners(SessionVersion version, String serverId,
            List<com.bethere.session.TicketSessionMapper.OrderOwner> owners) throws ResultUnavailableException;

    /**
     * 读取当前 Redis 运行实例标识，用于建立或核对场次版本的连续性基线。
     *
     * @return 当前实例的运行标识
     * @throws ResultUnavailableException 无法取得可信实例标识
     */
    String serverId() throws ResultUnavailableException;

    /**
     * 读取目标版的准备及启用状态。完整读取确认不存在时返回缺失，数据连续性存疑时交核查。
     *
     * @param version 待核实的场次版本
     * @return 该版已确认的 Redis 状态
     * @throws ResultUnavailableException Redis 不可读或现存数据无法信任
     */
    State readState(SessionVersion version) throws ResultUnavailableException;

    /**
     * 仅在目标版本可以初始化时按主库余额和售票窗口原子准备。重复调用保留已就绪或启用的原值，遇到矛盾交场次核查。
     *
     * @param version 主库授权准备的目标版
     * @param serverId 主库为目标版本记录的 Redis 实例标识
     * @param available 旧申请排清后按同一主库视图读出的总余额
     * @param saleWindow 本场次发布时固定的售票窗口
     * @return 目标版已按要求就绪或已启用时为真，版本已过时或数据矛盾时为假
     * @throws ResultUnavailableException Redis 未确认目标版准备结果
     */
    boolean prepareIfAbsent(SessionVersion version, String serverId, long available, TimeWindow saleWindow)
            throws ResultUnavailableException;

    /**
     * 仅在 Redis 当前版本匹配时暂停新预占，保留原占用供巡检。
     *
     * @param version 需暂停的原版本
     * @return 目标仍为当前版且已暂停时为真
     * @throws ResultUnavailableException 无法确认目标版是否暂停
     */
    boolean pauseIfCurrent(SessionVersion version) throws ResultUnavailableException;

    /**
     * 在指定运行实例永久封住该场次版本的新占，迟到的启用或重复停占保持封闭。
     * @param version 要停占的场次版本
     * @param serverId 本次核实的 Redis 运行实例
     * @return 目标实例确认已封住该版本时为真
     * @throws ResultUnavailableException 无法确认 Redis 的执行结果
     */
    boolean stopNewReservations(SessionVersion version, String serverId) throws ResultUnavailableException;

    /**
     * 无法证明全局原号目录完整时，撤销阴性放行和在建过滤器租约。
     * @param serverId 本次确认失信的当前实例
     * @throws ResultUnavailableException 实例变化或停占无法确认
     */
    void blockUntrustedDirectory(String serverId) throws ResultUnavailableException;

    /**
     * 在已停新占的同版同实例上遍历持有人。跨页消失的成员已经结清。
     * @param version 当前暂停的版本
     * @param serverId 主库认可的实例
     * @param cursor 上页返回的游标，首轮为零
     * @return 下一游标及本页已核实的全局申请号
     * @throws ResultUnavailableException 无法读取该版暂停状态或原号
     */
    PausedHolds readPausedHolds(SessionVersion version, String serverId, String cursor)
            throws ResultUnavailableException;

    /**
     * 同一次 Redis 页扫描取得的持有记录。
     * @param next 下一页游标，零表示扫描完成
     * @param requests 本页仍占有名额的原号
     */
    record PausedHolds(String next, List<PurchaseReservation> requests) {
    }

    /**
     * 依据主库已经提交的目标版阻止 Redis 接受更早版本的新占用、初始化和启用。
     * @param version 主库正在重建的版本
     * @param serverId 当前目标版的可信实例
     * @return 对应版本已在 Redis 封住更早版本时为真
     * @throws ResultUnavailableException 未确认封版
     */
    boolean fenceBefore(SessionVersion version, String serverId) throws ResultUnavailableException;

    /**
     * 在旧申请排清后，推进一页旧全局映射或已封版本目录的清理。只移除精确命中的旧数据。
     * @param version 主库已排清的目标版
     * @param serverId 目标版对应的 Redis 实例
     * @param cursor 上一页给出的游标，初始为 H:0
     * @return 下一步游标，DONE 表示旧数据已清理
     * @throws ResultUnavailableException 无法核实清理或全局映射计数
     */
    String cleanBefore(SessionVersion version, String serverId, String cursor) throws ResultUnavailableException;

    /**
     * 核对尚未启用的版本数据是否符合主库准备授权。若另一个恢复调用已经启用，保留其运行数据。
     * @param version 已获准备授权的目标版
     * @param serverId 目标版的 Redis 基线
     * @param available 主库授权的初始名额
     * @param window 主库固定的售票窗口
     * @return 已就绪且与授权一致，或同版已启用时为真
     * @throws ResultUnavailableException 未能核实 Redis 数据
     */
    boolean matchesPreparation(SessionVersion version, String serverId, long available, TimeWindow window)
            throws ResultUnavailableException;

    /**
     * 调用方确认主库同版开放后，由 Lua 在启用就绪数据时同时核对实例、版本、初始名额和售票窗口。
     * 同版已启用时保留实时名额与占用。
     *
     * @param version 已核实主库开放的目标版本
     * @param serverId 主库已确认开放的版本所绑定的 Redis 实例标识
     * @param available 主库授权的初始名额
     * @param window 主库授权使用的场次售票窗口
     * @return 同版已启用时为真，已换版或授权与就绪数据不一致时为假
     * @throws ResultUnavailableException 无法确认该版启用结果
     */
    boolean enableIfReady(SessionVersion version, String serverId, long available, TimeWindow window)
            throws ResultUnavailableException;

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
