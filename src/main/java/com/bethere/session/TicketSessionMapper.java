package com.bethere.session;

import java.util.List;
import java.util.Optional;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 普通池 MyBatis 场次行访问契约。发布、登记与恢复服务掌握事务，场次共享锁和条件换版须在同一主库上互斥。
 */
@Mapper
public interface TicketSessionMapper {

    /**
     * 读取换版时仍占账号资格的原单，按订单号稳定分页。
     * @param sessionId 待重建的场次
     * @param after 已读最后一个订单号，首批为零
     * @param limit 单批订单上限
     * @return 本批账号到建单申请号的绑定
     */
    List<OrderOwner> readOrderOwners(@Param("sessionId") long sessionId, @Param("after") long after,
            @Param("limit") int limit);

    /**
     * Redis 重建所需的有效订单归属。
     * @param orderId 翻页游标
     * @param accountId 购票账号
     * @param requestId 建单申请号的 UUID 文本
     */
    record OrderOwner(long orderId, long accountId, String requestId) {
    }

    /**
     * 读取场次版本已经持久化的 Redis 实例标识。
     * @param version 目标场次及版本
     * @return 已绑定时为该实例标识
     */
    Optional<String> findRedisServer(@Param("version") SessionVersion version);

    /**
     * 仅在目标版仍处于重建，且实例基线与准备授权均为空时记录首次绑定。
     * @param version 正在准备的场次版本
     * @param serverId 当前 Redis 进程标识
     * @return 成功绑定时为一
     */
    int bindRedisServer(@Param("version") SessionVersion version, @Param("serverId") String serverId);

    /**
     * 仅让一个恢复调用获得向 Redis 发出准备命令的资格。此标记在发命令前提交。
     * @param version 正在重建的目标版
     * @param serverId 目标版已绑定的实例基线
     * @param quota 同一主库视图核实的初始名额
     * @return 首次获得准备授权时为一
     */
    int authorizeRedisPrepare(@Param("version") SessionVersion version, @Param("serverId") String serverId,
            @Param("quota") long quota);

    /**
     * 只在 MySQL 当前时间位于售票窗口、且目标版和准备基线仍一致时开放入口。
     * @param version 已核实 Redis 就绪的目标版
     * @param serverId Redis 就绪数据对应的实例
     * @return 成功开放一行时为一
     */
    int openPreparedVersion(@Param("version") SessionVersion version, @Param("serverId") String serverId);

    /**
     * 在调用方的同一个主库快照中读取库存桶数量、余额以及该场次累计锁票数。
     * @param sessionId 正在核查的场次
     * @return 该场次同一快照中的数量
     */
    RecoveryStock readRecoveryStock(@Param("sessionId") long sessionId);

    /**
     * 场次库存与已锁票的同一主库观察结果。
     * @param buckets 存在的库存桶数
     * @param available 全部桶余额之和
     * @param locked 仍持有名额的订单数，包含已经入场的订单
     */
    record RecoveryStock(int buckets, long available, long locked) {
    }

    /**
     * 分页找出仍可用旧进程凭据登记的场次。
     * @param server 唯一 Redis 端点当前运行标识
     * @param limit 本页返回的场次数上限
     * @return 主库中与当前进程不同的场次绑定
     */
    List<RedisBinding> findOtherBindings(@Param("server") String server, @Param("limit") int limit);

    /**
     * 重建全局原号目录时核查已失去 Redis 基线的暂停场次。
     * @return 存在仍待核账的版本时为真
     */
    boolean hasUnboundPausedSession();

    /**
     * 按查询时的三项条件撤销旧实例，场次在等待封版期间保留原暂停待办。
     * @param binding 分页实际查到的原绑定
     * @return 成功撤销时为一
     */
    int revokeBinding(@Param("binding") RedisBinding binding);

    /**
     * 主库场次行已有的 Redis 授权。
     * @param session 场次编号
     * @param version 场次的预占版本
     * @param server 可信 Redis 实例
     */
    record RedisBinding(long session, long version, String server) {
    }

    /**
     * 提交同版可信暂停意图，恢复任务可跨进程中断重试。
     * @param version 要停止新占的场次版本
     * @return 首次登记待办时为一
     */
    int requestPause(@Param("version") SessionVersion version);

    /**
     * 暂停仍为目标版本的主库受理，已有锁票结果不受影响。
     * @param version 已执行停占的场次版本
     * @param target 持久意图中指定的原实例，连续性撤销后的封版可为空
     * @return 场次状态实际变化时为一
     */
    int pauseVersion(@Param("version") SessionVersion version, @Param("target") String target);

    /**
     * 暂停已失去连续性证据的版本，同时撤销该版的 Redis 实例基线。
     * @param version 发现连续性异常的场次版本
     * @return 主库暂停状态或基线变更时为一
     */
    int invalidateRedisContinuity(@Param("version") SessionVersion version);

    /**
     * 判断同一场次版本是否有已提交的售罄终态。
     * @param version 要接续保护的场次版本
     * @return 有同版售罄事实时为真
     */
    boolean hasSoldOut(@Param("version") SessionVersion version);

    /**
     * 插入场次配置、主办方发布号、初始版本及受理状态，由发布事务与全部桶一并提交。
     *
     * @param session 已经分配场次编号的待发布记录
     */
    void insert(@Param("session") TicketSession session);

    /**
     * 按场次主键读取当前已提交配置与状态。
     *
     * @param sessionId 场次编号
     * @return 场次记录，确实不存在时为空
     */
    Optional<TicketSession> findById(@Param("sessionId") long sessionId);

    /**
     * 从主库一次读出场次当前版本、受理状态和 Redis 实例基线，供原号点查未命中的入口使用。
     * @param sessionId 场次编号
     * @return 当前入口信息，确实不存在该场次时为空
     */
    Optional<PurchaseEntry> findPurchaseEntry(@Param("sessionId") long sessionId);

    /**
     * 在调用方事务内按主键取共享锁并读取完整入口信息，直至事务提交或回滚。
     * @param sessionId 前台登记或巡检补受理对应的场次
     * @return 持锁读取的当前版本、状态、实例基线和售票时段，场次不存在时为空
     */
    Optional<PurchaseEntry> findForShare(@Param("sessionId") long sessionId);

    /**
     * 在取得申请锁后的独立 SQL 中，以 MySQL 当前时间判断场次是否已到入场截止。
     *
     * @param sessionId 待处理申请绑定的锁票场次
     * @return 已到截止时为真，场次行不存在时为空
     */
    Optional<Boolean> hasUseWindowEnded(@Param("sessionId") long sessionId);

    /**
     * 按主办方与原发布号读取胜出的场次，供发布重放比对配置。
     *
     * @param organizerId 认证主办方
     * @param publishRequestNo 该主办方提交的原发布号
     * @return 原发布事实，查无时为空
     */
    Optional<TicketSession> findByPublishRequest(@Param("organizerId") long organizerId,
            @Param("publishRequestNo") String publishRequestNo);

    /**
     * 仅匹配当前版本及状态才更新。换版将版本递增与置为重建中一起提交，其余状态推进保留原版本。
     *
     * @param expected 变更针对的原场次版本
     * @param from 要求匹配的原状态
     * @param to 要进入的目标状态
     * @param targetVersion 本次变更后应保存的版本
     * @return 成功变更一行时为一，未匹配时为零
     */
    int changeEntryState(@Param("expected") SessionVersion expected, @Param("from") SessionEntryState from,
            @Param("to") SessionEntryState to, @Param("targetVersion") long targetVersion);

    /**
     * 按场次主键升序分页发现待核查、待重建及可能需要补启用的已开放场次，供恢复任务轮转。
     *
     * @param afterSessionId 上一页最后的场次编号，起始取零
     * @param limit 本页最大行数
     * @return 本页场次，扫描结束时为空列表
     */
    List<TicketSession> scanForRecovery(@Param("afterSessionId") long afterSessionId, @Param("limit") int limit);

    /**
     * 同一次主库读取给出的场次入口信息。
     * @param reservationVersion 当前预占版本
     * @param entryState 当前版本的主库受理状态
     * @param redisServerId 当前版本的 Redis 实例基线，为空表示无可信基线
     * @param saleWindow 首次登记所需的场次售票时段
     * @param prepareQuota 主库授权写入的初始名额，为空表示尚未授予准备资格
     * @param pauseRequested 已持久要求停止新占，等待 Redis 执行确认
     * @param pauseTargetServer 普通暂停必须确认的目标实例
     */
    record PurchaseEntry(long reservationVersion, SessionEntryState entryState, String redisServerId,
            TimeWindow saleWindow, Long prepareQuota, boolean pauseRequested, String pauseTargetServer) {
        /**
         * 判断是否已持久授权准备。
         * @return 初始名额已有持久记录时为真，零也属于授权
         */
        boolean prepareAuthorized() {
            return prepareQuota != null;
        }
    }
}
