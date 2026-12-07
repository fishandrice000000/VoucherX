package com.voucherx.activity;

import java.util.List;
import java.util.Optional;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 普通池 MyBatis 活动行访问契约。发布、登记与恢复服务掌握事务，活动共享锁和条件换版须在同一主库上互斥。
 */
@Mapper
public interface CouponActivityMapper {

    /**
     * 读取活动版本已经持久化的 Redis 实例标识。
     * @param version 目标活动及版本
     * @return 已绑定时为该实例标识
     */
    Optional<String> findRedisServer(@Param("version") ActivityVersion version);

    /**
     * 仅在目标版仍处于重建，且实例基线与准备授权均为空时记录首次绑定。
     * @param version 正在准备的活动版本
     * @param serverId 当前 Redis 进程标识
     * @return 成功绑定时为一
     */
    int bindRedisServer(@Param("version") ActivityVersion version, @Param("serverId") String serverId);

    /**
     * 仅让一个恢复调用获得向 Redis 发出准备命令的资格。此标记在发命令前提交。
     * @param version 正在重建的目标版
     * @param serverId 目标版已绑定的实例基线
     * @param quota 同一主库视图核实的初始名额
     * @return 首次获得准备授权时为一
     */
    int authorizeRedisPrepare(@Param("version") ActivityVersion version, @Param("serverId") String serverId,
            @Param("quota") long quota);

    /**
     * 只在 MySQL 当前时间位于领取窗口、且目标版和准备基线仍一致时开放入口。
     * @param version 已核实 Redis 就绪的目标版
     * @param serverId Redis 就绪数据对应的实例
     * @return 成功开放一行时为一
     */
    int openPreparedVersion(@Param("version") ActivityVersion version, @Param("serverId") String serverId);

    /**
     * 在调用方的同一个主库快照中读取库存桶数量、余额以及该活动累计发券数。
     * @param activityId 正在核查的活动
     * @return 该活动同一快照中的数量
     */
    RecoveryStock readRecoveryStock(@Param("activityId") long activityId);

    /**
     * 活动库存与已发券的同一主库观察结果。
     * @param buckets 存在的库存桶数
     * @param available 全部桶余额之和
     * @param granted 累计已发数，包含已经核销的券
     */
    record RecoveryStock(int buckets, long available, long granted) {
    }

    /**
     * 分页找出仍可用旧进程凭据登记的活动。
     * @param server 唯一 Redis 端点当前运行标识
     * @param limit 本页返回的活动数上限
     * @return 主库中与当前进程不同的活动绑定
     */
    List<RedisBinding> findOtherBindings(@Param("server") String server, @Param("limit") int limit);

    /**
     * 按查询时的三项条件撤销旧实例，活动在等待封版期间保留原暂停待办。
     * @param binding 分页实际查到的原绑定
     * @return 成功撤销时为一
     */
    int revokeBinding(@Param("binding") RedisBinding binding);

    /**
     * 主库活动行已有的 Redis 授权。
     * @param activity 活动编号
     * @param version 活动的预占版本
     * @param server 可信 Redis 实例
     */
    record RedisBinding(long activity, long version, String server) {
    }

    /**
     * 提交同版可信暂停意图，恢复任务可跨进程中断重试。
     * @param version 要停止新占的活动版本
     * @return 首次登记待办时为一
     */
    int requestPause(@Param("version") ActivityVersion version);

    /**
     * 暂停仍为目标版本的主库受理，已有发券结果不受影响。
     * @param version 已执行停占的活动版本
     * @param target 持久意图中指定的原实例，连续性撤销后的封版可为空
     * @return 活动状态实际变化时为一
     */
    int pauseVersion(@Param("version") ActivityVersion version, @Param("target") String target);

    /**
     * 暂停已失去连续性证据的版本，同时撤销该版的 Redis 实例基线。
     * @param version 发现连续性异常的活动版本
     * @return 主库暂停状态或基线变更时为一
     */
    int invalidateRedisContinuity(@Param("version") ActivityVersion version);

    /**
     * 判断同一活动版本是否有已提交的售罄终态。
     * @param version 要接续保护的活动版本
     * @return 有同版售罄事实时为真
     */
    boolean hasSoldOut(@Param("version") ActivityVersion version);

    /**
     * 插入活动配置、商家发布号、初始版本及受理状态，由发布事务与全部桶一并提交。
     *
     * @param activity 已经分配活动编号的待发布记录
     */
    void insert(@Param("activity") CouponActivity activity);

    /**
     * 按活动主键读取当前已提交配置与状态。
     *
     * @param activityId 活动编号
     * @return 活动记录，确实不存在时为空
     */
    Optional<CouponActivity> findById(@Param("activityId") long activityId);

    /**
     * 从主库一次读出活动当前版本、受理状态和 Redis 实例基线，供原号点查未命中的入口使用。
     * @param activityId 活动编号
     * @return 当前入口信息，确实不存在该活动时为空
     */
    Optional<ClaimEntry> findClaimEntry(@Param("activityId") long activityId);

    /**
     * 在调用方事务内按主键取共享锁并读取完整入口信息，直至事务提交或回滚。
     * @param activityId 前台登记或巡检补受理对应的活动
     * @return 持锁读取的当前版本、状态、实例基线和领取时段，活动不存在时为空
     */
    Optional<ClaimEntry> findForShare(@Param("activityId") long activityId);

    /**
     * 在取得申请锁后的独立 SQL 中，以 MySQL 当前时间判断活动是否已到用券截止。
     *
     * @param activityId 待处理申请绑定的发券活动
     * @return 已到截止时为真，活动行不存在时为空
     */
    Optional<Boolean> hasUseWindowEnded(@Param("activityId") long activityId);

    /**
     * 按商家与原发布号读取胜出的活动，供发布重放比对配置。
     *
     * @param merchantId 认证商家
     * @param publishRequestNo 该商家提交的原发布号
     * @return 原发布事实，查无时为空
     */
    Optional<CouponActivity> findByPublishRequest(@Param("merchantId") long merchantId,
            @Param("publishRequestNo") String publishRequestNo);

    /**
     * 仅匹配当前版本及状态才更新。换版将版本递增与置为重建中一起提交，其余状态推进保留原版本。
     *
     * @param expected 变更针对的原活动版本
     * @param from 要求匹配的原状态
     * @param to 要进入的目标状态
     * @param targetVersion 本次变更后应保存的版本
     * @return 成功变更一行时为一，未匹配时为零
     */
    int changeEntryState(@Param("expected") ActivityVersion expected, @Param("from") ActivityEntryState from,
            @Param("to") ActivityEntryState to, @Param("targetVersion") long targetVersion);

    /**
     * 按活动主键升序分页发现待核查、待重建及可能需要补启用的已开放活动，供恢复任务轮转。
     *
     * @param afterActivityId 上一页最后的活动编号，起始取零
     * @param limit 本页最大行数
     * @return 本页活动，扫描结束时为空列表
     */
    List<CouponActivity> scanForRecovery(@Param("afterActivityId") long afterActivityId, @Param("limit") int limit);

    /**
     * 同一次主库读取给出的活动入口信息。
     * @param reservationVersion 当前预占版本
     * @param entryState 当前版本的主库受理状态
     * @param redisServerId 当前版本的 Redis 实例基线，为空表示无可信基线
     * @param claimWindow 首次登记所需的活动领取时段
     * @param prepareQuota 主库授权写入的初始名额，为空表示尚未授予准备资格
     * @param pauseRequested 已持久要求停止新占，等待 Redis 执行确认
     * @param pauseTargetServer 普通暂停必须确认的目标实例
     */
    record ClaimEntry(long reservationVersion, ActivityEntryState entryState, String redisServerId,
            TimeWindow claimWindow, Long prepareQuota, boolean pauseRequested, String pauseTargetServer) {
        /**
         * 判断是否已持久授权准备。
         * @return 初始名额已有持久记录时为真，零也属于授权
         */
        boolean prepareAuthorized() {
            return prepareQuota != null;
        }
    }
}
