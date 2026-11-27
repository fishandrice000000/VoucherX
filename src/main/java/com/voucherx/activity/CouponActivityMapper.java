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
     * 只为尚在重建且从未绑定的目标版记录准备所用 Redis 实例。
     * @param version 正在准备的活动版本
     * @param serverId 当前 Redis 进程标识
     * @return 成功绑定时为一
     */
    int bindRedisServer(@Param("version") ActivityVersion version, @Param("serverId") String serverId);

    /**
     * 暂停仍为目标版本的主库受理，已有发券结果不受影响。
     * @param version 已有停放依据的活动版本
     * @return 活动状态实际变化时为一
     */
    int pauseVersion(@Param("version") ActivityVersion version);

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
     * @param activityId 受理或受理前关闭对应的活动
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
     */
    record ClaimEntry(long reservationVersion, ActivityEntryState entryState, String redisServerId,
            TimeWindow claimWindow) {
    }
}
