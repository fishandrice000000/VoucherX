package com.voucherx.coupon;

import java.util.Optional;
import java.util.UUID;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 普通池访问用户券的契约。来源申请号和活动与用户组合两条唯一约束共同保护幂等发券及限领。
 */
@Mapper
public interface UserCouponMapper {

    /**
     * 按成功申请的来源号取原券，用于结果查回与重复消费。
     *
     * @param requestId 申请的全局原号
     * @return 该号对应的唯一用户券，查无时为空
     */
    Optional<UserCoupon> findByClaimRequest(@Param("requestId") UUID requestId);

    /**
     * 核对该账号是否曾领到本活动的券，查询包含已经核销的券。
     *
     * @param activityId 本次发券的活动
     * @param userId 申请所属账号
     * @return 该账号在本活动已获的券，查无时为空
     */
    Optional<UserCoupon> findForUser(@Param("activityId") long activityId, @Param("userId") long userId);

    /**
     * 在单桶发券事务中插入用户券，发券时刻取 MySQL 当前时间。来源号或限领唯一键冲突时由上层回滚整笔尝试并重新读取主库。
     *
     * @param coupon 待写入的券号和来源归属，发券时刻由 SQL 填充
     */
    void insert(@Param("coupon") UserCoupon coupon);
}
