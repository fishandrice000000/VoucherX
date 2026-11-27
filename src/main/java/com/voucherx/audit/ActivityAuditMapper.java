package com.voucherx.audit;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/** 普通池核账查询。逐笔和库存查询使用调用方提供的同一主库快照。 */
@Mapper
public interface ActivityAuditMapper {

    /**
     * 按活动主键前进，末尾由任务负责重新开始。
     * @param after 上次尝试的活动号
     * @return 下一个活动号，到末尾时为空
     */
    Optional<Long> findNextActivity(@Param("after") long after);

    /**
     * 从成功申请和用户券两端分别核对关联，保留可定位的有限样本及完整差异计数。
     * @param activityId 本轮核查的活动
     * @param sampleLimit 最多返回的差异样本条数
     * @return 差异样本，未发现差异时为空
     */
    List<Discrepancy> compareClaimsAndCoupons(@Param("activityId") long activityId,
            @Param("sampleLimit") int sampleLimit);

    /**
     * 读取同一活动的库存、累计发券数和余量最小的桶。
     * @param activityId 本轮核查的活动
     * @return 活动库存快照，活动不存在时为空
     */
    Optional<StockBalance> readStockBalance(@Param("activityId") long activityId);

    /**
     * 某一活动内可定位的一处申请或用户券差异。
     * @param activityId 本轮核查的活动
     * @param requestId 申请号或来源号
     * @param couponId 能定位时的券号
     * @param expected 按关联事实应出现的状态和归属
     * @param actual 同一快照实际读出的状态、归属或缺失情况
     * @param discrepancyCount 两端在该活动找到的全部差异行数
     */
    record Discrepancy(long activityId, UUID requestId, Long couponId, String expected, String actual,
            long discrepancyCount) {
    }

    /**
     * 同一主库快照里的活动库存和发券累计量。
     * @param totalQuantity 发布时的总发行量
     * @param remainingQuantity 库存余量之和，保留大数以定位异常合计
     * @param grantedQuantity 包含已核销券的累计发券数
     * @param minimumBucketNo 余量最小的桶号，无桶时为空
     * @param minimumBucketQuantity 最小桶余额，无桶时为零
     */
    record StockBalance(long totalQuantity, BigDecimal remainingQuantity, long grantedQuantity,
            Integer minimumBucketNo, long minimumBucketQuantity) {

        /**
         * 核对所有桶非负和库存守恒。
         * @return 两个库存判据均成立时为真
         */
        boolean balanced() {
            return minimumBucketQuantity >= 0 && remainingQuantity.add(BigDecimal.valueOf(grantedQuantity))
                    .compareTo(BigDecimal.valueOf(totalQuantity)) == 0;
        }
    }
}
