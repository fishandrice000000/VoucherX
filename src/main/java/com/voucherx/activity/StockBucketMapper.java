package com.voucherx.activity;

import java.util.List;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 普通池访问 stock_bucket 的契约。活动与桶号组成复合主键，同一主库快照内才能判定活动级售罄或重建余额。
 */
@Mapper
public interface StockBucketMapper {

    /**
     * 在活动发布事务内批量写入一组库存桶。各组按桶号覆盖整场活动，任一组失败随活动一起回滚。
     *
     * @param buckets 本组连续桶号及其按活动配置分配的初始余额
     */
    void insertAll(@Param("buckets") List<StockBucket> buckets);

    /**
     * 仅在目标桶有正余额时扣一张。调用方将这一步与建券和申请状态转换置于同一事务。
     *
     * @param activityId 获券申请所属活动
     * @param bucketNo 本次尝试的单一桶号
     * @return 扣到一张返回一，本桶未命中返回零
     */
    int decrementIfAvailable(@Param("activityId") long activityId, @Param("bucketNo") int bucketNo);

    /**
     * 在主库一次新的一致性读中找出该活动全部正余额桶。查询失败走异常路径。
     *
     * @param activityId 要建立活动级库存视图的活动编号
     * @return 全部正余额桶号，仅在整场活动确无余额时为空列表
     */
    List<Integer> findPositiveBuckets(@Param("activityId") long activityId);

    /**
     * 在调用方的主库一致性视图内汇总所有桶的余额，供排清后的整版重建和活动核查。
     *
     * @param activityId 已发布且具备完整库存桶的活动
     * @return 该视图中的总可发余额
     */
    long sumRemaining(@Param("activityId") long activityId);
}
