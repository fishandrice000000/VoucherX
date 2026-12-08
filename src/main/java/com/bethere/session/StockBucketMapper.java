package com.bethere.session;

import java.util.List;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 普通池访问 inventory_bucket 的契约。场次与桶号组成复合主键，同一主库快照内才能判定场次级售罄或重建余额。
 */
@Mapper
public interface StockBucketMapper {

    /**
     * 在场次发布事务内批量写入一组库存桶。各组按桶号覆盖整场场次，任一组失败随场次一起回滚。
     *
     * @param buckets 本组连续桶号及其按场次配置分配的初始余额
     */
    void insertAll(@Param("buckets") List<StockBucket> buckets);

    /**
     * 仅在目标桶有正余额时扣一张。调用方将这一步与建单和申请状态转换置于同一事务。
     *
     * @param sessionId 购票申请所属场次
     * @param bucketNo 本次尝试的单一桶号
     * @return 扣到一张返回一，本桶未命中返回零
     */
    int decrementIfAvailable(@Param("sessionId") long sessionId, @Param("bucketNo") int bucketNo);

    /**
     * 在主库一次新的一致性读中找出该场次全部正余额桶。查询失败走异常路径。
     *
     * @param sessionId 要建立场次级库存视图的场次编号
     * @return 全部正余额桶号，仅在整场场次确无余额时为空列表
     */
    List<Integer> findPositiveBuckets(@Param("sessionId") long sessionId);

    /**
     * 在调用方的主库一致性视图内汇总所有桶的余额，供排清后的整版重建和场次核查。
     *
     * @param sessionId 已发布且具备完整库存桶的场次
     * @return 该视图中的总可发余额
     */
    long sumRemaining(@Param("sessionId") long sessionId);
}
