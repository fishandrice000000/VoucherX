package com.voucherx.activity;

import java.util.List;

/**
 * 发布与发券共用的分桶计算约定。同一组输入必须跨重启得到相同结果，计算过程无需读写库存。
 */
public interface BucketPlan {

    /**
     * 计算一个桶的发布初值。先均分总量，再从零号桶起依次给前几个桶各分一张余券。
     *
     * @param totalQuantity 活动总发行量，至少一张
     * @param bucketCount 从一到总发行量的桶数
     * @param bucketNo 从零开始的目标桶号
     * @return 该桶应插入主库的初始余额
     */
    long initialQuantity(long totalQuantity, int bucketCount, int bucketNo);

    /**
     * 按用户编号的稳定哈希对桶数取模，选定这笔申请先尝试的桶。
     *
     * @param userId 申请所属的用户编号
     * @param bucketCount 活动发布时固定的正整数桶数
     * @return 落在活动桶号范围内的首桶
     */
    int firstBucket(long userId, int bucketCount);

    /**
     * 把主库一个新快照读出的正余额桶排成环形次序，从首桶的下一号开始，同一候选每轮至多出现一次。
     *
     * @param firstBucket 这笔申请选定的首桶
     * @param bucketCount 活动的总桶数
     * @param positiveBuckets 该活动同一次一致性读取得的候选桶号
     * @return 按尝试先后排列的桶号，空集合表示本次快照中没有候选
     */
    List<Integer> orderCandidates(int firstBucket, int bucketCount, List<Integer> positiveBuckets);
}
