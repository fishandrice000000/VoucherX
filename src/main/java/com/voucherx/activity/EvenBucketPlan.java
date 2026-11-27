package com.voucherx.activity;

import java.util.Comparator;
import java.util.List;

import org.springframework.stereotype.Component;

/**
 * 按固定桶号均分发布库存，并为之后的发券尝试提供稳定的桶顺序。
 */
@Component
final class EvenBucketPlan implements BucketPlan {

    /**
     * 创建无需访问外部依赖的分桶规则。
     */
    EvenBucketPlan() {
    }

    /**
     * 平均分配整数份额，把余量依次加到编号最小的桶。
     *
     * @param totalQuantity 已校验的活动总发行量
     * @param bucketCount 已校验的正整数桶数
     * @param bucketNo 从零开始的目标桶号
     * @return 该桶初始余额
     */
    @Override
    public long initialQuantity(long totalQuantity, int bucketCount, int bucketNo) {
        long quantity = totalQuantity / bucketCount;
        if (bucketNo < totalQuantity % bucketCount) {
            return quantity + 1;
        }
        return quantity;
    }

    /**
     * 用稳定的用户 ID 哈希在固定桶数中选首桶。
     *
     * @param userId 申请所属用户
     * @param bucketCount 该活动的总桶数
     * @return 大于等于零且小于桶数的首桶
     */
    @Override
    public int firstBucket(long userId, int bucketCount) {
        return Math.floorMod(Long.hashCode(userId), bucketCount);
    }

    /**
     * 对已查到的候选桶按环形距离排序，从首桶的下一号开始。
     *
     * @param firstBucket 首次尝试的桶号
     * @param bucketCount 该活动的总桶数
     * @param positiveBuckets 主库查到的正余额桶号
     * @return 去重且按后续尝试顺序排列的桶号
     */
    @Override
    public List<Integer> orderCandidates(int firstBucket, int bucketCount, List<Integer> positiveBuckets) {
        return positiveBuckets.stream().distinct()
                .sorted(Comparator.comparingInt(bucket -> Math.floorMod(bucket - firstBucket - 1, bucketCount)))
                .toList();
    }
}
