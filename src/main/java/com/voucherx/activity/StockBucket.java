package com.voucherx.activity;

/**
 * 主库中一场活动的一份库存。活动编号和桶号组成主键，发券事务只对余额大于零的目标行扣一张。
 *
 * @param activityId 拥有这份余额的活动编号
 * @param bucketNo 活动内从零开始的桶号，小于发布时的桶数
 * @param remainingQuantity 当前非负余额，发布初值之和等于总发行量
 */
public record StockBucket(long activityId, int bucketNo, long remainingQuantity) {
}
