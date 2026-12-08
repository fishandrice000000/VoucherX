package com.bethere.session;

/**
 * 主库中一场场次的一份库存。场次编号和桶号组成主键，锁票事务只对余额大于零的目标行扣一张。
 *
 * @param sessionId 拥有这份余额的场次编号
 * @param bucketNo 场次内从零开始的桶号，小于发布时的桶数
 * @param remainingQuantity 当前非负余额，发布初值之和等于总发行量
 */
public record StockBucket(long sessionId, int bucketNo, long remainingQuantity) {
}
